#!/usr/bin/env python3
"""
FRN-Zello-Bruecke -- koppelt einen FRN-Raum mit einem Zello-Kanal.

Laeuft als eigener Dienst (frn-zello.service), standardmaessig AUS. Nutzt die
offizielle Zello Channel API (WebSocket, Opus) und auf der FRN-Seite dieselbe
FRNTXRoom-Klasse wie der TX-Server, angemeldet als Gateway: hinter der Bruecke
sprechen mehrere Leute, wer es ist, sagt die Stimmerkennung.

Beide Seiten sind Halbduplex. Ein Durchgang, der auf eine belegte Seite
trifft, wird gepuffert und danach in Echtzeit abgespielt. Eigene Sendungen
schickt weder der FRN-Server noch Zello zurueck, es entsteht also kein Echo.

Einstellungen: config.json, Abschnitt "zello" (Admin > Zugang > Zello).
Zustand fuer die Admin-Seite: /run/frn-zello.json (ohne Geheimnisse).
"""

import argparse
import asyncio
import base64
import ctypes
import ctypes.util
import json
import logging
import os
import re
import signal
import socket
import struct
import time
from pathlib import Path

import aiohttp
import numpy as np
from scipy.signal import butter, sosfilt

log = logging.getLogger("frn_zello")

ZELLO_URL    = "wss://zello.io/ws"
STATUS_DATEI = Path(os.environ.get("FRN_ZELLO_STATUS", "/run/frn-zello.json"))
TEXT_SOCKET  = Path(os.environ.get("FRN_ZELLO_SOCK", "/run/frn-zello.sock"))   # vom TX-Server
CHAT_MAX     = 400     # laengster Chat-Text Richtung FRN

RATE_FRN     = 8000
RATE_ZELLO   = 16000
PAKET_MS     = 60
BITRATE      = 32000   # Opus-Vorgabe waeren ~17 kbit/s: bei Rauschen zu wenig
PAKET_SAMPLES = RATE_ZELLO * PAKET_MS // 1000       # 960
CODEC_HEADER = base64.b64encode(struct.pack("<HBB", RATE_ZELLO, 1, PAKET_MS)).decode()

FRN_PAUSE_S   = 1.2     # so lange kein FRN-Paket -> Durchgang zu Ende
ZELLO_PAUSE_S = 3.0     # Zello-Durchgang ohne Pakete und ohne Stopp-Meldung
WARTEN_S      = 30.0    # so lange auf eine belegte Gegenseite warten
MAX_S         = 170.0   # laengster Durchgang (TOT der FRN-Raeume: 180 s)
VORLAUF_S     = 0.3     # so weit darf das Senden der Echtzeit voraus sein


# -- Opus (libopus direkt, wie libgsm im TX-Server) ---------------------------

def _opus():
    lib = ctypes.CDLL(ctypes.util.find_library("opus") or "libopus.so.0")
    lib.opus_encoder_create.restype  = ctypes.c_void_p
    lib.opus_encoder_create.argtypes = [ctypes.c_int32, ctypes.c_int, ctypes.c_int,
                                        ctypes.POINTER(ctypes.c_int)]
    lib.opus_encode.restype  = ctypes.c_int32
    lib.opus_encode.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int,
                                ctypes.c_char_p, ctypes.c_int32]
    lib.opus_encoder_ctl.restype = ctypes.c_int      # variadisch: nur feste Argumente
    lib.opus_encoder_ctl.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.opus_encoder_destroy.argtypes = [ctypes.c_void_p]
    lib.opus_encoder_destroy.restype  = None
    lib.opus_decoder_create.restype  = ctypes.c_void_p
    lib.opus_decoder_create.argtypes = [ctypes.c_int32, ctypes.c_int,
                                        ctypes.POINTER(ctypes.c_int)]
    lib.opus_decode.restype  = ctypes.c_int
    lib.opus_decode.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int32,
                                ctypes.c_char_p, ctypes.c_int, ctypes.c_int]
    lib.opus_decoder_destroy.argtypes = [ctypes.c_void_p]
    lib.opus_decoder_destroy.restype  = None
    return lib


class Funkfilter:
    """Funkton fuer Zello aufbereiten: Sprachband, sanfte Rauschminderung, Pegel.

    Gemessen am 25.12. (12 Funksprueche mit echtem Funkrauschen gemischt, Whisper-
    Wortfehler mittel/stark verrauscht): roh ueber Zello 41/71 %, mit Filter und
    32 kbit/s 32/59 %, ohne Zello 33/64 %. Der staerkere KI-Filter der GPU-Box
    (Archiv-Hoerfassung) war mit 53/83 % deutlich schlechter -- hier nicht nehmen."""
    N, H    = 256, 128      # Fenster 32 ms, Schritt 16 ms bei 8 kHz
    MINDERN = 8.0           # hoechstens so viele dB weniger Rauschen
    ANLAUF  = 20            # Schritte (0,3 s) bis zur vollen Wirkung: Satzanfang schonen

    def __init__(self):
        self.sos = butter(4, [250, 3400], btype="bandpass", fs=RATE_FRN, output="sos")
        self.zi  = np.zeros((self.sos.shape[0], 2))
        self.win = np.sqrt(np.hanning(self.N + 1)[:self.N])
        self.ein, self.aus = np.zeros(self.N - self.H), np.zeros(self.N)
        self.glatt = self.vor = None
        self.hist = []
        self.n = 0
        self.gain, self.laut = 1.0, 0.0

    def _schritt(self, f):
        X = np.fft.rfft(f * self.win)
        P = np.abs(X) ** 2 + 1.0
        self.glatt = P if self.glatt is None else 0.8 * self.glatt + 0.2 * P
        self.hist = (self.hist + [self.glatt])[-90:]            # Minimum der letzten ~1,4 s
        rausch = np.min(self.hist, axis=0) * 1.7
        pri = np.maximum(P / rausch - 1, 0)
        if self.vor is not None:
            pri = 0.96 * self.vor / rausch + 0.04 * pri
        self.n += 1
        boden = 10 ** (-self.MINDERN * min(1.0, self.n / self.ANLAUF) / 20)
        G = np.maximum(pri / (1 + pri), boden)
        self.vor = G ** 2 * P
        return np.fft.irfft(X * G) * self.win

    def _pegel(self, y):
        o = np.empty_like(y)
        for i in range(0, len(y), 160):
            t = y[i:i + 160]
            self.laut = max(float(np.sqrt(np.mean(t * t))), self.laut * 0.995)
            soll = min(4.0, max(1.0, 4500 / max(self.laut * 0.7, 1.0)))
            alt = self.gain
            self.gain += (0.3 if soll < alt else 0.05) * (soll - alt)
            o[i:i + 160] = t * np.linspace(alt, self.gain, len(t))
        a = np.abs(o)
        return np.where(a > 24000, np.sign(o) * (24000 + 8000 * np.tanh((a - 24000) / 8000)), o)

    def feed(self, pcm: bytes) -> bytes:
        x = np.frombuffer(pcm, dtype="<i2").astype(np.float64)
        y, self.zi = sosfilt(self.sos, x, zi=self.zi)
        b, out = np.concatenate([self.ein, y]), []
        while len(b) >= self.N:
            self.aus += self._schritt(b[:self.N])
            out.append(self.aus[:self.H].copy())
            self.aus = np.concatenate([self.aus[self.H:], np.zeros(self.H)])
            b = b[self.H:]
        self.ein = b
        if not out:
            return b""
        return np.clip(self._pegel(np.concatenate(out)), -32768, 32767).astype("<i2").tobytes()

    def ende(self) -> bytes:
        """Rest aus dem Fenster holen."""
        return self.feed(b"\x00" * (2 * self.N))


class OpusEncoder:
    """8-kHz-PCM (FRN) -> Opus-Pakete mit 16 kHz, 60 ms."""

    def __init__(self, lib):
        self.lib = lib
        err = ctypes.c_int(0)
        self.h = lib.opus_encoder_create(RATE_ZELLO, 1, 2048, ctypes.byref(err))  # VOIP
        if err.value or not self.h:
            raise RuntimeError(f"opus_encoder_create: {err.value}")
        lib.opus_encoder_ctl(self.h, 4002, ctypes.c_int32(BITRATE))   # SET_BITRATE
        lib.opus_encoder_ctl(self.h, 4010, ctypes.c_int32(10))        # SET_COMPLEXITY
        n = np.arange(-15, 16)
        fir = np.sinc(n * 0.46) * 0.46 * np.hamming(31)
        self.fir  = (fir / fir.sum() * 2).astype(np.float32)
        self.alt  = np.zeros(30, dtype=np.float32)
        self.rest = np.zeros(0, dtype=np.int16)

    def _hoch(self, pcm: bytes) -> np.ndarray:
        """8 -> 16 kHz: Nullen einfuegen und Tiefpass, nahtlos ueber Bloecke."""
        x = np.frombuffer(pcm, dtype="<i2").astype(np.float32)
        y = np.zeros(len(x) * 2, dtype=np.float32)
        y[::2] = x
        y = np.concatenate([self.alt, y])
        self.alt = y[-30:].copy()
        return np.clip(np.convolve(y, self.fir, "valid"), -32768, 32767).astype(np.int16)

    def feed(self, pcm: bytes, ende: bool = False) -> list:
        s = np.concatenate([self.rest, self._hoch(pcm)]) if pcm else self.rest
        if ende and len(s) % PAKET_SAMPLES:
            s = np.concatenate([s, np.zeros(PAKET_SAMPLES - len(s) % PAKET_SAMPLES, np.int16)])
        pakete = []
        while len(s) >= PAKET_SAMPLES:
            buf = ctypes.create_string_buffer(1500)
            n = self.lib.opus_encode(self.h, s[:PAKET_SAMPLES].astype("<i2").tobytes(),
                                     PAKET_SAMPLES, buf, len(buf))
            if n > 0:
                pakete.append(buf.raw[:n])
            s = s[PAKET_SAMPLES:]
        self.rest = s
        return pakete

    def close(self):
        if self.h:
            self.lib.opus_encoder_destroy(self.h)
            self.h = None


class OpusDecoder:
    """Opus -> 8-kHz-PCM. libopus rechnet die Abtastrate selbst um."""

    def __init__(self, lib):
        self.lib = lib
        err = ctypes.c_int(0)
        self.h = lib.opus_decoder_create(RATE_FRN, 1, ctypes.byref(err))
        if err.value or not self.h:
            raise RuntimeError(f"opus_decoder_create: {err.value}")

    def decode(self, paket: bytes) -> bytes:
        if not self.h:
            return b""
        buf = ctypes.create_string_buffer(960 * 2)     # hoechstens 120 ms je Paket
        n = self.lib.opus_decode(self.h, paket, len(paket), buf, 960, 0)
        return buf.raw[:n * 2] if n > 0 else b""

    def close(self):
        if self.h:
            self.lib.opus_decoder_destroy(self.h)
            self.h = None


# -- Zello-Anmeldetoken -------------------------------------------------------

def token(issuer: str, schluessel: str, sekunden: int = 300) -> str:
    """Kurzlebiges Anmeldetoken (JWT, RS256) aus Issuer und Private Key."""
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    def b64(x: bytes) -> bytes:
        return base64.urlsafe_b64encode(x).rstrip(b"=")

    k = serialization.load_pem_private_key(schluessel.encode(), None)
    kopf = b64(b'{"typ":"JWT","alg":"RS256"}')
    leib = b64(json.dumps({"iss": issuer, "exp": int(time.time()) + sekunden}).encode())
    sig  = k.sign(kopf + b"." + leib, padding.PKCS1v15(), hashes.SHA256())
    return (kopf + b"." + leib + b"." + b64(sig)).decode()


class Durchgang:
    """Ein Funkspruch auf dem Weg zur anderen Seite: PCM-Bloecke, None = Ende."""

    def __init__(self, von: str):
        self.von   = von
        self.q     = asyncio.Queue()
        self.zu    = False
        self.dauer = 0.0

    def dazu(self, pcm: bytes):
        if self.zu or not pcm:
            return
        self.dauer += len(pcm) / 2 / RATE_FRN
        self.q.put_nowait(pcm)
        if self.dauer >= MAX_S:
            log.warning("Durchgang von %s nach %.0f s abgeschnitten", self.von or "?", self.dauer)
            self.ende()

    def ende(self):
        if not self.zu:
            self.zu = True
            self.q.put_nowait(None)


class ZelloFehler(Exception):
    pass


class Bruecke:
    def __init__(self, raum, zcfg: dict, url: str = ZELLO_URL):
        self.raum   = raum
        self.z      = zcfg
        self.url    = url
        self.kanal  = zcfg.get("funk_kanal") or zcfg["kanal"]
        self.chat   = zcfg.get("chat", True)
        self.nutzer = zcfg["username"]
        self.nur    = {str(n).strip().lower() for n in zcfg.get("nur_nutzer") or [] if str(n).strip()}
        self.lib    = _opus()
        self.ws     = None
        self.online = False
        self.anzahl = 0
        self.fehler = ""
        self.verdraengt = False             # Konto wurde woanders angemeldet
        self.letzter_zello = 0              # Zeit des letzten Durchgangs aus Zello
        self.letzter = {}                   # letzter Durchgang fuer die Anzeige
        self._seq   = 0
        self._antw  = {}                    # seq -> Future
        self._rein  = {}                    # stream_id -> (Durchgang, Decoder)
        self._zu_frn   = asyncio.Queue()
        self._zu_zello = asyncio.Queue()
        self._frn_dg: Durchgang | None = None
        self._frn_ts = 0.0
        self._tasks  = []
        self._chat_tasks: set = set()

    # -- Start / Ende ---------------------------------------------------------

    async def laufen(self):
        self.raum._recorder = self          # FRNTXRoom ruft feed() je Tonpaket
        self.raum.on_message = self._frn_chat
        self._tasks = [asyncio.create_task(t) for t in (
            self._frn_schleife(), self._zello_schleife(), self._sender_frn(),
            self._sender_zello(), self._waechter(),
            self._texte())]
        try:
            await asyncio.gather(*self._tasks)
        finally:
            await self.beenden()

    async def beenden(self):
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self.raum._recorder = None
        try:
            await self.raum.end_tx()
        except Exception:
            pass
        await self.raum.disconnect()
        try:
            STATUS_DATEI.unlink()
        except OSError:
            pass

    def _status(self):
        d = {"zeit": int(time.time()), "frn": bool(self.raum._connected),
             "zello": bool(self.online), "nutzer_online": self.anzahl,
             "fehler": self.fehler, "letzter": self.letzter,
             "raum": self.raum.name, "kanal": self.kanal,
             "letzter_zello": self.letzter_zello}
        try:
            tmp = STATUS_DATEI.with_name(STATUS_DATEI.name + ".tmp")
            tmp.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, STATUS_DATEI)
        except OSError as e:
            log.debug("Status nicht geschrieben: %s", e)

    async def _waechter(self):
        """Ende eines FRN-Durchgangs erkennen, haengende Zello-Stroeme schliessen."""
        n = 0
        while True:
            await asyncio.sleep(0.2)
            jetzt = time.monotonic()
            if self._frn_dg and jetzt - self._frn_ts > FRN_PAUSE_S:
                self._frn_dg.ende()
                self._frn_dg = None
            for sid, (dg, _dec, ts) in list(self._rein.items()):
                if jetzt - ts > ZELLO_PAUSE_S:
                    self._strom_zu(sid)
            n += 1
            if n % 25 == 0:
                self._status()

    # -- FRN-Seite ------------------------------------------------------------

    async def _frn_schleife(self):
        warten = 5
        while True:
            if not self.raum._connected:
                try:
                    await self.raum.ensure_connected()
                    log.info("FRN-Raum %s verbunden", self.raum.name)
                    warten = 5
                    self._status()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.warning("FRN-Raum %s: %s (neuer Versuch in %d s)",
                                self.raum.name, e or type(e).__name__, warten)
                    await asyncio.sleep(warten)
                    warten = min(warten * 2, 60)
                    continue
            await asyncio.sleep(2)

    def feed(self, pcm: bytes, callsign: str = ""):
        """Tonpaket aus dem FRN-Raum (SessionRecorder-Schnittstelle)."""
        if callsign and callsign == self.raum.callsign:
            return
        if not self.online:
            return
        dg = self._frn_dg
        if dg is None or dg.zu or dg.von != callsign:
            if dg:
                dg.ende()
            dg = self._frn_dg = Durchgang(callsign)
            self._zu_zello.put_nowait(dg)
        self._frn_ts = time.monotonic()
        dg.dazu(pcm)

    async def _sender_frn(self):
        """Zello -> FRN, ein Durchgang nach dem anderen."""
        while True:
            dg = await self._zu_frn.get()
            try:
                if not await self.raum.request_tx(timeout=WARTEN_S):
                    log.warning("Zello -> FRN verworfen (%s): Raum belegt", dg.von)
                    continue
                self._merke("Zello", dg.von)
                try:
                    async for pcm in self._takt(dg):
                        await self.raum.send_pcm(pcm)
                    # angefangenes FRN-Paket (200 ms) mit Stille auffuellen
                    rest = len(self.raum._pcm_buf) % 3200
                    if rest:
                        await self.raum.send_pcm(b"\x00" * (3200 - rest))
                    await asyncio.sleep(VORLAUF_S)
                finally:
                    await self.raum.end_tx()
                log.info("Zello -> FRN: %s, %.1f s", dg.von, dg.dauer)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Zello -> FRN fehlgeschlagen: %s", e or type(e).__name__)

    async def _takt(self, dg: Durchgang):
        """Bloecke hoechstens VORLAUF_S schneller als Echtzeit liefern."""
        start, gesendet = time.monotonic(), 0.0
        while True:
            pcm = await dg.q.get()
            if pcm is None:
                return
            jetzt = time.monotonic()
            if start + gesendet < jetzt:            # Luecke: Takt neu ansetzen
                start = jetzt - gesendet
            zu_frueh = start + gesendet - jetzt - VORLAUF_S
            if zu_frueh > 0:
                await asyncio.sleep(zu_frueh)
            gesendet += len(pcm) / 2 / RATE_FRN
            yield pcm

    def _merke(self, richtung: str, von: str):
        if richtung == "Zello":
            self.letzter_zello = int(time.time())
        self.letzter = {"aus": richtung, "von": von, "zeit": int(time.time())}
        self._status()

    # -- Chat -----------------------------------------------------------------

    async def _frn_chat(self, sender: str, text: str, _raum: str):
        """Chat aus dem FRN-Raum nach Zello (eigene Nachrichten filtert FRNTXRoom)."""
        if self.chat and self.online and sender != self.raum.callsign:
            await self._zello_text(sender, text)

    async def _zello_text(self, von: str, text: str):
        try:
            await self._befehl("send_text_message", channel=self.kanal, text=f"{von}: {text}")
            log.info("Chat FRN -> Zello: %s", von)
        except Exception as e:
            log.warning("Chat FRN -> Zello fehlgeschlagen: %s", e or type(e).__name__)

    async def _zello_chat(self, d: dict):
        """Chat aus dem Zello-Kanal in den FRN-Raum. Der Name steht immer davor,
        damit loest auch "!web ..." aus Zello nichts aus."""
        von, text = d.get("from") or "?", re.sub(r"\s+", " ", str(d.get("text") or "")).strip()
        if not self.chat or not text or d.get("for") or von.lower() == self.nutzer.lower() \
                or (d.get("channel") or "").lower() != self.kanal.lower() \
                or (self.nur and von.lower() not in self.nur):
            return
        if len(text) > CHAT_MAX:
            text = text[:CHAT_MAX - 1] + "…"
        await self.raum.send_text(f"{von}: {text}")
        log.info("Chat Zello -> FRN: %s", von)

    async def _texte(self):
        """Antworten der KI-Funker als Text, geliefert vom TX-Server."""
        loop = asyncio.get_running_loop()
        try:
            TEXT_SOCKET.unlink(missing_ok=True)
            so = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            so.setblocking(False)
            so.bind(str(TEXT_SOCKET))
            os.chmod(TEXT_SOCKET, 0o600)
        except OSError as e:
            log.warning("Text-Socket: %s", e)
            await asyncio.Event().wait()
        try:
            while True:
                roh = await loop.sock_recv(so, 65536)
                try:
                    d = json.loads(roh)
                except ValueError:
                    continue
                if self.online and d.get("raum") == self.raum.name and d.get("text"):
                    await self._zello_text(d.get("von") or "Robert", d["text"])
        finally:
            so.close()
            TEXT_SOCKET.unlink(missing_ok=True)

    # -- Zello-Seite ----------------------------------------------------------

    async def _zello_schleife(self):
        warten = 5
        while True:
            beginn = time.monotonic()
            try:
                await self._zello_sitzung()
                grund = "Verbindung beendet"
            except asyncio.CancelledError:
                raise
            except Exception as e:
                grund = str(e) or type(e).__name__
            finally:
                self._zello_weg()
            if self.verdraengt:
                # Zello laesst je Konto nur eine Anmeldung zu. Nicht zurueckholen,
                # sonst wirft die Bruecke jemanden aus seiner Handy-App.
                self.fehler = ("Konto wurde woanders angemeldet, Brücke bleibt getrennt. "
                               "Eigenes Konto verwenden und neu speichern.")
                self._status()
                log.error("Zello: %s", self.fehler)
                await asyncio.Event().wait()
            if time.monotonic() - beginn > 60:
                warten = 5
            if "not authorized" in grund:           # falsche Daten: nicht haemmern
                warten = 300
            self.fehler = grund
            self._status()
            log.warning("Zello: %s (neuer Versuch in %d s)", grund, warten)
            await asyncio.sleep(warten)
            warten = min(warten * 2, 300)

    def _zello_weg(self):
        self.online, self.ws, self.anzahl = False, None, 0
        for f in self._antw.values():
            if not f.done():
                f.set_exception(ZelloFehler("Verbindung weg"))
        self._antw.clear()
        for sid in list(self._rein):
            self._strom_zu(sid)
        if self._frn_dg:
            self._frn_dg.ende()
            self._frn_dg = None

    async def _zello_sitzung(self):
        async with aiohttp.ClientSession() as s:
            async with s.ws_connect(self.url, heartbeat=30, timeout=aiohttp.ClientWSTimeout(ws_close=5)) as ws:
                self.ws = ws
                leser = asyncio.create_task(self._zello_lesen(ws))
                try:
                    anmeldung = asyncio.create_task(self._befehl(
                        "logon", auth_token=token(self.z["issuer"], self.z["private_key"]),
                        username=self.nutzer, password=self.z["password"],
                        channels=[self.kanal], platform_name="FRN Gateway"))
                    await asyncio.wait({leser, anmeldung}, return_when=asyncio.FIRST_COMPLETED)
                    if not anmeldung.done():
                        anmeldung.cancel()
                    else:
                        anmeldung.result()
                        log.info("Zello angemeldet, Kanal %s", self.kanal)
                    await leser
                finally:
                    leser.cancel()
                    await asyncio.gather(leser, return_exceptions=True)

    async def _befehl(self, name: str, **felder) -> dict:
        ws = self.ws
        if ws is None:
            raise ZelloFehler("nicht verbunden")
        self._seq += 1
        seq = self._seq
        f = self._antw[seq] = asyncio.get_running_loop().create_future()
        try:
            await ws.send_json({"command": name, "seq": seq, **felder})
            d = await asyncio.wait_for(f, 10)
        except asyncio.TimeoutError:
            raise ZelloFehler(f"{name}: keine Antwort") from None
        finally:
            self._antw.pop(seq, None)
        if d.get("error") or not d.get("success"):
            raise ZelloFehler(f"{name}: {d.get('error') or 'abgelehnt'}")
        return d

    async def _zello_lesen(self, ws):
        async for m in ws:
            if m.type == aiohttp.WSMsgType.BINARY:
                self._ton(m.data)
            elif m.type == aiohttp.WSMsgType.TEXT:
                try:
                    d = json.loads(m.data)
                except ValueError:
                    continue
                self._ereignis(d)

    def _ereignis(self, d: dict):
        c = d.get("command")
        if not c and d.get("seq") in self._antw:
            f = self._antw[d["seq"]]
            if not f.done():
                f.set_result(d)
        elif c == "on_channel_status":
            if (d.get("channel") or "").lower() != self.kanal.lower():
                return
            vorher = self.online
            self.online = d.get("status") == "online"
            self.anzahl = int(d.get("users_online") or 0)
            self.fehler = "" if self.online else (d.get("error") or "Kanal offline")
            if self.online != vorher:
                log.info("Zello-Kanal %s: %s %s", self.kanal, d.get("status"), self.fehler)
            self._status()
        elif c == "on_stream_start":
            self._strom_auf(d)
        elif c == "on_text_message":
            t = asyncio.get_running_loop().create_task(self._zello_chat(d))
            self._chat_tasks.add(t)
            t.add_done_callback(self._chat_tasks.discard)
        elif c == "on_stream_stop":
            self._strom_zu(d.get("stream_id"))
        elif c == "on_error" or (not c and d.get("error")):
            log.warning("Zello meldet: %s", d.get("error"))
            if d.get("error") == "kicked":
                self.verdraengt = True

    def _strom_auf(self, d: dict):
        von = d.get("from") or "?"
        if d.get("type", "audio") != "audio" or von.lower() == self.nutzer.lower():
            return
        if "channel" not in d or (d["channel"] or "").lower() != self.kanal.lower():
            return                          # Direktnachricht an das Konto
        if self.nur and von.lower() not in self.nur:
            log.info("Zello: %s steht nicht auf der Liste, nicht weitergegeben", von)
            return
        dg = Durchgang(von)
        self._rein[d["stream_id"]] = (dg, OpusDecoder(self.lib), time.monotonic())
        self._zu_frn.put_nowait(dg)

    def _ton(self, data: bytes):
        if len(data) < 10 or data[0] != 1:
            return
        sid = struct.unpack(">I", data[1:5])[0]
        e = self._rein.get(sid)
        if e:
            e[0].dazu(e[1].decode(data[9:]))
            self._rein[sid] = (e[0], e[1], time.monotonic())

    def _strom_zu(self, sid):
        e = self._rein.pop(sid, None)
        if e:
            e[0].ende()
            e[1].close()

    async def _sender_zello(self):
        """FRN -> Zello, ein Durchgang nach dem anderen."""
        while True:
            dg = await self._zu_zello.get()
            enc = None
            try:
                ende = time.monotonic() + WARTEN_S
                while self._rein and time.monotonic() < ende:
                    await asyncio.sleep(0.1)
                if self._rein or not self.online:
                    log.warning("FRN -> Zello verworfen (%s): Kanal %s", dg.von or "?",
                                "belegt" if self._rein else "offline")
                    continue
                d = await self._befehl("start_stream", channel=self.kanal, type="audio",
                                       codec="opus", codec_header=CODEC_HEADER,
                                       packet_duration=PAKET_MS)
                sid, ws = d["stream_id"], self.ws
                kopf = struct.pack(">BII", 1, sid, 0)
                enc = OpusEncoder(self.lib)
                filt = Funkfilter() if self.z.get("filter", True) else None
                self._merke("FRN", dg.von)
                try:
                    async for pcm in self._takt(dg):
                        for p in enc.feed(filt.feed(pcm) if filt else pcm):
                            await ws.send_bytes(kopf + p)
                    for p in enc.feed(filt.ende() if filt else b"", ende=True):
                        await ws.send_bytes(kopf + p)
                finally:
                    if self.ws is ws and ws and not ws.closed:
                        self._seq += 1
                        await ws.send_json({"command": "stop_stream", "seq": self._seq,
                                            "stream_id": sid, "channel": self.kanal})
                log.info("FRN -> Zello: %s, %.1f s", dg.von or "?", dg.dauer)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("FRN -> Zello fehlgeschlagen: %s", e or type(e).__name__)
            finally:
                if enc:
                    enc.close()


FELDER = ("raum", "kanal", "username", "password", "issuer", "private_key")


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="/opt/FRN/stream/config.json")
    args = ap.parse_args()

    cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
    z = cfg.get("zello") or {}
    if not z.get("enabled"):
        log.info("Zello-Bruecke ist ausgeschaltet (zello.enabled) -- beende.")
        return
    fehlt = [f for f in FELDER if not z.get(f)]
    if fehlt:
        log.error("Zello-Einstellungen unvollstaendig (%s) -- beende.", ", ".join(fehlt))
        return

    import frn_tx_server as m
    m._ARCHIVE_AVAILABLE = False    # Chat schreibt schon der TX-Server ins Archiv
    frn = cfg.get("frn", {})
    raum = m.FRNTXRoom(z.get("funk_raum") or z["raum"], frn.get("server", "localhost"), frn.get("port", 10024),
                       z.get("frn_email") or "zello@frn.local",
                       z.get("frn_password") or "zello",
                       z.get("callsign") or "ZELLO, Gateway")
    raum.client_typ = m.FRN_TYPE_GATEWAY
    raum.stadt = "Zello"
    b = Bruecke(raum, z)
    lauf = asyncio.create_task(b.laufen())
    for s in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(s, lauf.cancel)
    try:
        await lauf
    except asyncio.CancelledError:
        log.info("Zello-Bruecke beendet")


if __name__ == "__main__":
    asyncio.run(main())
