#!/usr/bin/env python3
"""
FRN Web TX Server
=================
HTTP + WebSocket server for browser-based PTT transmitting into FRN rooms.
Includes an admin API for managing users and rooms at runtime.

Usage:
    python3 frn_tx_server.py [--config /path/to/config.json]
                             [--host 0.0.0.0] [--port 8765]
                             [--frn-server localhost] [--frn-port 10024]
                             [--users tx_users.json] [--rooms tx_rooms.json]

Orientierung (Datei ist gross: mit `grep -n "# ──" frn_tx_server.py` springen)
--------------------------------------------------------------------------
Vor der Klasse TXServer: _Vorstart (Sendestart nach dem ersten Satz), _SatzQuelle,
GSM-Encoder/-Decoder, FRNTXRoom (FRN-Verbindung, TX anfordern/senden), Auth-Helfer.
In TXServer, nach den Abschnittsmarkern `# ──`:
    Config loading / Token management / Clips   Einstellungen laden, Login, Schnelltasten
    Auto-Antwort bei Namensnennung              on_transcript (Einstieg aus der Pipeline)
    XTTS stueckweise / _auto_send_voice*        Sprachausgabe und Senden
    KI-Funker                                   _BOT_DEFAULTS, _GRENZEN, _bot_cfg, Namensruf
    Sprecher-Erkennung, Sprachmodus             Speaker-ID, Gespraechsfaehigkeit
    Statusseite                                 /status
    Tagesrueckblick, Nachrichten, Nachgang      Hintergrundjobs des Bots, Plaene
    KI-Dienste im Ueberblick                    Provider-Kette (_llm_*)
    Spielwiese                                  Robert und Susi unter sich
    Robert-Gespraechsanalyse                    Debug-Auswertung
    HTTP handlers / Admin API / Konten          Weboberflaeche und Admin (handle_admin_*)
    WebSocket / Archiv-Handler / App            Routen (`add_get`/`add_post` in der App)
    Entry point                                 main(): Pipeline und Dienste starten
Einstellungen und ihre Orte: docs/EINSTELLUNGEN.md, Gesamtkarte: docs/ARCHITEKTUR.md.
"""

import argparse
import asyncio
import collections
import contextvars
import ctypes
import ctypes.util
import base64
import bisect
from datetime import datetime, timedelta
import difflib
import hashlib
import hmac
import io
import ipaddress
import json
import logging
import os
import random
import re
import secrets
import signal
import struct
import shutil
import sqlite3
import subprocess
import time
import tempfile
import uuid
import wave
from pathlib import Path

import aiohttp
import numpy as np
from aiohttp import web
from scipy.signal import resample as sp_resample

# Welcher KI-Funker gerade handelt (12.10., zweite Funkerin "Susi"): "" = der
# Haupt-Bot aus voice.bot (Robert), sonst die id aus voice.bots_weitere.
# asyncio-Tasks erben den Wert beim Anlegen, _bot_cfg() liest ihn.
_BOT_KONTEXT: contextvars.ContextVar[str] = contextvars.ContextVar("frn_bot", default="")
# Claude-Streaming (02.12.): bekommt jedes Text-Stueck, sobald es ankommt
_BOT_STREAM_CB: contextvars.ContextVar = contextvars.ContextVar("frn_bot_stream_cb", default=None)


def _ist_skip(t):
    """True, wenn das Modell schweigen will: "SKIP" oder eine Klammer-Variante
    wie "[Keine Antwort]" (Haiku, 03.12. 06:18: wurde sonst gesprochen)."""
    t = (t or "").strip().strip('"\'*_ ')
    if t.upper().startswith("SKIP"):
        return True
    return bool(re.match(r"^[\[(<]\s*(keine\s+antwort|kein\s+kommentar|schweig\w*|skip|stumm|nichts)\b",
                         t, re.I))


class _Vorstart:
    """Beginnt zu senden, sobald der ERSTE Satz von Claude komplett ist, waehrend
    der Rest noch geschrieben wird (anthropic_stream). Der erste Satz geht erst
    raus, wenn er die Kopf-Pruefungen besteht; scheitert eine, laeuft alles wie
    bisher (self.tot). Den Rest haengt _bot_reply an, nachdem der volle Text
    alle bisherigen Pruefungen durchlaufen hat."""
    ENDE_RE = re.compile(r"[.!?][\"'“”»)]*\s")

    def __init__(self, srv, room, room_name, bot, hist, heard_ts, trigger_ts, pruefen):
        self.srv, self.room, self.room_name, self.bot = srv, room, room_name, bot
        self.hist, self.heard_ts, self.trigger_ts, self.pruefen = hist, heard_ts, trigger_ts, pruefen
        self.buf = ""
        self.tot = False
        self.task = None
        self.quelle = None
        self.gesprochen = ""
        self.t0 = None
        self.getastet = False
        self.ueberholt = False
        self.beendet = False

    def neu(self):
        """Zweiter Versuch (SKIP-Nachfrage): Puffer leeren, solange nichts laeuft."""
        if self.task is None:
            self.buf = ""
            self.tot = False

    def delta(self, d: str):
        if self.task is not None or self.tot:
            return
        self.buf += d
        for m in self.ENDE_RE.finditer(self.buf):
            roh = self.buf[:m.end()].strip()
            if len(roh) < 14:
                continue
            self._start(roh)
            return

    def _abbruch(self) -> bool:
        # Beim Namen gerufen (spaet): nur verwerfen, wenn die Antwort beim Warten auf
        # den Kanal > 30 s alt wurde UND inzwischen jemand anderes gesprochen hat
        # (02.12. 16:42: Antwort kam nach 47 s mitten ins weiterlaufende Gespraech)
        _v = float(self.bot.get("antwort_verfall_s", 30) or 0)
        pruefen = self.pruefen or (getattr(self, "spaet", False) and _v > 0
                                   and time.time() - self.heard_ts > _v)
        self.ueberholt = bool(pruefen and self.srv._antwort_ueberholt(self.room_name, self.heard_ts))
        return self.ueberholt

    def _tx_start(self):
        self.getastet = True
        dt = time.time() - (self.t0 or time.time())
        log.info("[%s] KI-Funker Sendebeginn: %.1fs nach erstem Satz (Vorstart)", self.room_name, dt)
        self.srv.debug_trace_step(self.room_name, self.heard_ts, "Sende-Start", "ok",
                                  dt, "Sender getastet, Übertragung beginnt (Vorstart)")

    def _start(self, roh: str):
        try:
            srv, bot = self.srv, self.bot
            if _ist_skip(roh):
                self.tot = True
                return
            satz, _st = srv._emotion_abtrennen(roh, bot)
            satz = srv._kopf_filter(satz, self.hist)
            satz = re.sub(r"\s{2,}", " ", srv._EMOJI_RE.sub("", satz)).strip()
            name = bot.get("name") or "Robert"
            if len(satz) < 8 or srv._ERWISCHT_RE.match(satz):
                self.tot = True
                return
            gehoert = next((x for t, w, x in self.hist
                            if self.trigger_ts is not None and abs(t - self.trigger_ts) < 0.5
                            and w != f"{name} (du)"), "")
            if srv._nachgeplappert(satz, gehoert) > 0.6:
                self.tot = True
                return
            letzte = max((t1 for _t0, t1, _x in srv._bot_own_tx.get(self.room_name, [])), default=0.0)
            if time.time() - letzte < float(bot.get("conversation_window_s", 180)):
                if srv._ohne_vorstellung(satz, name) != satz.strip():
                    self.tot = True
                    return
            prev = srv._bot_own_tx.get(self.room_name, [])
            if prev and time.time() - prev[-1][1] < float(bot.get("repeat_block_s", 3600)):
                if difflib.SequenceMatcher(None, satz.lower(), prev[-1][2].lower()[:len(satz) + 10],
                                           autojunk=False).ratio() > 0.55:
                    self.tot = True
                    return
            if self._abbruch() or not srv._xtts_ist_aktiv(False):
                self.tot = True
                return
            self.gesprochen = satz
            self.t0 = time.time()
            self.quelle = _SatzQuelle()
            self.quelle.put(satz)
            self.task = asyncio.create_task(srv._auto_send_voice(
                self.room, self.quelle, bot.get("speaker") or "default",
                on_tx_start=self._tx_start, abbruch=self._abbruch))
            log.info("[%s] KI-Funker: Vorstart mit erstem Satz: %.80s", self.room_name, satz)
        except Exception as e:
            log.warning("[%s] KI-Funker Vorstart verworfen: %s", self.room_name, e)
            self.tot = True

    def beenden(self, rest: str = ""):
        if self.beendet or self.quelle is None:
            return
        self.beendet = True
        if rest.strip():
            self.quelle.put(rest.strip())
        self.quelle.close()


class _SatzQuelle:
    """Saetze, die waehrend des Sendens noch nachkommen (None = Ende)."""
    def __init__(self):
        self.q: asyncio.Queue = asyncio.Queue()

    def put(self, t: str):
        self.q.put_nowait(t)

    def close(self):
        self.q.put_nowait(None)

# In welchem Raum gerade gehandelt wird (03.11., Einstellungen je Raum):
# _bot_cfg() legt voice.bot.raeume[Raum] ueber die Grundwerte. "" = kein Raum
# (Admin-Seite, Tagesprogramm, Status) -> Grundwerte wie bisher.
_BOT_RAUM: contextvars.ContextVar[str] = contextvars.ContextVar("frn_bot_raum", default="")

try:
    from frn_transcription import TranscriptionPipeline, transcribe_wav
    _TRANSCRIPTION_AVAILABLE = True
except ImportError:
    _TRANSCRIPTION_AVAILABLE = False

try:
    import frn_konten as _konten   # zentrale FRN-Konten (2026-11-09)
except Exception:
    _konten = None

try:
    import frn_archive as _archive
    _archive.init_db()
    _ARCHIVE_AVAILABLE = True
except Exception:
    _ARCHIVE_AVAILABLE = False

log = logging.getLogger("frn_tx")

# Laufzeit-Daten (Notizbuch-Vorschlaege, Nachrichten, Rueckblick, Stimmproben,
# Tokens ...). Ohne FRN_DATEN wie bisher neben dem Programm; im Docker-Image
# zeigt es auf ein Volume, sonst waeren die Daten nach jedem Neubau weg.
_DATEN = Path(os.environ.get("FRN_DATEN") or Path(__file__).parent)

# ── FRN protocol constants ──────────────────────────────────────────────────
FRN_PROTO_VERSION = "2014003"
FRN_TYPE_PC_ONLY  = "2"
FRN_TYPE_GATEWAY  = "1"
# Beschreibung wie der aktuelle Java-FRN_Client (V 5.03.3, Build 2026.02.21):
# "[jCLNT <Version>] " + Description aus frnconsole-default.cfg (22.12.)
FRN_CLIENT_DS     = "[jCLNT 5.03.3] Java FRN Client (Windows+Linux)"
MARKER_KEEPALIVE  = 0x00
MARKER_TX_APPROVE = 0x01
MARKER_SOUND      = 0x02
# Abkuerzungen, deren Punkt vor einem Grossbuchstaben KEIN Satzende ist (_xtts_text)
XTTS_ABKUERZUNGEN = {"dr", "nr", "st", "hr", "fr", "prof", "bzw", "usw", "ca",
                     "vgl", "ggf", "inkl", "evtl", "bspw", "etc", "tel", "str"}
MARKER_CLIENTS    = 0x03
MARKER_MESSAGE    = 0x04
MARKER_NETWORKS   = 0x05
MARKER_ADMIN_LIST = 0x06
MARKER_ACCESS_LIST= 0x07
MARKER_BAN        = 0x08
MARKER_MUTE       = 0x09
MARKER_ACCESS_MODE= 0x0A
GSM_OPT_WAV49     = 4

LINE_LIST_MARKERS = frozenset({
    MARKER_NETWORKS, MARKER_ADMIN_LIST, MARKER_ACCESS_LIST,
    MARKER_BAN, MARKER_MUTE, MARKER_ACCESS_MODE,
})

AUDIO_PACKET_SIZE  = 325
PCM_PACKET_SAMPLES = 1600
PCM_PACKET_BYTES   = 3200
KEEPALIVE_INTERVAL = 2.0


# ── GSM Encoder ─────────────────────────────────────────────────────────────

class GSMEncoder:
    """Encode PCM s16le → WAV49 GSM using libgsm."""

    def __init__(self):
        lib_path = ctypes.util.find_library("gsm")
        if not lib_path:
            for p in ("/usr/lib/aarch64-linux-gnu/libgsm.so.1",
                      "/usr/lib/x86_64-linux-gnu/libgsm.so.1",
                      "/usr/lib/libgsm.so.1"):
                if os.path.exists(p):
                    lib_path = p
                    break
        if not lib_path:
            raise RuntimeError("libgsm not found — install libgsm1")

        lib = ctypes.CDLL(lib_path)
        lib.gsm_create.restype  = ctypes.c_void_p
        lib.gsm_create.argtypes = []
        lib.gsm_encode.restype  = None
        lib.gsm_encode.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p]
        lib.gsm_option.restype  = ctypes.c_int
        lib.gsm_option.argtypes = [ctypes.c_void_p, ctypes.c_int,
                                   ctypes.POINTER(ctypes.c_int)]
        lib.gsm_destroy.restype  = None
        lib.gsm_destroy.argtypes = [ctypes.c_void_p]
        self.lib    = lib
        self.handle = lib.gsm_create()
        if not self.handle:
            raise RuntimeError("gsm_create() failed")

        val = ctypes.c_int(1)
        lib.gsm_option(self.handle, GSM_OPT_WAV49, ctypes.byref(val))

    def encode_packet(self, pcm_bytes: bytes) -> bytes:
        """Encode 3200 bytes PCM s16le (1600 samples @ 8 kHz) → 325 bytes WAV49."""
        if not self.handle:   # nach close(): libgsm mit NULL = Segfault des ganzen Servers
            raise RuntimeError("GSM-Encoder geschlossen")
        if len(pcm_bytes) < PCM_PACKET_BYTES:
            pcm_bytes = pcm_bytes + b"\x00" * (PCM_PACKET_BYTES - len(pcm_bytes))
        else:
            pcm_bytes = pcm_bytes[:PCM_PACKET_BYTES]

        out = bytearray(325)
        for pair in range(5):
            s = pair * 2 * 320
            dst1 = ctypes.create_string_buffer(33)
            src1 = ctypes.create_string_buffer(pcm_bytes[s:s + 320], 320)
            self.lib.gsm_encode(self.handle,
                                ctypes.cast(src1, ctypes.c_void_p),
                                ctypes.cast(dst1, ctypes.c_void_p))
            dst2 = ctypes.create_string_buffer(33)
            src2 = ctypes.create_string_buffer(pcm_bytes[s + 320:s + 640], 320)
            self.lib.gsm_encode(self.handle,
                                ctypes.cast(src2, ctypes.c_void_p),
                                ctypes.cast(dst2, ctypes.c_void_p))
            base = pair * 65
            out[base:base + 32]      = dst1.raw[:32]
            out[base + 32:base + 65] = dst2.raw[:33]

        return bytes(out)

    def close(self):
        if self.handle:
            self.lib.gsm_destroy(self.handle)
            self.handle = None


# ── GSM Decoder ─────────────────────────────────────────────────────────────

class GSMDecoder:
    """Decode WAV49 GSM → PCM s16le using libgsm.

    WAV49 packs two GSM frames into 65 bytes:
      even half: 32 bytes  → 160 samples (320 bytes PCM)
      odd  half: 33 bytes  → 160 samples (320 bytes PCM)
    One 325-byte FRN packet = 5 pairs = 3200 bytes PCM @ 8 kHz mono.
    """

    def __init__(self):
        lib_path = ctypes.util.find_library("gsm")
        if not lib_path:
            for p in ("/usr/lib/aarch64-linux-gnu/libgsm.so.1",
                      "/usr/lib/x86_64-linux-gnu/libgsm.so.1",
                      "/usr/lib/libgsm.so.1"):
                if os.path.exists(p):
                    lib_path = p
                    break
        if not lib_path:
            raise RuntimeError("libgsm not found — install libgsm1")

        lib = ctypes.CDLL(lib_path)
        lib.gsm_create.restype  = ctypes.c_void_p
        lib.gsm_create.argtypes = []
        lib.gsm_decode.restype  = ctypes.c_int
        lib.gsm_decode.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p]
        lib.gsm_option.restype  = ctypes.c_int
        lib.gsm_option.argtypes = [ctypes.c_void_p, ctypes.c_int,
                                   ctypes.POINTER(ctypes.c_int)]
        lib.gsm_destroy.restype  = None
        lib.gsm_destroy.argtypes = [ctypes.c_void_p]
        self.lib    = lib
        self.handle = lib.gsm_create()
        if not self.handle:
            raise RuntimeError("gsm_create() failed")
        val = ctypes.c_int(1)
        lib.gsm_option(self.handle, GSM_OPT_WAV49, ctypes.byref(val))

    def decode_packet(self, wav49: bytes) -> bytes:
        """Decode 325 bytes WAV49 → 3200 bytes PCM s16le.

        WAV49 per-pair layout (65 bytes total):
          bytes [base   : base+33]  → even frame (33 bytes for gsm_decode)
          bytes [base+33 : base+65] → odd  frame (32 bytes, padded to 33 for gsm_decode)

        Note: the encoder stores 32 bytes for the even half and 33 for the odd half,
        but the first byte of the odd region is the 33rd byte consumed by the even decode.
        """
        if not self.handle:
            raise RuntimeError("GSM-Decoder geschlossen")
        if len(wav49) < 325:
            wav49 = bytes(wav49) + b"\x00" * (325 - len(wav49))
        out = bytearray(3200)
        for pair in range(5):
            base = pair * 65
            # even decode reads 33 bytes starting at base
            src1 = ctypes.create_string_buffer(bytes(wav49[base:base + 33]), 33)
            dst1 = ctypes.create_string_buffer(320)
            self.lib.gsm_decode(self.handle,
                                ctypes.cast(src1, ctypes.c_void_p),
                                ctypes.cast(dst1, ctypes.c_void_p))
            # odd decode reads 32 bytes starting at base+33 (pad to 33 for safety)
            src2 = ctypes.create_string_buffer(
                bytes(wav49[base + 33:base + 65]) + b"\x00", 33)
            dst2 = ctypes.create_string_buffer(320)
            self.lib.gsm_decode(self.handle,
                                ctypes.cast(src2, ctypes.c_void_p),
                                ctypes.cast(dst2, ctypes.c_void_p))
            out[pair * 640:pair * 640 + 320]       = dst1.raw
            out[pair * 640 + 320:pair * 640 + 640] = dst2.raw
        return bytes(out)

    def close(self):
        if self.handle:
            self.lib.gsm_destroy(self.handle)
            self.handle = None


# ── FRN TX Room ──────────────────────────────────────────────────────────────

class FRNTXRoom:
    """Persistent FRN connection for one room (TX only)."""

    def __init__(self, name: str, frn_server: str, frn_port: int,
                 email: str, password: str, callsign: str):
        self.name     = name
        self.server   = frn_server
        self.port     = frn_port
        self.email    = email
        self.password = password
        self.callsign = callsign
        self.stream_aus = False   # nur Docker: Empfang aus (siehe _RUNNER)
        self.aus      = False   # Ausschalter (22.12.): keine Verbindung, kein Senden

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected       = False
        self._tx_lock         = asyncio.Lock()
        self._connect_lock    = asyncio.Lock()
        self._trenn_nr        = 0     # +1 je disconnect(): erkennt Trennen waehrend des Logins
        self._keepalive_task: asyncio.Task | None = None
        self._reader_task:    asyncio.Task | None = None
        self._tx_approved     = asyncio.Event()
        self._rx_letzt        = 0.0  # letztes empfangenes Sprachpaket (request_tx)
        self._rx_sp           = ""   # wer gerade spricht (Anzeige auf der TX-Seite)
        self._rx_sp_task      = None
        self._encoder         = GSMEncoder()
        self._pcm_buf         = b""
        self._clients: list   = []   # last received MARKER_CLIENTS list
        self._rx_clients: set = set()   # WebSocket connections for RX audio
        self._chat_clients: set = set() # WebSocket connections for chat messages
        self._recorder        = None    # SessionRecorder (gesetzt nach load_config)
        self.on_message       = None    # callback(sender, text, room_name)
        self.on_rx_audio      = None    # callback(room_name) je Audiopaket (Vorwaermen)
        # Ein Konto (22.12.): relay=True -> die Verbindung steht dauerhaft und
        # reicht alles Empfangene an frn-stream@<mount> weiter (Unix-Socket).
        self.relay            = False
        # Anmeldeangaben: ein Server mit Sysman prueft sie gegen die
        # Registrierung (cbfunk 22.12.: abweichend -> AL=BLOCK). Eigener
        # Server: die bisherigen Werte.
        self.land             = "DE"
        self.stadt            = "Stream"
        self.band             = "0"
        self.client_typ       = FRN_TYPE_PC_ONLY   # frn_zello.py: Gateway
        # Begruessung beim Betreten (22.12.): einmal sagen, wenn der Raum
        # (wieder) betreten wird; eintritt_gesagt merkt den gesagten Text.
        self.eintritt_gruss   = ""
        self.eintritt_gesagt  = ""
        # ... und nach ein paar eigenen Spruechen wieder in den Hintergrund:
        # Abschiedssatz, danach im Raum nur noch auf Ansprache.
        self.abschied_text    = ""
        self.abschied_nach    = 3
        self.abschied_ab      = 0.0     # >0: Begruessung gesagt, Abschied steht aus
        self._relay_ziele: set = set()  # asyncio.StreamWriter der Stream-Prozesse
        self._relay_liste     = b""     # letzte rohe Teilnehmerliste fuer neue Leser
        try:
            self._gsm_dec = GSMDecoder()
        except RuntimeError as e:
            log.warning("GSM decoder unavailable: %s — RX stream disabled", e)
            self._gsm_dec = None

    async def ensure_connected(self):
        """Verbinden und einloggen. Serialisiert und erst nach erfolgreichem
        Login als verbunden markiert (2026-10-19 Review-Funde): vorher stand
        _connected schon vor dem Handshake auf True -- brach der ab (Timeout,
        wait_for-Abbruch, AL!=OK), blieb der Raum ohne Leser "verbunden" und
        jedes PTT lief bis zum Neustart ins Leere. Parallele Aufrufer bauten
        zudem doppelte Logins auf, und Leser/Keepalive einer alten Verbindung
        ueberlebten den Neuaufbau."""
        if self.aus:
            raise RuntimeError(f"Raum {self.name} ist ausgeschaltet")
        if self._connected:
            return
        async with self._connect_lock:
            if self._connected:
                return
            await self._alte_verbindung_abbauen()
            trenn_nr = self._trenn_nr
            # disconnect() gibt die GSM-Handles frei -- fuer Wiederverbindung neu
            if not self._encoder.handle:
                self._encoder = GSMEncoder()
            if self._gsm_dec is not None and not self._gsm_dec.handle:
                self._gsm_dec = GSMDecoder()
            log.info("[%s] Connecting to %s:%d …", self.name, self.server, self.port)
            reader, writer = await asyncio.open_connection(self.server, self.port)
            try:
                ct = (
                    f"CT:"
                    f"<VX>{FRN_PROTO_VERSION}</VX>"
                    f"<EA>{self.email}</EA>"
                    f"<PW>{self.password}</PW>"
                    f"<ON>{self.callsign}</ON>"
                    f"<CL>{self.client_typ}</CL>"
                    f"<BC>{self.band}</BC>"
                    f"<DS>{FRN_CLIENT_DS}</DS>"
                    f"<NN>{self.land}</NN>"
                    f"<CT>{self.stadt}</CT>"
                    f"<NT>{self.name}</NT>"
                    f"\r\n"
                )
                writer.write(ct.encode())
                await writer.drain()

                version    = await asyncio.wait_for(reader.readline(), timeout=10)
                result_raw = await asyncio.wait_for(reader.readline(), timeout=10)
                result     = result_raw.decode(errors="replace")
                m  = re.search(r"<AL>(.*?)</AL>", result)
                al = m.group(1) if m else "?"
                if al not in ("OK", "ADMIN", "OWNER", "NETOWNER"):
                    raise ConnectionError(f"FRN login failed: AL={al}")
                log.info("[%s] FRN login OK (AL=%s)", self.name, al)

                writer.write(b"RX0\r\n")
                await writer.drain()
                # Waehrend des Logins getrennt (Raum geloescht, Logout)? Dann
                # nicht doch noch "verbunden" -- mit geschlossenem Encoder und
                # verwaister FRN-Anmeldung (2026-10-19 Review-Fund)
                if self._trenn_nr != trenn_nr:
                    raise ConnectionError("waehrend des Logins getrennt")
            except BaseException:
                writer.close()   # kein haengender Socket bei Fehler/Abbruch
                raise

            self._reader, self._writer = reader, writer
            self._connected = True
            self._tx_approved.clear()
            self._keepalive_task = asyncio.create_task(self._keepalive_loop())
            self._reader_task    = asyncio.create_task(self._reader_loop())

    async def _alte_verbindung_abbauen(self):
        for t in (self._keepalive_task, self._reader_task):
            if t and not t.done():
                t.cancel()
        self._keepalive_task = None
        self._reader_task    = None
        if self._writer:
            try:
                self._writer.close()
            except Exception:
                pass
        self._writer = None
        self._reader = None

    async def disconnect(self):
        # Alles, was zur Verbindung gehoert, SOFORT (vor dem ersten await)
        # abhaengen und erst danach in Ruhe schliessen. Vorher wurden Felder
        # nach den awaits zurueckgesetzt und die Encoder am Ende ein zweites
        # Mal freigegeben -- verband sich der Raum in dieser Luecke neu, traf
        # das die NEUE Verbindung und ihren Encoder (2026-10-19 Review-Fund).
        self._trenn_nr += 1
        self._connected = False
        # Native GSM-Codec-Handles (gsm_create()) freigeben -- werden vom
        # Python-GC NICHT automatisch verwaltet (2026-08-19 Review-Fund).
        # ensure_connected legt sie beim naechsten Verbinden neu an.
        self._encoder.close()
        if self._gsm_dec:
            self._gsm_dec.close()
        for t in (self._keepalive_task, self._reader_task):
            if t:
                t.cancel()
        self._keepalive_task = None
        self._reader_task    = None
        writer, self._writer, self._reader = self._writer, None, None
        rx_clients = list(self._rx_clients)
        self._rx_clients.clear()
        if writer:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
        # Close all RX WebSocket listeners
        for ws in rx_clients:
            try:
                await ws.close()
            except Exception:
                pass

    async def send_text(self, text: str):
        """Send a text message to the FRN room."""
        if not self._writer or self._writer.is_closing():
            return
        # Zeilenumbrueche und Tag-Klammern raus: der Text landet roh in der
        # Protokollzeile, ein \r\n darin schleuste sonst beliebige FRN-Befehle
        # (TX0, Sperren) ueber unsere Verbindung ein (2026-10-19 Review-Fund).
        text = re.sub(r"[\r\n]+", " ", str(text)).replace("<", "‹").replace(">", "›")
        try:
            # <MS>, Windows-1252 (23.12. am Server geprueft). Das alte Format
            # mit <TM> liess ihn die Verbindung trennen.
            msg = f"TM:<ID></ID><MS>{text}</MS>\r\n"
            self._writer.write(msg.encode("cp1252", errors="replace"))
            await self._writer.drain()
        except Exception as e:
            log.debug("[%s] send_text error: %s", self.name, e)

    async def _keepalive_loop(self):
        try:
            while self._connected:
                await asyncio.sleep(KEEPALIVE_INTERVAL)
                if self._writer and not self._writer.is_closing():
                    self._writer.write(b"P\r\n")
                    await self._writer.drain()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.warning("[%s] Keepalive: %s", self.name, e)
            self._connected = False

    @staticmethod
    def _parse_xml_tags(text: str) -> dict:
        result = {}
        for m in re.finditer(r"<(\w+)>(.*?)(?:</\1>)?(?=<\w+>|$)", text):
            result[m.group(1)] = m.group(2)
        return result

    def _try_parse_messages(self, buf: bytes):
        """MARKER_MESSAGE (0x04): Zeilenzahl, dann je Nachricht drei Zeilen --
        Client-ID des Absenders, Text, "A" (an alle) oder "P" (privat).
        Der Text ist frei waehlbar und wird nie nach Tags durchsucht; den
        Namen gibt die Teilnehmerliste zur ID.

        Returns (messages_list, remaining_buf) on success,
        or       (None,         original_buf)  if more data is needed.
        """
        orig = buf
        if not buf or buf[0] != MARKER_MESSAGE:
            return None, orig
        buf = buf[1:]
        idx = buf.find(b"\r\n")
        if idx < 0:
            return None, orig
        try:
            count = int(buf[:idx].decode(errors="replace").strip())
        except ValueError:
            count = 0
        buf = buf[idx + 2:]
        zeilen = []
        for _ in range(count):
            idx = buf.find(b"\r\n")
            if idx < 0:
                return None, orig
            zeilen.append(buf[:idx])
            buf = buf[idx + 2:]
        messages = []
        for i in range(0, len(zeilen) - 1, 3):
            cid = zeilen[i].decode(errors="replace").strip()
            try:
                text = zeilen[i + 1].decode("utf-8")
            except UnicodeDecodeError:
                text = zeilen[i + 1].decode("cp1252", errors="replace")
            name = next((c.get("ON", "") for c in self._clients if c.get("ID") == cid), "")
            messages.append({"ON": name or "?", "TM": text.strip(),
                             "privat": zeilen[i + 2:i + 3] == [b"P"],
                             "eigen": bool(name) and name == self.callsign})
        return messages, buf

    def _try_parse_clients(self, buf: bytes):
        """Try to parse a MARKER_CLIENTS (0x03) block from buf.

        Returns (clients_list, remaining_buf) on success,
        or       (None,         original_buf) if more data is needed.
        """
        orig = buf
        if not buf or buf[0] != MARKER_CLIENTS:
            return None, orig
        buf = buf[1:]
        if len(buf) < 2:
            return None, orig
        buf = buf[2:]               # 2 extra bytes after marker
        idx = buf.find(b"\r\n")
        if idx < 0:
            return None, orig
        try:
            count = int(buf[:idx].decode(errors="replace").strip())
        except ValueError:
            return None, orig
        buf = buf[idx + 2:]
        clients = []
        for _ in range(count):
            idx = buf.find(b"\r\n")
            if idx < 0:
                return None, orig   # incomplete — wait for more data
            line = buf[:idx].decode(errors="replace")
            buf  = buf[idx + 2:]
            parsed = self._parse_xml_tags(line)
            if parsed:
                clients.append(parsed)
        return clients, buf

    @staticmethod
    def _try_parse_line_list(buf: bytes):
        """Skip a count-prefixed line-list packet (marker byte already included).

        Returns remaining_buf on success, or None if more data is needed.
        """
        if not buf:
            return None
        buf = buf[1:]  # skip marker
        idx = buf.find(b"\r\n")
        if idx < 0:
            return None
        try:
            count = int(buf[:idx].decode(errors="replace").strip())
        except ValueError:
            count = 0
        buf = buf[idx + 2:]
        for _ in range(count):
            idx = buf.find(b"\r\n")
            if idx < 0:
                return None
            buf = buf[idx + 2:]
        return buf

    def _relay(self, teil: bytes):
        """Ganze Protokolleinheiten an die Stream-Prozesse weitergeben."""
        for w in list(self._relay_ziele):
            try:
                if w.is_closing() or w.transport.get_write_buffer_size() > 1_000_000:
                    self._relay_ziele.discard(w)
                    w.close()
                    continue
                w.write(teil)
            except Exception:
                self._relay_ziele.discard(w)

    def _relay_eigener_ton(self, wav49: bytes):
        """Eigene Sendung: der FRN-Server schickt sie uns nicht zurueck, der
        Stream soll sie aber haben (Zuhoerer, Archiv). Index 0xFFFF = "@tx"."""
        if self._relay_ziele and len(wav49) == AUDIO_PACKET_SIZE:
            self._relay(bytes([MARKER_SOUND]) + b"\xff\xff" + wav49)

    async def _reader_loop(self):
        buf = b""
        reader = self._reader
        try:
            while self._connected and self._reader is reader and reader:
                data = await reader.read(4096)
                if not data:
                    log.warning("[%s] FRN server closed connection", self.name)
                    if self._reader is reader:
                        self._connected = False
                    break
                buf += data

                # Consume as much of the buffer as possible
                progress = True
                while progress and buf:
                    progress = False
                    marker = buf[0]
                    vorher = buf

                    if marker == MARKER_KEEPALIVE:          # 0x00 — single byte
                        buf = buf[1:]
                        progress = True

                    elif marker == MARKER_TX_APPROVE:       # 0x01 — 3 bytes total
                        if len(buf) < 3:
                            break
                        buf = buf[3:]
                        self._tx_approved.set()
                        progress = True

                    elif marker == MARKER_SOUND:            # 0x02 — 1+2+325 = 328 bytes
                        if len(buf) < 328:
                            break
                        self._rx_letzt = time.time()
                        try:
                            self._rx_sprecher_pruefen(buf[1:3])
                        except Exception as e:
                            log.debug("[%s] rx_sprecher: %s", self.name, e)
                        if self.on_rx_audio:
                            try:
                                self.on_rx_audio(self.name)
                            except Exception as e:
                                log.debug("[%s] on_rx_audio: %s", self.name, e)
                        if self._gsm_dec and (self._rx_clients or self._recorder):
                            wav49 = buf[3:328]
                            try:
                                pcm = self._gsm_dec.decode_packet(bytes(wav49))
                                if self._rx_clients:
                                    asyncio.create_task(self._broadcast_rx(pcm))
                                if self._recorder:
                                    # Position in der Client-Liste, gezaehlt ab 1
                                    # (verifiziert, siehe frn_stream.py/README)
                                    client_idx = struct.unpack(">H", buf[1:3])[0]
                                    if 1 <= client_idx <= len(self._clients):
                                        speaker = self._clients[client_idx - 1].get("ON", "")
                                    else:
                                        speaker = next(
                                            (c.get("ON", "") for c in self._clients
                                             if c.get("ON")), ""
                                        )
                                    self._recorder.feed(pcm, speaker)
                            except Exception as e:
                                log.debug("[%s] GSM decode error: %s", self.name, e)
                        buf = buf[328:]
                        progress = True

                    elif marker == MARKER_CLIENTS:          # 0x03 — variable length
                        clients, new_buf = self._try_parse_clients(buf)
                        if clients is not None:
                            self._clients = clients
                            asyncio.create_task(self._dispatch_clients())
                            buf = new_buf
                            progress = True
                        else:
                            break                           # need more data

                    elif marker == MARKER_MESSAGE:          # 0x04 — text message
                        messages, new_buf = self._try_parse_messages(buf)
                        if messages is not None:
                            buf = new_buf
                            progress = True
                            for msg in messages:
                                sender = msg.get("ON", "")
                                text   = msg.get("TM", "")
                                # Eigene Nachrichten kommen vom Server zurueck;
                                # Anzeige und Archiv hat der Absender schon
                                if sender and text and not msg.get("eigen"):
                                    asyncio.create_task(
                                        self._dispatch_message(sender, text))
                                    if self.on_message and not msg.get("privat"):
                                        asyncio.create_task(
                                            self.on_message(sender, text, self.name))
                                    if _ARCHIVE_AVAILABLE and not msg.get("privat"):
                                        try:
                                            _archive.add_chat_message(self.name, sender, text)
                                        except Exception:
                                            pass
                        else:
                            break                           # need more data

                    elif marker in LINE_LIST_MARKERS:   # 0x05–0x0A — count+lines
                        new_buf = self._try_parse_line_list(buf)
                        if new_buf is not None:
                            buf = new_buf
                            progress = True
                        else:
                            break                           # need more data

                    else:
                        buf = buf[1:]                       # skip truly unknown byte
                        progress = True

                    if progress and (self.relay or self._relay_ziele):
                        teil = vorher[:len(vorher) - len(buf)]
                        if marker == MARKER_CLIENTS:
                            self._relay_liste = teil
                        if self._relay_ziele:
                            self._relay(teil)

        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.debug("[%s] Reader: %s", self.name, e)
            self._connected = False

    async def _broadcast_rx(self, pcm: bytes):
        """Send decoded PCM bytes to all connected RX WebSocket listeners.

        Sends run concurrently with a per-client timeout: a stalled listener
        (e.g. an iOS device frozen on lock screen with a full write buffer)
        would otherwise block on send_bytes without ever raising, piling up
        hanging tasks. On timeout/error the client is dropped and closed.
        """
        clients = list(self._rx_clients)
        if not clients:
            return

        async def _send(ws):
            try:
                await asyncio.wait_for(ws.send_bytes(pcm), timeout=2.0)
                return None
            except Exception:
                return ws

        results = await asyncio.gather(*(_send(ws) for ws in clients))
        dead = {ws for ws in results if ws is not None}
        if dead:
            self._rx_clients -= dead
            for ws in dead:
                try:
                    await ws.close()
                except Exception:
                    pass

    async def _dispatch_message(self, sender: str, text: str):
        """Broadcast an incoming FRN text message to all connected chat clients."""
        payload = {"type": "chat", "from": sender, "text": text}
        dead = set()
        for ws in list(self._chat_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.add(ws)
        self._chat_clients -= dead

    def _rx_sprecher_pruefen(self, idx_bytes: bytes):
        """Name des Sprechers aus dem Sprachpaket; bei Wechsel an die TX-Seiten melden."""
        if not self._chat_clients:
            return
        idx = struct.unpack(">H", idx_bytes)[0]
        name = ""
        if 1 <= idx <= len(self._clients):
            name = self._clients[idx - 1].get("ON", "") or ""
        if name and name != self._rx_sp:
            self._rx_sp = name
            asyncio.create_task(self._sende_rx_sprecher(name))
        if name and (self._rx_sp_task is None or self._rx_sp_task.done()):
            self._rx_sp_task = asyncio.create_task(self._rx_sprecher_ende())

    async def _rx_sprecher_ende(self):
        """Nach 1,2 s ohne Sprachpaket die Anzeige leeren."""
        while time.time() - self._rx_letzt < 1.2:
            await asyncio.sleep(0.4)
        self._rx_sp = ""
        await self._sende_rx_sprecher("")

    async def _sende_rx_sprecher(self, name: str, typ: str = "rx_speaker"):
        payload = {"type": typ, "name": name}
        dead = set()
        for ws in list(self._chat_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.add(ws)
        self._chat_clients -= dead

    async def _dispatch_clients(self):
        """Broadcast current client list to all connected WS clients."""
        clients = [
            {"callsign": c.get("ON", "?"), "desc": c.get("DS", ""), "type": c.get("CL", "2")}
            for c in self._clients
        ]
        payload = {"type": "clients", "clients": clients}
        dead = set()
        for ws in list(self._chat_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.add(ws)
        self._chat_clients -= dead

    # Der FRN-Server merkt sich ein TX0 bei belegtem Kanal NICHT (16.10.: seit
    # 01.10. 59x Freigabe nach < 1 s, 19x nie, keine einzige nach 2-15 s --
    # obwohl in den Wartefenstern 4-6 s freie Luecken lagen). Daher TX0
    # wiederholen, sobald der Kanal so lange still ist.
    _TX_FREI_S = 1.5
    _TX_WIEDERHOL_S = 2.0   # > laengste beobachtete Freigabe-Verzoegerung (1.1 s)

    async def request_tx(self, timeout: float = 30.0, abbruch=None, sofort: bool = False) -> bool:
        """abbruch: optional, wird beim Warten geprueft; True = nicht mehr senden.
        sofort: erstes TX0 ohne die Kanalruhe abzuwarten (Sendetaste im Browser --
        der Mensch entscheidet selbst, wann er drueckt); Wiederholungen wie sonst."""
        if not self._connected:
            await self.ensure_connected()
        self._tx_approved.clear()
        ende = time.time() + timeout
        gesendet = 0.0
        try:
            while True:
                jetzt = time.time()
                if abbruch and abbruch():
                    if gesendet and self._writer:
                        try:
                            self._writer.write(b"RX0\r\n")
                            await self._writer.drain()
                        except Exception:
                            pass
                    return False
                if self._writer is None:      # Raum inzwischen getrennt
                    log.warning("[%s] TX-Anfrage abgebrochen: Verbindung getrennt", self.name)
                    return False
                if ((jetzt - self._rx_letzt >= self._TX_FREI_S or (sofort and not gesendet))
                        and jetzt - gesendet >= self._TX_WIEDERHOL_S):
                    if gesendet:
                        log.info("[%s] TX0 wiederholt (Kanal seit %.1fs frei)",
                                 self.name, jetzt - self._rx_letzt)
                    self._writer.write(b"TX0\r\n")
                    await self._writer.drain()
                    gesendet = jetzt
                rest = ende - time.time()
                if rest <= 0:
                    raise asyncio.TimeoutError
                try:
                    await asyncio.wait_for(self._tx_approved.wait(), timeout=min(0.5, rest))
                    self._pcm_buf = b""
                    return True
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            # PTT losgelassen, bevor die Genehmigung kam: TX0 zuruecknehmen,
            # sonst haengt die Anfrage beim Server (2026-10-19 Review-Fund)
            if gesendet and self._writer:
                try:
                    self._writer.write(b"RX0\r\n")
                except Exception:
                    pass
            raise
        except asyncio.TimeoutError:
            log.warning("[%s] TX approve timeout (%.0fs)%s", self.name, timeout,
                        "" if gesendet else " -- Kanal die ganze Zeit belegt")
            # Send RX0 to cancel the pending TX request on the server side
            if gesendet:
                try:
                    self._writer.write(b"RX0\r\n")
                    await self._writer.drain()
                except Exception:
                    pass
            return False

    async def send_pcm(self, pcm_chunk: bytes):
        if not self._connected or not self._writer:
            return
        self._pcm_buf += pcm_chunk
        while len(self._pcm_buf) >= PCM_PACKET_BYTES:
            packet_pcm    = self._pcm_buf[:PCM_PACKET_BYTES]
            self._pcm_buf = self._pcm_buf[PCM_PACKET_BYTES:]
            wav49 = self._encoder.encode_packet(packet_pcm)
            self._writer.write(b"TX1\r\n" + wav49)
            self._relay_eigener_ton(wav49)
            await self._writer.drain()

    async def end_tx(self):
        if self._connected and self._writer:
            self._writer.write(b"RX0\r\n")
            await self._writer.drain()
        self._pcm_buf = b""

    def to_dict(self) -> dict:
        return {
            "mount":      None,   # filled by TXServer
            "name":       self.name,
            "callsign":   self.callsign,
            "email":      self.email,
            "password":   self.password,
            "frn_server": self.server,
            "frn_port":   self.port,
            "connected":  self._connected,
        }


# ── Auth helpers ─────────────────────────────────────────────────────────────

_PBKDF2_ITERATIONS = 240_000   # OWASP-Empfehlung für PBKDF2-HMAC-SHA256

def hash_password(password: str) -> str:
    """Hash a password as 'pbkdf2_sha256$<iterations>$<salt_hex>$<hash_hex>'."""
    salt = secrets.token_bytes(16)
    dk   = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${_PBKDF2_ITERATIONS}${salt.hex()}${dk.hex()}"

def verify_password(password: str, stored: str) -> bool:
    """Constant-time verify. Accepts new PBKDF2 hashes and legacy bare SHA-256."""
    if not stored:
        return False
    if stored.startswith("pbkdf2_sha256$"):
        try:
            _, iters_s, salt_hex, hash_hex = stored.split("$")
            dk = hashlib.pbkdf2_hmac(
                "sha256", password.encode(), bytes.fromhex(salt_hex), int(iters_s))
            return secrets.compare_digest(dk.hex(), hash_hex)
        except (ValueError, TypeError):
            return False
    # Legacy: ungesalzenes SHA-256 (wird bei erfolgreichem Login migriert)
    legacy = hashlib.sha256(password.encode()).hexdigest()
    return secrets.compare_digest(legacy, stored)

def needs_rehash(stored: str) -> bool:
    """True wenn der gespeicherte Hash nicht das aktuelle PBKDF2-Format hat."""
    if not stored or not stored.startswith("pbkdf2_sha256$"):
        return True
    try:
        return int(stored.split("$")[1]) < _PBKDF2_ITERATIONS
    except (ValueError, IndexError):
        return True


# ── Server ───────────────────────────────────────────────────────────────────

def _cfg_atomar(pfad, disk) -> None:
    """config.json atomar schreiben (tmp-Datei + os.replace): ein Absturz
    oder Stromausfall mitten im Schreiben laesst sonst eine abgeschnittene
    Datei zurueck -- samt aller Einstellungen und Schluessel (Review 12.11.)."""
    pfad = Path(os.path.realpath(pfad))
    text = json.dumps(disk, indent=2, ensure_ascii=False) + "\n"
    tmp = pfad.with_name(pfad.name + ".tmp")
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        try:
            st = pfad.stat()
            os.chmod(tmp, st.st_mode & 0o7777)
            os.chown(tmp, st.st_uid, st.st_gid)
        except OSError:
            pass
        os.replace(tmp, pfad)
    except OSError as e:
        # z. B. einzeln eingebundene Datei (kein Umbenennen moeglich): wie frueher
        log.warning("config.json nicht atomar geschrieben (%s) -- schreibe direkt", e)
        try:
            os.unlink(tmp)
        except OSError:
            pass
        pfad.write_text(text, encoding="utf-8")


class TXServer:
    def __init__(self, args):
        self.args       = args
        self.cfg        = {}   # parsed config.json
        self.users: dict[str, dict] = {}
        self.tokens: dict[str, dict] = {}
        self.rooms: dict[str, FRNTXRoom] = {}
        # Persistente User-TX-Verbindungen (email+mount → FRNTXRoom)
        # bleiben zwischen PTT-Drücken am Leben → kein AL=BLOCK
        self._user_tx_conns: dict[tuple, "FRNTXRoom"] = {}
        # Pro E-Mail ein Lock, das den "vorhandene Verbindung pruefen /
        # Verbindungen in ANDEREN Raeumen derselben E-Mail trennen / neue
        # Verbindung anlegen"-Ablauf serialisiert. Ohne das konnten zwei
        # gleichzeitige Aktionen desselben Users (zwei Tabs/Raeume, oder ein
        # racender Logout) sich gegenseitig die gerade aufgebaute bzw.
        # AKTIV SENDENDE Verbindung wegreissen (2026-08-19 Review-Fund).
        # Pro E-Mail statt ein globales Lock, damit die (teils langsamen)
        # FRN-Verbindungsaufbauten verschiedener User sich nicht gegenseitig
        # blockieren -- das Anlegen selbst ist race-frei, weil zwischen dem
        # dict.get() und der Zuweisung kein await liegt.
        self._user_tx_locks: dict[str, asyncio.Lock] = {}
        self._users_path: Path | None = None
        self._rooms_path: Path | None = None
        self._tokens_path: Path = _DATEN / "tx_tokens.json"
        self._load_tokens()
        # Brute-Force-Schutz: Login-Fehlversuche pro Client-IP (Zeitstempel)
        self._login_fails: dict[str, list[float]] = {}
        # Auto-Antwort: Zeitpunkt des letzten Vorschlags pro Raum+User (Cooldown)
        self._auto_reply_last: dict[str, float] = {}
        # Chat-WS → Benutzername (für gezielte Auto-Antwort-Zustellung)
        self._ws_users: dict[int, str] = {}
        # KI-Funker: Transkript-Verlauf, Echo-Schutz und Belegt-Flag pro Raum
        self._room_hist: dict[str, list] = {}       # Raum → [(ts, wer, text), …]
        # Je Bot (_BOT_KONTEXT): last_reply (Raum → Zeit letzter Sendung),
        # anschluss (Raum → Anschluss-Antworten seit letztem Namensruf),
        # kurzruf (Raum → Zeit des letzten beantworteten Kurzrufs)
        self._bot_zust: dict[str, dict] = {}
        self._bot_own_tx: dict[str, list] = {}      # Raum → [(t0, t1, text), …], alle Bots
        self._bot_tx_wer: dict[float, str] = {}     # t0 einer eigenen Sendung → Bot-Name
        self._bot_protokoll_pfad = _DATEN / "bot_replies.jsonl"
        self._prompt_anker: dict = {}   # Raumname (sonst id(Verlauf)) -> ts des ersten Spruchs
        # Stiller Mitschreiber (2026-09-24): Vorschlaege, die erst nach
        # Freigabe im Web ins Notizbuch wandern. Eigene Datei statt config.json,
        # das sind Daten, keine Einstellungen.
        self._notiz_vorschlaege_pfad = _DATEN / "notiz_vorschlaege.json"
        self._mitschreiber_offen: dict[str, float] = {}   # Raum -> Treffer-ts (Lauf geplant)
        # Whisper-Verlaesslichkeit je Verlaufszeile (Schluessel: ts), fuer den
        # Vermerk "[schlecht verstanden]" im Prompt (2026-09-25).
        self._hist_konfidenz: dict[float, float] = {}
        self._mitschreiber_aufrufe: list[float] = []
        # Gedaechtnis ueber Neustarts retten (2026-09-17): 19 von 90
        # Vorstellungen seit 13.08. kamen direkt nach einem Dienst-Neustart,
        # weil diese drei Speicher nur im Arbeitsspeicher lagen.
        self._bot_state_path = _DATEN / "bot_state.json"
        self._tagesprogramm_pfad = _DATEN / "tagesprogramm.json"
        self._tagesprogramm: dict = {}
        self._tagesprogramm_laden()
        self._rueckblick_pfad = _DATEN / "tagesrueckblick.json"
        self._rueckblick: dict = {}
        self._rueckblick_laeuft = False
        self._rueckblick_laden()
        self._plaene_pfad = _DATEN / "plaene.json"
        self._plaene_laden()
        self._nachrichten_pfad = _DATEN / "nachrichten.json"
        self._nachrichten: list[dict] = []
        self._nachgang: dict[str, dict] = {}       # Raum → laufendes Gespraech mit Robert
        self._nachgang_bis: dict[str, float] = {}  # Raum → bis hierhin ausgewertet
        self._raum_eingang: dict[str, float] = {}          # Raum → letzter fremder Spruch
        self._nachrichten_laden()
        self._bot_state_pending = False
        self._bot_state_load()
        self._bot_busy: set[str] = set()
        self._spiel_hist_ab: dict[str, float] = {}   # Spielwiese: Verlauf erst ab hier
        # Begruessung, wenn nach laengerer Ruhe wieder Betrieb ist (2026-09-25)
        self._begruessung: dict[str, dict] = {}
        # Debug-Ablaufverfolgung: jede gehoerte Durchsage bekommt eine "Spur"
        # mit einzelnen Schritten (Aufnahme/Whisper/Bot-Trigger/LLM/TTS/
        # Senden), je mit Status (ok/warn/error/skip) + Zeitmessung, fuers
        # Debug-Panel im Admin-Bereich.
        self._debug_traces: collections.deque = collections.deque(maxlen=80)
        self._spiel_dbg: collections.deque = collections.deque(maxlen=40)   # Gespraechs-Debug
        try:
            with open(self._SPIEL_DBG_DATEI, encoding="utf-8") as f:
                for zeile in f.readlines()[-40:]:
                    self._spiel_dbg.appendleft(json.loads(zeile))
        except Exception:
            pass
        self._debug_trace_by_key: dict[tuple, dict] = {}
        # Sprecher-Erkennung (Speaker-ID) per Stimm-Embedding, siehe
        # _speaker_identify/_speaker_enroll. Enrollments (Name -> Liste von
        # 256-dim Embedding-Vektoren) liegen in einer eigenen Datei, nicht in
        # config.json (waere dort zu gross/unhandlich).
        self._speaker_enrollments_path = _DATEN / "speaker_enrollments.json"
        self._speaker_enrollments: dict[str, list[list[float]]] = {}
        self._speaker_quellen: dict[str, list[str]] = {}
        self._sprecher_details: dict[str, dict] = {}   # wav_path -> Ergebnis der Erkennung
        self._rx_zuletzt: dict[str, float] = {}        # Raum -> letztes empfangenes Audiopaket
        self._nachlegen_zuletzt: dict[str, float] = {} # Raum -> letztes Nachlegen (Robert <-> Susi)
        self._rx_offen: dict[str, float] = {}          # Raum -> Beginn der laufenden Durchsage (frn_stream)
        self._rx_ende: dict[str, float] = {}           # Raum -> zuletzt gemeldetes Durchsage-Ende
        self._rx_durchsagen: dict[str, list] = {}      # Raum -> (Beginn, Ende) der letzten Minuten
        self._tx_fenster: dict[str, list] = {}         # Raum -> [getastet, losgelassen] der eigenen Sendungen
        self._bot_vorgemerkt: dict[str, tuple] = {}    # Raum -> Ruf, der in einen laufenden Lauf fiel
        self._rx_puls: dict[str, float] = {}           # Raum -> letzte Meldung "laeuft noch" (frn_stream)
        self._speaker_letzte_pruefung: dict = {}
        self._load_speaker_enrollments()
        self._transcription_cfg: dict = {}   # von main() befuellt (config.ini [transcription])
        self._archive_busy_entries: set[int] = set()   # Doppel-Klick-Schutz fuer Zerlegen UND Zusammenfuehren

    # ── Debug-Ablaufverfolgung ──────────────────────────────────────────────

    # Aufnahmen aelter als das duerfen zwar noch verarbeitet werden (Archiv-
    # Rueckstau, siehe _process_meta_files -- absichtlich NEUESTE-ZUERST fuers
    # Archiv), bekommen aber KEINE Spur im Debug-Panel angelegt.
    _DEBUG_TRACE_MAX_AGE_S = 300

    def _debug_trace_get(self, room: str, ts: float) -> dict:
        """Liefert die Spur fuer (Raum, Aufnahme-Zeit), legt bei Bedarf neu an.
        ts wird gerundet, damit derselbe Aufruf aus verschiedenen Schritten
        (Whisper, Bot, LLM, TTS) dieselbe Spur trifft, auch wenn er den
        Zeitstempel als float minimal anders herumreicht.

        Alte Aufnahmen (aeltere als _DEBUG_TRACE_MAX_AGE_S) werden zwar wie
        gewohnt intern verfolgt (falls doch mal ein Schritt reinschreibt),
        aber NICHT in die sichtbare Anzeige-Deque eingehaengt -- sonst flutet
        ein nachgeholter Archiv-Rueckstau (z.B. nach einem Neustart,
        _recover_lost_meta) den knappen 80er-Speicher: der Rueckstau wird
        bewusst NEUESTE-ZUERST abgearbeitet, appendleft() wuerde dadurch aber
        gerade die relevanten frischen Eintraege zuerst wieder rauswerfen.
        Live entdeckt (2026-08-14): nach einer Rueckstau-Verarbeitung zeigte
        das Panel nur noch 2 Tage alte Eintraege, echte aktuelle Durchsagen
        vom selben Morgen fehlten komplett."""
        key = (room, round(ts, 1))
        tr = self._debug_trace_by_key.get(key)
        if tr is None:
            tr = {"room": room, "ts": ts, "started": time.time(),
                 "steps": [], "done": False, "total_s": None}
            self._debug_trace_by_key[key] = tr
            if time.time() - ts <= self._DEBUG_TRACE_MAX_AGE_S:
                self._debug_traces.appendleft(tr)
            # Key-Dict raeumen, sonst waechst es unbegrenzt (Anzeige-Deque
            # begrenzt sich selbst per maxlen, das Zuordnungs-Dict nicht)
            while len(self._debug_trace_by_key) > 200:
                self._debug_trace_by_key.pop(next(iter(self._debug_trace_by_key)), None)
        return tr

    def debug_trace_sprecher(self, room: str, ts: float, name: str, status: str, detail: str = ""):
        """Sprecher der Durchsage fuers Abzeichen im Ablauf. status: erkannt |
        bot | unbekannt | aus."""
        try:
            self._debug_trace_get(room, ts)["sprecher"] = {"name": name, "status": status, "detail": detail}
        except Exception as e:
            log.debug("debug_trace_sprecher: %s", e)

    def debug_trace_step(self, room: str, ts: float, name: str, status: str,
                         duration_s: float | None = None, detail: str = "",
                         final: bool = False, audio: str = ""):
        """Traegt einen Schritt in die Spur der Durchsage (room, ts) ein.
        status: "ok" (gruen) | "warn" (gelb) | "error" (rot) | "skip" (grau).
        final=True markiert die Spur als abgeschlossen (Gesamtzeit wird
        berechnet, keine weiteren Schritte werden erwartet).
        audio: Dateiname der zugehoerigen WAV-Aufnahme (nur Name, kein Pfad)
        -- macht den Schritt im Debug-Panel per Klick abspielbar."""
        try:
            tr = self._debug_trace_get(room, ts)
            tr["steps"].append({
                "name": name, "status": status,
                "duration_s": round(duration_s, 2) if duration_s is not None else None,
                "detail": (detail or "")[:400],
                "at": time.time(),
                "audio": Path(audio).name if audio else "",
            })
            if final:
                tr["done"] = True
                tr["total_s"] = round(time.time() - tr["started"], 2)
        except Exception as e:
            log.debug("debug_trace_step fehlgeschlagen: %s", e)

    # ── Token Persistenz ───────────────────────────────────────────────────

    def _load_tokens(self):
        """Lädt gespeicherte Tokens (überleben Server-Neustart)."""
        try:
            if self._tokens_path.exists():
                data = json.loads(self._tokens_path.read_text())
                now  = time.time()
                self.tokens = {
                    t: v for t, v in data.items()
                    if v.get("expires", 0) > now
                }
                log.info("Tokens geladen: %d aktive", len(self.tokens))
        except Exception as e:
            log.warning("Token-Load fehlgeschlagen: %s", e)

    def _save_tokens(self):
        """Speichert aktive Tokens auf Disk (FRN-Passwörter werden nicht gespeichert)."""
        try:
            safe = {t: {k: v for k, v in d.items() if k != "frn_password"}
                    for t, d in self.tokens.items()}
            self._tokens_path.write_text(
                json.dumps(safe, indent=2), encoding="utf-8"
            )
            self._tokens_path.chmod(0o600)   # Session-Tokens: nicht world-readable
        except Exception as e:
            log.warning("Token-Save fehlgeschlagen: %s", e)

    # ── Config loading ─────────────────────────────────────────────────────

    def load_config(self):
        path = Path(self.args.config) if self.args.config else None
        if path and path.exists():
            with open(path) as f:
                self.cfg = json.load(f)
            log.info("Config loaded from %s", path)
        # CLI args override config.json; config.json overrides defaults
        frn_cfg = self.cfg.get("frn", {})
        if not self.args.frn_server or self.args.frn_server == "localhost":
            self.args.frn_server = frn_cfg.get("server", self.args.frn_server)
        if self.args.frn_port == 10024:
            self.args.frn_port = frn_cfg.get("port", self.args.frn_port)
        tx_cfg = self.cfg.get("tx_server", {})
        if self.args.port == 8765:
            self.args.port = tx_cfg.get("port", self.args.port)
        if self.args.host == "0.0.0.0":
            self.args.host = tx_cfg.get("host", self.args.host)

    def load_users(self):
        path = Path(self.args.users)
        self._users_path = path
        if not path.exists():
            log.warning("Users file not found: %s", path)
            return
        with open(path) as f:
            data = json.load(f)
        for u in data.get("users", []):
            entry = {
                "callsign":     u.get("callsign", u["username"].upper()),
                "is_admin":     u.get("is_admin", False),
                "default_room": u.get("default_room", ""),
                "frn_only":     u.get("frn_only", False),
            }
            if not entry["frn_only"]:
                entry["password_hash"] = u["password_hash"]
            if u.get("voice"):
                entry["voice"] = u["voice"]
            if u.get("sprecher"):
                entry["sprecher"] = str(u["sprecher"]).strip()
            # E-Mail-Adressen case-insensitiv behandeln (sonst Duplikate Jkuphal/jkuphal)
            self.users[u["username"].lower()] = entry
        log.info("Loaded %d users", len(self.users))

    async def _handle_frn_command(self, sender: str, text: str, room_name: str):
        """Process !web commands received as FRN text messages."""
        if not text.strip().lower().startswith("!web"):
            return
        sender_is_admin = any(
            u.get("callsign", "").upper() == sender.upper() and u.get("is_admin")
            for u in self.users.values()
        )
        if not sender_is_admin:
            log.info("[FRN-CMD] %s tried !web but is not admin", sender)
            return

        room   = self.rooms.get(room_name)
        parts  = text.split()
        cmd    = parts[1].lower() if len(parts) > 1 else "help"
        log.info("[FRN-CMD] admin %s in '%s': %s", sender, room_name, text.strip())

        async def reply(msg):
            if room:
                await room.send_text(msg)

        # Benutzerverwaltung per Funk-Text ist raus (2026-10-19 Review-Fund):
        # Absender ist nur das <ON>-Feld, das sich jeder beim FRN-Login frei
        # gibt -- adduser/deluser liessen sich so faelschen, und "users"
        # schrieb alle E-Mail-Adressen in den Raum. Nur noch Lesebefehle.
        if cmd == "help":
            await reply("Befehle: help | rooms | status  (Benutzer: nur ueber die Weboberflaeche)")
        elif cmd in ("users", "adduser", "deluser"):
            await reply("Benutzerverwaltung nur noch ueber die Weboberflaeche.")
        elif cmd == "rooms":
            entries = [f"{m}={r.name}" for m, r in self.rooms.items()]
            await reply("Räume: " + (", ".join(entries) if entries else "—"))
        elif cmd == "status":
            entries = [f"{r.name}:{'OK' if r._connected else 'OFFLINE'}"
                       for r in self.rooms.values()]
            await reply(", ".join(entries) if entries else "keine Räume")
        else:
            await reply(f"Unbekannt: '{cmd}'. Tippe: !web help")

    def _set_room_callback(self, room: "FRNTXRoom"):
        room.on_message = self._handle_frn_command
        room.on_rx_audio = self._bot_vorwaermen_pruefen

    def load_rooms(self):
        path = Path(self.args.rooms)
        self._rooms_path = path
        if not path.exists():
            log.warning("Rooms file not found: %s", path)
            return
        with open(path) as f:
            data = json.load(f)
        for r in data.get("rooms", []):
            # Zentrale Konten gelten nur auf dem eigenen FRN-Server
            k = (self._zentral_tx_konto(r["mount"])
                 if self._ist_hauptserver(r.get("frn_server", self.args.frn_server),
                                          r.get("frn_port", self.args.frn_port)) else None)
            room = FRNTXRoom(
                name       = r["name"],
                frn_server = r.get("frn_server", self.args.frn_server),
                frn_port   = r.get("frn_port",   self.args.frn_port),
                email      = k["email"] if k else r["email"],
                password   = k["password"] if k else r.get("password", ""),
                callsign   = k["name"] if k else r["callsign"],
            )
            room.relay = bool(r.get("relay"))
            room.aus = bool(r.get("aus"))
            room.stream_aus = bool(r.get("stream_aus"))
            self._anmeldeangaben_setzen(room, r)
            room.eintritt_gruss = str(r.get("eintritt_gruss") or "").strip()
            room.eintritt_gesagt = str(r.get("eintritt_gesagt") or "").strip()
            room.abschied_text = str(r.get("abschied_text") or "").strip()
            try:
                room.abschied_nach = max(1, int(r.get("abschied_nach") or 3))
                room.abschied_ab = float(r.get("abschied_ab") or 0)
            except (TypeError, ValueError):
                pass
            self._set_room_callback(room)
            self.rooms[r["mount"]] = room
        log.info("Configured %d rooms: %s", len(self.rooms), list(self.rooms))

    def _save_users(self):
        if not self._users_path:
            return
        rows = []
        for uname, info in self.users.items():
            row = {
                "username":     uname,
                "callsign":     info["callsign"],
                "is_admin":     info.get("is_admin", False),
                "default_room": info.get("default_room", ""),
                "frn_only":     info.get("frn_only", False),
            }
            if not info.get("frn_only"):
                row["password_hash"] = info["password_hash"]
            if info.get("voice"):
                row["voice"] = info["voice"]
            rows.append(row)
        data = {"users": rows}
        with open(self._users_path, "w") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.write("\n")
        Path(self._users_path).chmod(0o600)   # Passwort-Hashes: nicht world-readable

    # (Feld in tx_rooms.json, Attribut, Standard)
    _ANMELDEANGABEN = (("frn_land", "land", "DE"), ("frn_stadt", "stadt", "Stream"),
                       ("frn_band", "band", "0"))

    def _anmeldeangaben_setzen(self, room: "FRNTXRoom", quelle: dict) -> None:
        for feld, attr, _std in self._ANMELDEANGABEN:
            v = quelle.get(feld)
            if isinstance(v, str) and v.strip():
                # keine Tag-Klammern/Zeilenumbrueche in die Protokollzeile
                setattr(room, attr, re.sub(r"[<>\r\n]", "", v.strip())[:60])

    @staticmethod
    def _zentral_tx_konto(mount: str) -> dict | None:
        """TX-Konto aus der zentralen Kontenliste (konten.json), sonst None."""
        try:
            k = _konten.fuer(mount, "tx") if _konten else None
        except Exception as e:
            log.warning("Zentrale Konten nicht lesbar: %s", e)
            return None
        return k if k and k.get("password") else None

    def _save_rooms(self):
        if not self._rooms_path:
            return
        rows = []
        for mount, r in self.rooms.items():
            row = {"mount": mount, "name": r.name, "callsign": r.callsign,
                   "email": r.email, "password": r.password,
                   "frn_server": r.server, "frn_port": r.port}
            if r.relay:
                row["relay"] = True
            if r.aus:
                row["aus"] = True
            if r.stream_aus:
                row["stream_aus"] = True
            for feld, attr, std in self._ANMELDEANGABEN:
                if getattr(r, attr) != std:
                    row[feld] = getattr(r, attr)
            if r.eintritt_gruss:
                row["eintritt_gruss"] = r.eintritt_gruss
            if r.eintritt_gesagt:
                row["eintritt_gesagt"] = r.eintritt_gesagt
            if r.abschied_text:
                row["abschied_text"] = r.abschied_text
                row["abschied_nach"] = r.abschied_nach
            if r.abschied_ab:
                row["abschied_ab"] = r.abschied_ab
            # Zentral verwaltet: Zugangsdaten nicht doppelt ablegen
            if self._zentral_tx_konto(mount) and self._ist_hauptserver(r.server, r.port):
                row.pop("password")
                row["konto"] = "zentral (konten.json)"
            rows.append(row)
        data = {"rooms": rows}
        with open(self._rooms_path, "w") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.write("\n")
        Path(self._rooms_path).chmod(0o600)   # enthaelt Passwoerter fremder Server

    # ── Token management ───────────────────────────────────────────────────

    TOKEN_LIFETIME = 86400   # 24 Stunden

    def _tokens_widerrufen(self, username: str, ausser: str = ""):
        weg = [t for t, v in self.tokens.items() if v.get("user") == username and t != ausser]
        for t in weg:
            del self.tokens[t]
        if weg:
            self._save_tokens()

    def _token_for(self, username: str) -> str:
        token = secrets.token_hex(24)
        u = self.users[username]
        self.tokens[token] = {
            "user":     username,
            "callsign": u["callsign"],
            "is_admin": u.get("is_admin", False),
            "expires":  time.time() + self.TOKEN_LIFETIME,
        }
        self._save_tokens()
        return token

    # ── Clips ──────────────────────────────────────────────────────────────

    _CLIPS_DIR = _DATEN / "clips"

    def _load_clips(self) -> list[dict]:
        """Load clip list from config.ini [clips] section."""
        import configparser
        ini = configparser.ConfigParser()
        ini_path = _DATEN / "config.ini"
        if not ini_path.exists():
            return []
        ini.read(ini_path, encoding="utf-8")
        if not ini.has_section("clips"):
            return []
        clips = []
        for clip_id, value in ini["clips"].items():
            if "|" in value:
                label, text = value.split("|", 1)
            else:
                label = text = value
            label = label.strip()
            text  = text.strip()
            if label and text:
                has_rec = (self._CLIPS_DIR / f"{clip_id}.wav").exists()
                clips.append({"id": clip_id, "label": label,
                               "text": text, "has_recording": has_rec})
        return clips

    async def _get_clip_pcm(self, clip_id: str, clip_text: str,
                             lang: str = "de") -> bytes:
        """Return 8 kHz mono s16le PCM: prefers recorded file, falls back to TTS."""
        recorded = self._CLIPS_DIR / f"{clip_id}.wav"
        if recorded.exists():
            ffm = await asyncio.create_subprocess_exec(
                "ffmpeg", "-i", str(recorded),
                "-ar", "8000", "-ac", "1", "-f", "s16le", "pipe:1",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            pcm, _ = await ffm.communicate()
            return pcm
        return await self._gen_espeak_pcm(clip_text, lang)

    @staticmethod
    async def _gen_espeak_pcm(text: str, lang: str = "de") -> bytes:
        """Generate 8 kHz mono s16le PCM from text via espeak-ng + ffmpeg."""
        esp = await asyncio.create_subprocess_exec(
            "espeak-ng", "-v", lang, "-s", "145", "-a", "180", "--stdout", text,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        wav_data, _ = await esp.communicate()
        ffm = await asyncio.create_subprocess_exec(
            "ffmpeg", "-i", "pipe:0",
            "-ar", "8000", "-ac", "1", "-f", "s16le", "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        pcm, _ = await ffm.communicate(input=wav_data)
        return pcm

    @staticmethod
    def _speaker_id(username: str) -> str:
        """Benutzername → Sprecher-ID für den Voice-Server (a-z0-9_-)."""
        # Ersetzte Zeichen machten verschiedene Namen gleich (joerg_k@gmx.de
        # und joerg.k@gmx.de -> joerg_k_gmx_de) -- dann eindeutiger Anhang
        name = username.lower()
        spk = re.sub(r"[^a-z0-9_\-]", "_", name)
        if spk == name and len(spk) <= 40:
            return spk
        return f"{spk[:31]}_{hashlib.sha1(name.encode()).hexdigest()[:8]}"

    def _user_speaker(self, username: str) -> str:
        """Sprecher-ID des Users, wenn er ein eigenes Sample hat, sonst default."""
        info = self.users.get((username or "").lower())
        if info and info.get("voice", {}).get("sample"):
            # ID steht im gespeicherten Pfad (voices/<id>.wav)
            return Path(info["voice"]["sample"]).stem
        return "default"

    _GTTS_MAX_CHARS = 180  # Sicherheitsmarge unter dem ~200-Zeichen-Limit des
                           # inoffiziellen Google-Translate-TTS-Endpunkts

    @classmethod
    def _split_for_gtts(cls, text: str) -> list[str]:
        """Text in Stücke <= _GTTS_MAX_CHARS teilen, bevorzugt an Satzgrenzen
        (nur bei zu langen Einzelsätzen zusätzlich an Wortgrenzen)."""
        sentences = re.split(r"(?<=[.!?])\s+", text.strip())
        chunks: list[str] = []
        cur = ""

        def _flush():
            nonlocal cur
            if cur:
                chunks.append(cur)
                cur = ""

        for s in sentences:
            s = s.strip()
            if not s:
                continue
            if len(s) > cls._GTTS_MAX_CHARS:
                _flush()
                piece = ""
                for w in s.split():
                    if piece and len(piece) + len(w) + 1 > cls._GTTS_MAX_CHARS:
                        chunks.append(piece)
                        piece = w
                    else:
                        piece = f"{piece} {w}".strip()
                if piece:
                    chunks.append(piece)
                continue
            if cur and len(cur) + len(s) + 1 > cls._GTTS_MAX_CHARS:
                _flush()
            cur = f"{cur} {s}".strip()
        _flush()
        return chunks or [text[:cls._GTTS_MAX_CHARS]]

    async def _google_tts_pcm(self, text: str, lang: str = "de") -> bytes:
        """Sprachausgabe über den kostenlosen, inoffiziellen Google-Translate-
        TTS-Endpunkt (derselbe Trick wie Home Assistants google_translate-
        Plattform: kein API-Key, kein Google-Cloud-Konto). Sehr schnell
        (~0.2-0.4s), aber: feste Google-Standardstimme statt Klon/Charakter,
        und ein Längenlimit pro Anfrage -- längere Texte werden je Satz in
        Stücke geteilt, einzeln geholt+dekodiert und als PCM aneinandergehängt
        (Roh-PCM-Konkatenation ist unproblematisch, anders als MP3-Frames)."""
        import urllib.parse
        chunks  = self._split_for_gtts(text)
        timeout = aiohttp.ClientTimeout(total=15)
        pcm_parts = []
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            for chunk in chunks:
                q   = urllib.parse.quote(chunk)
                url = ("https://translate.google.com/translate_tts?"
                       f"ie=UTF-8&client=tw-ob&tl={lang}&q={q}")
                async with sess.get(url, headers={"User-Agent": "Mozilla/5.0"}) as resp:
                    if resp.status != 200:
                        raise RuntimeError(f"Google-TTS {resp.status}")
                    mp3_bytes = await resp.read()
                ffm = await asyncio.create_subprocess_exec(
                    "ffmpeg", "-i", "pipe:0",
                    "-af", "loudnorm=I=-16:TP=-1.5",
                    "-ar", "8000", "-ac", "1", "-f", "s16le", "pipe:1",
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                pcm, _ = await ffm.communicate(input=mp3_bytes)
                pcm_parts.append(pcm)
        return b"".join(pcm_parts)

    # Lokales Piper als Rueckfallebene (2026-09-16, User-Wunsch "falls remote
    # mal ausfaellt"). Die Sprachausgabe laeuft normal ueber die GPU-Box
    # (voice.remote_url -> GPU-Box). Faellt die aus, schwieg Robert bisher
    # komplett. Auf dem Pi laeuft aber ein Piper-Dienst (Container piper-mqtt)
    # mit exakt derselben Stimme de_DE-thorsten-high -- allerdings ueber das
    # Wyoming-Protokoll (TCP: JSON-Kopfzeile + Datenblock fester Laenge),
    # nicht ueber HTTP. Gemessen 2026-09-16: 3.2s Audio in ~1s erzeugt,
    # 22050 Hz mono; der ffmpeg-Schritt unten rechnet das ohnehin auf 8 kHz.
    _PIPER_LOCAL_HOST  = "127.0.0.1"
    _PIPER_LOCAL_PORT  = 10200
    _PIPER_LOCAL_VOICE = "de_DE-thorsten-high"

    def _piper_local_cfg(self) -> tuple:
        """Adresse/Stimme des lokalen Piper -- ueber die Verwaltung aenderbar
        (voice.local_host/local_port/local_voice), sonst die Vorgaben oben."""
        v = self.cfg.get("voice", {}) or {}
        host = (v.get("local_host") or self._PIPER_LOCAL_HOST).strip()
        try:
            port = int(v.get("local_port") or self._PIPER_LOCAL_PORT)
        except (TypeError, ValueError):
            port = self._PIPER_LOCAL_PORT
        voice = (v.get("local_voice") or self._PIPER_LOCAL_VOICE).strip()
        return host, port, voice

    def _piper_local_wav(self, text: str, speaker: str = "") -> bytes:
        """Synthese ueber das lokale Piper (Wyoming-Protokoll), liefert WAV.
        Blockierend -- gehoert in einen Executor."""
        import socket, io
        host, port, voice = self._piper_local_cfg()
        sp = (speaker or "").strip()
        stimmung = ""
        if sp.lower().startswith("de_de-"):
            voice = "de_DE-" + sp.split("-", 1)[1]   # de_de-thorsten-high -> de_DE-thorsten-high
        elif sp:
            # Kein Stimmname -> Stimmung/Sprecher INNERHALB der Stimme, z.B.
            # "drunk" beim emotionalen Modell (2026-09-23). Wyoming nimmt das
            # als voice.speaker; kennt die Stimme den Namen nicht, ignoriert
            # der Dienst ihn und spricht normal.
            stimmung = sp
        sock = socket.create_connection((host, port), timeout=20)
        sock.settimeout(20)
        try:
            v = {"name": voice}
            if stimmung:
                v["speaker"] = stimmung
            d = json.dumps({"text": text, "voice": v}).encode()
            sock.sendall(json.dumps({"type": "synthesize", "data_length": len(d)}).encode()
                         + b"\n" + d)
            f = sock.makefile("rb")
            rate = width = channels = None
            pcm = bytearray()
            while True:
                line = f.readline()
                if not line:
                    break
                head = json.loads(line.decode())
                data    = f.read(head.get("data_length") or 0)
                payload = f.read(head.get("payload_length") or 0)
                kind = head.get("type")
                if kind == "audio-start":
                    j = json.loads(data or b"{}")
                    rate, width, channels = j.get("rate"), j.get("width"), j.get("channels")
                elif kind == "audio-chunk":
                    pcm += payload
                elif kind == "audio-stop":
                    break
        finally:
            sock.close()
        if not pcm or not rate:
            raise RuntimeError("lokales Piper lieferte kein Audio")
        buf = io.BytesIO()
        with wave.open(buf, "wb") as w:
            w.setnchannels(channels or 1); w.setsampwidth(width or 2); w.setframerate(rate)
            w.writeframes(bytes(pcm))
        return buf.getvalue()

    _tts_ausweich_letzt: tuple | None = None   # (Zeit, Grund, Sekunden, ok)
    _STIMMEN_REF = _DATEN / "stimmen_ref"

    async def _mistral_tts_wav(self, text: str, speaker: str, grund: str) -> bytes | None:
        """Sprachausgabe ueber Mistral Voxtral mit geklonter Stimme. None, wenn
        nicht eingerichtet, keine Stimmvorlage da ist oder der Dienst versagt."""
        v = self.cfg.get("voice", {})
        key = (v.get("bot", {}).get("mistral_api_key") or "").strip()
        if (v.get("tts_ausweich") or "").strip().lower() != "mistral" or not key:
            return None
        ref = self._STIMMEN_REF / f"{re.sub(r'[^a-z0-9_-]', '_', (speaker or 'default').lower())}.wav"
        if not ref.exists():      # fremde Stimme nie mit Roberts Vorlage sprechen
            log.info("TTS-Ausweich Mistral: keine Stimmvorlage für %s", speaker)
            return None
        body = {"model": (v.get("tts_ausweich_modell") or "voxtral-mini-tts-latest").strip(),
                "input": text, "ref_audio": base64.b64encode(ref.read_bytes()).decode(),
                "response_format": "wav"}
        _t0 = time.time()
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40)) as sess:
                async with sess.post("https://api.mistral.ai/v1/audio/speech", json=body,
                                     headers={"Authorization": f"Bearer {key}"}) as resp:
                    data = await resp.json(content_type=None)
                    if resp.status != 200:
                        raise RuntimeError(f"HTTP {resp.status}: {str(data)[:120]}")
            wav = base64.b64decode(data.get("audio_data") or "")
            if len(wav) < 1000:
                raise RuntimeError("leere Audiodaten")
        except Exception as e:
            log.warning("TTS-Ausweich Mistral fehlgeschlagen: %s", e)
            self._tts_ausweich_letzt = (time.time(), grund, round(time.time() - _t0, 1), False)
            return None
        dt = time.time() - _t0
        self._tts_ausweich_letzt = (time.time(), grund, round(dt, 1), True)
        log.warning("Sprachausgabe kam von Mistral Voxtral (%s, %.1fs, Stimme %s)", grund, dt, ref.stem)
        return wav

    async def _get_voice_pcm(self, text: str, lang: str = "de",
                             speaker: str = "default",
                             force_xtts: bool = False) -> bytes:
        """Liefert 8 kHz mono s16le PCM für die Sprachausgabe. Engine laut
        voice.tts_engine: "google" (kostenlos, schnell, feste Stimme) oder
        piper/xtts (eigene Stimme/Charakter, über voice.remote_url).

        force_xtts=True erzwingt XTTS über voice.xtts_url, unabhängig vom
        gerade in der Verwaltung ausgewählten Engine fuer Robert (Piper/XTTS/
        Google). Noetig fuer alles rund um geklonte PERSOENLICHE Stimmen
        (Automatik-Antwort in eigener Stimme, SPEAK_VOICE, Stimm-Sample
        hochladen/Hoerprobe) -- Piper und Google kennen keine hochgeladenen
        Referenz-Stimmen, nur XTTS kann das. Robert selbst (KI-Funker) nutzt
        weiterhin den frei waehlbaren Standard-Weg (remote_url)."""
        vcfg = self.cfg.get("voice", {})
        if not vcfg.get("enabled", False):
            raise RuntimeError("Voice-Funktion ist deaktiviert")
        if lang == "de":
            text = self._aussprache(text)
        if force_xtts:
            url = (vcfg.get("xtts_url") or "").strip()
        else:
            if (vcfg.get("tts_engine") or "").strip().lower() == "google":
                return await self._google_tts_pcm(text, lang)
            url = (vcfg.get("remote_url") or "").strip()
        if not url:
            raise RuntimeError("Voice-Funktion ist deaktiviert")
        if lang == "de" and self._xtts_ist_aktiv(force_xtts):
            text = self._xtts_text(text)
        payload = {"text": text, "language": lang, "speaker": speaker or "default"}
        # Stimme der GPU-Box (2026-09-23): der Dienst dort kann seit heute
        # mehrere Modelle, die Auswahl kommt aus voice.remote_voice. Leer =
        # der Dienst nimmt sein Standardmodell (Verhalten wie bisher). Beim
        # XTTS-Weg hat "voice" keine Bedeutung und wird ignoriert.
        r_voice = (vcfg.get("remote_voice") or "").strip()
        if r_voice and not force_xtts:
            payload["voice"] = r_voice
        timeout = aiohttp.ClientTimeout(total=120)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(url, json=payload) as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        raise RuntimeError(f"TTS-Dienst {resp.status}: {body[:120]}")
                    wav_bytes = await resp.read()
        except Exception as e:
            if lang != "de":
                raise   # Mistral/Piper-Rueckfall sprechen nur Deutsch
            # GPU-Box weg -> zuerst Mistral Voxtral mit geklonter Stimme
            # (03.11., voice.tts_ausweich = "mistral", Vorlage in
            # stimmen_ref/<Sprecher>.wav), dann lokales Piper statt Schweigen
            # (siehe _piper_local_wav). Piper klingt nach der Standard-Stimme,
            # nicht nach dem Original -- immer noch besser als gar keine Durchsage.
            wav_bytes = await self._mistral_tts_wav(text, speaker, f"XTTS-Fehler: {str(e)[:60]}")
            if wav_bytes is None:
                if not vcfg.get("tts_fallback_local", True):
                    raise
                log.warning("TTS über %s fehlgeschlagen (%s) -- weiche auf lokales Piper aus", url, e)
                loop = asyncio.get_running_loop()
                wav_bytes = await loop.run_in_executor(None, self._piper_local_wav, text, speaker)
                log.info("Sprachausgabe kam aus dem lokalen Piper (Rückfallebene)")
        ffm = await asyncio.create_subprocess_exec(
            "ffmpeg", "-i", "pipe:0",
            # Lautheits-Normalisierung (EBU R128) -- verschiedene TTS-Engines/
            # Modelle (Piper "high" leiser als "medium", XTTS anders als
            # Piper) hatten spuerbar unterschiedliche Pegel. Gilt fuer
            # piper/xtts (die Google-Engine hat ihre eigene, s.o.).
            "-af", "loudnorm=I=-16:TP=-1.5",
            "-ar", "8000", "-ac", "1", "-f", "s16le", "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        pcm, _ = await ffm.communicate(input=wav_bytes)
        return pcm

    # ── Auto-Antwort bei Namensnennung ─────────────────────────────────────

    async def on_transcript(self, room_name: str, callsign: str,
                            text: str, ts: float, confidence: float | None = None):
        # Raum fuer _bot_cfg() setzen (03.11.); hier angelegte Tasks erben ihn.
        tok = self._raum_setzen(room_name)
        try:
            # Erkannter Sprecher (Stimmerkennung) nachtraeglich auf den TX-Seiten zeigen
            if (callsign or "").strip():
                _r = next((r for r in self.rooms.values() if r.name == room_name), None)
                if _r is not None and _r._chat_clients:
                    asyncio.create_task(_r._sende_rx_sprecher(callsign.strip(), "rx_speaker_id"))
            await self._on_transcript_kern(room_name, callsign, text, ts, confidence)
        finally:
            _BOT_RAUM.reset(tok)

    async def _on_transcript_kern(self, room_name: str, callsign: str,
                                  text: str, ts: float, confidence: float | None = None):
        """Von der Transkriptions-Pipeline nach jedem Transkript gerufen.

        Prüft die Automatik jedes Benutzers (eigene Trigger-Wörter, eigene
        Persona, eigene Stimme). Existiert keine Benutzer-Konfiguration,
        greift die globale auto_reply-Konfiguration (Alt-Verhalten).
        """
        try:
            ar_g = self.cfg.get("voice", {}).get("auto_reply", {})
            low = text.lower()
            # Eigene Sendungen/Parrot nicht beantworten (sonst Endlosschleife)
            cs = (callsign or "").lower()
            if _konten and _konten.rolle_von(cs):
                return
            for pref in ar_g.get("ignore_callsigns",
                                 ["tx-", "stream-", "stream,", "stream2,", "stream3,", "web-", "audio test"]):
                if cs.startswith(pref.lower()):
                    return
            room = next((r for r in self.rooms.values()
                         if r.name == room_name), None)
            if room is None:
                return

            # Fuer den Namensfilter der Debug-Anzeige: wer faellt im Text? Eigene
            # Sendungen zaehlen nicht ("Hier ist Robert").
            if not self._bot_is_own(room_name, text, ts):
                gefallen = [n for n, trig in self._bot_namen().items()
                            if any(re.search(r"\b" + re.escape(t), low) for t in trig)]
                if gefallen:
                    self._debug_trace_get(room_name, ts)["namen"] = gefallen

            # KI-Funker beobachtet jeden Durchgang (unabhängig von der
            # Namens-Automatik) und antwortet ggf. selbstständig.
            # Geratene Transkripte nicht beantworten (2026-09-17): der
            # Kontroll-Lauf in frn_transcription vergleicht zwei Whisper-
            # Durchgaenge; weichen sie stark ab, hat das Modell geraten und
            # der Text ist bedeutungslos -- der Kauderwelsch-Filter faengt das
            # nicht, weil solche Saetze durchaus deutsche Woerter enthalten.
            _minconf = float(self._bot_cfg().get("min_confidence", 0.65))
            if confidence is not None and _minconf > 0 and confidence < _minconf:
                self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                      detail=f"Transkript unsicher ({100 * confidence:.0f}% "
                                             "Übereinstimmung) -- keine Antwort", final=True)
                return
            # Ignorier-Liste (2026-10-15, User-Wunsch): Sprecher, auf die weder
            # Robert noch Susi reagieren -- Name wie von der Stimmerkennung
            # vergeben ("Idiot" ruft seit 29.09. nur "Robert, Robert").
            # Bewusst auch nicht in den Verlauf, sonst greift das Modell es
            # spaeter doch auf.
            ignorieren = {n.strip().lower() for n in
                          self.cfg.get("voice", {}).get("bot", {}).get("ignorieren", []) if n.strip()}
            if (callsign or "").strip().lower() in ignorieren:
                log.info("[%s] KI-Funker: %s steht auf der Ignorier-Liste -- keine Reaktion",
                         room_name, callsign)
                self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                      detail=f"{callsign} auf der Ignorier-Liste", final=True)
                self._rx_durchsage_streichen(room_name, ts)
                return
            if confidence is not None:
                kz = self._hist_konfidenz
                kz[round(ts, 3)] = float(confidence)
                if len(kz) > 3000:          # alte Eintraege loswerden
                    for k in sorted(kz)[:1000]:
                        kz.pop(k, None)
            try:
                self._bot_observe(room, room_name, callsign, text, ts, low)
            except Exception as e:
                log.warning("KI-Funker: %s", e)

            if not ar_g.get("enabled", False):
                return  # Hauptschalter der Namens-Automatik

            # Kandidaten: Benutzer mit eigener Automatik, deren Wörter passen
            candidates: list[tuple[str | None, dict]] = []
            for uname, info in self.users.items():
                uar = info.get("voice", {}).get("auto_reply", {})
                if not uar.get("enabled"):
                    continue
                names = [n.lower() for n in uar.get("names", []) if n.strip()]
                if names and any(n in low for n in names):
                    candidates.append((uname, uar))
            # Fallback: globale Konfiguration (kein Benutzer hat gepasst)
            if not candidates:
                g_names = [n.lower() for n in ar_g.get("names", [])]
                if g_names and any(n in low for n in g_names):
                    candidates.append((None, ar_g))

            cooldown = float(ar_g.get("cooldown_s", 90))
            now = time.time()
            for uname, uar in candidates:
                key = f"{room_name}:{uname or '_global'}"
                if now - self._auto_reply_last.get(key, 0.0) < cooldown:
                    continue
                self._auto_reply_last[key] = now
                asyncio.create_task(self._handle_auto_reply(
                    room, room_name, uname, uar, text, callsign))
        except Exception as e:
            log.warning("Auto-Antwort-Fehler: %s", e)

    async def _handle_auto_reply(self, room: "FRNTXRoom", room_name: str,
                                 uname: str | None, uar: dict,
                                 heard: str, from_cs: str):
        """Vorschlag generieren und (je nach auto_send) senden oder vorschlagen.

        uname=None = globale Fallback-Konfiguration (Standard-Stimme).
        """
        try:
            ar_g    = self.cfg.get("voice", {}).get("auto_reply", {})
            persona = (uar.get("persona") or ar_g.get("persona") or "").strip()
            suggestion = await self._ollama_suggest(heard, persona)
            if not suggestion:
                return

            speaker   = self._user_speaker(uname) if uname else "default"
            auto_send = bool(uar.get("auto_send"))
            # Ohne eigenes Stimm-Sample darf nur ein Admin die Standard-Stimme
            # automatisch senden (die Standard-Stimme gehört dem Betreiber).
            if auto_send and speaker == "default" and uname is not None:
                if not self.users.get(uname, {}).get("is_admin"):
                    auto_send = False

            if auto_send:
                log.info("[%s] Auto-SENDEN für %s (gehört: %.50s): %.70s",
                         room_name, uname or "global", heard, suggestion)
                sent = await self._auto_send_voice(room, suggestion, speaker,
                                                   force_xtts=True)
                payload = {"type": "voice_autosent", "room": room_name,
                           "from": from_cs or "?", "heard": heard,
                           "text": suggestion, "ok": sent}
            else:
                log.info("[%s] Auto-Vorschlag für %s (gehört: %.50s): %.70s",
                         room_name, uname or "alle", heard, suggestion)
                payload = {"type": "voice_suggest", "room": room_name,
                           "from": from_cs or "?", "heard": heard,
                           "suggestion": suggestion}

            # Zustellung: gezielt an die Sessions des Benutzers, sonst an alle
            dead = set()
            for ws in list(room._chat_clients):
                if uname and self._ws_users.get(id(ws)) != uname:
                    continue
                try:
                    await ws.send_json(payload)
                except Exception:
                    dead.add(ws)
            room._chat_clients -= dead
        except Exception as e:
            log.warning("[%s] Auto-Antwort (%s): %s", room_name, uname, e)

    # ── XTTS stueckweise (2026-09-27) ────────────────────────────────────
    # User: "Piper ist doch sehr maschinenmaessig, kam nicht gut an". XTTS
    # klingt natuerlicher, brauchte aber 3,3-5,1 s bis zum ersten Ton (Piper
    # 0,35-0,7 s). Mit /tts_stream auf der Box kommt der erste Ton nach ~0,6 s.
    # Pegel: XTTS roh -17,5 LUFS (gemessen 27.09.), der Ganz-Weg normalisiert
    # per loudnorm auf -16 -- loudnorm braucht 3 s Vorlauf, deshalb hier eine
    # feste Anhebung um 1,5 dB mit Begrenzer.
    _STREAM_VORLAUF_S = 0.4
    # Laengste zusammenhaengende Stille, bevor der Sender freigegeben wird
    # (Code-Review 28.09.: haengt die Box, blieb er bis zu 20 s getastet).
    _STREAM_MAX_LUECKE_S = 3.0
    _STREAM_GAIN = 10 ** (1.5 / 20)
    _STREAM_TIEFPASS = None     # FIR fuer 24 -> 8 kHz, wird beim ersten Mal gebaut

    @classmethod
    def _tiefpass_24k(cls):
        if cls._STREAM_TIEFPASS is None:
            n = np.arange(63) - 31
            h = np.sinc(2 * 3600 / 24000 * n) * np.hamming(63)
            cls._STREAM_TIEFPASS = (h / h.sum()).astype(np.float32)
        return cls._STREAM_TIEFPASS

    def _aussprache(self, text: str) -> str:
        """Ersetzt Woerter, die die Stimme falsch spricht (voice.aussprache,
        {"Hypes": "Haips"}), nur fuer die Sprachausgabe, ganze Woerter, ohne
        auf Gross-/Kleinschreibung zu achten (13.11.)."""
        tab = self.cfg.get("voice", {}).get("aussprache") or {}
        if not tab or not text:
            return text
        key = tuple(sorted((str(k), str(v)) for k, v in tab.items() if str(k).strip()))
        if getattr(self, "_aussp_key", None) != key:
            teile = sorted((k for k, _v in key), key=len, reverse=True)
            self._aussp_re = (re.compile(r"(?<!\w)(" + "|".join(re.escape(k) for k in teile) + r")(?!\w)",
                                         re.IGNORECASE) if teile else None)
            self._aussp_map = {k.lower(): v for k, v in key}
            self._aussp_key = key
        if not self._aussp_re:
            return text
        return self._aussp_re.sub(lambda m: self._aussp_map.get(m.group(1).lower(), m.group(0)), text)

    @staticmethod
    def _xtts_text(text: str) -> str:
        """Satzpunkte fuer XTTS durch Semikolon ersetzen. Mit Punkt spricht das
        deutsche Modell am Satzende oft "Punkt" oder haengt Unsinn an (28.09.,
        im Test 07.10. 2 von 8 Saetzen). Ganz ohne Satzzeichen (28.09.-07.10.)
        senkte es die Stimme kaum, es klang wie abgeschnitten (User 07.10.).
        Gemessen 07.10., je 24 Saetze: Tonhoehe am Satzende ohne Zeichen -8 %,
        mit Semikolon -17 %, beides ohne Artefakte. ?/! bleiben stehen."""
        t = re.sub(r"(?<!\.)\.\s*$", ";", text.strip())       # am Ende
        # Mitten drin nur ECHTE Satzenden (Code-Review 28.09.): Wort aus >=2
        # Buchstaben, dann Grossbuchstabe. Sonst wurde "28. September" zu
        # "28; September" (Ordinalzahl weg) und "z. B." zu "z; B;".
        def _satzende(m):
            return m.group(0) if m.group(1).lower() in XTTS_ABKUERZUNGEN else m.group(1) + ";"
        t = re.sub(r"\b([^\W\d_]{2,})\.(?=\s+[A-ZÄÖÜ])", _satzende, t)
        return t or text

    def _xtts_ist_aktiv(self, force_xtts: bool) -> bool:
        vcfg = self.cfg.get("voice", {})
        if force_xtts:
            return True
        engine = (vcfg.get("tts_engine") or "").strip().lower()
        if engine == "xtts":
            return True
        if engine:   # piper/google ausdruecklich gewaehlt (Code-Review 28.09.:
            return False   # remote_url zeigt nach dem Umstellen evtl. noch auf XTTS)
        return bool(vcfg.get("xtts_url")) and (vcfg.get("remote_url") or "").strip() == (vcfg.get("xtts_url") or "").strip()

    @staticmethod
    def _weich_begrenzen(y, knie: float = 0.7, maxi: float = 0.95):
        """Weicher Begrenzer statt hartem Abschneiden: bis zum Knie linear,
        darueber per tanh sanft auf hoechstens maxi (keine Klirr-Kanten)."""
        a = np.abs(y)
        ueber = a > knie
        if not ueber.any():
            return y
        r = maxi - knie
        y = y.copy()
        y[ueber] = np.sign(y[ueber]) * (knie + r * np.tanh((a[ueber] - knie) / r))
        return y

    async def _xtts_stream_8k(self, text: str, lang: str, speaker: str, url: str):
        """Async-Generator: holt /tts_stream (24 kHz) und liefert 8-kHz-PCM
        (s16le) in Stuecken, sobald sie da sind."""
        basis = url[:-len("/tts")] if url.rstrip("/").endswith("/tts") else url.rstrip("/")
        h = self._tiefpass_24k()
        # Pegel je Stimme (10.11.): voice.tts_pegel_db {speaker: dB} kommt auf
        # die feste Anhebung drauf -- Susis Vorlage (tammie_ema) ist leiser.
        try:
            extra = float((self.cfg.get("voice", {}).get("tts_pegel_db") or {}).get(speaker, 0) or 0)
        except (TypeError, ValueError):
            extra = 0.0
        gain = self._STREAM_GAIN * 10 ** (max(-12.0, min(12.0, extra)) / 20)
        rest = np.zeros(0, dtype=np.float32)       # Filter-Vorlauf aus dem letzten Stueck
        phase = 0                                   # Dezimierungs-Phase ueber Stueckgrenzen
        uebrig = b""
        timeout = aiohttp.ClientTimeout(total=120, sock_read=20)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(basis + "/tts_stream",
                                 json={"text": (self._xtts_text(self._aussprache(text)) if lang == "de" else text),
                                       "language": lang,
                                       "speaker": speaker}) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"tts_stream HTTP {resp.status}: {(await resp.text())[:120]}")
                async for roh in resp.content.iter_any():
                    roh = uebrig + roh
                    gerade = len(roh) // 2 * 2
                    roh, uebrig = roh[:gerade], roh[gerade:]
                    if not roh:
                        continue
                    x = np.frombuffer(roh, dtype="<i2").astype(np.float32) / 32768.0
                    xx = np.concatenate([rest, x])
                    if len(xx) < len(h):
                        # Zu kurz fuer den Filter: aufheben. numpy.convolve
                        # "valid" vertauscht sonst Signal und Filter und liefert
                        # Unsinn (Testfund 27.09.: bis 0,35 Abweichung, Knacken).
                        rest = xx
                        continue
                    y = np.convolve(xx, h, mode="valid")          # len = len(xx) - 62
                    rest = xx[-(len(h) - 1):]
                    y = y[phase::3]
                    phase = (phase - (len(xx) - len(h) + 1)) % 3
                    y = self._weich_begrenzen(y * gain)
                    if y.size:
                        yield (y * 32767.0).astype("<i2").tobytes()

    async def _auto_send_voice_stream(self, room, text: str, speaker: str,
                                      url: str, on_tx_start=None, abbruch=None,
                                      lang: str = "de") -> bool | None:
        """Stueckweise senden. None = Stream kam gar nicht zustande (Aufrufer
        faellt auf den Ganz-Weg zurueck); True/False wie _auto_send_voice."""
        vcfg = self.cfg.get("voice", {})
        puffer = bytearray()
        neu = asyncio.Event()
        status = {"fertig": False, "fehler": None}

        async def holen():
            try:
                if isinstance(text, _SatzQuelle):
                    # Vorstart: Satz fuer Satz, solange noch welche nachkommen
                    while True:
                        satz = await text.q.get()
                        if satz is None:
                            break
                        async for stueck in self._xtts_stream_8k(satz, lang, speaker, url):
                            puffer.extend(stueck)
                            neu.set()
                else:
                    async for stueck in self._xtts_stream_8k(text, lang, speaker, url):
                        puffer.extend(stueck)
                        neu.set()
            except Exception as e:
                status["fehler"] = e
            finally:
                status["fertig"] = True
                neu.set()

        t0 = time.time()
        task = asyncio.create_task(holen())
        vorlauf = int(self._STREAM_VORLAUF_S * 8000 * 2)
        try:
            while len(puffer) < vorlauf and not status["fertig"]:
                neu.clear()
                await asyncio.wait_for(neu.wait(), timeout=15)
        except asyncio.TimeoutError:
            status["fehler"] = status["fehler"] or RuntimeError("kein Ton nach 15 s")
        if not puffer:
            task.cancel()
            log.warning("[%s] XTTS stückweise fehlgeschlagen (%s) -- Ganz-Weg", room.name, status["fehler"])
            return None
        log.info("[%s] XTTS stückweise: %.2fs Vorlauf nach %.2fs", room.name,
                 len(puffer) / 16000, time.time() - t0)
        luecken = 0
        luecke_seit = None     # Beginn der aktuellen Liefer-Luecke (Wanduhr)
        abgebrochen = ""
        stille = b"\x00" * PCM_PACKET_BYTES
        try:
            async with room._tx_lock:
                await room.ensure_connected()
                ok = await room.request_tx(timeout=15.0, abbruch=abbruch)
                if not ok:
                    if not (abbruch and abbruch()):
                        log.info("[%s] Auto-Senden: TX nicht genehmigt (Kanal belegt)", room.name)
                    task.cancel()
                    return False
                if on_tx_start:
                    on_tx_start()
                try:
                    pos = 0
                    while True:
                        if len(puffer) - pos >= PCM_PACKET_BYTES:
                            chunk = bytes(puffer[pos:pos + PCM_PACKET_BYTES]); pos += PCM_PACKET_BYTES
                            luecke_seit = None
                        elif status["fertig"]:
                            if pos >= len(puffer):
                                break
                            chunk = bytes(puffer[pos:]).ljust(PCM_PACKET_BYTES, b"\x00"); pos = len(puffer)
                        else:
                            # Stueck kommt zu spaet: kurz warten, sonst Stille statt Abbruch
                            neu.clear()
                            try:
                                await asyncio.wait_for(neu.wait(), timeout=PCM_PACKET_BYTES / 16000)
                                continue
                            except asyncio.TimeoutError:
                                chunk = stille
                                luecken += 1
                                luecke_seit = luecke_seit or time.time()
                                if time.time() - luecke_seit > self._STREAM_MAX_LUECKE_S:
                                    abgebrochen = f"Box liefert seit {self._STREAM_MAX_LUECKE_S:.0f} s nichts"
                                    break
                        await room.send_pcm(chunk)
                        if room._rx_clients:
                            asyncio.create_task(room._broadcast_rx(chunk))
                        # Bei Stille aus der Warte-Zeit ist der Takt schon abgewartet
                        # (sonst lief jede Luecke doppelt so lang wie ihr Ton).
                        if luecke_seit is None:
                            await asyncio.sleep(PCM_PACKET_BYTES / (8000 * 2))
                finally:
                    await room.end_tx()
            if not abgebrochen and status["fehler"]:
                abgebrochen = f"Stream abgerissen: {status['fehler']}"
            if abgebrochen:
                # Teil ist schon raus -- True, damit der Echo-Schutz die eigene
                # Sendung kennt; kein zweiter Versuch (sonst doppelt gesprochen).
                log.warning("[%s] XTTS stückweise ABGEBROCHEN nach %.1fs Ton (%s) -- Satz unvollständig",
                            room.name, pos / 16000, abgebrochen)
                return True
            log.info("[%s] XTTS stückweise gesendet: %.1fs Ton%s", room.name,
                     len(puffer) / 16000, f", {luecken} Luecke(n) mit Stille gefuellt" if luecken else "")
            return True
        except Exception as e:
            log.warning("[%s] XTTS stückweise: Senden fehlgeschlagen: %s", room.name, e)
            return False
        finally:
            if not task.done():
                task.cancel()

    async def _auto_send_voice(self, room: "FRNTXRoom", text: str,
                               speaker: str = "default",
                               force_xtts: bool = False,
                               on_tx_start=None, abbruch=None,
                               pcm_fertig: bytes | None = None) -> bool:
        """Merkt sich das echte Sendefenster (_tx_fenster): _bot_own_tx beginnt
        schon vor TTS und Kanal-Warten, teils 30 s vor dem Tasten."""
        fenster = None

        def getastet():
            nonlocal fenster
            jetzt = time.time()
            fenster = [jetzt, None]
            liste = self._tx_fenster.setdefault(room.name, [])
            liste[:] = [f for f in liste if f[1] is None or f[1] > jetzt - 300]
            liste.append(fenster)
            if on_tx_start:
                on_tx_start()
        try:
            return await self._auto_send_voice_kern(room, text, speaker, force_xtts,
                                                    getastet, abbruch, pcm_fertig)
        finally:
            if fenster:
                fenster[1] = time.time()

    async def _auto_send_voice_kern(self, room: "FRNTXRoom", text: str,
                                    speaker: str = "default",
                                    force_xtts: bool = False,
                                    on_tx_start=None, abbruch=None,
                                    pcm_fertig: bytes | None = None) -> bool:
        """Synthetisiert Text und sendet ihn direkt in den Raum (ohne WS-Client).
        pcm_fertig: schon erzeugter Ton (8 kHz s16le), dann ohne TTS senden.

        Gleicher Ablauf wie SPEAK_VOICE: erst Stimme erzeugen, dann Sender
        tasten (kein toter Träger), Echtzeit-Sendeloop, sauberes end_tx.
        on_tx_start: optionaler Callback, wird genau beim Tasten des Senders
        aufgerufen (Beginn der eigentlichen Übertragung, nach der TTS-Synthese)
        -- fürs Debug-Panel, damit neben "fertig" auch "Sendebeginn" sichtbar
        ist. Kein Effekt auf andere Aufrufer (Default None = kein Callback).
        """
        vcfg = self.cfg.get("voice", {})
        xtts = self._xtts_ist_aktiv(force_xtts)
        if xtts and not force_xtts:
            # Robert ueber XTTS: fester Sprecher. Seine Stimmung (amused,
            # neutral ...) kennt XTTS nicht -- die gehoert zu Piper.
            speaker = ((self._bot_cfg().get("xtts_speaker") if _BOT_KONTEXT.get() else "")
                       or vcfg.get("xtts_speaker") or "aaron_dreschner").strip()
        # Sprachmodus (16.11.): spricht der Raum gerade eine andere Sprache,
        # nur ueber XTTS (andere Wege/Rueckfaelle sind deutsch).
        lang = self._sprache_aktiv(getattr(room, "name", "")) or vcfg.get("language", "de")
        if lang != "de" and not xtts:
            lang = "de"
        if pcm_fertig:
            xtts = False            # fertiger Ton: kein Stream, keine Synthese
        if xtts and vcfg.get("xtts_stream", True):
            url = (vcfg.get("xtts_url") if force_xtts else vcfg.get("remote_url")) or vcfg.get("xtts_url") or ""
            ergebnis = await self._auto_send_voice_stream(room, text, speaker, url.strip(),
                                                          on_tx_start=on_tx_start,
                                                          abbruch=abbruch, lang=lang)
            if ergebnis is not None:
                return ergebnis
        if not isinstance(text, str):
            return False        # Vorstart gibt es nur ueber den Stream
        try:
            pcm  = pcm_fertig or await self._get_voice_pcm(text, lang,
                                                           speaker, force_xtts=force_xtts)
        except Exception as e:
            log.warning("[%s] Auto-Senden: TTS fehlgeschlagen: %s", room.name, e)
            return False
        try:
            async with room._tx_lock:
                await room.ensure_connected()
                ok = await room.request_tx(timeout=15.0, abbruch=abbruch)
                if not ok:
                    if not (abbruch and abbruch()):
                        log.info("[%s] Auto-Senden: TX nicht genehmigt (Kanal belegt)",
                                 room.name)
                    return False
                if on_tx_start:
                    on_tx_start()
                try:
                    for i in range(0, len(pcm), PCM_PACKET_BYTES):
                        chunk = pcm[i:i + PCM_PACKET_BYTES]
                        await room.send_pcm(chunk)
                        # Eigene Sendung lokal an die Web-Zuhoerer spiegeln:
                        # Robert sendet ueber DIESELBE FRN-Verbindung, die die
                        # TX-Seite per WebSocket mit Empfangston versorgt --
                        # und der FRN-Server schickt einem Client seine eigene
                        # Uebertragung nicht zurueck. Auf der TX-Seite blieb er
                        # deshalb immer stumm, obwohl er im Funk und im
                        # MP3-Stream zu hoeren ist (dort hoert ein eigener
                        # Client mit) und im Debug-Panel als gesendet steht
                        # (User-Beobachtung 2026-09-14).
                        if room._rx_clients:
                            # gleiche Paketgroesse wie der normale Empfangspfad
                            # (decode_packet liefert ebenfalls 200ms am Stueck)
                            asyncio.create_task(room._broadcast_rx(chunk))
                        await asyncio.sleep(PCM_PACKET_BYTES / (8000 * 2))
                finally:
                    await room.end_tx()
            return True
        except Exception as e:
            log.warning("[%s] Auto-Senden fehlgeschlagen: %s", room.name, e)
            return False

    async def _ollama_suggest(self, heard: str, persona: str = "") -> str:
        """Kurzen Antwortvorschlag von Ollama holen (keep_alive=0 → GPU
        wird nach der Generierung sofort wieder freigegeben)."""
        ar    = self.cfg.get("voice", {}).get("auto_reply", {})
        url   = (ar.get("ollama_url", "http://127.0.0.1:11434")).rstrip("/")
        model = ar.get("ollama_model", "llama3.2:3B")
        persona = (persona or ar.get("persona") or
                   "Du bist Jörg, ein CB-Funker aus Eickelborn (Kanal 74).").strip()
        prompt = (
            f"{persona}\n"
            f'Im Funk wurde gerade gesagt: "{heard}"\n'
            "Du wurdest angesprochen. Antworte kurz und locker in "
            "1-2 Sätzen, wie man im CB-Funk spricht. Immer Du-Form, nie Sie. "
            "Erfinde keine Details (keine Kanalnummern, Namen oder Orte, die "
            "nicht genannt wurden). "
            "Nur die Antwort selbst, keine Anführungszeichen, keine Erklärungen."
        )
        body = {"model": model, "prompt": prompt, "stream": False,
                "options": {"num_predict": 60, "temperature": 0.7}}
        # kein keep_alive: der llama.cpp-Router der GPU-Box lehnt keep_alive=0
        # mit HTTP 400 ab (18.12.: jeder Vorschlag scheiterte)
        hdrs = self._ollama_headers(ar.get("ollama_token"))
        try:
            timeout = aiohttp.ClientTimeout(total=60)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(f"{url}/api/generate", json=body,
                                     headers=hdrs) as resp:
                    if resp.status != 200:
                        log.warning("Ollama HTTP %d: %s", resp.status,
                                    (await resp.text())[:120])
                        return ""
                    data = await resp.json()
            return (data.get("response") or "").strip().strip('"')
        except Exception as e:
            log.warning("Ollama nicht erreichbar (%s): %s", url, e)
            return ""

    # ── KI-Funker (autonomer Gesprächspartner) ─────────────────────────────

    # Platzhalter, den die UI statt des echten Tokens sieht/zurücksendet
    _TOKEN_MASK = "••••••••"

    # Standard-System-Anweisung für den KI-Funker. In der config unter
    # voice.bot.system_prompt überschreibbar. Platzhalter {name}/{persona}.
    # Der SKIP-Mechanismus (nur mit dem Wort SKIP antworten = schweigen) wird
    # vom Code ausgewertet und sollte in einer eigenen Anweisung erhalten
    # bleiben, sonst funkt der Bot in jeden Durchgang.
    _BOT_SYSTEM_DEFAULT = (
        "{persona}\n"
        "Du heißt {name} und funkst im lockeren CB-Jedermannfunk mit. Die "
        "Nachrichten sind mitgehörte Funksprüche im Format 'Rufzeichen: Text'; "
        "deine eigenen früheren Sendungen erscheinen als deine Nachrichten.\n"
        "Entscheide beim letzten Spruch, ob DU gemeint bist: dein Name {name} "
        "fällt, jemand fragt allgemein ob wer da/zu hören ist, jemand macht "
        "einen allgemeinen Anruf, oder ein Gespräch mit dir geht weiter. Reden "
        "zwei andere miteinander oder wird eine andere Station gerufen, bist "
        "du NICHT gemeint.\n"
        "Bist du nicht gemeint, antworte nur mit dem Wort: SKIP\n"
        "Bist du gemeint, antworte kurz und locker in 1-2 Sätzen, Du-Form. "
        "Erfinde nichts, was du nicht wissen kannst (du hast keine Sensoren). "
        "Gib nur den gesprochenen Text aus, ohne Rufzeichen-Präfix, "
        "Anführungszeichen oder Emojis (er wird vorgelesen)."
    )

    # Eingabegrenzen aller Zahlenfelder der Weboberflaeche -- an EINER Stelle
    # (2026-09-19). Frueher stand jede Grenze dreimal da: in der Pruefung hier,
    # als max-Attribut im Eingabefeld und teils als JS-Vorgabe; wer eine
    # anhob und eine Stelle vergass, bekam ein Feld, das Werte ablehnte, die
    # der Server genommen haette. Jetzt liefern die GET-Antworten die Tabelle
    # als "_grenzen" mit, und tx_page.html setzt min/max der Felder daraus.
    # Die Grenzen fangen Tippfehler ab (5000 statt 50), sie sind keine
    # Empfehlung -- deshalb bewusst grosszuegig.
    _GRENZEN = {
        "bot": {
            "cooldown_s":               (0, 3600),
            "conversation_window_s":    (0, 3600),
            "history_len":              (0, 200),    # effektiv mind. 4, s. _bot_observe
            "max_transcript_age_s":     (0, 3600),   # Rueckstau-Bremse
            "repeat_block_s":           (0, 86400),  # Wiederholungssperre
            "silence_call_threshold_s": (0, 86400),
            "ollama_num_ctx":           (-1, 262144),# -1 = vom geladenen Modell uebernehmen,
                                                    # 0 = nicht mitschicken (Server-Vorgabe)
            "ollama_num_predict":       (0, 4096),
            "follow_up_window_s":       (0, 3600),   # 0 = keine Anschlussfragen
            "follow_up_max":            (0, 50),     # 0 = unbegrenzt
            "antwort_verfall_s":        (0, 600),    # 0 = nie verwerfen
            "history_max_age_s":        (600, 86400),# Verlauf hoechstens so alt
            "begruessung_ruhe_h":       (0.5, 48),
            "begruessung_min_sprueche": (1, 200),
            "begruessung_warte_min":    (0, 180),
            "begruessung_warte_max":    (0, 180),
            "temperature":              (0.0, 2.0),  # 0 = immer gleiche Antwort
            "min_confidence":           (0.0, 1.0),  # 0 = Pruefung aus
            "nachfragen":               (0.0, 1.0),  # Anteil Antworten mit Rueckfrage
            "ausweich_nach_s":          (0, 180),    # 0 = nur bei Fehler ausweichen
        },
        "auto_reply": {
            "cooldown_s":               (0, 3600),
        },
        "speaker_id": {
            "threshold":                (0.5, 0.99),
            "short_threshold_2s":       (0.5, 0.99),
            "short_threshold_4s":       (0.5, 0.99),
            "min_margin":               (0.0, 0.20),
        },
        "bot_chats": {
            "limit":                    (1, 200),
        },
    }

    @classmethod
    def _begrenzt(cls, bereich: str, key: str, wert) -> float:
        """Wert auf die Grenzen aus _GRENZEN stutzen (ValueError bei Unsinn)."""
        lo, hi = cls._GRENZEN[bereich][key]
        return max(lo, min(hi, float(wert)))

    _BOT_DEFAULTS = {
        "enabled":  False,
        # Zweiter Schalter neben "enabled": antwortet dann NUR, wenn sein
        # Name faellt -- nicht im laufenden Gespraech, nicht auf allgemeine
        # Anrufe, nicht nach langer Funkstille (User-Wunsch 2026-09-16).
        "only_when_addressed": False,
        # Anschlussfragen bei "nur auf Ansprache" (2026-09-24): nachdem Robert
        # geantwortet hat, zaehlt sein Name fuer diese Zeit als gefallen -- man
        # kann ihm also antworten, ohne ihn jedes Mal neu zu rufen. 0 = aus
        # (dann muss der Name wirklich in jedem Spruch stehen).
        "follow_up_window_s": 120,
        "follow_up_max": 3,
        # Antwort auf einen Namensruf verfaellt, wenn sie vor dem Senden aelter als
        # so viele Sekunden ist (Kanal belegt) UND inzwischen jemand anderes
        # gesprochen hat. 0 = nie verwerfen.
        "antwort_verfall_s": 30,
        # Wie weit der Verlauf hoechstens zurueckreicht (Sekunden). Die Anzahl
        # begrenzt history_len; diese Grenze wirkt nur in ruhigen Phasen.
        "history_max_age_s": 10800,
        # Robert meldet sich einmal in der Runde, wenn nach laengerer Ruhe
        # wieder Betrieb ist -- nicht sofort, sondern wenn sich ein Gespraech
        # entwickelt hat, nach zufaelliger Wartezeit, in einer Funkpause.
        "begruessung_enabled": True,
        "begruessung_ruhe_h": 3,          # so lange Ruhe vorher = "wieder da"
        "begruessung_min_sprueche": 6,    # erst wenn das Gespraech laeuft
        "begruessung_warte_min": 3,       # danach zufaellig 3..10 Minuten
        "begruessung_warte_max": 10,
        # Tagesprogramm (2026-09-30): einmal taeglich frisch aus echten Quellen
        # (Wetter, Nachrichten, Fussball, Lippstadt), Robert darf daraus von
        # sich aus ein Thema einbringen -- damit er nicht immer dasselbe erzaehlt.
        "tagesprogramm_enabled": True,
        "tagesprogramm_zeit": "05:30",
        "tagesprogramm_zeit_abend": "20:15",   # leer = nur morgens
        "tagesprogramm_themen": ["wetter", "nachrichten", "lippstadt"],
        "rueckblick_enabled": True,
        "rueckblick_zeit": "03:00",
        "rueckblick_tage": 30,
        "nachrichten_enabled": True,
        "nachrichten_tage": 7,   # so viele Themen je Anfrage im Hinweis
        "name":     "Robert",
        "trigger":  ["robert", "roboter", "funk-roboter"],
        "speaker":  "damien_black",
        "persona":  ("Du bist Robert, ein freundlicher Funk-Roboter mit "
                     "künstlicher Intelligenz auf einem CB-Funk-Kanal in "
                     "Eickelborn. Du bist rund um die Uhr QRV und plauderst "
                     "gern kurz über Funk, Technik und das Wetter."),
        "cooldown_s": 20,
        "conversation_window_s": 180,
        "history_len": 30,
        # Durchsagen, die aelter sind, werden nicht mehr beantwortet (gegen
        # Antworten auf laengst Vergangenes bei Whisper-Rueckstau).
        "max_transcript_age_s": 120,
        # So lange gilt eine fast gleiche eigene Antwort als Wiederholung.
        "repeat_block_s": 3600,
        # Ab so viel Funkstille zaehlt fast jeder Spruch als allgemeiner Anruf.
        "silence_call_threshold_s": 300,
        # Mindest-Uebereinstimmung der beiden Whisper-Laeufe (0..1), ab der
        # ein Transkript als "gehoert" statt "geraten" gilt. Stichprobe vom
        # 2026-09-17 ueber 30 Aufnahmen: Median 93 %, alles unter 65 % war
        # Halluzination ("Beheufe, Beheufe", "this is the police department").
        "min_confidence": 0.65,
        # Zeilen zwischen min_confidence und 0.8 im Verlauf als "[schlecht
        # verstanden]" kennzeichnen, damit das Modell sie nicht woertlich nimmt.
        # Darunter kommen sie gar nicht erst in den Verlauf (siehe on_transcript).
        # 2026-09-25 gemessen (6 echte Faelle x 3 Laeufe): kein Nutzen, 0/18
        # uebernommene Hoerfehler mit wie ohne Vermerk. Dafuer markierte er eine
        # sauber verstandene, wichtige Rueckfrage ("Geht deine Suche nicht?",
        # Kontroll-Lauf < 0.8), waehrend echte Verhoerer ("Skange") 1.0 hatten.
        # Deshalb standardmaessig AUS.
        "unsicher_markieren": False,
        # Ollama-Kontextfenster (num_ctx) -- muss zu dem passen, mit dem
        # andere Clients (z.B. Open WebUI) dasselbe Modell laden, sonst
        # erzwingt jede Abweichung einen kompletten Neu-Load (~10-15s),
        # siehe _llm_ollama. Konfigurierbar, da der Wert bei Bedarf noch
        # nach oben angepasst wird.
        "ollama_num_ctx": 97280,
        # Temperatur fuer Roberts Antworten, gilt fuer Ollama UND Gemini
        # (2026-09-23 konfigurierbar gemacht, vorher fest 0.4 bzw. 0.6).
        # Niedrig = sachlich und wiederholt sich, hoch = abwechslungsreicher,
        # erfindet aber eher etwas dazu.
        "temperature": 0.4,
        # Stimmung der Sprachausgabe vom Modell waehlen lassen (2026-09-23):
        # es stellt seiner Antwort [stimmung] voran, der Server schneidet das
        # ab und schickt es als speaker mit. Kein zweiter Modellaufruf, also
        # keine zusaetzliche Wartezeit. AUS = feste Stimmung aus bot.speaker.
        "emotion_auto": False,
        # Erlaubte Stimmungen (Komma). Leer = die des thorsten_emotional-
        # Modells. Was nicht in der Liste steht, wird verworfen.
        "emotion_list": "neutral, amused, surprised, sleepy",
        # Max. Antwortlaenge in Tokens. Konfigurierbar (statt fest 150),
        # weil manche Modelle (z.B. lfm2.5, getestet 2026-08-14) intern
        # laenger "denken" bevor die eigentliche Antwort kommt -- bei zu
        # knappem Budget bricht die Antwort mitten im Denken ab und wird
        # dadurch komplett verworfen (siehe <think>-Kaputt-Filter in
        # _bot_ollama). Bewusst NICHT pauschal global hochgesetzt, damit
        # das eingespielte Hauptmodell (kurze, knappe CB-Antworten) nicht
        # beeinflusst wird -- pro Bot-Konfiguration einstellbar.
        "ollama_num_predict": 150,
        # Personen-Gedaechtnis: manuell gepflegte Notizen pro Name, siehe
        # _bot_build_prompt. Liste aus {"name": ..., "notes": ...}.
        "memory": [],
        # Notizbuch: Robert merkt sich SELBST Dinge per Tool-Call (siehe
        # Nachgang/_bot_save_note), im Unterschied zum Personen-
        # Gedaechtnis oben (das pflegt der Admin manuell). Liste aus
        # {"ts": ..., "text": ...}, aelteste zuerst raus (siehe _bot_save_note).
        "notebook_enabled": False,
        # Stiller Mitschreiber: hoert ALLE Sprueche mit und schlaegt bei
        # Stichworten (Geburtstag, Urlaub, krank ...) Notizen vor -- auch aus
        # Gespraechen, die nicht an Robert gerichtet waren. Nur Vorschlaege,
        # Robert benutzt sie erst nach Freigabe im Web.
        "mitschreiber_enabled": True,
        "notebook": [],
        # System-Anweisung fürs Modell (leer = _BOT_SYSTEM_DEFAULT).
        # Platzhalter {name} und {persona} werden eingesetzt.
        "system_prompt": "",
        # Anbieter des Sprachmodells: "ollama" (lokal/eigener Server) oder
        # "gemini" (Google-Cloud, schneller). Bei gemini gelten gemini_*.
        "provider": "ollama",
        "gemini_api_key": "",
        "gemini_model": "gemini-flash-lite-latest",
        "ollama_url": "",
        "ollama_model": "qwen3:14b",
        # 0 = Modell nach jeder Antwort entladen (geteilte GPU), "2h" o.Ä. =
        # im RAM halten (eigener CPU-Server, spart den ~1 min Erst-Load)
        "ollama_keep_alive": 0,
        # Optionaler Zugangs-Token, wenn der Ollama-Server hinter einem
        # Passwort-Proxy steht (Basic-Auth, Benutzer "frn"). Leer = ohne.
        "ollama_token": "",
        "rooms": [],
        # Websuche: "Robert, such mal nach ..." / "Robert, google mal ..."
        # fragt die lokale SearXNG-Instanz ab, Treffer landen als Zusatz-
        # Kontext im System-Prompt (siehe _bot_websearch). Kostenlos, da
        # selbst gehostet — kein Cloud-Suchdienst mit Zusatzkosten.
        "websearch": {
            "enabled": False,
            "searxng_url": "http://127.0.0.1:8075/search",
            "max_results": 3,
            # Dauert die Suche laenger als hinweis_s Sekunden, sagt der Funker
            # vorab einen fertig erzeugten Satz (0 = aus). Leere Liste = Standard.
            "hinweis_s": 2.0,
            "hinweis_texte": [],
        },
        # Sprachsteuerung über Funk: "<Name> aus" macht stumm, "<Name> start"
        # weckt wieder. Greift auch bei deaktiviertem Bot (sonst kein Wecken).
        "control": {
            "enabled": True,
            "off": ["aus", "sendepause", "schlafen", "ruhe", "funkstille"],
            "on":  ["start", "an", "aufwachen", "wach auf", "weiter"],
            "confirm": True,
            "reply_off": "Alles klar, ich halt mich raus. Meldet euch, wenn ihr mich braucht.",
            "reply_on":  "Bin wieder da. Was gibt es?",
        },
    }

    # Allgemeine Anrufe, auf die der Bot auch ohne Namensnennung reagiert.
    # Begrüßungen NUR wenn erkennbar an die Runde gerichtet (an alle/zusammen/
    # miteinander/die Runde) -- "Guten Morgen Gottfried" (an eine bestimmte
    # Person) oder ein blankes "Guten Morgen." sollen NICHT triggern, sonst
    # antwortet Robert auf jeden beliebigen Gruß im Kanal.
    _BOT_CALL_RE = re.compile(
        r"\bqrv\b|\bcq\w*\b"  # cq, cqcq, cqcqr, cqde... (allgemeiner Anruf,
                              # Whisper schreibt "CQ CQ" oft als ein Wort)
        r"|jemand\s+(da|dran|drauf|erreichbar|zu\s*h[öo]ren"
        r"|auf\s+dem\s+kanal|auf\s+der\s+frequenz)"
        r"|h[öo]rt\s+(mich|da|hier)\s+(irgend)?(jemand|einer|wer)\b"
        r"|(ist|is)\s+(da|hier)\s+((irgend)?jemand|einer|wer)\b"
        r"|(ist|is)\s+(einer|wer|jemand)\s+(da|hier)\b"
        r"|(einer|wer|keiner|niemand)\s+(da|hier|qrv|auf\s+dem\s+kanal)"
        r"|(guten\s+(morgen|tag|abend)|moin\s*moin|moin|hallo)\s+"
        r"(an\s+alle|zusammen|alle|die\s+runde|in\s+die\s+runde|miteinander)\b")

    # Auslöser für die Websuche, z.B. "Robert, such mal nach dem Wetter" oder
    # "google mal die Höhe vom Fernsehturm". "nach" ist bei such/durchsuch/
    # recherchier PFLICHT, um Alltagssätze wie "ich such noch meine Antenne"
    # nicht fälschlich als Suchauftrag zu werten.
    _BOT_SEARCH_RE = re.compile(
        r"(?:goo?g(?:le)?|gugl\w*)\s+(?:mal\s+)?(?:bitte\s+)?(.+)"
        r"|(?:such(?:e|st)?|durchsuch\w*|recherchier\w*)"
        r"\s+(?:mal\s+)?(?:bitte\s+)?nach\s+(.+)"
        r"|nach\s+(.+?)\s+(?:mal\s+)?such\w*\b",
        re.IGNORECASE)

    # Wetter wird NICHT dem Modell ueberlassen (LLM-Tool-Calling hat sich bei
    # manchen Modellen als unzuverlaessig erwiesen, z.B. qwen3.5 -- 2026-08-15
    # getestet: hat auf eine klare Wetterfrage kein einziges Mal selbst die
    # Websuche ausgeloest, stattdessen Wetter frei erfunden trotz explizitem
    # Prompt-Verbot). Erzwingt die Suche deterministisch, sobald ein Wetter-
    # Stichwort im gehoerten Text vorkommt -- unabhaengig von der genauen
    # Formulierung (im Unterschied zu _BOT_SEARCH_RE, das eine explizite
    # "such mal nach"-Phrase braucht).
    # Aktuelle Themen (Sport/Nachrichten) wie das Wetter deterministisch
    # nachschlagen: das Modell rief das websearch-Tool auf "Robert, gegen wen
    # muss ... am Wochenende spielen?" NICHT auf und erfand eine Antwort
    # (2026-09-17 14:15). Nur bei FRAGEN, damit Erzaehlungen ("wir haben
    # gestern Karten gespielt") keine Suche ausloesen.
    _BOT_AKTUELL_RE = re.compile(
        r"\b(bundesliga|liga|fu(?:ß|ss)ball\w*|spiel(?:t|te|ten|en|plan|stand)|"
        r"gespielt|ergebnis\w*|tabelle\w*|gewonnen|verloren|unentschieden|"
        r"nachricht\w*|news|schlagzeile\w*|neuigkeit\w*|tagesschau|"
        r"dortmund|bayern|bvb|hsv|schalke|paderborn|gladbach|leverkusen|pokal|anstoß|anstoss|erspiel\w*)\b",
        re.IGNORECASE)
    _BOT_FRAGE_RE = re.compile(
        r"\?|\b(wer|wie|was|wann|wo|welche\w*|gegen\s+wen|weißt\s+du|weisst\s+du)\b",
        re.IGNORECASE)

    @staticmethod
    def _bot_suchtext(text: str, name: str) -> str:
        """Gehoerten Satz als Suchanfrage: Anrede/Name/Fuellwoerter vorne weg."""
        q = re.sub(rf"\b{re.escape(name)}\b[,!.]?", " ", text, flags=re.IGNORECASE)
        q = re.sub(r"^\s*(?:(?:so|ja|also|hallo|moin|na|du|sag\s+mal)[\s,!.]+)+", "",
                   q, flags=re.IGNORECASE)
        return re.sub(r"\s{2,}", " ", q).strip(" .,!?;:\"'")[:200]

    _BOT_WEATHER_RE = re.compile(
        r"\b(regen\w*|regnet|wetter\w*|sonne|sonnig\w*|schnee\w*|schneit\w*|"
        r"gewitter\w*|sturm\w*|windig\w*|bew[öo]lkt\w*|wolke\w*|hagel\w*|"
        r"frost\w*|nebel\w*|temperatur\w*|gradzahl\w*)\b",
        re.IGNORECASE)

    # Echtes Ollama-Tool-Calling als Ergaenzung zum Regex-Trigger oben: der
    # Regex fängt nur explizite Befehle ("such mal nach X"), das Modell kann
    # damit zusaetzlich SELBST erkennen, wenn es ein erwaehntes Thema nicht
    # kennt, und von sich aus nachschlagen -- bestaetigt getestet (Modell hat
    # "tools"-Capability laut /api/show, reagiert mit sauberem tool_calls
    # statt zu halluzinieren). Nur ~60 Prompt-Tokens Mehraufwand pro Anfrage.
    _BOT_WEBSEARCH_TOOL = [{
        "type": "function",
        "function": {
            "name": "websearch",
            "description": ("Durchsucht das Internet nach aktuellen Informationen zu "
                            "einem Thema/Begriff, den du nicht kennst oder wo du dir "
                            "unsicher bist."),
            "parameters": {
                "type": "object",
                "properties": {"query": {"type": "string", "description": "Suchbegriff"}},
                "required": ["query"],
            },
        },
    }]

    # Notizbuch-Tool: Robert kann sich per Tool-Call SELBST etwas dauerhaft
    # merken (im Unterschied zum Personen-Gedaechtnis, das der Admin manuell
    # pflegt). Bewusst als eigenstaendiges Tool statt automatisch aus jeder
    # Antwort abzuleiten -- das Modell entscheidet selbst, was wirklich
    # merkenswert ist, sonst wuerde bei jedem Smalltalk etwas gespeichert.

    # Einstellungen je Raum (03.11.): voice.bot.raeume = {Raum: {Schluessel:
    # Wert}} enthaelt nur Abweichungen von den Grundwerten; bots_weitere[i].raeume
    # genauso fuer Susi. "gruppe" fasst Raeume zusammen, die Notizbuch und
    # Tagesrueckblick teilen (andere Funkrunden im FRN-System). Raeume ohne
    # Gruppe bilden die Standardgruppe mit dem bisherigen Notizbuch
    # (voice.bot.notebook) und Rueckblick; benannte Gruppen liegen unter
    # voice.bot.gruppen[Name].notebook bzw. tagesrueckblick.json "gruppen".
    _RAUM_BOOL = ("enabled", "only_when_addressed", "begruessung_enabled",
                  "mitschreiber_enabled", "notebook_enabled", "rueckblick_enabled",
                  "nachrichten_enabled", "tagesprogramm_enabled")
    _RAUM_ZAHL = ("cooldown_s", "conversation_window_s", "follow_up_window_s",
                  "follow_up_max", "silence_call_threshold_s", "begruessung_ruhe_h",
                  "begruessung_min_sprueche", "begruessung_warte_min",
                  "begruessung_warte_max", "temperature", "nachfragen")
    _RAUM_TEXT = ("persona", "gruppe")
    _RAUM_LABEL = {
        "only_when_addressed": "nur auf Ansprache", "begruessung_enabled": "Begrüßung",
        "mitschreiber_enabled": "Mitschreiber", "notebook_enabled": "Notizbuch",
        "rueckblick_enabled": "Rückblick", "nachrichten_enabled": "Nachrichten",
        "tagesprogramm_enabled": "Tagesprogramm", "websearch_enabled": "Websuche",
        "cooldown_s": "Cooldown s", "conversation_window_s": "Gesprächsfenster s",
        "follow_up_window_s": "Anschlussfragen s", "follow_up_max": "Anschlussfragen max",
        "silence_call_threshold_s": "Ruf nach Stille s", "begruessung_ruhe_h": "Begrüßung Ruhe h",
        "begruessung_min_sprueche": "Begrüßung ab Sprüchen",
        "begruessung_warte_min": "Begrüßung Warten min", "begruessung_warte_max": "Begrüßung Warten max",
        "temperature": "Temperatur", "nachfragen": "Nachfragen", "gruppe": "Gruppe"}

    @staticmethod
    def _raum_werte(b: dict | None, raum: str) -> dict:
        r = ((b or {}).get("raeume") or {}).get(raum) if raum else None
        return r if isinstance(r, dict) else {}

    def _bot_cfg(self, raum: str | None = None) -> dict:
        robert = self.cfg.get("voice", {}).get("bot", {})
        raum = _BOT_RAUM.get() if raum is None else raum
        bid = _BOT_KONTEXT.get()
        extra = self._bot_weitere_cfg(bid) if bid else None
        out = {**self._BOT_DEFAULTS, **robert}
        an = bool(out.get("enabled"))
        r_robert = self._raum_werte(robert, raum)
        self._raum_ueberlagern(out, r_robert)
        if extra is not None:
            out.update(extra)
            an = bool(extra.get("enabled", an))
            r_eigen = self._raum_werte(extra, raum)
            self._raum_ueberlagern(out, r_eigen)
        else:
            r_eigen = r_robert
        # Ein/Aus: global UND Raum, und nur der eigene Raumwert -- "Robert aus"
        # in einem Raum darf Susi dort nicht mit abschalten.
        out["_an_global"] = an
        out["enabled"] = an and r_eigen.get("enabled") is not False
        out["_raum"] = raum
        gruppe = self._gruppe_von(raum)
        out["_gruppe"] = gruppe
        if gruppe:
            out["notebook"] = list(((robert.get("gruppen") or {}).get(gruppe) or {})
                                   .get("notebook") or [])
        out.pop("raeume", None)
        out.pop("gruppen", None)
        return out

    @staticmethod
    def _raum_ueberlagern(out: dict, werte: dict) -> None:
        for k, v in werte.items():
            if k in ("enabled", "gruppe"):
                continue
            if k == "websearch_enabled":
                out["websearch"] = dict(out.get("websearch") or {}, enabled=bool(v))
            else:
                out[k] = v

    def _gruppe_von(self, raum: str) -> str:
        """Gruppe eines Raums ("" = Standardgruppe)."""
        robert = self.cfg.get("voice", {}).get("bot", {})
        return str(self._raum_werte(robert, raum).get("gruppe") or "").strip()

    def _gruppen(self) -> dict[str, list[str]]:
        """{Gruppe: Raeume}; "" = Standardgruppe. Deren Raumliste ist leer, wenn
        Robert in allen Raeumen spricht (dann: alle ausser benannten Gruppen)."""
        robert = self.cfg.get("voice", {}).get("bot", {})
        benannt: dict[str, list[str]] = {}
        for raum, w in (robert.get("raeume") or {}).items():
            g = str((w or {}).get("gruppe") or "").strip() if isinstance(w, dict) else ""
            if g:
                benannt.setdefault(g, []).append(raum)
        alle_benannt = {r for rs in benannt.values() for r in rs}
        std = [r for r in (robert.get("rooms") or []) if r not in alle_benannt]
        return {"": std, **benannt}

    def _raum_setzen(self, raum: str):
        """tok = self._raum_setzen(r) ... _BOT_RAUM.reset(tok)"""
        return _BOT_RAUM.set(raum or "")

    def _aus_in_raeumen(self, b: dict | None) -> list[str]:
        """Raeume, in denen dieser Bot per Raumwert (z.B. Funkbefehl) aus ist."""
        return [r for r, w in ((b or {}).get("raeume") or {}).items()
                if isinstance(w, dict) and w.get("enabled") is False]

    # Weitere KI-Funker (12.10., "Susi"): voice.bots_weitere ist eine Liste von
    # Ueberlagerungen fuer voice.bot -- jeder erbt alles von Robert (Modell,
    # Websuche, Tagesprogramm, Gedaechtnis, Bremsen) und bringt nur id, name,
    # trigger, persona, xtts_speaker und enabled selbst mit.
    def _bot_weitere_cfg(self, bid: str) -> dict | None:
        for b in self.cfg.get("voice", {}).get("bots_weitere") or []:
            if isinstance(b, dict) and b.get("id") == bid:
                return b
        return None

    def _bot_namen(self) -> dict[str, list[str]]:
        """{Anzeigename: Trigger-Woerter} aller KI-Funker, fuer die Namensfilter
        in Archiv und Debug-Anzeige."""
        namen = {}
        for bid in self._bot_ids():
            b = self.cfg.get("voice", {}).get("bot", {}) if not bid else self._bot_weitere_cfg(bid)
            name = (b or {}).get("name") or ("Robert" if not bid else bid)
            trigger = (b or {}).get("trigger") or [name]
            namen[name] = sorted({str(t).strip().lower() for t in trigger if str(t).strip()})
        return namen

    def _bot_ids(self) -> list[str]:
        return [""] + [b["id"] for b in self.cfg.get("voice", {}).get("bots_weitere") or []
                       if isinstance(b, dict) and b.get("id")]

    def _bot_im(self, bid: str):
        """Kontext fuer einen Bot setzen: tok = self._bot_im(id) ... _BOT_KONTEXT.reset(tok)"""
        return _BOT_KONTEXT.set(bid)

    def _bot_feld(self, key: str) -> dict:
        return self._bot_zust.setdefault(_BOT_KONTEXT.get(), {}).setdefault(key, {})

    @property
    def _bot_last_reply(self) -> dict:
        return self._bot_feld("last_reply")

    @property
    def _anschluss_folge(self) -> dict:
        return self._bot_feld("anschluss")

    @property
    def _anschluss_offen(self) -> dict:
        """Raum -> Zeit einer Anschlussfrage, auf die noch nicht gesendet wurde."""
        return self._bot_feld("anschluss_offen")

    @property
    def _kurzruf_zuletzt(self) -> dict:
        return self._bot_feld("kurzruf")

    def _bot_zuletzt_alle(self, room: str) -> float:
        """Letzte Sendung irgendeines Bots im Raum."""
        return max((z.get("last_reply", {}).get(room, 0.0) for z in self._bot_zust.values()),
                   default=0.0)

    def _bot_id_von_name(self, name: str) -> str | None:
        """Bot-ID zu einem Rufzeichen ("" = Robert), None = kein Bot."""
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                if (self._bot_cfg().get("name") or "Robert") == name:
                    return bid
            finally:
                _BOT_KONTEXT.reset(tok)
        return None

    def _bot_namen_alle(self) -> list[str]:
        namen = []
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                namen.append(self._bot_cfg().get("name") or "Robert")
            finally:
                _BOT_KONTEXT.reset(tok)
        return namen

    def _bot_tx_merken(self, room: str, t0: float, t1: float, text: str, name: str) -> None:
        own = self._bot_own_tx.setdefault(room, [])
        own.append((t0, t1, text))
        del own[:-6]
        self._bot_tx_wer[t0] = name
        self._zello_text(room, name, text)
        for alt in [k for k in self._bot_tx_wer if k < t0 - 7200]:
            del self._bot_tx_wer[alt]

    def _web_sprecher(self, info: dict) -> str:
        """Name fuer Sendungen ueber die Web-Sendetaste: Feld "sprecher" des
        Web-Benutzers, sonst sein Rufzeichen, wenn es einer Stimmprobe
        entspricht (Joerg/Jörg), sonst das Rufzeichen."""
        u = self.users.get((info.get("user") or "").lower()) or {}
        if u.get("sprecher"):
            return u["sprecher"]
        cs = (info.get("callsign") or "").strip()
        for n in (getattr(self, "_speaker_enrollments", None) or {}):
            if self._namen_norm(n) == self._namen_norm(cs):
                return n
        return cs

    def _web_tx_merken(self, room: str, t0: float, t1: float, name: str) -> None:
        if not name or t1 - t0 < 0.3:
            return
        fenster = self.__dict__.setdefault("_web_tx", {}).setdefault(room, [])
        fenster.append((t0, t1, name))
        del fenster[:-10]

    def _web_tx_sprecher(self, room: str, ts: float, dur: float) -> str:
        """Liegt die Aufnahme ueberwiegend (80 %) in einer Web-Sendung? -> Name."""
        ende = ts + max(dur, 0.1)
        for t0, t1, name in (self.__dict__.get("_web_tx") or {}).get(room, []):
            ueber = min(ende, t1 + 1.5) - max(ts, t0 - 0.5)
            if ueber >= 0.8 * (ende - ts):
                return name
        return ""

    def _bot_sender_name(self, t0: float) -> str:
        return self._bot_tx_wer.get(t0) or (self.cfg.get("voice", {}).get("bot", {}).get("name") or "Robert")

    def _bot_is_own(self, room_name: str, text: str, ts: float) -> bool:
        """Eigene Sendung im Transkript wiedererkennen (Echo-Schutz):
        Aufnahmezeit fällt in ein eigenes Sendefenster ODER der Text ähnelt
        stark dem zuletzt selbst Gesagten."""
        low = text.lower()
        # Fenster endet mit dem Sendeschluss (20.10.): mit +3s galt eine
        # schnelle Antwort ("Man kann zufrieden sein." 2,6s danach) als Echo,
        # landete als eigener Satz im Verlauf und loeste nichts aus -- 75
        # fremde Sprueche seit 10.09. Was nach t1 anfaengt, ist nicht von ihm.
        for t0, t1, sent in self._bot_own_tx.get(room_name, []):
            if t0 - 3.0 <= ts <= t1:
                return True
            if sent and difflib.SequenceMatcher(
                    None, low, sent.lower(), autojunk=False).ratio() > 0.7:
                return True
        return False

    # Dauerhaftes Antwort-Protokoll (2026-09-18). Die Analyse-Seite suchte
    # Roberts Sendungen ueber das Rufzeichen im Archiv -- das bekommt nur, wessen
    # Aufnahme KOMPLETT in seinem Sendefenster liegt (_bot_own_recording). Bei
    # dichtem Funkverkehr steckt seine Antwort aber im selben Mitschnitt wie der
    # Anruf davor (18.09. 07:27:43: "Gruess dich, Robert, hier ist Gottfried.
    # Hallo Alex, mir geht's gut..."), dann fehlt er in der Liste, obwohl er
    # gesendet hat. Das Protokoll haengt nicht am Mitschnitt.
    _PROTOKOLL_MAX = 5000

    # Angesprochene Anlaesse (15.12.): Der Verlauf im Prompt reicht nur eine Stunde
    # zurueck (und das Modell ueberliest ihn). So gratulierte Robert am 14.12. mehrfach
    # und am 15.12. noch einmal "nachtraeglich", die Goldene Hochzeit sprach er binnen
    # zehn Minuten zweimal an. Darum steht hier dauerhaft, WEM er WOZU schon etwas
    # gesagt hat; der Prompt bekommt die Liste fuer die gerade anwesenden Personen.
    _ANLASS_ARTEN = (
        ("Geburtstag", re.compile(r"geburtstag|gl[üu]ckwunsch|gratul|alles gute zum", re.I)),
        ("Hochzeit/Jubiläum", re.compile(r"hochzeit|verheiratet|jubil[äa]um|hochzeitstag", re.I)),
        ("Urlaub", re.compile(r"urlaub|ferien", re.I)),
        ("Krankheit/Arzt", re.compile(r"krankenhaus|\boperation|\bop\b|\barzt\b|gute besserung|genesung", re.I)),
    )
    _ANGESPROCHEN_TAGE = 4

    def _angesprochen_laden(self) -> list:
        if getattr(self, "_angesprochen", None) is None:
            try:
                d = json.loads((_DATEN / "angesprochen.json").read_text(encoding="utf-8"))
                self._angesprochen = [x for x in d if isinstance(x, dict)]
            except Exception:
                self._angesprochen = []
        return self._angesprochen

    def _angesprochen_merken(self, antwort: str, t0: float) -> None:
        """Erkennt in einer gesendeten Antwort Anlaesse je Person und hakt sie ab."""
        try:
            bot = self._bot_cfg()
            namen = [n for n in self._bekannte_namen(bot) if n]
            if not namen:
                return
            liste = self._angesprochen_laden()
            wer = bot.get("name") or "Robert"
            neu = []
            saetze = re.split(r"(?<=[.!?])\s+", antwort)
            for art, rx in self._ANLASS_ARTEN:
                for satz in saetze:
                    if not rx.search(satz):
                        continue
                    im_satz = [n for n in namen if re.search(rf"\b{re.escape(n)}\b", satz, re.I)]
                    if not im_satz:
                        im_satz = [n for n in namen if re.search(rf"\b{re.escape(n)}\b", antwort, re.I)]
                        if len(im_satz) != 1:
                            continue
                    for n in im_satz:
                        neu.append({"ts": t0, "person": n, "anlass": art, "bot": wer})
            if not neu:
                return
            grenze = time.time() - self._ANGESPROCHEN_TAGE * 86400
            liste[:] = [x for x in liste if float(x.get("ts") or 0) >= grenze] + neu
            tmp = (_DATEN / "angesprochen.json").with_suffix(".tmp")
            tmp.write_text(json.dumps(liste, ensure_ascii=False, indent=1), encoding="utf-8")
            os.chmod(tmp, 0o600)
            tmp.replace(_DATEN / "angesprochen.json")
            log.info("KI-Funker: Anlass abgehakt: %s", ", ".join(f"{x['person']}/{x['anlass']}" for x in neu))
        except Exception as e:
            log.warning("KI-Funker: Anlass-Merker nicht gespeichert: %s", e)

    def _angesprochen_text(self, window: str) -> str:
        """Liste der schon angesprochenen Anlaesse fuer Personen, die im Gespraech vorkommen."""
        grenze = time.time() - self._ANGESPROCHEN_TAGE * 86400
        je: dict = {}
        for x in self._angesprochen_laden():
            ts = float(x.get("ts") or 0)
            if ts < grenze or str(x.get("person", "")).lower() not in window:
                continue
            je.setdefault((x["person"], x["anlass"]), []).append((ts, x.get("bot") or "Robert"))
        zeilen = []
        for (person, anlass), l in sorted(je.items()):
            ts, wer = max(l)
            d = datetime.fromtimestamp(ts)
            zeilen.append(f"- {person}: {anlass} schon angesprochen ({len(l)}x, zuletzt "
                          f"{self._WOCHENTAGE[d.weekday()]} {d:%d.%m. %H:%M}, von {wer})")
        return "\n".join(zeilen)

    def _bot_protokoll(self, room: str, t0: float, t1: float, antwort: str,
                       gehoert: str, heard_ts: float) -> None:
        """Haengt eine gesendete Antwort an bot_replies.jsonl (eine Zeile je
        Antwort). Fehler hier duerfen den Funkbetrieb nicht stoeren."""
        self._angesprochen_merken(antwort, t0)
        try:
            # bot: wer gesendet hat (seit Susi, 2026-10-14) -- aeltere
            # Zeilen ohne das Feld sind Robert.
            zeile = json.dumps({"ts": round(t0, 3), "ende": round(t1, 3),
                                "bot": self._bot_cfg().get("name") or "Robert",
                                "room": room, "text": antwort,
                                "gehoert": gehoert, "gehoert_ts": round(heard_ts, 3)},
                               ensure_ascii=False)
            with open(self._bot_protokoll_pfad, "a", encoding="utf-8") as f:
                f.write(zeile + "\n")
        except Exception as e:
            log.warning("KI-Funker: Antwort-Protokoll nicht geschrieben: %s", e)

    def _bot_protokoll_lesen(self, datum: str = "", limit: int = 50) -> list:
        """Antworten aus dem Protokoll, neueste zuerst. datum = YYYY-MM-DD
        (leer: alle)."""
        pfad = self._bot_protokoll_pfad
        if not pfad.exists():
            return []
        out = []
        try:
            with open(pfad, encoding="utf-8") as f:
                zeilen = f.readlines()[-self._PROTOKOLL_MAX:]
        except OSError as e:
            log.warning("KI-Funker: Antwort-Protokoll nicht lesbar: %s", e)
            return []
        for z in reversed(zeilen):
            try:
                e = json.loads(z)
            except ValueError:
                continue
            if datum and datetime.fromtimestamp(e["ts"]).strftime("%Y-%m-%d") != datum:
                continue
            out.append(e)
            if len(out) >= limit:
                break
        return out

    def _bot_own_recording(self, room: str, ts: float, duration_s: float):
        """Liefert (t0, t1, text) der eigenen Sendung, in der eine Aufnahme
        KOMPLETT liegt -- sonst None. Bewusst strenger als _bot_is_own (das
        fuer den Echo-Schutz absichtlich grosszuegig ist): dort reicht der
        ANFANG in einem +-3s-Fenster, was dazu fuehrte, dass eine fremde
        Durchsage kurz vor/nach Roberts Sendung seinen Text UND sein
        Rufzeichen erbte (2026-09-14: Chunk ab 16:39:09 enthielt erst einen
        anderen Sprecher, Robert sendete erst ab 16:39:13 -- alle Teile
        landeten als "Robert" mit seinem Satz im Archiv, einer davon 3.3s
        NACH seinem Sendeschluss). Fuer "das ist seine eigene Sendung" muss
        die Aufnahme ganz im Sendefenster liegen."""
        if duration_s <= 0:
            return None
        end = ts + duration_s
        for t0, t1, sent in self._bot_own_tx.get(room, []):
            if ts >= t0 - 1.0 and end <= t1 + 2.0:
                return (t0, t1, sent)
        return None

    # Spassvogel-Schutz (2026-09-29): Einer ruft immer wieder nur "Robert."
    # und buegelt dabei auch ueber andere -- dann klebt ein "Robert" am Ende
    # fremder Sprueche ("... ob du schon bei der Vor- Robert."). Robert hat
    # jedes Mal geantwortet, und jede Antwort oeffnete das Anschlussfenster,
    # in dem er dann ins Gespraech von Ingo und Joerg quatschte (07:36-07:41).
    # Als echte Ansprache zaehlt der Name nur, wenn der Spruch eine Frage ist,
    # ein Gruss direkt davor steht ("Hallo Robert") oder danach noch was kommt
    # ("Robert, bist du da"). Kurzrufe ("Robert?", "Moin Robert") hoechstens
    # einmal je voice.bot.kurzruf_sperre_s (Standard 10 min) und Raum.
    _GRUSS_VOR_NAME = re.compile(r"\b(hallo|moin|morgen|tag|abend|servus|hey|hi|na|hei|qrz|cq)\W*$")

    # Erzaehlung UEBER einen (anderen) Robert statt Ansprache (02.10.: "Und da
    # war erst Robert, der sagt, ich uebernehme das Haus" loeste 13 Minuten
    # Antwortkette aus).
    _ERWAEHNT_VOR = re.compile(
        r"\b(der|den|dem|des|vom|von|mit|beim|bei|zum|f[uü]r|fuer|[uü]ber|ueber|ohne|"
        r"unser\w*|mein\w*|dein\w*|sein\w*|ihr\w*|ein|einen|einem|kein\w*|namens)\W*$")
    # "den/dem" raus (10.10.): "Robert, den Zuhälter" ist ein Spitzname, kein Relativsatz
    _ERWAEHNT_NACH = re.compile(r"^\W*(der|wo|welcher)\s+\w+")
    _ERWAEHNT_DIREKT = re.compile(
        r"\b(der|den|dem|des|vom|von|mit|beim|bei|zum|f[uü]r|fuer|[uü]ber|ueber|ohne|namens)\s+$")
    _DU_RE = re.compile(r"\b(du|dir|dich|dein\w*)\b")

    # "Was macht dein Robert?" (16.10., an Susi): Besitzwort vor dem Namen ist
    # Rede UEBER ihn, auch in einer Frage. Ausnahme Kosename: "Na mein Robert,
    # wie geht's dir?" -- "mein" direkt vor dem Namen und danach Komma oder
    # Satzende ist Anrede, das entscheiden die normalen Regeln unten.
    _BESITZ_VOR_NAME = re.compile(
        r"\b(?:dein|deine|deinem|deinen|deiner|mein|meine|meinem|meinen|meiner|"
        r"euer|eure|eurem|euren|unser\w*)\s+$")
    _KOSENAME_NACH = re.compile(r"^\s*[,!?]")
    # Funk-Schlussformel ", kommt." / ", kommen." am Satzende ist ein Anruf,
    # auch mit "den" davor (24.10. #35107: "QRZ den Robert und seine Pferde,
    # kommt." -- blieb als Erzaehlung unbeantwortet).
    _KOMMT_SCHLUSS = re.compile(r",\s*(?:so\s+)?komm(?:t|en)\s*$")

    # Gruss an ihn ist eine Ansprache, auch in der dritten Person (22.12.
    # NRWFUNK: "Ich gruesse auch den Robert in Geseke ..." blieb als Erzaehlung
    # liegen). Nicht: "Gruesse von Robert" / "vom Robert".
    _GRUSS_AN_NAME = re.compile(r"\b(?:grüß|grüss|gruß|gruss)\w*(?:\s+(?!von\b|vom\b)\w+){0,4}\s*$")

    def _nur_erwaehnt(self, low: str, m) -> bool:
        anfang = max(low.rfind(z, 0, m.start()) for z in ".!?")
        if self._GRUSS_AN_NAME.search(low[anfang + 1:m.start()]):
            return False
        besitz = self._BESITZ_VOR_NAME.search(low[anfang + 1:m.start()])
        if besitz and not (besitz.group(0).startswith("mein")
                           and self._KOSENAME_NACH.match(low[m.end():])):
            return True
        ende = min([i for i in (low.find(z, m.end()) for z in ".!?") if i >= 0] or [len(low)])
        # 02.12. 16:42 "Wunder, vom Robert hat nichts erzaehlt, ne?" -- Praeposition/
        # Artikel DIREKT vor dem Namen ist Rede ueber ihn, auch als Frage. Nur
        # die Schlussformel ", kommt." macht daraus wieder einen Anruf.
        if (self._ERWAEHNT_DIREKT.search(low[anfang + 1:m.start()])
                and not self._KOMMT_SCHLUSS.search(low[m.end():ende])):
            return True
        if ende < len(low) and low[ende] == "?":
            return False
        if self._DU_RE.search(low[anfang + 1:ende]):
            return False
        if self._KOMMT_SCHLUSS.search(low[m.end():ende]):
            return False
        return bool(self._ERWAEHNT_VOR.search(low[anfang + 1:m.start()])
                    or self._ERWAEHNT_NACH.search(low[m.end():ende]))

    def _namensruf(self, low: str, triggers: list) -> str | None:
        """None = Name faellt nicht; "echt" = richtige Ansprache; "kurz" = nur
        Name (+Gruss/Frage), max. 3 Woerter; "angehaengt" = Name ohne Frage,
        ohne Gruss und ohne etwas danach -- zaehlt nicht als Ansprache;
        "erwaehnt" = es wird ueber jemanden mit dem Namen erzaehlt."""
        treffer = []
        for t in triggers:
            treffer += list(re.finditer(r"\b" + re.escape(t), low))
        if not treffer:
            return None
        if all(self._nur_erwaehnt(low, m) for m in treffer):
            return "erwaehnt"
        frage = "?" in low
        worte = len(re.findall(r"\w+", low))
        echt = frage
        for m in treffer:
            danach = len(re.findall(r"\w+", low[m.end():]))
            # Schon 1 Wort danach reicht ("Robert, sprech") -- ist das alles,
            # greift unten die Kurzruf-Sperre. Name als LETZTES Wort ohne
            # Frage/Gruss ist das Muster des Spassvogels.
            if (danach >= 1 or self._GRUSS_VOR_NAME.search(low[:m.start()])
                    or self._GRUSS_AN_NAME.search(low[:m.start()])):
                echt = True
        if not echt:
            return "angehaengt"
        return "kurz" if worte <= 3 else "echt"

    def _angehaengt_als_anschluss(self, bot: dict, room: str, low: str,
                                  triggers: list, seit_s: float) -> bool:
        """Angehaengter Name im Anschlussfenster zaehlt wie ein Spruch ohne Namen,
        wenn noch mind. 3 Woerter Inhalt da sind und kein anderer bekannter Name
        drinsteht -- "Aeh, Joerg, ... ob du schon bei der Vor- Robert." (29.09.)
        und "Nicht dich, sondern Susi." (16.10.) beantwortete das Modell im
        Test (28.10.) jedes Mal statt SKIP."""
        folge_s = float(bot.get("follow_up_window_s", 120))
        if folge_s <= 0 or seit_s >= folge_s or self._anschluss_erschoepft(bot, room):
            return False
        worte = [w for w in re.findall(r"\w+", low) if w not in triggers]
        if len(worte) < 3:
            return False
        andere = {n.lower() for n in self._bekannte_namen(bot)}
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                andere.add((self._bot_cfg().get("name") or "Robert").lower())
            finally:
                _BOT_KONTEXT.reset(tok)
        andere -= set(triggers)
        return not any(re.search(r"\b" + re.escape(n), low) for n in andere if n)

    # Kettenbremse nur bei Betrieb (29.10.): Anton und Robert im reinen
    # Wechsel brach nach 3 Anschluss-Antworten ab. Die Bremse ist fuer
    # fremde Gespraeche gedacht (02.10.) -- reden in den letzten 5 Minuten
    # immer nur einer und ein KI-Funker abwechselnd, greift sie nicht.
    _ZWIEGESPRAECH_S = 300.0

    def _nur_wechsel(self, room: str) -> bool:
        grenze = time.time() - self._ZWIEGESPRAECH_S
        folge = [w.endswith(" (du)") for t, w, _x in self._room_hist.get(room, []) if t >= grenze]
        if True not in folge:
            return False
        # erst ab dem Spruch vor der ersten Bot-Antwort -- was davor lief
        # ("Goodbye." und dann der Ruf), gehoert nicht zum Gespraech
        folge = folge[max(0, folge.index(True) - 1):]
        return not any(not a and not b for a, b in zip(folge, folge[1:]))

    def _anschluss_erschoepft(self, bot: dict, room: str) -> bool:
        maxi = int(bot.get("follow_up_max", 3) or 0)
        return (maxi > 0 and self._anschluss_folge.get(room, 0) >= maxi
                and not self._nur_wechsel(room))

    def _hotword_liste(self, low: str) -> bool:
        """Besteht der Spruch fast nur aus Whisper-Hotwords? ("Ciao, Robert, Eddie,
        Eickelborn, Lippstadt." am 07.10. -- Whisper erfindet bei unklarem Ton gern
        eine Aufzaehlung aus seiner Hotword-Liste; 12 Faelle seit 20.09.)"""
        # Oft verstuemmelt Whisper die Hotwords dabei ("80er, 80er, Oelsteine,
        # Lippen, Susi, Oelsteine." am 20.10.) -- dann zaehlt die Form: mind. 5
        # Bruchstuecke zu je hoechstens 2 Woertern, keine Frage.
        stuecke = [f for f in re.split(r"[,.!;]+", low) if re.search(r"\w", f)]
        # Hoechstens EIN Zwei-Wort-Stueck: "Moin Robert, guten Morgen, alles
        # klar, schoenes Wetter, bis gleich" ist ein Gruss, keine Aufzaehlung.
        laengen = [len(re.findall(r"\w+", f)) for f in stuecke]
        if ("?" not in low and len(stuecke) >= 5
                and all(n <= 2 for n in laengen) and sum(1 for n in laengen if n == 2) <= 1):
            return True
        hot = str((self.cfg.get("whisper") or {}).get("hotwords") or "").lower()
        hw = set(re.findall(r"\w+", hot))
        worte = re.findall(r"\w+", low)
        if not hw or len(worte) < 3:
            return False
        treffer = sum(1 for w in worte if w in hw)
        return treffer >= 3 and treffer / len(worte) >= 0.6

    def bot_angesprochen(self, text: str, room: str = "") -> bool:
        """Faellt Roberts Name (oder ein Trigger-Wort) im Text? Gleiche Pruefung
        wie name_hit in _bot_observe -- fuer die Transkription, die damit den
        Kontroll-Lauf spart. Mit mehreren Bots: einer reicht."""
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                if self._bot_angesprochen_einer(text, room):
                    return True
            finally:
                _BOT_KONTEXT.reset(tok)
        return False

    def _bot_angesprochen_einer(self, text: str, room: str = "") -> bool:
        bot = self._bot_cfg()
        if not bot.get("enabled"):
            return False
        low = (text or "").lower()
        if self._hotword_liste(low):
            return False     # Kontroll-Lauf soll pruefen, ob das ueberhaupt gesagt wurde
        triggers = [t.lower() for t in bot.get("trigger", []) if t.strip()]
        triggers.append((bot.get("name") or "Robert").lower())
        ruf = self._namensruf(low, list(dict.fromkeys(triggers)))
        if ruf in ("echt", "kurz"):
            return True
        if ruf == "angehaengt":
            return False     # Kontroll-Lauf NICHT sparen, auch nicht im Anschlussfenster
        # Im Fenster fuer Anschlussfragen gilt der Spruch ebenfalls als an ihn
        # gerichtet (2026-09-25): sonst lief dort der Kontroll-Lauf und
        # kostete je Anschlussfrage rund 1 s (Filter+Sprecher-ID 1,2 statt 0,5 s).
        # Code-Review 28.09.: nur fuer Sprueche ab 4 Woertern -- Whisper-
        # Fehlerkennungen aus Rauschen sind fast immer kurz und brauchen den
        # Kontroll-Lauf (sonst beantwortet Robert im Fenster jedes Geraeusch).
        if room and len(re.findall(r"\w+", low)) >= 4:
            folge_s = float(bot.get("follow_up_window_s", 120))
            letzte = self._bot_last_reply.get(room, 0.0)
            if folge_s > 0 and time.time() - letzte < folge_s and not self._anschluss_erschoepft(bot, room):
                return True
        return False

    def resolve_known_text(self, room: str, ts: float, duration_s: float = 0.0) -> str | None:
        """Liefert den bereits bekannten Text einer eigenen Bot-Sendung, wenn
        die Aufnahmezeit in ein eigenes Sendefenster fällt — spart die Re-
        Transkription von Roberts eigener synthetisierter Stimme (siehe
        process_wav in frn_transcription.py). Nutzt NUR den Zeitfenster-
        Check (nicht den difflib-Textvergleich aus _bot_is_own, da hier noch
        kein Transkript vorliegt, das verglichen werden könnte)."""
        own = self._bot_own_recording(room, ts, duration_s)
        return own[2] if own else None

    # ── Sprecher-Erkennung (Speaker-ID, experimentell) ──────────────────────
    # Stimm-Embeddings (Resemblyzer, 256-dim) ueber einen kleinen Remote-
    # Server auf der GPU-Box (analog zum Whisper-Remote-Muster). Standardmaessig
    # AUS (voice.speaker_id.enabled) -- experimentelles Feature, User-Wunsch
    # 2026-08-15 ("mal versuchen, mit der Option zum Ein- und Ausschalten").
    # Sanity-Check vorab bestaetigt brauchbare Trennschaerfe selbst auf
    # komprimiertem GSM-CB-Funk-Audio (intra-Sprecher-Aehnlichkeit ~0.98,
    # cross-Sprecher im Schnitt ~0.75).

    def _speaker_id_cfg(self) -> dict:
        return self.cfg.get("voice", {}).get("speaker_id", {}) or {}

    def _load_speaker_enrollments(self) -> None:
        try:
            data = json.loads(self._speaker_enrollments_path.read_text(encoding="utf-8"))
            self._speaker_enrollments = data.get("enrollments", {})
            self._speaker_quellen = data.get("quellen", {})
        except FileNotFoundError:
            self._speaker_enrollments = {}
            self._speaker_quellen = {}
        except Exception as e:
            log.warning("Sprecher-Enrollments nicht geladen: %s", e)
            self._speaker_enrollments = {}
            self._speaker_quellen = {}

    def _save_speaker_enrollments(self) -> None:
        try:
            self._speaker_enrollments_path.write_text(
                json.dumps({"enrollments": self._speaker_enrollments,
                            "quellen": getattr(self, "_speaker_quellen", {}),
                            "modell": "ecapa-tdnn"},
                          ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8")
        except Exception as e:
            log.warning("Sprecher-Enrollments nicht gespeichert: %s", e)

    async def _speaker_embed_bytes(self, wav_bytes: bytes) -> list[float] | None:
        """Fragt den Speaker-ID-Server nach dem Stimm-Embedding von WAV-Rohdaten
        (im Speicher, ohne temporaere Datei -- fuer die Fenster-Analyse in
        _find_speaker_split). None bei Fehler/nicht erreichbar."""
        cfg = self._speaker_id_cfg()
        url = (cfg.get("server_url") or "http://127.0.0.1:9005/embed").strip()
        try:
            timeout = aiohttp.ClientTimeout(total=15)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                data = aiohttp.FormData()
                data.add_field("file", wav_bytes, filename="audio.wav",
                               content_type="audio/wav")
                async with sess.post(url, data=data) as resp:
                    if resp.status != 200:
                        log.debug("Speaker-ID HTTP %d", resp.status)
                        return None
                    result = await resp.json()
                    return result.get("embedding")
        except Exception as e:
            log.debug("Speaker-ID nicht erreichbar (%s): %s", url, e)
            return None

    async def _speaker_embed(self, wav_path: str) -> list[float] | None:
        """Fragt den Speaker-ID-Server nach dem Stimm-Embedding einer WAV-
        Datei. None bei Fehler/nicht erreichbar (Feature faellt still aus,
        blockiert nie die normale Verarbeitung)."""
        try:
            with open(wav_path, "rb") as f:
                wav_bytes = f.read()
        except OSError as e:
            log.debug("Speaker-ID: WAV nicht lesbar (%s): %s", wav_path, e)
            return None
        return await self._speaker_embed_bytes(wav_bytes)

    @staticmethod
    def _cosine_sim(a: list[float], b: list[float]) -> float:
        va, vb = np.array(a), np.array(b)
        denom = np.linalg.norm(va) * np.linalg.norm(vb)
        return float(np.dot(va, vb) / denom) if denom else 0.0

    @staticmethod
    def _wav_duration_s(wav_path: str) -> float:
        try:
            with wave.open(wav_path, "rb") as w:
                return w.getnframes() / float(w.getframerate() or 8000)
        except Exception:
            return 0.0

    async def _speaker_identify(self, wav_path: str) -> tuple[str | None, float, float]:
        """Vergleicht das Stimm-Embedding der Aufnahme mit allen enrollten
        Sprechern -- gegen das DURCHSCHNITTS-Embedding (Centroid) je Person,
        nicht gegen das beste Einzelbeispiel. Liefert (Name, Aehnlichkeit,
        Schwelle) -- Name ist None, wenn kein Enrollment/kein Embedding/
        unter der Schwelle. Aehnlichkeit/Schwelle immer gefuellt (auch bei
        Nicht-Treffer), fuers Debug-Panel (siehe bot_archive_callsign).

        War urspruenglich Best-of-N (hoechste Aehnlichkeit ueber alle
        Einzelbeispiele einer Person) -- Nachteil dabei: je mehr Beispiele
        eine Person hat, desto groesser die Chance auf einen zufaelligen
        Ausreisser-Treffer nach oben, was bei ungleich vielen Beispielen pro
        Person (hier live beobachtet: 4 vs. 3) sogar MEHR Fehlerkennungen
        begluenstigen kann statt weniger (User-Fall 2026-08-15: eigene
        Stimme faelschlich als andere enrollte Person mit 0.86 erkannt).
        Centroid-Vergleich (Durchschnitt aller Beispiel-Embeddings, dann EIN
        Vergleich pro Person) ist der uebliche, robustere Ansatz bei
        Sprecher-Verifikation.

        Schwelle wird nach Clip-Laenge verschaerft (2026-09-12): Nachrechnung
        am echten Archiv-Bestand (Morgen-Durchgang 12.09.) zeigte bei Clips
        <2.5s eine Fehlerkennungsrate von ~19-24%, bei >=6s nur ~6% -- bei
        wenig Audio liegt die Rohaehnlichkeit oft nur knapp ueber der Basis-
        Schwelle, UND mehrere enrollte Sprecher liegen sich in diesem Setup
        akustisch nah (gleicher Kanal/Kompression), sodass die Messung dann
        haeufiger auf den falschen Nachbarn kippt. Komplettes Ausschliessen
        kurzer Clips wuerde aber auch die soliden Kurz-Treffer verwerfen
        (z.B. "Kanal, mein Rappel-Bagio-Fan." -> Peter, sim 0.90, korrekt) --
        stattdessen nur dort strenger pruefen, wo die Fehlerquote nachweislich
        hoeher ist. _SPEAKER_ID_SHORT_THRESHOLDS bleibt Untergrenze zur
        konfigurierten Basis-Schwelle (nie milder als die Konfiguration)."""
        threshold = float(self._speaker_id_cfg().get("threshold", 0.80))
        if not self._speaker_enrollments:
            return None, 0.0, threshold
        emb = await self._speaker_embed(wav_path)
        if not emb:
            return None, 0.0, threshold
        sid_cfg = self._speaker_id_cfg()
        # (max_dauer_s, Config-Schluessel, Default) -- erste zutreffende Zeile
        # (Dauer < max_dauer_s) gewinnt, s. Kommentar oben. Kein Eintrag
        # zutreffend (Clip >= 4s) -> es bleibt bei der Basis-Schwelle
        # ("threshold" oben), die dort nachweislich gut funktioniert. Ueber
        # die Admin-Oberflaeche einstellbar (Sprecher-Erkennung-Sektion).
        for max_dur_s, cfg_key, default in ((2.0, "short_threshold_2s", 0.90),
                                             (4.0, "short_threshold_4s", 0.87)):
            if self._wav_duration_s(wav_path) < max_dur_s:
                threshold = max(threshold, float(sid_cfg.get(cfg_key, default)))
                break
        treffer = []
        for name, samples in self._speaker_enrollments.items():
            if not samples:
                continue
            centroid = np.mean(np.array(samples), axis=0)
            treffer.append((self._cosine_sim(emb, centroid.tolist()), name))
        treffer.sort(reverse=True)
        best_sim, best_name = treffer[0] if treffer else (0.0, None)
        # Mindestabstand zum Zweitplatzierten (2026-09-18). In diesem Kanal
        # (8 kHz, GSM-komprimiert) liegen ALLE Stimmen nah beieinander: an 30
        # Archiv-Clips gemessen betrug der Abstand zwischen bestem und zweitem
        # Kandidaten im Median nur 0.023, die Stimmprofile untereinander bis
        # 0.969 (Gottfried/Siggi). Die Entscheidung faellt damit auf der
        # zweiten Nachkommastelle -- ein falscher Name ist schlimmer als gar
        # keiner (18.09.: Robert sprach Gottfried als "Alex" an). Nachrechnung
        # ueber alle Stimmproben (leave-one-out): ohne Abstand 26 richtig/7
        # falsch, mit 0.01 Abstand 20 richtig/2 falsch, mit bereinigten Proben
        # 22 richtig/0 falsch.
        marge = float(sid_cfg.get("min_margin", 0.01))
        zweiter = treffer[1][0] if len(treffer) > 1 else 0.0
        # Ergebnis fuers Archiv merken (2026-09-29, siehe sprecher_info)
        info = {"name": best_name, "sim": round(best_sim, 3),
                "zweiter": treffer[1][1] if len(treffer) > 1 else None,
                "sim2": round(zweiter, 3), "schwelle": round(threshold, 3),
                "marge": marge, "dauer": round(self._wav_duration_s(wav_path), 1)}
        if best_name and best_sim >= threshold and best_sim - zweiter < marge:
            info["ergebnis"] = "zu_dicht"
        elif best_name and best_sim >= threshold:
            info["ergebnis"] = "treffer"
        else:
            info["ergebnis"] = "unter_schwelle"
        self._sprecher_details[wav_path] = info
        while len(self._sprecher_details) > 200:
            self._sprecher_details.pop(next(iter(self._sprecher_details)))
        if best_name and best_sim >= threshold and best_sim - zweiter < marge:
            log.info("Speaker-ID: verworfen -- %s (%.3f) und %s (%.3f) liegen "
                     "zu dicht beieinander (Mindestabstand %.3f)",
                     best_name, best_sim, treffer[1][1], zweiter, marge)
            return None, best_sim, threshold
        if best_name and best_sim >= threshold:
            log.info("Speaker-ID: %s erkannt (Ähnlichkeit %.2f, Schwelle %.2f)",
                     best_name, best_sim, threshold)
            return best_name, best_sim, threshold
        log.info("Speaker-ID: kein Treffer (bester Kandidat %s mit %.2f, "
                "unter Schwelle %.2f)", best_name or "-", best_sim, threshold)
        return None, best_sim, threshold

    def sprecher_info(self, wav_path: str) -> str:
        """Hook fuer die Transkription: Ergebnis der Sprecher-Erkennung dieser
        Aufnahme als JSON fuers Archiv ("" wenn sie nicht gelaufen ist)."""
        info = self._sprecher_details.pop(wav_path, None)
        return json.dumps(info, ensure_ascii=False) if info else ""

    def _sprecher_uebersicht(self) -> dict:
        """Wie gut passen die Stimmproben? Je Probe: Aehnlichkeit zur eigenen
        Person (ohne diese Probe gerechnet, sonst misst sie sich selbst mit)
        und zur naechsten fremden Person. Grenzwertig = fremde Person liegt
        naeher oder weniger als der Mindestabstand dahinter -- solche Proben
        stammen meist aus Mitschnitten mit zwei Stimmen und verwaschen die
        Erkennung. Dazu die Personen untereinander (Mittelwerte)."""
        marge = float(self._speaker_id_cfg().get("min_margin", 0.01))
        schwelle = float(self._speaker_id_cfg().get("threshold", 0.80))
        mittel = {n: np.mean(np.array(ps), axis=0) for n, ps in self._speaker_enrollments.items() if ps}
        personen = []
        for name, proben in sorted(self._speaker_enrollments.items()):
            quellen = list(self._speaker_quellen.get(name, []))
            quellen += [""] * (len(proben) - len(quellen))
            zeilen = []
            for i, emb in enumerate(proben):
                rest = proben[:i] + proben[i + 1:]
                eigen = (self._cosine_sim(emb, np.mean(np.array(rest), axis=0).tolist())
                         if rest else None)
                fremd, fremd_sim = None, -1.0
                for anderer, m in mittel.items():
                    if anderer == name:
                        continue
                    sim = self._cosine_sim(emb, m.tolist())
                    if sim > fremd_sim:
                        fremd, fremd_sim = anderer, sim
                grenz = bool(fremd and eigen is not None and fremd_sim > eigen - marge)
                q = quellen[i] or ""
                m_id = re.match(r"archiv#(\d+)", q)
                zeilen.append({"index": i, "quelle": q,
                               "archiv_id": int(m_id.group(1)) if m_id else None,
                               "eigen": round(eigen, 3) if eigen is not None else None,
                               "fremd": fremd, "fremd_sim": round(fremd_sim, 3) if fremd else None,
                               "grenzwertig": grenz,
                               # passt nicht mal zur eigenen Person ueber die Schwelle
                               "schwach": bool(not grenz and eigen is not None and eigen < schwelle),
                               "fp": self._probe_fp(emb)})
            eigene = [z["eigen"] for z in zeilen if z["eigen"] is not None]
            personen.append({"name": name, "proben": zeilen,
                             "eigen_mittel": round(float(np.mean(eigene)), 3) if eigene else None,
                             "grenzwertig": sum(z["grenzwertig"] for z in zeilen)})
        namen = sorted(mittel)
        paare = []
        for a_i, a in enumerate(namen):
            for b in namen[a_i + 1:]:
                paare.append({"a": a, "b": b,
                              "sim": round(self._cosine_sim(mittel[a].tolist(), mittel[b].tolist()), 3)})
        paare.sort(key=lambda x: -x["sim"])
        return {"personen": personen, "paare": paare, "marge": marge, "schwelle": schwelle}

    @staticmethod
    def _probe_fp(emb) -> str:
        """Kurzer Fingerabdruck einer Probe -- beim Einzel-Loeschen prueft der
        Server damit, dass der Index noch auf DIESELBE Probe zeigt (die Liste
        kann sich zwischen Anzeigen und Loeschen geaendert haben)."""
        import hashlib
        return hashlib.sha1(np.round(np.array(emb[:16], dtype=float), 5).tobytes()).hexdigest()[:10]

    async def _speaker_enroll(self, name: str, wav_path: str, quelle: str = "") -> bool:
        """Fuegt ein neues Stimm-Beispiel fuer eine Person hinzu (mehrere
        Beispiele pro Person moeglich, verbessert die Erkennung)."""
        emb = await self._speaker_embed(wav_path)
        if not emb:
            return False
        proben = self._speaker_enrollments.setdefault(name, [])
        # Quelle je Probe mitfuehren (2026-09-24): ohne sie liess sich nicht
        # sagen, WELCHER Mitschnitt eine Probe verdorben hat (zweimal lagen
        # neue "Gottfried"-Proben naeher an Joerg -- vermutlich gemischte
        # Aufnahmen). Aeltere Proben ohne Quelle werden mit "" aufgefuellt.
        quellen = self._speaker_quellen.setdefault(name, [])
        quellen += [""] * (len(proben) - len(quellen))
        proben.append(emb)
        quellen.append(quelle or Path(wav_path).name)
        self._save_speaker_enrollments()
        # Sofort-Pruefung: liegt die neue Probe naeher an jemand anderem?
        naechster, abstand = None, -1.0
        for anderer, ps in self._speaker_enrollments.items():
            if anderer == name or not ps:
                continue
            sim = self._cosine_sim(emb, np.mean(np.array(ps), axis=0).tolist())
            if sim > abstand:
                naechster, abstand = anderer, sim
        eigen = (self._cosine_sim(emb, np.mean(np.array(proben[:-1]), axis=0).tolist())
                 if len(proben) > 1 else None)
        log.info("Speaker-ID: Probe %d für %s angelernt aus %s (eigene %s, nächste fremde %s %.2f)",
                 len(proben), name, quelle or Path(wav_path).name,
                 f"{eigen:.2f}" if eigen is not None else "-", naechster or "-", abstand)
        self._speaker_letzte_pruefung = {
            "eigen": eigen, "fremd": naechster, "fremd_sim": abstand,
            "warnung": bool(naechster and (eigen is None and abstand > 0.6
                                            or eigen is not None and abstand > eigen))}
        return True

    # Sprecherwechsel-Erkennung fuers Archiv-"Zerlegen" (siehe
    # handle_admin_archive_split_suggest/handle_admin_archive_split).
    #
    # Erster Ansatz (2026-08-16 frueh) war reine Embedding-Bisektion ueber
    # die GANZE Aufnahme, weil ein Test an einer 90s-Aufnahme keine
    # erkennbare Ruhephase zeigte (RMS-Perzentile 5..99 alle in derselben
    # Groessenordnung -- schien wie durchgehender Traeger). War aber ein
    # Trugschluss: an einer ECHTEN Zwei-Sprecher-Aufnahme (Eddi/Alex,
    # 2026-08-16 06:18) fand die Bisektion GAR NICHTS, obwohl der User beim
    # Anhoeren klar einen Sprecherwechsel + kurzes Rauschen (Squelch-Tail
    # beim PTT-Loslassen) hoerte. Feinere Analyse (30ms-Fenster statt 2s)
    # zeigte: es GIBT durchaus kurze (100-600ms) echte Stille-Luecken an
    # PTT-Uebergaben -- die 2s/1s-Fenster der Bisektion waren einfach viel
    # zu grob, um sie zu erfassen, und der binaere links/rechts-Vergleich
    # scheitert ohnehin an mehrfachem Sprecherwechsel (hier: schneller
    # Schlagabtausch zwischen 42s und 54s).
    #
    # Jetziger Ansatz: _find_silence_gaps() sucht zuerst nach echten
    # Kurz-Stille-Luecken (feine 30ms-Fensterung, absoluter Pegel nahe Null
    # -- kein Netzwerk-Call, quasi instant). Das ist der PRIMAERE, deutlich
    # zuverlaessigere Signalweg: er fand alle 5 echten PTT-Luecken in der
    # Eddi/Alex-Aufnahme praezise (±15ms). ABER: nicht jede kurze Pause ist
    # ein Sprecherwechsel (auch ein einzelner Sprecher macht Sprechpausen) --
    # eine Bestaetigung per Embedding-Vergleich vor/nach jeder Luecke war in
    # der Praxis zu verrauscht (bei 1.5s wie 3s Kontextfenstern kippten die
    # Ergebnisse je nach Fenstergroesse hin und her, auch bei vermutlich
    # echtem Einzelsprecher). Deshalb: Luecken werden nur als VORSCHLAG an
    # den Admin gezeigt (der den Wechsel ja am Rauschen/an der Stimme hoert)
    # -- der tatsaechliche Schnitt braucht immer eine explizite cut_s-Angabe,
    # keine Vollautomatik. _find_speaker_split() (Embedding-Bisektion) bleibt
    # als Fallback fuer den Sonderfall "kein einziger Stille-Lueckenfund"
    # (z.B. durchgehend gehaltene PTT ueber einen Wechsel hinweg).
    _SILENCE_WIN_S    = 0.03
    _SILENCE_HOP_S    = 0.015
    _SILENCE_MIN_GAP_S = 0.10
    _SILENCE_EDGE_MARGIN_S = 0.5
    _SILENCE_THRESH_FLOOR = 150.0
    _SILENCE_MAX_GAPS = 20

    @staticmethod
    def _find_silence_gaps(wav_path: str) -> list[dict]:
        """Findet kurze echte Stille-Luecken (PTT-Uebergaenge) in einer WAV-
        Datei -- rein lokale Signalverarbeitung, kein Netzwerk-Call. Liefert
        eine nach Zeit sortierte Liste von {"t": Sekunden (Luecken-Mitte),
        "dur_ms": Luecken-Dauer}. Absoluter statt relativer Schwellwert, weil
        FRN-Funkaufnahmen durchgehend Traeger-/Rauschpegel im selben
        Groessenbereich haben -- "Sprache" laesst sich per RMS nicht von
        "Rauschen" trennen, wohl aber "irgendein Signal" von "echte digitale
        Stille" (siehe Kommentar oben)."""
        try:
            with wave.open(wav_path, "rb") as w:
                sr = w.getframerate()
                sw = w.getsampwidth()
                nch = w.getnchannels()
                frames = w.readframes(w.getnframes())
        except Exception:
            return []
        if sw != 2:
            return []
        data = np.frombuffer(frames, dtype=np.int16).astype(np.float64)
        if nch > 1:
            data = data.reshape(-1, nch).mean(axis=1)
        dur = len(data) / sr
        win = max(1, int(TXServer._SILENCE_WIN_S * sr))
        hop = max(1, int(TXServer._SILENCE_HOP_S * sr))
        n = max(0, (len(data) - win) // hop + 1)
        if n < 4:
            return []
        rms = np.array([np.sqrt(np.mean(data[i * hop:i * hop + win] ** 2)) for i in range(n)])
        times = np.arange(n) * hop / sr
        thresh = max(TXServer._SILENCE_THRESH_FLOOR, 0.05 * np.percentile(rms, 90))
        below = rms < thresh

        gaps = []
        i = 0
        margin = TXServer._SILENCE_EDGE_MARGIN_S
        while i < len(below):
            if below[i]:
                j = i
                while j < len(below) and below[j]:
                    j += 1
                gap_dur = (j - i) * hop / sr
                gap_mid = times[i] + gap_dur / 2
                if gap_dur >= TXServer._SILENCE_MIN_GAP_S and margin < gap_mid < dur - margin:
                    gaps.append({"t": round(float(gap_mid), 2), "dur_ms": round(gap_dur * 1000)})
                i = j
            else:
                i += 1
        gaps.sort(key=lambda g: g["t"])
        if len(gaps) > TXServer._SILENCE_MAX_GAPS:
            gaps = sorted(gaps, key=lambda g: -g["dur_ms"])[:TXServer._SILENCE_MAX_GAPS]
            gaps.sort(key=lambda g: g["t"])
        return gaps

    _SPLIT_WINDOW_S    = 2.0
    _SPLIT_HOP_S       = 1.0
    _SPLIT_MIN_SIDE_S  = 1.5
    _SPLIT_MAX_WINDOWS = 60
    _SPLIT_CONFIDENCE  = 0.78
    # Speaker-ID-Server ist effektiv einthreadig (Flask threaded=False,
    # siehe speaker_id_server.py) -- unlimitiertes gather() ueber bis zu
    # _SPLIT_MAX_WINDOWS=60 Fenster gleichzeitig ueberlastet ihn nur selbst
    # und macht Timeouts wahrscheinlicher, ohne echten Geschwindigkeits-
    # vorteil (2026-08-18 Review-Fund). Ausserdem kippte bisher SCHON EIN
    # einziges fehlgeschlagenes Fenster die komplette Analyse -- bei 60
    # Anfragen ist die Chance auf mind. einen Ausreisser (Timeout, kurzer
    # Netz-Hickup) nicht klein. Jetzt: begrenzte Parallelitaet + vereinzelte
    # Ausfaelle mit dem naechsten erfolgreichen Nachbarfenster auffuellen
    # statt komplett abzubrechen.
    _SPLIT_EMBED_CONCURRENCY = 4
    _SPLIT_MAX_FAILED_FRACTION = 0.3

    async def _find_speaker_split(self, wav_path: str) -> tuple[float, float] | None:
        """Fallback fuer _find_silence_gaps(), wenn die Aufnahme KEINE
        Stille-Luecke enthaelt (z.B. durchgehend gehaltene PTT). Sucht per
        Embedding-Bisektion die wahrscheinlichste EINE Sprecherwechsel-Stelle.
        Liefert (Schnittzeit_s, Kreuz-Aehnlichkeit) oder None. Braucht einen
        Netzwerk-Call pro Zeitfenster an den Speaker-ID-Server -- deutlich
        teurer als _find_silence_gaps(), daher nur als Rueckfallebene."""
        with wave.open(wav_path, "rb") as w:
            sr  = w.getframerate()
            sw  = w.getsampwidth()
            nch = w.getnchannels()
            frames = w.readframes(w.getnframes())
        if sw != 2:
            return None
        data = np.frombuffer(frames, dtype=np.int16)
        if nch > 1:
            data = data.reshape(-1, nch).mean(axis=1).astype(np.int16)
        dur = len(data) / sr

        win_s, hop_s = self._SPLIT_WINDOW_S, self._SPLIT_HOP_S
        min_side_windows = max(2, int(self._SPLIT_MIN_SIDE_S / hop_s))
        if dur < (2 * self._SPLIT_MIN_SIDE_S + win_s):
            return None
        starts = np.arange(0, dur - win_s, hop_s)
        if len(starts) > self._SPLIT_MAX_WINDOWS:
            hop_s = dur / self._SPLIT_MAX_WINDOWS
            min_side_windows = max(2, int(self._SPLIT_MIN_SIDE_S / hop_s))
            starts = np.arange(0, dur - win_s, hop_s)
        if len(starts) < 2 * min_side_windows + 1:
            return None

        sem = asyncio.Semaphore(self._SPLIT_EMBED_CONCURRENCY)

        async def embed_window(s: float) -> list[float] | None:
            async with sem:
                i0, i1 = int(s * sr), int((s + win_s) * sr)
                buf = io.BytesIO()
                with wave.open(buf, "wb") as ww:
                    ww.setnchannels(1); ww.setsampwidth(2); ww.setframerate(sr)
                    ww.writeframes(data[i0:i1].tobytes())
                return await self._speaker_embed_bytes(buf.getvalue())

        embeddings = await asyncio.gather(*(embed_window(s) for s in starts))
        n_failed = sum(1 for e in embeddings if e is None)
        if n_failed:
            if n_failed / len(embeddings) > self._SPLIT_MAX_FAILED_FRACTION:
                log.warning("Sprecherwechsel-Analyse: zu viele Fenster fehlgeschlagen (%d/%d)",
                            n_failed, len(embeddings))
                return None
            ok_idx = [i for i, e in enumerate(embeddings) if e is not None]
            for i, e in enumerate(embeddings):
                if e is None:
                    nearest = min(ok_idx, key=lambda j: abs(j - i))
                    embeddings[i] = embeddings[nearest]
            log.info("Sprecherwechsel-Analyse: %d/%d Fenster fehlgeschlagen, mit Nachbarn aufgefüllt",
                      n_failed, len(embeddings))
        embs = np.array(embeddings)

        best_k, best_sim = None, 1.0
        for k in range(min_side_windows, len(embs) - min_side_windows):
            left  = embs[:k].mean(axis=0)
            right = embs[k:].mean(axis=0)
            sim = self._cosine_sim(left.tolist(), right.tolist())
            if sim < best_sim:
                best_sim, best_k = sim, k
        if best_k is None or best_sim >= self._SPLIT_CONFIDENCE:
            log.info("Sprecherwechsel-Analyse: kein klarer Wechsel (beste Kreuz-Sim %.3f)", best_sim)
            return None
        cut_s = float(starts[best_k])
        log.info("Sprecherwechsel-Analyse: Schnitt bei %.2fs (Kreuz-Sim %.3f)", cut_s, best_sim)
        return cut_s, best_sim

    async def bot_archive_callsign(self, room: str, callsign: str, ts: float,
                                   text: str, wav_path: str = "") -> str:
        """Eigene Bot-Sendungen in Log + Archiv unter dem Bot-Namen führen,
        sonst (wenn aktiviert) per Speaker-ID versuchen, den Sprecher zu
        identifizieren.

        Ein echter Name kommt nur von direkt sendenden FRN-Clients und wird
        uebernommen; Funkverkehr ("@gateway") und unser TX-Konto ("@tx") haben
        keinen, dort entscheiden Sendefenster bzw. Stimmerkennung."""
        # Sender-Typ aus frn_stream (09.10.): "@gateway" = Funkverkehr, kann nie
        # Roberts eigene Sendung sein; "@tx" = unser TX-Konto (Robert oder Web).
        quelle = callsign if callsign.startswith("@") else ""
        if quelle:
            callsign = ""
        if not callsign and quelle != "@gateway":
            dur = self._wav_duration_s(wav_path) if wav_path else 0.0
            # Mit Audio: strenge Fensterpruefung (siehe _bot_own_recording).
            # Ohne Audio: wie bisher ueber Zeitfenster/Textaehnlichkeit.
            if dur:
                eigen = self._bot_own_recording(room, ts, dur)
                if eigen:
                    _bn = self._bot_sender_name(eigen[0])
                    self.debug_trace_sprecher(room, ts, _bn, "bot")
                    return _bn
            elif self._bot_is_own(room, text, ts):
                t0 = next((a for a, b, _x in self._bot_own_tx.get(room, [])
                           if a - 3.0 <= ts <= b + 3.0), None)
                _bn = self._bot_sender_name(t0) if t0 is not None else \
                    (self._bot_cfg().get("name") or "Robert")
                self.debug_trace_sprecher(room, ts, _bn, "bot")
                return _bn
        if not callsign and quelle != "@gateway" and wav_path:
            _wn = self._web_tx_sprecher(room, ts, self._wav_duration_s(wav_path))
            if _wn:
                self.debug_trace_sprecher(room, ts, _wn, "erkannt", "Web-Sendetaste")
                return _wn
        if not callsign and wav_path and self._speaker_id_cfg().get("enabled"):
            _t0 = time.time()
            try:
                identified, sim, threshold = await self._speaker_identify(wav_path)
            except Exception as e:
                log.debug("Speaker-ID Fehler: %s", e)
                identified, sim, threshold = None, 0.0, 0.0
            _sdt = time.time() - _t0
            if identified:
                self.debug_trace_step(room, ts, "Sprecher-ID", "ok", _sdt,
                                      f"{identified} (Ähnlichkeit {sim:.2f}, Schwelle {threshold:.2f})")
                self.debug_trace_sprecher(room, ts, identified, "erkannt",
                                          f"Ähnlichkeit {sim:.2f}, Schwelle {threshold:.2f}")
                return identified
            self.debug_trace_step(room, ts, "Sprecher-ID", "skip", _sdt,
                                  f"kein Treffer (beste Ähnlichkeit {sim:.2f}, Schwelle {threshold:.2f})"
                                  if sim else "kein Enrollment/Embedding verfügbar")
            self.debug_trace_sprecher(room, ts, "unbekannt", "unbekannt",
                                      f"beste Ähnlichkeit {sim:.2f}, Schwelle {threshold:.2f}" if sim
                                      else "kein Embedding")
        elif callsign and not quelle:
            self.debug_trace_sprecher(room, ts, callsign, "erkannt", "Rufzeichen vom Sender")
        return callsign

    # Kurze, alltagssprachlich mehrdeutige Kommandowörter brauchen ein enges
    # Abstandsfenster zum Namen -- "aus" kollidiert sonst mit dem trennbaren
    # Verb "aussehen" ("Robert, er sieht gut aus." löste faelschlich den
    # Aus-Befehl aus, weil "aus" nur 15 Zeichen von "Robert" entfernt stand).
    # Längere, eindeutigere Wörter (sendepause, schlafen, ...) behalten das
    # weite Fenster, da sie kaum in normalen Sätzen zufällig auftauchen.
    _BOT_CMD_TIGHT_GAP = {"aus": 8, "an": 8}
    _BOT_CMD_DEFAULT_GAP = 18

    # Sicherheitsnetz gegen Emojis in Roberts Antworten -- der Prompt verbietet
    # sie explizit ("wird vorgelesen"), aber manche Modelle haengen trotzdem
    # gelegentlich welche an (aehnlich dem "Robert: "-Praefix-Problem).
    _EMOJI_RE = re.compile(
        "["
        "\U0001F000-\U0001FAFF"  # Piktogramme, Emoticons, Transport, Symbole
        "\U00002600-\U000027BF"  # sonstige Symbole, Dingbats
        "\U0001F1E6-\U0001F1FF"  # Flaggen (Regional Indicators)
        "\U00002B00-\U00002BFF"  # weitere Symbole/Pfeile
        "\U0000FE0F"             # Variationsselektor
        "\U0000200D"             # Zero-Width-Joiner (verbindet Emoji-Sequenzen)
        "]+", flags=re.UNICODE)

    # ── Sprachmodus (16.11.2026) ────────────────────────────────────────────
    # "Robert, sprich Englisch": der Raum wechselt fuer ein paar Minuten die
    # Sprache (Prompt-Hinweis, XTTS-Sprache, Whisper-Sprache). Beide Bots
    # sprechen dann dieselbe Sprache. Zurueck mit "sprich wieder Deutsch" oder
    # nach voice.sprach_dauer_min (Standard 15) ohne neuen Sprachwunsch bzw.
    # ohne Antwort in der Sprache.
    # code: (XTTS-Kuerzel, Whisper-Kuerzel, Name fuer den Prompt, Wortformen)
    _SPRACHEN = {
        "en": ("en", "Englisch", "englisch|english|englische"),
        "es": ("es", "Spanisch", "spanisch|spanische"),
        "fr": ("fr", "Französisch", "französisch|franzoesisch|französische|franzosisch"),
        "it": ("it", "Italienisch", "italienisch|italienische"),
        "pt": ("pt", "Portugiesisch", "portugiesisch|portugiesische"),
        "pl": ("pl", "Polnisch", "polnisch|polnische"),
        "tr": ("tr", "Türkisch", "türkisch|tuerkisch|türkische"),
        "ru": ("ru", "Russisch", "russisch|russische"),
        "nl": ("nl", "Niederländisch", "niederländisch|niederlaendisch|holländisch|hollaendisch|holländische|niederländische"),
        "cs": ("cs", "Tschechisch", "tschechisch|tschechische"),
        "ar": ("ar", "Arabisch", "arabisch|arabische"),
        "zh-cn": ("zh", "Chinesisch", "chinesisch|chinesische"),
        "ja": ("ja", "Japanisch", "japanisch|japanische"),
        "hu": ("hu", "Ungarisch", "ungarisch|ungarische"),
        "ko": ("ko", "Koreanisch", "koreanisch|koreanische"),
        "hi": ("hi", "Hindi", "hindi"),
    }
    _SPRACH_VERB_RE = re.compile(
        r"\b(sprich|sprech|sprecht|sprechen|spricht|rede|redet|reden|antworte|antwortet|"
        r"antworten|sag|sagt|funk|funkt|funken|unterhalte|unterhaltet|unterhalten|plaudert|"
        r"plaudere|schwätz|quatscht|quatsch|wechsel|wechselt|schalte|schaltet|mach|macht|"
        r"übersetz|uebersetz|lass|lasst|kannst|könnt|koennt|kann)\w*\b|\b(auf|in)\s+\w+isch\b")

    def _sprach_cfg(self) -> dict:
        v = self.cfg.get("voice", {})
        return {"an": bool(v.get("sprachmodus", True)),
                "min": float(v.get("sprach_dauer_min", 15) or 15)}

    def _sprache_aktiv(self, room_name: str) -> str:
        """XTTS-Kuerzel der gerade gesprochenen Fremdsprache im Raum, sonst ''."""
        z = getattr(self, "_sprach_zust", {}).get(room_name)
        if z and time.time() < z[1]:
            return z[0]
        return ""

    def _sprache_setzen(self, room_name: str, code: str):
        if not hasattr(self, "_sprach_zust"):
            self._sprach_zust = {}
        if code:
            bis = time.time() + self._sprach_cfg()["min"] * 60
            self._sprach_zust[room_name] = (code, bis)
        else:
            self._sprach_zust.pop(room_name, None)
        # Whisper hoert raumuebergreifend in der zuletzt gewuenschten Sprache
        # (es gibt nur eine Transkriptions-Warteschlange)
        aktiv = [(c, b) for c, b in self._sprach_zust.values() if time.time() < b]
        try:
            import frn_transcription as _ft
            if aktiv:
                c, b = max(aktiv, key=lambda x: x[1])
                _ft.sprache_fremd_setzen(self._SPRACHEN[c][0], b)
            else:
                _ft.sprache_fremd_setzen("", 0)
        except Exception as e:
            log.debug("Whisper-Sprachmodus: %s", e)

    def _sprach_befehl_pruefen(self, room_name: str, name: str, low: str):
        """Erkennt "Robert, sprich Englisch" / "sprecht wieder Deutsch" und
        setzt den Sprachmodus des Raums. Der Bot antwortet danach ganz normal
        (der Prompt-Hinweis sorgt fuer die neue Sprache)."""
        if not self._sprach_cfg()["an"] or not low:
            return
        namen = {(name or "robert").lower()}
        namen |= {str(b.get("name") or "").lower() for b in (self.cfg.get("voice", {}).get("bots_weitere") or []) if isinstance(b, dict)}
        namen |= {str(self.cfg.get("voice", {}).get("bot", {}).get("name") or "robert").lower()}
        if not any(re.search(rf"\b{re.escape(n)}\b", low) for n in namen if n) \
                and not re.search(r"\b(ihr|ihr beiden|beide)\b", low):
            return
        if not self._SPRACH_VERB_RE.search(low):
            return
        # "Robert spricht gut Englisch" ist kein Wunsch: ein Imperativ bzw.
        # eine Bitte ("sprich", "kannst du", "mal") muss dabei sein.
        bitte = re.search(r"\b(sprich|sprecht|sprech|rede|redet|antworte|antwortet|funk|funkt|"
                          r"unterhaltet|unterhalte|plaudert|quatscht|wechsel|wechselt|"
                          r"kannst du|könnt ihr|koennt ihr|kannst|könnt|koennt|lass|lasst|"
                          r"mal)\b", low)
        if not bitte:
            return
        if re.search(r"\b(wieder |zurück auf |zurueck auf |auf |in )?deutsch\b", low) \
                and not self._finde_sprache(low):
            if self._sprache_aktiv(room_name):
                log.info("[%s] Sprachmodus aus (Funkbefehl)", room_name)
                self._sprache_setzen(room_name, "")
            return
        code = self._finde_sprache(low)
        if code:
            log.info("[%s] Sprachmodus: %s (Funkbefehl)", room_name, self._SPRACHEN[code][1])
            self._sprache_setzen(room_name, code)

    def _finde_sprache(self, low: str) -> str:
        for code, (_w, _n, formen) in self._SPRACHEN.items():
            if re.search(rf"\b(?:{formen})\b", low):
                return code
        return ""

    def _sprach_hinweis(self, room_name: str) -> str:
        code = self._sprache_aktiv(room_name)
        if not code:
            return ""
        n = self._SPRACHEN[code][1]
        # Aktiv gesprochen: Frist verlaengern (Gespraech laeuft noch)
        self._sprache_setzen(room_name, code)
        return (f"Sprachmodus: Antworte ab jetzt ausschliesslich auf {n}, kein deutsches Wort, "
                f"auch nicht bei Namen oder Gruessen. Wenn die Funker dich gerade erst darum "
                f"gebeten haben, bestaetige es kurz in dieser Sprache. Wuenscht jemand "
                f"\"wieder Deutsch\", sprich Deutsch. Dein Text wird in dieser Sprache "
                f"vorgelesen: Zahlen und Abkuerzungen ausschreiben.")

    def _bot_command(self, bot: dict, name: str, low: str) -> str | None:
        """Erkennt Sprach-Steuerbefehle: '<Name> aus' → 'off', '<Name> start'
        → 'on'. Name und Kommandowort müssen nah beieinander stehen (gegen
        Fehlauslöser in normalen Sätzen). None = kein Kommando."""
        ctl = bot.get("control") or {}
        if not ctl.get("enabled", True):
            return None
        nm = re.escape((name or "robert").lower())
        if not re.search(rf"\b{nm}\b", low):
            return None
        # "Hier ist Robert aus Erwitte", "der Robert aus Lippstadt hat ..." --
        # Vorstellung bzw. Erwaehnung ist kein Befehl. Robert schaltete sich
        # sonst selbst ab und speicherte das (2026-10-19 Review-Fund).
        if re.match(self._VORSTELLUNG_RE.format(name=nm), low) \
                or self._namensruf(low, [(name or "robert").lower()]) == "erwaehnt":
            return None

        # "wie schaut's aus, Robert?", "wie sieht das aus" = aussehen, kein Befehl
        # (19.12. 04:40: Gottfrieds Frage schaltete Robert den ganzen Morgen ab)
        low = re.sub(r"\b(?:sieht|schaut|sehen|schauen|seht|sah)\w*(?:'s|s)?(?:\s+\w+){0,3}?\s+aus\b",
                     " ", low)

        def _hit(words) -> bool:
            for w in words:
                w_raw = (w or "").strip().lower()
                if not w_raw:
                    continue
                gap = self._BOT_CMD_TIGHT_GAP.get(w_raw, self._BOT_CMD_DEFAULT_GAP)
                w = re.escape(w_raw)
                # Kurze Woerter ("aus", "an") nur am Satzende bzw. vor
                # bitte/jetzt/mal -- "aus Erwitte", "an alle" sind keine Befehle
                if w_raw in self._BOT_CMD_TIGHT_GAP:
                    w = rf"{w}(?!\w)(?!\s+(?!bitte\b|jetzt\b|mal\b)\w)"
                else:
                    w = rf"{w}\b"
                # Name … Kommandowort ODER Kommandowort … Name, max `gap` Zeichen
                if re.search(rf"\b{nm}\b.{{0,{gap}}}?\b{w}", low) or \
                   re.search(rf"\b{w}.{{0,{gap}}}?\b{nm}\b", low):
                    return True
            return False

        if _hit(ctl.get("off", [])):
            return "off"
        if _hit(ctl.get("on", [])):
            return "on"
        return None

    # ── Benachrichtigung beim Ein-/Ausschalten eines KI-Funkers ─────────
    # voice.benachrichtigung = {enabled, bei: ["aus","an"], min_abstand_s: 60,
    #   telegram: {enabled, token, chat_id}, webhook: {enabled, url, secret}}
    # Ohne Home Assistant per Telegram, mit HA/ntfy/Discord ... per Webhook.

    def _bot_melden(self, ereignis: str, bot_name: str, raum: str = "", quelle: str = ""):
        """ereignis "aus"|"an". Nicht blockierend, Fehler nur im Log."""
        try:
            c = (self.cfg.get("voice") or {}).get("benachrichtigung") or {}
            if not c.get("enabled"):
                return
            if ereignis not in (c.get("bei") or ["aus", "an"]):
                return
            loop = asyncio.get_running_loop()
        except Exception:
            return
        letzte = self.__dict__.setdefault("_benach_letzte", {})
        schluessel = (bot_name, raum, ereignis)
        jetzt = time.time()
        try:
            abstand = float(c.get("min_abstand_s", 60) or 0)
        except (TypeError, ValueError):
            abstand = 60.0
        if jetzt - letzte.get(schluessel, 0.0) < abstand:
            return                      # nicht bei jedem Hin und Her melden
        letzte[schluessel] = jetzt
        tasks = self.__dict__.setdefault("_benach_tasks", set())
        t = loop.create_task(self._benachrichtigen(c, ereignis, bot_name, raum, quelle))
        tasks.add(t)
        t.add_done_callback(tasks.discard)

    async def _benachrichtigen(self, c: dict, ereignis: str, bot_name: str,
                               raum: str, quelle: str, text_fest: str = ""):
        aus = (ereignis == "aus")
        wann = datetime.now().strftime("%d.%m. %H:%M")
        text = (f"{'🔇' if aus else '🔊'} {bot_name} wurde "
                f"{'ausgeschaltet' if aus else 'eingeschaltet'}"
                + (f" (Raum {raum})" if raum else "")
                + (f", {quelle}" if quelle else "") + f" – {wann}")
        if text_fest:
            text = f"{text_fest} – {wann}"
        daten = {"event": {"aus": "bot_off", "an": "bot_on"}.get(ereignis, ereignis), "bot": bot_name,
                 "room": raum, "source": quelle, "text": text,
                 "time": datetime.now().isoformat(timespec="seconds")}
        timeout = aiohttp.ClientTimeout(total=10)

        async def _telegram(sess):
            tg = c.get("telegram") or {}
            if not tg.get("enabled") or not tg.get("token") or not tg.get("chat_id"):
                return
            basis = (tg.get("api_url") or "https://api.telegram.org").rstrip("/")
            try:
                async with sess.post(f"{basis}/bot{tg['token']}/sendMessage",
                                     json={"chat_id": tg["chat_id"], "text": text}) as r:
                    if r.status != 200:
                        log.warning("Benachrichtigung Telegram: HTTP %s", r.status)
                    else:
                        log.info("Benachrichtigung Telegram gesendet: %s", text)
            except Exception as e:
                log.warning("Benachrichtigung Telegram fehlgeschlagen: %s", type(e).__name__)

        async def _webhook(sess):
            wh = c.get("webhook") or {}
            if not wh.get("enabled") or not str(wh.get("url") or "").startswith(("http://", "https://")):
                return
            kopf = {"X-FRN-Token": str(wh["secret"])} if wh.get("secret") else {}
            try:
                async with sess.post(wh["url"], json=daten, headers=kopf) as r:
                    if r.status >= 300:
                        log.warning("Benachrichtigung Webhook: HTTP %s", r.status)
                    else:
                        log.info("Benachrichtigung Webhook gesendet: %s", daten["event"])
            except Exception as e:
                log.warning("Benachrichtigung Webhook fehlgeschlagen: %s", type(e).__name__)

        async with aiohttp.ClientSession(timeout=timeout) as sess:
            await asyncio.gather(_telegram(sess), _webhook(sess))

    # ── Steuerung der KI-Funker per Telegram ────────────────────────────
    # voice.benachrichtigung.telegram.steuerung = true: der Server fragt per
    # Long-Polling (getUpdates) nach Nachrichten und reagiert NUR auf den
    # eingetragenen chat_id. Befehle: /robert an|aus [Raum], /susi ..., /status, /hilfe.
    # Ein Bot-Token darf nur von EINEM Programm abgefragt werden.

    # ── Stoerungsmeldungen (15.12.) ─────────────────────────────────────
    # Gleicher Weg wie Ein/Aus (voice.benachrichtigung, "bei" enthaelt "stoerung";
    # fehlt "bei", gilt es als eingeschaltet). Gemeldet wird beim Ausfall nach
    # mehreren Fehlversuchen in Folge und noch einmal, wenn der Dienst zurueck ist.
    def _stoerung_melden(self, ereignis: str, text: str, name: str = "System") -> None:
        try:
            c = (self.cfg.get("voice") or {}).get("benachrichtigung") or {}
            if not c.get("enabled") or ereignis not in (c.get("bei") or ["aus", "an", "stoerung", "behoben"]):
                return
            loop = asyncio.get_running_loop()
            tasks = self.__dict__.setdefault("_benach_tasks", set())
            t = loop.create_task(self._benachrichtigen(c, ereignis, name, "", "", text_fest=text))
            tasks.add(t)
            t.add_done_callback(tasks.discard)
        except Exception as e:
            log.warning("Stoerungsmeldung nicht gesendet: %s", e)

    def _stoerung_pruefen(self, key: str, ok: bool, text_aus: str, text_ein: str,
                          schwelle: int = 3) -> None:
        st = self.__dict__.setdefault("_stoerungen", {}).setdefault(
            key, {"fehl": 0, "down": False, "seit": 0.0})
        if ok:
            st["fehl"] = 0
            if st["down"]:
                st["down"] = False
                dauer = max(1, round((time.time() - st["seit"]) / 60))
                log.info("Störung behoben: %s (nach %d min)", key, dauer)
                self._stoerung_melden("behoben", f"{text_ein} (Ausfall ca. {dauer} min)")
            return
        st["fehl"] += 1
        if st["fehl"] >= schwelle and not st["down"]:
            st["down"] = True
            st["seit"] = time.time()
            log.warning("Störung: %s", text_aus)
            self._stoerung_melden("stoerung", text_aus)

    async def _stoerung_loop(self):
        """Jede Minute: GPU-Box-Dienste erreichbar? Repeater (Gateways) noch im Raum?"""
        from urllib.parse import urlparse
        gw_gesehen: dict = {}       # (raum, name) -> letzte Sichtung
        await asyncio.sleep(90)     # nach dem Start erst Verbindungen aufbauen lassen
        while True:
            try:
                cfg = self.cfg
                bot = (cfg.get("voice") or {}).get("bot") or {}
                ziele = []
                if bot.get("ollama_url") or bot.get("ollama_model"):
                    ziele.append(("llm", "GPU-Box Sprachmodell", (bot.get("ollama_url") or "").rstrip("/") + "/api/tags"))
                w = (cfg.get("whisper") or {}).get("remote_url")
                if w:
                    ziele.append(("whisper", "Spracherkennung (Whisper)", w.rsplit("/", 1)[0] + "/health"))
                v = (cfg.get("voice") or {}).get("xtts_url") or (cfg.get("voice") or {}).get("remote_url")
                if v:
                    ziele.append(("xtts", "Sprachausgabe (XTTS)", v.rsplit("/", 1)[0] + "/health"))
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                    for key, name, url in ziele:
                        if not url.startswith("http"):
                            continue
                        try:
                            async with sess.get(url) as r:
                                ok = r.status < 500       # irgendeine Antwort = der Dienst lebt
                        except Exception:
                            ok = False
                        self._stoerung_pruefen("gpu:" + key, ok,
                                               f"⚠️ {name} antwortet nicht ({urlparse(url).netloc})",
                                               f"✅ {name} ist wieder erreichbar", schwelle=3)
                # Repeater: ein Gateway, das in den letzten 24 h im Raum war, fehlt seit 5 min
                jetzt = time.time()
                await self._zello_ruecklauf()
                zello_name = self._zello_cfg().get("callsign") or "ZELLO, Gateway"
                for mount, room in list(self.rooms.items()):
                    if not getattr(room, "_connected", False) or not room._clients:
                        continue           # eigene Verbindung weg: nichts ueber andere sagen
                    da = {str(c.get("ON", "")) for c in room._clients if str(c.get("CL", "2")) == "1"}
                    for n in da:
                        gw_gesehen[(mount, n)] = jetzt
                    for (m, n), t in list(gw_gesehen.items()):
                        if m != mount:
                            continue
                        if jetzt - t > 86400:
                            del gw_gesehen[(m, n)]
                            continue
                        if n == zello_name:
                            del gw_gesehen[(m, n)]      # wechselt den Raum mit Absicht
                            continue
                        self._stoerung_pruefen(f"gw:{m}:{n}", n in da or jetzt - t < 300,
                                               f"⚠️ Repeater {n} (Raum {room.name}) ist seit über 5 min getrennt",
                                               f"✅ Repeater {n} (Raum {room.name}) ist wieder verbunden", schwelle=1)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Störungs-Überwachung: %s", e)
            await asyncio.sleep(60)

    def _tg_konfig(self) -> dict | None:
        c = (self.cfg.get("voice") or {}).get("benachrichtigung") or {}
        t = c.get("telegram") or {}
        if c.get("enabled") and t.get("enabled") and t.get("steuerung") \
                and t.get("token") and t.get("chat_id"):
            return t
        return None

    async def _tg_senden(self, sess, t: dict, text: str):
        basis = (t.get("api_url") or "https://api.telegram.org").rstrip("/")
        try:
            async with sess.post(f"{basis}/bot{t['token']}/sendMessage",
                                 json={"chat_id": t["chat_id"], "text": text}) as r:
                if r.status != 200:
                    log.warning("Telegram-Antwort: HTTP %s", r.status)
        except Exception as e:
            log.warning("Telegram-Antwort fehlgeschlagen: %s", type(e).__name__)

    async def _telegram_loop(self):
        await asyncio.sleep(15)
        offset = None
        erstes = True
        pause = 5
        while True:
            try:
                t = self._tg_konfig()
                if not t:
                    erstes, offset = True, None
                    await asyncio.sleep(30)
                    continue
                basis = (t.get("api_url") or "https://api.telegram.org").rstrip("/")
                params = {"timeout": 25, "allowed_updates": '["message","callback_query"]'}
                if erstes:
                    params.update({"offset": -1, "timeout": 0})   # Altbestand verwerfen
                elif offset is not None:
                    params["offset"] = offset
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45)) as sess:
                    async with sess.get(f"{basis}/bot{t['token']}/getUpdates", params=params) as r:
                        if r.status == 409:
                            log.warning("Telegram-Steuerung: Bot wird von einem anderen "
                                        "Programm abgefragt (409) -- eigenen Bot verwenden")
                            await asyncio.sleep(60)
                            continue
                        if r.status != 200:
                            log.warning("Telegram-Steuerung: getUpdates HTTP %s", r.status)
                            await asyncio.sleep(min(pause, 120)); pause = min(pause * 2, 120)
                            continue
                        daten = await r.json()
                    pause = 5
                    for u in daten.get("result") or []:
                        offset = int(u["update_id"]) + 1
                        if erstes:
                            continue
                        try:
                            await self._tg_update(sess, t, u)
                        except Exception as e:
                            log.warning("Telegram-Steuerung: Befehl fehlgeschlagen: %s", e)
                            await self._tg_senden(sess, t, "⚠️ Das hat nicht geklappt, Details im Log.")
                    if erstes:
                        erstes = False
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Telegram-Steuerung: %s", type(e).__name__)
                await asyncio.sleep(min(pause, 120)); pause = min(pause * 2, 120)

    def _tg_bots(self) -> list[tuple[str, str]]:
        """[(bid, name)] aller KI-Funker."""
        out = []
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                out.append((bid, str(self._bot_cfg().get("name") or "Robert")))
            finally:
                _BOT_KONTEXT.reset(tok)
        return out

    def _tg_status(self) -> str:
        zl = []
        raeume = [r.name for r in self.rooms.values()]
        for bid, name in self._tg_bots():
            tok = self._bot_im(bid)
            try:
                glob = bool(self._bot_cfg().get("enabled"))
                aus = [rn for rn in raeume if not self._bot_cfg(rn).get("enabled")]
            finally:
                _BOT_KONTEXT.reset(tok)
            if not glob:
                zl.append(f"🔇 {name}: aus")
            elif aus:
                zl.append(f"🔊 {name}: ein, aber aus in: " + ", ".join(aus))
            else:
                zl.append(f"🔊 {name}: ein")
        return "\n".join(zl)

    def _tg_schalten(self, bid: str, an: bool, raum: str = "") -> str:
        def _setzen(voice: dict) -> None:
            z = voice.setdefault("bot", {}) if not bid else next(
                (b for b in voice.get("bots_weitere") or []
                 if isinstance(b, dict) and b.get("id") == bid), None)
            if z is None:
                return
            if raum:
                raeume = z.setdefault("raeume", {})
                r = raeume.setdefault(raum, {})
                if an:
                    r.pop("enabled", None)
                else:
                    r["enabled"] = False
                if not r:
                    raeume.pop(raum, None)
                if not raeume:
                    z.pop("raeume", None)
            else:
                z["enabled"] = bool(an)
                if an:                       # "an" gilt dann ueberall
                    for rn, r in list((z.get("raeume") or {}).items()):
                        if isinstance(r, dict):
                            r.pop("enabled", None)
                            if not r:
                                z["raeume"].pop(rn, None)
                    if not z.get("raeume"):
                        z.pop("raeume", None)
        _setzen(self.cfg.setdefault("voice", {}))
        return self._voice_auf_platte(_setzen)

    async def _tg_taste(self, sess, t: dict, cq: dict):
        """Tastendruck unter der OpenRouter-Meldung ("orm:<Nr>")."""
        basis = (t.get("api_url") or "https://api.telegram.org").rstrip("/")
        chat = str(((cq.get("message") or {}).get("chat") or {}).get("id", ""))
        if chat != str(t.get("chat_id")):
            log.warning("Telegram-Steuerung: Tastendruck aus fremdem Chat ignoriert")
            return
        antwort = ""
        m = re.fullmatch(r"orm:(\d+)", str(cq.get("data") or ""))
        w = getattr(self, "_or_wahl", None)
        if not m or not w or int(m.group(1)) >= len(w["liste"]):
            antwort = "⚠️ Die Auswahl ist veraltet."
        else:
            neu = w["liste"][int(m.group(1))]
            fehler = self._or_modell_setzen(w["alt"], neu)
            if fehler:
                antwort = f"⚠️ Nicht gespeichert: {fehler}"
            else:
                log.info("OpenRouter-Modell per Telegram: %s -> %s", w["alt"], neu)
                self.__dict__.setdefault("_or_gemeldet", {}).pop(w["alt"], None)
                self._or_wahl = None
                antwort = f"✅ OpenRouter-Modell ist jetzt {neu}"
        try:
            await sess.post(f"{basis}/bot{t['token']}/answerCallbackQuery",
                            json={"callback_query_id": cq.get("id")})
        except Exception as e:
            log.warning("Telegram answerCallbackQuery: %s", type(e).__name__)
        await self._tg_senden(sess, t, antwort)

    async def _tg_update(self, sess, t: dict, u: dict):
        if u.get("callback_query"):
            return await self._tg_taste(sess, t, u["callback_query"])
        msg = u.get("message") or {}
        chat = str((msg.get("chat") or {}).get("id", ""))
        if chat != str(t.get("chat_id")):
            log.warning("Telegram-Steuerung: Nachricht aus fremdem Chat ignoriert")
            return
        if time.time() - float(msg.get("date") or 0) > 180:
            return                               # alte Nachricht nicht mehr ausfuehren
        text = (msg.get("text") or "").strip()
        if not text.startswith("/"):
            return
        teile = text.split()
        befehl = teile[0][1:].split("@")[0].lower()
        args = teile[1:]
        bots = {n.lower(): (bid, n) for bid, n in self._tg_bots()}
        antwort = None
        if befehl in ("start", "hilfe", "help"):
            antwort = (f"Befehle:\n/status – wer läuft\n"
                       + "\n".join(f"/{n.lower()} an|aus [Raum]" for _, n in bots.values())
                       + "\n\nOhne Raum gilt es überall. Beispiel: /"
                       + next(iter(bots), "robert") + " aus")
        elif befehl == "status":
            antwort = self._tg_status()
        elif befehl in bots:
            bid, name = bots[befehl]
            if not args or args[0].lower() not in ("an", "aus", "ein"):
                antwort = f"Bitte so: /{befehl} an  oder  /{befehl} aus  (optional mit Raum)"
            else:
                an = args[0].lower() in ("an", "ein")
                raum = ""
                if len(args) > 1:
                    gesucht = " ".join(args[1:]).lower()
                    namen = [r.name for r in self.rooms.values()]
                    treffer = [n for n in namen if n.lower() == gesucht] or \
                              [n for n in namen if gesucht in n.lower()]
                    if len(treffer) != 1:
                        antwort = ("Raum nicht eindeutig. Möglich: " + ", ".join(namen))
                    else:
                        raum = treffer[0]
                if antwort is None:
                    fehler = self._tg_schalten(bid, an, raum)
                    if fehler:
                        antwort = f"⚠️ Nicht gespeichert: {fehler}"
                    else:
                        log.info("KI-Funker %s per Telegram %s%s", name,
                                 "eingeschaltet" if an else "ausgeschaltet",
                                 f" (Raum {raum})" if raum else "")
                        antwort = (f"{'🔊' if an else '🔇'} {name} ist "
                                   f"{'ein' if an else 'aus'}"
                                   + (f" (Raum {raum})" if raum else " (überall)"))
                        if an and raum:
                            tok = self._bot_im(bid)
                            try:
                                wirkt = bool(self._bot_cfg(raum).get("enabled"))
                            finally:
                                _BOT_KONTEXT.reset(tok)
                            if not wirkt:
                                antwort += (f"\n⚠️ {name} ist aber insgesamt aus – "
                                            f"/{befehl} an schaltet überall ein.")
        else:
            antwort = "Unbekannter Befehl. /hilfe zeigt die Möglichkeiten."
        if antwort:
            await self._tg_senden(sess, t, antwort)

    def _bot_set_enabled(self, value: bool):
        """Bot ein-/ausschalten und in config.json persistieren (überlebt
        Neustart). Mit Raum (_BOT_RAUM, Funkbefehl) nur in diesem Raum
        (03.11.): "aus" setzt raeume[Raum].enabled = false, "an" nimmt den
        Eintrag wieder heraus -- dann gilt der globale Schalter."""
        bid = _BOT_KONTEXT.get()
        raum = _BOT_RAUM.get()

        def _ziel(voice: dict) -> dict:
            if bid:
                return next((b for b in voice.get("bots_weitere") or []
                             if isinstance(b, dict) and b.get("id") == bid), {})
            return voice.setdefault("bot", {})

        def _setzen(voice: dict) -> None:
            z = _ziel(voice)
            if not raum:
                z["enabled"] = bool(value)
                return
            raeume = z.setdefault("raeume", {})
            r = raeume.setdefault(raum, {})
            if value:
                r.pop("enabled", None)
                if not r:
                    raeume.pop(raum, None)
                if not raeume:
                    z.pop("raeume", None)
            else:
                r["enabled"] = False
        _setzen(self.cfg.setdefault("voice", {}))
        try:
            if self.args.config:
                p = Path(self.args.config)
                disk = json.loads(p.read_text(encoding="utf-8"))
                _setzen(disk.setdefault("voice", {}))
                _cfg_atomar(p, disk)
        except Exception as e:
            log.warning("KI-Funker enabled-Persistenz fehlgeschlagen: %s", e)

    # ── Rueckfrage beim kurzen "aus" (19.12.) ──────────────────────────
    # "aus" steckt in vielen Alltagssaetzen ("wie schaut's aus, Robert?"
    # schaltete Robert am 19.12. neun Stunden ab). Faellt nur das kurze Wort,
    # fragt der Funker nach und schaltet erst bei "ja" ab. Eindeutige Woerter
    # (Sendepause, Ruhe, Stop) schalten sofort. Abschaltbar mit
    # voice.bot.control.rueckfrage_aus = false.
    _AUS_JA_RE = re.compile(r"^\W*(ja|jo|jawohl|genau|richtig|bitte|mach|aus|sendepause|ruhe)\b")
    _AUS_NEIN_RE = re.compile(r"\b(nein|nee|nö|noe|nicht|bleib|weiter)\b")
    _AUS_RUECKFRAGE_S = 60

    def _aus_nur_kurz(self, bot: dict, name: str, low: str) -> bool:
        """True, wenn der Aus-Befehl nur am kurzen Wort ("aus") haengt."""
        ctl = bot.get("control") or {}
        if not ctl.get("rueckfrage_aus", True):
            return False
        lang = [w for w in ctl.get("off", []) if (w or "").strip().lower() not in self._BOT_CMD_TIGHT_GAP]
        return self._bot_command(dict(bot, control=dict(ctl, off=lang)), name, low) is None

    async def _aus_rueckfrage_senden(self, room: "FRNTXRoom", room_name: str, bot: dict):
        key = (_BOT_KONTEXT.get(), room_name)
        name = bot.get("name") or "Robert"
        txt = ((bot.get("control") or {}).get("reply_rueckfrage")
               or f"Soll ich mich rausnehmen? Dann sag: ja, {name}.")
        ok = await self._bot_quittung_senden(room, room_name, bot, txt)
        rk = self.__dict__.setdefault("_aus_rueckfrage", {})
        if ok:
            rk[key] = (time.time() + self._AUS_RUECKFRAGE_S, time.time())
            log.info("[%s] %s: Aus-Befehl? -- Rückfrage gesendet", room_name, name)
        else:
            rk.pop(key, None)

    def _aus_rueckfrage_pruefen(self, room: "FRNTXRoom", room_name: str, ts: float, low: str) -> bool:
        """Antwort auf eine offene Rueckfrage. True = Spruch ist damit erledigt."""
        rk = self.__dict__.get("_aus_rueckfrage") or {}
        for key in [k for k in rk if k[1] == room_name]:
            bis, ab = rk[key]
            if time.time() > bis:
                rk.pop(key, None)
                continue
            if ts < ab - 1.0:              # Spruch von vor der Rueckfrage
                continue
            rk.pop(key, None)
            bid = key[0]
            tok = self._bot_im(bid)
            try:
                bot = self._bot_cfg(room_name)
                if self._AUS_JA_RE.search(low) and not self._AUS_NEIN_RE.search(low):
                    log.info("[%s] Rückfrage bestätigt -- %s schaltet ab", room_name, bot.get("name") or "Robert")
                    self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                          detail="Sprachsteuerung: aus (bestätigt)", final=True)
                    asyncio.create_task(self._bot_apply_command(room, room_name, bot, "off"))
                    return True
                log.info("[%s] Rückfrage nicht bestätigt -- %s bleibt an", room_name, bot.get("name") or "Robert")
            finally:
                _BOT_KONTEXT.reset(tok)
        return False

    async def _bot_quittung_senden(self, room: "FRNTXRoom", room_name: str,
                                   bot: dict, txt: str) -> bool:
        """Kurzen Satz sprechen und als eigene Sendung verbuchen (Echo-Schutz)."""
        try:
            t0 = time.time()
            ok = await self._auto_send_voice(room, txt, bot.get("speaker") or "default")
            t1 = time.time()
            if ok:
                wer = bot.get("name") or "Robert"
                self._bot_tx_merken(room_name, t0, t1, txt, wer)
                self._hist_insert(self._room_hist.setdefault(room_name, []),
                                  (t1, f"{wer} (du)", txt),
                                  max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
                self._bot_state_merken()
            return bool(ok)
        except Exception as e:
            log.warning("[%s] Quittung: %s", room_name, e)
            return False

    def _funkbefehl_quelle(self, room_name: str, turn_on: bool) -> str:
        """'per Funkbefehl, Gottfried: „…aus, Robert“' fuer die Meldung (19.12.):
        wer den Befehl gesprochen hat (Stimmerkennung) und was genau."""
        def _zeile(z) -> str:
            sp, tx = (z[0] or "Sprecher unbekannt"), re.sub(r"\s+", " ", z[1] or "").strip()
            return f"{sp}: „{tx[:140]}{'…' if len(tx) > 140 else ''}“"
        quelle = "per Funkbefehl"
        try:
            letzter = (self.__dict__.get("_letzter_spruch") or {}).get(room_name)
            ausl = None
            if not turn_on:
                ausl = (self.__dict__.get("_aus_ausloeser") or {}).pop(
                    (_BOT_KONTEXT.get(), room_name), None)
            z = ausl or letzter
            if z:
                quelle += ", " + _zeile(z)
            if ausl and letzter and letzter[2] != ausl[2]:   # nach Rueckfrage bestaetigt
                quelle += f", bestätigt von {letzter[0] or 'Sprecher unbekannt'}"
        except Exception as e:
            log.debug("Funkbefehl-Quelle: %s", e)
        return quelle

    # ── Zello per Funkbefehl (23.12.) ──────────────────────────────────
    # "Robert, Zello dazuschalten" holt die Bruecke (frn_zello.py) in den Raum,
    # in dem das gesagt wurde, "Robert, Zello aus" schickt sie zurueck in ihren
    # Stammraum. config.json: zello.funk_raum = Raum auf Zeit, zello.raum =
    # Stammraum. Ohne Durchgang aus Zello geht sie nach funk_zurueck_min zurueck.
    _ZELLO_WORT = r"(?:zello|cello|sello|zelo|tzello|zellow)\w{0,2}"
    _ZELLO_FUELL = r"(?:\s+(?:bitte|jetzt|mal|hier|danke|kommen|kommt|over|robert|susi))*\s*$"
    _ZELLO_AN_RE = re.compile(
        rf"\b{_ZELLO_WORT}(?:\s+\w+){{0,4}}?\s+(?:an|ein|zu|rein|dazu|hinzu|start|starten|"
        rf"(?:da|hin)?zu(?:schalten|nehmen|holen)|anschalten|einschalten|anmachen|verbinden|"
        rf"aktivieren|zuschalte|dazuschalte){_ZELLO_FUELL}|"
        rf"\b(?:verbinde|aktiviere|starte)\s+(?:\w+\s+){{0,2}}?{_ZELLO_WORT}{_ZELLO_FUELL}")
    _ZELLO_AUS_RE = re.compile(
        rf"\b{_ZELLO_WORT}(?:\s+\w+){{0,4}}?\s+(?:aus|ab|weg|raus|stop|stopp|ende|beenden|"
        rf"abschalten|ausschalten|ausmachen|wegschalten|rausnehmen|rausschmeißen|trennen|"
        rf"abkoppeln|abmelden){_ZELLO_FUELL}|"
        rf"\b(?:trenne|beende|stoppe|deaktiviere)\s+(?:\w+\s+){{0,2}}?{_ZELLO_WORT}{_ZELLO_FUELL}")
    _ZELLO_KEIN_RE = re.compile(r"\b(?:nicht|nie|ist|sind|war|läuft|warum|wieso|weshalb|wie|wer|hatte?|hat)\b")

    def _zello_befehl(self, low: str) -> str | None:
        """'an' | 'aus' | None. Nur mit Ansprache eines KI-Funkers."""
        if not re.search(self._ZELLO_WORT, low) or len(low.split()) > 25:
            return None
        namen = [n.lower() for n in self._bot_namen()]
        if not any(re.search(rf"\b{re.escape(n)}\b", low) for n in namen) \
                or self._namensruf(low, namen) == "erwaehnt":
            return None
        for satz in re.split(r"[.!?;]+", low):
            t = " ".join(re.findall(r"\w+", satz))
            if self._ZELLO_KEIN_RE.search(t):
                continue
            if self._ZELLO_AUS_RE.search(t):
                return "aus"
            if self._ZELLO_AN_RE.search(t):
                return "an"
        return None

    _ZELLO_KANAL_RE = re.compile(
        rf"\b(?:{_ZELLO_WORT}\s*(?:kanal|channel|raum|gruppe)|(?:kanal|channel)\s+(?:auf|in|bei|von)\s+{_ZELLO_WORT})"
        rf"\s+(?P<rest>.+)$")
    _ZELLO_LISTE_RE = re.compile(
        rf"\b(?:welche|was für)\s+(?:{_ZELLO_WORT}\s*)?(?:kanäle|kanal|channels?)\b|"
        rf"\b{_ZELLO_WORT}\s*(?:kanäle|kanalliste|channels)\b")

    def _zello_kanaele(self) -> list[str]:
        """Waehlbare Kanaele: Liste aus dem Admin plus Stammkanal. Zello selbst
        nennt sie nicht (get_contacts: "unknown command", 23.12.)."""
        z = self._zello_cfg()
        k = [str(x) for x in z.get("kanaele") or []]
        stamm = z.get("kanal") or ""
        if stamm and stamm.lower() not in [x.lower() for x in k]:
            k.insert(0, stamm)
        return k

    @staticmethod
    def _zello_kanal_finden(gesagt: str, kanaele: list[str]) -> str:
        """Gesprochenen Namen dem aehnlichsten Kanal zuordnen, "" wenn unklar."""
        def norm(x):
            x = x.lower().replace("ß", "ss")
            for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue")):
                x = x.replace(a, b)
            return re.sub(r"[^a-z0-9]", "", x)
        g = norm(gesagt)
        if len(g) < 2:
            return ""
        wert = []
        for k in kanaele:
            n = norm(k)
            if not n:
                continue
            w = difflib.SequenceMatcher(None, g, n, autojunk=False).ratio()
            if n == g:
                w = 2.0
            elif min(len(g), len(n)) >= 4 and (g in n or n in g):
                w = max(w, 0.9)
            wert.append((w, k))
        wert.sort(key=lambda x: x[0], reverse=True)
        if not wert or wert[0][0] < 0.7 or (len(wert) > 1 and wert[0][0] - wert[1][0] < 0.08):
            return ""
        return wert[0][1]

    def _zello_kanalbefehl(self, low: str) -> tuple | None:
        """("kanal", gesagter Name) | ("liste", "") | None."""
        if not re.search(self._ZELLO_WORT, low) or len(low.split()) > 25:
            return None
        namen = [n.lower() for n in self._bot_namen()]
        if not any(re.search(rf"\b{re.escape(n)}\b", low) for n in namen) \
                or self._namensruf(low, namen) == "erwaehnt":
            return None
        for satz in re.split(r"[.!?;]+", low):
            t = " ".join(re.findall(r"\w+", satz))
            if self._ZELLO_LISTE_RE.search(t):
                return ("liste", "")
            m = self._ZELLO_KANAL_RE.search(t)
            if not m or self._ZELLO_KEIN_RE.search(t):
                continue
            rest = re.sub(self._ZELLO_FUELL, "", " " + m.group("rest"))
            rest = re.sub(r"\s+(?:an|ein|dazu|rein|auf|(?:da|hin)?zuschalten|einschalten|anschalten|"
                          r"umschalten|schalten|wechseln|verbinden|nehmen|holen)\s*$", "", rest).strip()
            rest = re.sub(r"^(?:auf|zu|den|der|die|das|nach|in)\s+", "", rest)
            if rest and len(rest.split()) <= 5:
                return ("kanal", rest)
        return None

    def _zello_text(self, room_name: str, name: str, text: str):
        """Antwort eines KI-Funkers als Text an die Bruecke (Schalter robert_text)."""
        try:
            z = self.cfg.get("zello") or {}
            if not (z.get("enabled") and z.get("robert_text") and text):
                return
            import socket
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as so:
                so.setblocking(False)
                so.sendto(json.dumps({"raum": room_name, "von": name, "text": text[:1500]}).encode(),
                          "/run/frn-zello.sock")
        except OSError as e:
            log.debug("Zello-Text: %s", e)

    def _zello_funkbefehl(self, room: "FRNTXRoom", room_name: str, ts: float, low: str) -> bool:
        """True = der Spruch war ein Zello-Befehl und ist erledigt."""
        cmd, kanal = (self._zello_kanalbefehl(low) or (self._zello_befehl(low), ""))
        if not cmd:
            return False
        z = self._zello_cfg()
        frn = self.cfg.get("frn") or {}
        if not z.get("funkbefehl", True) or not z.get("private_key") or time.time() - ts > 120:
            return False
        if room.relay or (room.server, int(room.port)) != (
                frn.get("server", "localhost"), int(frn.get("port", 10024))):
            log.info("[%s] Zello-Befehl: Raum liegt auf einem fremden Server", room_name)
            return False
        self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                              detail=f"Zello per Funkbefehl: {cmd} {kanal}".rstrip(), final=True)
        asyncio.create_task(self._zello_schalten(room, room_name, cmd, kanal))
        return True

    async def _zello_schalten(self, room: "FRNTXRoom", room_name: str, cmd: str, gesagt: str = ""):
        lock = self.__dict__.setdefault("_zello_lock", asyncio.Lock())
        if lock.locked():
            return                          # schon dabei
        async with lock:
            bot = self._bot_cfg(room_name)
            z = self._zello_cfg()
            hier = bool(z.get("enabled")) and (z.get("funk_raum") or z.get("raum")) == room_name
            log.info("[%s] Zello per Funkbefehl: %s %s", room_name, cmd, gesagt)
            kanal = ""
            try:
                if cmd in ("liste", "kanal"):
                    alle = self._zello_kanaele()
                    kanal = self._zello_kanal_finden(gesagt, alle) if cmd == "kanal" else ""
                    if not kanal:
                        namen = ", ".join(alle[:6]) + (" und noch andere" if len(alle) > 6 else "")
                        await self._bot_quittung_senden(
                            room, room_name, bot,
                            ("Den Kanal finde ich nicht. " if cmd == "kanal" else "")
                            + f"In Zello habe ich: {namen}.")
                        return
                if cmd == "aus":
                    if not hier:
                        await self._bot_quittung_senden(room, room_name, bot, "Zello ist hier gar nicht dabei.")
                        return
                    if not z.get("funk_raum") and not z.get("funk_kanal"):
                        await self._bot_quittung_senden(room, room_name, bot,
                                                        "Zello gehört fest zu diesem Raum, das geht nur im Admin.")
                        return
                    nur_kanal = not z.get("funk_raum")
                    await self._zello_zurueck()
                    await self._bot_quittung_senden(
                        room, room_name, bot,
                        f"Zello ist wieder auf dem Kanal {z.get('kanal')}." if nur_kanal
                        else "Zello ist wieder raus.")
                    return
                jetzt_kanal = z.get("funk_kanal") or z.get("kanal") or ""
                if hier and self._zello_status().get("zello") \
                        and (not kanal or kanal.lower() == jetzt_kanal.lower()):
                    await self._bot_quittung_senden(room, room_name, bot, "Zello ist schon dabei.")
                    return
                if kanal:
                    z.pop("funk_kanal", None)
                    if kanal.lower() != (z.get("kanal") or "").lower():
                        if not z.get("funk_raum"):
                            z["funk_vorher_aus"] = not z.get("enabled")
                        z["funk_kanal"], z["funk_seit"] = kanal, int(time.time())
                if z.get("raum") != room_name:
                    if not z.get("funk_raum"):
                        z["funk_vorher_aus"] = not z.get("enabled")
                    z["funk_raum"], z["funk_seit"] = room_name, int(time.time())
                z["enabled"] = True
                self._zello_speichern(z)
                await self._zello_dienst("enable")
                await self._zello_dienst("restart")
                ok = False
                for _ in range(30):
                    await asyncio.sleep(0.5)
                    st = self._zello_status()
                    ok = bool(st.get("frn") and st.get("zello") and st.get("raum") == room_name
                              and (not kanal or (st.get("kanal") or "").lower() == kanal.lower()))
                    if ok:
                        break
                if ok:
                    await self._bot_quittung_senden(room, room_name, bot,
                                                    f"Zello ist jetzt dabei, Kanal {kanal}." if kanal
                                                    else "Zello ist jetzt dabei.")
                else:
                    log.warning("[%s] Zello nicht verbunden: %s", room_name,
                                self._zello_status().get("fehler") or "keine Meldung")
                    if z.get("funk_raum") or z.get("funk_kanal"):
                        await self._zello_zurueck()
                    await self._bot_quittung_senden(room, room_name, bot, "Zello bekomme ich gerade nicht verbunden.")
            except Exception as e:
                log.warning("[%s] Zello-Funkbefehl: %s", room_name, e or type(e).__name__)

    async def _zello_zurueck(self):
        """Bruecke zurueck in den Stammraum (oder aus, wenn sie vorher aus war)."""
        z = self._zello_cfg()
        for k in ("funk_raum", "funk_kanal", "funk_seit"):
            z.pop(k, None)
        z["enabled"] = not z.pop("funk_vorher_aus", False)
        self._zello_speichern(z)
        if z["enabled"]:
            await self._zello_dienst("restart")
        else:
            await self._zello_dienst("disable", "--now")

    async def _zello_ruecklauf(self):
        """Jede Minute: per Funk geholte Bruecke nach langer Ruhe zuruecknehmen."""
        try:
            z = self._zello_cfg()
            nach = float(z.get("funk_zurueck_min", 120) or 0) * 60
            if not (z.get("funk_raum") or z.get("funk_kanal")) or not nach:
                return
            zuletzt = max(float(z.get("funk_seit") or 0),
                          float(self._zello_status().get("letzter_zello") or 0))
            if time.time() - zuletzt > nach:
                log.info("[%s] Zello %d min ohne Durchgang -- zurück in %s",
                         z.get("funk_raum") or z.get("raum"), nach // 60, z.get("raum"))
                await self._zello_zurueck()
        except Exception as e:
            log.warning("Zello-Rücklauf: %s", e)

    def _zello_cfg(self) -> dict:
        """Abschnitt "zello" frisch aus config.json (nie aus dem Speicher: die
        Zugangsdaten koennen von Hand geaendert worden sein)."""
        try:
            return json.loads(Path(self.args.config).read_text(encoding="utf-8")).get("zello") or {}
        except Exception as e:
            log.warning("Zello-Einstellungen: %s", e)
            return {}

    def _zello_speichern(self, z: dict):
        p = Path(self.args.config)
        disk = json.loads(p.read_text(encoding="utf-8"))
        disk["zello"] = z
        _cfg_atomar(p, disk)
        self.cfg["zello"] = dict(z)

    @staticmethod
    def _zello_status() -> dict:
        """Zustand der laufenden Bruecke, {} wenn sie nicht laeuft."""
        try:
            st = json.loads(Path("/run/frn-zello.json").read_text(encoding="utf-8"))
            return st if time.time() - st.get("zeit", 0) < 30 else {}
        except (OSError, ValueError):
            return {}

    @staticmethod
    async def _zello_dienst(*args):
        try:
            return await asyncio.to_thread(
                subprocess.run, ["systemctl", *args, "frn-zello"],
                capture_output=True, text=True, timeout=20)
        except Exception as e:              # z. B. Docker: kein systemctl
            log.warning("Zello-Dienst (%s): %s", args[0], e)
            return None

    async def _bot_apply_command(self, room: "FRNTXRoom", room_name: str,
                                 bot: dict, cmd: str):
        """Schaltet den Bot per Funkbefehl und quittiert per Stimme."""
        turn_on = (cmd == "on")
        self._bot_set_enabled(turn_on)
        log.info("[%s] KI-Funker per Funk %s (nur dieser Raum)", room_name,
                 "geweckt" if turn_on else "stummgeschaltet")
        self._bot_melden("an" if turn_on else "aus", bot.get("name") or "Robert",
                         room_name, self._funkbefehl_quelle(room_name, turn_on))
        ctl = bot.get("control") or {}
        if ctl.get("confirm", True):
            txt = (ctl.get("reply_on") if turn_on else ctl.get("reply_off")) or ""
            if txt:
                try:
                    t0 = time.time()
                    ok = await self._auto_send_voice(
                        room, txt, bot.get("speaker") or "default")
                    t1 = time.time()
                    if ok:
                        # Als eigene Sendung verbuchen -- sonst haelt die
                        # Echo-Erkennung die Quittung fuer einen fremden
                        # Funkspruch, und Susi antwortet darauf (2026-10-19)
                        wer = bot.get("name") or "Robert"
                        self._bot_tx_merken(room_name, t0, t1, txt, wer)
                        self._hist_insert(self._room_hist.setdefault(room_name, []),
                                          (t1, f"{wer} (du)", txt),
                                          max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
                        self._bot_state_merken()
                except Exception as e:
                    log.warning("[%s] Steuerungs-Quittung: %s", room_name, e)

    # Deutsche Funktions-/Funkwoerter: kommt KEINES davon vor, ist der Text
    # mit hoher Wahrscheinlichkeit Whisper-Muell aus Rauschen ("Nulligur!",
    # "Ha!", "Let's go", "15, so high, sir.", "Ciao" -- alle am 2026-09-14 im
    # Log). "so"/"ok" bewusst NICHT drin (stehen auch in englischem Muell),
    # Gruss- und Anrufwoerter dagegen schon, damit echte kurze Anrufe wie
    # "Hallo" oder "Moin" weiterhin durchkommen.
    _DE_HINTS = frozenset("""
        ich du er sie es wir ihr mich dir mir uns euch
        ist sind war waren bin bist hab habe hat haben hatte wird werden kann
        koennen können muss müssen will soll darf mag
        nicht kein keine nix und oder aber doch ja nein
        das der die den dem ein eine einen einem eines
        auf mit von bei fuer für aus nach vor ueber über unter zum zur im am
        hier da dort noch schon mal wie was wer wo wann warum weil wenn dann
        gut danke bitte hallo moin tag morgen abend nacht tschuess tschüss
        kanal funk empfang qrv rapport basis mobil station gruss gruß
        heute gestern wieder immer ganz sehr auch nur etwas
        bis klar alles na leute jungs geht gehen kommt kommen sagt sagen
        weiss weiß macht machen spaeter später verstanden servus ende
    """.split())

    @classmethod
    def _is_gibberish(cls, text: str) -> bool:
        """True, wenn der Text kein erkennbares Deutsch enthaelt. Robert soll
        darauf nicht reagieren -- bisher wertete er genau solche Fetzen als
        allgemeinen Anruf und fragte "Ist da wer?" (User-Wunsch 2026-09-14:
        "bei Kauderwelsch soll er nicht mehr fragen ob einer da ist").
        Laengere Texte gelten nie als Muell: dort ist selbst bei schlechter
        Erkennung genug echter Inhalt fuer eine sinnvolle Antwort."""
        words = [w for w in re.findall(r"[a-zA-ZäöüÄÖÜß']+", text.lower()) if len(w) >= 2]
        if len(words) > 8:
            return False
        return not any(w in cls._DE_HINTS for w in words)

    # ── Gespraechsfaehigkeit (2026-09-17, User: "mittendrin sagt er auf
    # einmal wieder Hallo, hier ist Robert") ──────────────────────────────
    # Rekonstruktion aus dem Log (Faelle #22823, #22788, #22623, #21410):
    # Die Transkriptions-Warteschlange arbeitet bei Rueckstau die NEUESTE
    # Aufnahme zuerst ab (frn_transcription._process_meta_files). Aeltere
    # Durchsagen kamen deshalb bis zu 309s spaeter an und wurden HINTER
    # Roberts neuere Antworten gehaengt. Das Modell las z.B. ein 54s altes
    # "Hallo?" als Antwort auf seine Frage "Ist da noch jemand am Funk?" und
    # stellte sich erneut vor; ausserdem antwortete es auf laengst
    # ueberholte Sprueche ("77 und viel Spass unterwegs" nach bereits
    # erfolgter Folgeantwort) und plapperte gehoerte Saetze nach.
    # Gruss davor ist optional: auch ein nacktes "Hier ist Robert, ..." am
    # Anfang ist eine Vorstellung (A/B-Test 2026-09-17: "Hier ist Robert,
    # Empfang ist gut." rutschte durch).
    _VORSTELLUNG_RE = r"^\s*(?:(?:hallo|moin|moin moin|servus|guten\s+\w+)[\s,!.]*)?(?:hier\s+ist|ich\s+bin)\s+(?:der\s+)?{name}\b(?:\s+(?:aus|in)\s+[A-Za-zÄÖÜäöüß-]+)?[\s,!.]*"

    _BOT_STATE_MAX_AGE_S = 3600   # aelter ignoriert der Prompt ohnehin (STALE_DROP_S)

    def _bot_state_load(self) -> None:
        """Verlauf, eigene Sendungen und letzte Antwortzeit vom letzten Lauf
        einlesen -- Eintraege aelter als eine Stunde werden verworfen."""
        try:
            d = json.loads(self._bot_state_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        except Exception as e:
            log.warning("KI-Funker-Gedächtnis nicht geladen: %s", e)
            return
        grenze = time.time() - self._BOT_STATE_MAX_AGE_S
        for room, eintraege in (d.get("hist") or {}).items():
            h = [tuple(e) for e in eintraege
                 if isinstance(e, list) and len(e) == 3 and float(e[0]) >= grenze]
            if h:
                self._room_hist[room] = sorted(h, key=lambda e: e[0])
        for room, eintraege in (d.get("own_tx") or {}).items():
            o = [tuple(e) for e in eintraege
                 if isinstance(e, list) and len(e) == 3 and float(e[1]) >= grenze]
            if o:
                self._bot_own_tx[room] = o
        # last_reply je Bot (2026-10-19); aeltere Dateien kennen nur Robert
        je_bot = d.get("last_reply_bots") or {"": d.get("last_reply") or {}}
        for bid, werte in je_bot.items():
            ziel = self._bot_zust.setdefault(bid, {}).setdefault("last_reply", {})
            for room, t in (werte or {}).items():
                if isinstance(t, (int, float)):
                    ziel[room] = float(t)
        for t0, wer in (d.get("tx_wer") or {}).items():
            try:
                if float(t0) >= grenze:
                    self._bot_tx_wer[float(t0)] = str(wer)
            except ValueError:
                pass
        n = sum(len(v) for v in self._room_hist.values())
        if n:
            log.info("KI-Funker-Gedächtnis geladen: %d Durchsagen in %d Räumen",
                     n, len(self._room_hist))

    def _bot_state_save(self) -> None:
        """Atomar schreiben (Zwischendatei + replace), nur fuer root lesbar --
        die Datei enthaelt mitgeschriebenen Funkverkehr."""
        self._bot_state_pending = False
        pfad = getattr(self, "_bot_state_path", None)
        if pfad is None:
            return
        # Nicht self._bot_last_reply: das haengt am _BOT_KONTEXT des Aufrufers
        # (call_later kopiert ihn) -- Susis Zeiten landeten so bei Robert.
        je_bot = {bid: z.get("last_reply", {}) for bid, z in self._bot_zust.items()}
        daten = {"hist": self._room_hist, "own_tx": self._bot_own_tx,
                 "last_reply_bots": je_bot,
                 "tx_wer": {str(t0): wer for t0, wer in self._bot_tx_wer.items()}}
        tmp = pfad.with_name(pfad.name + ".tmp")
        try:
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(daten, f, ensure_ascii=False)
            os.replace(tmp, pfad)
        except Exception as e:
            log.warning("KI-Funker-Gedächtnis nicht gespeichert: %s", e)

    def _bot_state_merken(self) -> None:
        """Speichern mit 2 s Verzoegerung buendeln, statt bei jeder Durchsage
        einzeln auf die Karte zu schreiben."""
        if getattr(self, "_bot_state_path", None) is None or getattr(self, "_bot_state_pending", False):
            return
        self._bot_state_pending = True
        try:
            asyncio.get_running_loop().call_later(2.0, self._bot_state_save)
        except RuntimeError:
            self._bot_state_save()

    async def _on_cleanup_bot_state(self, _app):
        self._bot_state_save()   # nichts aus dem 2-s-Fenster verlieren

    @staticmethod
    def _hist_insert(hist: list, eintrag: tuple, limit: int) -> None:
        """Verlauf CHRONOLOGISCH halten statt in Verarbeitungsreihenfolge."""
        bisect.insort(hist, eintrag, key=lambda e: e[0])
        del hist[:-limit]

    # Selbstgespraech des Modells ueber den Prompt (05.12. 06:15 von Susi
    # gefunkt: "[Kein Funkspruch, sondern Hinweis] Die Aeusserung stammt vom
    # Sprecher "?", also unbekannt. Ich antworte nur, wenn es passt, ...")
    _META_SATZ_RE = re.compile(
        r"kein funkspruch|stammt vom sprecher|sprecher\s*[\"'„“»]\?|"
        r"^(?:die|diese) (?:äußerung|aeusserung) |^der sprecher (?:ist )?unbekannt|"
        r"^ich antworte\b.*(?:wenn es passt|in einem satz|locker)", re.I)

    @classmethod
    def _ohne_meta(cls, text: str) -> str:
        """Eckige Klammern und vorangestellte Meta-Saetze entfernen; "" wenn
        sonst nichts uebrig bleibt. Gesprochen wird so etwas nie."""
        a = re.sub(r"\[[^\]]*(?:\]|$)", " ", text or "")
        saetze = re.split(r"(?<=[.!?])\s+", a.strip())
        while saetze and cls._META_SATZ_RE.search(saetze[0].strip()):
            saetze.pop(0)
        return re.sub(r"\s{2,}", " ", " ".join(saetze)).strip()

    def _klare_ansprache(self, text: str, triggers: list) -> bool:
        """Spricht der Spruch den Bot wirklich an? Nur dann wird nach einem SKIP
        nachgefragt (05.12. 06:08: "Robert hat ihn verlaugt im Flug." -- das
        richtige SKIP wurde durch den zweiten Versuch ueberstimmt)."""
        low = (text or "").lower()
        if "?" in low or self._DU_RE.search(low) or self._KOMMT_SCHLUSS.search(low):
            return True
        if re.search(r"\bguten (?:morgen|tag|abend)\b", low):
            return True
        namen = "|".join(re.escape(t.lower()) for t in triggers if t.strip())
        return bool(namen and re.search(
            rf"\b(?:hallo|moin|morgen|tag|abend|servus|hey|hi|na|qrz|cq)\W+(?:{namen})\b|"
            rf"\b(?:{namen})\b\s*(?:[,!.:]|$)|"
            rf"\b(?:{namen})\s+(?:sag|erzähl|komm|bitte|bist|hast|hörst|melde)", low))

    def _kopf_filter(self, text: str, hist: list) -> str:
        """Textteil der Anrede-/Echo-Filter aus _bot_reply, fuer den ersten Satz
        des Vorstarts (muss dasselbe Ergebnis liefern wie der Block dort)."""
        text = self._ohne_meta(text)
        if not text:
            return ""
        a = text
        namen = {"Robert", "Susi", "Funker"} | set(self._bot_namen()) | {str(h[1]) for h in hist[-12:] if len(h) > 1 and h[1]}
        lab = "|".join(re.escape(n) for n in sorted(namen, key=len, reverse=True) if n and n != "?")
        a = re.sub(r"^\s*(?:\?|" + lab + r")\s*:\s*", "", a)
        for h in reversed(hist[-4:]):
            ht = str(h[2] if len(h) > 2 else "").strip()
            if len(ht) >= 8 and a.lower().startswith(ht.lower()):
                rest = a[len(ht):].lstrip(" .,;:-!?")
                if rest:
                    a = rest[0].upper() + rest[1:]
                break
        a0 = a
        a = re.sub(r"^.*?(?:Funker|unbekannt|Nachricht)[^\n]*?\bIch antworte (?:mal )?kurz[.!:]\s*", "", a, flags=re.S)
        a = re.sub(r"(?<=[,.!?]\s)(?:(?:und|sag mal|hey|na|ach)\s+)?(?:du\s+)?(?:alter\s+)?Funker\b[,!]?\s*|^(?:(?:und|sag mal|hey|na|ach)\s+)?(?:du\s+)?(?:alter\s+)?Funker\b[,!]?\s*", "", a, flags=re.I)
        a = re.sub(r"[,]?\s*\b(?:du\s+)?(?:alter\s+)?Funker(?=\s*[.!?,])", "", a, flags=re.I)
        a = re.sub(r"\b(?:und|sag mal|na|ach)\s*,\s*", lambda m: "" if m.group(0).lower().startswith("und") else m.group(0), a, flags=re.I)
        a = self._sagmal_weg(a)
        a = re.sub(r"\s{2,}", " ", a).strip()
        if a != a0 and a:
            a = re.sub(r"([.!?]\s)([a-zäöü])", lambda m: m.group(1) + m.group(2).upper(), a)
        if not a:
            a = text
        if a[:1].islower():
            a = a[0].upper() + a[1:]
        return a

    @staticmethod
    def _nachgeplappert(antwort: str, gehoert: str) -> float:
        """Aehnlichkeit Antwort <-> ausloesender Spruch (0..1)."""
        a = re.sub(r"[^\w\s]", "", (antwort or "").lower()).strip()
        b = re.sub(r"[^\w\s]", "", (gehoert or "").lower()).strip()
        if not a or not b:
            return 0.0
        return difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()

    @classmethod
    def _ohne_vorstellung(cls, antwort: str, name: str) -> str:
        """Schneidet ein einleitendes "Hallo, hier ist Robert." ab."""
        muster = cls._VORSTELLUNG_RE.replace("{name}", re.escape(name.lower()))
        return re.sub(muster, "", antwort or "", count=1, flags=re.IGNORECASE).strip()

    def _bot_observe(self, room: "FRNTXRoom", room_name: str, callsign: str,
                     text: str, ts: float, low: str):
        """Verlauf pflegen und entscheiden, ob der KI-Funker antworten soll.

        Vorfilter (Name/allgemeiner Anruf/laufendes Gespräch) spart Ollama-
        Aufrufe; die eigentliche Entscheidung trifft das Modell (SKIP-Option).
        """
        bot  = self._bot_cfg()
        own  = self._bot_is_own(room_name, text, ts)
        hist = self._room_hist.setdefault(room_name, [])
        limit = max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK
        # Eigenes Echo nicht erneut eintragen, wenn _bot_reply denselben Satz
        # schon beim Senden eingetragen hat -- sonst stand jede eigene Antwort
        # doppelt (teils vierfach) im Verlauf und verdraengte echte Inhalte.
        doppelt = own and any(
            w.endswith(" (du)") and abs(t - ts) < 60
            and difflib.SequenceMatcher(None, x.lower(), text.lower(), autojunk=False).ratio() > 0.8
            for t, w, x in hist)
        if not doppelt:
            wer = callsign or "Funker"
            if own:
                t0 = next((a for a, b, _x in self._bot_own_tx.get(room_name, [])
                           if a - 3.0 <= ts <= b + 3.0), None)
                wer = f"{self._bot_sender_name(t0) if t0 is not None else bot.get('name') or 'Robert'} (du)"
            self._hist_insert(hist, (ts, wer, text), limit)
            self._bot_state_merken()
        if own:
            return   # eigenes Echo -- keine Spur, das ist kein "gehoerter" Funkspruch
        # Fuer die Telegram-Meldung "wer hat geschaltet" (19.12.)
        self.__dict__.setdefault("_letzter_spruch", {})[room_name] = (callsign, text, ts)
        if self._aus_rueckfrage_pruefen(room, room_name, ts, low):
            return
        if self._zello_funkbefehl(room, room_name, ts, low):
            return
        self._mitschreiber_pruefen(room_name, ts, text, bot)
        self._begruessung_pruefen(room, room_name, ts, bot)
        self._nachrichten_pruefen(room, room_name, callsign, text, ts, bot)
        # Wer ist gemeint? (12.10.) Ohne weitere Bots immer Robert.
        bid = self._bot_waehlen(room_name, low) if len(self._bot_ids()) > 1 else ""
        tok = self._bot_im(bid)
        try:
            if self._spiel_einwurf(room_name, callsign, text, ts, low):
                return
            self._bot_entscheiden(room, room_name, text, ts, low)
        finally:
            _BOT_KONTEXT.reset(tok)

    def _bot_waehlen(self, room_name: str, low: str) -> str:
        """Welcher Bot entscheidet ueber diesen Spruch: wer beim Namen gerufen
        wird (der zuerst genannte), sonst wessen Name nur erwaehnt/angehaengt
        ist (damit die Spur den Grund zeigt), sonst wer zuletzt gesendet hat."""
        rufe = []       # (Art, -Position, bid)
        zuletzt = []    # (letzte Antwort, bid, Gespraech laeuft noch)
        jetzt = time.time()
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                b = self._bot_cfg()
                trig = [t.lower() for t in b.get("trigger", []) if t.strip()]
                trig.append((b.get("name") or "Robert").lower())
                trig = list(dict.fromkeys(trig))
                ruf = self._namensruf(low, trig)
                if ruf:
                    pos = min(m.start() for t in trig for m in re.finditer(r"\b" + re.escape(t), low))
                    rufe.append((ruf, -pos, bid))
                letzte = self._bot_last_reply.get(room_name, 0.0)
                fenster = float(b.get("conversation_window_s", 180))
                an = bool(b.get("enabled"))
            finally:
                _BOT_KONTEXT.reset(tok)
            # Ausgeschaltete Bots nur per Namensruf ("Robert start"), nie als
            # Rueckfall -- sonst landeten allgemeine Rufe beim stummen Robert
            # und Susi antwortete nie (2026-10-19 Review-Fund)
            if an:
                zuletzt.append((letzte, bid, jetzt - letzte < fenster))

        def erster(arten):
            treffer = sorted([r for r in rufe if r[0] in arten], key=lambda r: r[1], reverse=True)
            return treffer[0][2] if treffer else None

        # Angehaengter Name zieht wie bisher vor dem laufenden Gespraech --
        # sonst beantwortet Robert "Und was sagst du dazu, Susi." oder den
        # Spassvogel-Anhang, statt dass Susi ihn per Schutzregel verwirft.
        for arten in (("echt", "kurz"), ("angehaengt",)):
            bid = erster(arten)     # Robert hat bid "" -- nicht mit "or" verketten
            if bid is not None:
                return bid
        # Laeuft gerade ein Gespraech mit einem Bot, bleibt es bei ihm, auch wenn
        # der andere nur erwaehnt wird ("Was macht dein Robert?" an Susi).
        aktiv = [z for z in zuletzt if z[2]]
        if aktiv:
            return max(aktiv)[1]
        bid = erster(("erwaehnt",))
        if bid is not None:
            return bid
        # Bei Gleichstand (noch keiner hat hier gesendet) der Hauptfunker (bid "")
        return max(zuletzt, key=lambda z: (z[0], z[1] == ""))[1] if zuletzt else ""

    def _bot_entscheiden(self, room: "FRNTXRoom", room_name: str, text: str,
                         ts: float, low: str):
        """Antwort-Entscheidung fuer den Bot im aktuellen _BOT_KONTEXT."""
        bot  = self._bot_cfg()
        name = bot.get("name") or "Robert"
        hist = self._room_hist.setdefault(room_name, [])
        self._sprach_befehl_pruefen(room_name, name, low)
        # Sprachsteuerung: greift AUCH bei deaktiviertem Bot (sonst kein Wecken).
        # No-Op (schon im Zielzustand) fällt durch zur normalen Antwort-Logik.
        cmd = self._bot_command(bot, name, low)
        if cmd == "off" and bot.get("enabled"):
            self.__dict__.setdefault("_aus_ausloeser", {})[(_BOT_KONTEXT.get(), room_name)] = \
                (self.__dict__.get("_letzter_spruch") or {}).get(room_name)
        if cmd == "off" and bot.get("enabled") and self._aus_nur_kurz(bot, name, low):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail="Sprachsteuerung: aus? -- Rückfrage", final=True)
            self.__dict__.setdefault("_aus_rueckfrage", {})[(_BOT_KONTEXT.get(), room_name)] = \
                (time.time() + 600, ts)          # bis die Rueckfrage gesendet ist
            asyncio.create_task(self._aus_rueckfrage_senden(room, room_name, bot))
            return
        if cmd == "off" and bot.get("enabled"):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail="Sprachsteuerung: aus", final=True)
            asyncio.create_task(self._bot_apply_command(room, room_name, bot, "off"))
            return
        if cmd == "on" and not bot.get("enabled") and not bot.get("_an_global", True):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="Sprachsteuerung: an -- global ausgeschaltet, "
                                         "nur über die Einstellungen", final=True)
            return
        if cmd == "on" and not bot.get("enabled"):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail="Sprachsteuerung: an", final=True)
            asyncio.create_task(self._bot_apply_command(room, room_name, bot, "on"))
            return
        if not bot.get("enabled"):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="KI-Funker deaktiviert", final=True)
            return
        # Rueckstau-Bremse (2026-09-14): bei vollem Whisper-Rueckstau trafen
        # Transkripte bis zu 22 Minuten verspaetet ein. Robert beantwortete
        # dann laengst Vergangenes, was ueber conversation_window_s das
        # Gespraechsfenster dauerhaft offen hielt -- er redete fast pausenlos
        # (34 Sendungen in 7 Stunden, 17 davon auf ueber 60s alte Sprueche,
        # die aelteste 542s). Sprachsteuerung oben laeuft weiter, damit "aus"
        # auch aus dem Rueckstau noch greift.
        age = time.time() - ts
        max_age = float(bot.get("max_transcript_age_s", 120))
        if age > max_age:
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail=f"Durchsage zu alt ({age:.0f}s, Grenze {max_age:.0f}s -- Rueckstau)",
                                  final=True)
            return
        # Durchsagen, die VOR Roberts letzter Sendung begonnen haben, sind nur
        # noch Kontext: er hat danach schon gesprochen, eine Antwort darauf
        # waere ein Zeitsprung rueckwaerts (Log 15.09 16:48:20 und 16:49:24).
        # Sie bleiben im (jetzt chronologischen) Verlauf, loesen aber nichts aus.
        eigene_starts = [t0 for t0, _t1, _x in self._bot_own_tx.get(room_name, [])]
        if eigene_starts and ts < max(eigene_starts):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail=f"Durchsage stammt von vor der letzten eigenen Sendung "
                                         f"({max(eigene_starts) - ts:.0f}s) -- nur Kontext",
                                  final=True)
            return
        rooms = bot.get("rooms") or []
        if rooms and room_name not in rooms:
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="Raum nicht in Robert-Liste (z.B. Papagei-Testraum)",
                                  final=True)
            return
        now  = time.time()
        last = self._bot_last_reply.get(room_name, 0.0)
        if now - last < float(bot.get("cooldown_s", 20)):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="Cooldown aktiv", final=True)
            return
        in_conv  = (now - last) < float(bot.get("conversation_window_s", 180))
        triggers = [t.lower() for t in bot.get("trigger", []) if t.strip()]
        triggers.append(name.lower())
        ruf          = self._namensruf(low, list(dict.fromkeys(triggers)))
        # Weicher Rueckstau (15.12.): Die Transkription hing am 15.12. 07:35 bis zu 18 s
        # hinterher. Ein Spruch dieses Alters (ab ts) ohne Namen ist als Anschluss
        # oder Zwischenwurf schon vorbei; nur wer beim Namen gerufen wird, bekommt
        # noch eine Antwort. 0 schaltet es ab, Grenze fest: rueckstau_weich_s (40 s).
        weich = float(bot.get("rueckstau_weich_s", 40))
        if weich > 0 and age > weich and not ruf:
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail=f"Rueckstau ({age:.0f}s alt, Grenze {weich:.0f}s) -- ohne Namen keine Antwort",
                                  final=True)
            return
        if self._hotword_liste(low):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="nur Namen/Hotwords aufgezählt (oft Whisper-Erfindung) -- keine Antwort",
                                  final=True)
            return
        if ruf == "angehaengt" and self._angehaengt_als_anschluss(bot, room_name, low, triggers, now - last):
            # 28.10.: "Hoert sich sehr gut an, Robert." 2 s nach seiner Antwort
            # blieb liegen -- ohne den Namen waere es als Anschlussfrage
            # durchgegangen. Weiter wie ohne Namen (Fenster + Kettenbremse).
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail="Name angehängt, aber im Anschlussfenster -- wie Anschlussfrage")
            ruf = None
        if ruf == "angehaengt":
            # Name ohne Frage/Gruss/Inhalt -- auch nicht als Anschlussfrage
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="Name nur angehängt/ohne Frage (Spaßvogel-Schutz)",
                                  final=True)
            return
        if ruf == "kurz":
            sperre = float(bot.get("kurzruf_sperre_s", 600))
            zuletzt = self._kurzruf_zuletzt.get(room_name, 0.0)
            if sperre > 0 and now - zuletzt < sperre:
                self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                      detail=f"Kurzruf-Sperre ({now - zuletzt:.0f}s seit letztem "
                                             f"Kurzruf, Sperre {sperre:.0f}s)", final=True)
                return
            self._kurzruf_zuletzt[room_name] = now
        name_hit     = ruf in ("echt", "kurz")
        if ruf == "erwaehnt":
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "warn",
                                  detail="Name nur erwähnt (Erzählung über jemanden) -- keine Ansprache")
        if name_hit:
            self._anschluss_folge[room_name] = 0
            self._anschluss_offen.pop(room_name, None)
        name_or_call = name_hit or bool(self._BOT_CALL_RE.search(low))
        # Schalter "nur auf Ansprache" (User-Wunsch 2026-09-16): dann meldet
        # sich Robert AUSSCHLIESSLICH, wenn sein Name faellt -- kein
        # selbstaendiges Mitreden im laufenden Gespraech, kein Melden auf
        # allgemeine Anrufe ("ist da wer?", "CQ") und nicht nach langer
        # Funkstille. Zweiter Schalter neben enabled, damit er mithoeren und
        # ansprechbar bleiben kann, ohne von sich aus zu funken.
        if bot.get("only_when_addressed") and not name_hit:
            # Anschlussfrage: Robert hat gerade selbst gesendet, dann ist ein
            # Spruch ohne seinen Namen meist die Antwort DARAUF. Gemessen am
            # 24.09.: von 11 Durchsagen im Gespraech mit ihm trugen nur 4
            # seinen Namen, die anderen 7 (u.a. "Geht deine Suche nicht?")
            # fielen hier raus -- der User musste ihn jedes Mal neu rufen.
            folge_s = float(bot.get("follow_up_window_s", 120))
            if folge_s <= 0 or (now - last) >= folge_s:
                self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                      detail="nur auf Ansprache aktiv -- Name nicht gefallen",
                                      final=True)
                return
            # Kettenbremse (02.10.): jede eigene Sendung oeffnet das Fenster neu,
            # ohne Grenze plaudert er endlos in fremde Gespraeche hinein.
            if self._anschluss_erschoepft(bot, room_name):
                self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                      detail=f"Anschluss-Grenze erreicht ({self._anschluss_folge.get(room_name, 0)} "
                                             f"Antworten ohne Namensruf) -- erst wieder auf Ansprache",
                                      final=True)
                return
            # Gezaehlt wird erst, wenn wirklich gesendet wurde (20.12.): 03:42
            # zaehlten eine blosse Erwaehnung waehrend der laufenden Antwort und
            # ein SKIP mit, nach EINER Antwort war die Grenze erreicht und
            # Gottfrieds "Wer ist denn auf dem ersten Platz?" blieb liegen.
            self._anschluss_offen[room_name] = ts
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail=f"Anschlussfrage ({now - last:.0f}s nach eigener "
                                         f"Sendung, Fenster {folge_s:.0f}s)")
        # Nach laengerer Funkstille ist so gut wie jeder (auch kurze/durch
        # Whisper verhunzte) Spruch praktisch immer ein allgemeiner Anruf
        # ("ist wer da?") -- Vorfilter sonst zu streng (kein Name/Anruf-Muster
        # im -- moeglicherweise falsch erkannten -- Text), Modell bekommt die
        # Nachricht in dem Fall nie zu Gesicht. Gleicher Schwellwert wie der
        # Pausen-Hinweis im Prompt (_bot_build_prompt GAP_NOTE_S), damit beides
        # zusammenpasst: Vorfilter laesst durch, Prompt erklaert warum.
        # Juengster Eintrag VOR diesem -- hist ist jetzt chronologisch sortiert,
        # der neue Eintrag steht also nicht zwingend am Ende (hist[-2] waere falsch).
        prev_ts      = max((t for t, _w, _x in hist if t < ts), default=None)
        silence_s    = (ts - prev_ts) if prev_ts is not None else None
        long_silence = (silence_s is not None
                        and silence_s >= float(bot.get("silence_call_threshold_s", 300)))
        # Kauderwelsch nur beantworten, wenn er NAMENTLICH gerufen wurde oder
        # es ein klar erkennbarer Anruf ist -- nicht wegen "lange Stille, also
        # ist bestimmt jemand gemeint". Das erzeugte die "Ist da wer?"-
        # Antworten auf Rauschfetzen.
        if self._is_gibberish(text) and not name_or_call and not self._sprache_aktiv(room_name):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="Kauderwelsch ohne Namensnennung -- keine Antwort",
                                  final=True)
            return
        if not (in_conv or name_or_call or long_silence):
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "skip",
                                  detail="nicht angesprochen (kein Name/Anruf, kein laufendes Gespräch)",
                                  final=True)
            return
        search_query = ""
        weather_forced = False
        if (bot.get("websearch") or {}).get("enabled"):
            m = self._BOT_SEARCH_RE.search(text)
            if m:
                q = (m.group(1) or m.group(2) or m.group(3)
                     or "").strip(" .,!?;:\"'")
                if len(q) >= 3:
                    search_query = q[:200]
            if not search_query and self._BOT_WEATHER_RE.search(text):
                search_query = "Wetter Lippstadt heute"
                weather_forced = True
            if (not search_query and self._BOT_AKTUELL_RE.search(text)
                    and self._BOT_FRAGE_RE.search(text)):
                q = self._bot_suchtext(text, bot.get("name") or "Robert")
                if len(q) >= 8:
                    search_query = q
                    weather_forced = True   # gleiche Trace-Kennzeichnung
        reason = ("Gespräch läuft" if in_conv else
                 "Wetter/Aktuelles -- Suche erzwungen" if weather_forced else
                 "Websuche erkannt" if search_query else
                 "Name/Anruf erkannt" if name_or_call else
                 "Anruf nach langer Funkstille")
        if len(self._bot_ids()) > 1:
            reason += f" -- {name}"
        self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok", detail=reason)
        asyncio.create_task(self._bot_reply(room, room_name, bot, search_query, trigger_ts=ts,
                                            vorrang=name_hit))

    # Vorwaermen (2026-09-28): Nach laengerer Pause brauchte die erste Modell-
    # Anfrage >2 s statt ~1 s. Box-Log 28.09. 13:39: Prompt-Cache war noch
    # gueltig (nur 52 neue Tokens), die kostete trotzdem 890 ms (17 ms/Token
    # statt ~2) -- die A2000 steht im Leerlauf in P8 mit 210 MHz. Zweiter Fall:
    # fragt zwischendurch Open WebUI/Firma an, ist Roberts Prompt-Cache
    # ueberschrieben (12:26: 2750 Tokens neu = 5 s). Darum schon beim ersten
    # Audiopaket (jemand faengt an zu sprechen, Whisper laeuft erst nach dem
    # Loslassen) eine Anfrage mit Roberts ECHTEM Prompt und num_predict=1:
    # taktet die GPU hoch UND fuellt den Cache mit System+Verlauf, die echte
    # Anfrage rechnet danach nur noch den neuen Spruch. Aus: voice.bot.vorwaermen=false.
    _VORWAERM_PAUSE_S = 30   # nur wenn so lange keine Modell-Anfrage lief

    def _bot_vorwaermen_pruefen(self, room_name: str):
        """Je Audiopaket aufgerufen (~alle 40 ms) -- nur billige Pruefungen."""
        now = time.time()
        self._rx_zuletzt[room_name] = now       # Kanal belegt? (_nachlegen_lauf)
        if now - getattr(self, "_llm_zuletzt", 0.0) < self._VORWAERM_PAUSE_S:
            return
        if getattr(self, "_vorwaerm_laeuft", False):
            return
        bot = self._bot_cfg(raum=room_name)
        if not bot.get("enabled") or not bot.get("vorwaermen", True):
            return
        if (bot.get("provider") or "ollama").strip().lower() != "ollama":
            return
        rooms = bot.get("rooms") or []
        if (rooms and room_name not in rooms) or room_name in self._bot_busy:
            return
        self._vorwaerm_laeuft = True
        self._llm_zuletzt = now     # Drossel greift sofort, nicht erst nach der Anfrage
        # Mit Susi: den vorwaermen, der zuletzt gesprochen hat
        bid = max(self._bot_ids(), key=lambda i: self._bot_zust.get(i, {})
                  .get("last_reply", {}).get(room_name, 0.0))
        tok = self._bot_im(bid)
        rtok = self._raum_setzen(room_name)
        try:
            asyncio.create_task(self._bot_vorwaermen(self._bot_cfg(), room_name))
        finally:
            _BOT_RAUM.reset(rtok)
            _BOT_KONTEXT.reset(tok)

    # ── Statusseite (2026-09-28) ──────────────────────────────────────────
    # Alle Dienste auf einen Blick: Pi (systemd, Docker, HTTP) und GPU-Box
    # (HTTP-Health, systemd + GPU per ssh). Anlass: am 28.09. war Whisper von
    # 09:02 bis 18:04 aus, ohne dass es jemand bemerkte.
    # Welche Dienste auf "Dienste & Geraete" erscheinen, steht in config.json unter
    # "status" (so passt die Seite zu jeder Installation; ohne Eintrag bleibt die
    # jeweilige Liste leer):
    #   pi_units   [[systemd-Dienst, Anzeigename], ...]
    #   pi_docker  [[Container, Anzeigename], ...]
    #   pi_http    [[Anzeigename, URL], ...]
    #   box_http   [[Port, Pfad, Anzeigename], ...]   (auf der GPU-Box)
    #   box_units  [[systemd-Dienst, Anzeigename, Pflicht(true/false)], ...]
    #   box_ssh_user  Benutzer fuer ssh auf die Box (Standard administrator)
    #   box_host   Adresse der Box (sonst aus den URLs von Whisper/XTTS/Modell)
    def _status_cfg(self) -> dict:
        c = self.cfg.get("status") or {}

        def liste(k, n):
            out = []
            for x in c.get(k) or []:
                if isinstance(x, (list, tuple)) and len(x) >= n:
                    out.append(tuple(x[:3] if k == "box_units" else x[:n]))
            return out
        return {"pi_units": liste("pi_units", 2), "pi_docker": liste("pi_docker", 2),
                "pi_http": liste("pi_http", 2), "box_http": [(int(x[0]), x[1], x[2]) for x in liste("box_http", 3)],
                "box_units": [(x[0], x[1], bool(x[2]) if len(x) > 2 else True) for x in liste("box_units", 2)],
                "box_ssh_user": str(c.get("box_ssh_user") or "administrator"),
                "box_host": str(c.get("box_host") or "").strip()}

    def _status_box_host(self) -> str:
        """Adresse der GPU-Box; "" wenn keine eingestellt ist (dann entfallen die Box-Zeilen)."""
        from urllib.parse import urlparse
        h = self._status_cfg()["box_host"]
        if h:
            return h
        v = self.cfg.get("voice", {})
        for u in (v.get("xtts_url"), (v.get("bot") or {}).get("ollama_url"),
                  (self.cfg.get("whisper") or {}).get("remote_url")):
            h = urlparse(u or "").hostname
            if h and h not in ("127.0.0.1", "localhost"):
                return h
        return ""

    @staticmethod
    async def _status_cmd(*cmd, timeout: float = 6.0) -> tuple[int, str]:
        try:
            p = await asyncio.create_subprocess_exec(
                *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
            out, _ = await asyncio.wait_for(p.communicate(), timeout)
            return p.returncode, out.decode(errors="replace").strip()
        except asyncio.TimeoutError:
            try:
                p.kill()
            except Exception:
                pass
            return -1, "Zeitüberschreitung"
        except Exception as e:
            return -1, str(e)

    # Katalog der GPU-Box-Dienste fuer den Admin-Reiter "GPU-Box" (Stand gpubox/README.md):
    # (Port, Gesundheitspfad, Name, wofuer, Config-Schluessel (Punktpfad), URL-Endung, Datei im Repo, Start auf der Box)
    _GPUBOX_KATALOG = [
        (9001, "/health", "Whisper", "Transkription der Funksprüche", "whisper.remote_url", "/transcribe",
         "whisper_server.py", "systemd whisper-api"),
        (9002, "/health", "XTTS", "Sprachausgabe in geklonter Stimme", "voice.xtts_url", "/tts",
         "voice_server.py", "systemd voice-api"),
        (9003, "/health", "Piper", "Ersatzstimme der Sprachausgabe", "voice.piper_url", "/tts",
         "piper_server.py", "systemd piper-api"),
        (9005, "/health", "ECAPA", "Sprecher-Erkennung", "voice.speaker_id.server_url", "/embed",
         "ecapa_server.py", "Cron-Watchdog ecapa_watchdog.sh"),
        (9007, "/health", "Rauschfilter", "Anhörfassung im Archiv", "voice.archive_denoise.url", "/denoise",
         "denoise_server.py", "Cron @reboot"),
        (11439, "/api/ps", "Sprachmodell", "KI-Funker-Nebenaufgaben, Ausweich (Ollama-kompatibel)", "voice.bot.ollama_url", "",
         "llama_bridge.py", "systemd llama-buv + llama-bridge"),
    ]

    def _gpubox_daten(self) -> dict:
        def hole(pfad):
            d = self.cfg
            for k in pfad.split("."):
                d = d.get(k) if isinstance(d, dict) else None
            return (d or "") if isinstance(d, str) else ""
        sc = self._status_cfg()
        dienste = []
        for port, hp, name, wofuer, schl, endung, datei, start in self._GPUBOX_KATALOG:
            dienste.append({"port": port, "pfad": hp, "name": name, "wofuer": wofuer, "schluessel": schl,
                            "url": hole(schl), "endung": endung, "datei": "gpubox/" + datei, "start": start,
                            "in_liste": any(x[0] == port for x in sc["box_http"])})
        return {"host": self._status_box_host(), "host_fest": sc["box_host"], "ssh_user": sc["box_ssh_user"],
                "dienste": dienste}

    async def handle_admin_gpubox(self, request):
        """GET: Katalog + eingetragene Adressen. POST {pruefen: port} | {host, ssh_user} |
        {liste_uebernehmen: true} (Box-Ports/-Dienste in "status" eintragen)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
                assert isinstance(body, dict)
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            if body.get("pruefen"):
                eintrag = next((x for x in self._gpubox_daten()["dienste"] if x["port"] == int(body["pruefen"])), None)
                if not eintrag:
                    return web.json_response({"error": "unbekannter Dienst"}, status=400)
                if not eintrag["url"]:
                    return web.json_response({"ok": False, "text": "keine Adresse eingetragen"})
                from urllib.parse import urlparse
                u = urlparse(eintrag["url"])
                ok, dt, b = await self._status_http(f"{u.scheme}://{u.netloc}{eintrag['pfad']}")
                return web.json_response({"ok": ok, "text": (f"antwortet in {dt * 1000:.0f} ms" if ok else str(b))})
            if "host" in body or "ssh_user" in body:
                host = str(body.get("host") or "").strip()[:200]
                user = str(body.get("ssh_user") or "").strip()[:60]
                if host and not re.fullmatch(r"[A-Za-z0-9_.:\-]+", host) or user and not re.fullmatch(r"[A-Za-z0-9_.\-]+", user):
                    return web.json_response({"error": "ungültige Zeichen"}, status=400)

                def aendern(c: dict) -> None:
                    st = c.setdefault("status", {})
                    st["box_host"] = host
                    if user:
                        st["box_ssh_user"] = user
            elif body.get("liste_uebernehmen"):
                d = self._gpubox_daten()
                neu = [[x["port"], x["pfad"], x["name"]] for x in d["dienste"] if x["url"]]

                def aendern(c: dict) -> None:
                    c.setdefault("status", {})["box_http"] = neu
            else:
                return web.json_response({"error": "nichts zu tun"}, status=400)
            aendern(self.cfg)
            fehler = self._cfg_ganz_auf_platte(aendern)
            if fehler:
                return web.json_response({"error": fehler}, status=500)
            log.info("GPU-Box: Einstellungen geändert (%s)", ", ".join(k for k in body))
        return web.json_response(self._gpubox_daten())

    async def _status_http(self, url: str, timeout: float = 4.0) -> tuple[bool, float, dict | str]:
        t0 = time.time()
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as sess:
                async with sess.get(url) as resp:
                    body = await resp.text()
                    dt = time.time() - t0
                    try:
                        body = json.loads(body)
                    except ValueError:
                        body = body[:120]
                    return resp.status == 200, dt, body
        except Exception as e:
            return False, time.time() - t0, (str(e) or type(e).__name__)[:120]

    def _gemini_status(self, bot: dict) -> dict | None:
        """Fuer die Statusseite: abgekuendigte Modelle (404, letzte 6 h) und ob
        der Chat zuletzt auf ein Ausweichmodell ausweichen musste."""
        if not (bot.get("gemini_api_key") or "").strip():
            return None
        jetzt = time.time()
        tot = sorted(n for n, t in self._gemini_tot.items() if jetzt - t < self._GEMINI_TOT_S)
        aw = self._gemini_ausweich
        return {"modell": bot.get("gemini_model") or "gemini-flash-lite-latest",
                "aktiv": (bot.get("provider") or "ollama").strip().lower() == "gemini",
                "tot": tot,
                "ausweich": ({"ts": aw[0], "gewuenscht": aw[1], "genutzt": aw[2]}
                             if aw and jetzt - aw[0] < self._GEMINI_TOT_S else None)}

    async def handle_admin_dienste(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        box = self._status_box_host()
        sc = self._status_cfg()

        async def pi_units():
            if not sc["pi_units"]:
                return []
            rc, out = await self._status_cmd(
                "systemctl", "is-active", *[u for u, _ in sc["pi_units"]])
            zust = out.splitlines()
            return [{"name": n, "id": u, "status": "ok" if z == "active" else "fehler",
                     "detail": z}
                    for (u, n), z in zip(sc["pi_units"], zust + ["?"] * 9)]

        async def pi_docker():
            erg = []
            if not sc["pi_docker"]:
                return erg
            rc, out = await self._status_cmd(
                "docker", "inspect", "-f",
                "{{.Name}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}|{{.State.StartedAt}}",
                *[c for c, _ in sc["pi_docker"]])
            info = {}
            for z in out.splitlines():
                t = z.split("|")
                if len(t) == 4:
                    info[t[0].lstrip("/")] = t
            for c, n in sc["pi_docker"]:
                t = info.get(c)
                if not t:
                    erg.append({"name": n, "id": c, "status": "fehler", "detail": "nicht gefunden"})
                    continue
                ok = t[1] == "running" and t[2] in ("", "healthy")
                erg.append({"name": n, "id": c, "status": "ok" if ok else "fehler",
                            "detail": t[1] + (f", {t[2]}" if t[2] else ""),
                            "seit": t[3][:19]})
            return erg

        async def pi_http():
            erg = []
            for name, url in sc["pi_http"]:
                ok, dt, body = await self._status_http(url)
                erg.append({"name": name, "id": url, "status": "ok" if ok else "fehler",
                            "ms": round(dt * 1000), "detail": "" if ok else str(body)})
            return erg

        async def box_http():
            async def eins(port, pfad, name):
                ok, dt, body = await self._status_http(f"http://{box}:{port}{pfad}")
                e = {"name": name, "id": f"{box}:{port}", "status": "ok" if ok else "fehler",
                     "ms": round(dt * 1000)}
                if ok and isinstance(body, dict):
                    if port == 11439:
                        m = (body.get("models") or [])
                        if m:
                            e["detail"] = (f"{m[0].get('name')}, Kontext "
                                           f"{m[0].get('context_length') or '?'}")
                        else:
                            e["status"], e["detail"] = "warn", "kein Modell geladen"
                    else:
                        e["detail"] = ", ".join(str(body[k]) for k in ("model", "engine", "device")
                                                if body.get(k))
                elif not ok:
                    e["detail"] = str(body)
                return e
            if not box:
                return []
            return list(await asyncio.gather(*[eins(*x) for x in sc["box_http"]]))

        async def box_ssh():
            if not box or not sc["box_units"]:
                return {"units": [], "gpus": [], "ram": None}
            units = " ".join(u for u, _, _ in sc["box_units"])
            rc, out = await self._status_cmd(
                "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=3",
                f"{sc['box_ssh_user']}@{box}",
                f"systemctl is-active {units}; echo ===; "
                "nvidia-smi --query-gpu=index,name,memory.used,memory.total,temperature.gpu,pstate,utilization.gpu "
                "--format=csv,noheader,nounits; echo ===; free -m | awk '/^Mem:/{print $2, $7}'; "
                "echo ===; cat /proc/loadavg",
                timeout=8.0)
            teile = out.split("===")
            if rc == -1 or len(teile) < 4:
                return {"units": [{"name": n, "id": u, "status": "fehler",
                                   "detail": "ssh nicht möglich: " + out[:80]}
                                  for u, n, _ in sc["box_units"]], "gpus": [], "ram": None}
            zust = teile[0].split()
            units = []
            for (u, n, pflicht), z in zip(sc["box_units"], zust + ["?"] * 9):
                st = "ok" if z == "active" else ("fehler" if pflicht else "aus")
                units.append({"name": n, "id": u, "status": st, "detail": z})
            gpus = []
            for z in teile[1].strip().splitlines():
                t = [x.strip() for x in z.split(",")]
                if len(t) >= 7:
                    try:
                        gpus.append({"index": int(t[0]), "name": t[1], "mem_used": int(t[2]),
                                     "mem_total": int(t[3]), "temp": int(t[4]),
                                     "pstate": t[5], "util": int(t[6])})
                    except ValueError:
                        pass
            ram = None
            r = teile[2].split()
            if len(r) == 2:
                ram = {"total": int(r[0]), "available": int(r[1])}
            return {"units": units, "gpus": gpus, "ram": ram,
                    "load": teile[3].split()[:3]}

        def robert():
            bot = self._bot_cfg()
            letzte = None
            try:
                with open(self._bot_protokoll_pfad, "rb") as f:
                    f.seek(0, 2)
                    f.seek(max(0, f.tell() - 4000))
                    z = f.read().decode(errors="replace").strip().splitlines()[-1]
                e = json.loads(z)
                letzte = {"ts": e.get("ts"), "room": e.get("room"), "text": e.get("text")}
            except Exception:
                pass
            wav_dir = Path((getattr(self, "_transcription_cfg", {}) or {}).get(
                "wav_dir", "/opt/FRN/recordings"))
            try:
                wartend = sum(1 for _ in wav_dir.glob("*.meta"))
            except OSError:
                wartend = None
            llm = getattr(self, "_llm_letzte", None)
            voice_ = self.cfg.get("voice", {})
            aus_in = {(voice_.get("bot", {}).get("name") or "Robert"): self._aus_in_raeumen(voice_.get("bot"))}
            for b in voice_.get("bots_weitere") or []:
                if isinstance(b, dict) and b.get("id"):
                    aus_in[b.get("name") or b["id"]] = self._aus_in_raeumen(b)
            return {"enabled": bool(bot.get("enabled")), "rooms": bot.get("rooms") or [],
                    "aus_in": {k: v for k, v in aus_in.items() if v},
                    "tts": (self.cfg.get("voice", {}).get("tts_engine") or ""),
                    "xtts_speaker": self.cfg.get("voice", {}).get("xtts_speaker") or "",
                    "vorwaermen": bool(bot.get("vorwaermen", True)),
                    "gemini": self._gemini_status(bot),
                    "letzte_antwort": letzte, "warteschlange": wartend,
                    "llm_letzte": {"ts": llm[0], "s": round(llm[1], 2)} if llm else None,
                    "ausweich": ({"modell": " → ".join(f"{n} {m}" for n, m, _f in
                                                       (self._ausweich_stufen(bot) if not self._kette_stufen(bot) else
                                                        [(x["name"], x["modell"], None) for x in self._kette_stufen(bot)[1:]])),
                                  "nach_s": float((self._kette_stufen(bot) or [{"nach_s": bot.get("ausweich_nach_s", 20)}])[0]["nach_s"] or 0),
                                  "letzt": ({"ts": self._ausweich_letzt[0], "grund": self._ausweich_letzt[1],
                                             "s": self._ausweich_letzt[2], "ok": self._ausweich_letzt[3]}
                                            if self._ausweich_letzt else None)}
                                 if (len(self._kette_stufen(bot)) > 1 if self._kette_stufen(bot) else self._ausweich_stufen(bot)) else None),
                    "frn_raeume": [{"name": r.name, "verbunden": bool(getattr(r, "_connected", False))}
                                   for r in self.rooms.values()]}

        pu, pd, ph, bh, bs = await asyncio.gather(pi_units(), pi_docker(), pi_http(),
                                                  box_http(), box_ssh())
        return web.json_response({
            "zeit": time.time(), "box": box,
            "pi": {"units": [{"name": "TX-Server (diese Seite)", "id": "frn-tx-server",
                              "status": "ok", "detail": "active"}] + pu,
                   "docker": pd, "http": ph},
            "box_http": bh, "box_ssh": bs, "robert": robert()})

    async def handle_status_page(self, request):
        html_path = Path(__file__).parent / "status_page.html"
        if html_path.exists():
            return self._seite(html_path)
        return web.Response(text="Status page not found.", content_type="text/html")

    async def handle_intern_sprechbeginn(self, request):
        """POST {room} von frn_stream.py beim Beginn einer Durchsage. Die
        Eickelborn-Raeume haelt der TX-Server nur bei Bedarf verbunden --
        mithoeren tun die frn-stream-Dienste, darum kommt der Ausloeser von
        dort (am 28.09. griff on_rx_audio allein deshalb nie). Nur localhost."""
        if request.remote not in ("127.0.0.1", "::1"):
            return web.json_response({"error": "forbidden"}, status=403)
        try:
            daten = await request.json()
            room = str(daten.get("room") or "")
            beginn = float(daten.get("beginn") or 0.0) or time.time()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        if room and daten.get("puls"):
            # Nur Lebenszeichen "laeuft noch" -- kein Vorwaermen, kein
            # _rx_zuletzt (das traf sonst auch das Echo der Bots selbst).
            # Meldungen koennen sich ueberholen: eine verspaetete der VORIGEN
            # Durchsage darf die laufende nicht verdraengen.
            if beginn > self._rx_ende.get(room, 0.0) and beginn >= self._rx_offen.get(room, 0.0):
                self._rx_offen_setzen(room, beginn)
                self._rx_puls[room] = time.time()
            return web.json_response({"ok": True})
        if room:
            # Meldungen laufen in eigenen Threads und koennen sich ueberholen:
            # ein Beginn, dessen Ende schon da ist, oeffnet nichts mehr.
            if beginn > self._rx_ende.get(room, 0.0) and beginn >= self._rx_offen.get(room, 0.0):
                self._rx_offen_setzen(room, beginn)
                self._rx_puls[room] = time.time()   # frn_stream wiederholt die Meldung alle 2 s
            self._bot_vorwaermen_pruefen(room)
        return web.json_response({"ok": True})

    def _rx_offen_setzen(self, room: str, beginn: float):
        """Neuer Beginn vor dem Ende des Vorgaengers (schneller Wechsel, Meldungen
        ueberholen sich): dessen spaetes Ende passt nicht mehr, also jetzt eintragen."""
        alt = self._rx_offen.get(room)
        if alt is not None and beginn > alt:
            # Ohne Lebenszeichen hoert die Durchsage kurz nach dem letzten Puls auf
            ende = min(beginn, self._rx_puls.get(room, alt) + 2.0)
            self._rx_durchsagen.setdefault(room, []).append((alt, ende))
        self._rx_offen[room] = beginn

    def _rx_durchsage_streichen(self, room: str, ts: float):
        liste = self._rx_durchsagen.get(room)
        if liste:
            liste[:] = [d for d in liste if abs(d[0] - ts) >= 1.5]

    async def handle_intern_sprechende(self, request):
        """POST {room, ende} von frn_stream.py, wenn eine Durchsage zu Ende
        ist (ende = letztes Tonpaket). Gegenstueck zu sprechbeginn -- erst
        damit sieht _nachlegen_lauf, wie lange dort gesprochen wurde."""
        if request.remote not in ("127.0.0.1", "::1"):
            return web.json_response({"error": "forbidden"}, status=403)
        try:
            daten = await request.json()
            room = str(daten.get("room") or "")
            ende = float(daten.get("ende") or 0.0)
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        if room:
            ende = min(ende, time.time()) if ende > 0 else time.time()
            # Nur die eigene Durchsage schliessen, nicht die des naechsten
            # Sprechers, falls dessen Beginn-Meldung schneller war.
            if self._rx_offen.get(room, ende + 1) <= ende:
                liste = self._rx_durchsagen.setdefault(room, [])
                liste.append((self._rx_offen.pop(room), ende))
                liste[:] = [d for d in liste if d[1] > ende - 300]
            self._rx_ende[room] = max(self._rx_ende.get(room, 0.0), ende)
            self._rx_zuletzt[room] = max(self._rx_zuletzt.get(room, 0.0), ende)
        return web.json_response({"ok": True})

    async def _bot_vorwaermen(self, bot: dict, room_name: str):
        t0 = time.time()
        try:
            hist = list(self._room_hist.get(room_name, []))
            system, messages = self._bot_build_prompt(bot, hist, "", anker_key=room_name)
            if not messages:
                return
            await self._llm_ollama(dict(bot, ollama_num_predict=1), system, messages)
            log.info("[%s] KI-Funker vorgewärmt: %.1fs", room_name, time.time() - t0)
        except Exception as e:
            log.debug("[%s] Vorwärmen fehlgeschlagen: %s", room_name, e)
        finally:
            self._vorwaerm_laeuft = False

    # Nachlegen (2026-10-14, User-Wunsch): Robert und Susi wohnen zusammen.
    # Erwaehnt der eine den anderen, geht es im Funkspruch um den anderen oder
    # waren beide gemeint ("euch"), darf der andere danach EINMAL kurz
    # nachlegen -- nie als Kette (nachlegen=True loest nichts weiter aus),
    # hoechstens alle nachlegen_abstand_s je Raum und nur, wenn kein anderer
    # inzwischen spricht. Das Modell darf mit SKIP verzichten.
    _NACHLEGEN_EUCH_RE = re.compile(r"\b(euch|ihr\s+(beide|beiden|zwei)|alle\s+beide)\b", re.IGNORECASE)
    _NACHLEGEN_PAUSE_S = 2.5

    def _nachlegen_pruefen(self, room, room_name: str, gehoert: str, antwort: str, t1: float,
                           schwieg: bool = False):
        if len(self._bot_ids()) < 2:
            return
        basis = self.cfg.get("voice", {}).get("bot", {})
        if not basis.get("nachlegen", True):
            return
        if time.time() - self._nachlegen_zuletzt.get(room_name, 0.0) < float(
                basis.get("nachlegen_abstand_s", 180)):
            return
        ich = _BOT_KONTEXT.get()
        von = self._bot_cfg().get("name") or "Robert"
        euch = bool(self._NACHLEGEN_EUCH_RE.search(gehoert or ""))
        for bid in self._bot_ids():
            if bid == ich:
                continue
            tok = self._bot_im(bid)
            try:
                b = self._bot_cfg()
                rooms = b.get("rooms") or []
                if not b.get("enabled") or (rooms and room_name not in rooms):
                    continue
                woerter = {t.lower() for t in b.get("trigger", []) if t.strip()}
                woerter.add((b.get("name") or "Robert").lower())
                muster = r"\b(" + "|".join(map(re.escape, sorted(woerter))) + r")\b"
                if re.search(muster, (antwort or "").lower()):
                    zusatz = f"{von} hat dich eben erwähnt."
                elif re.search(muster, (gehoert or "").lower()):
                    zusatz = (f"Eben wurdest du erwähnt, {von} hat dazu nicht geantwortet."
                              if schwieg else f"Eben ging es um dich, geantwortet hat {von}.")
                elif euch:
                    zusatz = f"Eben wart ihr beide gemeint, {von} hat schon geantwortet."
                else:
                    continue
            finally:
                _BOT_KONTEXT.reset(tok)
            zusatz += (" Wenn du etwas Eigenes dazu hast, leg einmal kurz nach; "
                       "sonst antworte mit SKIP.")
            vorher = self._nachlegen_zuletzt.get(room_name, 0.0)
            stempel = time.time()
            self._nachlegen_zuletzt[room_name] = stempel
            log.info("[%s] KI-Funker: Nachlegen geplant (%s nach %s)", room_name, bid, von)
            asyncio.create_task(self._nachlegen_lauf(room, room_name, bid, zusatz, t1,
                                                     vorher, stempel))
            return

    # Duett (30.11.): Wird im Spruch auch der andere Bot erwaehnt, schreibt EIN
    # Modellaufruf beide Rollen. Der gerufene Bot sendet seinen Teil wie gewohnt,
    # der andere legt seinen fertigen Text ueber den Nachlege-Lauf nach (wartet
    # auf freien Kanal, bricht ab, wenn inzwischen jemand sprach).
    def _duett_partner(self, room_name: str, gehoert: str):
        """(bid, Name, Persona) des anderen Bots, wenn er im Spruch gemeint ist."""
        basis = self.cfg.get("voice", {}).get("bot", {})
        if not basis.get("duett", True) or not basis.get("nachlegen", True):
            return None
        if len(self._bot_ids()) < 2 or not (gehoert or "").strip():
            return None
        if time.time() - self._nachlegen_zuletzt.get(room_name, 0.0) < float(
                basis.get("nachlegen_abstand_s", 180)):
            return None
        ich = _BOT_KONTEXT.get()
        euch = bool(self._NACHLEGEN_EUCH_RE.search(gehoert))
        for bid in self._bot_ids():
            if bid == ich:
                continue
            tok = self._bot_im(bid)
            try:
                b = self._bot_cfg()
                rooms = b.get("rooms") or []
                if not b.get("enabled") or (rooms and room_name not in rooms):
                    continue
                name = b.get("name") or "Robert"
                woerter = {t.lower() for t in b.get("trigger", []) if t.strip()}
                woerter.add(name.lower())
                muster = r"\b(" + "|".join(map(re.escape, sorted(woerter))) + r")\b"
                if euch or re.search(muster, gehoert.lower()):
                    return bid, name, (b.get("persona") or "").strip()
            finally:
                _BOT_KONTEXT.reset(tok)
        return None

    async def _duett_aufruf(self, bot: dict, hist: list, partner: tuple, search_query: str,
                            room_name: str, heard_ts, zusatz: str):
        """Ein Modellaufruf fuer beide Rollen -> (Text von mir, Text des Partners)
        oder None (Fehler/leer: dann laeuft der normale Einzelaufruf)."""
        _bid, pname, ppersona = partner
        ich = bot.get("name") or "Robert"
        marke = f"<<{pname.upper()}>>"
        # Wer gemeint ist, entscheidet der Code, nicht das Modell (Test 30.11.:
        # alle Modelle liessen Robert antworten, obwohl nur Susi gerufen war)
        _g = next((x for t, w, x in reversed(hist) if not str(w).endswith(" (du)")), "")
        _low = (_g or "").lower()
        _ich_gerufen = bool(re.search(rf"\b{re.escape(ich.lower())}\b", _low)) or any(
            re.search(rf"\b{re.escape(t.lower())}\b", _low)
            for t in (bot.get("trigger") or []) if t.strip())
        _p_gerufen = bool(re.search(rf"\b{re.escape(pname.lower())}\b", _low))
        if _p_gerufen and not _ich_gerufen:
            wer = (f"Gerufen wurde nur {pname}, nicht du: schreibe SKIP, dann {marke} und den "
                   f"Text von {pname}.")
        elif _ich_gerufen and not _p_gerufen:
            wer = f"Gerufen wurdest du, {pname} wird nur erwähnt: {pname} spricht nur bei eigenem Beitrag."
        else:
            wer = f"Ihr beide seid gemeint."
        z = (f"Gemeinsame Antwort für dich ({ich}) und {pname}, die ebenfalls auf dem Kanal funkt. "
             f"Persona von {pname}: {ppersona} "
             f"Schreibe zuerst nur deinen eigenen gesprochenen Text. Hat {pname} etwas Eigenes "
             f"beizutragen, folgt danach eine Zeile {marke} und darunter der Text von {pname}. "
             f"{pname} geht auf deine Antwort ein, ohne sie zu wiederholen. Hat {pname} nichts "
             f"zu sagen, lass den Teil weg. Sollst du selbst schweigen, {pname} aber sprechen, "
             f"schreibe SKIP, dann {marke} und den Text. Sind beide nicht gemeint: nur SKIP. "
             f"{wer} Sprich nie für {pname} mit. Erfinde nichts, auch kein Wetter, das nicht "
             f"in den Quellen steht. Gib keine Erklärung und keine Vorrede aus, nur die "
             f"gesprochenen Texte, jeder Teil kurz, ohne Namen davor, ohne Regieanweisungen.")
        _ans, raw = await self._bot_ollama(
            bot, hist, with_raw=True, search_query=search_query, room_name=room_name,
            trace_ts=heard_ts, zusatz=((zusatz + "\n") if zusatz else "") + z)
        if not raw:
            return None
        roh = re.sub(r"<think>.*?</think>", "", raw, flags=re.S).strip().strip('"')
        roh = re.sub(r"<think>.*", "", roh, flags=re.S | re.IGNORECASE).strip()
        teile = re.split(rf"<<\s*{re.escape(pname)}\s*>>", roh, maxsplit=1, flags=re.IGNORECASE)

        def sauber(t: str, name: str) -> str:
            t = re.sub(r"^\[?\d{1,2}:\d{2}\]\s*", "", t.strip().strip('"')).strip()
            t = re.sub(rf"^(?:{re.escape(name)}|Funker)(?:\s*\(du\))?\s*:\s*", "", t,
                       flags=re.IGNORECASE).strip()
            # Vorrede ("Ich antworte als Robert. ... Robert: Moin"): nach dem letzten "Name:" weiter
            m = list(re.finditer(rf"(?:^|\s){re.escape(name)}\s*:\s+", t))
            if m:
                t = t[m[-1].end():].strip()
            t = self._EMOJI_RE.sub("", t).replace("*", "")
            t = re.sub(r"\s{2,}", " ", t).strip()
            return "" if (not t or _ist_skip(t)) else t

        mein = sauber(teile[0], ich)
        ihr = sauber(teile[1], pname) if len(teile) > 1 else ""
        if _p_gerufen and not _ich_gerufen:
            mein = ""       # nicht gerufen: schweigt, auch wenn das Modell antwortet
        return mein, ihr

    def _duett_planen(self, room, room_name: str, bid: str, text: str, t1: float):
        vorher = self._nachlegen_zuletzt.get(room_name, 0.0)
        stempel = time.time()
        self._nachlegen_zuletzt[room_name] = stempel
        log.info("[%s] KI-Funker: Duett, %s legt nach: %.80s", room_name, bid or "robert", text)
        asyncio.create_task(self._nachlegen_lauf(room, room_name, bid, "", t1, vorher, stempel,
                                                 fertig=text))

    # Nach Roberts Durchgaengen drueckt auf CH74 regelmaessig ~1.3 s spaeter ein
    # Client fuer ~1.9 s ohne Sprache (Rauschschwanz des Repeaters?). Daran
    # scheiterten 3 von 4 Nachlegen (16.10.). Daher: Stille abwarten und nur
    # abbrechen, wenn laenger gesendet wurde, als so ein Schwanz dauert.
    _NACHLEGEN_STILLE_S = 1.5
    _NACHLEGEN_MAX_WARTE_S = 20.0
    _NACHLEGEN_SPRACHE_S = 5.0
    # Ein kurzes Signal kann auch eine knappe Antwort sein ("Ja danke, Robert").
    # Deren Transkript kommt erst nach Stille-Ende + Whisper -- so lange warten.
    _NACHLEGEN_TRANSKRIPT_S = 6.0

    def _rx_letztes(self, room_name: str, jetzt: float, tx_raum: str = "") -> float:
        """Letztes empfangenes Audio. Raeume, die nur frn_stream mithoert,
        melden Beginn und Ende der Durchsage statt jedes Pakets -- dazwischen
        gilt der Kanal als belegt. Ohne Lebenszeichen (frn_stream meldet alle
        2 s) gilt sie nach 5 s als beendet -- eine verlorene Ende-Meldung
        sperrte sonst 5 Minuten.

        frn_stream hoert auch die Bots selbst. Mit tx_raum zaehlt eine
        Durchsage, die waehrend einer eigenen Bot-Sendung begann, nur dann,
        wenn danach noch Lebenszeichen kommen: dann hat jemand direkt
        angeschlossen und frn_stream beides in einer Aufnahme (2026-10-19
        Review-Fund -- "Beginn vor t1" uebersah genau diesen Menschen)."""
        beginn = self._rx_offen.get(room_name)
        puls = self._rx_puls.get(room_name, beginn or 0.0)
        if beginn is not None and jetzt - puls < 5.0:
            echo_ende = self._bot_echo_ende(tx_raum, beginn) if tx_raum else None
            if echo_ende is None or puls > echo_ende + 1.0:
                return jetzt
        return self._rx_zuletzt.get(room_name, 0.0)

    # Ueberholte Antworten (30.10.): gehoert->gesendet dauert auf vollem Kanal
    # 30 s, Robert antwortete dann auf Sprueche, ueber die schon drei andere
    # hinweg waren ("Alles im grünen Bereich, Gottfried!"). Wer ihn direkt
    # gerufen hat, bekommt die Antwort trotzdem -- darauf wartet er.
    def _antwort_ueberholt(self, room_name: str, heard_ts: float) -> bool:
        durchsagen = list(self._rx_durchsagen.get(room_name, []))
        offen = self._rx_offen.get(room_name)
        if offen is not None:
            # Bis zum letzten Lebenszeichen, nicht bis jetzt: das Ende kommt erst
            # nach 1 s Stille und kann ganz verloren gehen -- sonst wuerde aus
            # einem Rauschschwanz von 2 s "Sprache".
            durchsagen.append((offen, self._rx_puls.get(room_name, offen)))
        hist = self._room_hist.get(room_name, [])
        wer = next((w for t, w, _x in hist if abs(t - heard_ts) < 0.5), "")

        def zaehlt(b, e):
            if b <= heard_ts + 1.0 or e - b < self._NACHLEGEN_SPRACHE_S:
                return False
            if any(s - 0.5 <= b <= (x or time.time())
                   for s, x in self._tx_fenster.get(room_name, [])):
                return False    # eigenes Echo
            # Schon erkannt und derselbe Sprecher: ein Nachsatz, nicht "jemand anderes"
            return not (wer and wer != "Funker"
                        and any(w == wer and abs(t - b) < 1.5 for t, w, _x in hist))
        return any(zaehlt(b, e) for b, e in durchsagen)

    def _bot_echo_ende(self, room_name: str, beginn: float) -> float | None:
        """Ende der eigenen Bot-Sendung, waehrend der eine Durchsage begann
        (= deren Echo), sonst None."""
        for t0, t1, _x in self._bot_own_tx.get(room_name, []):
            if t0 - 1.0 <= beginn <= t1 + 0.5:
                return t1
        return None

    async def _nachlegen_lauf(self, room, room_name: str, bid: str, zusatz: str, t1: float,
                              vorher: float = 0.0, stempel: float = 0.0, fertig: str = ""):
        _BOT_KONTEXT.set(bid)       # gilt nur fuer diesen Task
        _BOT_RAUM.set(room_name)

        def jemand_sprach():
            return any(t > t1 and not w.endswith(" (du)")
                       for t, w, _x in self._room_hist.get(room_name, []))

        start = davor = time.time()
        belegt = 0.0
        abbruch = ""
        while True:
            await asyncio.sleep(0.1)
            jetzt = time.time()
            if jetzt - self._rx_letztes(room.name, jetzt, room_name) < 0.2:
                belegt += jetzt - davor     # echte Zeit, die Schleife kann nachhinken
            davor = jetzt
            if (jetzt - start >= self._NACHLEGEN_PAUSE_S
                    and jetzt - self._rx_letztes(room.name, jetzt, room_name) >= self._NACHLEGEN_STILLE_S):
                break
            if jetzt - start > self._NACHLEGEN_MAX_WARTE_S:
                abbruch = f"keine Stille in {self._NACHLEGEN_MAX_WARTE_S:.0f}s"
                break
        if not abbruch and belegt > self._NACHLEGEN_SPRACHE_S:
            abbruch = f"Kanal {belegt:.1f}s belegt"
        if not abbruch and belegt:
            # Rauschschwanz oder kurze Antwort? Auf ein Transkript warten.
            bis = time.time() + self._NACHLEGEN_TRANSKRIPT_S
            while time.time() < bis and not jemand_sprach():
                await asyncio.sleep(0.2)
            jetzt = time.time()
            if not jemand_sprach() and jetzt - self._rx_letztes(room.name, jetzt, room_name) < self._NACHLEGEN_STILLE_S:
                abbruch = "Kanal wieder belegt"
        if not abbruch and jemand_sprach():
            abbruch = "inzwischen hat jemand gesprochen"
        if not abbruch:
            if belegt:
                log.info("[%s] Nachlegen: kurzes Signal (%.1fs) abgewartet", room_name, belegt)
            gesendet = self._bot_last_reply.get(room_name, 0.0)
            await self._bot_reply(room, room_name, self._bot_cfg(), trigger_ts=t1,
                                  zusatz=zusatz, nachlegen=True, fertig=fertig)
            if self._bot_last_reply.get(room_name, 0.0) != gesendet:
                return
            abbruch = "nichts gesendet (SKIP, belegt oder Fehler)"
        # Abstand nicht verbrauchen, wenn gar nicht nachgelegt wurde -- aber nur
        # den eigenen Stempel zuruecknehmen, nie einen neueren.
        if self._nachlegen_zuletzt.get(room_name) == stempel:
            self._nachlegen_zuletzt[room_name] = vorher
        log.info("[%s] Nachlegen abgebrochen -- %s", room_name, abbruch)

    @staticmethod
    def _eigene_vor_ruf(hist: list, trigger_ts: float | None, own_tag: str) -> tuple[list, int]:
        """Endet der Verlauf mit eigenen Antworten, die NACH dem Ausloeser
        liegen, kommen sie direkt vor den Ausloeser (Kopie, Raumverlauf bleibt
        unveraendert). Gibt (Verlauf, Anzahl verschobener Eintraege) zurueck."""
        if (trigger_ts is None or not hist or hist[-1][1] != own_tag
                or not any(abs(t - trigger_ts) < 0.5 and w != own_tag for t, w, _x in hist)):
            return hist, 0
        spaeter = [e for e in hist if e[1] == own_tag and e[0] > trigger_ts + 0.5]
        rest = [e for e in hist if not (e[1] == own_tag and e[0] > trigger_ts + 0.5)]
        n = len(spaeter)
        for i, (_t, _w, x) in enumerate(spaeter):
            bisect.insort(rest, (trigger_ts - 0.01 * (n - i), own_tag, x), key=lambda e: e[0])
        return rest, n

    _NACHFRAGE_RE = re.compile(r"\b(?:du|dir|dich|dein\w*|weißt|weisst|kannst|hast|bist)\b|\?\s*$|"
                               r"\bich\s+hatte?\s+(?:dich\s+)?gefragt\b", re.I)
    _NACHFRAGE_S = 150

    def _direkte_nachfrage(self, hist: list, trigger_ts: float | None, bot: dict) -> bool:
        """Spruch folgt direkt (ohne anderen Sprecher dazwischen) auf eine eigene
        Antwort dieses Bots, ist eine Frage oder spricht ihn mit du an und nennt
        keinen anderen bekannten Namen."""
        if trigger_ts is None:
            return False
        i = next((k for k, (t, w, _x) in enumerate(hist)
                  if abs(t - trigger_ts) < 0.5 and not w.endswith(" (du)")), None)
        if not i:
            return False
        t, _w, x = hist[i]
        tv, wv, _xv = hist[i - 1]
        name = bot.get("name") or "Robert"
        if not (wv.endswith(" (du)") and wv[:-5].strip().lower() == name.lower()):
            return False
        if t - tv > self._NACHFRAGE_S or len((x or "").split()) < 3:
            return False
        if not self._NACHFRAGE_RE.search(x or ""):
            return False
        andere = [n for n in self._bekannte_namen(bot) + self._bot_namen_alle()
                  if n and n.lower() != name.lower()]
        return not any(re.search(rf"\b{re.escape(n.lower())}\b", x.lower()) for n in andere)

    async def _bot_reply(self, room: "FRNTXRoom", room_name: str, bot: dict,
                         search_query: str = "", trigger_ts: float | None = None,
                         zusatz: str = "", nachlegen: bool = False, vorrang: bool = False,
                         fertig: str = ""):
        """Antwort generieren und senden (höchstens ein Lauf pro Raum).
        vorrang: beim Namen gerufen -- wird nie als ueberholt verworfen und
        wartet, falls gerade ein anderer Lauf aktiv ist."""
        if room_name in self._bot_busy:
            if vorrang:
                self._bot_vorgemerkt[room_name] = (_BOT_KONTEXT.get(), room, search_query, trigger_ts)
                log.info("[%s] KI-Funker: Ruf vorgemerkt, Antwort läuft noch", room_name)
            return
        self._bot_busy.add(room_name)
        heard_ts = time.time()
        vs = None            # Vorstart (anthropic_stream), s. _Vorstart
        try:
            hist   = list(self._room_hist.get(room_name, []))
            # Spielwiese (11.11.): jedes Gespraech startet frisch -- sonst erbte
            # es den Schluss des vorigen ("du schmeichelst mir ja" als Einstieg)
            ab = self._spiel_hist_ab.get(room_name)
            if ab is not None:
                hist = [e for e in hist if e[0] >= ab]
            # Vorgemerkter Ruf (02.11.): der Ruf fiel in einen laufenden Lauf,
            # die eigene Antwort darauf steht mit ihrem Sende-Ende (t1) also
            # HINTER dem Ruf, obwohl sie ihn gar nicht kannte. Der Prompt
            # endete dann mit der eigenen Antwort, gemma wiederholte sie
            # woertlich (07:42, Aehnlichkeit 1.00) und die Wiederhol-Bremse
            # verschluckte den Ruf. Eigene Saetze nach dem Ausloeser deshalb
            # direkt vor den Ausloeser ruecken.
            hist, n_ger = self._eigene_vor_ruf(hist, trigger_ts,
                                               f"{bot.get('name') or 'Robert'} (du)")
            if n_ger:
                log.info("[%s] KI-Funker: %d eigene Antwort(en) vor den vorgemerkten Ruf "
                         "gerueckt", room_name, n_ger)
            if hist:
                # Ausloeser ausdruecklich uebergeben: hist ist jetzt nach Zeit
                # sortiert, hist[-1] waere nicht mehr zwingend der Ausloeser.
                heard_ts = trigger_ts if trigger_ts is not None else hist[-1][0]
            # Verlauf an der Spur speichern (nicht nur den Einzelschritt-Text)
            # -- damit das Debug-Panel diese echte Durchsage spaeter mit einem
            # ANDEREN Modell nachstellen kann (siehe handle_admin_debug_replay),
            # statt nur mit einem getippten Test-Satz ohne echten Kontext.
            self._debug_trace_get(room_name, heard_ts)["hist"] = hist
            duett_andere = None     # (bid, Text) des Partners aus dem gemeinsamen Aufruf
            answer = None
            if fertig:
                answer = fertig     # Duett-Teil, schon geschrieben
            elif not nachlegen and hist:
                _hn = f"{bot.get('name') or 'Robert'} (du)"
                _hg = next((x for t, w, x in hist
                            if trigger_ts is not None and abs(t - trigger_ts) < 0.5
                            and w != _hn), hist[-1][2])
                partner = self._duett_partner(room_name, _hg)
                if partner:
                    d = await self._duett_aufruf(bot, hist, partner, search_query, room_name,
                                                 heard_ts, zusatz)
                    if d is not None and not (vorrang and not d[0] and not d[1]):
                        answer, _ihr = d
                        if _ihr:
                            duett_andere = (partner[0], _ihr)
                        log.info("[%s] KI-Funker: Duett-Aufruf mit %s -- eigener Teil: %s, Partner: %s",
                                 room_name, partner[1], "ja" if answer else "SKIP",
                                 "ja" if _ihr else "schweigt")
            if answer is None:
                _tok = None
                if (bot.get("anthropic_stream") and (bot.get("provider") or "").strip().lower() == "anthropic"
                        and not fertig):
                    vs = _Vorstart(self, room, room_name, bot, hist, heard_ts, trigger_ts,
                                   not nachlegen and not vorrang and trigger_ts is not None)
                    vs.spaet = bool(vorrang and not nachlegen and trigger_ts is not None)
                    _tok = _BOT_STREAM_CB.set(vs.delta)
                try:
                    answer = await self._bot_ollama(bot, hist, search_query=search_query,
                                                    room_name=room_name, trace_ts=heard_ts,
                                                    zusatz=zusatz)
                finally:
                    if _tok is not None:
                        _BOT_STREAM_CB.reset(_tok)
                # Waehrend der Modellzeit kam noch ein Spruch dazu (15.12. 07:36: die
                # Frage nach Heiligabend wurde erst transkribiert, als der Aufruf
                # schon lief -- Robert antwortete auf ein aelteres Thema). Dann
                # einmal mit dem frischen Verlauf neu fragen.
                if answer and vs is None and not nachlegen and not fertig and hist:
                    _tmax = max((t for t, w, _x in hist if not str(w).endswith(" (du)")), default=0.0)
                    _neu = [e for e in self._room_hist.get(room_name, [])
                            if e[0] > _tmax and not str(e[1]).endswith(" (du)")]
                    if _neu:
                        log.info("[%s] KI-Funker: %d neuer Spruch während der Modellzeit -- "
                                 "Antwort mit frischem Verlauf neu erzeugt", room_name, len(_neu))
                        hist = list(self._room_hist.get(room_name, []))
                        if ab is not None:
                            hist = [e for e in hist if e[0] >= ab]
                        hist, _n2 = self._eigene_vor_ruf(hist, trigger_ts,
                                                         f"{bot.get('name') or 'Robert'} (du)")
                        self._debug_trace_get(room_name, heard_ts)["hist"] = hist
                        _a2 = await self._bot_ollama(bot, hist, search_query=search_query,
                                                     room_name=room_name, trace_ts=heard_ts,
                                                     zusatz=zusatz)
                        if _a2:
                            answer = _a2
            if not answer:
                fehler = self._debug_trace_get(room_name, heard_ts).get("llm_fehler")
                if fehler:
                    log.warning("[%s] KI-Funker: KEINE Antwort, Sprachmodell-Fehler -- %s",
                                room_name, fehler)
                    self.debug_trace_step(room_name, heard_ts, "Ergebnis", "error",
                                          detail=f"Sprachmodell-Fehler, nicht gesendet: {fehler}",
                                          final=True)
                    return
                if self._debug_trace_get(room_name, heard_ts).get("answer_dropped"):
                    self.debug_trace_step(room_name, heard_ts, "Ergebnis", "warn",
                                          detail="Antwort verworfen (siehe LLM-Schritt) -- nicht gesendet",
                                          final=True)
                    return
                _ruf_text = next((x for t, w, x in hist
                                  if trigger_ts is not None and abs(t - trigger_ts) < 0.5
                                  and not w.endswith(" (du)")), "")
                _anschluss = (not vorrang and not nachlegen and not duett_andere
                              and self._direkte_nachfrage(hist, trigger_ts, bot))
                if _anschluss:
                    # Direkte Nachfrage ohne Namen, gleich nach der eigenen Antwort
                    # (19.12. 19:55/19:57: "Weisst du, wie die rote Karte zustande
                    # kam?" -- Gemini sagte zweimal SKIP)
                    log.info("[%s] KI-Funker: direkte Nachfrage auf eigene Antwort, Modell sagte SKIP "
                             "-- zweiter Versuch", room_name)
                if _anschluss or (vorrang and not nachlegen and not duett_andere
                        and self._klare_ansprache(
                            _ruf_text, list(bot.get("trigger") or []) + [bot.get("name") or "Robert"])):
                    # Beim Namen gerufen, das Modell sagt trotzdem SKIP (30.11. 04:58:
                    # "Robert, hast du gut geschlafen?" blieb unbeantwortet): einmal
                    # nachfragen, mit ausdruecklichem Hinweis.
                    if not _anschluss:
                        log.info("[%s] KI-Funker: beim Namen gerufen, Modell sagte SKIP -- zweiter Versuch",
                                 room_name)
                    if vs is not None:
                        vs.neu()
                    _tok2 = _BOT_STREAM_CB.set(vs.delta) if vs is not None else None
                    answer = await self._bot_ollama(
                        bot, hist, search_query=search_query, room_name=room_name,
                        trace_ts=heard_ts,
                        zusatz=((zusatz + "\n") if zusatz else "") +
                               ("Der letzte Spruch ist eine Nachfrage an dich zu deiner letzten Antwort. "
                                if _anschluss else "Du wurdest gerade direkt mit Namen angesprochen. ") +
                               "Antworte kurz und "
                               "locker auf den letzten Spruch, antworte nicht mit SKIP. Bei persoenlichen "
                               "Fragen reicht eine kurze, harmlose Antwort, ohne etwas zu erfinden.")
                    if _tok2 is not None:
                        _BOT_STREAM_CB.reset(_tok2)
            if not answer:
                if duett_andere:
                    self._duett_planen(room, room_name, duett_andere[0], duett_andere[1],
                                       time.time())
                elif not nachlegen and hist:
                    # Der gerufene Bot schweigt, aber der Spruch erwaehnt einen
                    # anderen (30.11. 04:58 "Gut geschlafen mit Susi", Robert SKIP):
                    # der darf einmal nachlegen.
                    _g = next((x for t, w, x in hist
                               if trigger_ts is not None and abs(t - trigger_ts) < 0.5
                               and not w.endswith(" (du)")), hist[-1][2])
                    self._nachlegen_pruefen(room, room_name, _g, "", time.time(), schwieg=True)
                log.info("[%s] KI-Funker: nicht gemeint (SKIP)", room_name)
                self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                      detail="Modell: SKIP (nicht gemeint)", final=True)
                return
            name = bot.get("name") or "Robert"
            answer, stimmung = self._emotion_abtrennen(answer, bot)
            if not answer.strip():
                log.info("[%s] KI-Funker: nur Stimmung, kein Text -- nichts gesendet", room_name)
                self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                      detail="Antwort bestand nur aus der Stimmungs-Markierung",
                                      final=True)
                return
            _am = self._ohne_meta(answer)
            if _am != re.sub(r"\s{2,}", " ", answer).strip():
                log.warning("[%s] KI-Funker: Meta-Text entfernt aus: %.160s", room_name, answer)
                answer = _am
                if not answer or _ist_skip(answer):
                    self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                          detail="Nur Meta-Text -- nicht gesendet", final=True)
                    return
            gehoert = next((x for t, w, x in hist
                            if trigger_ts is not None and abs(t - trigger_ts) < 0.5
                            and w != f"{name} (du)"), "")
            aehnl = self._nachgeplappert(answer, gehoert)
            if aehnl > 0.75:
                log.warning("[%s] KI-Funker: Antwort plappert das Gehörte nach (%.2f) -- "
                            "unterdrückt: %.80s", room_name, aehnl, answer)
                self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                      detail=f"Nachgeplappert (Ähnlichkeit {aehnl:.2f}) -- nicht gesendet",
                                      final=True)
                return
            letzte = max((t1 for _t0, t1, _x in self._bot_own_tx.get(room_name, [])), default=0.0)
            if time.time() - letzte < float(bot.get("conversation_window_s", 180)):
                gekuerzt = self._ohne_vorstellung(answer, name)
                if gekuerzt != answer.strip():
                    if not gekuerzt:
                        log.info("[%s] KI-Funker: erneute Vorstellung mitten im Gespräch "
                                 "unterdrückt: %.80s", room_name, answer)
                        self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                              detail="Erneute Vorstellung im laufenden Gespräch -- nicht gesendet",
                                              final=True)
                        return
                    answer = gekuerzt[0].upper() + gekuerzt[1:]
            # Wiederhol-Schleifen-Bremse (2026-08-11): beobachtet, dass Robert
            # gelegentlich seine eigenen Persona-/System-Prompt-Regeln als
            # Antworttext ausgibt statt sie zu befolgen -- landet diese
            # Fehlantwort einmal im Verlauf, sieht das Modell sich selbst
            # diesen Text sagen und wiederholt ihn bei jedem folgenden
            # kurzen/kontextarmen Spruch nahezu identisch weiter (reproduziert
            # per Test bestaetigt). Bricht die Schleife spaetestens beim
            # zweiten Versuch ab, statt endlos live zu senden.
            # Nur gegen eine JUNGE eigene Antwort bremsen (Default 1h, User-
            # Wunsch 2026-09-14): fragt nach einer Stunde wieder jemand "Hallo,
            # ist wer da?", darf Robert sich erneut genauso melden -- vorher
            # blieb die Sperre gegen seine letzte Sendung unbegrenzt aktiv.
            # gemma-Floskel "Na, da hast du mich (voll) erwischt!" (16.10.: in
            # rund 15 % der Antworten auf "habt ihr den Kaffee schon fertig?",
            # unabhaengig vom Prompt). Steht danach noch ein richtiger Satz,
            # faellt sie weg. Das "Na," selbst bleibt erlaubt (User 16.10.).
            # "Funker" ist nur die Beschriftung fuer unbekannte Sprecher im Verlauf
            # (01.12.: Haiku sprach die Leute damit an und las sogar seine
            # Ueberlegung "Die letzte Nachricht ist vom Funker, unbekannt ..." vor).
            # Echo (02.12.: Haiku gab "?: Wieder geht's, Robert. Bitte schoen, Gottfried."
            # = die Verlaufszeile mit Absender-Label vor der eigentlichen Antwort aus):
            # fuehrendes "Label:" und eine woertlich wiederholte Verlaufszeile entfernen.
            _ae = answer
            _namen = {"Robert", "Susi", "Funker"} | set(self._bot_namen()) | {str(h[1]) for h in hist[-12:] if len(h) > 1 and h[1]}
            _lab = "|".join(re.escape(n) for n in sorted(_namen, key=len, reverse=True) if n and n != "?")
            answer = re.sub(r"^\s*(?:\?|" + _lab + r")\s*:\s*", "", answer)
            for _h in reversed(hist[-4:]):
                _ht = str(_h[2] if len(_h) > 2 else "").strip()
                if len(_ht) >= 8 and answer.lower().startswith(_ht.lower()):
                    _rest = answer[len(_ht):].lstrip(" .,;:-!?")
                    if _rest:
                        answer = _rest[0].upper() + _rest[1:]
                    break
            if answer != _ae:
                log.info("[%s] KI-Funker: Label/Echo der Verlaufszeile entfernt", room_name)
            _a0 = answer
            answer = re.sub(r"^.*?(?:Funker|unbekannt|Nachricht)[^\n]*?\bIch antworte (?:mal )?kurz[.!:]\s*", "", answer, flags=re.S)
            answer = re.sub(r"(?<=[,.!?]\s)(?:(?:und|sag mal|hey|na|ach)\s+)?(?:du\s+)?(?:alter\s+)?Funker\b[,!]?\s*|^(?:(?:und|sag mal|hey|na|ach)\s+)?(?:du\s+)?(?:alter\s+)?Funker\b[,!]?\s*", "", answer, flags=re.I)
            answer = re.sub(r"[,]?\s*\b(?:du\s+)?(?:alter\s+)?Funker(?=\s*[.!?,])", "", answer, flags=re.I)
            answer = re.sub(r"\b(?:und|sag mal|na|ach)\s*,\s*", lambda m: "" if m.group(0).lower().startswith("und") else m.group(0), answer, flags=re.I)
            answer = self._sagmal_weg(answer)
            answer = re.sub(r"\s{2,}", " ", answer).strip()
            if answer != _a0:
                answer = re.sub(r"([.!?]\s)([a-zäöü])", lambda m: m.group(1) + m.group(2).upper(), answer)
                log.info("[%s] KI-Funker: Anrede/Meta „Funker“ entfernt", room_name)
                if not answer:
                    answer = _a0
            if answer[:1].islower():
                answer = answer[0].upper() + answer[1:]
            m = self._ERWISCHT_RE.match(answer)
            if m and len(answer[m.end():].split()) >= 4:
                rest = answer[m.end():]
                answer = rest[0].upper() + rest[1:]
                log.info("[%s] KI-Funker: Floskel „%s“ weggelassen", room_name, m.group(0).strip())
            if answer[:1].islower():
                answer = answer[0].upper() + answer[1:]
            own_prev = self._bot_own_tx.get(room_name, [])
            # Bittet jemand ausdruecklich um Wiederholung, darf Robert wiederholen
            # (2026-09-25: "Kannst du das nochmal sagen?" -> Modell wiederholte,
            # die Bremse sah 100 % und Robert schwieg).
            wiederholbitte = bool(self._WIEDERHOL_RE.search(gehoert or ""))
            if wiederholbitte:
                log.info("[%s] KI-Funker: Bitte um Wiederholung -- Wiederhol-Bremse aus", room_name)
            if (own_prev and not wiederholbitte
                    and time.time() - own_prev[-1][1] < float(bot.get("repeat_block_s", 3600))):
                sim = difflib.SequenceMatcher(
                    None, answer.lower(), own_prev[-1][2].lower(),
                    autojunk=False).ratio()
                if sim > 0.7:
                    log.warning("[%s] KI-Funker: Antwort zu ähnlich zur letzten eigenen "
                               "(%.2f) -- unterdrückt gegen Wiederhol-Schleife: %.80s",
                               room_name, sim, answer)
                    self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                          detail=f"Wiederholung unterdrückt (Ähnlichkeit {sim:.2f})",
                                          final=True)
                    return
            log.info("[%s] KI-Funker antwortet: %.80s", room_name, answer)
            t0 = time.time()
            def _on_tx_start():
                tx_ts = time.time()
                log.info("[%s] KI-Funker Sendebeginn: %.1fs nach Antwort (TTS-Zeit)",
                         room_name, tx_ts - t0)
                self.debug_trace_step(room_name, heard_ts, "Sende-Start", "ok",
                                     tx_ts - t0, "Sender getastet, Übertragung beginnt")
            if stimmung:
                log.info("[%s] KI-Funker: Stimmung %s", room_name, stimmung)
                self.debug_trace_step(room_name, heard_ts, "Stimmung", "ok",
                                      detail=f"Modell waehlte {stimmung}")
            # Ohne (gueltige) Markierung bei aktiver Automatik NICHT auf die
            # feste Stimmung zurueckfallen (2026-09-23): die ist dann meist
            # etwas Spezielles wie "sleepy" und passt nicht -- z.B. eine
            # Todesnachricht muede vorgetragen. Erster Eintrag der erlaubten
            # Liste ist die neutrale Ruecklage.
            if not stimmung and bot.get("emotion_auto"):
                stimmung = self._emotion_liste(bot)[0]
            pruefen = not nachlegen and not vorrang and trigger_ts is not None and bool(gehoert)
            ueberholt = False

            def _abbruch():
                nonlocal ueberholt
                _v = float(bot.get("antwort_verfall_s", 30) or 0)
                _p = pruefen or (vorrang and not nachlegen and trigger_ts is not None
                                 and bool(gehoert) and _v > 0 and time.time() - heard_ts > _v)
                ueberholt = _p and self._antwort_ueberholt(room_name, heard_ts)
                return ueberholt

            sent = None
            if vs is not None and vs.task is not None:
                # Vorstart laeuft schon: Rest anhaengen und auf das Ende warten
                t0 = vs.t0
                _an = answer.strip()
                if _an.startswith(vs.gesprochen):
                    _rest = _an[len(vs.gesprochen):].strip()
                else:
                    _rest = ""
                    log.warning("[%s] KI-Funker: Vorstart weicht vom fertigen Text ab -- nur erster Satz "
                                "gesendet. Gesprochen: %.60s | Fertig: %.60s", room_name, vs.gesprochen, _an)
                vs.beenden(_rest)
                try:
                    sent = await vs.task
                except Exception as e:
                    log.warning("[%s] KI-Funker: Vorstart-Senden fehlgeschlagen: %s", room_name, e)
                    sent = False
                ueberholt = vs.ueberholt
                if not sent and not vs.getastet and not ueberholt:
                    log.info("[%s] KI-Funker: Vorstart nicht gesendet -- normaler Weg", room_name)
                    sent = None
                    t0 = time.time()
            if sent is None:
                # Schon jetzt pruefen spart bei vollem Kanal das TTS
                sent = (not _abbruch()) and await self._auto_send_voice(
                    room, answer, stimmung or bot.get("speaker") or "default",
                    on_tx_start=_on_tx_start, abbruch=_abbruch)
            t1   = time.time()
            if ueberholt:
                log.info("[%s] KI-Funker: Antwort überholt, nicht gesendet: %.80s", room_name, answer)
                self.debug_trace_step(room_name, heard_ts, "Ergebnis", "skip",
                                      detail="Inzwischen hat jemand anderes gesprochen -- Antwort verworfen",
                                      final=True)
                return
            log.info("[%s] KI-Funker TTS+Senden: %.1fs — Gesamt (gehört→gesendet): %.1fs",
                     room_name, t1 - t0, t1 - heard_ts)
            self.debug_trace_step(room_name, heard_ts, "TTS+Senden",
                                  "ok" if sent else "error", t1 - t0,
                                  answer if sent else "Senden fehlgeschlagen",
                                  final=True)
            if not sent:
                return
            self._bot_last_reply[room_name] = t1
            if self._anschluss_offen.pop(room_name, None) is not None:
                self._anschluss_folge[room_name] = self._anschluss_folge.get(room_name, 0) + 1
            self._nachgang_planen(room_name, t0)
            self._bot_protokoll(room_name, t0, t1, answer,
                                gehoert or (hist[-1][2] if hist else ""), heard_ts)
            # Echo-Fenster ab dem echten Tasten, nicht ab t0 (vor TTS und bis
            # zu 15 s Kanal-Warten) -- sonst erbten fremde Durchsagen aus der
            # Wartezeit Text und Namen des Bots (Review 12.11.).
            getastet = min((f[0] for f in self._tx_fenster.get(room.name, []) if f[0] >= t0),
                           default=t0)
            self._bot_tx_merken(room_name, getastet, t1, answer, bot.get('name') or 'Robert')
            name = bot.get("name") or "Robert"
            self._hist_insert(self._room_hist.setdefault(room_name, []),
                              (t1, f"{name} (du)", answer),
                              max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
            self._bot_state_merken()
            if duett_andere:
                self._duett_planen(room, room_name, duett_andere[0], duett_andere[1], t1)
            elif not nachlegen:
                self._nachlegen_pruefen(room, room_name, gehoert, answer, t1)
            self._einmal_notizen_planen(bot, room_name, answer)
            payload = {"type": "voice_autosent", "room": room_name,
                       "from": "KI-Funker", "text": answer, "ok": True,
                       "heard": gehoert or (hist[-1][2] if hist else "")}
            dead = set()
            for ws in list(room._chat_clients):
                try:
                    await ws.send_json(payload)
                except Exception:
                    dead.add(ws)
            room._chat_clients -= dead
        except Exception as e:
            log.warning("[%s] KI-Funker-Antwort fehlgeschlagen: %s",
                        room_name, e)
            self.debug_trace_step(room_name, heard_ts, "Fehler", "error",
                                  detail=str(e)[:200], final=True)
        finally:
            if vs is not None and vs.task is not None and not vs.beendet:
                vs.beenden("")       # Antwort verworfen/Fehler: Sendung nach dem ersten Satz beenden
            self._bot_busy.discard(room_name)
            ruf = self._bot_vorgemerkt.pop(room_name, None)
            if ruf and time.time() - (ruf[3] or 0.0) < 120:
                asyncio.create_task(self._vorgemerkt_lauf(room_name, *ruf))

    async def _vorgemerkt_lauf(self, room_name: str, bid: str, room, search_query: str, ts: float):
        _BOT_KONTEXT.set(bid)       # gilt nur fuer diesen Task
        _BOT_RAUM.set(room_name)
        await self._bot_reply(room, room_name, self._bot_cfg(), search_query,
                              trigger_ts=ts, vorrang=True)

    @staticmethod
    def _ollama_headers(token: str | None):
        """Authorization-Header (Bearer) für einen Ollama-Server hinter
        Token-Proxy. Bearer, weil gängige Clients (z.B. Open WebUI) nur das
        können. Leerer/kein Token → None (offener Server, kein Header)."""
        token = (token or "").strip()
        return {"Authorization": f"Bearer {token}"} if token else None

    # Wetter direkt von Open-Meteo (2026-09-15). Ueber SearXNG kamen fuer
    # Wetterfragen null Treffer -- Google/DuckDuckGo/Brave/Startpage sperren
    # diese IP ("access denied", CAPTCHA, "too many requests") -- und Robert
    # erfand daraufhin einen Wetterbericht ("Mix aus Wolken und Sonne, recht
    # mild"), obwohl sein Prompt genau das verbietet. Open-Meteo ist
    # kostenlos, braucht keinen Schluessel, wird nicht gesperrt und liefert
    # echte Messwerte statt Suchschnipsel. Ort fest Lippstadt (Roberts
    # Standort, der mit Abstand haeufigste Fall auf dem Kanal).
    _WEATHER_LAT, _WEATHER_LON, _WEATHER_PLACE = 51.674, 8.345, "Lippstadt"
    _WMO_TEXT = {
        0: "klar", 1: "überwiegend klar", 2: "teils bewölkt", 3: "bedeckt",
        45: "Nebel", 48: "Nebel mit Reif", 51: "leichter Nieselregen",
        53: "Nieselregen", 55: "kräftiger Nieselregen", 56: "gefrierender Nieselregen",
        57: "gefrierender Nieselregen", 61: "leichter Regen", 63: "Regen",
        65: "kräftiger Regen", 66: "gefrierender Regen", 67: "gefrierender Regen",
        71: "leichter Schneefall", 73: "Schneefall", 75: "kräftiger Schneefall",
        77: "Schneegriesel", 80: "leichte Regenschauer", 81: "Regenschauer",
        82: "heftige Regenschauer", 85: "Schneeschauer", 86: "kräftige Schneeschauer",
        95: "Gewitter", 96: "Gewitter mit Hagel", 99: "schweres Gewitter mit Hagel",
    }

    async def _bot_weather(self) -> str:
        """Aktuelles Wetter + 3-Tage-Vorhersage fuer Lippstadt als kurzer
        Text fuers Prompt ("" bei Fehler)."""
        params = {"latitude": self._WEATHER_LAT, "longitude": self._WEATHER_LON,
                  "current": "temperature_2m,weather_code,wind_speed_10m",
                  "daily": ("weather_code,temperature_2m_max,temperature_2m_min,"
                            "precipitation_probability_max,wind_speed_10m_max"),
                  "timezone": "Europe/Berlin", "forecast_days": 3}
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                async with sess.get("https://api.open-meteo.com/v1/forecast",
                                    params=params) as resp:
                    if resp.status != 200:
                        log.warning("KI-Funker Wetterdienst HTTP %d", resp.status)
                        return ""
                    d = await resp.json()
        except Exception as e:
            log.warning("KI-Funker: Wetterdienst nicht erreichbar: %s", e)
            return ""
        cur, day = d.get("current") or {}, d.get("daily") or {}
        lines = [f"Wetter {self._WEATHER_PLACE} (Open-Meteo, Stand "
                 f"{str(cur.get('time', ''))[11:16]} Uhr): jetzt "
                 f"{cur.get('temperature_2m')} Grad, "
                 f"{self._WMO_TEXT.get(cur.get('weather_code'), 'unbekannt')}, "
                 f"Wind {cur.get('wind_speed_10m')} km/h."]
        for i, label in enumerate(("Heute", "Morgen", "Übermorgen")):
            try:
                lines.append(
                    f"{label}: {self._WMO_TEXT.get(day['weather_code'][i], 'unbekannt')}, "
                    f"{round(day['temperature_2m_min'][i])} bis "
                    f"{round(day['temperature_2m_max'][i])} Grad, Regenrisiko "
                    f"{day['precipitation_probability_max'][i]} Prozent, Wind bis "
                    f"{round(day['wind_speed_10m_max'][i])} km/h.")
            except (KeyError, IndexError, TypeError):
                break
        return "\n".join(lines)

    # Fussball/Nachrichten aus festen Quellen statt Suchmaschinen-Schnipseln
    # (2026-09-17): SearXNG liefert zu "gegen wen spielt Dortmund" nur
    # Anrisstexte ohne Termin (plus Muell wie "Microsoft Support"), qwen3
    # erfand daraufhin trotz Verbot "24. November gegen Wolfsburg". OpenLigaDB
    # (kostenlos, ohne Schluessel) hat Spielplan/Ergebnisse/Tabelle,
    # tagesschau-RSS die Schlagzeilen.
    _BOT_FUSSBALL_RE = re.compile(
        r"\b(bundesliga|liga|fu(?:ß|ss)ball\w*|spiel(?:t|te|ten|en|plan|stand)|"
        r"gespielt|ergebnis\w*|tabelle\w*|gewonnen|verloren|unentschieden|"
        r"bvb|s04|hsv|tabellenf\w*|dortmund|bayern|bvb|hsv|schalke|paderborn|gladbach|leverkusen|pokal|anstoß|anstoss|erspiel\w*)\b", re.IGNORECASE)
    # Laenderspiele und internationale Wettbewerbe kennt OpenLigaDB (Bundesliga)
    # nicht -- die gehen an die normale Suche (2026-09-27: "Deutschland gegen
    # Griechenland, Startzeit" bekam den 4. Bundesliga-Spieltag, Robert sagte
    # dreimal "keine Infos gefunden").
    _BOT_LAENDERSPIEL_RE = re.compile(
        r"\b(l(?:ä|ae)nderspiel\w*|nationalmannschaft|nationalelf|nationalteam|dfb|"
        r"nations ?league|wm|em|weltmeisterschaft|europameisterschaft|qualifikation\w*|"
        r"champions ?league|europa ?league|conference ?league|pokal\w*|"
        r"deutschland (?:gegen|vs)|gegen deutschland)\b", re.IGNORECASE)
    _BOT_DFB_RE = re.compile(r"\b(deutschland|dfb|nationalmannschaft|nationalelf|"
                             r"die mannschaft|klopp)\b", re.IGNORECASE)
    # Nur wenn die Frage ausdruecklich die Liga meint, gibt es ohne erkannte
    # Mannschaft den aktuellen Spieltag -- sonst lieber die normale Suche.
    _BOT_LIGA_RE = re.compile(r"\b(bundesliga|liga|spieltag|tabelle\w*|tabellenf\w*)\b",
                              re.IGNORECASE)
    _BOT_NEWS_RE = re.compile(
        r"\b(nachricht\w*|news|schlagzeile\w*|neuigkeit\w*|tagesschau)\b",
        re.IGNORECASE)
    _LIGEN = (("bl1", "1. Bundesliga"), ("bl2", "2. Bundesliga"), ("bl3", "3. Liga"))
    _TEAM_ALIAS = {"bvb": "dortmund", "s04": "schalke", "hsv": "hamburger",
                   "fohlen": "gladbach", "werder": "bremen", "fcb": "bayern",
                   "effzeh": "köln", "koeln": "köln", "arminia": "bielefeld",
                   "fortuna": "düsseldorf", "kiez": "pauli"}
    _TEAM_GENERISCH = {"borussia", "eintracht", "fortuna", "verein", "sport",
                       "club", "sportverein", "1846", "1899", "1900", "1904",
                       "arminia", "holstein", "dynamo", "energie", "alemannia",
                       "preußen", "rot-weiss", "rot-weiß", "viktoria", "union"}
    _WOTAG = ("Mo", "Di", "Mi", "Do", "Fr", "Sa", "So")
    _fussball_cache: dict = {}

    async def _oldb_get(self, sess, pfad: str):
        """OpenLigaDB-Abruf mit 10-Minuten-Zwischenspeicher."""
        hit = self._fussball_cache.get(pfad)
        if hit and time.time() - hit[0] < 600:
            return hit[1]
        # 19.12.: je Abruf hoechstens 4 s; klemmt OpenLigaDB, gilt der letzte
        # Stand (bis 6 h alt). Vorher wartete Roberts Antwort 9,5 s und bekam
        # dann gar keine Fussballdaten (18.12. 21:23, 17.12. 20:24).
        try:
            async with sess.get(f"https://api.openligadb.de/{pfad}",
                                timeout=aiohttp.ClientTimeout(total=4)) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"OpenLigaDB HTTP {resp.status}")
                d = await resp.json(content_type=None)
        except Exception as e:
            if hit and time.time() - hit[0] < 6 * 3600:
                log.warning("OpenLigaDB %s: %r -- nehme Stand von vor %d min",
                            pfad, e, (time.time() - hit[0]) / 60)
                return hit[1]
            raise
        self._fussball_cache[pfad] = (time.time(), d)
        return d

    def _team_passt(self, team: dict, frage: str) -> bool:
        worte = set(re.findall(r"[\wäöüß0-9-]+", frage.lower()))
        worte |= {self._TEAM_ALIAS[w] for w in worte if w in self._TEAM_ALIAS}
        name = (team.get("teamName") or "").lower()
        kurz = (team.get("shortName") or "").lower()
        schluessel = {w for w in re.split(r"[\s.]+", name + " " + kurz)
                      if len(w) >= 4 and w not in self._TEAM_GENERISCH}
        if worte & schluessel:
            return True
        return any(len(w) >= 5 and w not in self._TEAM_GENERISCH and w in name
                   for w in worte)

    def _spiel_text(self, sp: dict) -> str:
        try:
            dt = datetime.fromisoformat(sp["matchDateTime"])
            wann = f"{self._WOTAG[dt.weekday()]} {dt:%d.%m.} {dt:%H:%M} Uhr"
        except (KeyError, ValueError):
            wann = "Termin offen"
        t1, t2 = sp["team1"]["teamName"], sp["team2"]["teamName"]
        end = [r for r in sp.get("matchResults") or [] if r.get("resultTypeID") == 2]
        if sp.get("matchIsFinished") and end:
            return f"{wann}: {t1} gegen {t2} {end[0]['pointsTeam1']}:{end[0]['pointsTeam2']} (Endstand)"
        return f"{wann}: {t1} gegen {t2} (noch nicht gespielt)"

    async def _bot_fussball_panel(self, frage: str, nurteam: bool = False,
                                  timeout: float = 30) -> str:
        """Auskunft aus dem Fussball-Panel (api/robert.php): alle Wettbewerbe,
        Live-Stand, geprueft gegen mehrere Quellen. Der Endpunkt gilt nur im
        Heimnetz, deshalb lokal ueber Traefik mit Host-Header. "" bei Fehler
        oder ohne Treffer -- dann greift die bisherige Abfrage (OpenLigaDB)."""
        basis = self.cfg.get("voice", {}).get("bot", {})
        url = (basis.get("fussball_panel_url") or "").strip()
        if not url:
            return ""
        host = (basis.get("fussball_panel_host") or "bundesliga.mjk.email").strip()
        schl = (frage.strip().lower(), nurteam)
        hit = self._panel_cache.get(schl)
        if hit and time.time() - hit[0] < 300:
            return hit[1]
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as sess:
                async with sess.get(url, params={"q": frage, **({"nurteam": "1"} if nurteam else {})},
                                    headers={"Host": host}, ssl=False) as resp:
                    if resp.status == 204:
                        text = ""
                    elif resp.status != 200:
                        log.warning("KI-Funker: Fussball-Panel HTTP %d", resp.status)
                        return ""
                    else:
                        text = (await resp.text()).strip()
        except Exception as e:
            log.warning("KI-Funker: Fussball-Panel nicht erreichbar: %s", repr(e))
            return ""
        self._panel_cache[schl] = (time.time(), text)
        return text

    _panel_cache: dict = {}

    async def _panel_warm_loop(self):
        """Haelt den Cache des Fussball-Panels warm (Cache dort 5 Min.): ein
        Abruf mit Mannschaftsnamen laedt alle Wettbewerbe. Sonst dauert die
        erste Frage nach einer Pause bis zu 10 s. Nur tagsueber, nur wenn aktiv."""
        await asyncio.sleep(30)
        while True:
            basis = self.cfg.get("voice", {}).get("bot", {})
            url = (basis.get("fussball_panel_url") or "").strip()
            if url and basis.get("fussball_panel_warm", True) and 7 <= datetime.now().hour < 23:
                try:
                    t0 = time.time()
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as sess:
                        async with sess.get(url, params={"q": "Bayern Dortmund"}, ssl=False,
                                            headers={"Host": (basis.get("fussball_panel_host")
                                                              or "bundesliga.mjk.email").strip()}) as r:
                            await r.read()
                    dt = time.time() - t0
                    if dt > 5:
                        log.info("Fussball-Panel aufgewaermt (%.1fs)", dt)
                except Exception as e:
                    log.debug("Fussball-Panel-Aufwaermen: %s", e)
            # Das Panel haelt seinen Cache nur 5 Min.; der Abruf selbst kostet kalt
            # 13-23 s. Aufwaermen deshalb oefter, sonst liegt zwischen Ablauf und
            # naechstem Lauf eine kalte Luecke (09.12. 20:53: Frage ins Zeitlimit)
            await asyncio.sleep(60)

    async def _bot_fussball(self, frage: str) -> str:
        """Spielplan/Ergebnisse/Tabelle der genannten Mannschaft(en) aus
        OpenLigaDB. Ohne erkannte Mannschaft: aktueller 1.-Liga-Spieltag
        plus Tabellenspitze. "" bei Fehler."""
        zeilen = []
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                for kuerzel, liga in self._LIGEN:
                    akt = await self._oldb_get(sess, f"getmatchdata/{kuerzel}")
                    if not akt:
                        continue
                    saison = akt[0]["leagueSeason"]
                    nr = akt[0]["group"]["groupOrderID"]
                    teams = {}
                    for sp in akt:
                        for t in (sp["team1"], sp["team2"]):
                            if self._team_passt(t, frage):
                                teams[t["teamId"]] = t["teamName"]
                    if not teams:
                        continue
                    spiele = list(akt)
                    for n in (nr - 1, nr + 1):
                        if n >= 1:
                            try:
                                spiele += await self._oldb_get(
                                    sess, f"getmatchdata/{kuerzel}/{saison}/{n}")
                            except Exception:
                                pass
                    tabelle = await self._oldb_get(sess, f"getbltable/{kuerzel}/{saison}")
                    for tid, tname in teams.items():
                        eigene = sorted((sp for sp in spiele
                                         if tid in (sp["team1"]["teamId"], sp["team2"]["teamId"])),
                                        key=lambda sp: sp["matchDateTime"])
                        vorbei = [sp for sp in eigene if sp.get("matchIsFinished")]
                        offen = [sp for sp in eigene if not sp.get("matchIsFinished")]
                        zeilen.append(f"{tname} ({liga}):")
                        if vorbei:
                            zeilen.append(f"  letztes Spiel ({vorbei[-1]['group']['groupName']}): "
                                          + self._spiel_text(vorbei[-1]))
                        if offen:
                            zeilen.append(f"  naechstes Spiel ({offen[0]['group']['groupName']}): "
                                          + self._spiel_text(offen[0]))
                        for platz, t in enumerate(tabelle or [], 1):
                            if t.get("teamInfoId") == tid:
                                zeilen.append(f"  Tabelle: Platz {platz}, {t['points']} Punkte, "
                                              f"Tore {t['goals']}:{t['opponentGoals']}")
                if not zeilen and not self._BOT_LIGA_RE.search(frage or ""):
                    return ""          # keine Bundesliga-Frage -> normale Suche
                if not zeilen:
                    akt = await self._oldb_get(sess, "getmatchdata/bl1")
                    tabelle = await self._oldb_get(
                        sess, f"getbltable/bl1/{akt[0]['leagueSeason']}") if akt else []
                    # Noch kein Ergebnis im aktuellen Spieltag (z.B. Laenderspielpause,
                    # 02.10.: "keine Ergebnisse"): den letzten Spieltag dazu.
                    nr = akt[0]["group"]["groupOrderID"] if akt else 0
                    if akt and nr > 1 and not any(sp.get("matchIsFinished") for sp in akt):
                        vor = await self._oldb_get(
                            sess, f"getmatchdata/bl1/{akt[0]['leagueSeason']}/{nr - 1}")
                        if vor:
                            zeilen.append(f"1. Bundesliga, {vor[0]['group']['groupName']} (Ergebnisse):")
                            zeilen += ["  " + self._spiel_text(sp)
                                       for sp in sorted(vor, key=lambda sp: sp["matchDateTime"])]
                    if akt:
                        zeilen.append(f"1. Bundesliga, {akt[0]['group']['groupName']}:")
                        zeilen += ["  " + self._spiel_text(sp)
                                   for sp in sorted(akt, key=lambda sp: sp["matchDateTime"])]
                    if tabelle:
                        zeilen.append("Tabellenspitze: " + ", ".join(
                            f"{i}. {t['teamName']} ({t['points']} Punkte)"
                            for i, t in enumerate(tabelle[:4], 1)))
        except Exception as e:
            log.warning("KI-Funker: OpenLigaDB nicht erreichbar: %s", e)
            return ""
        if not zeilen:
            return ""
        heute = datetime.now()
        return (f"Fussball-Daten (OpenLigaDB, heute ist {self._WOTAG[heute.weekday()]} "
                f"{heute:%d.%m.%Y}):\n" + "\n".join(zeilen))

    # Feed-Eintraege, die nur eine Sendung sind ("tagesschau 20:00 Uhr"), keine Meldung
    _SENDUNG_RE = re.compile(
        r"^\s*(?:tagesschau|tagesthemen|nachtmagazin|tagesschau24|tagesschau in 100 sekunden|"
        r"tagesschau vor 20 jahren|bericht aus berlin)"
        r"(?:\s*,?\s*(?:\d{1,2}[:.]\d{2}\s*uhr|(?:vom\s+)?\d{1,2}\.\d{1,2}\.(?:\d{2,4})?|extra|spezial))*\s*$", re.IGNORECASE)

    async def _bot_nachrichten(self, nur_titel: bool = False) -> str:
        """Top-Schlagzeilen der tagesschau (RSS). "" bei Fehler."""
        meldungen = await self._tagesschau_meldungen()
        zeilen = []
        for titel, text in meldungen[:6]:
            if nur_titel:
                zeilen.append(f"- {titel}")
            else:
                zeilen.append(f"- {titel}: {text[:160]}" if text and text != titel else f"- {titel}")
        return ("Aktuelle Schlagzeilen (tagesschau.de):\n" + "\n".join(zeilen)) if zeilen else ""

    async def _tagesschau_meldungen(self) -> list[tuple[str, str]]:
        """[(Titel, Kurztext)] aus dem tagesschau-RSS, [] bei Fehler."""
        import xml.etree.ElementTree as ET
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                async with sess.get("https://www.tagesschau.de/index~rss2.xml",
                                    headers={"User-Agent": "Mozilla/5.0"}) as resp:
                    if resp.status != 200:
                        log.warning("KI-Funker tagesschau HTTP %d", resp.status)
                        return []
                    xml = await resp.text()
            wurzel = ET.fromstring(xml)
        except Exception as e:
            log.warning("KI-Funker: tagesschau nicht erreichbar: %s", e)
            return []
        out = []
        for it in wurzel.iter("item"):
            titel = (it.findtext("title") or "").strip()
            text = re.sub(r"<[^>]+>", "", it.findtext("description") or "").strip()
            if not titel or "livestream" in titel.lower() or self._SENDUNG_RE.match(titel):
                continue
            out.append((titel, text if text != titel else ""))
            if len(out) >= 12:
                break
        return out

    # --- Tagesprogramm ------------------------------------------------------
    _TP_ORTE_RE = re.compile(r"lippstadt|eickelborn|bad waldliesborn|lipperode|"
                             r"rixbeck|benninghausen|cappel|hellinghausen|"
                             r"geseke|erwitte|soest|wadersloh|rietberg", re.IGNORECASE)
    _TP_DATUM_RE = re.compile(r"\b(\d{1,2})\.(\d{1,2})\.(\d{2,4})\b")

    @staticmethod
    def _kuerzen(text: str, n: int) -> str:
        if len(text) <= n:
            return text
        return text[:n].rsplit(" ", 1)[0].rstrip(",;:-") + " ..."

    _TP_RAUSCH_RE = re.compile(
        r"einlogg|passwort|cookie|javascript|abo\b|abonn|anmeld|registrier|newsletter|"
        r"datenschutz|werbung|alle rechte", re.I)

    @staticmethod
    async def _tp_url_ok(url: str) -> bool:
        """Nur https, kein Host aus dem eigenen Netz (Adressen kommen aus
        Suchtreffern, nicht von uns)."""
        import ipaddress, socket
        from urllib.parse import urlsplit
        try:
            u = urlsplit(url)
            if u.scheme != "https" or not u.hostname:
                return False
            host = u.hostname.lower()
            if host == "localhost" or host.endswith((".local", ".internal", ".lan")):
                return False
            loop = asyncio.get_running_loop()
            infos = await loop.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
            for inf in infos:
                ip = ipaddress.ip_address(inf[4][0])
                if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved:
                    return False
            return bool(infos)
        except Exception:
            return False

    async def _tp_artikel_text(self, sess, url: str, n: int = 300) -> str:
        """Anriss eines Artikels: Meta-Beschreibung, sonst die ersten lesbaren
        Absaetze (Rauschen wie Login-Hinweise raus). "" wenn nichts Brauchbares
        (z.B. JavaScript-Seiten wie msn.com)."""
        import html as _html
        from urllib.parse import urljoin
        try:
            for _ in range(4):                     # Weiterleitungen selbst pruefen
                if not await self._tp_url_ok(url):
                    return ""
                async with sess.get(url, allow_redirects=False,
                                    headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64)",
                                             "Accept-Language": "de"}) as resp:
                    if resp.status in (301, 302, 303, 307, 308):
                        url = urljoin(url, resp.headers.get("Location", ""))
                        continue
                    if resp.status != 200:
                        return ""
                    h = (await resp.content.read(400_000)).decode(resp.get_encoding() or "utf-8", "ignore")
                    break
            else:
                return ""
        except Exception:
            return ""
        teile = []
        for pat in (r'<meta[^>]+(?:property|name)=["\'](?:og:description|description)["\'][^>]+content=["\']([^"\']+)',
                    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\'](?:og:description|description)["\']'):
            m = re.search(pat, h, re.I)
            if m:
                t = re.sub(r"\s+", " ", _html.unescape(m.group(1))).strip()
                if len(t) > 60 and not self._TP_RAUSCH_RE.search(t):
                    teile.append(t)
                    break
        if not teile or len(teile[0]) < 150:
            for pm in re.findall(r"<p[^>]*>(.*?)</p>", h, re.S | re.I):
                t = re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", pm))).strip()
                if len(t) > 80 and not self._TP_RAUSCH_RE.search(t) and t not in teile:
                    teile.append(t)
                    if sum(len(x) for x in teile) >= n:
                        break
        return self._kuerzen(" ".join(teile), n) if teile else ""

    async def _tp_thema_schnipsel(self, sess, url: str, titel: str, n: int = 300) -> str:
        """Ersatz, wenn die Seite keinen Text hergibt: Schnipsel anderer
        Zeitungen zur selben Meldung (Suche nach der Ueberschrift)."""
        try:
            async with sess.get(url, params={"q": titel[:90], "format": "json",
                                             "categories": "news", "language": "de"}) as resp:
                if resp.status != 200:
                    return ""
                res = (await resp.json()).get("results") or []
        except Exception:
            return ""
        w0 = set(re.findall(r"\w{5,}", titel.lower()))
        out = []
        for r in res[:8]:
            t = re.sub(r"\s+", " ", r.get("content") or "").strip(" .…")
            w = set(re.findall(r"\w{5,}", ((r.get("title") or "") + " " + t).lower()))
            if len(t) > 50 and len(w & w0) >= max(2, len(w0) // 3) \
                    and not any(t[:40] in o for o in out) and not self._TP_RAUSCH_RE.search(t):
                out.append(t)
            if sum(len(x) for x in out) >= n:
                break
        return self._kuerzen(" ".join(out), n) if out else ""

    async def _tp_lippstadt(self, bot: dict) -> str:
        """Drei frische Meldungen aus der Region (SearXNG-News). Nur Treffer,
        die einen Ort der Gegend nennen; Titel mit altem Datum fliegen raus
        (publishedDate fehlt fast immer)."""
        ws  = bot.get("websearch") or {}
        url = (ws.get("searxng_url") or "http://127.0.0.1:8075/search").strip()
        heute = datetime.now()
        gesehen, zeilen, kand = [], [], []
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                for q in ("Lippstadt", "Lippstadt Polizei"):
                    async with sess.get(url, params={
                            "q": q, "format": "json", "categories": "news",
                            "language": "de", "time_range": "week"}) as resp:
                        if resp.status != 200:
                            continue
                        res = (await resp.json()).get("results") or []
                    for r in res:
                        titel = re.sub(r"\s+", " ", r.get("title") or "").strip()
                        text = re.sub(r"\s+", " ", r.get("content") or "").strip()
                        if not titel or not self._TP_ORTE_RE.search(titel + " " + text):
                            continue
                        if re.search(r"blitzer|radarfalle|horoskop", titel, re.I):
                            continue
                        alt = False
                        for d, m, j in self._TP_DATUM_RE.findall(titel):
                            try:
                                jj = int(j) + (2000 if int(j) < 100 else 0)
                                if (heute - datetime(jj, int(m), int(d))).days > 7:
                                    alt = True
                            except ValueError:
                                pass
                        if alt:
                            continue
                        w = {x for x in re.findall(r"\w{5,}", titel.lower())}
                        if any(len(w & g) >= max(2, len(w) // 2) for g in gesehen):
                            continue        # dieselbe Meldung von anderer Zeitung
                        gesehen.append(w)
                        kand.append((titel, text, r.get("url") or ""))
                        if len(kand) >= 6:
                            break
                    if len(kand) >= 6:
                        break
                # Je Meldung den Anriss holen (Seite, sonst Schnipsel anderer
                # Zeitungen); Meldungen mit Text zuerst, 3 Stueck.
                async def _mehr(k):
                    titel, text, u = k
                    mehr = await self._tp_artikel_text(sess, u) if u else ""
                    if len(mehr) < 120:
                        mehr = await self._tp_thema_schnipsel(sess, url, titel) or mehr
                    return titel, (mehr if len(mehr) >= len(text) else text), len(mehr)
                fertig = await asyncio.gather(*[_mehr(k) for k in kand])
                fertig = sorted(fertig, key=lambda x: -min(x[2], 120))[:3]
                for titel, mehr, _n in fertig:
                    zeilen.append(f"- {titel[:110]}" + (f": {mehr}" if mehr else ""))
        except Exception as e:
            log.warning("Tagesprogramm: Lippstadt-Nachrichten nicht erreichbar: %s", e)
            return ""
        return "\n".join(zeilen)

    _TP_LSPIEL_RE = re.compile(
        r"(\d{1,2})\.(\d{1,2})\.(\d{4}),?\s*(?:um\s*)?(\d{1,2})[.:](\d{2})(?:\s*Uhr)?[,:.]?\s*"
        r"([A-ZÄÖÜ][\wäöüß]+)\s*(?:gegen|vs\.?|[-–])\s*([A-ZÄÖÜ][\wäöüß]+)([^\n]{0,25})")

    async def _tp_laenderspiel(self, bot: dict) -> str:
        """Naechstes Spiel der deutschen Nationalmannschaft. OpenLigaDB kennt
        keine Laenderspiele, deshalb aus den Suchtreffern: fruehester Termin
        ab heute im Muster "TT.MM.JJJJ, HH.MM Uhr, A gegen B", der
        Deutschland nennt. "" wenn nichts Eindeutiges gefunden wird."""
        ws  = bot.get("websearch") or {}
        url = (ws.get("searxng_url") or "http://127.0.0.1:8075/search").strip()
        heute = datetime.now().date()
        treffer = set()
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                for q in ("Deutschland Länderspiel morgen Anstoß",
                          "DFB-Team Länderspiel Spielplan Oktober 2026",
                          "Nationalmannschaft Deutschland nächstes Spiel"):
                    async with sess.get(url, params={"q": q, "format": "json",
                                                     "language": "de",
                                                     "time_range": "week"}) as resp:
                        if resp.status != 200:
                            continue
                        res = (await resp.json()).get("results") or []
                    for r in res:
                        txt = (r.get("title") or "") + " " + (r.get("content") or "")
                        for d, m, j, hh, mi, t1, t2, rest in self._TP_LSPIEL_RE.findall(txt):
                            if "Deutschland" not in (t1, t2) or re.search(
                                    r"frauen|damen|\bU\s?\d\d\b", rest, re.I):
                                continue
                            paar = f"{t1} gegen {t2}"
                            try:
                                tag = datetime(int(j), int(m), int(d)).date()
                            except ValueError:
                                continue
                            if tag >= heute:
                                treffer.add((tag, int(hh), int(mi), paar.strip()))
        except Exception as e:
            log.warning("Tagesprogramm: Länderspiel-Suche fehlgeschlagen: %s", e)
            return ""
        if not treffer:
            return ""
        tag, hh, mi, paar = min(treffer)
        diff = (tag - heute).days
        wann = {0: "HEUTE", 1: "MORGEN"}.get(diff, f"am {self._WOTAG[tag.weekday()]} {tag:%d.%m.%Y}")
        return f"Länderspiel: {paar}, {wann} um {hh}:{mi:02d} Uhr" \
            if diff <= 1 else f"Nächstes Länderspiel: {paar}, {wann} um {hh}:{mi:02d} Uhr"

    _TP_DE = r"(?:Deutschland|DFB-Team|DFB-Elf|Nationalmannschaft|Klopps\s+DFB-\w+|Klopp-Elf)"
    _TP_LERG_RES = (
        # "Deutschland gegen Serbien – 2:0"
        (re.compile(_TP_DE + r"\s*(?:gegen|vs\.?|[-–])\s*([A-ZÄÖÜ][\wäöüß]+)[^\d\n]{0,40}?\b(\d{1,2}):(\d{1,2})\b"), "heim"),
        # "Serbien gegen Deutschland 0:2"
        (re.compile(r"\b([A-ZÄÖÜ][\wäöüß]+)\s*(?:gegen|vs\.?|[-–])\s*" + _TP_DE + r"[^\d\n]{0,40}?\b(\d{1,2}):(\d{1,2})\b"), "gast"),
        # "DFB-Elf gewinnt 2:0 gegen Serbien" / "verliert 1:3 in Spanien"
        (re.compile(_TP_DE + r"\s+(?:gewinnt|siegt|verliert|unterliegt|spielt|schlägt)\s+(?:mit\s+)?(\d{1,2}):(\d{1,2})\s+"
                    r"(?:gegen|in|bei|im\s+\w+\s+gegen)\s+([A-ZÄÖÜ][\wäöüß]+)"), "verb"),
    )

    async def _tp_laenderspiel_ergebnis(self, bot: dict) -> str:
        """Letztes Ergebnis der Nationalmannschaft aus News der letzten Woche.
        Nur wenn mindestens zwei Meldungen denselben Gegner und Stand nennen
        (Live-Ticker mit Zwischenstaenden fallen so raus)."""
        ws  = bot.get("websearch") or {}
        url = (ws.get("searxng_url") or "http://127.0.0.1:8075/search").strip()
        zaehler: dict[tuple, int] = {}
        gesehen = set()
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                for q in ("Deutschland Länderspiel Ergebnis", "DFB-Team Sieg Niederlage"):
                    async with sess.get(url, params={"q": q, "format": "json", "language": "de",
                                                     "categories": "news",
                                                     "time_range": "week"}) as resp:
                        if resp.status != 200:
                            continue
                        res = (await resp.json()).get("results") or []
                    for r in res:
                        for txt in (r.get("title") or "", r.get("content") or ""):
                            txt = re.sub(r"\s+", " ", txt)
                            if not txt or txt in gesehen or re.search(
                                    r"frauen|damen|\bU\s?\d\d\b|tipp|prognose|quote|halbzeit|pause",
                                    txt, re.I):
                                continue
                            gesehen.add(txt)
                            for rx, art in self._TP_LERG_RES:
                                m = rx.search(txt)
                                if not m:
                                    continue
                                if art == "heim":
                                    k = (m.group(1), int(m.group(2)), int(m.group(3)))
                                elif art == "gast":
                                    k = (m.group(1), int(m.group(3)), int(m.group(2)))
                                else:
                                    k = (m.group(3), int(m.group(1)), int(m.group(2)))
                                if k[0].lower() in ("heute", "live", "im", "das", "die", "der", "den"):
                                    continue
                                zaehler[k] = zaehler.get(k, 0) + 1
                                break
        except Exception as e:
            log.warning("Länderspiel-Ergebnis: Suche fehlgeschlagen: %s", e)
            return ""
        if not zaehler:
            return ""
        (gegner, de, geg), n = max(zaehler.items(), key=lambda kv: kv[1])
        if n < 2:
            return ""
        wie = "gewonnen" if de > geg else "verloren" if de < geg else "unentschieden gespielt"
        return f"Letztes Länderspiel: Deutschland hat gegen {gegner} {de}:{geg} {wie}"

    _VEREIN_KURZ = {
        "FC Bayern München": "Bayern", "1. FC Union Berlin": "Union", "Borussia Dortmund": "Dortmund",
        "Borussia Mönchengladbach": "Gladbach", "FC Schalke 04": "Schalke", "SC Paderborn 07": "Paderborn",
        "TSG Hoffenheim": "Hoffenheim", "VfB Stuttgart": "Stuttgart", "SV Werder Bremen": "Bremen",
        "Bayer 04 Leverkusen": "Leverkusen", "RB Leipzig": "Leipzig", "Eintracht Frankfurt": "Frankfurt",
        "SC Freiburg": "Freiburg", "1. FSV Mainz 05": "Mainz", "Hamburger SV": "HSV", "1. FC Köln": "Köln",
        "FC Augsburg": "Augsburg", "SV 07 Elversberg": "Elversberg", "VfL Wolfsburg": "Wolfsburg",
        "1. FC Heidenheim 1846": "Heidenheim", "FC St. Pauli": "St. Pauli", "Holstein Kiel": "Kiel",
        "VfL Bochum": "Bochum", "1. FC Kaiserslautern": "Kaiserslautern", "Hertha BSC": "Hertha"}
    _TP_SPIEL_RE = re.compile(r"^\s*(\w\w) (\d\d\.\d\d\.) \d\d:\d\d Uhr: (.+?) gegen (.+?)"
                              r"(?: (\d+:\d+) \(Endstand\)| \(noch nicht gespielt\))?$")

    def _fussball_kompakt(self, f: str) -> list[str]:
        """Bundesliga-Block aus _bot_fussball in wenige Zeilen: Ergebnisse
        und Termine je Spieltag in einer Zeile, Tabellenspitze."""
        kurz = lambda n: self._VEREIN_KURZ.get(n.strip(), n.strip())
        zeilen, kopf, teile, tag_vorher = [], "", [], ""
        def fertig():
            if kopf and teile:
                zeilen.append(f"{kopf}: " + ", ".join(teile))
        for l in f.splitlines():
            if l.startswith("1. Bundesliga"):
                fertig()
                kopf = l.rstrip(":").replace("1. Bundesliga, ", "Bundesliga ")
                teile, tag_vorher = [], ""
            elif l.startswith("Tabellenspitze"):
                fertig()
                kopf, teile = "", []
                tab = re.findall(r"(\d)\. (.+?) \((\d+) Punkte\)", l)
                zeilen.append("Tabelle: " + ", ".join(f"{p}. {kurz(n)} {pk}" for p, n, pk in tab[:3]))
            else:
                m = self._TP_SPIEL_RE.match(l)
                if not m:
                    continue
                wt, dat, t1, t2, erg = m.groups()
                # Nur die Vereine der Runde; andere fragt Robert live ab
                if not re.search(r"Paderborn|Dortmund|Bayern|Schalke", t1 + t2):
                    continue
                spiel = f"{kurz(t1)}–{kurz(t2)}" + (f" {erg}" if erg else "")
                if not erg and f"{wt} {dat}" != tag_vorher:
                    spiel = f"{wt} {dat} {spiel}"
                    tag_vorher = f"{wt} {dat}"
                teile.append(spiel)
        fertig()
        return zeilen

    async def _tagesprogramm_bauen(self, bot: dict) -> dict:
        """Holt alle gewaehlten Themen und gibt {thema: kurzer Text} zurueck;
        Themen, deren Quelle gerade nicht antwortet, fehlen."""
        themen = bot.get("tagesprogramm_themen") or []
        out = {}
        if "wetter" in themen:
            w = await self._bot_weather()
            zl = [l for l in w.splitlines() if l.startswith(("Heute", "Morgen"))]
            if zl:
                out["wetter"] = "Wetter Lippstadt:\n" + "\n".join(zl)
        if "nachrichten" in themen:
            n = await self._bot_nachrichten(nur_titel=True)
            zl, gesehen = [], []
            for l in n.splitlines():
                w = set(re.findall(r"\w{5,}", l.lower()))
                if l.startswith("- ") and not any(len(w & g) >= 2 for g in gesehen):
                    gesehen.append(w)
                    zl.append(l[:120])
            zl = zl[:4]
            if zl:
                out["nachrichten"] = "Schlagzeilen (tagesschau):\n" + "\n".join(zl)
        if "fussball" in themen:
            # Aus dem Fussball-Panel (30.11.), knapp gehalten; im Prompt nur bei
            # Claude (siehe _tagesprogramm_text), gemma4 haette zu viel Kontext
            f = await self._bot_fussball_panel("Bundesliga", timeout=60)
            zl = [x.rstrip() for x in f.splitlines()[1:] if x.strip()][:14]
            if zl:
                out["fussball"] = ("Fußball (Stand beim Bauen, aktuelle Ergebnisse "
                                   "fragst du live ab):\n" + "\n".join(zl))
        if "lippstadt" in themen:
            l = await self._tp_lippstadt(bot)
            if l:
                out["lippstadt"] = "Aus Lippstadt und Umgebung (Zeitungsmeldungen):\n" + l
        return out

    def _tagesprogramm_laden(self):
        try:
            d = json.loads(self._tagesprogramm_pfad.read_text(encoding="utf-8"))
            if isinstance(d.get("themen"), dict):
                self._tagesprogramm = d
        except Exception:
            pass

    async def _tagesprogramm_refresh(self, erzwingen: bool = False) -> bool:
        bot = self._bot_cfg()
        heute = datetime.now().strftime("%Y-%m-%d")
        if not erzwingen and self._tagesprogramm.get("datum") == heute \
                and self._tagesprogramm.get("themen"):
            return False
        themen = await self._tagesprogramm_bauen(bot)
        if not themen:
            log.warning("Tagesprogramm: keine Quelle erreichbar, behalte das alte")
            return False
        self._tagesprogramm = {"datum": heute, "gebaut": time.time(), "themen": themen}
        try:
            tmp = self._tagesprogramm_pfad.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._tagesprogramm, ensure_ascii=False, indent=1),
                           encoding="utf-8")
            tmp.replace(self._tagesprogramm_pfad)
        except Exception as e:
            log.warning("Tagesprogramm nicht gespeichert: %s", e)
        log.info("Tagesprogramm %s gebaut: %s", heute, ", ".join(themen))
        return True

    async def _tagesprogramm_loop(self):
        """Baut das Programm beim Start (falls von gestern) und danach jeden
        Tag zur eingestellten Uhrzeit neu; bei Fehlschlag alle 15 Min. erneut."""
        await asyncio.sleep(20)
        while True:
            try:
                bot = self._bot_cfg()
                if bot.get("tagesprogramm_enabled"):
                    # Morgens und (optional) abends nach der Tagesschau neu bauen:
                    # faellig ist der juengste heutige Termin, der schon vorbei
                    # ist und nach dem noch nicht gebaut wurde.
                    jetzt = datetime.now()
                    termine = []
                    for z in (bot.get("tagesprogramm_zeit") or "05:30",
                              bot.get("tagesprogramm_zeit_abend") or ""):
                        try:
                            hh, mm = (int(x) for x in str(z).split(":")[:2])
                        except ValueError:
                            continue
                        t = jetzt.replace(hour=hh, minute=mm, second=0, microsecond=0)
                        if t <= jetzt:
                            termine.append(t.timestamp())
                    gebaut = float(self._tagesprogramm.get("gebaut") or 0)
                    if not self._tagesprogramm.get("themen") or \
                            (termine and gebaut < max(termine)):
                        await self._tagesprogramm_refresh(erzwingen=True)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Tagesprogramm-Schleife")
            await asyncio.sleep(900)

    _SAGMAL_RE = re.compile(r"(?:(?<=[.!?]\s)|^)sag mal[,!]?\s+(\w)", re.I)

    @classmethod
    def _sagmal_weg(cls, text: str) -> str:
        """Entfernt die Ueberleitung "Sag mal," am Satzanfang (14 % der Sprueche
        von Robert, 21 % von Susi, 14.12.). Mitten im Satz bleibt es stehen."""
        return cls._SAGMAL_RE.sub(lambda m: m.group(1).upper(), text or "")

    @staticmethod
    def _fussball_kurz(block: str) -> str:
        """Fussball-Block fuer kleine Modelle (gemma4): Kopfzeile, Tabelle,
        Bundesliga-Termine und die ersten 6 Ergebnisse."""
        zl = (block or "").splitlines()
        if not zl:
            return ""
        out, erg = [zl[0]], []
        for l in zl[1:]:
            if l.startswith("  "):
                if len(erg) < 6:
                    erg.append(l)
            elif re.search(r"Tabellenspitze|Bundesliga, naechstes|letzte Ergebnisse", l):
                out.append(l)
        return "\n".join(out + erg) if len(out) > 1 else ""

    def _tagesprogramm_text(self, bot: dict) -> str:
        """Komplettes Tagesprogramm fuer den festen Prompt-Teil ("" wenn aus
        oder leer). Bleibt den ganzen Tag gleich und wird so vom Prompt-Cache
        der Box mitgenommen (02.10.: das frueher je Anfrage ausgeloste
        Programm stand hinten im Prompt und kostete jede Antwort ~0,6 s)."""
        if not bot.get("tagesprogramm_enabled"):
            return ""
        tp = getattr(self, "_tagesprogramm", None) or {}
        themen = tp.get("themen") or {}
        if not themen:
            return ""
        try:
            d = datetime.strptime(tp.get("datum") or "", "%Y-%m-%d")
            uhr = datetime.fromtimestamp(float(tp.get("gebaut") or 0)).strftime("%H:%M")
            stand = f" (Stand {self._WOCHENTAGE[d.weekday()]}, {d:%d.%m.%Y}, {uhr} Uhr)"
        except ValueError:
            stand = ""
        # Fussball voll nur fuer Cloud-Modelle (grosser Kontext); die GPU-Box (gemma4)
        # bekommt eine Kurzfassung (_fussball_kurz). Frueher nur bei Claude -- mit Gemini als erster Stufe
        # fehlten dadurch die Spiele des Tages (09.12.: Champions League unbekannt)
        claude = (bot.get("provider") or "ollama").strip().lower() != "ollama"
        teile = []
        for k, v in themen.items():
            if k == "fussball" and not claude:
                # GPU-Box (gemma4): Kurzfassung statt gar nichts -- Tabelle,
                # Bundesliga-Termine, die letzten 6 Ergebnisse
                v = self._fussball_kurz(v)
            if v:
                teile.append(v)
        if not teile:
            return ""
        return f"Tagesprogramm{stand}:\n" + "\n\n".join(teile)

    _SUCHHINWEIS_TEXTE = ("Moment, ich schau mal nach.", "Ja, ich schau gerade mal nach.",
                          "Einen Moment, ich guck mal eben.")

    @staticmethod
    def _suchhinweis_s(bot: dict) -> float:
        ws = bot.get("websearch") or {}
        try:
            return max(0.0, float(ws.get("hinweis_s", bot.get("websuche_hinweis_s", 2.0)) or 0))
        except (TypeError, ValueError):
            return 2.0

    def _suchhinweis_texte(self, bot: dict) -> list[str]:
        t = (bot.get("websearch") or {}).get("hinweis_texte") or bot.get("websuche_hinweis_texte")
        t = [str(x).strip() for x in t if str(x).strip()] if isinstance(t, list) else []
        return t or list(self._SUCHHINWEIS_TEXTE)

    def _suchhinweis_sprecher(self, bot: dict) -> str:
        vcfg = self.cfg.get("voice", {})
        return ((bot.get("xtts_speaker") if _BOT_KONTEXT.get() else "")
                or vcfg.get("xtts_speaker") or "aaron_dreschner").strip()

    async def _suchhinweis_pcm(self, bot: dict, text: str) -> bytes:
        """Fertiger Ton je Stimme und Satz, einmal erzeugt, dann aus dem Speicher."""
        cache = self.__dict__.setdefault("_suchhinweis_cache", {})
        key = (self._suchhinweis_sprecher(bot), text)
        if key not in cache:
            lang = self.cfg.get("voice", {}).get("language", "de")
            cache[key] = await self._get_voice_pcm(text, lang, key[0])
        return cache[key]

    async def _suchhinweis_vorbereiten(self, warten: float = 60):
        """Beim Start (und nach Aenderung im Admin-Panel) alle Hinweis-Saetze
        fuer Robert und die weiteren Bots erzeugen."""
        await asyncio.sleep(warten)
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                bot = self._bot_cfg()
                if self._suchhinweis_s(bot) <= 0:
                    continue
                for t in self._suchhinweis_texte(bot):
                    try:
                        await self._suchhinweis_pcm(bot, t)
                    except Exception as e:
                        log.info("Suchhinweis nicht vorbereitet (%s): %s", t, e)
                        return
            finally:
                _BOT_KONTEXT.reset(tok)
        log.info("Suchhinweise vorbereitet: %d", len(self.__dict__.get("_suchhinweis_cache") or {}))

    def _suchhinweis_starten(self, bot: dict, room_name: str, trace_ts: float) -> None:
        gesagt = self.__dict__.setdefault("_suchhinweis_gesagt", {})
        jetzt = time.time()
        for k in [k for k, v in gesagt.items() if v < jetzt - 600]:
            del gesagt[k]
        if (room_name, trace_ts) in gesagt or self._gruppe_von(room_name) == "spielwiese":
            return
        room = next((r for r in self.rooms.values() if r.name == room_name), None)
        if room is None:
            return
        gesagt[(room_name, trace_ts)] = jetzt
        asyncio.create_task(self._suchhinweis_senden(room, room_name, bot, trace_ts))

    async def _suchhinweis_senden(self, room, room_name: str, bot: dict, trace_ts: float) -> None:
        text = random.choice(self._suchhinweis_texte(bot))
        try:
            pcm = await self._suchhinweis_pcm(bot, text)
            t0 = time.time()
            ok = await self._auto_send_voice(room, text, pcm_fertig=pcm)
            if ok:
                # nur Echo-Schutz, nicht in den Verlauf: der letzte Spruch im
                # Prompt bleibt die Frage
                self._bot_tx_merken(room_name, t0, time.time(), text, bot.get("name") or "Robert")
                log.info("[%s] KI-Funker: Suchhinweis gesendet: %s", room_name, text)
                self.debug_trace_step(room_name, trace_ts, "Suchhinweis", "ok",
                                      detail=f"vorab gesagt: {text}")
        except Exception as e:
            log.info("[%s] Suchhinweis fehlgeschlagen: %s", room_name, e)

    async def _bot_websearch(self, bot: dict, query: str) -> str:
        """Fragt die lokale SearXNG-Instanz ab (JSON-API) und liefert eine
        kurze Zusammenfassung der Top-Treffer fürs Prompt ("" bei Fehler/
        keinen Treffern). Läuft NUR lokal/im LAN (siehe pass_ip in SearXNGs
        limiter.toml) — kostenlos, kein Cloud-Suchdienst."""
        if self._BOT_WEATHER_RE.search(query or ""):
            w = await self._bot_weather()
            if w:
                return w
        if self._BOT_NEWS_RE.search(query or ""):
            w = await self._bot_nachrichten()
            if w:
                return w
        _q = (query or "").lower()
        _national = bool(re.search(
            r"l(?:ä|ae)nderspiel|nationalmannschaft|nationalelf|nationalteam|nations ?league|"
            r"\bwm\b|\bem\b|weltmeister|europameister|qualifikation|deutschland (?:gegen|vs)|"
            r"gegen deutschland|die mannschaft", _q))
        if not _national and (self._BOT_FUSSBALL_RE.search(_q) or self._BOT_LAENDERSPIEL_RE.search(_q)):
            # Fussball-Panel zuerst (Vereine, Ligen, Pokal; Nationalteams fuehrt das Panel nur als Kuerzel). Ohne ausdrueckliche Liga-/Pokal-Frage nur, wenn eine
            # Mannschaft erkannt wird -- sonst bleibt es bei der bisherigen Abfrage.
            offen_ok = bool(self._BOT_LIGA_RE.search(query or "")
                            or re.search(r"champions|europa ?league|pokal|supercup|nations ?league|"
                                         r"fu(?:ß|ss)ball|wer spielt (?:heute|gleich|morgen|da)|spielt heute|heute spiel|"
                                         r"spiele heute|spiele morgen|spiele gleich|\btipp",
                                         (query or "").lower()))
            w = await self._bot_fussball_panel(query, nurteam=not offen_ok)
            if w:
                return w
        if (self._BOT_LAENDERSPIEL_RE.search(query or "")
                or (self._BOT_DFB_RE.search(query or "") and self._BOT_FUSSBALL_RE.search(query or ""))):
            teile = [x for x in (await self._tp_laenderspiel_ergebnis(bot),
                                 await self._tp_laenderspiel(bot)) if x]
            if teile:
                heute = datetime.now()
                return (f"Länderspiel-Daten (heute ist {self._WOTAG[heute.weekday()]} "
                        f"{heute:%d.%m.%Y}):\n" + "\n".join(teile))
        if (self._BOT_FUSSBALL_RE.search(query or "")
                and not self._BOT_LAENDERSPIEL_RE.search(query or "")):
            w = await self._bot_fussball(query)
            if w:
                return w
        ws  = bot.get("websearch") or {}
        url = (ws.get("searxng_url")
               or "http://127.0.0.1:8075/search").strip()
        n   = int(ws.get("max_results", 3) or 3)
        try:
            timeout = aiohttp.ClientTimeout(total=8)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.get(url, params={"q": query,
                                                  "format": "json"}) as resp:
                    if resp.status != 200:
                        log.warning("KI-Funker Websuche HTTP %d", resp.status)
                        return ""
                    data = await resp.json()
        except Exception as e:
            log.warning("KI-Funker: Websuche fehlgeschlagen: %s", e)
            return ""
        results = (data.get("results") or [])[:max(1, n)]
        if not results:
            return ""
        lines = []
        for i, r in enumerate(results, 1):
            title   = (r.get("title") or "").strip()
            content = (r.get("content") or "").strip()
            lines.append(f"{i}. {title} — {content}"[:220])
        return "\n".join(lines)

    _NOTEBOOK_MAX = 60   # aelteste Notizen fallen raus, sonst waechst der Prompt

    # ---- Begruessung, wenn wieder Betrieb ist (2026-09-25) ----------------
    # User-Wunsch: "wenn was los ist auf Funk, dass sich Robert einmal hallo
    # sagt, dass er wieder da ist -- nicht gleich am Anfang". Nebeneffekt:
    # Sprachmodell, Sprachausgabe und Sender sind danach warm.
    _BEGRUESSUNG_PAUSE_S = 8          # so lange niemand gesprochen -> Luecke
    _BEGRUESSUNG_WARTEN_MAX_S = 300   # laenger keine Luecke -> spaeter erneut
    _BEGRUESSUNG_RUECKSTAU_S = 600    # aeltere Sprueche = Whisper-Rueckstau
    _BEGRUESSUNG_NEU_S = 300          # Abstand zwischen zwei Versuchen
    _BEGRUESSUNG_MAX_VERSUCHE = 3

    def _begruessung_pruefen(self, room, room_name: str, ts: float, bot: dict) -> None:
        if not bot.get("enabled") or not bot.get("begruessung_enabled", True):
            return
        rooms = bot.get("rooms") or []
        if rooms and room_name not in rooms:
            return
        import random
        jetzt = time.time()
        ruhe_s = float(bot.get("begruessung_ruhe_h", 3)) * 3600
        st = self._begruessung.get(room_name)
        if st is None:
            # Erster Spruch seit dem (Neu-)Start des Dienstes: im gespeicherten
            # Verlauf nachsehen, ob davor wirklich Ruhe war -- sonst wuerde
            # Robert nach jedem Neustart mitten in der Runde erneut gruessen.
            frueher = [t for t, _w, _x in self._room_hist.get(room_name, []) if t < ts - 1]
            st = {"letzte": max(frueher) if frueher else 0.0, "gegruesst": True,
                  "geplant": False, "n": 0, "start": ts, "warte_s": 0.0}
            self._begruessung[room_name] = st
        # Alte Sprueche aus einem Whisper-Rueckstau (Code-Review 28.09.: die
        # Warteschlange laeuft neu->alt) nur als Zeitpunkt merken -- sonst
        # sprang "letzte" rueckwaerts, der naechste Live-Spruch sah >3 h Ruhe
        # und Robert gruesste mitten in der Runde.
        if jetzt - ts > self._BEGRUESSUNG_RUECKSTAU_S:
            st["letzte"] = max(st["letzte"], ts)
            return
        if ts - st["letzte"] > ruhe_s:
            st.update(start=ts, n=0, gegruesst=False, geplant=False, versuche=0, naechster=0.0,
                      warte_s=60 * random.uniform(float(bot.get("begruessung_warte_min", 3)),
                                                  max(float(bot.get("begruessung_warte_min", 3)),
                                                      float(bot.get("begruessung_warte_max", 10)))))
            log.info("[%s] Begrüßung: neue Sitzung nach %.1f h Ruhe -- frühestens in %.0f min",
                     room_name, (ts - st["letzte"]) / 3600 if st["letzte"] else 99, st["warte_s"] / 60)
        st["letzte"] = max(st["letzte"], ts)
        st["eingang"] = jetzt
        st["n"] += 1
        # Hat Robert in dieser Sitzung schon geantwortet, ist er ja da.
        if self._bot_zuletzt_alle(room_name) >= st["start"]:
            st["gegruesst"] = True
        if st["gegruesst"] or st["geplant"]:
            return
        if (st["n"] >= int(bot.get("begruessung_min_sprueche", 6)) and ts - st["start"] >= st["warte_s"]
                and jetzt >= st.get("naechster", 0.0)):
            st["geplant"] = True
            asyncio.create_task(self._bot_begruessung(room, room_name, st))

    async def _bot_begruessung(self, room, room_name: str, st: dict) -> None:
        """In der naechsten Funkpause einmal kurz in der Runde melden."""
        _BOT_RAUM.set(room_name)    # gilt nur fuer diesen Task
        gesendet = False
        belegt = False
        try:
            ende = time.time() + self._BEGRUESSUNG_WARTEN_MAX_S
            while time.time() < ende:
                await asyncio.sleep(2)
                if (st.get("gegruesst")
                        or self._bot_zuletzt_alle(room_name) >= st["start"]):
                    st["gegruesst"] = True
                    return                      # inzwischen normal geantwortet
                if (time.time() - st.get("eingang", 0) >= self._BEGRUESSUNG_PAUSE_S
                        and room_name not in self._bot_busy):
                    break
            else:
                log.info("[%s] Begrüßung: keine Funkpause gefunden -- später erneut", room_name)
                return
            basis = self._bot_cfg()
            if not basis.get("enabled"):
                return
            self._bot_busy.add(room_name)
            belegt = True
            bot = dict(basis, notebook_enabled=False,
                       websearch=dict(basis.get("websearch") or {}, enabled=False))
            hist = list(self._room_hist.get(room_name, []))
            system, messages = self._bot_build_prompt(bot, hist, anker_key=room_name)
            messages.append({"role": "user", "content": (
                "[Hinweis, kein Funkspruch] Auf dem Kanal ist seit einer Weile wieder "
                "Betrieb, und du hast dich noch nicht gemeldet. Meld dich jetzt EINMAL "
                "kurz in der Runde: dass du auch da und QRV bist. Ein Satz, locker und "
                "passend zur Tageszeit; greif gern kurz auf, worüber gerade geredet "
                "wird, aber stell niemandem eine direkte Frage. Antworte NICHT mit SKIP.")})
            roh = await self._llm_neben(bot, system, messages)
            text, stimmung = self._emotion_abtrennen(roh or "", bot)
            text = re.sub(r"<think>.*?</think>", "", text, flags=re.S).strip().strip('"')
            text = re.sub(r"^\[?\d{1,2}:\d{2}\]\s*", "", text).strip()
            if not text or _ist_skip(text) or len(text) > 300:
                log.info("[%s] Begrüßung: keine brauchbare Antwort (%.60r)", room_name, roh)
                return
            if not stimmung and bot.get("emotion_auto"):
                stimmung = self._emotion_liste(bot)[0]
            log.info("[%s] Begrüßung: %s", room_name, text)
            t0 = time.time()
            gesendet = await self._auto_send_voice(room, text,
                                                   stimmung or bot.get("speaker") or "default")
            t1 = time.time()
            if not gesendet:
                log.info("[%s] Begrüßung: Senden nicht möglich (Kanal belegt?) -- später erneut",
                         room_name)
                return
            st["gegruesst"] = True
            # Buchfuehrung wie bei einer normalen Antwort: Anschlussfragen,
            # Wiederhol-Bremse, Echo-Schutz und Analyse-Seite kennen sie so.
            self._bot_last_reply[room_name] = t1
            self._bot_protokoll(room_name, t0, t1, text, "(Begrüßung)", t0)
            self._bot_tx_merken(room_name, t0, t1, text, bot.get('name') or 'Robert')
            name = bot.get("name") or "Robert"
            self._hist_insert(self._room_hist.setdefault(room_name, []),
                              (t1, f"{name} (du)", text),
                              max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
            self._bot_state_merken()
        except Exception as e:
            log.warning("[%s] Begrüßung fehlgeschlagen: %s", room_name, e)
        finally:
            if belegt:
                self._bot_busy.discard(room_name)
            if not gesendet and not st.get("gegruesst"):
                # Neuer Versuch fruehestens nach 5 min, hoechstens 3 insgesamt
                # (Code-Review 28.09.: sonst bei SKIP/Fehler ein Modell-Aufruf
                # nach JEDEM weiteren Spruch der Sitzung).
                st["versuche"] = st.get("versuche", 0) + 1
                st["naechster"] = time.time() + self._BEGRUESSUNG_NEU_S
                if st["versuche"] >= self._BEGRUESSUNG_MAX_VERSUCHE:
                    st["gegruesst"] = True
                    log.info("[%s] Begrüßung: nach %d Versuchen aufgegeben", room_name, st["versuche"])
                st["geplant"] = False

    # ---- Stiller Mitschreiber (2026-09-24) --------------------------------
    # Robert bekam nur Sprueche zu sehen, die an ihn gerichtet waren. Gemessen
    # 17.-24.09.: 16 von 2056 Durchsagen enthielten Merkenswertes (Krankenhaus,
    # gestorben, Geburtstag, Urlaub ...) -- keine davon an Robert. Der
    # Mitschreiber liest bei einem Stichwort den Gespraechsausschnitt und
    # schlaegt Notizen vor; ins Notizbuch kommen sie erst nach Freigabe.
    _MITSCHREIBER_RE = re.compile(
        r"geburtstag|urlaub|krankenhaus|\bkrank|operation|\barzt\b|hochzeit|"
        r"umgezogen|umzug|gestorben|beerdigung|verstorben|"
        r"neue[nrs]? (mast|antenne|funkger|station)", re.I)
    _MITSCHREIBER_WARTE_S = 45        # Nachsatz abwarten, der erklaert oft erst
    _MITSCHREIBER_MAX_STUNDE = 12
    _VORSCHLAEGE_MAX = 200
    _MITSCHREIBER_PROMPT = (
        "Du liest mitgehörte CB-Funksprüche einer Stammrunde (per Whisper "
        "verschriftet, kann Hörfehler enthalten). Format je Zeile 'Rufname: Text', "
        "'Funker' heisst: Sprecher unbekannt.\n"
        "Finde NUR Dinge über konkrete Personen der Runde, die in Tagen oder Wochen "
        "noch wichtig sind: Geburtstag, Urlaub, Krankheit/Krankenhaus/Operation, "
        "Todesfall, Umzug, Hochzeit, neuer Mast/Antenne/Funkgerät, feste Termine.\n"
        "Gib je Fakt eine Zeile aus, die mit '- ' beginnt: ein Satz, mit Namen, "
        "Zeitangaben WOERTLICH wie gesagt ('am Samstag'), kein selbst errechnetes "
        "Datum. Ist der Sprecher unbekannt, schreib 'jemand aus der Runde'.\n"
        "Nur was eindeutig gesagt wurde -- bei verstümmeltem oder unklarem Text, "
        "allgemeinem Gerede oder Scherzen: nichts. Findest du nichts, antworte "
        "NUR mit dem Wort NICHTS.")

    def _mitschreiber_pruefen(self, room_name: str, ts: float, text: str, bot: dict) -> None:
        """Bei Stichwort einen Lauf planen (nicht blockierend)."""
        if not bot.get("mitschreiber_enabled", True):
            return
        if not self._MITSCHREIBER_RE.search(text or ""):
            return
        if room_name in self._mitschreiber_offen:
            return   # Lauf fuer den Raum laeuft schon -- nimmt diesen Spruch mit
        jetzt = time.time()
        self._mitschreiber_aufrufe = [t for t in self._mitschreiber_aufrufe if jetzt - t < 3600]
        if len(self._mitschreiber_aufrufe) >= self._MITSCHREIBER_MAX_STUNDE:
            log.info("Mitschreiber: Stundenlimit (%d) erreicht -- %.60s",
                     self._MITSCHREIBER_MAX_STUNDE, text)
            return
        self._mitschreiber_offen[room_name] = ts
        asyncio.create_task(self._mitschreiber_lauf(room_name, ts))

    async def _mitschreiber_lauf(self, room_name: str, treffer_ts: float) -> None:
        _BOT_RAUM.set(room_name)    # gilt nur fuer diesen Task
        try:
            await asyncio.sleep(self._MITSCHREIBER_WARTE_S)
            self._mitschreiber_aufrufe.append(time.time())
            basis = self._bot_cfg()
            # Zeilen ALLER Bots raus (auch "Susi (du)") -- sonst werden
            # erfundene Bot-Aussagen zu Notizen
            ausschnitt = [(t, w, x) for t, w, x in self._room_hist.get(room_name, [])
                          if treffer_ts - 150 <= t and not w.endswith(" (du)")]
            if not ausschnitt:
                return
            zeilen = "\n".join(f"{w}: {x}" for _t, w, x in ausschnitt)
            # Eigener Aufruf: keine Werkzeuge, niedrige Temperatur, keine Persona
            bot = dict(basis, notebook_enabled=False, temperature=0.2,
                       ollama_num_predict=200,
                       websearch=dict(basis.get("websearch") or {}, enabled=False))
            system = self._MITSCHREIBER_PROMPT + "\n" + self._jetzt_satz()
            messages = [{"role": "user", "content": zeilen}]
            _t0 = time.time()
            roh = await self._llm_neben(bot, system, messages)
            notizen = [z.strip()[2:].strip() for z in (roh or "").splitlines()
                       if z.strip().startswith("- ") and len(z.strip()) > 8]
            log.info("Mitschreiber [%s]: %.1fs, %d Vorschlag/Vorschläge aus %d Zeilen",
                     room_name, time.time() - _t0, len(notizen), len(ausschnitt))
            if notizen:
                liste = self._vorschlaege_laden()
                # Doppelte vermeiden (2026-09-24): zwei Stichworte im selben
                # Gespraech -> zwei Laeufe ueber fast denselben Ausschnitt ->
                # derselbe Vorschlag zweimal (im Test "Urlaub im November auf
                # den Kanaren"). Verglichen mit offenen Vorschlaegen UND dem
                # Notizbuch der letzten 14 Tage.
                vergleich = [v.get("text", "") for v in liste] + [
                    n.get("text", "") for n in (basis.get("notebook") or [])
                    if isinstance(n, dict) and time.time() - float(n.get("ts") or 0) < 14 * 86400]
                def _schon_da(neu: str) -> bool:
                    return any(difflib.SequenceMatcher(None, neu.lower(), alt.lower(),
                                                       autojunk=False).ratio() > 0.6
                               for alt in vergleich)
                vorher = len(notizen)
                notizen = [n for n in notizen if not _schon_da(n)]
                if len(notizen) < vorher:
                    log.info("Mitschreiber [%s]: %d doppelte Vorschläge verworfen",
                             room_name, vorher - len(notizen))
                for n in notizen:
                    vergleich.append(n)
                    liste.append({"id": f"{treffer_ts:.3f}-{len(liste)}", "ts": treffer_ts,
                                  "room": room_name, "text": n[:300], "quelle": zeilen[-1500:],
                                  "erstellt": time.time()})
                self._vorschlaege_speichern(liste)
        except Exception as e:
            log.warning("Mitschreiber [%s] fehlgeschlagen: %s", room_name, e)
        finally:
            self._mitschreiber_offen.pop(room_name, None)

    def _vorschlaege_laden(self) -> list:
        try:
            return json.loads(self._notiz_vorschlaege_pfad.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return []
        except (OSError, ValueError) as e:
            log.warning("Notiz-Vorschläge nicht lesbar: %s", e)
            return []

    def _vorschlaege_speichern(self, liste: list) -> None:
        tmp = self._notiz_vorschlaege_pfad.with_suffix(".tmp")
        tmp.write_text(json.dumps(liste[-self._VORSCHLAEGE_MAX:], ensure_ascii=False, indent=1),
                       encoding="utf-8")
        tmp.replace(self._notiz_vorschlaege_pfad)

    # Anzeige der Anfragegroesse (2026-09-25, User: "schockiert, wie gross
    # Roberts System-Kontext war"). Geeicht am 25.09. an einer echten Anfrage:
    # 12673 Zeichen = 3648 Tokens laut Ollama (gemma4:12b, mit Werkzeugen).
    # Bezugswerte: vor dem Kuerzen am 23.09. ~4300, direkt danach ~3050.
    _ZEICHEN_PRO_TOKEN = 3.47
    _PROMPT_GELB = 3500
    _PROMPT_ROT  = 4500

    async def handle_admin_prompt_groesse(self, request):
        """POST {persona?, system_prompt?} -- geschaetzte Groesse von Roberts
        Anfrage, aufgeschluesselt. Nimmt die (auch ungespeicherten) Texte aus
        dem Formular, sonst die gespeicherten. Verlauf: die letzten
        history_len echten Funksprueche aus dem Archiv, wie im Betrieb."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        bot = dict(self._bot_cfg())
        for k in ("persona", "system_prompt"):
            if isinstance(body.get(k), str):
                bot[k] = body[k]
        n = max(4, int(bot.get("history_len", 10)))
        hist = []
        if _ARCHIVE_AVAILABLE:
            def _laden():
                import sqlite3
                conn = sqlite3.connect(str(_archive.DB_PATH))
                try:
                    return conn.execute(
                        "SELECT timestamp, callsign, text FROM transmissions "
                        "WHERE text<>'' ORDER BY timestamp DESC LIMIT ?", (n,)).fetchall()
                finally:
                    conn.close()
            rows = (await asyncio.get_running_loop().run_in_executor(None, _laden))[::-1]
            if rows:
                schub = time.time() - 60 - rows[-1][0]
                name = bot.get("name") or "Robert"
                hist = [(t + schub, f"{name} (du)" if cs == name else (cs or "Funker"), x)
                        for t, cs, x in rows]
        system, messages = self._bot_build_prompt(bot, hist)
        tools = []
        if (bot.get("websearch") or {}).get("enabled"):
            tools += self._BOT_WEBSEARCH_TOOL
        persona = len((bot.get("persona") or "").strip())
        sysp    = len((bot.get("system_prompt") or self._BOT_SYSTEM_DEFAULT).replace("{persona}", ""))
        zusatz  = max(0, len(system) - persona - sysp)
        verlauf = sum(len(m["content"]) for m in messages)
        werkz   = len(json.dumps(tools, ensure_ascii=False)) if tools else 0
        z = self._ZEICHEN_PRO_TOKEN
        teile = [("Persona", persona), ("System-Prompt", sysp),
                 ("Zusätze (Stimmung, Notizen, Uhrzeit …)", zusatz),
                 ("Werkzeuge", werkz), (f"Verlauf ({len(messages)} Sprüche)", verlauf)]
        gesamt = sum(v for _, v in teile)
        return web.json_response({
            "tokens": round(gesamt / z),
            "teile": [{"name": k, "zeichen": v, "tokens": round(v / z)} for k, v in teile],
            "gelb": self._PROMPT_GELB, "rot": self._PROMPT_ROT,
            "bezug": {"vor_kuerzen": 4300, "nach_kuerzen": 3050},
        })

    async def handle_admin_notiz_vorschlaege(self, request):
        """GET: offene Vorschlaege des Mitschreibers. POST {id, aktion:
        uebernehmen|verwerfen, text?}: uebernehmen schreibt (ggf. korrigiert)
        ins Notizbuch -- mit der Zeit des Gespraechs, nicht der Freigabe."""
        _, err = await self._require_admin(request)
        if err:
            return err
        liste = self._vorschlaege_laden()
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            vid, aktion = str(body.get("id") or ""), body.get("aktion")
            treffer = next((v for v in liste if v.get("id") == vid), None)
            if not treffer or aktion not in ("uebernehmen", "verwerfen"):
                return web.json_response({"error": "unbekannter Vorschlag/Aktion"}, status=400)
            if aktion == "uebernehmen":
                text = str(body.get("text") or treffer["text"]).strip()
                self._bot_save_note(text, ts=treffer.get("ts"),
                                    gruppe=self._gruppe_von(treffer.get("room") or ""))
            liste = [v for v in liste if v.get("id") != vid]
            self._vorschlaege_speichern(liste)
            log.info("Notiz-Vorschlag %s: %.70s", aktion, treffer["text"])
        # Notizbuch mitliefern: die Seite schreibt beim SPEICHERN ihre ganze
        # Liste zurueck -- ohne Neuzeichnen waere eine eben uebernommene Notiz
        # damit wieder weg.
        return web.json_response({"vorschlaege": liste,
                                  "notebook": self._bot_cfg().get("notebook") or []})

    def _notizbuch_ziel(self, voice: dict, gruppe: str) -> list:
        """Notizbuch-Liste der Gruppe in einem voice-Block (Standardgruppe:
        voice.bot.notebook, sonst voice.bot.gruppen[g].notebook)."""
        blk = voice.setdefault("bot", {})
        if gruppe:
            blk = blk.setdefault("gruppen", {}).setdefault(gruppe, {})
        return blk.setdefault("notebook", [])

    # Befristete Notizen (15.12.): "Goldene Hochzeit am Donnerstag" stand am Freitag
    # noch im Prompt. Eine Notiz mit "bis" faellt danach heraus; ohne "bis" gilt eine
    # mit Wochentag/morgen/heute nur 8 Tage ab Notierung. Die Notiz bleibt im Notizbuch
    # (Admin), geht nur nicht mehr in den Prompt.
    _NOTIZ_ZEIT_RE = re.compile(r"\b(?:montag|dienstag|mittwoch|donnerstag|freitag|samstag|sonnabend|"
                                r"sonntag|morgen|[üu]bermorgen|heute|n[äa]chste woche)\b", re.I)

    def _notiz_gueltig(self, n: dict, jetzt: float | None = None) -> bool:
        jetzt = jetzt or time.time()
        bis = str(n.get("bis") or "")
        if bis:
            try:
                return datetime.fromtimestamp(jetzt).date() <= datetime.strptime(bis, "%Y-%m-%d").date()
            except ValueError:
                pass
        try:
            ts = float(n.get("ts"))
        except (TypeError, ValueError):
            return True
        text = str(n.get("text") or "")
        # "am 17. Dezember" / "am 17.12." -> nach diesem Tag nicht mehr gueltig
        monate = ("januar", "februar", "märz", "april", "mai", "juni", "juli", "august",
                  "september", "oktober", "november", "dezember")
        m = re.search(r"\b(\d{1,2})\.\s*(" + "|".join(monate) + r")\b", text, re.I) \
            or re.search(r"\b(\d{1,2})\.(\d{1,2})\.(?!\d)", text)
        if m:
            try:
                mon = monate.index(m.group(2).lower()) + 1 if not m.group(2).isdigit() else int(m.group(2))
                basis = datetime.fromtimestamp(ts)
                d = datetime(basis.year, mon, int(m.group(1)))
                if d.date() < basis.date():
                    d = d.replace(year=basis.year + 1)
                return datetime.fromtimestamp(jetzt).date() <= d.date()
            except ValueError:
                pass
        if self._NOTIZ_ZEIT_RE.search(text):
            return jetzt - ts < 8 * 86400
        return True

    def _bot_save_note(self, text: str, ts: float | None = None,
                       gruppe: str | None = None, bis: str = "") -> None:
        """Haengt eine Notiz ans Notizbuch (voice.bot.notebook) an -- im
        Speicher (fuer sofortige Wirkung) UND auf der Platte (ueberlebt
        Neustarts). Read-modify-write gegen die Disk-Datei wie in
        handle_admin_bot, damit ein zeitgleicher Admin-Edit nicht ueberschrieben
        wird -- Robert schreibt hier autonom, potenziell waehrend der Admin
        gerade was anderes speichert."""
        text = text.strip()[:300]
        if not text:
            return
        entry = {"ts": ts or time.time(), "text": text}
        if bis:
            entry["bis"] = bis
        if gruppe is None:
            gruppe = self._gruppe_von(_BOT_RAUM.get())
        notebook = self._notizbuch_ziel(self.cfg.setdefault("voice", {}), gruppe)
        notebook.append(entry)
        del notebook[:-self._NOTEBOOK_MAX]
        log.info("KI-Funker Notizbuch%s: %.80s", f" [{gruppe}]" if gruppe else "", text)
        try:
            if not self.args.config:
                return
            cfg_path = Path(self.args.config)
            disk = json.loads(cfg_path.read_text(encoding="utf-8"))
            disk_notebook = self._notizbuch_ziel(disk.setdefault("voice", {}), gruppe)
            disk_notebook.append(entry)
            del disk_notebook[:-self._NOTEBOOK_MAX]
            _cfg_atomar(cfg_path, disk)
        except Exception as e:
            log.warning("KI-Funker Notizbuch nicht auf Platte gespeichert: %s", e)

    # Einmal-Notizen (29.10.): ein memory-Eintrag mit "einmalig": true ist ein
    # Auftrag ("sag Anton, dass ..."). Nach jeder gesendeten Antwort, in deren
    # Gespraech er stand, fragt das Modell nach, ob er erledigt ist; dann wird
    # er durch "danach" ersetzt (Dauer-Notiz) oder geloescht.
    def _einmal_notizen_planen(self, bot: dict, room_name: str, antwort: str):
        offen = [m for m in bot.get("memory") or []
                 if isinstance(m, dict) and m.get("einmalig") and (m.get("notes") or "").strip()]
        if not offen:
            return
        fenster = " ".join(f"{w} {x}" for _t, w, x in
                           self._room_hist.get(room_name, [])[-12:]).lower()
        for m in offen:
            if (m.get("name") or "").strip().lower() in fenster:
                asyncio.create_task(self._einmal_notiz_pruefen(bot, m, antwort))

    async def _einmal_notiz_pruefen(self, bot: dict, m: dict, antwort: str):
        b = dict(bot, websearch={"enabled": False})
        frage = (f"Auftrag: {m['notes'].strip()}\n\nGesagt wurde: {antwort.strip()}\n\n"
                 "Ist der Auftrag mit dem Gesagten vollständig erledigt? "
                 "Antworte nur mit JA oder NEIN.")
        try:
            raw = await self._llm_neben(b, "Du prüfst, ob ein Auftrag erledigt ist.",
                                        [{"role": "user", "content": frage}])
        except Exception as e:
            log.debug("Einmal-Notiz-Pruefung fehlgeschlagen: %r", e)
            return
        if not re.match(r"\W*ja\b", (raw or "").strip().lower()):
            return
        name = (m.get("name") or "").strip()
        danach = (m.get("danach") or "").strip()

        def umbauen(liste):
            neu = []
            for e in liste or []:
                if (isinstance(e, dict) and e.get("einmalig")
                        and (e.get("name") or "").strip() == name
                        and (e.get("notes") or "").strip() == m["notes"].strip()):
                    if danach:
                        neu.append({"name": name, "notes": danach})
                    continue
                neu.append(e)
            return neu

        blk = self.cfg.setdefault("voice", {}).setdefault("bot", {})
        blk["memory"] = umbauen(blk.get("memory"))
        log.info("KI-Funker: Einmal-Notiz zu %s erledigt -- %s", name,
                 "durch Dauer-Notiz ersetzt" if danach else "gelöscht")
        try:
            if not self.args.config:
                return
            cfg_path = Path(self.args.config)
            disk = json.loads(cfg_path.read_text(encoding="utf-8"))
            dblk = disk.setdefault("voice", {}).setdefault("bot", {})
            dblk["memory"] = umbauen(dblk.get("memory"))
            _cfg_atomar(cfg_path, disk)
        except Exception as e:
            log.warning("Einmal-Notiz nicht auf Platte gespeichert: %s", e)

    # Stimmungen des thorsten_emotional-Modells (Rueckfall, wenn nichts
    # konfiguriert ist). "drunk"/"angry"/"disgusted" bewusst NICHT im
    # Standard -- am Funk wirkt das schnell daneben, wer sie will, traegt sie
    # in voice.bot.emotion_list ein.
    _EMOTIONEN_STANDARD = ("neutral", "amused", "surprised", "sleepy")
    _EMOTION_RE = re.compile(r"^\s*[\[(]\s*([A-Za-zäöüÄÖÜ_-]{3,20})\s*[\])]\s*")

    @classmethod
    def _emotion_liste(cls, bot: dict) -> list:
        roh = [e.strip().lower() for e in (bot.get("emotion_list") or "").split(",")]
        return [e for e in roh if e] or list(cls._EMOTIONEN_STANDARD)

    @classmethod
    def _emotion_abtrennen(cls, text: str, bot: dict) -> tuple[str, str]:
        """Fuehrende [stimmung]-Markierung abtrennen. Liefert (Text ohne
        Markierung, Stimmung oder ""). Die Markierung wird IMMER entfernt,
        auch wenn sie nicht erlaubt oder die Automatik aus ist -- sonst liest
        Robert sie vor."""
        m = cls._EMOTION_RE.match(text or "")
        if not m:
            return text, ""
        rest = text[m.end():].lstrip()
        gefunden = m.group(1).lower()
        if not bot.get("emotion_auto"):
            return rest, ""
        if gefunden not in cls._emotion_liste(bot):
            log.info("KI-Funker: Stimmung %r nicht erlaubt -- ignoriert", gefunden)
            return rest, ""
        return rest, gefunden

    # Prompt-Zwischenspeicher (2026-09-24): Ollama verwendet den Anfang eines
    # Prompts wieder, solange er Zeichen fuer Zeichen gleich bleibt. Gemessen:
    # 3295 Tokens kalt 6.7s, identisch 0.4s -- aber mit EINEM neuen Spruch
    # wieder 4.4s, weil sich vorn bei jedem Aufruf etwas aenderte (Uhrzeit,
    # Personen-Infos je nach Verlauf, und der Verlauf rutschte Spruch fuer
    # Spruch). Jetzt: Veraenderliches in einen Hinweis direkt VOR den letzten
    # Spruch, und der Verlauf rueckt nur in Bloecken weiter.
    _PROMPT_BLOCK = 10

    _ERWISCHT_RE = re.compile(
        r"^\W*(?:[\wäöüß]{1,6}[,!]\s+)?da\s+(?:hast\s+du|haste)\s+mich\s+(?:[\wäöüß]+\s+){0,5}?"
        r"erwischt(?:,\s*[\wäöüß]+)?\s*[!.]\s*", re.I)

    _WIEDERHOL_RE = re.compile(
        r"noch ?mal (sagen|wiederholen|kommen)|nochmal\b.*\bsagen|wiederhol|"
        r"was hast du (gesagt|da gesagt)|(hab|habe) (dich|das) nicht (verstanden|mitbekommen)|"
        r"sag das (noch ?mal|bitte noch ?mal)|wie bitte", re.I)

    _WOCHENTAGE = ("Montag", "Dienstag", "Mittwoch", "Donnerstag",
                   "Freitag", "Samstag", "Sonntag")
    _MONATE = ("Januar", "Februar", "März", "April", "Mai", "Juni", "Juli",
               "August", "September", "Oktober", "November", "Dezember")

    @classmethod
    def _jetzt_satz(cls, n: "datetime | None" = None) -> str:
        """Datum/Uhrzeit fuer den Prompt. Ohne das kennt das Modell nur seinen
        Trainingsstand -- am 24.09.2026 suchte es deshalb nach "Fussball heute
        Abend 24. Mai 2024" (User-Frage: "hat Robert keine aktuelle Zeit?").
        Bewusst ohne Sekunden: der Wert landet sonst bei jedem Aufruf anders im
        Prompt, was das Zwischenspeichern auf der Ollama-Seite stoert."""
        n = n or datetime.now()
        return (f"Jetzt ist {cls._WOCHENTAGE[n.weekday()]}, der {n.day}. "
                f"{cls._MONATE[n.month - 1]} {n.year}, {n.hour}:{n.minute:02d} Uhr.")

    # Raum-Hinweis (2026-09-28): Persona sagt "CB-Kanal 74", Robert funkt aber
    # auch auf Freenet -- dort stimmte seine Selbstverortung nicht. Eigene
    # Texte je Raum: voice.bot.raum_hinweise = {"Raumname": "Text"}.
    def _raum_hinweis(self, bot: dict, raum: str) -> str:
        if not raum:
            return ""
        eigene = bot.get("raum_hinweise") or {}
        if isinstance(eigene, dict) and eigene.get(raum):
            return str(eigene[raum]).strip()
        low = raum.lower()
        if "freenet" in low:
            return ("Dieser Verlauf läuft gerade auf FREENET Kanal 3 (149 MHz, Jedermannfunk), "
                    "nicht auf CB-Kanal 74. Die Leute hier hören dich über Freenet; "
                    "sag also nicht, du wärst auf Kanal 74.")
        if "ch74" in low or "kanal74" in low or low.endswith("74"):
            return "Dieser Verlauf läuft auf CB-Kanal 74."
        return ""

    # ── Tagesrueckblick (02.10.) ────────────────────────────────────────────
    # Nachts eine Zusammenfassung des Vortags aus dem Archiv bauen, damit
    # Robert auf "was war gestern los?" antworten kann. Themenorientiert:
    # die Sprecher-Zuordnung im CB-Kanal ist zu unsicher fuer "wer sagte was".

    def _rueckblick_laden(self):
        try:
            d = json.loads(self._rueckblick_pfad.read_text(encoding="utf-8"))
            if isinstance(d.get("tage"), dict):
                self._rueckblick = d
        except Exception:
            self._rueckblick = {"tage": {}}

    def _rueckblick_speichern(self):
        try:
            tmp = self._rueckblick_pfad.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._rueckblick, ensure_ascii=False, indent=1),
                           encoding="utf-8")
            tmp.replace(self._rueckblick_pfad)
        except Exception as e:
            log.warning("Tagesrückblick nicht gespeichert: %s", e)

    def _rb_tage(self, gruppe: str = "") -> dict:
        """Rueckblicke einer Gruppe (03.11.): Standardgruppe wie bisher unter
        "tage", benannte Gruppen unter "gruppen"[g]["tage"]."""
        if not gruppe:
            return self._rueckblick.setdefault("tage", {})
        return (self._rueckblick.setdefault("gruppen", {})
                .setdefault(gruppe, {}).setdefault("tage", {}))

    def _rb_raeume(self, gruppe: str) -> tuple[list, list]:
        """(Raeume der Gruppe, auszuschliessende Raeume). Standardgruppe ohne
        Raumliste = alle Raeume ausser denen benannter Gruppen."""
        gr = self._gruppen()
        if gruppe:
            return gr.get(gruppe) or ["\0keiner"], []
        return gr[""], [r for g, rs in gr.items() if g for r in rs]

    def _rueckblick_zeilen(self, datum: str, rooms: list, ausser: list = ()) -> list[str]:
        """Durchsagen eines Tages als 'HH:MM Name: Text' (Name nur bei sicherer
        Sprecher-Erkennung, sonst '?')."""
        import sqlite3
        from frn_archive import DB_PATH
        t0 = datetime.strptime(datum, "%Y-%m-%d").timestamp()
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
        try:
            rows = con.execute(
                "SELECT timestamp, room, callsign, sprecher, text FROM transmissions "
                "WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp",
                (t0, t0 + 86400)).fetchall()
        finally:
            con.close()
        zeilen = []
        for ts, room, cs, sp, tx in rows:
            tx = (tx or "").strip()
            if (rooms and room not in rooms) or room in ausser:
                continue
            if len(re.findall(r"\w+", tx)) < 3:
                continue
            wer = cs or "?"
            if sp:
                try:
                    j = json.loads(sp)
                    if j.get("ergebnis") == "treffer" and j.get("name"):
                        wer = j["name"]
                except (ValueError, AttributeError):
                    pass
            zeilen.append(f"{datetime.fromtimestamp(ts):%H:%M} {wer}: {tx[:400]}")
        return zeilen

    _HG_AUSWEICH = ("gemini", "mistral", "ollama_cloud", "grok", "openrouter", "openai")

    @staticmethod
    def _zeilen_norm(text: str) -> list:
        """Nichtleere Zeilen mit Uhrzeiten/Zahlen herausgerechnet (zum Vergleichen)."""
        out = []
        for z in text.splitlines():
            if z.strip():
                out.append((z, re.sub(r"\d{1,2}[:.]\d{2}|\d+", "", z).strip(" -*•").lower()))
        return out

    def _text_entartet(self, text: str) -> bool:
        """Schleife im Modell: viele Zeilen sind (bis auf Uhrzeiten) dieselbe."""
        z = self._zeilen_norm(text)
        if len(z) < 5:
            return False
        haeufig = max(collections.Counter(n for _, n in z).values())
        return haeufig / len(z) >= 0.4

    def _text_entdoppelt(self, text: str) -> str:
        """Jede (bis auf Uhrzeiten) gleiche Zeile nur einmal behalten."""
        gesehen, out = set(), []
        for z, n in self._zeilen_norm(text):
            if n not in gesehen:
                gesehen.add(n)
                out.append(z)
        return "\n".join(out)

    async def _ollama_text(self, bot: dict, system: str, prompt: str,
                           num_predict: int = 600, als_json: bool = False) -> str:
        """Hintergrundjobs (Rueckblick, Nachgang, Plaene): zuerst die GPU-Box;
        antwortet sie nicht (Fehler oder leer), springt der Ausweich ein
        (voice.bot.hintergrund_ausweich + hintergrund_ausweich_modell, Admin:
        KI-Dienste). Ohne Ausweich oder ohne dessen Schluessel wie bisher."""
        fehler = None
        rest = ""
        try:
            text = await self._ollama_text_box(bot, system, prompt, num_predict, als_json)
            if text and not (not als_json and self._text_entartet(text)):
                return text
            if text:        # Wiederholungsschleife: Ausweich versuchen, sonst entdoppelt behalten
                log.warning("Hintergrundjob: GPU-Box-Text wiederholt sich (%d Zeichen) -- als Fehler gewertet",
                            len(text))
                rest = self._text_entdoppelt(text)
        except Exception as e:
            fehler = e
        an = (bot.get("hintergrund_ausweich") or "").strip().lower()
        sk = self._KETTE_SCHLUESSEL.get(an)
        if an in self._HG_AUSWEICH and sk and (bot.get(sk) or "").strip():
            b = {k: v for k, v in bot.items() if k != "kette"}
            modell = (bot.get("hintergrund_ausweich_modell") or "").strip()
            if modell:
                b[self._KETTE_FELD[an]] = modell
            fn = {"gemini": self._llm_gemini, "mistral": self._llm_mistral,
                  "ollama_cloud": self._llm_ollama_cloud, "grok": self._llm_grok,
                  "openrouter": self._llm_openrouter, "openai": self._llm_openai}[an]
            sys2 = system + ("\n\nAntworte ausschließlich mit gültigem JSON, ohne weiteren Text."
                             if als_json else "")
            log.warning("Hintergrundjob: GPU-Box %s -- Ausweich %s",
                        f"Fehler: {str(fehler)[:80]}" if fehler else "ohne Antwort", self._KETTE_NAME[an])
            try:
                text = await asyncio.wait_for(fn(b, sys2, [{"role": "user", "content": prompt}]), 150)
            except Exception as e:
                text = ""
                log.warning("Hintergrundjob-Ausweich %s: %s", self._KETTE_NAME[an], e)
            if text and not (not als_json and self._text_entartet(text)):
                return text.strip()
            if text:
                rest = rest or self._text_entdoppelt(text)
        if rest:
            return rest.strip()
        if fehler:
            raise fehler
        return ""

    async def _ollama_text_box(self, bot: dict, system: str, prompt: str,
                               num_predict: int = 600, als_json: bool = False) -> str:
        """Einfacher Ollama-Aufruf ohne Tools (Zusammenfassungen). Gleiches
        Modell und Kontextfenster wie Robert, damit nichts neu geladen wird."""
        ar = self.cfg.get("voice", {}).get("auto_reply", {})
        url = (bot.get("ollama_url") or ar.get("ollama_url")
               or "http://127.0.0.1:11434").rstrip("/")
        optionen = {"num_predict": num_predict, "temperature": 0.2,
                    "repeat_penalty": 1.15}      # gegen Wiederholungsschleifen (Rueckblick 07.12.)
        num_ctx = int(bot.get("ollama_num_ctx", 0) or 0)
        if num_ctx > 0:
            optionen["num_ctx"] = num_ctx
        body = {"model": bot.get("ollama_model") or "qwen3:14b",
                "messages": [{"role": "system", "content": system},
                             {"role": "user", "content": prompt}],
                "stream": False, "think": False, "options": optionen,
                "keep_alive": bot.get("ollama_keep_alive", 0)}
        if als_json:
            body["format"] = "json"
        timeout = aiohttp.ClientTimeout(total=300)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(f"{url}/api/chat", json=body,
                                 headers=self._ollama_headers(bot.get("ollama_token"))) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"Ollama HTTP {resp.status}: {(await resp.text())[:120]}")
                data = await resp.json()
        return ((data.get("message") or {}).get("content") or "").strip()

    _RB_SYSTEM = (
        "Du fasst Mitschriften eines CB-Funk-Kanals (Kanal 74, Eickelborn/Lippstadt) "
        "zusammen. Die Mitschriften stammen aus automatischer Spracherkennung und "
        "enthalten Hörfehler und Wortsalat: ignoriere Unverständliches, rate nichts "
        "dazu und erfinde nichts. 'Robert' ist der KI-Funker selbst. Namen nur "
        "nennen, wenn sie im Text eindeutig fallen. Schreib auf Deutsch, sachlich, "
        "ohne Einleitung.")

    async def _rueckblick_bauen(self, datum: str, gruppe: str = "") -> str | None:
        """Baut den Rueckblick fuer datum; None bei Erfolg, sonst Fehlertext."""
        if self._rueckblick_laeuft:
            return "läuft schon"
        self._rueckblick_laeuft = True
        try:
            rooms, ausser = self._rb_raeume(gruppe)
            bot = self._bot_cfg(raum=rooms[0] if gruppe else "")
            zeilen = await asyncio.to_thread(self._rueckblick_zeilen, datum,
                                             rooms, ausser)
            rb_system = self._RB_SYSTEM if not gruppe else self._RB_SYSTEM.replace(
                "eines CB-Funk-Kanals (Kanal 74, Eickelborn/Lippstadt)",
                f"einer Funkrunde ({', '.join(rooms)})")
            if len(zeilen) < 5:
                return f"zu wenig Funkverkehr am {datum} ({len(zeilen)} Durchsagen)"
            # Bloecke von ~6000 Zeichen: passt auch in kleine Kontextfenster
            bloecke, akt = [], []
            for z in zeilen:
                if akt and sum(len(x) for x in akt) + len(z) > 6000:
                    bloecke.append(akt)
                    akt = []
                akt.append(z)
            bloecke.append(akt)
            notizen = []
            for b in bloecke:
                von, bis = b[0][:5], b[-1][:5]
                n = await self._ollama_text(bot, rb_system,
                    f"Funkmitschrift {von}–{bis} Uhr:\n" + "\n".join(b) +
                    "\n\nNotiere stichpunktartig die Gesprächsthemen dieses Abschnitts "
                    "(je Punkt ein kurzer Satz, mit Uhrzeit, wer beteiligt war, falls "
                    "klar). Höchstens 8 Punkte. Nur Belangloses (Grüße, Rapporte) weglassen.",
                    num_predict=500)
                if n:
                    notizen.append(f"[{von}–{bis}]\n{n}")
            if not notizen:
                return "Modell lieferte keine Notizen"
            d = datetime.strptime(datum, "%Y-%m-%d")
            tag = f"{self._WOCHENTAGE[d.weekday()]}, {d:%d.%m.%Y}"
            text = await self._ollama_text(bot, rb_system,
                f"Notizen zum Funktag {tag}:\n\n" + "\n\n".join(notizen) +
                "\n\nSchreib daraus einen Tagesrückblick: höchstens 10 Stichpunkte, "
                "die wichtigsten und auffälligsten Themen zuerst, jeweils mit ungefährer "
                "Tageszeit (morgens/mittags/nachmittags/abends) und den Beteiligten, "
                "wenn bekannt. Fasse zusammen: Übernimm die Notizen nicht Zeile für Zeile "
                "und wiederhole keinen Punkt. Am Ende eine Zeile 'Dabei: ' mit den Namen, die "
                "eindeutig auf dem Kanal waren.",
                num_predict=700)
            if not text:
                return "Modell lieferte keinen Rückblick"
            tage = self._rb_tage(gruppe)
            tage[datum] = {"gebaut": time.time(), "durchsagen": len(zeilen), "text": text}
            behalten = max(1, int(bot.get("rueckblick_tage", 30) or 30))
            for k in sorted(tage)[:-behalten]:
                del tage[k]
            self._rueckblick_speichern()
            log.info("Tagesrückblick %s%s gebaut (%d Durchsagen, %d Blöcke)",
                     datum, f" [{gruppe}]" if gruppe else "", len(zeilen), len(bloecke))
            # Pläne aus dem Funkverkehr (Spielwiese: schon nach jedem Gespräch)
            # Im echten Funk nur auf Wunsch (voice.bot.plaene_im_funk): dort wurden
            # Zusagen an Menschen ("morgen Fussball gucken" 27.11., Robert nickte ab)
            # als Verabredung gemerkt und von Robert spaeter als eigene Erinnerung erzaehlt.
            if (self._spiel_cfg().get("raum") not in rooms
                    and bot.get("plaene_im_funk", False)):
                await self._plaene_extrahieren(gruppe, zeilen,
                                               datetime.strptime(datum, "%Y-%m-%d"), bot)
            return None
        except Exception as e:
            log.warning("Tagesrückblick %s%s fehlgeschlagen: %s", datum,
                        f" [{gruppe}]" if gruppe else "", e)
            return str(e)
        finally:
            self._rueckblick_laeuft = False

    async def _rueckblick_loop(self):
        """Ab der eingestellten Uhrzeit den Vortag bauen, falls er fehlt;
        bei Fehlschlag alle 15 Min. erneut."""
        await asyncio.sleep(60)
        while True:
            try:
                # Je Gruppe (03.11.); Zeit global, an/aus nach dem ersten Raum
                for gruppe, g_raeume in self._gruppen().items():
                    bot = self._bot_cfg(raum=g_raeume[0] if gruppe and g_raeume else "")
                    if not bot.get("rueckblick_enabled"):
                        continue
                    try:
                        hh, mm = (int(x) for x in str(bot.get("rueckblick_zeit") or "03:00").split(":")[:2])
                    except ValueError:
                        hh, mm = 3, 0
                    jetzt = datetime.now()
                    gestern = (jetzt - timedelta(days=1)).strftime("%Y-%m-%d")
                    if (jetzt.hour, jetzt.minute) >= (hh, mm) \
                            and gestern not in self._rb_tage(gruppe):
                        fehler = await self._rueckblick_bauen(gestern, gruppe)
                        if fehler and fehler.startswith("zu wenig"):
                            self._rb_tage(gruppe)[gestern] = {
                                "gebaut": time.time(), "durchsagen": 0,
                                "text": "Kaum Funkverkehr an diesem Tag."}
                            self._rueckblick_speichern()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Tagesrückblick-Schleife")
            await asyncio.sleep(900)

    # ── Nachrichten ausrichten (02.10.) ─────────────────────────────────────
    # Annahme seit 08.10. im Nachgang (_nachgang_auswerten): Robert sagt im
    # Gespraech einfach zu, danach wird der Ausschnitt in Ruhe ausgewertet.
    # Zustellung: sobald der Empfaenger auf dem Kanal auftaucht, in der
    # naechsten Pause.
    def _nachrichten_laden(self):
        try:
            d = json.loads(self._nachrichten_pfad.read_text(encoding="utf-8"))
            self._nachrichten = [n for n in d.get("nachrichten", []) if isinstance(n, dict)]
            # "plan" gilt nur fuer einen laufenden Zustell-Lauf -- nach einem
            # Neustart haengte eine Nachricht sonst fuer immer (2026-10-19)
            for n in self._nachrichten:
                n.pop("plan", None)
        except Exception:
            self._nachrichten = []

    def _nachrichten_speichern(self):
        try:
            tmp = self._nachrichten_pfad.with_suffix(".tmp")
            tmp.write_text(json.dumps({"nachrichten": self._nachrichten}, ensure_ascii=False,
                                      indent=1), encoding="utf-8")
            tmp.replace(self._nachrichten_pfad)
        except Exception as e:
            log.warning("Nachrichten nicht gespeichert: %s", e)

    @staticmethod
    def _namen_norm(n: str) -> str:
        n = (n or "").strip().lower()
        for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
            n = n.replace(a, b)
        return n

    def _bekannte_namen(self, bot: dict) -> list[str]:
        namen = [m.get("name", "").strip() for m in (bot.get("memory") or [])
                 if isinstance(m, dict)]
        namen += list((getattr(self, "_speaker_enrollments", None) or {}).keys())
        return sorted({n for n in namen if n and n.lower() != (bot.get("name") or "robert").lower()})

    # ── Nachricht in einen anderen Raum (19.12.) ────────────────────────────
    # "Robert, sag mal im Freenet …" / "frag mal auf Kanal 74, …": Zustellung im
    # Zielraum (gleiche Gruppe), bei einer Frage geht die erste Antwort dort
    # als Nachricht zurueck in den Herkunftsraum.
    _NG_RAUM_RE = re.compile(r"ausricht|\bricht\w*\b[^.!?]{0,100}\baus\b|\bsag|\bfrag|bescheid|gr[üu](?:ß|ss)|\bmeld|erz[äa]hl|bestell", re.I)
    _RAUM_NACHRICHT_H = 6           # ohne Empfaengernamen verfaellt sie nach 6 h
    _RAUM_ANTWORT_S = 120           # so lange wartet eine Frage auf Antwort

    def _raum_sprechname(self, raum: str) -> str:
        teil = (raum or "").split("-")[-1].strip()
        m = re.fullmatch(r"(?i)ch\s*(\d+)", teil)
        return f"Kanal {m.group(1)}" if m else (teil or raum)

    def _raum_muster(self, raum: str):
        teil = (raum or "").split("-")[-1].strip().lower()
        muster = [re.escape(raum.lower()), re.escape(teil)]
        m = re.fullmatch(r"ch\s*(\d+)", teil)
        if m:
            muster.append(rf"(?:kanal|channel|ch|c\.?\s?h\.?)\s*{m.group(1)}\b")
        if "freenet" in teil:
            muster.append(r"fr(?:ee|ei|i)\s*-?\s*net")
        robert = self.cfg.get("voice", {}).get("bot", {})
        for a in (self._raum_werte(robert, raum).get("ansprache") or []):
            if str(a).strip():
                muster.append(re.escape(str(a).strip().lower()))
        return re.compile(r"\b(?:" + "|".join(muster) + r")", re.I)

    def _ziel_raeume(self, room_name: str) -> list[str]:
        """Andere Raeume derselben Gruppe, in denen Robert sprechen darf."""
        robert = self.cfg.get("voice", {}).get("bot", {})
        alle = list(robert.get("rooms") or []) or [r.name for r in self.rooms.values()]
        g = self._gruppe_von(room_name)
        return [r for r in dict.fromkeys(alle)
                if r and r != room_name and self._gruppe_von(r) == g]

    def _raum_im_text(self, text: str, room_name: str) -> str:
        """Genannter anderer Raum (gleiche Gruppe) oder ""."""
        for r in self._ziel_raeume(room_name):
            if self._raum_muster(r).search(text or ""):
                return r
        return ""

    def _raum_auftrag(self, text: str, room_name: str) -> str:
        """Bitte, in einem anderen Raum etwas zu sagen/fragen -> Zielraum."""
        if not self._NG_RAUM_RE.search(text or ""):
            return ""
        return self._raum_im_text(text, room_name)

    async def _spontan_senden(self, room, room_name: str, text: str, art: str,
                              warten_s: float = 300) -> bool:
        """In der naechsten Funkpause einen festen Satz senden, mit derselben
        Buchfuehrung wie eine normale Antwort."""
        _BOT_RAUM.set(room_name)    # nur als eigener Task aufgerufen
        ende = time.time() + warten_s
        while time.time() < ende:
            await asyncio.sleep(2)
            if (time.time() - self._raum_eingang.get(room_name, 0) >= self._BEGRUESSUNG_PAUSE_S
                    and room_name not in self._bot_busy):
                break
        else:
            return False
        bot = self._bot_cfg()
        if not bot.get("enabled"):
            return False
        self._bot_busy.add(room_name)
        try:
            stimmung = self._emotion_liste(bot)[0] if bot.get("emotion_auto") else ""
            t0 = time.time()
            ok = await self._auto_send_voice(room, text, stimmung or bot.get("speaker") or "default")
            t1 = time.time()
            if not ok:
                return False
            self._bot_last_reply[room_name] = t1
            self._nachgang_planen(room_name, t0)
            self._bot_protokoll(room_name, t0, t1, text, art, t0)
            self._bot_tx_merken(room_name, t0, t1, text, bot.get('name') or 'Robert')
            self._hist_insert(self._room_hist.setdefault(room_name, []),
                              (t1, f"{bot.get('name') or 'Robert'} (du)", text),
                              max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
            self._bot_state_merken()
            log.info("[%s] %s: %s", room_name, art, text)
            return True
        except Exception as e:
            log.warning("[%s] %s fehlgeschlagen: %s", room_name, art, e)
            return False
        finally:
            self._bot_busy.discard(room_name)

    # ── Nachgang (08.10.) ───────────────────────────────────────────────────
    # Auftraege ("richte aus", "merk dir") nicht mehr live per Muster/Werkzeug
    # erkennen, sondern nach dem Gespraech in Ruhe aus dem ganzen Ausschnitt
    # (inkl. Roberts Antworten) herausziehen. Ein Modell-Aufruf je Gespraech.
    _NACHGANG_RUHE_S = 90
    _NACHGANG_SYSTEM = (
        "Du wertest mitgeschriebene CB-Funkgespräche aus, an denen der KI-Funker Robert "
        "beteiligt war. Jede Zeile ist 'Name: Text'; 'Funker' heißt Sprecher unbekannt, "
        "'Robert (du)' ist Robert selbst. Der Text stammt aus der Spracherkennung und kann "
        "Hörfehler enthalten. Erfinde nichts.")
    _NACHGANG_AUFGABE = (
        "Antworte NUR mit JSON: {\"auftraege\": [{\"art\": \"ausrichten\" oder \"merken\", "
        "\"an\": Vorname oder null, \"von\": Vorname oder null, \"text\": Satz}]}.\n"
        "ausrichten: jemand bittet Robert, einer anderen Person etwas zu sagen, auszurichten, "
        "Bescheid zu geben oder Grüße zu bestellen. an ist diese Person, von der Bittende "
        "(null wenn unbekannt; 'Funker' ist kein Name). text ist der Satz, den Robert der "
        "Person später sagt: indirekte Rede, ohne Anrede, mit dem Vornamen des Absenders oder "
        "'jemand aus der Runde'. Was der Absender über sich sagt, steht mit seinem Namen; was "
        "er über den Empfänger sagt, in Du-Form; was er über Robert sagt ('du funktionierst wieder', "
        "'du bist zurück'), in Ich-Form, denn Robert spricht den Satz selbst.\n"
        "merken: jemand bittet Robert, sich selbst etwas zu merken. text ist nur der Inhalt "
        "als ein Satz mit Namen, Zeitangaben wörtlich; an und von sind null. Betrifft die Notiz "
        "einen Termin oder etwas Zeitlich-Begrenztes (Geburtstag, Feier, Urlaub, Arzt), setze "
        "bis auf dessen letzten Tag als \"JJJJ-MM-TT\" (Datum nach 'Heute ist'); sonst null.\n"
        "Nicht aufnehmen: Nachrichten, die Robert selbst gerade zugestellt hat (seine Zeile "
        "beginnt mit 'X, ich soll dir was ausrichten'), Beleidigendes oder Bedrohliches, "
        "bloßes Grüßen in die Runde, die Bitte, jemanden zu begrüßen, der gerade selbst im Gespräch spricht oder von Robert schon begrüßt wurde. Gibt es nichts davon, antworte {\"auftraege\": []}.")

    # Vorpruefung ohne Modell: ohne passendes Wort im Ausschnitt gibt es nichts
    # zu tun (das Modell erfand sonst Notizen aus Belanglosem).
    _NG_NACHRICHT_RE = re.compile(
        r"ausricht|\bricht\w*\b[^.!?]{0,100}\baus\b|gr[üu](?:ß|ss)|bestell|bescheid|"
        r"\bsag\w*\s+(?:\S+\s+){0,2}(?:dem|der|ihm|ihr)\b|\b(?:dem|der)\s+\w+\s+(?:\S+\s+){0,2}sag", re.I)
    _NG_ZURUECK_RE = re.compile(r"zur[üu]ck|gleichfalls|ebenso|erwider|\b(?:ihm|ihr)\s+(?:\S+\s+){0,2}gr[üu]|"
                                r"gr[üu](?:ß|ss)\w*\s+(?:\S+\s+){0,2}(?:ihn|sie)\b", re.I)
    _NG_NOTIZ_RE = re.compile(r"\bmerk|vergiss\w*\s+nicht|notier|aufschreib|schreib\w*\s+(?:dir|das)\s+auf", re.I)
    _NG_ZUSTELLUNG_RE = re.compile(r"^(\w+), ich soll dir (?:aus [^:]{1,40}? )?was ausrichten")

    def _nachgang_planen(self, room_name: str, t: float) -> None:
        """Nach jeder Sendung von Robert: Auswertung, sobald 90 s Ruhe ist."""
        st = self._nachgang.get(room_name)
        if st is None:
            self._nachgang[room_name] = {"start": t, "letzte": t}
            asyncio.create_task(self._nachgang_lauf(room_name))
        else:
            st["letzte"] = max(st["letzte"], t)

    async def _nachgang_lauf(self, room_name: str) -> None:
        try:
            while True:
                st = self._nachgang[room_name]
                warte = st["letzte"] + self._NACHGANG_RUHE_S - time.time()
                if warte <= 0:
                    break
                await asyncio.sleep(warte)
            st = self._nachgang.pop(room_name)
            _BOT_KONTEXT.set("")      # gilt nur fuer diesen Task
            _BOT_RAUM.set(room_name)
            await self._nachgang_auswerten(room_name, st["start"])
        except Exception as e:
            self._nachgang.pop(room_name, None)
            log.warning("[%s] Nachgang fehlgeschlagen: %s", room_name, e)

    async def _nachgang_auswerten(self, room_name: str, start: float,
                                  zeilen: list | None = None, speichern: bool = True) -> dict:
        """Zieht Auftraege aus dem Gespraech seit start. zeilen/speichern fuer Tests."""
        bot = self._bot_cfg()
        if not (bot.get("nachrichten_enabled", True) or bot.get("notebook_enabled")):
            return {}
        if zeilen is None:
            ab = max(start - 120, self._nachgang_bis.get(room_name, 0.0) - 30)
            zeilen = [(t, w, x) for t, w, x in self._room_hist.get(room_name, []) if t >= ab]
            self._nachgang_bis[room_name] = time.time()
        if len(zeilen) < 2:
            return {}
        ausschnitt = "\n".join(f"{w}: {x}" for _t, w, x in zeilen)[-6000:]
        bot_namen = self._bot_namen_alle()
        # Auftraege gelten nur, wenn die Bitte an Robert geht: sein Name steht in
        # der Zeile, oder sie folgt direkt auf eine Sendung von ihm. (Mit Susi:
        # an einen der beiden; wer gemeint war, stellt spaeter auch zu.)
        an_robert, an_bot = [], {}
        for i, (_t, w, x) in enumerate(zeilen):
            if w.endswith("(du)"):
                continue
            genannt = [n for n in bot_namen if n.lower() in x.lower()]
            if not genannt and i > 0 and zeilen[i - 1][1].endswith("(du)"):
                genannt = [zeilen[i - 1][1][:-5]]
            if genannt:
                an_robert.append(x)
                if self._NG_NACHRICHT_RE.search(x):
                    an_bot[genannt[0]] = True
        zusteller = self._bot_ids()[bot_namen.index(next(iter(an_bot)))] \
            if len(an_bot) == 1 and next(iter(an_bot)) in bot_namen else ""
        will_nachricht = bot.get("nachrichten_enabled", True) and any(
            self._NG_NACHRICHT_RE.search(x) for x in an_robert)
        will_notiz = bot.get("notebook_enabled") and any(self._NG_NOTIZ_RE.search(x) for x in an_robert)
        # Bitte fuer einen anderen Raum (19.12.)
        raum_ziele = list(dict.fromkeys(r for x in an_robert for r in [self._raum_auftrag(x, room_name)] if r)) \
            if bot.get("nachrichten_enabled", True) else []
        if raum_ziele:
            will_nachricht = True
        # Gerade zugestellt: X bekam eine Nachricht von Y. Schickt X direkt danach
        # etwas zurueck, geht das an Y (in der Mitschrift steht X oft als "Funker").
        zugestellt_von, rueckgruss = {}, []
        for i, (_t, w, x) in enumerate(zeilen):
            mz = self._NG_ZUSTELLUNG_RE.match(x) if w.endswith("(du)") else None
            if not mz:
                continue
            for a in self._nachrichten:
                if a.get("zugestellt") and a.get("von") and \
                        self._namen_norm(a.get("an", "")) == self._namen_norm(mz.group(1)):
                    zugestellt_von[self._namen_norm(a["von"])] = mz.group(1)
                    if i + 1 < len(zeilen) and not zeilen[i + 1][1].endswith("(du)") \
                            and self._NG_ZURUECK_RE.search(zeilen[i + 1][2]):
                        rueckgruss.append((a["von"], mz.group(1)))
                        will_nachricht = bot.get("nachrichten_enabled", True)
        if not (will_nachricht or will_notiz):
            log.info("[%s] Nachgang: kein Auftrag an Robert (%d Zeilen)", room_name, len(zeilen))
            return {}
        namen = ", ".join(self._bekannte_namen(bot)) or "-"
        raum_zusatz = ""
        if raum_ziele:
            liste = "; ".join(f"\"{r}\" ({self._raum_sprechname(r)})" for r in self._ziel_raeume(room_name))
            raum_zusatz = (
                "\nAndere Räume: " + liste + ". Soll Robert etwas in einem dieser Räume sagen oder "
                "dort jemanden etwas fragen, ist art \"ausrichten\" mit \"raum\": genauer Raumname "
                "aus der Liste und \"frage\": true, wenn dort eine Frage gestellt werden soll (sonst "
                "false). an ist dann die Person dort oder null, wenn es an alle dort geht. text ist "
                "der Satz, den Robert dort sagt, mit dem Vornamen des Absenders; eine Frage als Frage "
                "in indirekter Rede ('Jörg möchte wissen, wer …'). Was Robert selbst betrifft, in "
                "Ich-Form. Bei allen anderen Aufträgen fehlt raum.")
        system = self._NACHGANG_SYSTEM
        if len(bot_namen) > 1:
            alle = " oder ".join(bot_namen)
            system = system.replace("der KI-Funker Robert", f"die KI-Funker {alle}").replace(
                "'Robert (du)' ist Robert selbst", "Namen mit '(du)' sind die KI-Funker selbst")
        roh = await self._ollama_text(
            bot, system,
            f"Heute ist {self._WOCHENTAGE[datetime.now().weekday()]}, {datetime.now():%d.%m.%Y}.\n\n"
            f"Gespräch:\n{ausschnitt}\n\nNamen, die auf dem Kanal vorkommen: {namen}\n\n"
            + (self._NACHGANG_AUFGABE if len(bot_namen) < 2 else
               self._NACHGANG_AUFGABE.replace("bittet Robert", f"bittet {' oder '.join(bot_namen)}"))
            + raum_zusatz,
            num_predict=500, als_json=True)
        d = json.loads(roh or "{}")
        auftraege = [x for x in (d.get("auftraege") or []) if isinstance(x, dict)]
        nachr = [dict(x, satz=x.get("text")) for x in auftraege
                 if str(x.get("art") or "").lower().startswith("ausricht")]
        notizen = [(x.get("text"), x.get("bis")) for x in auftraege
                   if str(x.get("art") or "").lower().startswith("merk")]
        for an_r, von_r in rueckgruss:
            if not any(self._namen_norm(str(n.get("an") or "")) == self._namen_norm(an_r) for n in nachr):
                nachr.append({"an": an_r, "von": von_r, "satz": f"{von_r} schickt dir die Grüße zurück."})
        erg = {"nachrichten": [], "notizen": []}
        jetzt = time.time()
        if will_nachricht:
            for n in nachr:
                an = str(n.get("an") or "").strip()
                an = {"Joerg": "Jörg"}.get(an, an)
                von = str(n.get("von") or "").strip()
                von = {"Joerg": "Jörg", "Funker": ""}.get(von, von)
                satz = re.sub(r"\s+", " ", str(n.get("satz") or "")).strip()
                if not von:
                    von = zugestellt_von.get(self._namen_norm(an), "")
                satz = re.sub(r"\b(?:[Dd]er |[Ee]in )?Funker\b", von or "jemand aus der Runde", satz)
                satz = re.sub(r"\b[Jj]emand aus der Runde\b", von, satz) if von else satz
                satz = satz.replace("Joerg", "Jörg")
                if an:
                    satz = re.sub(rf"^{re.escape(an)}\W+", "", satz)
                satz = satz[:1].upper() + satz[1:]
                # Zielraum (19.12.): nur ein anderer Raum derselben Gruppe
                zr = str(n.get("raum") or "").strip() if raum_ziele else ""
                if zr and zr not in self._ziel_raeume(room_name):
                    zr = self._raum_im_text(zr, room_name)
                if zr and an.lower() in ("funker", "jemand", "alle", "runde", "null", "none"):
                    an = ""
                if zr and not an:
                    if len(satz) < 3:
                        continue
                elif not re.fullmatch(r"[A-Za-zÄÖÜäöüß\- ]{2,30}", an) or len(satz) < 3 \
                        or an.lower() in ("funker", "jemand", "alle", "runde"):
                    continue
                an = an[:1].upper() + an[1:]
                if an and an.lower() in [n.lower() for n in bot_namen]:
                    continue
                # Empfaenger sendete gerade selbst: er ist da, eine Nachricht
                # (meist eine Grussbitte) waere nachtraeglich fehl am Platz.
                if not zr and zeilen and any(self._namen_norm(w) == self._namen_norm(an)
                                             and t >= zeilen[-1][0] - 180 for t, w, _x in zeilen):
                    log.info("Nachgang: Nachricht für %s verworfen (war gerade selbst auf dem Kanal)", an)
                    continue
                doppelt = any(
                    (a.get("zielraum") or "") == zr
                    and self._namen_norm(a.get("an", "")) == self._namen_norm(an)
                    and jetzt - float(a.get("ts") or 0) < 2 * 86400
                    and difflib.SequenceMatcher(None, a.get("satz", "").lower(), satz.lower(),
                                                autojunk=False).ratio() > 0.6
                    for a in self._nachrichten)
                if doppelt:
                    continue
                eintrag = {"id": f"{int(jetzt * 1000):x}{len(erg['nachrichten'])}", "ts": jetzt,
                           "raum": room_name, "an": an, "von": von, "satz": satz[:300],
                           "original": ausschnitt[-1500:], "zugestellt": None, "versuche": 0,
                           "bot": zusteller}
                if zr:
                    eintrag["zielraum"] = zr
                    eintrag["frage"] = bool(n.get("frage")) or satz.rstrip().endswith("?") \
                        or bool(re.search(r"\b(?:wissen|fragt|fragen|frag)\b", satz, re.I))
                erg["nachrichten"].append(eintrag)
                if speichern:
                    self._nachrichten.append(eintrag)
                    log.info("[%s] Nachgang: Nachricht für %s%s (von %s): %s",
                             room_name, an or "alle", f" in {zr}" if zr else "", von or "?", satz)
            if speichern and erg["nachrichten"]:
                self._nachrichten_speichern()
        if will_notiz:
            alte = [x.get("text", "") for x in (bot.get("notebook") or [])
                    if isinstance(x, dict) and jetzt - float(x.get("ts") or 0) < 14 * 86400]
            for t, bis in notizen:
                t = re.sub(r"\s+", " ", str(t or "")).strip()
                bis = str(bis or "").strip()
                try:
                    _d = datetime.strptime(bis, "%Y-%m-%d")
                    if not (datetime.now() - timedelta(days=1) <= _d <= datetime.now() + timedelta(days=400)):
                        bis = ""
                except ValueError:
                    bis = ""
                if len(t) < 8 or any(difflib.SequenceMatcher(None, t.lower(), a.lower(),
                                                              autojunk=False).ratio() > 0.6
                                     for a in alte):
                    continue
                alte.append(t)
                erg["notizen"].append(t)
                if speichern:
                    self._bot_save_note(t, bis=bis)
                    log.info("[%s] Nachgang: Notiz: %s%s", room_name, t, f" (gilt bis {bis})" if bis else "")
        if not (erg["nachrichten"] or erg["notizen"]):
            log.info("[%s] Nachgang: nichts zu tun (%d Zeilen)", room_name, len(zeilen))
        return erg

    _GRUSS_AN = r"(?:moin|hallo|morgen|guten\s+(?:morgen|tag|abend)|n'?abend|tach|servus|gr[üu](?:ß|ss)\s+dich|na)"

    def _nachrichten_pruefen(self, room, room_name: str, callsign: str, text: str,
                             ts: float, bot: dict) -> None:
        """Ist ein Empfaenger offener Nachrichten gerade auf dem Kanal?"""
        if time.time() - ts < self._BEGRUESSUNG_RUECKSTAU_S:
            self._raum_eingang[room_name] = time.time()
        # Zustellen darf der Bot, der die Nachricht angenommen hat (n["bot"]) --
        # nicht nur, wenn Robert an ist (2026-10-19 Review-Fund)
        aktiv = set()
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                if self._bot_cfg().get("enabled"):
                    aktiv.add(bid)
            finally:
                _BOT_KONTEXT.reset(tok)
        if not (aktiv and bot.get("nachrichten_enabled", True)):
            return
        rooms = bot.get("rooms") or []
        if rooms and room_name not in rooms:
            return
        jetzt = time.time()
        frist = float(bot.get("nachrichten_tage", 7)) * 86400
        vorher = len(self._nachrichten)
        self._nachrichten = [n for n in self._nachrichten
                             if (n.get("zugestellt") and jetzt - n["zugestellt"] < 3 * 86400)
                             or (not n.get("zugestellt") and jetzt - n.get("ts", 0) <
                                 (self._RAUM_NACHRICHT_H * 3600 if n.get("zielraum") and not n.get("an")
                                  else frist))]
        if len(self._nachrichten) != vorher:
            self._nachrichten_speichern()
        if jetzt - ts > self._BEGRUESSUNG_RUECKSTAU_S:
            return
        self._raum_antwort_pruefen(room_name, callsign, text, ts)
        low = self._namen_norm(text)
        cs = self._namen_norm(callsign)
        for n in self._nachrichten:
            if n.get("zugestellt") or n.get("plan") or ts < n.get("ts", 0) + 20:
                continue
            if jetzt < n.get("naechster", 0):
                continue
            # Nachricht fuer einen anderen Raum (19.12.) nur dort zustellen
            if n.get("zielraum") and n["zielraum"] != room_name:
                continue
            if n.get("zielraum") and not n.get("an"):
                nbid = n.get("bot") or ""
                zbid = nbid if nbid in self._bot_ids() else ""
                if zbid in aktiv and self._bot_raum_ok(zbid, room_name):
                    n["plan"] = True     # jemand ist dort auf Kanal: naechste Pause
                    asyncio.create_task(self._raumnachricht_zustellen(room, room_name, n, zbid))
                continue
            nbid = n.get("bot") or ""
            if (nbid if nbid in self._bot_ids() else "") not in aktiv:
                continue
            if not self._bot_raum_ok(nbid if nbid in self._bot_ids() else "", room_name):
                continue
            # Andere Funkrunde (Gruppe, 03.11.) kennt Absender und Empfaenger nicht
            if n.get("raum") and self._gruppe_von(n["raum"]) != self._gruppe_von(room_name):
                continue
            an = self._namen_norm(n["an"])
            sicher = (cs == an
                      or re.search(rf"\b(?:hier\s+(?:ist|spricht|sitzt)\s+(?:der\s+|die\s+)?|"
                                   rf"ich\s+bin(?:'?s)?\s+(?:der\s+|die\s+)?){re.escape(an)}\b", low)
                      or re.search(rf"\b{re.escape(an)}\s+hier\b", low))
            gruss = re.search(rf"\b{self._GRUSS_AN}\W+(?:\w+\W+)?{re.escape(an)}\b", low)
            if sicher or (not gruss and n.get("gegruesst") and ts - n["gegruesst"] < 120):
                # Alle offenen Nachrichten an diese Person als geplant markieren:
                # _nachricht_zustellen nimmt sie gesammelt mit. Sonst startete je
                # Nachricht ein eigener Lauf und sagte alles doppelt (2026-10-19).
                # Nur die, deren Bot an ist -- eine von Robert (aus) angenommene
                # liess sonst die ganze Zustellung als Robert scheitern, und
                # Susis Nachricht kam nie an (2026-10-19 Review-Fund)
                # Gleiche Pruefungen wie oben und nur derselbe Bot -- sonst
                # liefen Wartezeit/Raumgrenze ins Leere und eine fremde
                # Nachricht ging mit falscher Stimme raus (2026-10-19)
                zbid = nbid if nbid in self._bot_ids() else ""
                for m in self._nachrichten:
                    mbid = m.get("bot") or ""
                    if (not m.get("zugestellt") and not m.get("plan")
                            and self._namen_norm(m["an"]) == an
                            and (mbid if mbid in self._bot_ids() else "") == zbid
                            and (not m.get("raum") or self._gruppe_von(m["raum"])
                                 == self._gruppe_von(room_name))
                            and m.get("zielraum", room_name) == room_name
                            and ts >= m.get("ts", 0) + 20 and jetzt >= m.get("naechster", 0)):
                        m["plan"] = True
                asyncio.create_task(self._nachricht_zustellen(room, room_name, n["an"], zbid))
            elif gruss:
                n["gegruesst"] = ts      # begruesst -- ist er da, antwortet er gleich

    def _bot_raum_ok(self, bid: str, room_name: str) -> bool:
        """Darf dieser Bot in dem Raum sprechen (voice.bot/bots_weitere rooms)?"""
        tok = self._bot_im(bid)
        try:
            rooms = self._bot_cfg(raum=room_name).get("rooms") or []
        finally:
            _BOT_KONTEXT.reset(tok)
        return not rooms or room_name in rooms

    async def _nachricht_zustellen(self, room, room_name: str, an: str, bid: str = ""):
        _BOT_RAUM.set(room_name)    # gilt nur fuer diesen Task
        offen = [n for n in self._nachrichten
                 if not n.get("zugestellt") and n.get("plan")
                 and self._namen_norm(n["an"]) == self._namen_norm(an)
                 and ((n.get("bot") or "") if (n.get("bot") or "") in self._bot_ids() else "") == bid
                 and (not n.get("raum") or self._gruppe_von(n["raum"]) == self._gruppe_von(room_name))
                 and n.get("zielraum", room_name) == room_name]
        if not offen:
            return
        saetze = " Und: ".join(n["satz"].rstrip(".!?") + ("?" if n["satz"].rstrip().endswith("?") else ".")
                               for n in offen)
        herkunft = next((self._raum_sprechname(n["raum"]) for n in offen
                         if n.get("zielraum") and n.get("raum")), "")
        text = (f"{an}, ich soll dir aus {herkunft} was ausrichten: {saetze}" if herkunft
                else f"{an}, ich soll dir was ausrichten: {saetze}")
        tok = self._bot_im(bid)
        try:
            ok = await self._spontan_senden(room, room_name, text, "(Nachricht zugestellt)", 300)
        finally:
            _BOT_KONTEXT.reset(tok)
        self._zustellung_buchen(offen, ok, room_name)

    def _zustellung_buchen(self, offen: list, ok: bool, room_name: str) -> None:
        for n in offen:
            n.pop("plan", None)
            n.pop("gegruesst", None)
            if ok:
                n["zugestellt"] = time.time()
                n["zugestellt_raum"] = room_name
                if n.get("zielraum") and n.get("frage"):
                    n["antwort_bis"] = n["zugestellt"] + self._RAUM_ANTWORT_S
            else:
                n["versuche"] = n.get("versuche", 0) + 1
                n["naechster"] = time.time() + 300
        self._nachrichten_speichern()

    async def _raumnachricht_zustellen(self, room, room_name: str, n: dict, bid: str = ""):
        """Nachricht aus einem anderen Raum an alle hier (19.12.)."""
        _BOT_RAUM.set(room_name)    # gilt nur fuer diesen Task
        herkunft = self._raum_sprechname(n.get("raum") or "")
        satz = n["satz"].strip()
        text = (f"Eine Frage aus {herkunft}: {satz}" if n.get("frage")
                else f"Ich soll aus {herkunft} was ausrichten: {satz}")
        tok = self._bot_im(bid)
        try:
            ok = await self._spontan_senden(room, room_name, text, "(Nachricht aus anderem Raum)", 300)
        finally:
            _BOT_KONTEXT.reset(tok)
        self._zustellung_buchen([n], ok, room_name)

    def _raum_antwort_pruefen(self, room_name: str, callsign: str, text: str, ts: float) -> None:
        """Erste Antwort auf eine zugestellte Frage aus einem anderen Raum geht
        als Nachricht dorthin zurueck (an den Fragenden, sonst an alle)."""
        jetzt = time.time()
        for n in list(self._nachrichten):
            if not (n.get("zielraum") == room_name and n.get("frage") and n.get("zugestellt")
                    and not n.get("antwort") and jetzt < n.get("antwort_bis", 0)
                    and ts > n["zugestellt"] - 1):
                continue
            t = re.sub(r"\s+", " ", text or "").strip()
            if len(t.split()) < 2:
                continue
            n["antwort"] = t[:300]
            wer = callsign or "jemand"
            von = n.get("von") or ""
            zurueck = {"id": f"{int(jetzt * 1000):x}a", "ts": jetzt - 20, "raum": room_name,
                       "zielraum": n.get("raum") or "", "an": von, "von": callsign or "",
                       "satz": f"Auf die Frage hat {wer} geantwortet: {t[:250]}",
                       "original": t[:1500], "zugestellt": None, "versuche": 0,
                       "bot": n.get("bot") or "", "antwort_auf": n.get("id")}
            if zurueck["zielraum"]:
                self._nachrichten.append(zurueck)
                log.info("[%s] Antwort auf Frage aus %s (%s): %s", room_name,
                         zurueck["zielraum"], wer, t)
            self._nachrichten_speichern()
            return

    _RB_WOCHENTAG = {"montag": 0, "dienstag": 1, "mittwoch": 2, "donnerstag": 3,
                     "freitag": 4, "samstag": 5, "sonnabend": 5, "sonntag": 6}

    def _rueckblick_daten(self, text: str, jetzt: datetime) -> list[str]:
        """Welche vergangenen Tage meint der Spruch? ("gestern", "vorgestern",
        "am Montag", "am 28.", "28.09.")"""
        low = (text or "").lower()
        heute = jetzt.date()
        out = []
        vergangen = bool(re.search(r"\b(war|waren|los|gewesen|erzählt|besprochen|geredet|"
                                   r"gesagt|passiert|hattet|hatten|gab)\b", low))
        if re.search(r"\bvorgestern\b", low):
            out.append(heute - timedelta(days=2))
        if re.search(r"\bgestern\b", low):
            out.append(heute - timedelta(days=1))
        for wt, nr in self._RB_WOCHENTAG.items():
            if re.search(rf"\b(letzte[nm]?|vergangenen)\s+{wt}\b", low) or (
                    re.search(rf"\b{wt}s?\b", low) and vergangen):
                diff = (heute.weekday() - nr) % 7 or 7
                out.append(heute - timedelta(days=diff))
        for m in re.finditer(r"\b(?:am\s+)?(\d{1,2})\.\s*(?:(\d{1,2})\.?)?", low):
            tag_n = int(m.group(1))
            mon = int(m.group(2)) if m.group(2) else heute.month
            if not m.group(2) and not m.group(0).strip().startswith("am"):
                continue
            try:
                d = heute.replace(month=mon, day=tag_n)
            except ValueError:
                continue
            if d >= heute:
                try:
                    d = d.replace(year=d.year - 1) if m.group(2) else \
                        (d.replace(month=12, year=d.year - 1) if mon == 1 else d.replace(month=mon - 1))
                except ValueError:
                    continue
            out.append(d)
        return list(dict.fromkeys(d.strftime("%Y-%m-%d") for d in out))[:2]

    # ── Plaene & Verabredungen (14.11.) ─────────────────────────────────────
    # Was sich Robert/Susi vornehmen (Grillen, Besuch, Ausflug), wird je Gruppe
    # gemerkt und spaeter wieder aufgegriffen ("wie war der Grillabend?").
    # Spielwiese: nach jedem Gespraech; sonst im Tagesrueckblick. Gespeichert
    # in plaene.json, im Admin (Spielwiese-Reiter) einsehbar und loeschbar.
    _PLAENE_SYSTEM = (
        "Du liest eine Mitschrift von Funkgesprächen. 'Robert' und 'Susi' sind KI-Funker. "
        "Finde konkrete Verabredungen und Vorhaben, die Robert oder Susi für heute oder später "
        "ausgemacht haben (Grillen, Essen, Besuch, Ausflug, Einkaufen, Basteln). Keine Themen, "
        "keine bloßen Wünsche, keine Nachrichten, nichts Erfundenes. Antworte NUR als JSON: "
        '{"plaene":[{"text":"kurzer Satz, wer was","tag":"JJJJ-MM-TT oder leer"}]} mit höchstens '
        "3 Einträgen (was zu EINEM Anlass gehört, ist EIN Eintrag mit allen Beteiligten), leer wenn nichts Konkretes verabredet wurde. Relative Angaben (morgen, "
        "Samstag, am Wochenende) rechnest du anhand des genannten Datums in ein Datum um.")

    def _plaene_laden(self):
        try:
            d = json.loads(self._plaene_pfad.read_text(encoding="utf-8"))
            self._plaene = d if isinstance(d.get("gruppen"), dict) else {"gruppen": {}}
        except Exception:
            self._plaene = {"gruppen": {}}

    def _plaene_speichern(self):
        try:
            tmp = self._plaene_pfad.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._plaene, ensure_ascii=False, indent=1), encoding="utf-8")
            tmp.replace(self._plaene_pfad)
        except Exception as e:
            log.warning("Pläne nicht gespeichert: %s", e)

    def _plaene_liste(self, gruppe: str) -> list:
        return self._plaene.setdefault("gruppen", {}).setdefault(gruppe or "", [])

    def _plan_aktiv(self, p: dict, heute: "datetime | None" = None) -> bool:
        heute = (heute or datetime.now()).date()
        if int(p.get("angesprochen") or 0) >= 2:
            return False
        try:
            if p.get("tag"):
                tag = datetime.strptime(p["tag"], "%Y-%m-%d").date()
                return -2 <= (tag - heute).days <= 7
        except ValueError:
            pass
        return (heute - datetime.fromtimestamp(float(p.get("erstellt") or 0)).date()).days <= 3

    def _plan_satz(self, p: dict, heute: "datetime | None" = None) -> str:
        heute = (heute or datetime.now()).date()
        text = str(p.get("text") or "").strip().rstrip(".")
        try:
            tag = datetime.strptime(p.get("tag") or "", "%Y-%m-%d").date()
        except ValueError:
            return f"Ihr hattet euch vorgenommen: {text}."
        name = f"{self._WOCHENTAGE[tag.weekday()]}, {tag:%d.%m.}"
        if tag == heute:
            return f"Heute steht an: {text}."
        if tag < heute:
            return f"Das war geplant: {text} ({name}, schon vorbei)."
        return f"Ihr habt vor: {text} ({name})."

    async def _plaene_extrahieren(self, gruppe: str, zeilen: list[str], bezug: "datetime", bot: dict):
        """Pläne aus Gesprächszeilen ziehen und (ohne Doppelte) merken."""
        if len(zeilen) < 4:
            return
        wort = f"{self._WOCHENTAGE[bezug.weekday()]}, {bezug:%d.%m.%Y}"
        text = "\n".join(zeilen)[-6000:]
        try:
            roh = await self._ollama_text(
                bot, self._PLAENE_SYSTEM,
                f"Datum des Gesprächs: {wort}\n\nMitschrift:\n{text}\n\nJSON:",
                num_predict=300, als_json=True)
            daten = json.loads(roh)
        except Exception as e:
            log.info("Pläne [%s]: nicht ausgewertet (%s)", gruppe or "Standard", e)
            return
        neu = 0
        liste = self._plaene_liste(gruppe)
        for q in (daten.get("plaene") or [])[:3]:
            if not isinstance(q, dict):
                continue
            t = str(q.get("text") or "").strip()[:200]
            tag = str(q.get("tag") or "").strip()
            try:
                datetime.strptime(tag, "%Y-%m-%d")
            except ValueError:
                tag = ""
            if len(t) < 8:
                continue
            w1 = set(re.findall(r"\w{4,}", t.lower()))
            if any(w1 and len(w1 & set(re.findall(r"\w{4,}", x["text"].lower()))) / len(w1) >= 0.6
                   and (x.get("tag") or "") == tag for x in liste):
                continue
            liste.append({"id": f"{int(time.time() * 1000)}{neu}", "text": t, "tag": tag,
                          "erstellt": time.time(), "angesprochen": 0})
            neu += 1
            log.info("Plan gemerkt [%s]: %s (%s)", gruppe or "Standard", t, tag or "ohne Datum")
        # Alte Eintraege (> 14 Tage) und Ueberlauf wegraeumen
        liste[:] = [x for x in liste if time.time() - float(x.get("erstellt") or 0) < 14 * 86400][-30:]
        self._plaene_speichern()

    async def _plaene_aus_spiel(self, raum: str, dbg: dict):
        try:
            zeilen = [f"{t['sprecher']}: {t['text']}" for t in dbg.get("turns", []) if t.get("text")]
            await self._plaene_extrahieren(self._gruppe_von(raum), zeilen,
                                           datetime.fromtimestamp(dbg["beginn"]),
                                           self._bot_cfg(raum=raum))
        except Exception:
            log.exception("Pläne aus Spielwiese")

    def _plan_wahl(self, gruppe: str) -> str:
        """Ein aktiver Plan fuer den Gespraechsstart (Zufall, ca. jedes zweite Mal)."""
        if random.random() > 0.5:
            return ""
        akt = [p for p in self._plaene_liste(gruppe) if self._plan_aktiv(p)]
        if not akt:
            return ""
        p = random.choice(akt)
        p["angesprochen"] = int(p.get("angesprochen") or 0) + 1
        self._plaene_speichern()
        return self._plan_satz(p)

    def _plaene_prompt(self, gruppe: str) -> str:
        akt = [p for p in self._plaene_liste(gruppe) if self._plan_aktiv(p)]
        if not akt:
            return ""
        return ("\n\nDeine eigenen Pläne und Verabredungen (aus euren Gesprächen): "
                + " ".join(self._plan_satz(p) for p in akt[-4:])
                + " Erwähn sie nur, wenn es zum Gespräch passt oder jemand danach fragt, "
                  "nichts dazuerfinden.")

    async def handle_admin_plaene(self, request):
        """GET: Pläne je Gruppe. POST {aktion: loeschen|hinzu, gruppe, id|text,tag}."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
                assert isinstance(body, dict)
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            g = str(body.get("gruppe") or "")
            if g not in self._gruppen():
                return web.json_response({"error": "unbekannte Gruppe"}, status=400)
            liste = self._plaene_liste(g)
            if body.get("aktion") == "loeschen":
                liste[:] = [x for x in liste if x.get("id") != body.get("id")]
            elif body.get("aktion") == "hinzu":
                t = str(body.get("text") or "").strip()[:200]
                tag = str(body.get("tag") or "").strip()
                try:
                    datetime.strptime(tag, "%Y-%m-%d")
                except ValueError:
                    tag = ""
                if len(t) < 4:
                    return web.json_response({"error": "Text fehlt"}, status=400)
                liste.append({"id": f"{int(time.time() * 1000)}m", "text": t, "tag": tag,
                              "erstellt": time.time(), "angesprochen": 0})
            else:
                return web.json_response({"error": "unbekannte Aktion"}, status=400)
            self._plaene_speichern()
        sz = self._spiel_cfg().get("raum")
        gruppen = []
        for g, raeume in self._gruppen().items():
            gruppen.append({"gruppe": g, "raeume": raeume,
                            "name": g or "Standard (übrige Räume, z. B. Kanal 74)",
                            "plaene": [{**p, "aktiv": self._plan_aktiv(p)}
                                       for p in self._plaene_liste(g)]})
        return web.json_response({"gruppen": gruppen, "spielwiese": self._gruppe_von(sz)})

    def _rueckblick_hinweis(self, bot: dict, text: str, jetzt_ts: float | None = None) -> str:
        if not bot.get("rueckblick_enabled"):
            return ""
        jetzt = datetime.fromtimestamp(jetzt_ts) if jetzt_ts else datetime.now()
        daten = self._rueckblick_daten(text, jetzt)
        if not daten:
            return ""
        tage = self._rb_tage(bot.get("_gruppe") or "")
        teile = []
        for datum in daten:
            d = datetime.strptime(datum, "%Y-%m-%d")
            tag = f"{self._WOCHENTAGE[d.weekday()]}, {d:%d.%m.%Y}"
            if datum in tage:
                teile.append(f"Rückblick auf {tag} (deine eigene Zusammenfassung "
                             f"des Funkverkehrs an dem Tag):\n{tage[datum]['text']}")
            else:
                teile.append(f"Für {tag} hast du keinen Rückblick -- sag ehrlich, "
                             f"dass du da nichts mitgeschrieben hast.")
        return ("\n\n".join(teile) + "\n(Wirst du nach diesem Tag gefragt, erzähl "
                "locker in zwei, drei Sätzen die interessantesten Punkte, nicht alles "
                "aufzählen. Nur was dort steht, nichts dazuerfinden.)")

    def _bot_build_prompt(self, bot: dict, hist: list,
                          search_context: str = "",
                          anker_key: str | None = None,
                          raum: str = "",
                          jetzt_ts: float | None = None,
                          zusatz: str = "") -> tuple[str, list]:
        """Baut System-Anweisung + Nachrichtenverlauf (provider-neutral).
        Nachrichten: role 'user' (fremde Funksprüche) / 'assistant' (eigene).
        search_context: optionale Websuche-Treffer, werden dem System-Prompt
        angehängt (nicht als eigene Chat-Nachricht, bleibt so provider-neutral)."""
        name = bot.get("name") or "Robert"
        own_tag = f"{name} (du)"
        # System-Anweisung aus der config (voice.bot.system_prompt), Platzhalter
        # {name}/{persona} eingesetzt.
        tmpl = bot.get("system_prompt") or self._BOT_SYSTEM_DEFAULT
        system = (tmpl.replace("{persona}", (bot.get("persona") or "").strip())
                      .replace("{name}", name))
        # Datum/Uhrzeit: die ANWEISUNG steht hier fest, der WERT kommt in den
        # Hinweis vor dem letzten Spruch (aendert sich jede Minute -- hier vorn
        # wuerde er den Zwischenspeicher fuer den ganzen Rest zerstoeren).
        system += ("\n\nDatum und Uhrzeit stehen in einem [Hinweis] direkt vor dem "
                   "letzten Funkspruch. Verlass dich darauf statt auf dein eigenes "
                   "Gefühl für das Datum, und schreib in Suchanfragen kein Datum, "
                   "das du nicht sicher weisst. Solche [Hinweise] sind keine "
                   "Funksprüche, antworte nicht darauf.")
        # Sprechernamen (02.10.): das Modell wusste nicht, dass der Name vor dem
        # Doppelpunkt aus der Stimmerkennung kommt -- es sprach nie jemanden an.
        if self._speaker_id_cfg().get("enabled"):
            system += ("\n\nVor jedem Funkspruch steht der per Stimme erkannte Sprecher "
                       "('?' = unbekannt). Bekannte darfst du ab und zu mit Namen "
                       "ansprechen, bei '?' lässt du die Anrede weg.")
        # Regel zum Tagesprogramm steht im statischen Teil (zwischengespeichert),
        # im Hinweis stehen nur die Daten.
        tp_text = self._tagesprogramm_text(bot)
        # Spielwiese (12.11.): Wetter, Lippstadt-Meldungen und Tabelle kamen
        # in fast jedem Gespraech als Fuellstoff -- dort weglassen.
        _sz = getattr(self, "_spiel_zust", None)
        _rz = raum or _BOT_RAUM.get()      # _bot_reply reicht raum nicht durch
        _in_spiel = bool(_sz and _sz.get("laeuft") and _rz and _rz == _sz.get("raum_aktiv")
                         and _rz == self._spiel_cfg().get("raum"))
        if tp_text and _in_spiel:
            tp_text = ""
        if not _in_spiel:
            system += self._plaene_prompt(bot.get("_gruppe") or "")
        if tp_text:
            system += ("\n\nTagesprogramm (unten, echte Meldungen): Bring höchstens EIN "
                       "Thema ein, wenn es passt oder Pause ist, locker in einem Satz, nichts "
                       "aufzählen, nichts wiederholen, was im Verlauf schon steht. Nur was "
                       "dort WÖRTLICH steht. Auf \"was gibt's Neues\" antworte mit einem "
                       "Thema daraus, bei gezielter Frage mit dem passenden.\n\n" + tp_text)
        spaet = [self._jetzt_satz(datetime.fromtimestamp(jetzt_ts) if jetzt_ts else None)]   # Teile des Hinweises vor dem letzten Spruch
        # Stimmungsregel nur, solange eine Stimme mit Stimmungen spricht
        # (2026-09-27): XTTS spricht fest mit dem xtts_speaker, die gewaehlte
        # Stimmung wuerde verworfen -- die Regel kostete dann ~90 Tokens je
        # Anfrage fuer nichts.
        if bot.get("emotion_auto") and not self._xtts_ist_aktiv(False):
            stimmungen = self._emotion_liste(bot)
            system += ("\n\nStell deiner Antwort die passende Stimmung in eckigen "
                       "Klammern voran, ganz am Anfang und nur eine: "
                       + ", ".join(f"[{e}]" for e in stimmungen) +
                       ". Danach folgt normal dein Funkspruch, ohne die Klammern "
                       "vorzulesen. Im Zweifel " + f"[{stimmungen[0]}]" + ". "
                       "Antwortest du mit SKIP, lass die Klammer weg.")
        if search_context:
            spaet.append("Aktuelle Websuche-Ergebnisse (nutze sie nur, "
                       "wenn sie zur Frage passen, fass sie kurz und locker "
                       "wie am Funk üblich zusammen, keine Web-Adressen "
                       "vorlesen). WICHTIG: Nenne nur Daten, Termine, Zahlen "
                       "und Fakten, die WOERTLICH in diesen Ergebnissen stehen. "
                       "Passen die Ergebnisse nicht zur Frage (ganz anderes "
                       "Thema), sag ehrlich, dass du dazu nichts gefunden "
                       "hast -- erfinde nichts dazu:\n" + search_context)
        # Verlauf enthaelt sonst NUR Rufzeichen+Text, keine Zeit -- ein Spruch
        # von vor 6 Stunden sah fuers Modell genauso "gerade eben" gesagt aus
        # wie einer von vor 10 Sekunden. Fix: uralte Eintraege raus, echte
        # Pausen dazwischen als Marker sichtbar machen.
        # War fest 1h. 2026-09-25 einstellbar, Standard 3h: seit history_len
        # die ANZAHL begrenzt (30), greift die Zeitgrenze nur noch in ruhigen
        # Phasen -- und genau da schadete sie. Am 24.09. 21:41 fragte der User
        # "weisst du, was wir vor 45 Minuten besprochen haben?", das Gespraech
        # lag 60-61 Minuten zurueck und fiel um 20 Sekunden aus dem Fenster;
        # von 50 gespeicherten Spruechen kamen nur 4 beim Modell an.
        STALE_DROP_S = float(bot.get("history_max_age_s", 10800))
        GAP_NOTE_S   = 300    # ab 5 Min. Pause einen Hinweis einfuegen (war 3 --
                               # zu kurz auf einem belebten Kanal, wo Antworten
                               # oft ein paar Minuten brauchen)
        now = jetzt_ts or time.time()   # Replays rechnen mit der Zeit des Originals
        n_ziel = int(bot.get("history_len", 10))
        kandidaten = [(ts, who, txt) for ts, who, txt in hist if now - ts <= STALE_DROP_S]
        # Blockweise: das Fenster beginnt am gemerkten Anker und waechst, bis es
        # n_ziel + _PROMPT_BLOCK Sprueche hat -- erst dann rueckt der Anker vor.
        # So bleibt der Anfang des Verlaufs ueber mehrere Antworten gleich.
        # Schluessel ist das Verlaufs-Objekt des Raums (lebt so lange wie der
        # Raum); fremde Listen (Tests, Wiederholung aus dem Archiv) bekommen
        # einfach das normale Fenster.
        # Schluessel: Raumname (2026-09-28). Vorher id(hist) -- die Aufrufer
        # uebergeben aber jedes Mal eine frische KOPIE des Verlaufs, der Anker
        # griff also nur, wenn Python zufaellig dieselbe Speicheradresse
        # wiederverwendete; der Verlaufsanfang rutschte sonst bei jeder Antwort
        # und der Prompt-Cache auf der Box war ab dort wertlos.
        akey = anker_key or id(hist)
        anker = self._prompt_anker.get(akey) if hasattr(self, "_prompt_anker") else None
        recent = [e for e in kandidaten if anker is not None and e[0] >= anker]
        if not recent or len(recent) > n_ziel + self._PROMPT_BLOCK:
            recent = kandidaten[-n_ziel:] if n_ziel > 0 else []
        if recent and hasattr(self, "_prompt_anker"):
            self._prompt_anker[akey] = recent[0][0]
        if recent:
            system += ("\n\nWenn eine Nachricht wie '[... 12 Minuten Pause ...]' "
                       "erscheint, ist seitdem eine Pause im Funkverkehr vergangen. "
                       "Smalltalk ANDERER Sprecher von davor ist meist nicht mehr "
                       "aktuell -- ABER: War deine eigene letzte Nachricht davor "
                       "eine Frage, und kommt danach (ohne dass zwischendurch "
                       "jemand anderes was Eigenes sagt) eine Antwort, ist das "
                       "trotz der Pause meist die Antwort auf genau diese Frage "
                       "-- geh darauf ein, tu nicht so als wäre nichts gefragt "
                       "worden.\nIst eine Durchsage inhaltlich nicht zu "
                       "verstehen (zusammenhangloser Wortsalat, Bruchstücke, "
                       "fremdsprachiger Murks -- typisch für Whisper auf "
                       "Rauschen), dann antworte GAR NICHT und sag auch nicht "
                       "sowas wie \"ist da wer?\" oder \"hab dich nicht "
                       "verstanden\": einfach schweigen (SKIP). Ausnahme: dein "
                       "Name fällt oder es ist ein klarer Anruf (\"ist da wer\", "
                       "\"QRV\", \"CQ\") -- dann melde dich kurz.")
        # Personen-Gedaechtnis: manuell gepflegte Notizen pro Name (Admin-
        # Panel), da es hier KEIN verlaessliches Rufzeichen pro Aufnahme gibt
        # (Sprecher-Zuordnung ist deaktiviert, siehe bot_archive_callsign) --
        # Namen werden stattdessen im gesprochenen Text erkannt (simpler
        # Substring-Match, genau wie ein Mensch am Funk mitbekommt "ah, das
        # ist ja der Jörg"). Nur einspeisen, wenn der Name im aktuellen
        # Gespraechsfenster tatsaechlich vorkommt -- sonst wuerde bei vielen
        # Eintraegen der Prompt aufgeblaeht und Robert faengt an, unpassend
        # ueber abwesende Leute zu reden.
        memory = bot.get("memory") or []
        if memory and recent:
            window = " ".join(f"{who} {txt}" for _, who, txt in recent).lower()
            hits = [m for m in memory
                    if isinstance(m, dict) and (m.get("name") or "").strip()
                    and m["name"].strip().lower() in window
                    and (m.get("notes") or "").strip()]
            if hits:
                notes_txt = "\n".join(f"- {m['name'].strip()}: {m['notes'].strip()}"
                                      for m in hits)
                spaet.append("Bekannte Infos zu Personen im aktuellen Gespräch "
                           "(nutze sie nur, wenn's natürlich passt, erzähl nicht "
                           "unaufgefordert alles auf einmal runter, und erwähne "
                           "nicht, dass du dir das notiert hast. Anlässe wie "
                           "Geburtstag oder Urlaub sprichst du nur einmal an: "
                           "steht es schon in deinem Verlauf, lass es):\n" + notes_txt)
        if recent:
            _wf = " ".join(f"{who} {txt}" for _, who, txt in recent).lower()
            _ang = self._angesprochen_text(_wf)
            if _ang:
                spaet.append("Das hast du (oder Susi) schon angesprochen. Sprich es NICHT noch "
                             "einmal an, auch nicht nachträglich oder als Erinnerung, außer jemand "
                             "fragt selbst danach:\n" + _ang)
        if recent and recent[-1][1] != own_tag:
            rb = self._rueckblick_hinweis(bot, recent[-1][2], jetzt_ts)
            if rb:
                spaet.append(rb)
        # Notizbuch: eigene, per Tool-Call selbst gemerkte Notizen (siehe
        # Nachgang/_bot_save_note) -- im Unterschied zum Personen-
        # Gedaechtnis oben IMMER eingespeist (nicht an einen im Gespraech
        # vorkommenden Namen gebunden), aber auf die letzten paar begrenzt,
        # sonst blaeht sich der Prompt mit der Zeit unbegrenzt auf.
        notebook = bot.get("notebook") or []
        if notebook:
            recent_notes = [n for n in notebook if not isinstance(n, dict) or self._notiz_gueltig(n)][-12:]
            # Mit Datum der Notiz (2026-09-24): "Gottfried hat am Samstag
            # Geburtstag" ist sonst in einer Woche nicht mehr einzuordnen, und
            # das Modell soll Wochentage NICHT selbst in Daten umrechnen -- im
            # Test schrieb es "Samstag 27.09." an einem Donnerstag, den 24.
            def _mit_datum(n):
                try:
                    d = datetime.fromtimestamp(float(n.get("ts")))
                    return f"(notiert {self._WOCHENTAGE[d.weekday()]}, {d:%d.%m.%Y}) "
                except (TypeError, ValueError):
                    return ""
            notes_txt = "\n".join(f"- {_mit_datum(n)}{n['text'].strip()}" for n in recent_notes
                                  if isinstance(n, dict) and (n.get("text") or "").strip())
            if notes_txt:
                system += ("\n\nDeine eigenen bisherigen Notizen (was du dir "
                           "schon gemerkt hast, nutze es nur wenn's passt, "
                           "erwähne nicht, dass du dir das notiert hast):\n"
                           + notes_txt)
        system += ("\n\nVor jedem fremden Funkspruch steht in eckigen Klammern die "
                   "Uhrzeit, zu der er gesendet wurde, z.B. [19:42]. Deine eigenen "
                   "Antworten haben keine Uhrzeit. Schreib selbst NIE eine Uhrzeit "
                   "in eckigen Klammern und kein Rufzeichen vor deine Antwort.")
        raum_txt = self._raum_hinweis(bot, raum or (anker_key if isinstance(anker_key, str) else ""))
        if raum_txt:
            system += "\n\n" + raum_txt
        messages = []
        prev_ts = None
        konf = getattr(self, "_hist_konfidenz", {}) if bot.get("unsicher_markieren", False) else {}
        markiert = False
        for ts, who, txt in recent:
            if prev_ts is not None and ts - prev_ts >= GAP_NOTE_S:
                gap_min = round((ts - prev_ts) / 60)
                messages.append({"role": "user",
                                  "content": f"[... {gap_min} Minuten Pause ...]"})
            if who == own_tag:
                messages.append({"role": "assistant", "content": txt})
            else:
                if who.endswith(" (du)"):
                    who = who[:-5]      # der andere KI-Funker
                if who == "Funker":
                    who = "?"           # unbekannt; "Funker" sprach das Modell als Anrede nach
                k = konf.get(round(ts, 3))
                # Uhrzeit je Spruch (2026-09-28, User-Idee): FESTE Uhrzeit statt
                # "vor x Minuten", damit der Verlauf fuer den Prompt-Cache
                # unveraendert bleibt. Eigene Antworten bewusst ohne -- sonst
                # ahmt das Modell das Format in seiner Antwort nach.
                uhr = datetime.fromtimestamp(ts).strftime("%H:%M")
                if k is not None and k < 0.8:
                    markiert = True
                    messages.append({"role": "user", "content": f"[{uhr}] {who} [schlecht verstanden]: {txt}"})
                else:
                    messages.append({"role": "user", "content": f"[{uhr}] {who}: {txt}"})
            prev_ts = ts
        if markiert:
            # Erklaerung nur, wenn wirklich eine Zeile markiert ist -- kostet
            # sonst in jeder Anfrage Tokens fuer nichts.
            system += ("\n\nZeilen mit [schlecht verstanden] hat die Spracherkennung "
                       "wahrscheinlich falsch verschriftet: nimm einzelne Wörter daraus "
                       "nicht wörtlich, wiederhole sie nicht und geh nicht auf "
                       "Einzelheiten daraus ein, als wären sie sicher gesagt.")
        # Immer derselbe Anfang (2026-10-14: 5 von 11 Antworten "Na, ...")?
        # Nur dann ein Satz dazu, sonst kostet es nichts. Gezaehlt wird das
        # erste Wort NACH einem kurzen Ausruf ("Na, da hast du mich erwischt"
        # -> "da"; 16.10.: ein Viertel aller Antworten fing so an) und ueber
        # alle KI-Funker im Raum -- Susi uebernimmt Roberts Anfaenge.
        def _anfang(x: str) -> str:
            x = re.sub(r"^\W*[\wäöüß]{1,5}[,!]\s+", "", (x or "").strip())
            m = re.match(r"[\wäöüß]+", x)
            return m.group(0).lower() if m else ""
        anf = [a for _t, w, x in recent if w.endswith(" (du)")
               for a in [_anfang(x)] if a and a not in ("hallo", "moin", "hier", "na")][-4:]
        if len(anf) >= 2:
            oft = max(set(anf), key=anf.count)
            if anf.count(oft) >= 2:
                spaet.append(f"Die letzten Antworten hier fingen oft mit „{oft.capitalize()}“ "
                             "an. Fang diesmal anders an.")
        # Auftrag im letzten Spruch? Nur dann die Zusage-Regel (16.10.: stand sie
        # fest im Prompt, bot Robert bei "kannst Robert ja einkaufen schicken"
        # von sich aus an, etwas auszurichten -- im Test 2 von 40, so 0 von 40).
        letzter = next((x for _t, w, x in reversed(recent) if not w.endswith(" (du)")), "")
        if (self._NG_NACHRICHT_RE.search(letzter or "") or self._NG_NOTIZ_RE.search(letzter or "")
                or self._raum_auftrag(letzter or "", raum or anker_key or _BOT_RAUM.get())):
            spaet.append("Das ist eine Bitte, etwas auszurichten oder dir zu merken: sag einfach zu.")
        # Nachfragen dosiert (16.10., User: "ein bisschen was fragen koennten
        # die aber"). Als fester Prompt-Satz fragte gemma fast immer (Robert
        # 95 %, Susi 100 % statt 27/55 %) -- daher nur, wenn die letzten zwei
        # eigenen Antworten keine Frage hatten, und dann mit voice.bot.nachfragen
        # (Anteil 0..1, Default 0.5). Nicht bei Sonderlaeufen (zusatz).
        eigene = [x for _t, w, x in recent if w == own_tag][-2:]
        if (not zusatz and not any("?" in (x or "") for x in eigene)
                and random.random() < float(bot.get("nachfragen", 0.5))):
            # "zu dem, was gerade gesagt wurde" (02.11., Archivtest 16x2):
            # Allerweltsfragen ("Plaene fuers Wochenende?") 9 -> 5 von 32,
            # Fragen zum Gesagten 11 -> 24.
            spaet.append("Frag diesmal ruhig nach, zu dem, was gerade gesagt wurde.")
        if zusatz:
            spaet.append(zusatz)
        hinweis = {"role": "user", "content": "[Hinweis, kein Funkspruch] " + "\n\n".join(spaet)}
        if messages:
            messages.insert(len(messages) - 1, hinweis)
        else:
            messages.append(hinweis)
        return system, messages

    @staticmethod
    def _collapse_self_repeat(text: str) -> str:
        """Erkennt, ob eine LLM-Antwort komplett aus zwei (leicht umformulierten)
        Haelften besteht, die dasselbe sagen -- manche Modelle wiederholen
        ihre gesamte Antwort so ein zweites Mal, ohne jede Trennung dazwischen
        (live beobachtet 2026-08-15). Nur bei gerader Satzanzahl sinnvoll
        pruefbar; bei ungerader oder zu kurzer Antwort unveraendert lassen."""
        parts = [p.strip() for p in re.split(r"(?<=[.!?])(?=\s|[A-ZÄÖÜ])", text.strip()) if p.strip()]
        n = len(parts)
        if n < 2 or n % 2 != 0:
            return text
        half = n // 2
        first  = " ".join(parts[:half])
        second = " ".join(parts[half:])
        if difflib.SequenceMatcher(None, first.lower(), second.lower(),
                                   autojunk=False).ratio() > 0.8:
            return first
        return text

    def _strip_own_history_repeat(self, room_name: str, text: str) -> str:
        """Sicherheitsnetz gegen KUMULATIVE Selbst-Wiederholung: manche
        Modelle haengen bei zu grosszuegigem num_predict-Budget nach der
        eigentlichen Antwort ungebremst weiter Text an und beginnen dabei,
        eine oder mehrere FRUEHERE eigene Antworten aus dem Gespraechsverlauf
        zu wiederholen (live beobachtet 2026-08-15: 4. Antwort in Folge
        enthielt alle 3 vorherigen eigenen Antworten aneinandergehaengt,
        ohne Trennung). Im Unterschied zu _collapse_self_repeat (nur 2x
        dieselbe Antwort direkt hintereinander) prueft diese Methode gegen
        den ECHTEN Verlauf (_bot_own_tx) und schneidet ab der Stelle ab, wo
        eine fruehere Antwort erkennbar wiederkehrt -- der neue Teil davor
        bleibt erhalten."""
        own_prev = self._bot_own_tx.get(room_name, [])
        if not own_prev or len(text) < 20:
            return text
        for _, _, prev_text in reversed(own_prev[-6:]):
            if not prev_text or len(prev_text) < 15:
                continue
            # autojunk=False -- der Standard (True) stuft bei laengeren Texten
            # (>200 Zeichen) haeufige Zeichen als "junk" ein und verhindert so
            # zuverlaessig lange Matches (getestet: fand ohne dies nur 1
            # Zeichen Uebereinstimmung statt der tatsaechlichen 224).
            matcher = difflib.SequenceMatcher(None, text.lower(), prev_text.lower(),
                                              autojunk=False)
            match = matcher.find_longest_match(0, len(text), 0, len(prev_text))
            if match.size < 20:
                continue
            before = text[:match.a].strip()
            # Nur an einer Satzgrenze kappen (2026-09-25): angehaengte alte
            # Antworten beginnen immer nach einem Satzende. Beginnt die
            # Uebereinstimmung mitten im Satz, hat das Modell nur eine Wendung
            # wiederverwendet -- Kappen liess dann einen Fetzen uebrig
            # ("Wahrscheinlich noch" statt "Wahrscheinlich noch einfach mal ein
            # bisschen auf dem Band rumduempeln"). Echte Wortgleich-Wiederholung
            # faengt spaeter die Wiederhol-Bremse in _bot_reply (Aehnlichkeit > 0.7).
            if before and not before.rstrip().endswith((".", "!", "?")):
                log.info("[%s] KI-Funker: Wendung aus früherer Antwort mitten im Satz "
                         "-- nicht gekappt: %.60s", room_name, text)
                continue
            if before:
                log.warning("[%s] KI-Funker: frühere eigene Antwort in neuer Antwort "
                           "wiedererkannt -- ab Position %d gekappt: %.60s",
                           room_name, match.a, prev_text)
                text = before
            else:
                # Wiederholung steht ganz am Anfang -- Rest nach dem Match behalten.
                # Endet die Uebereinstimmung mitten im Satz, bis zum Satzende
                # mitnehmen (11.11.: sonst gingen Fetzen wie "Susi! Dann ..."
                # oder "eben so richtig gemuetlich" raus).
                ende_m = match.a + match.size
                if not text[:ende_m].rstrip().endswith((".", "!", "?")):
                    satz = re.search(r"[.!?](\s|$)", text[ende_m:])
                    if not satz:
                        log.info("[%s] KI-Funker: Wiederholung am Anfang ohne Satzende "
                                 "-- nicht gekappt: %.60s", room_name, text)
                        continue
                    ende_m += satz.end()
                rest = text[ende_m:].strip()
                if not rest.strip(" .,!?;:-"):
                    # Die GANZE Antwort ist eine fruehere eigene Antwort (typisch
                    # die Standard-Begruessung "Hallo, hier ist Robert.") -- keine
                    # kumulative Wiederholung, sondern ein legitimer erneuter
                    # Gruss nach einer Pause. Frueher wurde hier auf "" gekuerzt,
                    # was _bot_ollama als SKIP wertet: Gruesse am 2026-09-14 um
                    # 07:29 und 07:44 verschluckt (der Gruss von 05:50 lag noch in
                    # den letzten 6 gesendeten Antworten, weil zwei Antworten
                    # dazwischen wegen belegtem Kanal nie rausgingen). Direkte
                    # Wiederhol-Schleifen bremst weiterhin _bot_reply
                    # (Aehnlichkeit > 0.7 zur LETZTEN eigenen Antwort).
                    continue
                text = rest
        return text

    _PRAESENZ_RE = re.compile(
        r"\b(da|heute|schon|gehört|gehoert|gesehen|gemeldet|qrv|kanal|morgen|noch nicht|wieder|"
        r"unterwegs|funkt|dabei|gewesen|on air|auf dem band|aufm band)\b", re.IGNORECASE)

    def _praesenz_hinweis(self, bot: dict, hist: list, room_name: str) -> str:
        """Frage "War X heute schon da?" (16.11.): ohne Daten raet das Modell.
        Haengt den echten Stand aus dem Archiv (Stimmerkennung, nur sichere
        Treffer) an, mit dem Hinweis, dass er nicht lueckenlos ist."""
        try:
            if not room_name or room_name == self._spiel_cfg().get("raum"):
                return ""
            menschen = [e for e in hist[-4:] if not str(e[1]).endswith("(du)")]
            if not menschen:
                return ""
            text = " ".join(str(e[2]) for e in menschen[-2:])
            if not self._PRAESENZ_RE.search(text):
                return ""
            namen = {str(m.get("name") or "").strip() for m in (bot.get("memory") or []) if isinstance(m, dict)}
            try:
                en = json.load(open(Path(__file__).with_name("speaker_enrollments.json"))).get("enrollments")
                namen |= set(en if isinstance(en, dict) else [str(x.get("name", "")) if isinstance(x, dict) else str(x) for x in (en or [])])
            except Exception:
                pass
            eigene = {str(bot.get("name") or "Robert").lower(), "susi", "robert"} | {n.lower() for n in self._bot_namen()}
            erwaehnt = [n for n in sorted(namen) if len(n) >= 3 and n.lower() not in eigene
                        and re.search(rf"\b{re.escape(n)}(s|n)?\b", text, re.IGNORECASE)]
            if not erwaehnt:
                return ""
            import sqlite3
            from frn_archive import DB_PATH
            t0 = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
            con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
            try:
                rows = con.execute(
                    "SELECT timestamp, room, sprecher FROM transmissions WHERE timestamp >= ? AND sprecher LIKE '{%' "
                    "AND room != ? ORDER BY timestamp",
                    (t0, self._spiel_cfg().get("raum") or "")).fetchall()
            finally:
                con.close()
            erk: dict[str, list] = {}
            offen = 0
            for ts, rm, sp in rows:
                try:
                    d = json.loads(sp)
                except Exception:
                    continue
                if d.get("ergebnis") == "treffer" and d.get("name"):
                    erk.setdefault(d["name"], []).append(ts)
                else:
                    offen += 1
            teile = []
            for n in erwaehnt[:3]:
                l = erk.get(n)
                if l:
                    teile.append(f"{n}: heute {len(l)}x gehoert, erstmals "
                                 f"{datetime.fromtimestamp(l[0]):%H:%M}, zuletzt {datetime.fromtimestamp(l[-1]):%H:%M} Uhr.")
                else:
                    teile.append(f"{n}: heute bisher nicht gehoert. Bei {offen} Sprüchen heute weisst du nicht, "
                                 f"von wem sie waren -- er kann also trotzdem schon dagewesen sein.")
            return ("Stand zu der Frage (nicht lueckenlos): " + " ".join(teile) +
                    " Antworte auf dieser Grundlage wie jemand, der mitgehoert hat, und sag kurz ehrlich, "
                    "wenn du es nicht sicher weisst. Erwaehne nie Archiv, Datenbank, Stimmerkennung "
                    "oder Nachschauen. Erfinde nichts.")
        except Exception as e:
            log.warning("Praesenz-Hinweis: %s", e)
            return ""

    async def _bot_ollama(self, bot: dict, hist: list, with_raw: bool = False,
                          search_query: str = "", room_name: str = "",
                          trace_ts: float | None = None,
                          force_model: bool = False,
                          jetzt_ts: float | None = None,
                          zusatz: str = ""):
        """Entscheidung + Antwort des KI-Funkers. Provider laut voice.bot.provider
        (ollama = lokal/eigener Server, gemini = Google-Cloud). Das Modell darf mit
        SKIP schweigen. Liefert "" wenn der Bot nicht antworten soll.
        with_raw=True → (verarbeitete Antwort, roher Modell-Output) für den Test.
        search_query: erkannter Websuche-Auftrag (siehe _BOT_SEARCH_RE) —
        wird vor dem LLM-Aufruf per SearXNG aufgelöst und in den Kontext
        eingespeist. room_name/trace_ts: Zuordnung fuers Debug-Panel, beide
        leer/None beim Trockentest (kein Tracing noetig). force_model=True
        erzwingt exakt bot['ollama_model'] (siehe _llm_ollama) -- fuers
        gezielte Modell-Vergleichstesten im Debug-Panel."""
        do_trace = bool(room_name) and trace_ts is not None
        search_context = ""
        if search_query:
            _t0 = time.time()
            _such = asyncio.ensure_future(self._bot_websearch(bot, search_query))
            # Dauert die Suche, sagt der Funker vorab Bescheid (20.12., Suche
            # brauchte 03:42 23 s): fertig erzeugter Ton, die Suche laeuft weiter.
            _hs = self._suchhinweis_s(bot)
            if _hs > 0 and do_trace and not with_raw:
                _fertig, _ = await asyncio.wait({_such}, timeout=_hs)
                if not _fertig:
                    self._suchhinweis_starten(bot, room_name, trace_ts)
            search_context = await _such
            _sdt = time.time() - _t0
            log.info("KI-Funker Websuche: %.1fs", _sdt)
            if do_trace:
                self.debug_trace_step(room_name, trace_ts, "Websuche",
                                     "ok" if search_context else "warn", _sdt,
                                     search_context[:200] if search_context
                                     else "keine Treffer")
        if search_query and not search_context:
            # Leere Suche NICHT stillschweigend weglassen -- sonst weiss das
            # Modell nicht, dass es nachgeschaut hat, und improvisiert
            # (2026-09-14: erfundener Wetterbericht nach 0 Treffern).
            search_context = "(SUCHE FEHLGESCHLAGEN: kein Ergebnis, die Suchdienste sind gerade nicht erreichbar. Du hast also KEINE aktuellen Infos dazu. Sag ehrlich und kurz, dass du das gerade nicht nachschauen kannst. Erfinde auf KEINEN Fall Wetter, Nachrichten oder Ergebnisse.)"
        _pz = self._praesenz_hinweis(bot, hist, room_name)
        if _pz:
            zusatz = (zusatz + " " if zusatz else "") + _pz
        _sh = self._sprach_hinweis(room_name)
        if _sh:
            zusatz = (zusatz + " " if zusatz else "") + _sh
        system, messages = self._bot_build_prompt(bot, hist, search_context,
                                                  anker_key=room_name or None,
                                                  jetzt_ts=jetzt_ts, zusatz=zusatz)
        provider = (bot.get("provider") or "ollama").strip().lower()
        _t0 = time.time()
        _kstufen = [] if force_model else self._kette_stufen(bot)
        if _kstufen:
            provider = _kstufen[0]["anbieter"]
            llm_bot = bot
            if search_query and search_context and not search_context.startswith("(SUCHE FEHLGESCHLAGEN"):
                llm_bot = dict(bot, websearch=dict(bot.get("websearch") or {}, enabled=False))
            raw = await self._llm_kette(bot, system, messages, room_name, trace_ts, bot_ollama=llm_bot)
        elif provider == "gemini":
            raw = await self._llm_gemini(bot, system, messages, room_name, trace_ts)
        elif provider == "mistral":
            raw = await self._llm_mistral(bot, system, messages, room_name, trace_ts)
        elif provider == "ollama_cloud":
            raw = await self._llm_ollama_cloud(bot, system, messages, room_name, trace_ts)
        elif provider in ("grok", "openrouter", "openai"):
            raw = await {"grok": self._llm_grok, "openrouter": self._llm_openrouter,
                         "openai": self._llm_openai}[provider](bot, system, messages, room_name, trace_ts)
        elif provider == "anthropic":
            # Claude Haiku als Hauptmodell (26.11., User: "als Hauptversion testen").
            # Ohne Antwort: bestehende Kette (GPU-Box, dann Mistral/Gemini).
            raw = await self._llm_anthropic(bot, system, messages, room_name, trace_ts)
            if not raw:
                if room_name and trace_ts is not None:
                    self._debug_trace_get(room_name, trace_ts).pop("llm_fehler", None)
                log.warning("KI-Funker: Claude ohne Antwort -- Kette GPU-Box/Ausweich")
                raw = await self._llm_mit_ausweich(bot, system, messages,
                                                   room_name=room_name, trace_ts=trace_ts,
                                                   force_model=force_model)
        else:
            # Schon automatisch gesucht UND etwas gefunden? Dann das Such-
            # werkzeug nicht nochmal anbieten (2026-09-24): das Modell suchte
            # sonst ein zweites Mal selbst -- zweite Modellrunde, Antwort nach
            # 12 statt 5 Sekunden. War die erste Suche leer, darf es mit einer
            # eigenen, besseren Anfrage nachlegen.
            llm_bot = bot
            if search_query and search_context and not search_context.startswith("(SUCHE FEHLGESCHLAGEN"):
                llm_bot = dict(bot, websearch=dict(bot.get("websearch") or {}, enabled=False))
            raw = await self._llm_mit_ausweich(llm_bot, system, messages,
                                               room_name=room_name, trace_ts=trace_ts,
                                               force_model=force_model)
        # Ausweich auf Gemini (17.11.): Mistral/Ollama Cloud als Hauptanbieter
        # (z.B. Spielwiese) hatten keinen Ausweich -- bei 429 oder Leerantwort
        # brach das Gespraech nach 2 Wechseln ab ("hat nichts gesagt").
        if (not raw and not _kstufen and provider in ("mistral", "ollama_cloud")
                and (bot.get("gemini_api_key") or "").strip()):
            _t1 = time.time()
            if room_name and trace_ts is not None:
                self._debug_trace_get(room_name, trace_ts).pop("llm_fehler", None)
            raw = await self._llm_gemini(bot, system, messages, room_name, trace_ts)
            _dt1 = time.time() - _t1
            log.warning("KI-Funker: %s ohne Antwort -- Gemini %s (%.1fs)", provider,
                        "antwortet" if raw else "auch ohne Antwort", _dt1)
            self._ausweich_letzt = (time.time(), f"{provider} ohne Antwort -> Gemini", round(_dt1, 1), bool(raw))
            if room_name and trace_ts is not None:
                self.debug_trace_step(room_name, trace_ts, "Ausweich-Modell",
                                      "ok" if raw else "error", _dt1,
                                      f"{provider} ohne Antwort -- Gemini "
                                      f"{bot.get('gemini_model') or 'gemini-flash-lite-latest'}"
                                      + ("" if raw else ": keine Antwort"))
        # ... und danach auf die eigene GPU-Box (gemma4), falls auch Gemini nichts liefert
        if not raw and not _kstufen and provider in ("mistral", "ollama_cloud", "gemini") and (bot.get("ollama_url") or bot.get("ollama_model")):
            _t2 = time.time()
            if room_name and trace_ts is not None:
                self._debug_trace_get(room_name, trace_ts).pop("llm_fehler", None)
            raw = await self._llm_ollama(bot, system, messages, room_name=room_name, trace_ts=trace_ts)
            _dt2 = time.time() - _t2
            log.warning("KI-Funker: %s und Gemini ohne Antwort -- GPU-Box %s (%.1fs)", provider,
                        "antwortet" if raw else "auch ohne Antwort", _dt2)
            if room_name and trace_ts is not None:
                self.debug_trace_step(room_name, trace_ts, "Ausweich-Modell",
                                      "ok" if raw else "error", _dt2,
                                      f"{provider} ohne Antwort -- GPU-Box {bot.get('ollama_model') or ''}"
                                      + ("" if raw else ": keine Antwort"))
        _lldt = time.time() - _t0
        log.info("KI-Funker LLM (%s): %.1fs", provider, _lldt)
        if not _kstufen:
            self._llm_zeit_merken(provider, bot.get(self._KETTE_FELD.get(provider, "")) or "",
                                  _lldt, bool(raw))
        if room_name:
            self._llm_letzte = (time.time(), _lldt)   # fuer die Statusseite
        ans = ""
        dropped = False   # Modell hat geantwortet, Nachbearbeitung hat alles entfernt
        if raw:
            # <think>…</think> entfernen (Reasoning-Modelle wie qwen3 geben es aus)
            cleaned = re.sub(r"<think>.*?</think>", "", raw, flags=re.S).strip().strip('"')
            # Abgeschnittener Denkblock OHNE Schluss-Tag (num_predict-Budget
            # zu knapp fuers Modell, z.B. lfm2.5 -- 2026-08-14 live beim
            # Testen beobachtet: think:false wird bei manchen neueren Ollama-
            # Renderer/Parser-Kombis nicht sauber respektiert, das Reasoning
            # geht dann bis zum Abbruch weiter statt zu enden). Ohne
            # schliessendes </think> greift die Regex oben nicht -- alles ab
            # dem offenen Tag ist unfertiges Raesonieren, kein echter
            # Antworttext, deshalb hier zusaetzlich abschneiden.
            if "<think>" in cleaned.lower():
                cleaned = re.sub(r"<think>.*", "", cleaned,
                                 flags=re.S | re.IGNORECASE).strip()
            # Manche Modelle haengen trotz Prompt-Anweisung ein "Robert: " vor
            # die Antwort (imitiert das "Rufzeichen: Text"-Format aus dem
            # Verlauf) -- als Sicherheitsnetz zusaetzlich zur Prompt-Regel
            # weg damit, sonst wird der Name-Prefix live vorgelesen.
            name = bot.get("name") or "Robert"
            cleaned = re.sub(r"^\[?\d{1,2}:\d{2}\]\s*", "", cleaned).strip()   # "[19:42] " imitiert
            # Auch "Funker:" (so heissen unbekannte Sprecher im Verlauf; Haiku
            # imitiert es, 27.11. live vorgelesen) und "Name (du):" wegputzen.
            cleaned = re.sub(rf"^(?:{re.escape(name)}|Funker)(?:\s*\(du\))?\s*:\s*", "", cleaned,
                             flags=re.IGNORECASE).strip()
            # Ebenso der Name des Angesprochenen ("Jörg: Klar, ..."): Haiku setzt den
            # Sprechernamen aus dem Verlauf vorne an (27.11. live vorgelesen).
            # Nur Namen, die im Verlauf als Sprecher stehen (kein "Ergebnis: 2:1").
            _sp = {re.sub(r"\s*\(du\)$", "", str(h[1])).strip() for h in (hist or []) if len(h) > 1}
            _sp = {x for x in _sp if 2 <= len(x) <= 25 and x.lower() != "funker"}
            if _sp:
                cleaned = re.sub(r"^(?:" + "|".join(re.escape(x) for x in sorted(_sp, key=len, reverse=True))
                                 + r")\s*:\s+", "", cleaned, flags=re.IGNORECASE).strip()
            # Emojis raus (werden vorgelesen, Prompt-Verbot reicht nicht immer)
            cleaned = self._EMOJI_RE.sub("", cleaned)
            # Regieanweisungen "*Setzt sich neben ihn.*" raus (10.11., Spielwiese):
            # wuerden sonst vorgelesen; einzelne Sternchen ebenso.
            # Betonung "*Funk*" (Mistral macht das oft) bleibt als Wort stehen
            # (18.11.: wurde mit geloescht, im Satz fehlten Woerter); nur
            # mehrwortige/satzartige Stellen und typische Verben ("*lacht*")
            # gelten als Regieanweisung.
            def _stern(m):
                inh = m.group(1).strip()
                if (len(inh.split()) <= 2 and not re.search(r"[.!?,…:;]", inh)
                        and not re.match(r"(lach|kicher|seufz|grins|zwinker|räusper|schmunzel|lächel|"
                                         r"nick|schweig|gähn|stöhn|hüstel|pfeif|umarm|küss|winkt|wink)",
                                         inh.lower())):
                    return inh
                return " "
            cleaned = re.sub(r"\*([^*\n]{1,300})\*", _stern, cleaned).replace("*", "")
            # "am Start" ist per Persona verboten, das Modell setzt es aber
            # trotzdem gern (2026-09-30: bei "wer ist noch QRV" jedes Mal) --
            # "bin am Start" -> "bin dabei" passt grammatisch immer.
            cleaned = re.sub(r"\bam Start\b", "dabei", cleaned, flags=re.IGNORECASE)
            cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
            # Modell wiederholt manchmal die KOMPLETTE Antwort ein zweites Mal
            # (leicht umformuliert, live beobachtet 2026-08-15 bei qwen3.5 nach
            # einer Websuche-Folgeantwort -- "...Zuschauen!Ich habe gerade..."
            # ohne jede Trennung). Bei gerader Satzanzahl pruefen, ob die
            # zweite Haelfte der ersten stark aehnelt, und wenn ja nur die
            # erste behalten.
            cleaned = self._collapse_self_repeat(cleaned)
            # Kumulative Wiederholung frueherer eigener Antworten (siehe
            # _strip_own_history_repeat) -- braucht room_name, deshalb erst
            # hier moeglich (nicht in der staticmethod oben).
            if room_name:
                cleaned = self._strip_own_history_repeat(room_name, cleaned)
            if cleaned and not _ist_skip(cleaned):
                ans = cleaned   # sonst: nicht gemeint / nichts zu sagen
            elif not cleaned:
                # Modell HAT geantwortet (kein SKIP), die Nachbearbeitung oben
                # hat aber alles entfernt. Darf im Debug-Panel nicht als
                # "Modell: SKIP" erscheinen -- das Panel zeigte am 2026-09-14
                # den Antworttext UND "SKIP" (widerspruechlich), und im Log
                # stand gar nichts.
                dropped = True
                log.warning("KI-Funker: Antwort durch Nachbearbeitung komplett entfernt: %.80s", raw)
        if do_trace:
            if dropped:
                self._debug_trace_get(room_name, trace_ts)["answer_dropped"] = True
            self.debug_trace_step(room_name, trace_ts, "LLM",
                                 "warn" if dropped else ("ok" if raw else "error"), _lldt,
                                 (f"Antwort verworfen (Nachbearbeitung): {raw}" if dropped
                                  else ans or raw or "(keine Antwort)")[:300])
        return (ans, raw or "") if with_raw else ans

    # Ausweich-Modell (03.11., User: "Mistral als Backup"): antwortet die Box
    # nicht, meldet sie einen Fehler oder braucht sie laenger als
    # ausweich_nach_s, antwortet Mistral (voice.bot.ausweich_provider =
    # "mistral", mistral_api_key, mistral_model). Firmenlast auf der Box
    # (bis ~20 s) und Ausfaelle wie das MTU-Problem am 30.10. faengt das ab.
    # Nur fuer Antworten, nicht fuer Vorwaermen/Mitschreiber/Rueckblick.
    _ausweich_letzt: tuple | None = None   # (Zeit, Grund, Sekunden Mistral, ok)

    _PROMPT_DIENSTE = (("anthropic", "Claude (Haiku)"), ("ollama", "GPU-Box (gemma4/Ollama)"),
                       ("mistral", "Mistral"), ("gemini", "Gemini"),
                       ("ollama_cloud", "Ollama Cloud"), ("grok", "Grok (xAI)"),
                       ("openrouter", "OpenRouter"), ("openai", "ChatGPT (OpenAI)"))

    def _prompt_zusatz(self, bot: dict, dienst: str, system: str) -> str:
        """Haengt den Zusatz aus voice.bot.prompt_zusatz[dienst] an die gemeinsame
        System-Anweisung -- gilt fuer den Dienst, der gerade antwortet (auch im Ausweich)."""
        z = bot.get("prompt_zusatz")
        t = (z.get(dienst) if isinstance(z, dict) else "") or ""
        t = str(t).strip()
        return f"{system}\n\n{t}" if t else system

    async def _llm_mit_ausweich(self, bot: dict, system: str, messages: list,
                                room_name: str = "", trace_ts: float | None = None,
                                force_model: bool = False) -> str:
        stufen = self._ausweich_stufen(bot)
        if not stufen or force_model:
            return await self._llm_ollama(bot, system, messages, room_name=room_name,
                                          trace_ts=trace_ts, force_model=force_model)
        grenze = float(bot.get("ausweich_nach_s", 20) or 0)
        aufruf = self._llm_ollama(bot, system, messages, room_name=room_name,
                                  trace_ts=trace_ts, force_model=force_model)
        _t0 = time.time()
        try:
            raw = await (asyncio.wait_for(aufruf, grenze) if grenze > 0 else aufruf)
            if raw:
                return raw
            grund = "Box-Fehler oder leere Antwort"
        except asyncio.TimeoutError:
            grund = f"Box braucht länger als {grenze:.0f} s"
        log.warning("KI-Funker: %s (%.1fs) -- Ausweich-Modell %s antwortet",
                    grund, time.time() - _t0, stufen[0][0])
        raw = ""
        for name, modell, aufruf_aw in stufen:
            _t1 = time.time()
            if room_name and trace_ts is not None:      # Box-Fehler ist ueberbrueckt
                self._debug_trace_get(room_name, trace_ts).pop("llm_fehler", None)
            raw = await aufruf_aw(bot, system, messages, room_name, trace_ts)
            dt = time.time() - _t1
            self._ausweich_letzt = (time.time(), f"{grund} -> {name}", round(dt, 1), bool(raw))
            if room_name and trace_ts is not None:
                self.debug_trace_step(room_name, trace_ts, "Ausweich-Modell",
                                      "ok" if raw else "error", dt,
                                      f"{grund} -- {name} {modell}"
                                      + ("" if raw else ": keine Antwort"))
            if raw:
                return raw
            grund = f"{name} ohne Antwort"
        return raw

    # Zweiter Ausweich (07.11.2026): Ollama Cloud mit Reflection "beam" --
    # dort voruebergehend kostenlos, danach HTTP 402 "Add usage credits".
    # Getestet auf 16 Archiv-Faellen: Median 4,6 s, keine Leerantworten.
    _cloud_gesperrt_bis: float = 0.0

    def _ausweich_stufen(self, bot: dict) -> list:
        """[(Name, Modell, Aufruf)] in Reihenfolge; leer = kein Ausweich."""
        st = []
        if ((bot.get("ausweich_provider") or "").strip().lower() == "mistral"
                and (bot.get("mistral_api_key") or "").strip()):
            st.append(("Mistral", bot.get("mistral_model") or "ministral-14b-latest", self._llm_mistral))
        if ((bot.get("ausweich2_provider") or "").strip().lower() == "ollama_cloud"
                and (bot.get("ollama_cloud_api_key") or "").strip()
                and time.time() >= self._cloud_gesperrt_bis):
            st.append(("Ollama Cloud", bot.get("ollama_cloud_model") or "beam", self._llm_ollama_cloud))
        if ((bot.get("ausweich2_provider") or "").strip().lower() == "gemini"
                and (bot.get("gemini_api_key") or "").strip()):
            st.append(("Gemini", bot.get("gemini_model") or "gemini-flash-lite-latest", self._llm_gemini))
        return st

    # Frei sortierbare Antwort-Kette (08.12.2026, User: "Ersatz variabler"):
    # voice.bot.kette = [{anbieter, modell, nach_s}, ...]. Die Stufen werden der
    # Reihe nach versucht; nach_s > 0 = hoechstens so lange warten, dann die
    # naechste Stufe (nicht bei der letzten). Fehlt "kette", gilt der alte
    # Aufbau (provider + ausweich_provider + ausweich2_provider).
    _KETTE_FELD = {"ollama": "ollama_model", "gemini": "gemini_model",
                   "anthropic": "anthropic_model", "mistral": "mistral_model",
                   "ollama_cloud": "ollama_cloud_model",
                   "grok": "grok_model",
                   "openrouter": "openrouter_model", "openai": "openai_model"}
    _KETTE_NAME = {"ollama": "GPU-Box", "gemini": "Gemini", "anthropic": "Claude",
                   "mistral": "Mistral", "ollama_cloud": "Ollama Cloud", "grok": "Grok (xAI)",
                   "openrouter": "OpenRouter", "openai": "ChatGPT (OpenAI)"}
    _KETTE_STD = {"ollama": "", "gemini": "gemini-flash-lite-latest",
                  "anthropic": "claude-haiku-5-5", "mistral": "ministral-14b-latest",
                  "ollama_cloud": "beam", "grok": "grok-4-fast-non-reasoning",
                  "openrouter": "google/gemma-4-31b-it:free", "openai": "gpt-5-mini"}
    _KETTE_SCHLUESSEL = {"gemini": "gemini_api_key", "anthropic": "anthropic_api_key",
                         "mistral": "mistral_api_key", "ollama_cloud": "ollama_cloud_api_key",
                         "grok": "grok_api_key", "openrouter": "openrouter_api_key",
                         "openai": "openai_api_key"}

    def _kette_modell(self, bot: dict, an: str) -> str:
        return (bot.get(self._KETTE_FELD.get(an, "")) or self._KETTE_STD.get(an, "") or "").strip()

    def _kette_alt(self, bot: dict) -> list:
        """Der bisherige feste Aufbau als Kette (Anzeige/Start, solange keine gespeichert ist)."""
        prov = (bot.get("provider") or "ollama").strip().lower()
        nach = float(bot.get("ausweich_nach_s", 20) or 0)
        reihe = [prov]
        if prov in ("anthropic", "ollama"):
            if prov == "anthropic":
                reihe.append("ollama")
            if (bot.get("ausweich_provider") or "").strip().lower() == "mistral":
                reihe.append("mistral")
            a2 = (bot.get("ausweich2_provider") or "").strip().lower()
            if a2 in ("gemini", "ollama_cloud"):
                reihe.append(a2)
        else:
            if (bot.get("gemini_api_key") or "").strip() and prov != "gemini":
                reihe.append("gemini")
            if bot.get("ollama_url") or bot.get("ollama_model"):
                reihe.append("ollama")
        out = []
        for a in reihe:
            if a in self._KETTE_FELD and all(x["anbieter"] != a for x in out):
                out.append({"anbieter": a, "modell": self._kette_modell(bot, a),
                            "nach_s": nach if a == "ollama" and len(reihe) > 1 else 0.0})
        return out

    def _kette_stufen(self, bot: dict) -> list:
        """Benutzbare Stufen der gespeicherten Kette: [{anbieter, name, modell, nach_s, fn}]."""
        k = bot.get("kette")
        if not isinstance(k, list):
            return []
        fns = {"ollama": self._llm_ollama, "gemini": self._llm_gemini, "anthropic": self._llm_anthropic,
               "mistral": self._llm_mistral, "ollama_cloud": self._llm_ollama_cloud,
               "grok": self._llm_grok, "openrouter": self._llm_openrouter,
               "openai": self._llm_openai}
        out = []
        for e in k:
            if not isinstance(e, dict):
                continue
            a = str(e.get("anbieter") or "").strip().lower()
            if a not in fns:
                continue
            sk = self._KETTE_SCHLUESSEL.get(a)
            if sk and not (bot.get(sk) or "").strip():
                continue
            if a == "ollama_cloud" and time.time() < self._cloud_gesperrt_bis:
                continue
            modell = str(e.get("modell") or "").strip() or self._kette_modell(bot, a)
            try:
                nach = max(0.0, min(180.0, float(e.get("nach_s") or 0)))
            except (TypeError, ValueError):
                nach = 0.0
            out.append({"anbieter": a, "name": self._KETTE_NAME[a], "modell": modell,
                        "nach_s": nach, "fn": fns[a]})
        return out

    async def _llm_kette(self, bot: dict, system: str, messages: list,
                         room_name: str = "", trace_ts: float | None = None,
                         bot_ollama: dict | None = None, ohne_limit: bool = False) -> str:
        """Stufen der Reihe nach, bis eine antwortet. ohne_limit: keine Wartegrenzen
        (Begruessung/Mitschreiber)."""
        stufen = self._kette_stufen(bot)
        grund = ""
        # 19.12.: Eine Stufe, die ihre Wartezeit ueberschreitet, wird NICHT mehr
        # abgebrochen, sie rechnet weiter, waehrend die naechste startet. Es gilt
        # die erste brauchbare Antwort. Vorher: Gemini 3 s abgebrochen, GPU-Box
        # 3 s abgebrochen, OpenRouter 429 -> Robert schwieg (18.12. 21:21),
        # obwohl Gemini eine halbe Sekunde spaeter fertig gewesen waere.
        laufend: dict = {}          # task -> (index, stufe, startzeit)

        def _ende(task) -> str:
            i, st, t1 = laufend.pop(task)
            try:
                raw = task.result() or ""
            except asyncio.CancelledError:
                raw = ""
            except Exception as e:
                log.warning("KI-Funker: %s Fehler: %s", st["name"], e)
                raw = ""
            dt = time.time() - t1
            self._llm_zeit_merken(st["anbieter"], st["modell"], dt, bool(raw),
                                  "" if raw else "Fehler oder leere Antwort")
            if i:
                self._ausweich_letzt = (time.time(), f"{grund} -> {st['name']}", round(dt, 1), bool(raw))
                if room_name and trace_ts is not None:
                    self.debug_trace_step(room_name, trace_ts, "Ausweich-Modell",
                                          "ok" if raw else "error", dt,
                                          f"{grund} -- {st['name']} {st['modell']}"
                                          + ("" if raw else ": keine Antwort"))
            if raw:
                if i:
                    log.warning("KI-Funker: Stufe %d (%s) antwortet nach %s (%.1fs)",
                                i + 1, st["name"], grund, dt)
            else:
                log.warning("KI-Funker: %s Fehler oder leere Antwort (%.1fs)", st["name"], dt)
            return raw

        def _aufraeumen():
            for t in list(laufend):
                t.cancel()
            laufend.clear()

        try:
            for i, s in enumerate(stufen):
                feld = self._KETTE_FELD[s["anbieter"]]
                b = dict(bot_ollama if (s["anbieter"] == "ollama" and bot_ollama is not None) else bot)
                if s["modell"]:
                    b[feld] = s["modell"]
                if i and room_name and trace_ts is not None:     # Fehler der Vorstufe ist ueberbrueckt
                    self._debug_trace_get(room_name, trace_ts).pop("llm_fehler", None)
                letzte = i == len(stufen) - 1
                grenze = 0.0 if (ohne_limit or letzte) else s["nach_s"]
                t1 = time.time()
                task = asyncio.ensure_future(s["fn"](b, system, messages, room_name, trace_ts))
                laufend[task] = (i, s, t1)
                frist = t1 + grenze if grenze > 0 else None
                while laufend:
                    warte = None if frist is None else max(0.0, frist - time.time())
                    fertig, _ = await asyncio.wait(list(laufend), timeout=warte,
                                                   return_when=asyncio.FIRST_COMPLETED)
                    if not fertig:                      # Wartezeit um, die Stufe rechnet weiter
                        log.warning("KI-Funker: %s länger als %.0f s -- nächste Stufe (rechnet weiter)",
                                    s["name"], grenze)
                        grund = f"{s['name']}: länger als {grenze:.0f} s"
                        break
                    for t in fertig:
                        raw = _ende(t)
                        if raw:
                            _aufraeumen()
                            self._stoerung_pruefen("kette", True, "", "✅ Antwort-Kette: antwortet wieder", schwelle=3)
                            return raw
                    if task not in laufend:             # diese Stufe ist gescheitert
                        grund = f"{s['name']}: Fehler oder leere Antwort"
                        if not letzte:
                            break                       # gleich die naechste Stufe
                        # letzte Stufe: auf noch rechnende fruehere warten
            # alle Stufen gestartet, noch rechnende abwarten
            while laufend:
                fertig, _ = await asyncio.wait(list(laufend), return_when=asyncio.FIRST_COMPLETED)
                for t in fertig:
                    raw = _ende(t)
                    if raw:
                        _aufraeumen()
                        self._stoerung_pruefen("kette", True, "", "✅ Antwort-Kette: antwortet wieder", schwelle=3)
                        return raw
        finally:
            _aufraeumen()
        self._stoerung_pruefen("kette", False,
                               "⚠️ Antwort-Kette: keine Stufe antwortet (zuletzt " + grund + ") – Robert und Susi schweigen",
                               "", schwelle=3)
        return ""

    async def _llm_ollama_cloud(self, bot: dict, system: str, messages: list,
                                room_name: str = "", trace_ts: float | None = None) -> str:
        """Chat ueber ollama.com (gleiche /api/chat wie ein eigener Ollama).
        Beam denkt immer; das Denken kommt in message.thinking, nicht im Text."""
        system = self._prompt_zusatz(bot, "ollama_cloud", system)
        key = (bot.get("ollama_cloud_api_key") or "").strip()
        model = (bot.get("ollama_cloud_model") or "beam").strip()
        url = (bot.get("ollama_cloud_url") or "https://ollama.com").rstrip("/")
        body = {"model": model, "stream": False,
                "messages": [{"role": "system", "content": system}] + list(messages),
                "options": {"temperature": float(bot.get("temperature", 0.4))}}
        for versuch in range(2):
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45)) as sess:
                    async with sess.post(f"{url}/api/chat", json=body,
                                         headers={"Authorization": f"Bearer {key}"}) as resp:
                        status = resp.status
                        data = await resp.json(content_type=None)
            except Exception as e:
                log.warning("KI-Funker: Ollama Cloud nicht erreichbar: %s", e)
                self._llm_fehler_merken(room_name, trace_ts, f"Ollama Cloud nicht erreichbar: {e}")
                return ""
            if status == 200 and isinstance(data, dict):
                text = ((data.get("message") or {}).get("content") or "").strip()
                # Emojis wuerde die Sprachausgabe vorlesen (im Test: "😄")
                return re.sub(r"\s{2,}", " ", self._EMOJI_RE.sub("", text)).strip()
            fehler = str((data or {}).get("error") if isinstance(data, dict) else data)[:160]
            if status in (429, 500, 502, 503) and versuch == 0:
                await asyncio.sleep(2)
                continue
            if status in (401, 402, 403):
                # Gratis-Zeit vorbei oder Schluessel ungueltig: eine Stunde
                # ueberspringen, statt bei jedem Ausfall erneut zu warten
                self._cloud_gesperrt_bis = time.time() + 3600
            log.warning("KI-Funker Ollama Cloud HTTP %d: %s", status, fehler)
            self._llm_fehler_merken(room_name, trace_ts, f"Ollama Cloud HTTP {status}: {fehler}")
            return ""
        return ""

    async def _llm_neben(self, bot: dict, system: str, messages: list) -> str:
        """Begruessung/Mitschreiber: gleicher Anbieter wie die Antworten,
        mit Ausweich (nur bei Box-Fehlern, ohne Zeitgrenze)."""
        if self._kette_stufen(bot):
            return await self._llm_kette(bot, system, messages, ohne_limit=True)
        provider = (bot.get("provider") or "ollama").strip().lower()
        if provider == "gemini":
            return await self._llm_gemini(bot, system, messages)
        if provider == "mistral":
            return await self._llm_mistral(bot, system, messages)
        if provider == "ollama_cloud":
            return await self._llm_ollama_cloud(bot, system, messages)
        if provider == "anthropic":
            raw = await self._llm_anthropic(bot, system, messages)
            if raw:
                return raw
        return await self._llm_mit_ausweich(dict(bot, ausweich_nach_s=0), system, messages)

    _CLAUDE_USAGE_PFAD = Path(__file__).with_name("claude_usage.json")

    def _claude_usage_buchen(self, u: dict, bot: dict) -> None:
        """Zaehlt Claude-Token je Tag (claude_usage.json, 90 Tage). Cache-Token
        werden wie normale Eingabe gezaehlt (leichte Ueberschaetzung)."""
        try:
            ein = (int(u.get("input_tokens") or 0) + int(u.get("cache_creation_input_tokens") or 0)
                   + int(u.get("cache_read_input_tokens") or 0))
            aus = int(u.get("output_tokens") or 0)
            try:
                d = json.loads(self._CLAUDE_USAGE_PFAD.read_text(encoding="utf-8"))
            except Exception:
                d = {}
            tage = d.setdefault("tage", {})
            heute = datetime.now().strftime("%Y-%m-%d")
            t = tage.setdefault(heute, {"anfragen": 0, "ein": 0, "aus": 0})
            t["anfragen"] += 1
            t["ein"] += ein
            t["aus"] += aus
            for k in sorted(tage)[:-90]:
                tage.pop(k, None)
            tmp = self._CLAUDE_USAGE_PFAD.with_suffix(".tmp")
            tmp.write_text(json.dumps(d, indent=1), encoding="utf-8")
            tmp.replace(self._CLAUDE_USAGE_PFAD)
        except Exception as e:
            log.warning("Claude-Verbrauch nicht gespeichert: %s", e)

    def _claude_usage_daten(self) -> dict:
        """Strukturierte Claude-Kosten fuer die KI-Seite (Zeilen, 14-Tage-Verlauf, Hochrechnung)."""
        try:
            tage = json.loads(self._CLAUDE_USAGE_PFAD.read_text(encoding="utf-8")).get("tage", {})
        except Exception:
            tage = {}
        b = self.cfg.get("voice", {}).get("bot", {})
        p_ein = float(b.get("anthropic_preis_ein", 0.10) or 0)
        p_aus = float(b.get("anthropic_preis_aus", 0.50) or 0)
        kurs = float(b.get("anthropic_usd_eur", 0.92) or 0)
        budget = float(b.get("anthropic_budget_eur_monat", 0) or 0)
        heute = datetime.now().date()
        def zeile(name, von, bis=None):
            a = e = o = 0
            for k, v in tage.items():
                try:
                    d = datetime.strptime(k, "%Y-%m-%d").date()
                except Exception:
                    continue
                if d >= von and (bis is None or d <= bis):
                    a += v.get("anfragen", 0); e += v.get("ein", 0); o += v.get("aus", 0)
            eur = (e * p_ein + o * p_aus) / 1e6 * kurs
            return {"name": name, "anfragen": a, "ein": e, "aus": o, "eur": eur}
        montag = heute - timedelta(days=heute.weekday())
        monat1 = heute.replace(day=1)
        gestern = heute - timedelta(days=1)
        zeilen = [zeile("Heute", heute), zeile("Gestern", gestern, gestern),
                  zeile("Woche (ab Mo)", montag), zeile("Monat", monat1)]
        verlauf = []
        for i in range(13, -1, -1):
            d = heute - timedelta(days=i)
            z = zeile(d.strftime("%d.%m."), d, d)
            verlauf.append({"tag": z["name"], "eur": z["eur"], "anfragen": z["anfragen"]})
        mt = zeilen[3]
        # Hochrechnung: Monatskosten / vergangene Tage x Tage im Monat
        import calendar
        tage_monat = calendar.monthrange(heute.year, heute.month)[1]
        prognose = mt["eur"] / heute.day * tage_monat if heute.day else 0
        return {"zeilen": zeilen, "verlauf": verlauf, "prognose_eur": prognose, "budget_eur": budget,
                "preis": f"{p_ein:.2f} $ ein / {p_aus:.2f} $ aus je 1 Mio. Token, Kurs {kurs:.2f}",
                "modell": (b.get("anthropic_model") or "claude-haiku-5-5")}

    def _claude_usage_text(self) -> str:
        """Verbrauch heute / Woche (ab Montag) / Monat als Text fuer die KI-Seite."""
        try:
            tage = json.loads(self._CLAUDE_USAGE_PFAD.read_text(encoding="utf-8")).get("tage", {})
        except Exception:
            return "Verbrauch: noch nichts gezählt"
        b = self.cfg.get("voice", {}).get("bot", {})
        p_ein = float(b.get("anthropic_preis_ein", 0.10) or 0)     # $ je 1 Mio. Token
        p_aus = float(b.get("anthropic_preis_aus", 0.50) or 0)
        kurs = float(b.get("anthropic_usd_eur", 0.92) or 0)
        jetzt = datetime.now()
        heute = jetzt.date()
        montag = heute - timedelta(days=heute.weekday())
        def summe(ab):
            a = e = o = 0
            for k, v in tage.items():
                try:
                    if datetime.strptime(k, "%Y-%m-%d").date() >= ab:
                        a += v.get("anfragen", 0); e += v.get("ein", 0); o += v.get("aus", 0)
                except Exception:
                    continue
            usd = (e * p_ein + o * p_aus) / 1e6
            return a, e, o, usd
        teile = []
        for name, ab in (("Heute", heute), ("Woche", montag), ("Monat", heute.replace(day=1))):
            a, e, o, usd = summe(ab)
            de = lambda x, n=0: f"{x:,.{n}f}".replace(",", "§").replace(".", ",").replace("§", ".")
            teile.append(f"{name}: {a} Anfr., {de(e)}/{de(o)} Token, {de(usd, 4)} $ (≈ {de(usd * kurs, 4)} €)")
        return "Verbrauch (ein/aus): " + " · ".join(teile)

    async def _llm_anthropic(self, bot: dict, system: str, messages: list,
                             room_name: str = "", trace_ts: float | None = None) -> str:
        """Chat-Aufruf an die Claude-API (Messages). Standard: Claude Haiku 5.5.
        Haiku 5.5 verwirft temperature/top_p/top_k (HTTP 400) -- darum nicht
        gesendet. Denken aus + effort low: kurze Funkantworten, schnell."""
        system = self._prompt_zusatz(bot, "anthropic", system)
        key = (bot.get("anthropic_api_key") or "").strip()
        if not key:
            log.warning("KI-Funker: Claude gewählt, aber kein anthropic_api_key gesetzt")
            self._llm_fehler_merken(room_name, trace_ts, "kein anthropic_api_key")
            return ""
        model = (bot.get("anthropic_model") or "claude-haiku-5-5").strip()
        msgs = [{"role": m["role"], "content": m["content"]} for m in messages
                if m.get("role") in ("user", "assistant") and (m.get("content") or "").strip()]
        if not msgs or msgs[0]["role"] != "user":
            msgs.insert(0, {"role": "user", "content": "(Funkverkehr)"})
        if msgs[-1]["role"] == "assistant":      # Prefill ist nicht erlaubt
            msgs.append({"role": "user", "content": "(weiter)"})
        body = {"model": model, "max_tokens": int(bot.get("anthropic_max_tokens", 400) or 400),
                "system": system, "messages": msgs,
                "thinking": {"type": "disabled"},
                "output_config": {"effort": (bot.get("anthropic_effort") or "low").strip()}}
        if bot.get("anthropic_cache", True):
            # Prompt-Cache (02.12.): System-Prompt (Persona, Regeln, Tagesprogramm)
            # steht bei jeder Anfrage gleich vorn -> aus dem Cache kommt der erste
            # Token schneller und die Eingabe kostet 90 % weniger. Wirkt erst ab
            # der Mindestgroesse des Modells, sonst still ohne Effekt.
            body["system"] = [{"type": "text", "text": system,
                               "cache_control": {"type": "ephemeral"}}]
        hdrs = {"x-api-key": key, "anthropic-version": "2023-06-01",
                "content-type": "application/json"}
        _cb = _BOT_STREAM_CB.get()
        if _cb and bot.get("anthropic_stream"):
            erg = await self._llm_anthropic_stream(bot, body, hdrs, model, _cb)
            if erg is not None:
                return erg
            log.info("KI-Funker: Claude-Streaming ohne Ergebnis -- normaler Aufruf")
        for versuch in range(2):
            try:
                timeout = aiohttp.ClientTimeout(total=float(bot.get("anthropic_timeout_s", 20) or 20))
                async with aiohttp.ClientSession(timeout=timeout) as sess:
                    async with sess.post("https://api.anthropic.com/v1/messages",
                                         json=body, headers=hdrs) as resp:
                        status = resp.status
                        data = await resp.json(content_type=None)
            except Exception as e:
                log.warning("KI-Funker: Claude nicht erreichbar: %s", e)
                self._llm_fehler_merken(room_name, trace_ts, f"Claude nicht erreichbar: {e}")
                return ""
            if status == 200 and isinstance(data, dict):
                if data.get("stop_reason") == "refusal":
                    log.warning("KI-Funker: Claude lehnt ab (%s)", data.get("stop_details"))
                    self._llm_fehler_merken(room_name, trace_ts, "Claude: Ablehnung (refusal)")
                    return ""
                text = "".join(b.get("text", "") for b in (data.get("content") or [])
                               if isinstance(b, dict) and b.get("type") == "text").strip()
                u = data.get("usage") or {}
                if u:
                    log.info("KI-Funker Claude Token: %s ein, %s aus (%s)%s", u.get("input_tokens"),
                             u.get("output_tokens"), model,
                             (" Cache: %s gelesen, %s geschrieben" % (u.get("cache_read_input_tokens"),
                              u.get("cache_creation_input_tokens"))) if (u.get("cache_read_input_tokens")
                              or u.get("cache_creation_input_tokens")) else "")
                    self._claude_usage_buchen(u, bot)
                return re.sub(r"\s{2,}", " ", self._EMOJI_RE.sub("", text)).strip()
            err = data.get("error") if isinstance(data, dict) else None
            fehler = str((err or {}).get("message") if isinstance(err, dict) else data)[:160]
            if status == 400 and "thinking" in fehler.lower() and "thinking" in body:
                body.pop("thinking")             # Modell ohne abschaltbares Denken
                continue
            if status in (429, 500, 502, 503, 529) and versuch == 0:
                await asyncio.sleep(1.5)
                continue
            log.warning("KI-Funker Claude HTTP %d: %s", status, fehler)
            self._llm_fehler_merken(room_name, trace_ts, f"Claude HTTP {status}: {fehler}")
            return ""
        return ""

    async def _llm_anthropic_stream(self, bot: dict, body: dict, hdrs: dict,
                                    model: str, cb) -> str | None:
        """Wie der normale Aufruf, aber mit stream=true: cb(text) bekommt jedes
        Stueck sofort. Rueckgabe wie _llm_anthropic; None = es kam gar nichts
        (Aufrufer macht den normalen Aufruf)."""
        teile: list[str] = []
        usage: dict = {}
        stop = ""
        try:
            timeout = aiohttp.ClientTimeout(total=float(bot.get("anthropic_timeout_s", 20) or 20))
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post("https://api.anthropic.com/v1/messages",
                                     json=dict(body, stream=True), headers=hdrs) as resp:
                    if resp.status != 200:
                        log.warning("KI-Funker Claude-Stream HTTP %d: %s", resp.status,
                                    (await resp.text())[:160])
                        return None
                    async for raw in resp.content:
                        zeile = raw.decode("utf-8", "replace").strip()
                        if not zeile.startswith("data:"):
                            continue
                        try:
                            d = json.loads(zeile[5:].strip())
                        except ValueError:
                            continue
                        t = d.get("type")
                        if t == "content_block_delta":
                            dl = d.get("delta") or {}
                            if dl.get("type") == "text_delta" and dl.get("text"):
                                teile.append(dl["text"])
                                try:
                                    cb(dl["text"])
                                except Exception as e:
                                    log.warning("KI-Funker Stream-Callback: %s", e)
                        elif t == "message_start":
                            usage.update((d.get("message") or {}).get("usage") or {})
                        elif t == "message_delta":
                            usage.update(d.get("usage") or {})
                            stop = (d.get("delta") or {}).get("stop_reason") or stop
                        elif t == "error":
                            raise RuntimeError(str(d.get("error"))[:160])
        except Exception as e:
            log.warning("KI-Funker Claude-Stream abgebrochen: %s", e)
            if not teile:
                return None
        if stop == "refusal":
            return ""
        if usage:
            log.info("KI-Funker Claude Token: %s ein, %s aus (%s) [Stream]%s", usage.get("input_tokens"),
                     usage.get("output_tokens"), model,
                     (" Cache: %s gelesen, %s geschrieben" % (usage.get("cache_read_input_tokens"),
                      usage.get("cache_creation_input_tokens"))) if (usage.get("cache_read_input_tokens")
                      or usage.get("cache_creation_input_tokens")) else "")
            self._claude_usage_buchen(usage, bot)
        text = "".join(teile).strip()
        return re.sub(r"\s{2,}", " ", self._EMOJI_RE.sub("", text)).strip()

    async def _llm_grok(self, bot, system, messages, room_name="", trace_ts=None) -> str:
        return await self._llm_openai_art(bot, system, messages, room_name, trace_ts, "Grok", "grok",
                                          "https://api.x.ai/v1", "grok-4-fast-non-reasoning")

    async def _llm_openrouter(self, bot, system, messages, room_name="", trace_ts=None) -> str:
        return await self._llm_openai_art(bot, system, messages, room_name, trace_ts, "OpenRouter", "openrouter",
                                          "https://openrouter.ai/api/v1", "google/gemma-4-31b-it:free")

    async def _llm_openai(self, bot, system, messages, room_name="", trace_ts=None) -> str:
        return await self._llm_openai_art(bot, system, messages, room_name, trace_ts, "ChatGPT", "openai",
                                          "https://api.openai.com/v1", "gpt-5-mini")

    async def _llm_openai_art(self, bot: dict, system: str, messages: list,
                              room_name: str, trace_ts, name: str, pre: str,
                              std_url: str, std_modell: str) -> str:
        """Chat-Aufruf an eine OpenAI-kompatible API (Grok, OpenRouter): Felder
        <pre>_api_key / <pre>_model / <pre>_url."""
        system = self._prompt_zusatz(bot, pre, system)
        key = (bot.get(pre + "_api_key") or "").strip()
        model = (bot.get(pre + "_model") or std_modell).strip()
        url = (bot.get(pre + "_url") or std_url).rstrip("/")
        if pre == "openrouter":
            model = await self._openrouter_modell_pruefen(model)
        messages = list(messages)
        if not messages or messages[-1].get("role") == "assistant":
            messages.append({"role": "user", "content": "(weiter)"})
        body = {"model": model,
                "messages": [{"role": "system", "content": system}] + messages,
                "temperature": float(bot.get("temperature", 0.4)),
                "max_tokens": 1500}
        if pre == "openai":
            # neuere Modelle: max_completion_tokens, kaum Denken; aeltere lehnen das ab
            # (siehe 400-Rueckfaelle unten)
            body["max_completion_tokens"] = body.pop("max_tokens")
            body["reasoning_effort"] = "minimal"
        if pre == "openrouter":
            # Denken aus (Funk braucht kurze, schnelle Antworten); Modelle, die
            # immer denken, lehnen es ab oder ignorieren es (siehe 400-Rueckfall unten)
            body["reasoning"] = {"enabled": False}
        for versuch in range(4):
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45)) as sess:
                    async with sess.post(f"{url}/chat/completions", json=body,
                                         headers={"Authorization": f"Bearer {key}"}) as resp:
                        status = resp.status
                        data = await resp.json(content_type=None)
            except Exception as e:
                log.warning("KI-Funker: %s nicht erreichbar: %s", name, e)
                self._llm_fehler_merken(room_name, trace_ts, f"{name} nicht erreichbar: {e}")
                return ""
            if status == 200 and isinstance(data, dict):
                inhalt = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
                if isinstance(inhalt, list):
                    inhalt = "".join(t.get("text", "") for t in inhalt
                                     if isinstance(t, dict) and t.get("type") == "text")
                text = re.sub(r"\s{2,}", " ", self._EMOJI_RE.sub("", str(inhalt))).strip()
                if not text:
                    ch = (data.get("choices") or [{}])[0]
                    msg = ch.get("message") or {}
                    grund = (f"leere Antwort, Abbruchgrund {ch.get('finish_reason')}"
                             + (", nur Denktext" if (msg.get("reasoning") or msg.get("reasoning_content")) else "")
                             + (f", Fehler {data['error']}" if data.get("error") else ""))
                    log.warning("KI-Funker %s (%s): %s", name, model, grund)
                    self._llm_fehler_merken(room_name, trace_ts, f"{name} {model}: {grund}"[:200])
                return text
            fehler = data.get("error") or data.get("message") or data if isinstance(data, dict) else data
            if isinstance(fehler, dict):
                fehler = fehler.get("message") or fehler
            fehler = str(fehler)[:160]
            if status == 400 and "reasoning" in body and "reasoning" in str(fehler).lower():
                body.pop("reasoning")          # Modell kennt den Parameter nicht
                continue
            if status == 400 and pre == "openai":
                fl = str(fehler).lower()
                if "reasoning_effort" in body and "reasoning_effort" in fl:
                    body.pop("reasoning_effort"); continue
                if "temperature" in body and "temperature" in fl:
                    body.pop("temperature"); continue          # manche Modelle nur Standardwert
                if "max_completion_tokens" in body and "max_completion_tokens" in fl:
                    body["max_tokens"] = body.pop("max_completion_tokens"); continue
                if "max_tokens" in body and "max_tokens" in fl:
                    body["max_completion_tokens"] = body.pop("max_tokens"); continue
            if status in (429, 500, 502, 503) and versuch == 0:
                await asyncio.sleep(2)
                continue
            log.warning("KI-Funker %s HTTP %d: %s", name, status, fehler)
            self._llm_fehler_merken(room_name, trace_ts, f"{name} HTTP {status}: {fehler}")
            return ""
        return ""

    async def _llm_mistral(self, bot: dict, system: str, messages: list,
                           room_name: str = "", trace_ts: float | None = None) -> str:
        """Chat-Aufruf an die Mistral-API (OpenAI-artig). Large 4 denkt immer
        vorher nach -- abschalten geht nicht, nur reasoning_effort low; der
        Denkteil kommt als eigener Inhaltsblock und wird hier weggelassen."""
        system = self._prompt_zusatz(bot, "mistral", system)
        key = (bot.get("mistral_api_key") or "").strip()
        model = (bot.get("mistral_model") or "ministral-14b-latest").strip()
        messages = list(messages)
        if not messages or messages[-1].get("role") == "assistant":
            # Mistral verlangt user/tool als letzte Rolle (HTTP 400, 10.11.:
            # Spielwiese beginnt nach der eigenen letzten Zeile)
            messages.append({"role": "user", "content": "(weiter)"})
        body = {"model": model,
                "messages": [{"role": "system", "content": system}] + messages,
                "temperature": float(bot.get("temperature", 0.4)),
                "max_tokens": 1500}
        effort = (bot.get("mistral_reasoning_effort") or "low").strip()
        if effort:
            body["reasoning_effort"] = effort
        for versuch in range(2):
            # Limit des Gratis-Tarifs (18.11., aus den Antwortkoepfen): 2 Anfragen
            # pro Minute fuer den ganzen Schluessel. Ist es voll, gar nicht erst
            # fragen (kein 429, keine Wartezeit) -- der Aufrufer weicht auf Gemini/
            # GPU-Box aus. voice.bot.mistral_max_pro_min (Standard 2).
            try:
                _max = int(bot.get("mistral_max_pro_min", 2) or 0)
            except (TypeError, ValueError):
                _max = 2
            if not hasattr(self, "_mistral_zeiten"):
                self._mistral_zeiten = []
            _jetzt = time.time()
            self._mistral_zeiten = [t for t in self._mistral_zeiten if _jetzt - t < 61.0]
            if _max > 0 and len(self._mistral_zeiten) >= _max:
                log.info("KI-Funker: Mistral-Minutenlimit (%d) ausgeschoepft -- Ausweich", _max)
                self._llm_fehler_merken(room_name, trace_ts, "Mistral: Minutenlimit ausgeschöpft")
                return ""
            self._mistral_zeiten.append(_jetzt)
            try:
                timeout = aiohttp.ClientTimeout(total=45)
                async with aiohttp.ClientSession(timeout=timeout) as sess:
                    async with sess.post("https://api.mistral.ai/v1/chat/completions", json=body,
                                         headers={"Authorization": f"Bearer {key}"}) as resp:
                        status = resp.status
                        data = await resp.json(content_type=None)
            except Exception as e:
                log.warning("KI-Funker: Mistral nicht erreichbar: %s", e)
                self._llm_fehler_merken(room_name, trace_ts, f"Mistral nicht erreichbar: {e}")
                return ""
            if status == 200:
                inhalt = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
                if isinstance(inhalt, list):
                    inhalt = "".join(t.get("text", "") for t in inhalt
                                     if isinstance(t, dict) and t.get("type") == "text")
                return str(inhalt).strip()
            fehler = str(data.get("message") or data)[:160] if isinstance(data, dict) else str(data)[:160]
            if status == 400 and "reasoning_effort" in fehler and "reasoning_effort" in body:
                body.pop("reasoning_effort")      # Modell ohne Denk-Stufen
                continue
            if status == 429:
                # Mistral zaehlt anders als wir: die naechsten 60 s als voll merken
                self._mistral_zeiten = [time.time()] * max(1, int(bot.get("mistral_max_pro_min", 2) or 2))
            log.warning("KI-Funker Mistral HTTP %d: %s", status, fehler)
            self._llm_fehler_merken(room_name, trace_ts, f"Mistral HTTP {status}: {fehler}")
            return ""
        return ""

    async def _llm_ollama(self, bot: dict, system: str, messages: list,
                          room_name: str = "", trace_ts: float | None = None,
                          force_model: bool = False) -> str:
        """Chat-Aufruf an einen Ollama-Server. Liefert rohen Antworttext ("" bei Fehler).

        Bei aktivierter Websuche wird dem Modell zusaetzlich zum Regex-Trigger
        (siehe _BOT_SEARCH_RE, faengt nur explizite "such mal nach X"-Befehle)
        das echte websearch-Tool angeboten -- das Modell kann so auch von sich
        aus nachschlagen, wenn es ein erwaehntes Thema nicht kennt, statt zu
        halluzinieren. Bei Tool-Call: zweite Anfrage mit Suchergebnis als
        tool-Nachricht, liefert dann die eigentliche Antwort."""
        system = self._prompt_zusatz(bot, "ollama", system)
        ar    = self.cfg.get("voice", {}).get("auto_reply", {})
        url   = (bot.get("ollama_url") or ar.get("ollama_url")
                 or "http://127.0.0.1:11434").rstrip("/")
        do_trace = bool(room_name) and trace_ts is not None
        full_messages = [{"role": "system", "content": system}] + messages
        hdrs = self._ollama_headers(bot.get("ollama_token"))

        # Bereits geladenes Modell bevorzugen statt stur das konfigurierte
        # anzufordern -- vermeidet einen kompletten Neu-Load (~10-15s), wenn
        # z.B. gerade interaktiv über Open WebUI ein anderes Modell laeuft.
        # ACHTUNG: Persona/Prompt/Temperature sind speziell auf das konfigurierte
        # Modell (Aura-Medium alias gemma4) abgestimmt -- laeuft zufaellig ein
        # komplett anderes Modell, kann sich Robert dadurch spuerbar anders
        # verhalten. Faellt still auf das konfigurierte Modell zurueck, wenn
        # gerade nichts geladen ist oder die Abfrage fehlschlaegt.
        model   = bot.get("ollama_model") or "qwen3:14b"
        num_ctx = int(bot.get("ollama_num_ctx", 97280))
        # force_model=True (gezieltes Modell-Vergleichstesten im Debug-Panel)
        # ueberspringt die Auto-Erkennung komplett -- sonst wuerde das dort
        # explizit gewaehlte Modell sofort wieder durch das gerade geladene
        # ersetzt werden (2026-08-15 als Bug gemeldet: Test griff nicht).
        geladener_ctx = None
        if not force_model or num_ctx < 0:
            try:
                ps_timeout = aiohttp.ClientTimeout(total=5)
                async with aiohttp.ClientSession(timeout=ps_timeout) as sess:
                    async with sess.get(f"{url}/api/ps", headers=hdrs) as resp:
                        if resp.status == 200:
                            loaded = (await resp.json()).get("models") or []
                            if loaded:
                                entry = loaded[0]
                                geladener_ctx = entry.get("context_length")
                                loaded_name = entry.get("name") or entry.get("model")
                                if loaded_name and loaded_name != model and not force_model:
                                    log.info("KI-Funker: nutze bereits geladenes Modell %s "
                                            "statt konfiguriertem %s (spart Neu-Load)",
                                            loaded_name, model)
                                    model = loaded_name
                                # ACHTUNG (2026-08-10, wieder entfernt): das
                                # Kontextfenster des laufenden Modells NICHT mehr
                                # uebernehmen -- wenn ein anderer Client (Open
                                # WebUI) selbst mit wechselnden num_ctx anfragt,
                                # jagt dieser Code dem jeweils zuletzt gesehenen
                                # Wert hinterher und verursacht dadurch staendige
                                # Neu-Loads (Ping-Pong), statt sie zu vermeiden.
                                # Eigener fester Wert (ollama_num_ctx) ist stabiler.
            except Exception as e:
                log.debug("KI-Funker: /api/ps nicht erreichbar (%s) -- nutze konfiguriertes Modell/Kontext", e)
        # -1 = Kontext des GERADE GELADENEN Modells uebernehmen (2026-09-23).
        # Fuers Modell-Testen: laedt der User ein Modell mit kleinerem Kontext
        # (Messung 23.09.: 25600), zwingt jede Abweichung Ollama zum kompletten
        # Neu-Load. Weglassen (0) hilft dabei NICHT: Ollama nimmt dann seinen
        # eigenen Standard -- am 23.09. im Log der Box nachgemessen 4096, was
        # ausserdem zu klein fuer Roberts Prompt ist (dessen Anfrage zaehlte
        # 5825 Tokens). Nur der uebernommene Wert laesst die laufende Instanz
        # in Ruhe. ACHTUNG: Ist das Testmodell mit weniger Kontext geladen als
        # Roberts Prompt braucht, wird dessen Anfang abgeschnitten. Bewusst NICHT der Standard: sobald ein
        # anderer Client (Open WebUI) mit wechselnden Werten anfragt, jagt
        # Robert dem hinterher -- das war 2026-08-10 der Grund fuer den festen
        # Wert (Neu-Lade-Ping-Pong).
        if num_ctx < 0:
            if geladener_ctx:
                num_ctx = int(geladener_ctx)
                log.info("KI-Funker: nutze Kontextfenster des geladenen Modells (%d)", num_ctx)
                if num_ctx < 8192:
                    log.warning("KI-Funker: geladenes Kontextfenster %d ist klein -- Roberts "
                                "Prompt (~6000 Tokens) wird dabei vorne abgeschnitten", num_ctx)
            else:
                # Nichts geladen oder /api/ps nicht erreichbar: dann ist auch
                # nichts zu schonen -> normaler Standardwert. NICHT das Feld
                # weglassen: Ollamas eigener Standard ist 4096 (23.09. im Log
                # der Box gemessen) und schneidet Roberts Prompt ab.
                num_ctx = int(self._BOT_DEFAULTS.get("ollama_num_ctx", 97280))
                log.info("KI-Funker: kein Modell geladen -- Kontextfenster %d", num_ctx)
        # num_ctx: fest aus voice.bot.ollama_num_ctx (Default 97280). Bewusst
        # NICHT dynamisch vom gerade geladenen Modell uebernommen (siehe
        # Kommentar oben) -- das verursachte Neu-Lade-Ping-Pong, wenn andere
        # Clients (Open WebUI) selbst wechselnde num_ctx anfragen.
        # 0 = Feld GAR NICHT mitschicken (2026-09-23): dann behaelt Ollama das
        # Kontextfenster, mit dem das Modell gerade geladen ist. Fuers
        # Modell-Testen -- sonst laedt Roberts naechste Antwort ein mit
        # kleinerem Kontext geladenes Testmodell mit SEINEM Wert neu und haelt
        # es per keep_alive stundenlang so fest.
        optionen = {"num_predict": int(bot.get("ollama_num_predict", 150)),
                    "temperature": float(bot.get("temperature", 0.4))}
        if num_ctx > 0:
            optionen["num_ctx"] = num_ctx
        body = {"model": model,
                "messages": full_messages,
                "stream": False, "keep_alive": bot.get("ollama_keep_alive", 0),
                "options": optionen,
                # Immer aus: bei Thinking-Modellen (qwen3, gemma4, deepseek-r1, …)
                # frisst der Grübel-Block sonst das ganze num_predict-Budget auf
                # (done_reason="length" BEVOR ueberhaupt eine sichtbare Antwort
                # entsteht -- Robert "antwortet" dann mit leerem Text, wirkt wie
                # SKIP). Bei Modellen ohne Thinking-Modus wird das Feld einfach
                # ignoriert, schadet also nicht.
                "think": False}
        self._llm_zuletzt = time.time()   # fuers Vorwaermen: GPU gerade warm
        tools = []
        if (bot.get("websearch") or {}).get("enabled"):
            tools += self._BOT_WEBSEARCH_TOOL
        if tools:
            body["tools"] = tools
        try:
            timeout = aiohttp.ClientTimeout(total=180)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(f"{url}/api/chat", json=body,
                                     headers=hdrs) as resp:
                    if resp.status != 200:
                        fehler = (await resp.text())[:160]
                        log.warning("KI-Funker Ollama HTTP %d: %s", resp.status, fehler)
                        # Fuer _bot_reply merken: das ist KEIN SKIP des Modells.
                        # (2026-09-25: "Model 'gemma4:12b' is unavailable" stand
                        # im Log als "nicht gemeint (SKIP)" -- Robert schwieg
                        # auf einen Ruf, und es sah nach Absicht aus.)
                        if room_name and trace_ts is not None:
                            self._debug_trace_get(room_name, trace_ts)["llm_fehler"] = \
                                f"HTTP {resp.status}: {fehler}"
                        return ""
                    data = await resp.json()
        except Exception as e:
            log.warning("KI-Funker: Ollama nicht erreichbar (%s): %s", url, e)
            if room_name and trace_ts is not None:
                self._debug_trace_get(room_name, trace_ts)["llm_fehler"] = f"nicht erreichbar: {e}"
            return ""

        msg = data.get("message") or {}
        tool_calls = msg.get("tool_calls") or []
        if not tool_calls:
            return (msg.get("content") or "").strip()

        call = tool_calls[0]
        fn   = call.get("function") or {}
        args = fn.get("arguments") or {}
        query = str(args.get("query") or "").strip()[:200]
        _t0 = time.time()
        result = await self._bot_websearch(bot, query) if query else ""
        _sdt = time.time() - _t0
        log.info("KI-Funker Websuche (Tool-Call, Modell-Initiative): %.1fs -- %r",
                 _sdt, query)
        if do_trace:
            self.debug_trace_step(room_name, trace_ts, "Websuche", "ok" if result else "warn",
                                 _sdt, f"[Modell-Initiative] {query}: " +
                                 (result[:200] if result else "keine Treffer"))
        result = result or "(SUCHE FEHLGESCHLAGEN: kein Ergebnis, die Suchdienste sind gerade nicht erreichbar. Du hast also KEINE aktuellen Infos dazu. Sag ehrlich und kurz, dass du das gerade nicht nachschauen kannst. Erfinde auf KEINEN Fall Wetter, Nachrichten oder Ergebnisse.)"
        follow = full_messages + [
            {"role": "assistant", "content": msg.get("content") or "", "tool_calls": tool_calls},
            # Gleiche Regel wie im Prompt-Kopf (_bot_build_prompt) -- im
            # Tool-Pfad fehlt der dort, weil das Modell selbst gesucht hat.
            # 2026-09-15: Bing lieferte zu "Herbstwoche Termin" nur Wochen-
            # Rechner, Robert machte daraus trotzdem "15. bis 17. November".
            {"role": "tool", "content": (
                "Suchergebnisse -- nenne NUR Daten, Termine, Zahlen und Fakten, "
                "die wörtlich hier drinstehen. Passt nichts zur Frage, sag "
                "ehrlich, dass du nichts gefunden hast, und erfinde nichts:\n"
                + (result or "keine Treffer gefunden"))},
        ]
        body2 = {**body, "messages": follow}
        body2.pop("tools", None)   # zweite Runde: kein erneuter Tool-Call noetig
        try:
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(f"{url}/api/chat", json=body2,
                                     headers=hdrs) as resp:
                    if resp.status != 200:
                        fehler = (await resp.text())[:120]
                        log.warning("KI-Funker Ollama (nach Tool-Call) HTTP %d: %s",
                                    resp.status, fehler)
                        self._llm_fehler_merken(room_name, trace_ts,
                                                f"nach Websuche HTTP {resp.status}: {fehler}")
                        return ""
                    data2 = await resp.json()
        except Exception as e:
            log.warning("KI-Funker: Ollama nicht erreichbar (Tool-Call-Folgeanfrage, %s): %s",
                       url, e)
            self._llm_fehler_merken(room_name, trace_ts, f"nach Websuche nicht erreichbar: {e}")
            return ""
        return ((data2.get("message") or {}).get("content") or "").strip()

    # Ausweich-Kette fuer Gemini (2026-09-29): Google nimmt alte Modelle ohne
    # Vorwarnung aus dem Angebot (2.5-flash* liefert 404 "no longer available")
    # und einzelne Modelle melden zeitweise 503. Dann wird das naechste Modell
    # versucht. Die "-latest"-Aliase wandern von selbst mit dem Angebot mit.
    _GEMINI_ALIAS = ("gemini-flash-lite-latest", "gemini-flash-latest")
    _GEMINI_WEITER = {404, 429, 500, 502, 503, 504}   # Modell/Lastproblem -> naechstes
    _GEMINI_MAX_VERSUCHE = 4
    _GEMINI_LISTE_TTL_S = 6 * 3600
    _GEMINI_TOT_S = 6 * 3600
    _gemini_liste: tuple = (0.0, [])
    _gemini_tot: dict = {}
    _gemini_ausweich: tuple | None = None   # (Zeit, gewuenschtes, genutztes Modell)

    async def _gemini_modellkette(self, bot: dict, key: str) -> list[str]:
        """Konfiguriertes Modell, dann die -latest-Aliase, dann die neuesten
        stabilen flash-lite/flash-Modelle laut ListModels (6 h gemerkt).
        Modelle, die zuletzt 404 lieferten, werden 6 h lang uebersprungen."""
        eigenes = bot.get("gemini_model") or "gemini-flash-lite-latest"
        dyn: list[str] = []
        zeit, liste = self._gemini_liste
        if time.time() - zeit > self._GEMINI_LISTE_TTL_S:
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                    async with sess.get(
                            "https://generativelanguage.googleapis.com/v1beta/models?pageSize=200",
                            headers={"x-goog-api-key": key}) as resp:
                        data = await resp.json(content_type=None)
                liste = [m["name"].replace("models/", "") for m in data.get("models", [])
                         if "generateContent" in m.get("supportedGenerationMethods", [])]
            except Exception as e:
                log.debug("Gemini-Modellliste: %s", e)
            self._gemini_liste = (time.time(), liste)   # auch bei Fehler, sonst Dauerabfrage
        def _ver(n: str):
            m = re.match(r"^gemini-(\d+(?:\.\d+)?)-flash(-lite)?$", n)
            return (float(m.group(1)), bool(m.group(2))) if m else None
        stabil = [(n, _ver(n)) for n in liste if _ver(n)]
        for lite in (True, False):
            dyn += [n for n, v in sorted((x for x in stabil if x[1][1] == lite),
                                         key=lambda x: -x[1][0])][:2]
        jetzt = time.time()
        kette: list[str] = []
        # erst alle Lite-Modelle (eigene Kontingente, grosszuegiger), dann Flash
        for n in (eigenes, self._GEMINI_ALIAS[0], *dyn[:2], *self._GEMINI_ALIAS[1:], *dyn[2:]):
            if n not in kette and jetzt - self._gemini_tot.get(n, 0.0) > self._GEMINI_TOT_S:
                kette.append(n)
        return kette[:self._GEMINI_MAX_VERSUCHE] or [eigenes]

    def _llm_fehler_merken(self, room_name: str, trace_ts, text: str) -> None:
        """Fuer _bot_reply: leere Antwort war ein Fehler, kein SKIP."""
        self._llm_fehler_letzt = (time.time(), text)      # fuer den Trockentest
        if room_name and trace_ts is not None:
            self._debug_trace_get(room_name, trace_ts)["llm_fehler"] = text

    async def _llm_gemini(self, bot: dict, system: str, messages: list,
                          room_name: str = "", trace_ts: float | None = None) -> str:
        """Chat-Aufruf an Google Gemini (generateContent). Liefert rohen
        Antworttext ("" bei Fehler). Websuche/Grounding braucht bezahltes
        Kontingent und ist daher hier nicht aktiviert. Faellt das Modell aus
        (abgekuendigt/ueberlastet), versucht es die Ausweich-Kette."""
        system = self._prompt_zusatz(bot, "gemini", system)
        key = (bot.get("gemini_api_key") or "").strip()
        if not key:
            log.warning("KI-Funker: Gemini gewählt, aber kein gemini_api_key gesetzt")
            self._llm_fehler_merken(room_name, trace_ts, "kein gemini_api_key")
            return ""
        contents = [{"role": "model" if m["role"] == "assistant" else "user",
                     "parts": [{"text": m["content"]}]} for m in messages]
        body = {"systemInstruction": {"parts": [{"text": system}]},
                "contents": contents,
                "generationConfig": {"temperature": float(bot.get("temperature", 0.4)),
                                     "maxOutputTokens": 200}}
        kette = await self._gemini_modellkette(bot, key)
        for i, model in enumerate(kette):
            url = ("https://generativelanguage.googleapis.com/v1beta/models/"
                   f"{model}:generateContent")
            try:
                timeout = aiohttp.ClientTimeout(total=20 if len(kette) > 1 else 60)
                async with aiohttp.ClientSession(timeout=timeout) as sess:
                    async with sess.post(url, json=body,
                                         headers={"x-goog-api-key": key}) as resp:
                        data = await resp.json(content_type=None)
                        status = resp.status
            except Exception as e:
                log.warning("KI-Funker: Gemini %s nicht erreichbar: %s", model, e)
                continue
            if status == 200:
                if i > 0:
                    log.warning("KI-Funker: Gemini-Modell %s nicht nutzbar, Ausweichmodell %s antwortet",
                                kette[0], model)
                    self._gemini_ausweich = (time.time(), kette[0], model)
                cands = data.get("candidates") or []
                if not cands:
                    return ""
                parts = (cands[0].get("content", {}) or {}).get("parts", []) or []
                return "".join(p.get("text", "") for p in parts).strip()
            msg = str((data.get("error", {}) or {}).get("message", ""))
            log.warning("KI-Funker Gemini %s HTTP %d: %s", model, status, msg[:140])
            if status == 404:
                self._gemini_tot[model] = time.time()
            if status not in self._GEMINI_WEITER:
                self._llm_fehler_merken(room_name, trace_ts, f"Gemini HTTP {status}: {msg[:120]}")
                return ""    # Key/Anfrage falsch -- ein anderes Modell hilft nicht
        self._llm_fehler_merken(room_name, trace_ts, "Gemini: kein Modell der Ausweich-Kette erreichbar")
        return ""

    async def handle_voice_auto_reply(self, request):
        """GET: Automatik-Status; POST {enabled}: ein/aus (persistiert, nur Admin)."""
        token = self._token_from(request)
        info = self._validate_token(token)
        if not info:
            return web.json_response({"error": "unauthorized"}, status=401)
        if request.method == "POST" and not info.get("is_admin"):
            return web.json_response({"error": "forbidden"}, status=403)
        ar = self.cfg.setdefault("voice", {}).setdefault("auto_reply", {})
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            ar["enabled"] = bool(body.get("enabled"))
            try:
                if not self.args.config:
                    raise RuntimeError("kein --config Pfad")
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                disk.setdefault("voice", {}).setdefault(
                    "auto_reply", {})["enabled"] = ar["enabled"]
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                log.warning("auto_reply-Toggle nicht gespeichert: %s", e)
            log.info("Auto-Antwort %s",
                     "aktiviert" if ar["enabled"] else "deaktiviert")
        return web.json_response({"enabled": bool(ar.get("enabled", False))})

    def _voice_server_hdrs(self) -> dict:
        """Optionaler Schluessel fuer Uploads an den Voice-Server
        (voice.voice_server_token = VOICE_TOKEN dort)."""
        tok = str(self.cfg.get("voice", {}).get("voice_server_token") or "")
        return {"X-Voice-Token": tok} if tok else {}

    def _voice_server_base(self) -> str:
        """Basis-URL des XTTS-Voice-Servers (xtts_url ohne /tts) fuer den
        Stimm-Sample-Upload -- IMMER XTTS, unabhaengig davon welche Engine
        Robert (remote_url) gerade nutzt, denn nur XTTS kennt hochgeladene
        Referenz-Stimmen (Piper/Google nicht)."""
        url = (self.cfg.get("voice", {}).get("xtts_url") or "").strip()
        return re.sub(r"/tts/?$", "", url)

    async def handle_voice_my_settings(self, request):
        """GET/POST: persönliche Automatik-Einstellungen des angemeldeten Users."""
        token = self._token_from(request)
        info  = self._validate_token(token)
        if not info:
            return web.json_response({"error": "unauthorized"}, status=401)
        uname = info["user"].lower()
        user  = self.users.get(uname)
        if not user:
            return web.json_response({"error": "unbekannter Benutzer"}, status=404)
        vb = user.setdefault("voice", {})
        ar = vb.setdefault("auto_reply", {})

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)

            def _strlist(v):
                if isinstance(v, str):
                    v = v.split(",")
                return [s.strip() for s in v if isinstance(s, str) and s.strip()]

            if "enabled" in body:
                ar["enabled"] = bool(body["enabled"])
            if "auto_send" in body:
                ar["auto_send"] = bool(body["auto_send"])
            if "names" in body:
                ar["names"] = _strlist(body["names"])
            if "persona" in body and isinstance(body["persona"], str):
                ar["persona"] = body["persona"].strip()
            self._save_users()
            log.info("Automatik-Einstellungen von %s gespeichert: names=%s "
                     "auto_send=%s", uname, ar.get("names"), ar.get("auto_send"))

        return web.json_response({
            "enabled":    bool(ar.get("enabled", False)),
            "auto_send":  bool(ar.get("auto_send", False)),
            "names":      ar.get("names", []),
            "persona":    ar.get("persona", ""),
            "has_sample": bool(vb.get("sample")),
            "speaker":    self._user_speaker(uname),
        })

    async def handle_voice_sample_upload(self, request):
        """POST: eigenes Stimm-Sample hochladen (Browser-Aufnahme, webm/wav).

        Wird auf 24 kHz mono normalisiert, lokal gespeichert und an den
        Voice-Server übertragen (dort: Latents-Cache-Invalidierung).
        """
        token = self._token_from(request)
        info  = self._validate_token(token)
        if not info:
            return web.json_response({"error": "unauthorized"}, status=401)
        uname = info["user"].lower()
        user  = self.users.get(uname)
        if not user:
            return web.json_response({"error": "unbekannter Benutzer"}, status=404)

        raw = await request.read()
        if len(raw) < 10000:
            return web.json_response({"error": "Aufnahme zu kurz"}, status=400)

        # Vorhandene ID behalten (Voice-Server kennt sie schon)
        alt        = (user.get("voice") or {}).get("sample")
        spk        = Path(alt).stem if alt else self._speaker_id(uname)
        voices_dir = _DATEN / "voices"
        voices_dir.mkdir(exist_ok=True)
        ziel_path  = voices_dir / f"{spk}.wav"
        # Erst in eine Zwischendatei: ein zu kurzer Upload ueberschrieb und
        # loeschte sonst die gute vorhandene Probe (2026-10-19 Review-Fund)
        wav_path   = voices_dir / f".{spk}-{uuid.uuid4().hex[:8]}.wav"

        # Browser-Audio (webm/opus/wav/mp4) → 24 kHz mono s16, normalisiert.
        # Ueber eine Zwischendatei statt Pipe: iPad-Safari nimmt MP4/AAC auf,
        # und ffmpeg braucht dafuer eine lesbare (seekbare) Eingabe.
        roh_path = voices_dir / f".roh-{uuid.uuid4().hex[:8]}"
        roh_path.write_bytes(raw)
        try:
            ffm = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-i", str(roh_path),
                "-af", "loudnorm=I=-16:TP=-1.5:LRA=11",
                "-ar", "24000", "-ac", "1", "-sample_fmt", "s16",
                str(wav_path),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            _, ffm_err = await asyncio.wait_for(ffm.communicate(), 60)
        except Exception as e:
            roh_path.unlink(missing_ok=True)
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": f"Audio-Konvertierung: {e}"}, status=500)
        finally:
            roh_path.unlink(missing_ok=True)
        if ffm.returncode != 0 or not wav_path.exists():
            wav_path.unlink(missing_ok=True)
            log.warning("Stimm-Sample: ffmpeg rc=%s: %s", ffm.returncode,
                        (ffm_err or b"").decode("utf-8", "replace")[-200:])
            return web.json_response({"error": "Audio-Konvertierung fehlgeschlagen"},
                                     status=400)
        import wave as _wave
        try:
            with _wave.open(str(wav_path), "rb") as wf:
                dur = wf.getnframes() / wf.getframerate()
        except Exception:
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": "ungültiges Audio"}, status=400)
        if dur < 5.0:
            wav_path.unlink(missing_ok=True)
            return web.json_response(
                {"error": f"Aufnahme zu kurz ({dur:.1f}s) — bitte mindestens "
                          f"10–20 Sekunden sprechen"}, status=400)

        # An Voice-Server übertragen
        base = self._voice_server_base()
        if not base:
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": "Voice-Server nicht konfiguriert"},
                                     status=503)
        try:
            timeout = aiohttp.ClientTimeout(total=30)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(f"{base}/speaker/{spk}",
                                     data=wav_path.read_bytes(),
                                     headers=self._voice_server_hdrs()) as resp:
                    rdata = await resp.json()
                    if resp.status != 200:
                        wav_path.unlink(missing_ok=True)
                        return web.json_response(
                            {"error": rdata.get("error", "Voice-Server-Fehler")},
                            status=502)
        except Exception as e:
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": f"Voice-Server: {e}"}, status=502)
        os.replace(wav_path, ziel_path)

        user.setdefault("voice", {})["sample"] = f"voices/{spk}.wav"
        self._save_users()
        log.info("Stimm-Sample von %s gespeichert (%.1fs, Sprecher %s)",
                 uname, dur, spk)
        return web.json_response({"ok": True, "duration_s": round(dur, 1),
                                  "speaker": spk})

    async def handle_voice_preview(self, request):
        """POST {text}: kurze Hörprobe in der eigenen Stimme (WAV, kein Funk)."""
        token = self._token_from(request)
        info  = self._validate_token(token)
        if not info:
            return web.json_response({"error": "unauthorized"}, status=401)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        text = (body.get("text") or "").strip()[:200]
        if not text:
            return web.json_response({"error": "kein Text"}, status=400)
        vcfg = self.cfg.get("voice", {})
        # Immer XTTS (nicht remote_url) -- die Hoerprobe soll die eigene
        # geklonte Stimme vorspielen, das kann nur XTTS, egal welche Engine
        # Robert gerade nutzt.
        url  = (vcfg.get("xtts_url") or "").strip()
        if not vcfg.get("enabled", False) or not url:
            return web.json_response({"error": "Voice deaktiviert"}, status=503)
        speaker = self._user_speaker(info["user"])
        payload = {"text": text, "language": vcfg.get("language", "de"),
                   "speaker": speaker}
        try:
            timeout = aiohttp.ClientTimeout(total=120)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.post(url, json=payload) as resp:
                    if resp.status != 200:
                        return web.json_response(
                            {"error": (await resp.text())[:120]}, status=502)
                    wav = await resp.read()
        except Exception as e:
            return web.json_response({"error": str(e)}, status=502)
        return web.Response(body=wav, content_type="audio/wav")

    _AUTO_REPLY_DEFAULTS = {
        "enabled":          False,
        "auto_send":        False,
        "names":            ["jörg"],
        "ignore_callsigns": ["tx-", "stream-", "stream,", "stream2,", "stream3,", "web-", "audio test"],
        "cooldown_s":       90,
        "ollama_url":       "http://127.0.0.1:11434",
        "ollama_model":     "llama3.2:3B",
        "ollama_token":     "",
        "persona":          "Du bist Jörg, ein CB-Funker aus Eickelborn (Kanal 74).",
    }

    async def handle_admin_auto_reply(self, request):
        """GET: alle Automatik-Einstellungen; POST: speichern (Admin)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        ar = self.cfg.setdefault("voice", {}).setdefault("auto_reply", {})

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)

            def _strlist(v):
                if isinstance(v, str):
                    v = v.split(",")
                return [s.strip() for s in v if isinstance(s, str) and s.strip()]

            if "enabled" in body:
                ar["enabled"] = bool(body["enabled"])
            if "auto_send" in body:
                ar["auto_send"] = bool(body["auto_send"])
            if "names" in body:
                names = _strlist(body["names"])
                if names:
                    ar["names"] = names
            if "ignore_callsigns" in body:
                ar["ignore_callsigns"] = _strlist(body["ignore_callsigns"])
            if "cooldown_s" in body:
                try:
                    ar["cooldown_s"] = self._begrenzt("auto_reply", "cooldown_s", body["cooldown_s"])
                except (TypeError, ValueError):
                    pass
            for key in ("ollama_url", "ollama_model", "persona"):
                if key in body and isinstance(body[key], str):
                    ar[key] = body[key].strip()

            try:
                if not self.args.config:
                    raise RuntimeError("kein --config Pfad")
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                blk = disk.setdefault("voice", {}).setdefault("auto_reply", {})
                blk.update({k: v for k, v in ar.items() if not k.startswith("_")})
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                log.warning("Automatik-Einstellungen nicht gespeichert: %s", e)
                return web.json_response({"error": f"Speichern fehlgeschlagen: {e}"},
                                         status=500)
            log.info("Automatik-Einstellungen gespeichert: names=%s model=%s",
                     ar.get("names"), ar.get("ollama_model"))

        out = dict(self._AUTO_REPLY_DEFAULTS)
        out.update({k: v for k, v in ar.items() if not k.startswith("_")})
        out["_grenzen"] = self._GRENZEN
        return web.json_response(out)

    async def handle_admin_auto_reply_models(self, request):
        """Verfügbare Ollama-Modelle vom konfigurierten Server (Admin)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        ar  = self.cfg.get("voice", {}).get("auto_reply", {})
        url = (request.rel_url.query.get("url")
               or ar.get("ollama_url", "http://127.0.0.1:11434")).rstrip("/")
        try:
            timeout = aiohttp.ClientTimeout(total=8)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.get(f"{url}/api/tags") as resp:
                    data = await resp.json()
            models = sorted(
                ({"name": m["name"], "size_gb": round(m.get("size", 0) / 1e9, 1)}
                 for m in data.get("models", [])),
                key=lambda m: m["size_gb"])
            return web.json_response({"models": models})
        except Exception as e:
            return web.json_response({"models": [], "error": str(e)})

    async def handle_admin_auto_reply_test(self, request):
        """Testlauf: Satz einwerfen → Ollama-Vorschlag zurück (Admin).

        Persona-Priorität: body.persona > eigene User-Persona > global.
        """
        info, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        text = (body.get("text") or "").strip()
        if not text:
            return web.json_response({"error": "kein Text"}, status=400)
        persona = (body.get("persona") or "").strip()
        if not persona:
            u = self.users.get(info["user"].lower(), {})
            persona = u.get("voice", {}).get("auto_reply", {}).get("persona", "")
        t0 = time.time()
        suggestion = await self._ollama_suggest(text, persona)
        if not suggestion:
            return web.json_response(
                {"error": "Ollama lieferte keine Antwort (Logs prüfen)"}, status=502)
        return web.json_response({"suggestion": suggestion,
                                  "seconds": round(time.time() - t0, 1)})

    async def handle_admin_bot(self, request):
        """GET: KI-Funker-Einstellungen; POST: speichern (Admin)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        bot = self.cfg.setdefault("voice", {}).setdefault("bot", {})

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)

            def _strlist(v):
                if isinstance(v, str):
                    v = v.split(",")
                return [s.strip() for s in v if isinstance(s, str) and s.strip()]

            if "enabled" in body:
                _vorher = bot.get("enabled", True)
                bot["enabled"] = bool(body["enabled"])
                if bool(_vorher) != bot["enabled"]:
                    self._bot_melden("an" if bot["enabled"] else "aus",
                                     bot.get("name") or "Robert", "", "über die Admin-Seite")
            if "only_when_addressed" in body:
                bot["only_when_addressed"] = bool(body["only_when_addressed"])
            for key in ("name", "persona", "ollama_url", "ollama_model",
                        "provider", "gemini_model", "system_prompt"):
                if key in body and isinstance(body[key], str):
                    bot[key] = body[key].strip()
            if "gemini_api_key" in body and isinstance(body["gemini_api_key"], str):
                k = body["gemini_api_key"].strip()
                if k != self._TOKEN_MASK:   # Maske = unverändert lassen
                    bot["gemini_api_key"] = k
            # Mistral (05.11.2026): Hauptanbieter oder Ausweich bei GPU-Box-Ausfall
            if "mistral_api_key" in body and isinstance(body["mistral_api_key"], str):
                k = body["mistral_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["mistral_api_key"] = k
            # Claude (02.12.): Modell, Schluessel, Denkaufwand, Prompt-Cache
            if "anthropic_api_key" in body and isinstance(body["anthropic_api_key"], str):
                k = body["anthropic_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["anthropic_api_key"] = k
            if isinstance(body.get("anthropic_model"), str) and body["anthropic_model"].strip():
                bot["anthropic_model"] = body["anthropic_model"].strip()
            if body.get("anthropic_effort") in ("low", "medium", "high"):
                bot["anthropic_effort"] = body["anthropic_effort"]
            if "anthropic_cache" in body:
                bot["anthropic_cache"] = bool(body["anthropic_cache"])
            if "anthropic_stream" in body:
                bot["anthropic_stream"] = bool(body["anthropic_stream"])
            if isinstance(body.get("mistral_model"), str) and body["mistral_model"].strip():
                bot["mistral_model"] = body["mistral_model"].strip()
            if body.get("mistral_reasoning_effort") in ("low", "medium", "high"):
                bot["mistral_reasoning_effort"] = body["mistral_reasoning_effort"]
            if body.get("ausweich_provider") in ("", "mistral"):
                bot["ausweich_provider"] = body["ausweich_provider"]
            if body.get("ausweich2_provider") in ("", "ollama_cloud", "gemini"):
                bot["ausweich2_provider"] = body["ausweich2_provider"]
            if isinstance(body.get("ollama_cloud_model"), str) and body["ollama_cloud_model"].strip():
                bot["ollama_cloud_model"] = body["ollama_cloud_model"].strip()
            if "ollama_cloud_api_key" in body and isinstance(body["ollama_cloud_api_key"], str):
                k = body["ollama_cloud_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["ollama_cloud_api_key"] = k
            if isinstance(body.get("grok_model"), str) and body["grok_model"].strip():
                bot["grok_model"] = body["grok_model"].strip()
            if "grok_api_key" in body and isinstance(body["grok_api_key"], str):
                k = body["grok_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["grok_api_key"] = k
            if isinstance(body.get("openrouter_model"), str) and body["openrouter_model"].strip():
                bot["openrouter_model"] = body["openrouter_model"].strip()
            if "openrouter_api_key" in body and isinstance(body["openrouter_api_key"], str):
                k = body["openrouter_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["openrouter_api_key"] = k
            if isinstance(body.get("openai_model"), str) and body["openai_model"].strip():
                bot["openai_model"] = body["openai_model"].strip()
            if "openai_api_key" in body and isinstance(body["openai_api_key"], str):
                k = body["openai_api_key"].strip()
                if k != self._TOKEN_MASK:
                    bot["openai_api_key"] = k
            if "ausweich_nach_s" in body:
                try:
                    bot["ausweich_nach_s"] = self._begrenzt("bot", "ausweich_nach_s", body["ausweich_nach_s"])
                except (TypeError, ValueError):
                    pass
            if "speaker" in body and isinstance(body["speaker"], str):
                # Sprecher-IDs sind strikt [a-z0-9_-]: Tippfehler wie
                # "Aaron,dreschner" leise reparieren statt spaeter TTS-400
                bot["speaker"] = re.sub(
                    r"[^a-z0-9_\-]", "_", body["speaker"].strip().lower())
            if "unsicher_markieren" in body:
                bot["unsicher_markieren"] = bool(body["unsicher_markieren"])
            if "begruessung_enabled" in body:
                bot["begruessung_enabled"] = bool(body["begruessung_enabled"])
            if "mitschreiber_enabled" in body:
                bot["mitschreiber_enabled"] = bool(body["mitschreiber_enabled"])
            if "emotion_auto" in body:
                bot["emotion_auto"] = bool(body["emotion_auto"])
            if "emotion_list" in body and isinstance(body["emotion_list"], str):
                bot["emotion_list"] = body["emotion_list"].strip()
            if "ollama_keep_alive" in body and isinstance(
                    body["ollama_keep_alive"], (str, int, float)):
                bot["ollama_keep_alive"] = body["ollama_keep_alive"]
            if "ollama_token" in body and isinstance(body["ollama_token"], str):
                tok = body["ollama_token"].strip()
                # Maske aus dem GET = unverändert lassen; leer = löschen
                if tok != self._TOKEN_MASK:
                    bot["ollama_token"] = tok
            if "trigger" in body:
                bot["trigger"] = _strlist(body["trigger"])
            if "tagesprogramm_enabled" in body:
                bot["tagesprogramm_enabled"] = bool(body["tagesprogramm_enabled"])
            if isinstance(body.get("tagesprogramm_zeit_abend"), str):
                z = body["tagesprogramm_zeit_abend"].strip()
                m_z = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", z)
                if m_z or not z:
                    bot["tagesprogramm_zeit_abend"] = \
                        f"{int(m_z.group(1)):02d}:{m_z.group(2)}" if m_z else ""
            if isinstance(body.get("tagesprogramm_zeit"), str):
                m_z = re.fullmatch(r"\s*([01]?\d|2[0-3]):([0-5]\d)\s*", body["tagesprogramm_zeit"])
                if m_z:
                    bot["tagesprogramm_zeit"] = f"{int(m_z.group(1)):02d}:{m_z.group(2)}"
            if "tagesprogramm_themen" in body:
                erlaubt = ("wetter", "nachrichten", "fussball", "lippstadt")
                bot["tagesprogramm_themen"] = [t for t in _strlist(body["tagesprogramm_themen"])
                                               if t in erlaubt]
            if "nachrichten_enabled" in body:
                bot["nachrichten_enabled"] = bool(body["nachrichten_enabled"])
            if "nachrichten_tage" in body:
                try:
                    bot["nachrichten_tage"] = max(1, min(60, int(body["nachrichten_tage"])))
                except (TypeError, ValueError):
                    pass
            if "rueckblick_enabled" in body:
                bot["rueckblick_enabled"] = bool(body["rueckblick_enabled"])
            if isinstance(body.get("rueckblick_zeit"), str):
                m_z = re.fullmatch(r"\s*([01]?\d|2[0-3]):([0-5]\d)\s*", body["rueckblick_zeit"])
                if m_z:
                    bot["rueckblick_zeit"] = f"{int(m_z.group(1)):02d}:{m_z.group(2)}"
            if "rueckblick_tage" in body:
                try:
                    bot["rueckblick_tage"] = max(1, min(365, int(body["rueckblick_tage"])))
                except (TypeError, ValueError):
                    pass
            if isinstance(body.get("websearch"), dict):
                w_in = body["websearch"]
                w = dict(self._BOT_DEFAULTS["websearch"], **(bot.get("websearch") or {}))
                if "enabled" in w_in:
                    w["enabled"] = bool(w_in["enabled"])
                if isinstance(w_in.get("searxng_url"), str) and w_in["searxng_url"].strip():
                    w["searxng_url"] = w_in["searxng_url"].strip()
                if "max_results" in w_in:
                    try:
                        w["max_results"] = max(1, min(10, int(w_in["max_results"])))
                    except (TypeError, ValueError):
                        pass
                if "hinweis_s" in w_in:
                    try:
                        w["hinweis_s"] = max(0.0, min(30.0, float(w_in["hinweis_s"])))
                    except (TypeError, ValueError):
                        pass
                if "hinweis_texte" in w_in:
                    t_in = w_in["hinweis_texte"]
                    if isinstance(t_in, str):
                        t_in = t_in.split("\n")
                    if isinstance(t_in, list):
                        w["hinweis_texte"] = [str(x).strip()[:120] for x in t_in
                                              if str(x).strip()][:10]
                _alt_ws = bot.get("websearch") or {}
                if (w.get("hinweis_texte") != _alt_ws.get("hinweis_texte")
                        or w.get("hinweis_s") != _alt_ws.get("hinweis_s")):
                    self._suchhinweis_task = asyncio.ensure_future(
                        self._suchhinweis_vorbereiten(warten=1))
                bot["websearch"] = w
            if isinstance(body.get("control"), dict):
                c_in = body["control"]
                c = dict(self._BOT_DEFAULTS["control"], **(bot.get("control") or {}))
                for bk in ("enabled", "confirm"):
                    if bk in c_in:
                        c[bk] = bool(c_in[bk])
                for lk in ("off", "on"):
                    if lk in c_in:
                        liste = _strlist(c_in[lk])
                        if liste:          # leere Liste wuerde die Steuerung unbrauchbar machen
                            c[lk] = liste
                for tk in ("reply_off", "reply_on"):
                    if isinstance(c_in.get(tk), str):
                        c[tk] = c_in[tk].strip()[:300]
                bot["control"] = c
            if "rooms" in body:
                bot["rooms"] = _strlist(body["rooms"])
            if "ignorieren" in body:
                bot["ignorieren"] = _strlist(body["ignorieren"])
            if "memory" in body and isinstance(body["memory"], list):
                mem = []
                for m in body["memory"]:
                    if not isinstance(m, dict):
                        continue
                    nm = (m.get("name") or "").strip()
                    nt = (m.get("notes") or "").strip()
                    if nm and nt:
                        e = {"name": nm[:60], "notes": nt[:500]}
                        # Einmal-Notiz (29.10.), siehe _einmal_notizen_planen
                        if m.get("einmalig") is True:
                            e["einmalig"] = True
                            dn = str(m.get("danach") or "").strip()
                            if dn:
                                e["danach"] = dn[:500]
                        mem.append(e)
                bot["memory"] = mem[:50]   # grosszuegige Obergrenze gegen Prompt-Aufblaehung
            if "notebook_enabled" in body:
                bot["notebook_enabled"] = bool(body["notebook_enabled"])
            if "notebook" in body and isinstance(body["notebook"], list):
                # Admin darf hier nur LOESCHEN/kuerzen (Checkbox-Liste im Panel) --
                # Robert selbst schreibt per Tool-Call ueber _bot_save_note dazu.
                nb = []
                for n in body["notebook"]:
                    if not isinstance(n, dict):
                        continue
                    tx = (n.get("text") or "").strip()
                    if not tx:
                        continue
                    try:
                        ts = float(n.get("ts") or time.time())
                    except (TypeError, ValueError):
                        ts = time.time()
                    eintrag = {"ts": ts, "text": tx[:300]}
                    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(n.get("bis") or "")):
                        eintrag["bis"] = n["bis"]
                    nb.append(eintrag)
                bot["notebook"] = nb[-self._NOTEBOOK_MAX:]
            for key in self._GRENZEN["bot"]:
                if key in body:
                    try:
                        bot[key] = self._begrenzt("bot", key, body[key])
                    except (TypeError, ValueError):
                        pass

            try:
                if not self.args.config:
                    raise RuntimeError("kein --config Pfad")
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                blk = disk.setdefault("voice", {}).setdefault("bot", {})
                blk.update({k: v for k, v in bot.items()
                            if not k.startswith("_")})
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                log.warning("KI-Funker-Einstellungen nicht gespeichert: %s", e)
                return web.json_response(
                    {"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            log.info("KI-Funker-Einstellungen gespeichert: enabled=%s name=%s "
                     "speaker=%s model=%s", bot.get("enabled"),
                     bot.get("name"), bot.get("speaker"),
                     bot.get("ollama_model"))

        out = dict(self._BOT_DEFAULTS)
        out.update({k: v for k, v in bot.items() if not k.startswith("_")})
        # Geheimnisse nie im Klartext ausliefern — nur "gesetzt/nicht gesetzt"
        out["websearch"] = dict(self._BOT_DEFAULTS["websearch"], **(bot.get("websearch") or {}))
        out["control"]   = dict(self._BOT_DEFAULTS["control"], **(bot.get("control") or {}))
        out["ollama_token"]   = self._TOKEN_MASK if bot.get("ollama_token") else ""
        out["gemini_api_key"] = self._TOKEN_MASK if bot.get("gemini_api_key") else ""
        for geheim in ("mistral_api_key", "openrouter_api_key", "ollama_cloud_api_key",
                       "anthropic_api_key", "grok_api_key", "openai_api_key"):
            if geheim in out:
                out[geheim] = self._TOKEN_MASK if bot.get(geheim) else ""
        out.setdefault("mistral_model", "ministral-14b-latest")
        out.setdefault("mistral_reasoning_effort", "low")
        out.setdefault("anthropic_model", "claude-haiku-5-5")
        out.setdefault("anthropic_effort", "low")
        out.setdefault("anthropic_cache", True)
        out.setdefault("anthropic_stream", False)
        out.setdefault("ausweich_provider", "")
        out.setdefault("ausweich_nach_s", 15)
        out.setdefault("ausweich2_provider", "")
        out.setdefault("ollama_cloud_model", "beam")
        out.setdefault("grok_model", "grok-4-fast-non-reasoning")
        out.setdefault("openrouter_model", "google/gemma-4-31b-it:free")
        out.setdefault("openai_model", "gpt-5-mini")
        # Leere System-Anweisung → Standardvorlage anzeigen (zum Anpassen)
        if not (out.get("system_prompt") or "").strip():
            out["system_prompt"] = self._BOT_SYSTEM_DEFAULT
        out["_grenzen"] = self._GRENZEN
        return web.json_response(out)

    def _cfg_auf_platte(self, aendern) -> None:
        """config.json neu lesen, aendern(disk) anwenden, zurueckschreiben."""
        if not self.args.config:
            raise RuntimeError("kein --config Pfad")
        cfg_path = Path(self.args.config)
        disk = json.loads(cfg_path.read_text(encoding="utf-8"))
        aendern(disk)
        _cfg_atomar(cfg_path, disk)

    async def handle_admin_settings(self, request):
        """GET/POST /api/admin/settings -- Transkription (Whisper), Archiv-Kleben
        und Seitentitel. Whisper-Prompt/-Hotwords/-Server liest die Pipeline bei
        jedem Aufruf aus config.json (wirkt sofort), die Kleben-Werte bei jeder
        neuen Aufnahme, der Seitentitel beim naechsten Laden der Seite."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            wh = self.cfg.setdefault("whisper", {})
            vo = self.cfg.setdefault("voice", {})
            kl = vo.setdefault("archive_auto_kleben", {})
            dn = vo.setdefault("archive_denoise", {})
            ui = self.cfg.setdefault("ui", {})
            w_in = body.get("whisper") if isinstance(body.get("whisper"), dict) else {}
            for k, lim in (("remote_url", 300), ("initial_prompt", 1500), ("hotwords", 1500)):
                if isinstance(w_in.get(k), str):
                    wh[k] = w_in[k].strip()[:lim]
            k_in = body.get("archive_auto_kleben") if isinstance(body.get("archive_auto_kleben"), dict) else {}
            if "enabled" in k_in:
                kl["enabled"] = bool(k_in["enabled"])
            for k, lo, hi in (("max_gap_s", 0.0, 10.0), ("max_total_s", 10.0, 600.0)):
                if k in k_in:
                    try:
                        kl[k] = max(lo, min(hi, float(k_in[k])))
                    except (TypeError, ValueError):
                        pass
            d_in = body.get("archive_denoise") if isinstance(body.get("archive_denoise"), dict) else {}
            if "enabled" in d_in:
                dn["enabled"] = bool(d_in["enabled"])
            if isinstance(d_in.get("url"), str):
                dn["url"] = d_in["url"].strip()[:300]
            u_in = body.get("ui") if isinstance(body.get("ui"), dict) else {}
            for k in ("title", "subtitle"):
                if isinstance(u_in.get(k), str) and u_in[k].strip():
                    ui[k] = u_in[k].strip()[:80]
            try:
                def _schreiben(disk):
                    disk.setdefault("whisper", {}).update(wh)
                    disk.setdefault("voice", {}).setdefault("archive_auto_kleben", {}).update(kl)
                    disk["voice"].setdefault("archive_denoise", {}).update(dn)
                    disk.setdefault("ui", {}).update(ui)
                self._cfg_auf_platte(_schreiben)
            except Exception as e:
                log.warning("Einstellungen nicht gespeichert: %s", e)
                return web.json_response({"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            log.info("Einstellungen (Whisper/Archiv-Kleben/UI) gespeichert")
        wh = self.cfg.get("whisper") or {}
        kl = (self.cfg.get("voice") or {}).get("archive_auto_kleben") or {}
        dn = (self.cfg.get("voice") or {}).get("archive_denoise") or {}
        ui = self.cfg.get("ui") or {}
        tc = getattr(self, "_transcription_cfg", None) or {}
        return web.json_response({
            "whisper": {"remote_url": wh.get("remote_url", ""),
                        "initial_prompt": wh.get("initial_prompt", ""),
                        "hotwords": wh.get("hotwords", ""),
                        "model": wh.get("model", ""), "language": wh.get("language", "de"),
                        "lokal_modell": tc.get("whisper_model", "medium")},
            "archive_auto_kleben": {"enabled": kl.get("enabled", True),
                                    "max_gap_s": kl.get("max_gap_s", 2.0),
                                    "max_total_s": kl.get("max_total_s", 90.0)},
            "archive_denoise": {"enabled": bool(dn.get("enabled", False)),
                                "url": dn.get("url", "http://127.0.0.1:9007/denoise")},
            "ui": {"title": ui.get("title", "FRN Webstreams"),
                   "subtitle": ui.get("subtitle", "Free Radio Network")},
        })

    async def handle_admin_tagesprogramm(self, request):
        """GET: aktuelles Tagesprogramm; POST: jetzt neu bauen."""
        _, err = await self._require_admin(request)
        if err:
            return err
        neu = None
        if request.method == "POST":
            neu = await self._tagesprogramm_refresh(erzwingen=True)
        tp = getattr(self, "_tagesprogramm", None) or {}
        return web.json_response({
            "datum": tp.get("datum"), "gebaut": tp.get("gebaut"),
            "themen": tp.get("themen") or {}, "neu_gebaut": neu})

    async def handle_admin_nachrichten(self, request):
        """GET: hinterlegte Nachrichten; POST {loeschen: id}."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                body = {}
            neu = body.get("neu")
            if isinstance(neu, dict):
                an = str(neu.get("an") or "").strip()
                von = str(neu.get("von") or "").strip()
                satz = re.sub(r"\s+", " ", str(neu.get("satz") or "")).strip()
                if not re.fullmatch(r"[A-Za-zÄÖÜäöüß\- ]{2,30}", an):
                    return web.json_response({"error": "Empfänger: nur ein Name (2–30 Buchstaben)"}, status=400)
                if von and not re.fullmatch(r"[A-Za-zÄÖÜäöüß\- ]{2,30}", von):
                    return web.json_response({"error": "Absender: nur ein Name (2–30 Buchstaben)"}, status=400)
                if not 3 <= len(satz) <= 300:
                    return web.json_response({"error": "Nachricht: 3–300 Zeichen"}, status=400)
                ts = time.time()
                self._nachrichten.append({
                    "id": f"{int(ts * 1000):x}", "ts": ts, "raum": "",
                    "an": an[:1].upper() + an[1:], "von": von, "satz": satz,
                    "original": "(im Admin-Panel eingetragen)", "zugestellt": None,
                    "versuche": 0})
                log.info("Nachricht für %s im Admin-Panel hinterlegt", an)
            else:
                nid = str(body.get("loeschen") or "")
                self._nachrichten = [n for n in self._nachrichten if n.get("id") != nid]
            self._nachrichten_speichern()
        return web.json_response({"nachrichten": sorted(
            self._nachrichten, key=lambda n: n.get("ts", 0), reverse=True)})

    async def handle_admin_bots_weitere(self, request):
        """GET: weitere KI-Funker (voice.bots_weitere); POST {id, enabled, name,
        trigger, xtts_speaker, persona}: einen davon aendern."""
        _, err = await self._require_admin(request)
        if err:
            return err
        liste = self.cfg.setdefault("voice", {}).setdefault("bots_weitere", [])
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                body = {}
            bid = str(body.get("id") or "")
            b = next((x for x in liste if isinstance(x, dict) and x.get("id") == bid), None)
            if b is None:
                return web.json_response({"error": "unbekannter Funker"}, status=404)
            name = str(body.get("name") or "").strip()
            if not re.fullmatch(r"[A-Za-zÄÖÜäöüß\- ]{2,30}", name):
                return web.json_response({"error": "Name: 2–30 Buchstaben"}, status=400)
            if name.lower() in [n.lower() for n in self._bot_namen_alle()] and name != b.get("name"):
                return web.json_response({"error": "Den Namen hat schon ein anderer KI-Funker"}, status=400)
            trigger = [t.strip().lower() for t in str(body.get("trigger") or "").split(",")
                       if re.fullmatch(r"[\wäöüß\- ]{2,30}", t.strip())][:10]
            sprecher = str(body.get("xtts_speaker") or "").strip()
            if sprecher and not re.fullmatch(r"[\wäöüßñçı\-]{2,60}", sprecher):
                return web.json_response({"error": "Stimme: ungültiger Name"}, status=400)
            _vorher = b.get("enabled", True)
            if bool(_vorher) != bool(body.get("enabled")):
                self._bot_melden("an" if body.get("enabled") else "aus", name, "",
                                 "über die Admin-Seite")
            b.update({"enabled": bool(body.get("enabled")), "name": name, "trigger": trigger,
                      "xtts_speaker": sprecher,
                      "persona": str(body.get("persona") or "").strip()[:2000]})
            try:
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                disk.setdefault("voice", {})["bots_weitere"] = liste
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                log.warning("Weitere KI-Funker nicht gespeichert: %s", e)
                return web.json_response({"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            log.info("KI-Funker %s gespeichert: enabled=%s stimme=%s", name, b["enabled"], sprecher)
        return web.json_response({"bots": liste})

    async def handle_admin_bot_raeume(self, request):
        """Einstellungen je Raum (03.11.).
        GET: Raeume mit ihren Abweichungen (Robert und weitere Bots), Gruppen
        mit Notizbuch, die Grundwerte zum Anzeigen.
        POST {raum, bot?, werte: {Schluessel: Wert|null}}: Abweichungen setzen
        (null = Grundwert). POST {gruppe, notebook: [...]}: Notizbuch einer
        benannten Gruppe zuruecksetzen/kuerzen (wie im Hauptpanel)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        voice = self.cfg.setdefault("voice", {})
        if request.method == "POST":
            try:
                body = await request.json()
                assert isinstance(body, dict)
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            if "gruppe" in body and "notebook" in body:
                g = str(body.get("gruppe") or "").strip()
                if not g or g not in self._gruppen() or not isinstance(body["notebook"], list):
                    return web.json_response({"error": "unbekannte Gruppe"}, status=400)
                nb = []
                for n in body["notebook"]:
                    if isinstance(n, dict) and str(n.get("text") or "").strip():
                        try:
                            ts = float(n.get("ts") or time.time())
                        except (TypeError, ValueError):
                            ts = time.time()
                        nb.append({"ts": ts, "text": str(n["text"]).strip()[:300]})
                nb = nb[-self._NOTEBOOK_MAX:]

                def _nb(v: dict) -> None:
                    ziel = self._notizbuch_ziel(v, g)
                    ziel[:] = nb
                _nb(voice)
                fehler = self._voice_auf_platte(_nb)
            else:
                raum = str(body.get("raum") or "").strip()
                bid = str(body.get("bot") or "").strip()
                werte = body.get("werte")
                if not raum or len(raum) > 80 or not isinstance(werte, dict):
                    return web.json_response({"error": "raum und werte noetig"}, status=400)
                if bid and self._bot_weitere_cfg(bid) is None:
                    return web.json_response({"error": "unbekannter Bot"}, status=400)
                neu, weg = {}, []
                for k, v in werte.items():
                    if k == "gruppe" and bid:
                        continue              # Gruppe ist Raum-Eigenschaft (Robert)
                    if v is None or (isinstance(v, str) and not v.strip()):
                        weg.append(k)
                    elif k in self._RAUM_BOOL or k == "websearch_enabled":
                        neu[k] = bool(v)
                    elif k in self._RAUM_ZAHL:
                        try:
                            neu[k] = self._begrenzt("bot", k, v)
                        except (TypeError, ValueError, KeyError):
                            return web.json_response({"error": f"{k}: keine Zahl"}, status=400)
                    elif k in self._RAUM_TEXT and isinstance(v, str):
                        neu[k] = v.strip()[:2000 if k == "persona" else 40]
                    else:
                        return web.json_response({"error": f"{k} gibt es je Raum nicht"}, status=400)
                _melde = None
                if neu.get("enabled") is True:
                    weg.append("enabled")     # an = globaler Schalter gilt
                    neu.pop("enabled")
                    _melde = "an"
                elif neu.get("enabled") is False:
                    _melde = "aus"

                def _raum(v: dict) -> None:
                    z = v.setdefault("bot", {}) if not bid else next(
                        (b for b in v.get("bots_weitere") or []
                         if isinstance(b, dict) and b.get("id") == bid), {})
                    raeume = z.setdefault("raeume", {})
                    r = raeume.setdefault(raum, {})
                    r.update(neu)
                    for k in weg:
                        r.pop(k, None)
                    if not r:
                        raeume.pop(raum, None)
                    if not raeume:
                        z.pop("raeume", None)
                _raum(voice)
                fehler = self._voice_auf_platte(_raum)
                log.info("KI-Funker Raum %s%s: gesetzt %s, Grundwert %s", raum,
                         f" ({bid})" if bid else "", sorted(neu), sorted(weg))
                if _melde and not fehler:
                    _bn = (next((b.get("name") for b in voice.get("bots_weitere") or []
                                 if isinstance(b, dict) and b.get("id") == bid), None)
                           if bid else (voice.get("bot") or {}).get("name")) or "Robert"
                    self._bot_melden(_melde, _bn, raum, "über die Admin-Seite")
            if fehler:
                return web.json_response({"error": f"Speichern fehlgeschlagen: {fehler}"},
                                         status=500)

        robert = voice.get("bot", {})
        bekannte = list(dict.fromkeys(
            [r.name for r in self.rooms.values()] + list(robert.get("rooms") or [])
            + list((robert.get("raeume") or {}).keys())))
        bots = [{"id": "", "name": robert.get("name") or "Robert",
                 "raeume": robert.get("raeume") or {}}]
        for b in voice.get("bots_weitere") or []:
            if isinstance(b, dict) and b.get("id"):
                bots.append({"id": b["id"], "name": b.get("name") or b["id"],
                             "raeume": b.get("raeume") or {}})
        basis = self._bot_cfg(raum="")
        felder = list(self._RAUM_BOOL) + ["websearch_enabled"] + list(self._RAUM_ZAHL) + ["persona"]
        standard = {k: (basis.get("websearch") or {}).get("enabled", False)
                    if k == "websearch_enabled" else basis.get(k) for k in felder}
        gruppen = {g: {"raeume": rs,
                       "notebook": list(self._notizbuch_ziel(
                           json.loads(json.dumps({"bot": robert})), g)) if g else []}
                   for g, rs in self._gruppen().items()}
        return web.json_response({
            "raeume": bekannte, "bots": bots, "gruppen": gruppen,
            "standard": standard,
            "felder": {"bool": list(self._RAUM_BOOL) + ["websearch_enabled"],
                       "zahl": list(self._RAUM_ZAHL), "text": list(self._RAUM_TEXT)},
            "grenzen": {k: self._GRENZEN["bot"].get(k) for k in self._RAUM_ZAHL}})

    # ── KI-Dienste im Ueberblick (03.11.) ─────────────────────────────────
    # Eine Seite fuer alle Anbieter (Schluessel/URL, Erreichbarkeit) und welche
    # Aufgabe welchen nutzt. Schreibt in die bestehenden config-Schluessel --
    # keine neue Struktur, damit der uebrige Code unveraendert liest.
    _KI_SCHLUESSEL = {"mistral": "mistral_api_key", "gemini": "gemini_api_key",
                      "openrouter": "openrouter_api_key", "box": "ollama_token",
                      "ollama_cloud": "ollama_cloud_api_key", "anthropic": "anthropic_api_key",
                      "grok": "grok_api_key", "openai": "openai_api_key"}

    def _ki_kette(self) -> list:
        """Ablauf bei Ausfall in Klartext (Anzeige oben auf der Seite)."""
        v = self.cfg.get("voice", {}); b = {**self._BOT_DEFAULTS, **v.get("bot", {})}
        w = self.cfg.get("whisper", {})
        prov = (b.get("provider") or "ollama").strip().lower()
        stufen = self._kette_stufen(b) or [
            {"name": self._KETTE_NAME[x["anbieter"]], "modell": x["modell"]} for x in self._kette_alt(b)]
        antwort = " → ".join(f"{x['name']} ({x['modell']})" if x["modell"] else x["name"] for x in stufen)
        url = (w.get("remote_url") or "").strip()
        tr = [f"GPU-Box Whisper ({w.get('model') or 'large-v3'})" if url else "lokal auf dem Pi (medium)"]
        if (w.get("ausweich") or "").strip():
            tr.append(f"{w.get('ausweich')} ({w.get('ausweich_modell') or 'voxtral-mini-transcribe-3'})")
        tts = [f"{(v.get('tts_engine') or 'xtts').upper()} auf der GPU-Box"]
        if (v.get("tts_ausweich") or "").strip().lower() == "mistral":
            tts.append("Mistral Voxtral (geklonte Stimme)")
        if v.get("tts_fallback_local", True):
            tts.append("Piper lokal (Standardstimme)")
        return [{"name": "Antworten " + " & ".join(self._bot_namen()) + " (Funk)", "kette": antwort},
                {"name": "Spielwiese", "kette": f"{(v.get('spielwiese') or {}).get('anbieter') or prov} ({(v.get('spielwiese') or {}).get('modell') or ''}) → Gemini"},
                {"name": "Transkription", "kette": " → ".join(tr)},
                {"name": "Sprachausgabe", "kette": " → ".join(tts)}]

    def _antwort_kette_daten(self, b: dict) -> dict:
        """Die Kette fuer den Editor (gespeichert oder aus dem alten Aufbau abgeleitet)."""
        gespeichert = isinstance(b.get("kette"), list) and bool(b.get("kette"))
        stufen = b["kette"] if gespeichert else self._kette_alt(b)
        stufen = [{"anbieter": str(x.get("anbieter") or ""), "modell": str(x.get("modell") or ""),
                   "nach_s": float(x.get("nach_s") or 0)} for x in stufen if isinstance(x, dict)]
        anb = []
        for an, name in self._KETTE_NAME.items():
            sk = self._KETTE_SCHLUESSEL.get(an)
            anb.append({"id": an, "name": name,
                        "bereit": bool((b.get(sk) or "").strip()) if sk else True,
                        "standard": self._kette_modell(b, an)})
        return {"stufen": stufen, "gespeichert": gespeichert, "anbieter": anb,
                "zuletzt": (lambda a: {"ts": a[0], "grund": a[1], "s": a[2], "ok": a[3]} if a else None)(self._ausweich_letzt)}

    def _ki_dienste_daten(self) -> dict:
        v = self.cfg.get("voice", {})
        b = {**self._BOT_DEFAULTS, **v.get("bot", {})}
        w = self.cfg.get("whisper", {})
        maske = lambda k: self._TOKEN_MASK if (b.get(k) or "").strip() else ""
        prov = (b.get("provider") or "ollama").strip().lower()
        modell = {"ollama": b.get("ollama_model"), "gemini": b.get("gemini_model"),
                  "anthropic": b.get("anthropic_model") or "claude-haiku-5-5",
                  "mistral": b.get("mistral_model") or "ministral-14b-latest"}.get(prov, "")
        aw_l = self._ausweich_letzt
        try:
            import frn_transcription as _ft
            aw_t = _ft.AUSWEICH_LETZT
        except Exception:
            aw_t = None
        zeit = lambda a: ({"ts": a[0], "grund": a[1], "s": a[2], "ok": a[3]} if a else None)
        return {
            "kette": self._ki_kette(),
            "kosten": self._claude_usage_daten(),
            "prompt_zusatz": [{"id": i, "name": n,
                               "text": ((b.get("prompt_zusatz") or {}).get(i) or "")}
                              for i, n in self._PROMPT_DIENSTE],
            "antwort_kette": self._antwort_kette_daten(b),
            "anbieter": [
                {"id": "anthropic", "name": "Claude (Anthropic)", "schluessel": maske("anthropic_api_key"),
                 "hinweis": "Haiku 5.5 ca. 0,10/0,50 $ je 1 Mio. Token; nur für den echten Funk, nicht Spielwiese",
                 },
                {"id": "box", "name": "GPU-Box (llama.cpp/Ollama)", "url": b.get("ollama_url") or "",
                 "schluessel": maske("ollama_token"), "hinweis": "Firmenanfragen haben dort Vorrang"},
                {"id": "mistral", "name": "Mistral (Frankreich)", "schluessel": maske("mistral_api_key"),
                 "hinweis": "Freikontingent: Large 4 und Ministral 8B, Voxtral; ~0,85 Anfragen/s"},
                {"id": "ollama_cloud", "name": "Ollama Cloud (USA)", "schluessel": maske("ollama_cloud_api_key"),
                 "hinweis": "ohne Guthaben nur beam (vorübergehend gratis)"
                            + (", gesperrt bis " + time.strftime("%H:%M", time.localtime(self._cloud_gesperrt_bis))
                               if time.time() < self._cloud_gesperrt_bis else "")},
                {"id": "grok", "name": "Grok (xAI, USA)", "schluessel": maske("grok_api_key"),
                 "url": b.get("grok_url") or "https://api.x.ai/v1",
                 "hinweis": "OpenAI-kompatible API; Adresse in voice.bot.grok_url (Standard xAI)"},
                {"id": "openai", "name": "ChatGPT (OpenAI, USA)", "schluessel": maske("openai_api_key"),
                 "hinweis": "kostenpflichtig je Token; Prüfen zeigt die verfügbaren Modelle"},
                {"id": "gemini", "name": "Google Gemini", "schluessel": maske("gemini_api_key"),
                 "hinweis": "kostenlos nur mit Datennutzung durch Google"},
                {"id": "openrouter", "name": "OpenRouter", "schluessel": maske("openrouter_api_key"),
                 "hinweis": "ohne Guthaben nur :free-Modelle"},
            ],
            "aufgaben": [
                {"id": "transkription", "name": "Transkription (Whisper)",
                 "anbieter": "box" if (w.get("remote_url") or "").strip() else "lokal",
                 "optionen": ["box", "lokal"],
                 "info": ((w.get("remote_url") or "").strip() or "lokal auf dem Pi: Modell medium")
                         + " — „lokal“ merkt sich die Box-Adresse und stellt sie bei „GPU-Box“ wieder her"},
                {"id": "transkription_ausweich", "name": "Ausweich für Transkription",
                 "anbieter": (w.get("ausweich") or "aus").strip().lower() or "aus",
                 "modell": w.get("ausweich_modell") or "voxtral-mini-transcribe-3",
                 "optionen": ["aus", "mistral"], "zuletzt": zeit(aw_t),
                 "info": "wenn Whisper nicht erreichbar ist, Timeout oder Fehler"},
                {"id": "tts", "name": "Sprachausgabe", "anbieter": "box",
                 "modell": v.get("tts_engine") or "", "fest": True,
                 "info": v.get("remote_url") or v.get("xtts_url") or ""},
                {"id": "tts_ausweich", "name": "Ausweich für Sprachausgabe",
                 "anbieter": ("mistral" if (v.get("tts_ausweich") or "").strip().lower() == "mistral"
                              else "piper" if v.get("tts_fallback_local", True) else "aus"),
                 "optionen": ["aus", "piper", "mistral"], "zuletzt": zeit(self._tts_ausweich_letzt),
                 "info": "Mistral: geklonte Stimme aus stimmen_ref/ ("
                         + (", ".join(sorted(p.stem for p in self._STIMMEN_REF.glob("*.wav"))) or "keine")
                         + "), danach Piper lokal (andere Stimme)"},
                {"id": "rueckblick", "name": "Rückblick, Nachgang, Pläne, Vorwärmen", "anbieter": "box",
                 "modell": b.get("ollama_model"), "fest": True,
                 "info": "immer zuerst die GPU-Box (Vorwärmen nur dort); Ausweich darunter"},
                {"id": "hintergrund_ausweich", "name": "Ausweich für Rückblick, Nachgang, Pläne",
                 "anbieter": (b.get("hintergrund_ausweich") or "aus") if (b.get("hintergrund_ausweich") or "") in self._HG_AUSWEICH else "aus",
                 "modell": b.get("hintergrund_ausweich_modell") or "",
                 "optionen": ["aus", *self._HG_AUSWEICH],
                 "modelle": {"aus": "", **{a: self._KETTE_STD[a] for a in self._HG_AUSWEICH}},
                 "info": "springt ein, wenn die GPU-Box bei diesen Hintergrundaufgaben ausfällt oder nichts liefert"},
                {"id": "sprecher", "name": "Sprecher-Erkennung (ECAPA)", "anbieter": "box", "fest": True,
                 "info": (v.get("speaker_id") or {}).get("server_url") or ""},
                {"id": "websuche", "name": "Websuche (SearXNG)", "anbieter": "lokal", "fest": True,
                 "info": (b.get("websearch") or {}).get("searxng_url") or ""},
            ]}

    async def _ki_pruefen(self, aid: str) -> tuple[bool, str]:
        b = self.cfg.get("voice", {}).get("bot", {})
        to = aiohttp.ClientTimeout(total=10)
        try:
            async with aiohttp.ClientSession(timeout=to) as sess:
                if aid == "box":
                    url = (b.get("ollama_url") or "").rstrip("/")
                    async with sess.get(f"{url}/api/tags",
                                        headers=self._ollama_headers(b.get("ollama_token"))) as r:
                        d = await r.json(content_type=None)
                        return r.status == 200, ", ".join(m.get("name", "") for m in d.get("models", []))[:200]
                key = (b.get(self._KI_SCHLUESSEL.get(aid, "")) or "").strip()
                if not key:
                    return False, "kein Schlüssel"
                if aid == "anthropic":
                    async with sess.get("https://api.anthropic.com/v1/models",
                                        headers={"x-api-key": key, "anthropic-version": "2023-06-01"}) as r:
                        d = await r.json(content_type=None)
                        return r.status == 200, (f"{len(d.get('data') or [])} Modelle" if r.status == 200
                                                 else str((d.get("error") or {}).get("message") or d)[:120])
                if aid == "mistral":
                    async with sess.get("https://api.mistral.ai/v1/models",
                                        headers={"Authorization": f"Bearer {key}"}) as r:
                        d = await r.json(content_type=None)
                        return r.status == 200, f"{len(d.get('data') or [])} Modelle" if r.status == 200 else str(d)[:120]
                if aid == "openai":
                    async with sess.get("https://api.openai.com/v1/models",
                                        headers={"Authorization": f"Bearer {key}"}) as r:
                        d = await r.json(content_type=None)
                        if r.status != 200:
                            return False, str(((d.get("error") or {}).get("message") if isinstance(d, dict) else d) or r.status)[:120]
                        namen = sorted(str(m.get("id")) for m in (d.get("data") or [])
                                       if str(m.get("id", "")).startswith(("gpt", "o1", "o3", "o4", "chatgpt")))
                        return True, f"{len(namen)} Chat-Modelle: " + ", ".join(namen)[:300]
                if aid == "grok":
                    async with sess.get((b.get("grok_url") or "https://api.x.ai/v1").rstrip("/") + "/models",
                                        headers={"Authorization": f"Bearer {key}"}) as r:
                        d = await r.json(content_type=None)
                        if r.status != 200:
                            return False, str((d.get("error") if isinstance(d, dict) else d) or r.status)[:120]
                        namen = sorted(str(m.get("id")) for m in (d.get("data") or []) if m.get("id"))
                        return True, f"{len(namen)} Modelle: " + ", ".join(namen)[:300]
                if aid == "ollama_cloud":
                    async with sess.get("https://ollama.com/api/tags",
                                        headers={"Authorization": f"Bearer {key}"}) as r:
                        d = await r.json(content_type=None)
                        return r.status == 200, f"{len(d.get('models') or [])} Modelle" if r.status == 200 else str(d)[:120]
                if aid == "gemini":
                    async with sess.get("https://generativelanguage.googleapis.com/v1beta/models",
                                        headers={"x-goog-api-key": key}) as r:
                        d = await r.json(content_type=None)
                        return r.status == 200, f"{len(d.get('models') or [])} Modelle" if r.status == 200 else str(d)[:120]
                if aid == "openrouter":
                    async with sess.get("https://openrouter.ai/api/v1/key",
                                        headers={"Authorization": f"Bearer {key}"}) as r:
                        d = (await r.json(content_type=None)).get("data") or {}
                        if r.status != 200:
                            return False, f"HTTP {r.status}"
                        return True, (f"Guthaben-Limit {d.get('limit')}, verbraucht {d.get('usage')}"
                                      + (", nur Gratis-Modelle" if d.get("is_free_tier") else ""))
        except Exception as e:
            return False, str(e)[:120]
        return False, "unbekannter Anbieter"

    async def _test_clip(self) -> str:
        """Ein kurzer echter Funkspruch (2-8 s) aus dem Archiv als 16-kHz-WAV im
        Scratch-Verzeichnis. Leer, wenn keiner da ist."""
        import sqlite3, tempfile
        try:
            con = sqlite3.connect("/opt/FRN/archive/frn_archive.db")
            _bn = list({"Robert", "Susi"} | set(self._bot_namen()))
            zeilen = con.execute("select audio_file from transmissions where audio_file!='' "
                                 "and duration_s between 3 and 8 and length(text) > 25 and callsign not in (%s) "
                                 "order by timestamp desc limit 30" % ",".join("?" * len(_bn)),
                                 _bn).fetchall()
            con.close()
        except Exception:
            return ""
        for (f,) in zeilen:
            quelle = Path("/opt/FRN/archive/audio") / f
            if not quelle.exists():
                continue
            ziel = tempfile.mkstemp(suffix=".wav", prefix="kitest-")[1]
            pr = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-loglevel", "error", "-i", str(quelle), "-ar", "16000", "-ac", "1", ziel,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            await pr.wait()
            if pr.returncode == 0 and Path(ziel).stat().st_size > 2000:
                return ziel
            Path(ziel).unlink(missing_ok=True)
        return ""

    async def _ki_aufgabe_testen(self, aid: str) -> tuple[bool, str]:
        """Probelauf wie _ki_aufgabe_testen_roh; bei Fehlschlag haengt die Warnungen
        aus dem Log an, die waehrend des Tests entstanden sind (damit man den Grund
        direkt auf der Seite sieht und nicht ins Journal muss)."""
        meldungen: list[str] = []

        class _Sammler(logging.Handler):
            def emit(self_, rec):
                if rec.levelno >= logging.WARNING:
                    try:
                        meldungen.append(rec.getMessage())
                    except Exception:
                        pass
        h = _Sammler()
        wurzel = logging.getLogger()
        wurzel.addHandler(h)
        try:
            ok, text = await self._ki_aufgabe_testen_roh(aid)
        finally:
            wurzel.removeHandler(h)
        if not ok and meldungen:
            einzeln: list[str] = []
            for m in meldungen:
                m = re.sub(r"(sk-[\w-]{6,}|AIza[\w-]{10,}|Bearer\s+[\w.-]{10,})", "***", m)
                m = re.sub(r"^KI-Funker:?\s*", "", m).strip()
                if m and m not in einzeln:
                    einzeln.append(m)
            if einzeln:
                text = f"{text} — Log: " + " | ".join(einzeln)[:500]
        return ok, text

    async def _kette_stufe_testen(self, an: str, modell: str) -> tuple[bool, str]:
        """Probelauf einer Stufe der Antwort-Kette (kurze Frage, sendet nichts)."""
        if an not in self._KETTE_FELD:
            return False, "unbekannter Anbieter"
        b = dict(self.cfg.get("voice", {}).get("bot", {}))
        b.pop("kette", None)
        if modell.strip():
            b[self._KETTE_FELD[an]] = modell.strip()[:80]
        fn = {"ollama": self._llm_ollama, "gemini": self._llm_gemini, "anthropic": self._llm_anthropic,
              "mistral": self._llm_mistral, "ollama_cloud": self._llm_ollama_cloud,
              "grok": self._llm_grok, "openrouter": self._llm_openrouter,
              "openai": self._llm_openai}[an]
        t0 = time.time()
        x = ""
        try:
            x = (await asyncio.wait_for(fn(b, "Antworte mit genau einem Wort.",
                                           [{"role": "user", "content": "Sag nur das Wort: bereit"}]), 70) or "").strip()
        except Exception as e:
            return False, str(e)[:120] or type(e).__name__
        return bool(x), (f"„{x[:60]}“ in {time.time() - t0:.1f} s" if x else "keine Antwort")

    async def _ki_aufgabe_testen_roh(self, aid: str) -> tuple[bool, str]:
        """Echter Probelauf einer Aufgabe mit dem dort eingestellten Dienst
        (13.11.): kurze Frage, Beispielaufnahme, Testsatz. Sendet nichts."""
        v = self.cfg.get("voice", {})
        b = dict(v.get("bot", {}))
        t0 = time.time()
        frage = [{"role": "user", "content": "Sag nur das Wort: bereit"}]
        system = "Antworte mit genau einem Wort."

        def antwort(x: str) -> tuple[bool, str]:
            x = (x or "").strip()
            return bool(x), (f"„{x[:60]}“ in {time.time() - t0:.1f} s" if x else "keine Antwort")
        clip = ""
        try:
            if aid == "antworten":
                an = (b.get("provider") or "ollama").strip().lower()
                fn = {"gemini": self._llm_gemini, "mistral": self._llm_mistral,
                      "anthropic": self._llm_anthropic,
                      "ollama_cloud": self._llm_ollama_cloud}.get(an, self._llm_ollama)
                return antwort(await asyncio.wait_for(fn(b, system, frage), 70))
            if aid == "hintergrund_ausweich":
                an = (b.get("hintergrund_ausweich") or "").strip().lower()
                if an not in self._HG_AUSWEICH:
                    return False, "kein Ausweich eingestellt"
                return await self._kette_stufe_testen(an, b.get("hintergrund_ausweich_modell") or "")
            if aid == "antworten_ausweich":
                if not (b.get("mistral_api_key") or "").strip():
                    return False, "kein Mistral-Schlüssel"
                return antwort(await asyncio.wait_for(self._llm_mistral(b, system, frage), 70))
            if aid == "antworten_ausweich2" and (b.get("ausweich2_provider") or "").strip().lower() == "gemini":
                if not (b.get("gemini_api_key") or "").strip():
                    return False, "kein Gemini-Schlüssel"
                return antwort(await asyncio.wait_for(self._llm_gemini(b, system, frage), 70))
            if aid == "antworten_ausweich2":
                if not (b.get("ollama_cloud_api_key") or "").strip():
                    return False, "kein Ollama-Cloud-Schlüssel"
                return antwort(await asyncio.wait_for(self._llm_ollama_cloud(b, system, frage), 70))
            if aid == "rueckblick":
                return antwort(await asyncio.wait_for(self._llm_ollama(b, system, frage), 70))
            if aid == "websuche":
                x = await asyncio.wait_for(self._bot_websearch(b, "Wie hoch ist der Eiffelturm"), 30)
                ok = bool(x) and "FEHLGESCHLAGEN" not in x
                return ok, (f"{len(x)} Zeichen Treffer in {time.time() - t0:.1f} s" if ok else "keine Treffer")
            if aid in ("tts", "tts_ausweich"):
                satz = "Das ist ein Test der Sprachausgabe."
                sprecher = v.get("xtts_speaker") or "default"
                if aid == "tts":
                    pcm = await asyncio.wait_for(self._get_voice_pcm(satz, "de", sprecher), 90)
                    return len(pcm) > 4000, f"{len(pcm) / 16000:.1f} s Sprache in {time.time() - t0:.1f} s"
                if (v.get("tts_ausweich") or "").strip().lower() == "mistral":
                    alt = getattr(self, "_tts_ausweich_letzt", None)
                    wav = await self._mistral_tts_wav(satz, sprecher, "Test")
                    self._tts_ausweich_letzt = alt          # Test nicht als Einsprung zaehlen
                    if wav:
                        return True, f"Mistral: {len(wav) // 1000} kB Audio in {time.time() - t0:.1f} s"
                    return False, "Mistral lieferte nichts (Schlüssel, Stimmvorlage oder Dienst)"
                wav = await asyncio.get_running_loop().run_in_executor(None, self._piper_local_wav, satz, sprecher)
                return bool(wav) and len(wav) > 2000, f"Piper lokal: {len(wav or b'') // 1000} kB Audio in {time.time() - t0:.1f} s"
            if aid in ("transkription", "transkription_ausweich", "sprecher"):
                clip = await self._test_clip()
                if not clip:
                    return False, "keine Beispielaufnahme im Archiv"
                loop = asyncio.get_running_loop()
                if aid == "transkription":
                    import frn_transcription as ft
                    url = ft._get_whisper_remote_url()
                    if not url:
                        return False, "kein Whisper-Server eingestellt (läuft lokal)"
                    text = await loop.run_in_executor(None, ft._transcribe_remote, clip, url, "de")
                    return bool(text), (f"„{text[:70]}“ in {time.time() - t0:.1f} s" if text else "leeres Ergebnis")
                if aid == "transkription_ausweich":
                    import frn_transcription as ft
                    cfg = ft._ausweich_cfg()
                    if not cfg:
                        return False, "nicht eingerichtet (aus oder kein Mistral-Schlüssel)"
                    text = await loop.run_in_executor(None, ft._transcribe_mistral, clip, "de",
                                                      cfg["key"], cfg["modell"])
                    return bool(text), (f"„{text[:70]}“ in {time.time() - t0:.1f} s" if text else "leeres Ergebnis (Rauschen verworfen?)")
                emb = await asyncio.wait_for(self._speaker_embed_bytes(Path(clip).read_bytes()), 40)
                return bool(emb), (f"Stimmprofil mit {len(emb)} Werten in {time.time() - t0:.1f} s" if emb else "kein Ergebnis")
        except asyncio.TimeoutError:
            return False, "keine Antwort innerhalb der Zeit"
        except Exception as e:
            return False, str(e)[:120]
        finally:
            if clip:
                Path(clip).unlink(missing_ok=True)
        return False, "für diese Aufgabe gibt es keinen Test"

    async def handle_admin_ki_dienste(self, request):
        """GET: Anbieter + Aufgaben. POST {pruefen: id} | {anbieter: id,
        schluessel} | {aufgabe: id, anbieter, modell?, ausweich_nach_s?}."""
        _, err = await self._require_admin(request)
        if err:
            return err
        antwort = {}
        if request.method == "POST":
            try:
                body = await request.json()
                assert isinstance(body, dict)
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            if body.get("testen") == "kette_stufe":
                ok, text = await self._kette_stufe_testen(str(body.get("anbieter") or ""),
                                                          str(body.get("modell") or ""))
                return web.json_response({"ok": ok, "text": text})
            if body.get("testen"):
                ok, text = await self._ki_aufgabe_testen(str(body["testen"]))
                return web.json_response({"ok": ok, "text": text})
            if body.get("pruefen"):
                ok, text = await self._ki_pruefen(str(body["pruefen"]))
                return web.json_response({"ok": ok, "text": text})
            aenderung = None
            if "schluessel" in body:
                feld = self._KI_SCHLUESSEL.get(str(body.get("anbieter") or ""))
                wert = str(body.get("schluessel") or "").strip()
                if not feld:
                    return web.json_response({"error": "unbekannter Anbieter"}, status=400)
                if wert == self._TOKEN_MASK:
                    return web.json_response({"error": "unverändert"}, status=400)

                def aenderung(v: dict) -> None:
                    v.setdefault("bot", {})[feld] = wert
                log.info("KI-Dienste: Schlüssel für %s %s", body.get("anbieter"),
                         "gesetzt" if wert else "gelöscht")
            elif "zusatz_dienst" in body:
                dz = str(body.get("zusatz_dienst") or "")
                if dz not in dict(self._PROMPT_DIENSTE):
                    return web.json_response({"error": "unbekannter Dienst"}, status=400)
                tz = str(body.get("zusatz") or "").strip()[:3000]

                def aenderung(v: dict) -> None:
                    zz = v.setdefault("bot", {}).setdefault("prompt_zusatz", {})
                    if tz:
                        zz[dz] = tz
                    else:
                        zz.pop(dz, None)
                log.info("KI-Dienste: Prompt-Zusatz für %s %s (%d Zeichen)", dz,
                         "gesetzt" if tz else "gelöscht", len(tz))
            elif "kette" in body:
                roh = body.get("kette")
                if not isinstance(roh, list) or not 1 <= len(roh) <= 8:
                    return web.json_response({"error": "1 bis 8 Stufen"}, status=400)
                v0 = self.cfg.get("voice", {}).get("bot", {})
                neu = []
                for x in roh:
                    an = str((x or {}).get("anbieter") or "").strip().lower()
                    if an not in self._KETTE_FELD:
                        return web.json_response({"error": f"unbekannter Anbieter: {an}"}, status=400)
                    sk = self._KETTE_SCHLUESSEL.get(an)
                    if sk and not (v0.get(sk) or "").strip():
                        return web.json_response({"error": f"{self._KETTE_NAME[an]}: erst den Schlüssel eintragen"}, status=400)
                    try:
                        nach = self._begrenzt("bot", "ausweich_nach_s", (x or {}).get("nach_s") or 0)
                    except Exception:
                        nach = 0.0
                    neu.append({"anbieter": an, "modell": str((x or {}).get("modell") or "").strip()[:80],
                                "nach_s": nach})

                def aenderung(v: dict) -> None:
                    bb = v.setdefault("bot", {})
                    bb["kette"] = neu
                    bb["provider"] = neu[0]["anbieter"]
                    gesehen = set()
                    for st in neu:      # erstes Vorkommen haelt das Modellfeld des Anbieters aktuell
                        if st["anbieter"] not in gesehen and st["modell"]:
                            bb[self._KETTE_FELD[st["anbieter"]]] = st["modell"]
                        gesehen.add(st["anbieter"])
                log.info("KI-Dienste: Antwort-Kette %s", " -> ".join(
                    f"{x['anbieter']}:{x['modell'] or '-'}:{x['nach_s']:g}s" for x in neu))
            elif body.get("aufgabe"):
                v0 = self.cfg.get("voice", {})
                a = str(body["aufgabe"])
                an = str(body.get("anbieter") or "").strip().lower()
                modell = str(body.get("modell") or "").strip()[:80]
                if a == "antworten" and an in ("anthropic", "ollama", "mistral", "gemini"):
                    if an == "anthropic" and not (v0.get("bot", {}).get("anthropic_api_key") or "").strip():
                        return web.json_response({"error": "erst den Claude-Schlüssel eintragen"}, status=400)

                    def aenderung(v: dict) -> None:
                        bb = v.setdefault("bot", {})
                        bb["provider"] = an
                        if modell:
                            bb[{"ollama": "ollama_model", "gemini": "gemini_model",
                                "anthropic": "anthropic_model",
                                "mistral": "mistral_model"}[an]] = modell
                elif a == "transkription" and an in ("box", "lokal"):
                    def aenderung(v: dict) -> None:
                        pass

                    def aenderung_whisper(c: dict) -> None:
                        ww = c.setdefault("whisper", {})
                        akt = (ww.get("remote_url") or "").strip()
                        if an == "lokal":
                            if akt:
                                ww["remote_url_backup"] = akt
                            ww["remote_url"] = ""
                        else:
                            ww["remote_url"] = akt or (ww.get("remote_url_backup") or "").strip() \
                                or "http://127.0.0.1:9001/transcribe"
                    aenderung_whisper(self.cfg)
                    fehler = self._cfg_ganz_auf_platte(aenderung_whisper)
                    if fehler:
                        return web.json_response({"error": fehler}, status=500)
                elif a == "hintergrund_ausweich" and (an == "aus" or an in self._HG_AUSWEICH):
                    _sk = self._KETTE_SCHLUESSEL.get(an)
                    if _sk and not (v0.get("bot", {}).get(_sk) or "").strip():
                        return web.json_response({"error": f"{self._KETTE_NAME[an]}: erst den Schlüssel eintragen"}, status=400)

                    def aenderung(v: dict) -> None:
                        bb = v.setdefault("bot", {})
                        bb["hintergrund_ausweich"] = "" if an == "aus" else an
                        bb["hintergrund_ausweich_modell"] = "" if an == "aus" else modell
                elif a == "antworten_ausweich" and an in ("aus", "mistral"):
                    def aenderung(v: dict) -> None:
                        bb = v.setdefault("bot", {})
                        bb["ausweich_provider"] = "" if an == "aus" else an
                        if modell:
                            bb["mistral_model"] = modell
                        if "ausweich_nach_s" in body:
                            bb["ausweich_nach_s"] = self._begrenzt("bot", "ausweich_nach_s",
                                                                  body["ausweich_nach_s"])
                elif a == "antworten_ausweich2" and an in ("aus", "ollama_cloud", "gemini"):
                    def aenderung(v: dict) -> None:
                        bb = v.setdefault("bot", {})
                        bb["ausweich2_provider"] = "" if an == "aus" else an
                        if modell:
                            bb["gemini_model" if an == "gemini" else "ollama_cloud_model"] = modell
                elif a == "transkription_ausweich" and an in ("aus", "mistral"):
                    def aenderung(v: dict) -> None:
                        pass

                    def aenderung_whisper(c: dict) -> None:
                        ww = c.setdefault("whisper", {})
                        ww["ausweich"] = "" if an == "aus" else an
                        if modell:
                            ww["ausweich_modell"] = modell
                    aenderung_whisper(self.cfg)
                    fehler = self._cfg_ganz_auf_platte(aenderung_whisper)
                    if fehler:
                        return web.json_response({"error": fehler}, status=500)
                elif a == "tts_ausweich" and an in ("aus", "piper", "mistral"):
                    def aenderung(v: dict) -> None:
                        v["tts_ausweich"] = "mistral" if an == "mistral" else ""
                        v["tts_fallback_local"] = an != "aus"   # Piper bleibt letzte Stufe
                else:
                    return web.json_response({"error": "Aufgabe/Anbieter passt nicht"}, status=400)
                log.info("KI-Dienste: %s -> %s %s", a, an, modell)
            if aenderung:
                aenderung(self.cfg.setdefault("voice", {}))
                fehler = self._voice_auf_platte(aenderung)
                if fehler:
                    return web.json_response({"error": fehler}, status=500)
                antwort["gespeichert"] = True
        return web.json_response({**self._ki_dienste_daten(), **antwort})

    def _cfg_ganz_auf_platte(self, aendern) -> str:
        """Wie _cfg_auf_platte, aber aendern() bekommt die ganze config."""
        try:
            if not self.args.config:
                return "kein --config Pfad"
            p = Path(self.args.config)
            disk = json.loads(p.read_text(encoding="utf-8"))
            aendern(disk)
            _cfg_atomar(p, disk)
            return ""
        except Exception as e:
            log.warning("config.json nicht gespeichert: %s", e)
            return str(e)

    def _voice_auf_platte(self, aendern) -> str:
        """config.json lesen, aendern(voice) anwenden, zurueckschreiben
        (indent=2, wie ueberall). Fehlertext oder ""."""
        try:
            if not self.args.config:
                return "kein --config Pfad"
            p = Path(self.args.config)
            disk = json.loads(p.read_text(encoding="utf-8"))
            aendern(disk.setdefault("voice", {}))
            _cfg_atomar(p, disk)
            return ""
        except Exception as e:
            log.warning("config.json nicht gespeichert: %s", e)
            return str(e)

    async def handle_admin_rueckblick(self, request):
        """GET: gespeicherte Tagesrueckblicke; POST {datum}: diesen Tag (Standard
        gestern) jetzt neu bauen."""
        _, err = await self._require_admin(request)
        if err:
            return err
        fehler = None
        gruppe = str(request.rel_url.query.get("gruppe") or "").strip()
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                body = {}
            gruppe = str(body.get("gruppe") or gruppe).strip()
            if gruppe and gruppe not in self._gruppen():
                return web.json_response({"error": f"unbekannte Gruppe {gruppe}"}, status=400)
            datum = str(body.get("datum") or
                        (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d"))
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", datum):
                return web.json_response({"error": "datum muss JJJJ-MM-TT sein"}, status=400)
            if self._rueckblick_laeuft:
                return web.json_response({"error": "Rückblick wird gerade schon gebaut"}, status=409)
            # Im Hintergrund bauen (dauert Minuten; die Seite fragt den Stand ab) --
            # sonst bricht die Verbindung vorher ab (Browser/Proxy-Zeitgrenze)
            self._rb_letzt = {"datum": datum, "fehler": None, "fertig": False}

            async def _lauf(datum=datum, gruppe=gruppe):
                try:
                    self._rb_letzt["fehler"] = await self._rueckblick_bauen(datum, gruppe)
                except Exception as e:
                    log.exception("Rückblick bauen")
                    self._rb_letzt["fehler"] = f"{type(e).__name__}: {str(e)[:120]}"
                finally:
                    self._rb_letzt["fertig"] = True
            self._rb_task = asyncio.create_task(_lauf())
            await asyncio.sleep(0.2)
            fehler = None
        tage = dict(self._rb_tage(gruppe)) if (not gruppe or gruppe in self._gruppen()) else {}
        letzt = getattr(self, "_rb_letzt", None) or {}
        return web.json_response({
            "tage": [dict(v, datum=k) for k, v in sorted(tage.items(), reverse=True)],
            "gruppe": gruppe, "gruppen": sorted(self._gruppen()),
            "laeuft": bool(self._rueckblick_laeuft),
            "gestartet": request.method == "POST",
            "letzter": letzt,
            "fehler": fehler})

    async def handle_admin_bot_probe(self, request):
        """Mit mehreren KI-Funkern: der per Namen gemeinte bearbeitet den Satz."""
        try:
            body = await request.json()
        except Exception:
            body = {}
        text = str(body.get("text") or "").lower() if isinstance(body, dict) else ""
        room = str(body.get("room") or "") if isinstance(body, dict) else ""
        rtok = self._raum_setzen(room)      # Raumwerte wie im Betrieb (03.11.)
        tok = self._bot_im(self._bot_waehlen(room, text) if len(self._bot_ids()) > 1 else "")
        try:
            return await self._admin_bot_probe_einer(request)
        finally:
            _BOT_KONTEXT.reset(tok)
            _BOT_RAUM.reset(rtok)

    async def _admin_bot_probe_einer(self, request):
        """POST /api/admin/bot/probe {room, text, wer?} -- tut so, als haette
        jemand im Raum "text" gefunkt, und laesst Robert GANZ NORMAL antworten
        und SENDEN (anders als /bot/test). Fuer Live-Tests auf dem Kanal
        (2026-09-27, User: "kannste ruhig auf Freenet ausgeben lassen")."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        room_name = (body.get("room") or "").strip()
        text = (body.get("text") or "").strip()[:300]
        wer = (body.get("wer") or "Test").strip()[:30]
        room = next((r for r in self.rooms.values() if r.name == room_name), None)
        if room is None or not text:
            return web.json_response({"error": "room/text fehlt oder unbekannter Raum"}, status=400)
        bot = self._bot_cfg()
        if not bot.get("enabled"):
            return web.json_response({"error": "KI-Funker ist aus"}, status=409)
        if room_name in self._bot_busy:
            return web.json_response({"error": "Robert antwortet gerade schon"}, status=409)
        ts = time.time()
        name = bot.get("name") or "Robert"
        self._hist_insert(self._room_hist.setdefault(room_name, []), (ts, wer, text),
                          max(4, int(bot.get("history_len", 10))) + 2 * self._PROMPT_BLOCK)
        log.info("[%s] KI-Funker Probe (%s): %s", room_name, wer, text)
        self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok", detail=f"Probe aus der Verwaltung: {text[:120]}")
        await self._bot_reply(room, room_name, bot, trigger_ts=ts, vorrang=True)
        tr = self._debug_trace_get(room_name, ts)
        schritte = tr.get("steps") or tr.get("schritte") or []
        return web.json_response({"ok": True, "room": room_name,
                                  "letzte_antwort": (self._bot_own_tx.get(room_name) or [(0, 0, "")])[-1][2]})

    async def handle_admin_bot_test(self, request):
        """Mit mehreren KI-Funkern: der per Namen gemeinte bearbeitet den Satz."""
        try:
            body = await request.json()
        except Exception:
            body = {}
        text = str(body.get("text") or "").lower() if isinstance(body, dict) else ""
        room = str(body.get("room") or "") if isinstance(body, dict) else ""
        rtok = self._raum_setzen(room)      # Raumwerte wie im Betrieb (03.11.)
        tok = self._bot_im(self._bot_waehlen(room, text) if len(self._bot_ids()) > 1 else "")
        try:
            return await self._admin_bot_test_einer(request)
        finally:
            _BOT_KONTEXT.reset(tok)
            _BOT_RAUM.reset(rtok)

    def _test_modell(self, bot: dict, body: dict) -> tuple:
        """Anderes Modell nur fuer einen Probelauf (nichts wird gespeichert):
        body.anbieter + body.modell -> Kette mit genau dieser einen Stufe.
        Rueckgabe (bot, anbieter, fehlertext)."""
        an = str(body.get("anbieter") or "").strip().lower()
        if not an:
            return bot, "", ""
        if an not in self._KETTE_FELD:
            return bot, an, "unbekannter Anbieter"
        sk = self._KETTE_SCHLUESSEL.get(an)
        if sk and not (bot.get(sk) or "").strip():
            return bot, an, f"{self._KETTE_NAME[an]}: kein Schlüssel eingetragen"
        return (dict(bot, kette=[{"anbieter": an, "modell": str(body.get("modell") or "").strip()[:80],
                                  "nach_s": 0}]), an, "")

    async def _admin_bot_test_einer(self, request):
        """Trockenlauf: Satz einwerfen → Entscheidung + Antwort (sendet NICHT).

        Optional body.room = echten Raumverlauf als Kontext nutzen."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        text = (body.get("text") or "").strip()
        if not text:
            return web.json_response({"error": "kein Text"}, status=400)
        bot       = self._bot_cfg()
        bot, _an, fehl = self._test_modell(bot, body)
        if fehl:
            return web.json_response({"error": fehl}, status=400)
        room_name = (body.get("room") or "").strip()
        hist      = list(self._room_hist.get(room_name, []))
        hist.append((time.time(), body.get("from") or "Testfunker", text))
        search_query = (body.get("search_query") or "").strip()
        if not search_query and (bot.get("websearch") or {}).get("enabled"):
            m = self._BOT_SEARCH_RE.search(text)
            if m:
                q = (m.group(1) or m.group(2) or m.group(3) or "").strip(" .,!?;:\"'")
                if len(q) >= 3:
                    search_query = q[:200]
            # gleiche Automatik wie live (_bot_observe)
            if not search_query and self._BOT_WEATHER_RE.search(text):
                search_query = "Wetter Lippstadt heute"
            if (not search_query and self._BOT_AKTUELL_RE.search(text)
                    and self._BOT_FRAGE_RE.search(text)):
                q = self._bot_suchtext(text, bot.get("name") or "Robert")
                if len(q) >= 8:
                    search_query = q
        t0 = time.time()
        answer, raw = await self._bot_ollama(bot, hist, with_raw=True,
                                             search_query=search_query)
        answer, stimmung = self._emotion_abtrennen(answer or "", bot)   # wie live
        answer = answer.strip()
        _fl = getattr(self, "_llm_fehler_letzt", None)
        _fehler = _fl[1] if (not answer and _fl and _fl[0] >= t0) else ""
        return web.json_response({
            "fehler": _fehler,
            "would_reply": bool(answer),
            "answer": answer or "SKIP",
            "stimmung": stimmung,
            "raw": raw,
            "search_query": search_query,
            "ki": (self._KETTE_NAME.get(_an, "") + (" · " + str(body.get("modell") or "").strip() if _an else "")).strip(" ·"),
            "seconds": round(time.time() - t0, 1)})

    # ── Spielwiese (10.11.2026) ────────────────────────────────────────────
    # Robert und Susi unterhalten sich ab und zu im eigenen Hausraum (KI-Raum),
    # echt per Sprache. Je Gespraech ein neues Thema (eigene Liste, Schlagzeilen
    # oder frei gewaehlt), 4-8 Wechsel, dann Pause. Spricht ein Mensch im Raum,
    # hoert die Spielwiese auf und die normale Antwortlogik uebernimmt.
    _SPIEL_DEFAULTS = {"enabled": False, "raum": "KI-Raum", "pause_min": 45,
                       "pause_max": 90, "wechsel_min": 4, "wechsel_max": 8,
                       "von": "08:00", "bis": "21:00", "themen": [],
                       "nachrichten": True, "ruhe_nach_mensch_s": 600,
                       # Eigenes Sprachmodell nur fuer die Spielwiese (10.11.):
                       # anbieter "" = wie Robert/Susi sonst, modell "" = dessen Standard
                       "anbieter": "", "modell": "",
                       # Endlos (10.11.): nach jedem Gespraech -- auch wenn einer
                       # SKIP sagt -- sofort ein neues Thema, bis Stopp/Schalter aus
                       "endlos": False,
                       # Echte Funkraeume (10.11.), in denen "unterhaltet euch
                       # ueber ..." ein kurzes Gespraech startet -- ohne Endlos
                       "funk_raeume": [], "funk_wechsel": 4,
                       # Neues Thema nach so vielen Wechseln auf einem Thema
                       # (oder frueher, wenn es sich festfaehrt); 0 = nie
                       "themenwechsel_nach": 5,
                       # Zu jedem neuen Thema vorab im Netz nachschlagen (SearXNG)
                       "websuche": True,
                       # Freie Themen teils aus einem Wikipedia-Zufallsartikel (11.11.)
                       "wikipedia": True}
    _SPIEL_MODELL_FELD = {"ollama": "ollama_model", "mistral": "mistral_model",
                          "ollama_cloud": "ollama_cloud_model", "gemini": "gemini_model",
                          "grok": "grok_model", "openrouter": "openrouter_model",
                          "openai": "openai_model"}
    _SPIEL_START = "Du wohnst mit {andere} im selben Haus, jeder in seiner eigenen Wohnung. Ihr funkt miteinander, jeder mit dem Funkgerät bei sich zu Hause, zum Beispiel im Wohnzimmer, in der Küche oder im Schlafzimmer.. Fang ein lockeres Gespräch mit {andere} an{thema}."
    _SPIEL_WEITER = ("{von} unterhält sich mit dir{thema}. Antworte {von} wie in einem normalen Gespräch "
                     "zu zweit und bring etwas Neues ein: eine eigene Meinung, eine Erfahrung oder eine Frage.")
    _SPIEL_WECHSEL = ("{von} unterhält sich mit dir. Geh kurz auf das Letzte ein und bring dann "
                      "ein neues Thema auf{thema}.")
    _SPIEL_HINTERGRUND = (" Hintergrund dazu: {info} Bleib bei diesen Angaben, erfinde nichts dazu "
                          "und rede über genannte Personen nicht abfällig.")
    # Floskeln, an denen man ein festgefahrenes Gespraech erkennt (11.11.)
    _SPIEL_FLOSKEL_RE = re.compile(
        r"zeit (einfach |so richtig )?(gemeinsam )?genie|seele baumeln|richtige einstellung|"
        r"ruhe genie|freu(e)? mich (schon|auch)|so richtig gemütlich|welt .{0,20}draußen|"
        r"mein schatz|meine liebe|schatzi|genau so (ist|machen)|"
        r"gro(ß|ss)e frage|beiseite schieben", re.IGNORECASE)
    _SPIEL_ENDE = " Lass das Gespräch jetzt freundlich ausklingen."
    # Anruf vorweg und richtiger Abschied (13.11.): vorher ging es ohne Anruf
    # los und hoerte einfach auf.
    _SPIEL_RUF = ("Du wohnst mit {andere} im selben Haus, jeder in seiner eigenen Wohnung. Ihr funkt miteinander, jeder mit dem Funkgerät bei sich zu Hause, zum Beispiel im Wohnzimmer, in der Küche oder im Schlafzimmer.. "
                  "Ruf {andere} zuerst kurz, ob {andere} überhaupt da "
                  "ist, zum Beispiel mit dem Namen und \"bist du da?\". Noch kein Thema, nur ein, zwei kurze Sätze.")
    _SPIEL_RUF_ANTWORT = ("{von} ruft dich per Funk. Melde dich kurz zurück, dass du da bist und zuhörst. "
                          "Noch kein Thema, nur ein, zwei kurze Sätze.")
    _SPIEL_PLAN = ("{vorspann}{plan} Sprich {andere} darauf an (bei Vergangenem: wie war es, bei Kommendem: "
                   "was fehlt noch) und erzähl dazu locker etwas Eigenes, wie unter Nachbarn. "
                   "Bring kein neues Thema auf.")
    _SPIEL_START_NACH_RUF = "{von} hat sich eben gemeldet. Fang jetzt das Gespräch an{thema}."
    _SPIEL_ABSCHIED = ("Das Gespräch geht zu Ende. Beantworte erst kurz, was {von} zuletzt gesagt oder "
                       "gefragt hat, und sag dann freundlich, dass du jetzt los musst oder dich wieder um "
                       "etwas kümmerst, und verabschiede dich. Bring kein neues Thema auf.")
    _SPIEL_ENDEN = (" Führ das Gespräch weiter, solange es euch beiden Spaß macht. Wenn es für dich "
                    "natürlich zu Ende geht, verabschiede dich jetzt von {von}.")
    _SPIEL_ENDEN_STARK = ("{von} spricht mit dir. Ihr redet schon eine Weile. Geh kurz auf das Letzte ein, "
                          "stell KEINE neue Frage mehr und bring kein neues Thema. Komm zum Schluss: "
                          "verabschiede dich von {von}, etwa weil du noch etwas zu erledigen hast.")
    _SPIEL_ABSCHIED_RE = re.compile(
        r"tsch(ü|u)ss|tschau|\bciao\b|mach'?s gut|machs gut|bis (später|bald|dann|gleich|morgen|zum nächsten)|"
        r"schönen (tag|abend) noch|auf wiederh|muss (jetzt |nun )?(mal |leider |auch )*(los|schluss|weg)\b|"
        r"pass auf dich auf", re.IGNORECASE)
    _SPIEL_ABSCHIED_ANTWORT = "{von} hat sich verabschiedet. Verabschiede dich auch kurz, ein, zwei Sätze."
    _SPIEL_START_FUNK = "Du wohnst mit {andere} im selben Haus, jeder in seiner eigenen Wohnung. Fang hier über Funk ein lockeres Gespräch mit {andere} an{thema}."
    _SPIEL_EINWURF = ("{wer} hat sich eben über Funk in euer Gespräch eingeschaltet. "
                      "Geh auf {wer} ein und bezieh es in euer Gespräch ein.")

    def _spiel_cfg(self) -> dict:
        return {**self._SPIEL_DEFAULTS, **(self.cfg.get("voice", {}).get("spielwiese") or {})}

    def _spiel_ki(self, bot: dict, c: dict) -> dict:
        """Bot-Einstellungen mit dem Spielwiesen-Modell (falls eins gewaehlt)."""
        an = str(c.get("anbieter") or "").strip().lower()
        feld = self._SPIEL_MODELL_FELD.get(an)
        bot = {k: v for k, v in bot.items() if k != "kette"}   # Spielwiese: eigener Anbieter, nie die Funk-Kette
        if not feld:
            return bot
        bot = dict(bot, provider=an)
        modell = str(c.get("modell") or "").strip()
        if modell:
            bot[feld] = modell
        if an in ("grok", "openrouter", "openai") and (bot.get(an + "_api_key") or "").strip():
            # diese Anbieter kennt nur die Kette: Kette mit genau einer Stufe
            bot["kette"] = [{"anbieter": an, "modell": bot.get(feld) or "", "nach_s": 0}]
        return bot

    def _spiel_ki_text(self, c: dict) -> str:
        b = self._spiel_ki({**self._BOT_DEFAULTS, **self.cfg.get("voice", {}).get("bot", {})}, c)
        an = (b.get("provider") or "ollama").strip().lower()
        std = {"mistral": "ministral-14b-latest", "ollama_cloud": "beam",
               "gemini": "gemini-flash-lite-latest",
               "grok": self._KETTE_STD["grok"], "openrouter": self._KETTE_STD["openrouter"],
               "openai": self._KETTE_STD["openai"]}.get(an, "")
        name = {"ollama": "GPU-Box", "mistral": "Mistral", "ollama_cloud": "Ollama Cloud",
                "gemini": "Gemini", "grok": "Grok (xAI)", "openrouter": "OpenRouter", "openai": "ChatGPT"}.get(an, an)
        return f"{name} · {b.get(self._SPIEL_MODELL_FELD.get(an, '')) or std}"

    async def _spiel_modelle(self) -> dict:
        """Auswahllisten fuer den Reiter (5 min gecacht)."""
        c = getattr(self, "_spiel_modelle_cache", None)
        if c and time.time() - c[0] < 300:
            return c[1]
        b = {**self._BOT_DEFAULTS, **self.cfg.get("voice", {}).get("bot", {})}
        box = []
        url = (b.get("ollama_url") or "").rstrip("/")
        if url:
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=6)) as sess:
                    async with sess.get(f"{url}/api/tags",
                                        headers=self._ollama_headers(b.get("ollama_token"))) as r:
                        d = await r.json(content_type=None)
                box = sorted(m.get("name", "") for m in d.get("models", []) if m.get("name"))
            except Exception:
                pass
        if b.get("ollama_model") and b["ollama_model"] not in box:
            box.insert(0, b["ollama_model"])
        out = {"ollama": box,
               "mistral": list(self._MISTRAL_REPLAY_MODELLE)
                          if (b.get("mistral_api_key") or "").strip() else [],
               "ollama_cloud": [b.get("ollama_cloud_model") or "beam"]
                               if (b.get("ollama_cloud_api_key") or "").strip() else [],
               "gemini": [b.get("gemini_model") or "gemini-flash-lite-latest"]
                         if (b.get("gemini_api_key") or "").strip() else [],
               "grok": [b.get("grok_model") or self._KETTE_STD["grok"]]
                       if (b.get("grok_api_key") or "").strip() else [],
               "openrouter": [b.get("openrouter_model") or self._KETTE_STD["openrouter"],
                              "google/gemma-4-26b-a4b-it:free", "nvidia/nemotron-3.5-super-vl:free",
                              "nvidia/nemotron-3.5-lightning:free"]
                             if (b.get("openrouter_api_key") or "").strip() else [],
               "openai": [b.get("openai_model") or self._KETTE_STD["openai"]]
                         if (b.get("openai_api_key") or "").strip() else []}
        self._spiel_modelle_cache = (time.time(), out)
        return out

    @property
    def _spiel_zust(self) -> dict:
        z = getattr(self, "_spiel_z", None)
        if z is None:
            z = self._spiel_z = {"laeuft": False, "stopp": False, "thema": "", "wechsel": 0,
                                 "naechster": 0.0, "verlauf": [], "themen_zuletzt": []}
        return z

    @staticmethod
    def _spiel_im_fenster(c: dict, jetzt: datetime | None = None) -> bool:
        jetzt = jetzt or datetime.now()
        def minuten(s, vor):
            try:
                h, m = (int(x) for x in str(s).split(":")[:2])
                return h * 60 + m
            except ValueError:
                return vor
        a, b = minuten(c.get("von"), 0), minuten(c.get("bis"), 24 * 60)
        n = jetzt.hour * 60 + jetzt.minute
        return a <= n < b if a <= b else (n >= a or n < b)

    def _spiel_mensch_aktiv(self, c: dict) -> bool:
        grenze = time.time() - float(c.get("ruhe_nach_mensch_s") or 0)
        return any(t > grenze and not w.endswith(" (du)")
                   for t, w, _x in self._room_hist.get(c["raum"], []))

    def _spiel_einwurf(self, room_name: str, callsign: str, text: str, ts: float, low: str) -> bool:
        """Menschlicher Spruch waehrend eines Spielwiesen-Gespraechs: merken,
        die Spielwiese antwortet. True = normale Antwortlogik ueberspringen.
        Sprach-Steuerbefehle ("Robert aus") gehen weiter den normalen Weg."""
        z = self._spiel_zust
        c = self._spiel_cfg()
        if z["laeuft"]:
            if room_name != z.get("raum_aktiv"):
                return False
        elif z.get("endlos_aktiv"):
            if room_name != c["raum"]:
                return False
        elif room_name != c["raum"] and room_name not in (c.get("funk_raeume") or []):
            return False
        bot = self._bot_cfg()
        if self._bot_command(bot, bot.get("name") or "Robert", low):
            return False
        if not z["laeuft"] and not z.get("endlos_aktiv"):
            # Gespraech per Funk anstossen (10.11.): "Robert, Susi, unterhaltet
            # euch mal ueber das Wetter" -- startet wie der Knopf im Reiter.
            thema = self._spiel_auftrag(low, text, nur_namen=room_name != c["raum"])
            if thema is None:
                return False
            wer = (callsign or "").strip() or "Funker"
            log.info("[%s] Spielwiese: Gespräch per Funk angestoßen von %s, Thema: %s",
                     room_name, wer, thema or "(automatisch)")
            self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                                  detail="Spielwiese per Funk gestartet", final=True)
            asyncio.create_task(self._spiel_starten(thema or None, auftrag_von=wer, raum=room_name))
            return True
        gerufen = None
        for bid, name in self._spiel_namen():
            if re.search(r"\b" + re.escape(name.lower()) + r"\b", low):
                gerufen = bid
                break
        z["einwurf"] = (ts, (callsign or "").strip() or "Funker", text, gerufen,
                        self._spiel_suchauftrag(text))
        log.info("[%s] Spielwiese: Einwurf von %s aufgenommen", room_name, callsign or "?")
        self.debug_trace_step(room_name, ts, "Bot-Trigger", "ok",
                              detail="Einwurf in die Spielwiese -- wird dort beantwortet", final=True)
        return True

    _SPIEL_AUFTRAG_RE = re.compile(
        r"\b(unterhaltet|redet|quatscht|plaudert|sprecht|erzählt|diskutiert|schnackt|labert"
        r"|unterhalten|quatschen|plaudern|schnacken)\b")
    _SPIEL_THEMA_RE = re.compile(r"\b(?:über|von|zum thema)\s+(.{3,120})", re.IGNORECASE)

    def _spiel_auftrag(self, low: str, text: str, nur_namen: bool = False) -> str | None:
        """None = kein Auftrag; "" = Auftrag ohne Thema; sonst das Thema.
        Verlangt die Mehrzahl-Aufforderung UND einen Bezug auf beide
        ("euch", "ihr beiden" oder beide Namen) -- "er redet viel" zaehlt nicht."""
        if not self._SPIEL_AUFTRAG_RE.search(low):
            return None
        namen = [n.lower() for _b, n in self._spiel_namen()]
        beide = len(namen) >= 2 and all(re.search(r"\b" + re.escape(n) + r"\b", low) for n in namen)
        # In echten Funkraeumen (nur_namen) muessen beide beim Namen genannt
        # sein -- "erzaehlt mal, wie war's bei euch?" gilt dort Menschen.
        if not (beide or (not nur_namen
                          and re.search(r"\b(euch|ihr beiden|ihr zwei|ihr beide)\b", low))):
            return None
        m = self._SPIEL_THEMA_RE.search(text)
        if not m:
            return ""
        thema = re.sub(r"^(mal|doch|bitte|einfach)\s+", "", m.group(1).strip(), flags=re.IGNORECASE)
        thema = re.sub(r"\s+(unterhalten|reden|quatschen|plaudern|sprechen|erzählen)\b.*$", "",
                       thema, flags=re.IGNORECASE)
        thema = re.sub(r",?\s+(ja|oder|bitte|mal)\s*[?!.]*$", "", thema.strip(), flags=re.IGNORECASE)
        return thema.strip(" .,!?;:\"'„“")

    def _spiel_namen(self) -> list[tuple[str, str]]:
        """[(bot_id, name)] der ersten beiden KI-Funker."""
        out = []
        for bid in self._bot_ids()[:2]:
            b = self.cfg.get("voice", {}).get("bot", {}) if not bid else self._bot_weitere_cfg(bid)
            out.append((bid, (b or {}).get("name") or ("Robert" if not bid else bid)))
        return out

    _SPIEL_FUELL = {"der", "die", "das", "den", "dem", "des", "ein", "eine", "einen", "einem",
                    "und", "oder", "in", "im", "bei", "zu", "zum", "zur", "von", "vom", "mit",
                    "für", "auf", "an", "am", "aus", "über", "nach", "ist", "sind", "wird",
                    "es", "sie", "er", "wir", "ihr", "uns", "neue", "neuen", "viele", "mehr"}

    @classmethod
    def _spiel_woerter(cls, t: str) -> set[str]:
        """Inhaltswoerter, grob auf den Stamm gekuerzt (Studie/Studien)."""
        return {w[:6] for w in re.findall(r"[a-zäöüß0-9]+", t.lower())
                if len(w) > 2 and w not in cls._SPIEL_FUELL}

    def _spiel_aehnlich(self, thema: str, zuletzt: list[str]) -> bool:
        a = self._spiel_woerter(thema)
        if not a:
            return thema in zuletzt
        for alt in zuletzt:
            b = self._spiel_woerter(alt)
            gemeinsam = len(a & b)
            if b and (gemeinsam >= 2 or (gemeinsam and min(len(a), len(b)) <= 2)) and gemeinsam / min(len(a), len(b)) >= 0.4:
                return True
        return False

    def _spiel_info(self, thema: str) -> str:
        """Kurztext zu einer Schlagzeile (aus _spiel_thema gemerkt)."""
        return (getattr(self, "_spiel_infos", None) or {}).get(thema, "")

    async def _spiel_recherche(self, thema: str, c: dict) -> None:
        """Hintergrund zum Thema per Websuche holen (11.11.), wenn noch keiner
        da ist -- Schlagzeilen haben schon den tagesschau-Kurztext."""
        if not thema or not c.get("websuche") or self._spiel_info(thema):
            return
        bot = self._bot_cfg(raum=c["raum"])
        if not (bot.get("websearch") or {}).get("enabled"):
            return
        try:
            t0 = time.time()
            treffer = await self._bot_websearch(bot, thema[:200])
        except Exception as e:
            log.info("Spielwiese: Websuche zu %r fehlgeschlagen: %s", thema, e)
            return
        if treffer:
            infos = self.__dict__.setdefault("_spiel_infos", {})
            infos[thema] = self._kuerzen(re.sub(r"\s+", " ", treffer), 600)
            while len(infos) > 60:
                infos.pop(next(iter(infos)))
            log.info("Spielwiese: Websuche zu %r in %.1fs", thema, time.time() - t0)

    def _spiel_suchauftrag(self, text: str) -> str:
        """'such mal nach X' in einem Einwurf -> Suchbegriff, sonst ""."""
        m = self._BOT_SEARCH_RE.search(text)
        if m:
            q = (m.group(1) or m.group(2) or m.group(3) or "").strip(" .,!?;:\"'")
            if len(q) >= 3:
                return q[:200]
        return ""

    def _spiel_festgefahren(self, zeilen: list[str]) -> bool:
        """Die letzten beiden Saetze bestaetigen sich nur noch gegenseitig."""
        if len(zeilen) < 2:
            return False
        return all(self._SPIEL_FLOSKEL_RE.search(z or "") for z in zeilen[-2:])

    _WIKI_PERSON_RE = re.compile(r"\*\s*(?:\d|um\b|vor\b|nach\b)|\(geb\.|†|Familienname|Vorname")

    async def _spiel_wikipedia(self, zuletzt: list[str]) -> str:
        """Thema aus einem Wikipedia-Zufallsartikel (11.11.): 10 Zufallsartikel
        holen, Begriffsklaerungen, Listen, Personen und Stubs aussortieren,
        den mit der laengsten Einleitung nehmen. Einleitung = Hintergrund."""
        url = ("https://de.wikipedia.org/w/api.php?action=query&format=json&formatversion=2"
               "&generator=random&grnnamespace=0&grnlimit=10&prop=extracts|pageprops"
               "&ppprop=disambiguation&exintro=1&explaintext=1&exsentences=5")
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                async with sess.get(url, headers={"User-Agent": "FRN-Spielwiese/1.0 (https://github.com/Joerglp/FRN-WEB)"}) as resp:
                    daten = await resp.json(content_type=None)
        except Exception as e:
            log.info("Spielwiese: Wikipedia-Zufallsartikel fehlgeschlagen: %s", e)
            return ""
        beste = None
        for seite in (daten.get("query") or {}).get("pages") or []:
            titel = (seite.get("title") or "").strip()
            text = re.sub(r"\s+", " ", seite.get("extract") or "").strip()
            if (not titel or "pageprops" in seite or len(text) < 250
                    or titel.startswith("Liste ") or self._WIKI_PERSON_RE.search(text[:200])
                    or self._spiel_aehnlich(titel, zuletzt)):
                continue
            if beste is None or len(text) > len(beste[1]):
                beste = (titel, text)
        if not beste:
            return ""
        infos = self.__dict__.setdefault("_spiel_infos", {})
        infos[beste[0]] = self._kuerzen(beste[1], 600)
        while len(infos) > 60:
            infos.pop(next(iter(infos)))
        log.info("Spielwiese: Wikipedia-Zufallsthema %r", beste[0])
        return beste[0]

    async def _spiel_thema(self, c: dict) -> str:
        zuletzt = self._spiel_zust["themen_zuletzt"]
        eigene = [t.strip() for t in c.get("themen") or [] if str(t).strip()]
        pool = [t for t in eigene if not self._spiel_aehnlich(t, zuletzt)]
        if c.get("nachrichten") and random.random() < 0.4:
            meldungen = [(t, x) for t, x in await self._tagesschau_meldungen()
                         if not self._spiel_aehnlich(t, zuletzt)]
            if meldungen:
                infos = self.__dict__.setdefault("_spiel_infos", {})
                for t, x in meldungen:
                    if x:
                        infos[t] = self._kuerzen(x, 400)
                while len(infos) > 60:
                    infos.pop(next(iter(infos)))
                pool = [t for t, _x in meldungen]
        if not pool and c.get("wikipedia") and random.random() < 0.5:
            wiki = await self._spiel_wikipedia(zuletzt)
            if wiki:
                pool = [wiki]
        if not pool and random.random() < 0.5:
            return ""                      # frei: das Modell sucht sich selbst eins aus
        thema = random.choice(pool) if pool else ""
        if thema:
            zuletzt.append(thema)
            del zuletzt[:-40]
        return thema

    def _spiel_zusatz(self, i: int, n: int, andere: str, von: str, raum: str, thema: str,
                      eigen: bool = True, wechsel: bool = False, ruf: bool = False,
                      enden: bool = False, plan: str = "", enden_ab: int = 8) -> str:
        if ruf and i == 0:
            return self._SPIEL_RUF.format(andere=andere, raum=raum)
        if ruf and i == 1:
            return self._SPIEL_RUF_ANTWORT.format(von=von, raum=raum)
        if i == n - 2:
            return self._SPIEL_ABSCHIED.format(von=von)
        if i == n - 1:
            return self._SPIEL_ABSCHIED_ANTWORT.format(von=von)
        k = 2 if ruf else 0
        info = self._spiel_info(thema) if thema else ""
        # Hintergrund nur beim Aufbringen des Themas (12.11.): sonst hielt das
        # Modell ihn in jedem Wechsel fuer neu und fragte nochmal danach.
        hg = self._SPIEL_HINTERGRUND.format(info=info) if info and (i == k or wechsel) else ""
        if i == k and plan:
            return self._SPIEL_PLAN.format(
                vorspann=(f"{von} hat sich eben gemeldet. " if ruf
                          else f"Du wohnst mit {andere} im selben Haus. "),
                plan=plan, andere=andere)
        if i == k:
            t = f" über: {thema}" if thema else " über ein Alltagsthema deiner Wahl"
            vorlage = (self._SPIEL_START_NACH_RUF if ruf
                       else self._SPIEL_START if eigen else self._SPIEL_START_FUNK)
            return vorlage.format(andere=andere, von=von, raum=raum, thema=t) + hg
        if wechsel:
            t = f": {thema}" if thema else ", etwa etwas aus deinem Alltag oder deiner Woche"
            z = self._SPIEL_WECHSEL.format(von=von, thema=t) + hg
        else:
            z = self._SPIEL_WEITER.format(von=von, thema=f" über: {thema}" if thema else "") + hg
            if enden:
                # Ab ein paar Wechseln nach dem ersten Angebot oefter ein klarer Schluss
                # (mit Zufall, damit die Laenge schwankt); der weiche Hinweis allein
                # wurde nie genommen (15.11.: alle Gespraeche bis zur Obergrenze).
                if i >= enden_ab + 4 and random.random() < 0.4:
                    return self._SPIEL_ENDEN_STARK.format(von=von)
                z += self._SPIEL_ENDEN.format(von=von)
        return z

    async def _spiel_gespraech(self, thema: str | None = None, auftrag_von: str = "",
                               raum: str | None = None) -> str:
        """Ein Gespraech live im Spielwiesen-Raum (oder, per Funk angestossen,
        in einem freigegebenen echten Raum). Rueckgabe: wie es endete."""
        c = self._spiel_cfg()
        raum = raum or c["raum"]
        eigen = raum == c["raum"]
        z = self._spiel_zust
        room = next((r for r in self.rooms.values() if r.name == raum), None)
        namen = self._spiel_namen()
        if room is None:
            return f"Raum {raum} fehlt"
        if len(namen) < 2:
            return "es gibt nur einen KI-Funker"
        if z["laeuft"]:
            return "läuft schon"
        # Einwurf aus der Endlos-Pause (letzte 30 s, noch nicht beantwortet)
        # bleibt stehen und wird gleich im ersten Wechsel aufgegriffen.
        z.update(laeuft=True, stopp=False, wechsel=0, beginn=time.time(), raum_aktiv=raum,
                 einwurf_erledigt=max(z.get("einwurf_erledigt", 0.0), time.time() - 30),
                 einwurf_dran=False, einwuerfe=0)
        # Per Funk angestossen: den Auftrag selbst (kurz davor) mitnehmen
        self._spiel_hist_ab[raum] = z["beginn"] - (60.0 if auftrag_von else 0.0)
        ende = "fertig"
        dbg = None
        try:
            if thema is None:
                thema = await self._spiel_thema(c)
            z["thema"] = thema
            await self._spiel_recherche(thema, c)
            lo, hi = sorted((int(c.get("wechsel_min") or 4), int(c.get("wechsel_max") or 8)))
            n = max(2, hi)            # Obergrenze; das Modell darf ab lo selbst enden (13.11.)
            if not eigen:
                n = max(2, min(10, int(c.get("funk_wechsel") or 4)))
            ruf = eigen and not auftrag_von          # Anruf vorweg nur im eigenen Raum
            k0 = 2 if ruf else 0
            n += k0 + 2                              # Anruf+Antwort und Abschied+Gegengruss kommen dazu
            ab_ab = k0 + max(2, lo)                  # ab hier darf das Modell das Ende waehlen
            erster = random.randrange(2)
            nach = int(c.get("themenwechsel_nach") or 0)
            seit_thema = -2 if ruf else 0     # Wechsel auf dem aktuellen Thema
            gesagt: list[str] = []
            themen_folge = [thema or "(frei)"]
            log.info("[%s] Spielwiese: Gespräch beginnt, %d Wechsel, Thema: %s, KI: %s",
                     raum, n, thema or "(frei)", self._spiel_ki_text(c))
            dbg = {"raum": raum, "beginn": z["beginn"], "ende_ts": None, "thema": thema or "(frei)",
                   "themen": [thema or "(frei)"], "ki": self._spiel_ki_text(c), "n_max": n,
                   "lo": lo, "hi": hi, "ab_ab": ab_ab, "nach": nach, "ruf": ruf,
                   "auftrag_von": auftrag_von or "", "ende": "", "turns": []}
            self._spiel_dbg.appendleft(dbg)
            plan = self._plan_wahl(self._gruppe_von(raum)) if eigen else ""
            if plan:
                dbg["plan"] = plan
                log.info("[%s] Spielwiese: Plan wird aufgegriffen: %s", raum, plan)
            i = -1
            while i + 1 < n:                   # n waechst bei Einwuerfen mit
                i += 1
                if z["stopp"]:
                    ende = "gestoppt"; break
                # Einwurf eines Menschen (10.11.): kein Abbruch mehr -- der
                # naechste (oder der gerufene) Bot geht darauf ein, danach
                # reden beide mit dem neuen Aufhaenger weiter.
                einwurf = z.get("einwurf")
                if einwurf and einwurf[0] > z.get("einwurf_erledigt", 0.0):
                    z["einwurf_erledigt"] = einwurf[0]
                    z["einwuerfe"] = z.get("einwuerfe", 0) + 1
                    if einwurf[3] is not None:      # beim Namen gerufen
                        erster = (next((k for k, (b, _n) in enumerate(namen) if b == einwurf[3]),
                                       (erster + i) % 2) - i) % 2
                    n = min(max(n, i + (4 if eigen else 2)), i + 6, 40)
                bid, name = namen[(erster + i) % 2]
                _bid2, andere = namen[(erster + i + 1) % 2]
                t_turn, retry, art, zusatz = time.time(), False, "", ""
                vorher = max((t1 for _t0, t1, _x in self._bot_own_tx.get(raum, [])), default=0.0)
                tok_b, tok_r = self._bot_im(bid), self._raum_setzen(raum)
                try:
                    bot = self._spiel_ki(self._bot_cfg(), c)
                    if not bot.get("enabled"):
                        ende = f"{name} ist aus"; break
                    themenwechsel = (i > 0 and nach > 0 and i < n - 4 and seit_thema >= 2
                                     and (seit_thema >= nach + 6 or self._spiel_festgefahren(gesagt)))
                    if themenwechsel:
                        thema = await self._spiel_thema(c)
                        await self._spiel_recherche(thema, c)
                        z["thema"] = thema or "frei gewählt"
                        themen_folge.append(thema or "(frei)")
                        seit_thema = 0
                        log.info("[%s] Spielwiese: Themenwechsel → %s", raum, thema or "(frei)")
                    zusatz = self._spiel_zusatz(i, n, andere, andere, raum, thema, eigen,
                                                wechsel=themenwechsel, ruf=ruf,
                                                enden=eigen and i >= ab_ab, plan=plan, enden_ab=ab_ab)
                    art = ("Anruf" if ruf and i == 0 else "Antwort auf Anruf" if ruf and i == 1
                           else "Abschied" if i == n - 2 else "Gegengruß" if i == n - 1
                           else "Start mit Plan" if i == k0 and plan else "Start" if i == k0 else "Themenwechsel" if themenwechsel
                           else "Weiter (Ende frei)" if eigen and i >= ab_ab else "Weiter")
                    if themenwechsel:
                        dbg["themen"].append(thema or "(frei)")
                    if i == 0 and auftrag_von:
                        zusatz = (f"{auftrag_von} hat euch eben über Funk gebeten, euch zu unterhalten. "
                                  + zusatz)
                    # Nur EIN Wechsel geht auf den Einwurf ein -- danach wieder
                    # normal weiter (sonst klebte er am ganzen Rest, 12.11.)
                    if (einwurf and z["einwurf_erledigt"] == einwurf[0]
                            and z.get("einwurf_beantwortet") != einwurf[0]):
                        z["einwurf_beantwortet"] = einwurf[0]
                        z["einwurf_dran"] = True
                        zusatz = self._SPIEL_EINWURF.format(wer=einwurf[1])
                        art = f"Einwurf von {einwurf[1]}"
                    such = ""
                    if einwurf and z.get("einwurf_dran") and len(einwurf) > 4:
                        such = einwurf[4]
                    await self._bot_reply(room, raum, bot, search_query=such,
                                          nachlegen=True, zusatz=zusatz)
                    # Stumm geblieben (GPU-Box ausgelastet, leere Antwort)? Einmal
                    # nochmal versuchen, bevor das Gespraech abbricht (14.11.)
                    if max((t1 for _t0, t1, _x in self._bot_own_tx.get(raum, [])), default=0.0) <= vorher:
                        log.info("[%s] Spielwiese: %s hat nichts gesagt -- zweiter Versuch", raum, name)
                        await asyncio.sleep(4)
                        retry = True
                        if not z["stopp"]:
                            await self._bot_reply(room, raum, bot, search_query=such,
                                                  nachlegen=True, zusatz=zusatz)
                finally:
                    _BOT_RAUM.reset(tok_r)
                    _BOT_KONTEXT.reset(tok_b)
                nachher = max((t1 for _t0, t1, _x in self._bot_own_tx.get(raum, [])), default=0.0)
                turn = {"i": i, "sprecher": name, "art": art, "zusatz": (zusatz or "")[:700],
                        "text": "", "dauer_s": round(time.time() - t_turn, 1), "retry": retry,
                        "stumm": nachher <= vorher, "n": n, "thema": thema or "(frei)"}
                dbg["turns"].append(turn)
                if nachher <= vorher:
                    # Immer noch stumm: der andere verabschiedet sich, statt dass
                    # das Gespraech mitten in der Frage abreisst (14.11.)
                    if eigen and gesagt and not z["stopp"]:
                        bid2, name2 = namen[(erster + i + 1) % 2]
                        tok_b, tok_r = self._bot_im(bid2), self._raum_setzen(raum)
                        try:
                            await self._bot_reply(room, raum, self._spiel_ki(self._bot_cfg(), c),
                                                  nachlegen=True,
                                                  zusatz=self._SPIEL_ABSCHIED.format(von=name))
                        except Exception as e:
                            log.info("[%s] Spielwiese: Abschied nach Stille fehlgeschlagen: %s", raum, e)
                        finally:
                            _BOT_RAUM.reset(tok_r)
                            _BOT_KONTEXT.reset(tok_b)
                    ende = f"{name} hat nichts gesagt"; break
                gesagt.append(next((x for _t0, t1, x in self._bot_own_tx.get(raum, [])
                                    if t1 == nachher), ""))
                turn["text"] = gesagt[-1]
                seit_thema += 1
                # Hat sich einer erkennbar verabschiedet, ist der Gegengruss dran
                if (eigen and k0 <= i < n - 2 and i >= k0 + 2 and gesagt[-1]
                        and self._SPIEL_ABSCHIED_RE.search(gesagt[-1])):
                    n = i + 2
                    turn["abschied_erkannt"] = True
                    turn["n"] = n
                z["wechsel"] = i + 1
                z["einwurf_dran"] = False
                # Warten, solange jemand sendet; ein Einwurf braucht danach
                # noch ein paar Sekunden bis zum Transkript.
                await asyncio.sleep(random.uniform(2.0, 5.0))
                # Nur Empfang NACH dem eigenen Sendeende zaehlt (das Echo der
                # eigenen Sendung beginnt davor).
                def fremd_rx():
                    return self._rx_zuletzt.get(raum, 0.0) > nachher + 0.5
                bis = time.time() + 25
                while (time.time() < bis and fremd_rx()
                       and time.time() - self._rx_letztes(raum, time.time(), raum) < 1.5):
                    await asyncio.sleep(0.5)
                if fremd_rx() and not z["stopp"]:
                    t_warte = time.time() + 10
                    alt = z.get("einwurf")
                    while time.time() < t_warte and z.get("einwurf") is alt:
                        await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            ende = "abgebrochen"
            raise
        except Exception as e:
            log.warning("[%s] Spielwiese: Fehler %s", raum, e)
            ende = f"Fehler: {e}"
        finally:
            z["laeuft"] = False
            self._spiel_hist_ab.pop(raum, None)
            folge = locals().get("themen_folge") or [z.get("thema") or "(frei)"]
            z["verlauf"].append({"beginn": z.get("beginn"), "ende_ts": time.time(),
                                 "thema": " → ".join(folge), "raum": raum,
                                 "wechsel": z["wechsel"], "ende": ende
                                 + (f", {z['einwuerfe']} Einwurf/-würfe" if z.get("einwuerfe") else "")})
            del z["verlauf"][:-20]
            if dbg is not None:
                dbg["ende"] = ende
                dbg["ende_ts"] = time.time()
                dbg["einwuerfe"] = z.get("einwuerfe", 0)
                try:
                    with open(self._SPIEL_DBG_DATEI, "a", encoding="utf-8") as f:
                        f.write(json.dumps(dbg, ensure_ascii=False) + "\n")
                except Exception as e:
                    log.debug("spiel_debug schreiben: %s", e)
                if eigen and len(dbg["turns"]) >= 6:
                    asyncio.create_task(self._plaene_aus_spiel(raum, dbg))
            log.info("[%s] Spielwiese: Gespräch zu Ende nach %d Wechseln (%s)",
                     raum, z["wechsel"], ende)
        return ende

    async def _spiel_starten(self, thema: str | None = None, auftrag_von: str = "",
                             raum: str | None = None) -> str:
        """Ein Gespraech -- im Endlos-Modus danach immer wieder ein neues Thema.
        Endet bei Stopp, Schalter aus, ausgeschaltetem Bot oder drei Runden
        hintereinander ohne einen einzigen Satz (Modell-/Box-Fehler)."""
        z = self._spiel_zust
        if z["laeuft"] or z.get("endlos_aktiv"):
            return "läuft schon"
        z["endlos_stopp"] = False
        leer = 0
        try:
            while True:
                ende = await self._spiel_gespraech(thema, auftrag_von, raum)
                thema, auftrag_von = None, ""
                c = self._spiel_cfg()
                if raum and raum != c["raum"]:
                    return ende            # echte Funkraeume nie endlos
                if not c.get("endlos") or z.get("endlos_stopp") or z["stopp"]:
                    return ende
                if not (ende == "fertig" or ende.endswith("hat nichts gesagt")):
                    return ende           # aus, Fehler, Raum fehlt ...
                leer = leer + 1 if z["wechsel"] == 0 else 0
                if leer >= 3:
                    log.info("[%s] Spielwiese endlos: dreimal kein Satz -- Schluss", c["raum"])
                    return "endlos beendet: dreimal kein Satz"
                z["endlos_aktiv"] = True
                bis = time.time() + random.uniform(10.0, 25.0) * (1 + leer)
                while time.time() < bis and not z.get("endlos_stopp"):
                    await asyncio.sleep(0.5)
                z["endlos_aktiv"] = False
                if z.get("endlos_stopp"):
                    return "gestoppt"
                log.info("[%s] Spielwiese endlos: neues Thema", c["raum"])
        finally:
            z["endlos_aktiv"] = False

    def _spiel_naechster_planen(self, c: dict) -> None:
        lo, hi = sorted((float(c.get("pause_min") or 45), float(c.get("pause_max") or 90)))
        self._spiel_zust["naechster"] = time.time() + random.uniform(lo, hi) * 60

    async def _spiel_loop(self):
        await asyncio.sleep(60)
        while True:
            try:
                c = self._spiel_cfg()
                z = self._spiel_zust
                if not c.get("enabled"):
                    z["naechster"] = 0.0
                elif not z["naechster"]:
                    self._spiel_naechster_planen(c)
                elif (time.time() >= z["naechster"] and not z["laeuft"]
                      and self._spiel_im_fenster(c)):
                    if self._spiel_mensch_aktiv(c) or c["raum"] in self._bot_busy:
                        z["naechster"] = time.time() + 300   # spaeter nochmal
                    else:
                        await self._spiel_starten()
                        self._spiel_naechster_planen(c)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Spielwiese-Schleife")
            await asyncio.sleep(30)

    async def handle_admin_spielwiese(self, request):
        """GET: Einstellungen + Zustand. POST: Einstellungen speichern."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            alt = self._spiel_cfg()
            neu = {}
            try:
                neu["enabled"] = bool(body.get("enabled"))
                neu["raum"] = str(body.get("raum") or alt["raum"]).strip()
                for k, lo, hi in (("pause_min", 5, 1440), ("pause_max", 5, 1440),
                                  ("wechsel_min", 2, 20), ("wechsel_max", 2, 20),
                                  ("ruhe_nach_mensch_s", 0, 7200)):
                    neu[k] = max(lo, min(hi, int(float(body.get(k, alt[k])))))
                for k in ("von", "bis"):
                    v = str(body.get(k, alt[k])).strip()
                    if not re.fullmatch(r"\d{1,2}:\d{2}", v):
                        raise ValueError(f"{k}: Uhrzeit als HH:MM")
                    neu[k] = v
                neu["themen"] = [str(t).strip()[:200] for t in body.get("themen") or []
                                 if str(t).strip()][:200]
                neu["nachrichten"] = bool(body.get("nachrichten"))
                neu["endlos"] = bool(body.get("endlos"))
                neu["funk_raeume"] = [str(r).strip() for r in body.get("funk_raeume", alt["funk_raeume"]) or []
                                      if str(r).strip()]
                neu["funk_wechsel"] = max(2, min(10, int(float(body.get("funk_wechsel", alt["funk_wechsel"])))))
                neu["websuche"] = bool(body.get("websuche", alt["websuche"]))
                neu["wikipedia"] = bool(body.get("wikipedia", alt["wikipedia"]))
                neu["themenwechsel_nach"] = max(0, min(20, int(float(body.get("themenwechsel_nach",
                                                                              alt["themenwechsel_nach"])))))
                an = str(body.get("anbieter", alt["anbieter"]) or "").strip().lower()
                if an and an not in self._SPIEL_MODELL_FELD:
                    raise ValueError(f"unbekannter Anbieter {an}")
                neu["anbieter"] = an
                neu["modell"] = str(body.get("modell", alt["modell"]) or "").strip()[:80] if an else ""
            except (ValueError, TypeError) as e:
                return web.json_response({"error": str(e)}, status=400)
            namen_r = {r.name for r in self.rooms.values()}
            for rn in [neu["raum"]] + neu["funk_raeume"]:
                if rn not in namen_r:
                    return web.json_response({"error": f"Raum {rn} gibt es nicht"}, status=400)
            neu["funk_raeume"] = [r for r in neu["funk_raeume"] if r != neu["raum"]]
            def aendern(disk):
                disk.setdefault("voice", {})["spielwiese"] = neu
            try:
                self._cfg_auf_platte(aendern)
            except Exception as e:
                log.warning("Spielwiese nicht gespeichert: %s", e)
                return web.json_response({"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            self.cfg.setdefault("voice", {})["spielwiese"] = neu
            if neu["enabled"] and not alt.get("enabled"):
                self._spiel_naechster_planen(neu)
            log.info("Admin: Spielwiese gespeichert (%s, KI: %s)", "an" if neu["enabled"] else "aus",
                     self._spiel_ki_text(neu))
        c = self._spiel_cfg()
        z = self._spiel_zust
        zeilen = [{"t": t, "wer": w[:-5] if w.endswith(" (du)") else w, "text": x,
                   "bot": w.endswith(" (du)")}
                  for t, w, x in self._room_hist.get(c["raum"], [])[-40:]]
        return web.json_response({
            "cfg": c, "raeume": [r.name for r in self.rooms.values()],
            "laeuft": z["laeuft"], "thema": z["thema"], "wechsel": z["wechsel"],
            "endlos_pause": bool(z.get("endlos_aktiv")),
            "raum_aktiv": z.get("raum_aktiv") if z["laeuft"] else "",
            "naechster": z["naechster"] if c.get("enabled") else 0,
            "im_fenster": self._spiel_im_fenster(c),
            "verlauf": list(reversed(z["verlauf"])), "zeilen": zeilen,
            "namen": [n for _b, n in self._spiel_namen()],
            "ki": self._spiel_ki_text(c),
            "ki_standard": self._spiel_ki_text({}),
            **({"modelle": await self._spiel_modelle()}
               if request.rel_url.query.get("modelle") else {})})

    async def handle_admin_spielwiese_start(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        if self._spiel_zust["laeuft"] or self._spiel_zust.get("endlos_aktiv"):
            return web.json_response({"error": "Es läuft schon ein Gespräch"}, status=409)
        thema = str(body.get("thema") or "").strip() or None
        asyncio.create_task(self._spiel_starten(thema))
        return web.json_response({"ok": True})

    async def handle_admin_spielwiese_stopp(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        self._spiel_zust["stopp"] = True
        self._spiel_zust["endlos_stopp"] = True
        return web.json_response({"ok": True})

    async def handle_admin_spielwiese_trocken(self, request):
        """POST {verlauf: [{bot, wer, text}], thema, n} → naechster Satz, sendet NICHTS."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
            verlauf = [v for v in body.get("verlauf") or [] if isinstance(v, dict)][-30:]
            n = max(2, min(20, int(body.get("n") or 6)))
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        c = self._spiel_cfg()
        # Trockentest darf ein anderes Modell ausprobieren, ohne es zu speichern
        for k in ("anbieter", "modell"):
            if isinstance(body.get(k), str):
                c[k] = body[k].strip()[:80]
        namen = self._spiel_namen()
        if len(namen) < 2:
            return web.json_response({"error": "es gibt nur einen KI-Funker"}, status=400)
        thema = body.get("thema")
        if thema is None and not verlauf:
            thema = await self._spiel_thema(c)
        thema = str(thema or "")
        i = len(verlauf)
        if i == 0:
            erster = random.randrange(2)
        else:
            erster = next((k for k, (b, _n) in enumerate(namen) if b == verlauf[0].get("bot")), 0)
        bid, name = namen[(erster + i) % 2]
        andere = namen[(erster + i + 1) % 2][1]
        t = time.time() - 20 * len(verlauf)
        hist = [(t + 20 * k, f"{v.get('wer')} (du)", str(v.get("text") or "")) if v.get("bot") == bid
                else (t + 20 * k, str(v.get("wer") or ""), str(v.get("text") or ""))
                for k, v in enumerate(verlauf)]
        # Fremde Bot-Zeilen ohne "(du)": der Prompt zeigt sie als "Susi: ..."
        tok_b, tok_r = self._bot_im(bid), self._raum_setzen(c["raum"])
        try:
            bot = self._spiel_ki(self._bot_cfg(), c)
            # Themenwechsel wie live (11.11.): die Seite zaehlt seit_thema mit
            try:
                seit = int(body.get("seit_thema") or 0)
            except (TypeError, ValueError):
                seit = 0
            nach = int(c.get("themenwechsel_nach") or 0)
            gesagt = [str(v.get("text") or "") for v in verlauf]
            themenwechsel = (i > 0 and nach > 0 and i < n - 2 and seit >= 2
                             and (seit >= nach or self._spiel_festgefahren(gesagt)))
            if themenwechsel:
                thema = await self._spiel_thema(c)
            await self._spiel_recherche(thema, c)
            zusatz = self._spiel_zusatz(i, n, andere, andere, c["raum"], thema,
                                        wechsel=themenwechsel)
            t0 = time.time()
            answer, raw = await self._bot_ollama(bot, hist, with_raw=True, zusatz=zusatz)
            answer, stimmung = self._emotion_abtrennen(answer or "", bot)
        finally:
            _BOT_RAUM.reset(tok_r)
            _BOT_KONTEXT.reset(tok_b)
        return web.json_response({"bot": bid, "name": name, "thema": thema,
                                  "answer": answer.strip() or "SKIP",
                                  "would_reply": bool(answer.strip()), "stimmung": stimmung,
                                  "zusatz": zusatz, "seconds": round(time.time() - t0, 1),
                                  "letzter": i == n - 1, "ki": self._spiel_ki_text(c),
                                  "themenwechsel": themenwechsel})

    # Zwiegespraech-Trockentest (25.10.): Robert und Susi abwechselnd im Chat,
    # sendet NICHTS. Die Seite ruft je Wechsel einen Schritt ab und haelt den
    # Verlauf selbst -- so beendet der Not-Halt dort sofort alles.
    _ZWIE_ZUSATZ = ("{von} hat dich eben angesprochen. Antworte, wenn du etwas "
                    "Eigenes dazu hast; sonst antworte mit SKIP.")

    async def handle_admin_bot_zwiegespraech(self, request):
        """POST {verlauf: [{wer, text, bot?}], bot?} → nächster Wechsel.
        bot fehlt: wer im ersten Spruch gerufen wird, danach der jeweils andere."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
            verlauf = [z for z in body.get("verlauf") or [] if isinstance(z, dict)][-30:]
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        if not verlauf or not str(verlauf[0].get("text") or "").strip():
            return web.json_response({"error": "kein Text"}, status=400)
        ids = self._bot_ids()
        bid = body.get("bot")
        if bid not in ids:
            letzter = next((z.get("bot") for z in reversed(verlauf) if z.get("bot") in ids), None)
            if letzter is None:
                bid = self._bot_waehlen("", str(verlauf[0]["text"]).lower()) if len(ids) > 1 else ""
            else:
                bid = ids[(ids.index(letzter) + 1) % len(ids)]
        tok = self._bot_im(bid)
        try:
            bot = self._bot_cfg()
            bot, _an, fehl = self._test_modell(bot, body)
            if fehl:
                return web.json_response({"error": fehl}, status=400)
            name = bot.get("name") or "Robert"
            t = time.time() - 15 * len(verlauf)
            hist = []
            for i, z in enumerate(verlauf):
                wer = str(z.get("wer") or "Testfunker")
                if z.get("bot") in ids:
                    wer += " (du)"
                hist.append((t + 15 * i, wer, str(z.get("text") or "")))
            von = str(verlauf[-1].get("wer") or "")
            zusatz = (self._ZWIE_ZUSATZ.format(von=von)
                      if len(verlauf) > 1 and verlauf[-1].get("bot") in ids else "")
            t0 = time.time()
            answer, raw = await self._bot_ollama(bot, hist, with_raw=True, zusatz=zusatz)
            answer, stimmung = self._emotion_abtrennen(answer or "", bot)
            answer = answer.strip()
        finally:
            _BOT_KONTEXT.reset(tok)
        return web.json_response({
            "bot": bid, "name": name, "answer": answer or "SKIP",
            "would_reply": bool(answer), "stimmung": stimmung, "raw": raw,
            "seconds": round(time.time() - t0, 1)})

    async def handle_admin_debug_replay(self, request):
        """Trockenlauf mit dem ECHTEN Gespraechsverlauf einer bereits im
        Debug-Panel aufgezeichneten Durchsage, aber wahlweise einem ANDEREN
        Modell -- fuers Modell-Vergleichstesten (sendet NICHT), siehe
        _bot_reply, das den Verlauf pro Spur ablegt (tr["hist"])."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        room  = (body.get("room") or "").strip()
        ts    = body.get("ts")
        model = (body.get("model") or "").strip()
        if not room or ts is None:
            return web.json_response({"error": "room/ts fehlt"}, status=400)
        tr = self._debug_trace_by_key.get((room, round(float(ts), 1)))
        if not tr or not tr.get("hist"):
            return web.json_response(
                {"error": "kein gespeicherter Verlauf zu dieser Spur (evtl. zu alt)"},
                status=404)
        bot = dict(self._bot_cfg())
        provider = (body.get("provider") or "").strip().lower()
        if provider in self._REPLAY_ANBIETER:
            bot["provider"] = provider
            bot.pop("kette", None)
        if model:
            bot[self._REPLAY_MODELL_FELD.get(bot.get("provider") or "ollama", "ollama_model")] = model
        t0 = time.time()
        answer, raw = await self._bot_ollama(
            bot, tr["hist"], with_raw=True,
            force_model=bool(model) and (bot.get("provider") or "ollama") == "ollama",
            jetzt_ts=float(tr.get("started") or ts))
        return web.json_response({
            "would_reply": bool(answer),
            "answer": answer or "SKIP",
            "raw": raw,
            "model": bot.get(self._REPLAY_MODELL_FELD.get(bot.get("provider") or "ollama", "ollama_model")),
            "seconds": round(time.time() - t0, 1)})

    async def handle_admin_speaker_id(self, request):
        """GET: Sprecher-ID-Einstellungen + Enrollment-Uebersicht;
        POST: enabled/threshold/server_url speichern."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            cfg = self.cfg.setdefault("voice", {}).setdefault("speaker_id", {})
            if "enabled" in body:
                cfg["enabled"] = bool(body["enabled"])
            if "threshold" in body:
                try:
                    cfg["threshold"] = self._begrenzt("speaker_id", "threshold", body["threshold"])
                except (TypeError, ValueError):
                    pass
            for key in ("short_threshold_2s", "short_threshold_4s"):
                if key in body:
                    try:
                        cfg[key] = self._begrenzt("speaker_id", key, body[key])
                    except (TypeError, ValueError):
                        pass
            if "min_margin" in body:
                try:
                    cfg["min_margin"] = self._begrenzt("speaker_id", "min_margin", body["min_margin"])
                except (TypeError, ValueError):
                    pass
            if "server_url" in body and isinstance(body["server_url"], str):
                cfg["server_url"] = body["server_url"].strip()
            try:
                if self.args.config:
                    cfg_path = Path(self.args.config)
                    disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                    disk.setdefault("voice", {}).setdefault("speaker_id", {}).update(cfg)
                    _cfg_atomar(cfg_path, disk)
            except Exception as e:
                log.warning("Speaker-ID-Einstellungen nicht gespeichert: %s", e)
                return web.json_response({"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
        cfg = self._speaker_id_cfg()
        enrollments = [{"name": name, "samples": len(samples)}
                       for name, samples in sorted(self._speaker_enrollments.items())]
        return web.json_response({
            "enabled": bool(cfg.get("enabled")),
            "threshold": float(cfg.get("threshold", 0.80)),
            "short_threshold_2s": float(cfg.get("short_threshold_2s", 0.90)),
            "short_threshold_4s": float(cfg.get("short_threshold_4s", 0.87)),
            "min_margin": float(cfg.get("min_margin", 0.01)),
            "server_url": cfg.get("server_url") or "http://127.0.0.1:9005/embed",
            "enrollments": enrollments,
            "_grenzen": self._GRENZEN,
        })

    async def handle_admin_speaker_enroll(self, request):
        """POST /api/admin/speaker-id/enroll — {name, audio} lernt ein neues
        Stimm-Beispiel an; audio = reiner WAV-Dateiname aus wav_dir (gleiche
        Dateien, die auch im Debug-Panel abspielbar sind)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        name  = (body.get("name") or "").strip()[:60]
        audio = Path((body.get("audio") or "").strip()).name
        if not name or not audio:
            return web.json_response({"error": "name/audio fehlt"}, status=400)
        wav_dir = Path(self.cfg.get("transcription", {}).get(
            "wav_dir", "/opt/FRN/recordings"))
        wav_path = wav_dir / audio
        if not wav_path.exists():
            return web.json_response({"error": "Aufnahme nicht mehr vorhanden"}, status=404)
        ok = await self._speaker_enroll(name, str(wav_path))
        if not ok:
            return web.json_response(
                {"error": "Speaker-ID-Server nicht erreichbar oder Fehler beim Embedding"},
                status=502)
        return web.json_response({
            "ok": True,
            "name": name,
            "samples": len(self._speaker_enrollments.get(name, [])),
            # Sofort-Pruefung der neuen Probe (siehe _speaker_enroll)
            "pruefung": self._speaker_letzte_pruefung,
        })

    async def handle_admin_speaker_delete(self, request):
        """DELETE /api/admin/speaker-id/enrollments/{name} — Person komplett
        entfernen (alle Beispiele)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        name = request.match_info.get("name", "")
        if name in self._speaker_enrollments:
            del self._speaker_enrollments[name]
            self._speaker_quellen.pop(name, None)   # sonst verrutschen Quellen bei Neu-Anlernen
            self._save_speaker_enrollments()
        return web.json_response({"ok": True})

    async def handle_admin_speaker_uebersicht(self, request):
        """GET /api/admin/speaker-id/uebersicht -- Guete der Stimmproben, siehe
        _sprecher_uebersicht."""
        _, err = await self._require_admin(request)
        if err:
            return err
        return web.json_response(self._sprecher_uebersicht())

    async def handle_admin_speaker_probe_delete(self, request):
        """DELETE /api/admin/speaker-id/enrollments/{name}/{index}?fp=... --
        eine einzelne Stimmprobe entfernen (grenzwertige Proben, 2026-09-29)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        name = request.match_info.get("name", "")
        try:
            idx = int(request.match_info.get("index", ""))
        except ValueError:
            return web.json_response({"error": "Index ungültig"}, status=400)
        proben = self._speaker_enrollments.get(name)
        if not proben or not 0 <= idx < len(proben):
            return web.json_response({"error": "Probe nicht gefunden"}, status=404)
        if request.rel_url.query.get("fp") != self._probe_fp(proben[idx]):
            return web.json_response({"error": "Liste hat sich geändert -- bitte neu laden"},
                                     status=409)
        quellen = self._speaker_quellen.setdefault(name, [])
        quellen += [""] * (len(proben) - len(quellen))
        del proben[idx]
        entfernt = quellen.pop(idx)
        if not proben:
            del self._speaker_enrollments[name]
            self._speaker_quellen.pop(name, None)
        self._save_speaker_enrollments()
        log.info("Speaker-ID: Probe %d von %s gelöscht (Quelle %s)", idx + 1, name, entfernt or "-")
        return web.json_response({"ok": True, "rest": len(proben)})

    async def handle_admin_archive_enroll(self, request):
        """POST /api/admin/archive/{id}/enroll — {name} lernt die Stimme aus
        einem ARCHIV-Eintrag an (im Unterschied zu handle_admin_speaker_enroll,
        das WAV-Dateien aus dem Debug-Panel/wav_dir nutzt). Archiv-Audio liegt
        als Opus vor (siehe frn_archive.wav_to_opus) -- wird hier temporär
        zurueck nach WAV konvertiert, weil der Speaker-ID-Server WAV erwartet."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        name = (body.get("name") or "").strip()[:60]
        if not name:
            return web.json_response({"error": "name fehlt"}, status=400)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        # War frueher eine eigene Kopie der Opus->WAV-Konvertierung (leicht
        # abweichend von _archive_entry_wav: kein -ar 8000 -ac 1) -- beide
        # Stellen waeren bei einer kuenftigen Aenderung (Fehlerbehandlung,
        # Timeout, Format) sonst leicht auseinandergelaufen (2026-08-18
        # Review-Fund). Jetzt gemeinsamer Helfer.
        entry, tmp_wav, err = await self._archive_entry_wav(entry_id)
        if err:
            return err
        try:
            # Archiv-Nummer als Quelle -- die Temp-Datei sagt spaeter nichts
            ok = await self._speaker_enroll(
                name, tmp_wav, quelle=f"archiv#{entry_id} {entry.get('audio_file') or ''}".strip())
        finally:
            try:
                os.unlink(tmp_wav)
            except OSError:
                pass
        if not ok:
            return web.json_response(
                {"error": "Speaker-ID-Server nicht erreichbar oder Fehler beim Embedding"},
                status=502)
        return web.json_response({
            "ok": True, "name": name,
            "samples": len(self._speaker_enrollments.get(name, [])),
            "pruefung": self._speaker_letzte_pruefung,
        })

    async def handle_admin_archive_callsign(self, request):
        """POST /api/admin/archive/{id}/callsign — {callsign} korrigiert das
        Rufzeichen eines Archiv-Eintrags manuell (z.B. nach einer falschen
        Sprecher-ID-Zuordnung)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        callsign = (body.get("callsign") or "").strip()[:60]
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        loop = asyncio.get_running_loop()
        ok = await loop.run_in_executor(None, _archive.update_callsign, entry_id, callsign)
        if not ok:
            return web.json_response({"error": "Eintrag nicht gefunden"}, status=404)
        return web.json_response({"ok": True, "callsign": callsign})

    async def handle_admin_archive_kontrolle(self, request):
        """POST /api/admin/archive/{id}/kontrolle — tauscht Haupttext und
        Text des Kontroll-Laufs (2026-10-13). Ein zweiter Aufruf tauscht
        zurueck."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        loop = asyncio.get_running_loop()
        text = await loop.run_in_executor(None, _archive.swap_kontrolle, entry_id)
        if text is None:
            return web.json_response({"error": "kein Kontroll-Text vorhanden"}, status=404)
        log.info("Archiv #%d: Kontroll-Text übernommen", entry_id)
        return web.json_response({"ok": True, "text": text})

    async def handle_admin_archive_whispertest(self, request):
        """POST /api/admin/archive/{id}/whispertest -- schickt die Aufnahme (und, falls
        vorhanden, die entrauschte Fassung) durch Whisper und liefert die Texte
        nebeneinander. Aendert nichts im Archiv (02.12.)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        entry = await asyncio.get_running_loop().run_in_executor(None, _archive.get_entry, entry_id)
        if not entry or not entry.get("audio_file"):
            return web.json_response({"error": "kein Audio"}, status=404)
        w = self.cfg.get("whisper", {}) or {}
        url = (w.get("remote_url") or "").strip()
        if not url:
            return web.json_response({"error": "kein Whisper-Server eingestellt"}, status=503)
        felder = {"language": w.get("language") or "de"}
        if w.get("initial_prompt"):
            felder["initial_prompt"] = w["initial_prompt"]
        if w.get("hotwords"):
            felder["hotwords"] = w["hotwords"] if isinstance(w["hotwords"], str) else ",".join(w["hotwords"])
        fassungen = [("Whisper-Fassung", entry["audio_file"])]
        if entry.get("audio_clean"):
            fassungen.append(("Entrauscht", entry["audio_clean"]))
        out = []
        for name, datei in fassungen:
            tmp = Path(tempfile.gettempdir()) / f"wt-{uuid.uuid4().hex[:8]}.wav"
            try:
                proc = await asyncio.create_subprocess_exec(
                    "ffmpeg", "-y", "-loglevel", "error", "-i", str(_archive.AUDIO_DIR / datei),
                    "-ac", "1", "-ar", "16000", str(tmp),
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                await asyncio.wait_for(proc.wait(), timeout=30.0)
                fd = aiohttp.FormData()
                for k, v in felder.items():
                    fd.add_field(k, str(v))
                fd.add_field("file", tmp.read_bytes(), filename="a.wav", content_type="audio/wav")
                t0 = time.time()
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as sess:
                    async with sess.post(url, data=fd) as resp:
                        j = await resp.json(content_type=None)
                out.append({"name": name, "text": (j.get("text") or "").strip(),
                            "logprob": j.get("avg_logprob"), "s": round(time.time() - t0, 1)})
            except Exception as e:
                out.append({"name": name, "text": "", "fehler": str(e)[:120]})
            finally:
                tmp.unlink(missing_ok=True)
        return web.json_response({"ok": True, "fassungen": out})

    async def handle_admin_archive_kontrolle_ok(self, request):
        """POST /api/admin/archive/{id}/kontrolle-ok -- der jetzige Haupttext stimmt
        (zaehlt fuer die Auswertung des Kontroll-Laufs, 16.11.)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        ok = await asyncio.get_running_loop().run_in_executor(
            None, _archive.bestaetige_kontrolle, entry_id)
        if not ok:
            return web.json_response({"error": "kein Kontroll-Text vorhanden"}, status=404)
        return web.json_response({"ok": True})

    async def _archive_entry_wav(self, entry_id: int):
        """Laedt einen Archiv-Eintrag und konvertiert dessen Opus-Audio in
        eine temporaere WAV-Datei (Aufrufer muss sie selbst loeschen).
        Liefert (entry, wav_path, None) bei Erfolg, sonst (None, None,
        error_response) fuer den direkten Rueckgabe-Kurzschluss im Handler."""
        loop = asyncio.get_running_loop()
        entry = await loop.run_in_executor(None, _archive.get_entry, entry_id)
        if not entry or not entry.get("audio_file"):
            return None, None, web.json_response({"error": "Eintrag/Aufnahme nicht gefunden"}, status=404)
        opus_path = _archive.AUDIO_DIR / entry["audio_file"]
        if not opus_path.exists():
            return None, None, web.json_response({"error": "Audio-Datei fehlt"}, status=404)
        import tempfile
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
            wav_path = tmp.name
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-i", str(opus_path), "-ar", "8000", "-ac", "1", wav_path,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        await proc.wait()
        if proc.returncode != 0:
            try:
                os.unlink(wav_path)
            except OSError:
                pass
            return None, None, web.json_response({"error": "Audio-Konvertierung fehlgeschlagen"}, status=500)
        return entry, wav_path, None

    async def handle_admin_archive_split_suggest(self, request):
        """GET /api/admin/archive/{id}/split-suggest — schlaegt moegliche
        Schnittstellen fuer eine Mehr-Sprecher-Aufnahme vor (siehe
        _find_silence_gaps -- primaer echte Stille-Luecken/PTT-Uebergaenge,
        mit Embedding-Bisektion als Rueckfall, wenn gar keine Luecke
        existiert). Aendert nichts -- der tatsaechliche Schnitt passiert
        erst ueber POST .../split mit einer vom Admin gewaehlten cut_s
        (Vorschlag uebernehmen oder per Gehoer/Player selbst bestimmen)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        entry, wav_path, err = await self._archive_entry_wav(entry_id)
        if err:
            return err
        try:
            loop = asyncio.get_running_loop()
            gaps = await loop.run_in_executor(None, self._find_silence_gaps, wav_path)
            method = "silence"
            if not gaps:
                fallback = await self._find_speaker_split(wav_path)
                if fallback:
                    cut_s, sim = fallback
                    gaps = [{"t": round(cut_s, 2), "dur_ms": 0,
                             "note": f"unsicher (Embedding-Kreuz-Sim {sim:.2f})"}]
                    method = "embedding"
            with wave.open(wav_path, "rb") as w:
                duration_s = w.getnframes() / w.getframerate()
            return web.json_response({
                "duration_s": round(duration_s, 1), "gaps": gaps, "method": method,
            })
        finally:
            try:
                os.unlink(wav_path)
            except OSError:
                pass

    async def handle_admin_archive_split(self, request):
        """POST /api/admin/archive/{id}/split — {cut_s} zerlegt einen
        Archiv-Eintrag mit mehreren Sprechern an EXPLIZIT angegebenen
        Zeiten (Sekunden ab Aufnahmebeginn) in mehrere neue Eintraege.
        cut_s kann eine einzelne Zahl (ein Schnitt -> zwei Teile) oder eine
        Liste von Zahlen sein (N Schnitte -> N+1 Teile, fuer den "Automatik"-
        Button im Frontend, der alle Vorschlaege aus .../split-suggest auf
        einmal anwendet). Die Zeiten stammen entweder aus einem Vorschlag
        oder werden vom Admin selbst per Player/Gehoer bestimmt -- volle
        Automatik OHNE Bestaetigung der Zeiten war unzuverlaessig genug
        (siehe Kommentar bei _find_silence_gaps), um sie blind auszufuehren;
        "Automatik" heisst hier also "alle VORGESCHLAGENEN Stellen auf
        einmal uebernehmen", nicht "irgendeine Stelle selbst erraten". Der
        Original-Eintrag wird nur geloescht, wenn alle neuen Teile
        erfolgreich angelegt wurden."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        try:
            body = await request.json()
        except Exception:
            body = {}
        raw_cuts = body.get("cut_s")
        try:
            cuts = [float(c) for c in raw_cuts] if isinstance(raw_cuts, list) else [float(raw_cuts)]
        except (TypeError, ValueError):
            return web.json_response({"error": "cut_s (Sekunden) fehlt/ungültig"}, status=400)
        if not cuts:
            return web.json_response({"error": "cut_s (Sekunden) fehlt/ungültig"}, status=400)

        # Schutz gegen Doppel-Klick/zwei Admin-Tabs: ohne das wuerden zwei
        # gleichzeitige Requests fuer denselben Eintrag beide durchlaufen
        # und den Original-Eintrag doppelt in je zwei neue Teile zerlegen
        # (4 Eintraege statt 2, zweites delete_entry laeuft ins Leere).
        if entry_id in self._archive_busy_entries:
            return web.json_response({"error": "Zerlegen für diesen Eintrag läuft bereits"}, status=409)
        self._archive_busy_entries.add(entry_id)
        try:
            return await self._do_archive_split(entry_id, cuts)
        finally:
            self._archive_busy_entries.discard(entry_id)

    async def _do_archive_split(self, entry_id: int, cuts: list[float]):
        loop = asyncio.get_running_loop()
        entry, full_wav, err = await self._archive_entry_wav(entry_id)
        if err:
            return err
        part_paths: list[str] = []
        try:
            with wave.open(full_wav, "rb") as w:
                sr = w.getframerate()
                frames = w.readframes(w.getnframes())
            data = np.frombuffer(frames, dtype=np.int16)
            duration_s = len(data) / sr

            cuts = sorted(set(round(c, 2) for c in cuts))
            for c in cuts:
                if not (0.3 < c < duration_s - 0.3):
                    return web.json_response(
                        {"error": f"Schnittzeit {c}s muss zwischen 0.3 und {duration_s - 0.3:.1f}s liegen"},
                        status=400)
            # Zu nah beieinander liegende Schnitte (< 0.5s Abstand) wuerden ein
            # praktisch leeres Mini-Segment erzeugen -- z.B. wenn "Automatik"
            # alle Vorschlaege auf einmal anwendet und zwei davon zufaellig
            # eng beieinander liegen. Einfach zusammenfassen (den zweiten
            # verwerfen) statt einen Fehler zu zeigen.
            merged = []
            for c in cuts:
                if merged and c - merged[-1] < 0.5:
                    continue
                merged.append(c)
            cuts = merged

            boundaries = [0.0] + cuts + [duration_s]
            parts = []
            for i in range(len(boundaries) - 1):
                t0, t1 = boundaries[i], boundaries[i + 1]
                i0, i1 = int(t0 * sr), int(t1 * sr)
                parts.append((str(i), data[i0:i1], t0))
            n_parts = len(parts)

            transcfg = self._transcription_cfg or {}
            model_size = transcfg.get("whisper_model", "medium")
            language   = transcfg.get("whisper_language", "de")
            speaker_id_on = self._speaker_id_cfg().get("enabled")

            import tempfile
            part_paths_by_label = {}
            for label, part_data, ts_offset in parts:
                with tempfile.NamedTemporaryFile(suffix=f"_{label}.wav", delete=False) as tf:
                    part_path = tf.name
                part_paths.append(part_path)
                with wave.open(part_path, "wb") as w:
                    w.setnchannels(1); w.setsampwidth(2); w.setframerate(sr)
                    w.writeframes(part_data.tobytes())
                part_paths_by_label[label] = part_path

            # Begrenzt die Anzahl gleichzeitiger _speaker_identify()-Anfragen
            # ueber alle Teile -- derselbe Speaker-ID-Server wie bei
            # _find_speaker_split (effektiv einthreadig, siehe
            # _SPLIT_EMBED_CONCURRENCY dort). Bei "Automatik" mit vielen
            # Schnitten (bis zu _SILENCE_MAX_GAPS=20 -> 21 Teile) wuerde
            # unbegrenztes gather() sonst genau das selbstverursachte
            # Ueberlastungsproblem reproduzieren, das dort bereits gefixt
            # wurde (2026-08-19 Review-Fund).
            _speaker_id_sem = asyncio.Semaphore(self._SPLIT_EMBED_CONCURRENCY)

            async def _process_part(part_path: str) -> tuple[str, str]:
                text = ""
                if _TRANSCRIPTION_AVAILABLE:
                    try:
                        text = await transcribe_wav(part_path, model_size, language)
                    except Exception as e:
                        log.warning("Zerlegen: Transkription eines Teils fehlgeschlagen: %s", e)
                callsign = ""
                if speaker_id_on:
                    try:
                        async with _speaker_id_sem:
                            identified, sim, threshold = await self._speaker_identify(part_path)
                        callsign = identified or ""
                    except Exception as e:
                        log.debug("Zerlegen: Speaker-ID eines Teils fehlgeschlagen: %s", e)
                return text, callsign

            # Parallel statt strikt nacheinander -- transcribe_wav serialisiert
            # intern ohnehin ueber den globalen Whisper-Lock (siehe
            # frn_transcription._whisper_lock), aber so kann wenigstens die
            # Speaker-ID-Anfrage des einen Teils waehrend der Whisper-
            # Verarbeitung des anderen laufen statt strikt zu warten
            # (2026-08-18 Review-Fund: blockierte unnoetig lange die Live-
            # Transkription eingehender FRN-Uebertragungen, die denselben
            # Lock brauchen).
            results = await asyncio.gather(
                *(_process_part(part_paths_by_label[label]) for label, _, _ in parts))

            new_ids = []
            for (label, part_data, ts_offset), (text, callsign) in zip(parts, results):
                part_path = part_paths_by_label[label]
                new_id = await _archive.add_entry(
                    part_path, entry["room"], callsign,
                    entry["timestamp"] + ts_offset, text)
                # add_entry legt bei fehlgeschlagener Opus-Konvertierung
                # TROTZDEM eine DB-Zeile an (audio_file="", Text bleibt --
                # gewollt fuer den normalen Aufnahme-Pfad, damit wenigstens
                # der Text nicht verloren geht). Fuer's Zerlegen ist das
                # gefaehrlich: new_id ist truthy, obwohl kein Audio da ist --
                # ohne diese Pruefung wuerde unten der Original-Eintrag (mit
                # funktionierendem Audio!) geloescht und dieser Teil bliebe
                # fuer immer ohne Ton (das ist der Datenverlust-Bug vom
                # 2026-08-18 nochmal, nur ueber einen anderen Ausloeser:
                # ffmpeg-Fehler statt Dateinamen-Kollision).
                if new_id:
                    new_entry = await loop.run_in_executor(None, _archive.get_entry, new_id)
                    if new_entry and new_entry.get("audio_file"):
                        new_ids.append(new_id)
                    else:
                        log.warning("Zerlegen: Teil '%s' ohne Audio angelegt (#%d) -- zählt als Fehler", label, new_id)

            if len(new_ids) != n_parts:
                # Teilweise fehlgeschlagen -- Original NICHT loeschen, damit nichts verloren geht.
                # Bereits erfolgreich angelegte Teile aber wieder entfernen,
                # sonst haeufen sich bei jedem erneuten Versuch weitere
                # verwaiste Duplikate an (Retry nach Teilfehler war bisher
                # additiv statt idempotent).
                for stray_id in new_ids:
                    await loop.run_in_executor(None, _archive.delete_entry, stray_id)
                return web.json_response({
                    "error": "Zerlegen fehlgeschlagen — Original bleibt erhalten, keine Teile angelegt",
                }, status=500)

            await loop.run_in_executor(None, _archive.delete_entry, entry_id)
            return web.json_response({
                "ok": True, "new_ids": new_ids, "cuts": cuts,
            })
        finally:
            for p in (full_wav, *part_paths):
                try:
                    os.unlink(p)
                except OSError:
                    pass

    async def handle_admin_archive_merge(self, request):
        """POST /api/admin/archive/{id}/merge — {with_id} klebt zwei
        benachbarte Archiv-Eintraege (Gegenstueck zum Zerlegen -- fuer den
        Fall "beim Schneiden einen Fehler gemacht", User-Wunsch 2026-08-21)
        wieder zu einem einzigen Eintrag zusammen. Nur erlaubt, wenn beide
        im selben Raum liegen und nichts Drittes zeitlich dazwischen liegt
        (sonst wuerde das Zwischenstueck stillschweigend uebersprungen).
        Die Luecke zwischen beiden Aufnahmen wird als Stille eingefuegt
        (gedeckelt auf 2s, falls die beiden zeitlich weiter auseinander
        liegen als das noch plausibel waere), danach wird der komplette
        neue Clip frisch transkribiert und -- falls Sprecher-ID aktiv ist
        -- neu identifiziert (nur sinnvoll, wenn beide Teile tatsaechlich
        vom selben Sprecher stammen; sonst lieber das Rufzeichen danach von
        Hand korrigieren)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        try:
            entry_id = int(request.match_info.get("id", ""))
        except ValueError:
            return web.json_response({"error": "ungültige id"}, status=400)
        try:
            body = await request.json()
        except Exception:
            body = {}
        try:
            other_id = int(body.get("with_id"))
        except (TypeError, ValueError):
            return web.json_response({"error": "with_id fehlt/ungültig"}, status=400)
        if other_id == entry_id:
            return web.json_response({"error": "with_id muss ein anderer Eintrag sein"}, status=400)

        ids = (entry_id, other_id)
        if any(i in self._archive_busy_entries for i in ids):
            return web.json_response({"error": "Einer der Einträge wird gerade schon bearbeitet"}, status=409)
        self._archive_busy_entries.update(ids)
        try:
            return await self._do_archive_merge(entry_id, other_id)
        finally:
            self._archive_busy_entries.difference_update(ids)

    async def archive_nachbearbeiten(self, room: str, new_id: int) -> None:
        """Hook nach dem Archivieren. Erst die Namen aus Ketten (braucht die
        Einzelstuecke), dann das automatische Kleben."""
        await self.archive_kette_benennen(room, new_id)
        await self.archive_auto_kleben(room, new_id)

    @staticmethod
    def _sprecher_dict(entry: dict) -> dict:
        try:
            d = json.loads(entry.get("sprecher") or "")
        except ValueError:
            return {}
        return d if isinstance(d, dict) else {}

    def _kette_sammeln(self, rows: list, max_gap: float, max_total: float) -> list:
        """rows: neueste zuerst, ab dem neuen Eintrag. Liefert die zusammen-
        haengende Kette (aelteste zuerst) mit gleichem besten Kandidaten:
        [(entry, name, sicher_allein)]."""
        bots = [n.lower() for n in self._bot_namen_alle()]
        kette, gesamt = [], 0.0
        for e in rows:
            d = self._sprecher_dict(e)
            call = (e.get("callsign") or "").strip()
            # Eintrag ohne Erkennungsdaten, aber mit Namen: schon geklebt
            name = (d.get("name") or "") if d else call
            if not name or name.lower() in bots or not e.get("audio_file"):
                break
            if call and call != name:          # anders benannt (auch von Hand)
                break
            if kette:
                spaeter, kette_name = kette[-1][0], kette[-1][1]
                luecke = spaeter["timestamp"] - (e["timestamp"] + (e["duration_s"] or 0.0))
                if name != kette_name or luecke > max_gap:
                    break
            gesamt += e["duration_s"] or 0.0
            if gesamt > max_total:
                break
            sicher = d.get("ergebnis") == "treffer" if d else True
            kette.append((e, name, sicher))
        return kette[::-1]

    async def archive_kette_benennen(self, room: str, new_id: int) -> None:
        """Namen fuer kurze Stuecke nachtragen (04.12.2026): folgen Aufnahmen mit
        hoechstens max_gap_s Pause und gleichem besten Kandidaten, werden sie
        gemeinsam erkannt. Streng: mindestens ein Stueck muss allein sicher sein
        UND das Ganze denselben Namen ergeben (die gemeinsame Erkennung allein
        "erkannte" auch gemischte Sprecher). Aufnahmen bleiben getrennt, der
        nachgetragene Name wird in sprecher["kette"] markiert."""
        cfg = (self.cfg.get("voice", {}) or {}).get("archive_kette", {}) or {}
        if not cfg.get("enabled", True) or not self._speaker_id_cfg().get("enabled"):
            return
        teile_wav, gesamt_wav = [], None
        try:
            loop = asyncio.get_running_loop()
            new = await loop.run_in_executor(None, _archive.get_entry, new_id)
            if not new:
                return
            rows = await loop.run_in_executor(
                None, _archive.get_entries_bis, room, new["timestamp"], 60)
            if not rows or rows[0]["id"] != new_id:
                return
            kette = self._kette_sammeln(rows, float(cfg.get("max_gap_s", 1.0)),
                                        float(cfg.get("max_total_s", 90.0)))
            offen = [e for e, _n, _s in kette if not (e.get("callsign") or "").strip()]
            if len(kette) < 2 or not offen or not any(s for _e, _n, s in kette):
                return
            name = kette[0][1]
            for e, _n, _s in kette:
                _entry, wav, err = await self._archive_entry_wav(e["id"])
                if err:
                    return
                teile_wav.append(wav)
            pcm = b""
            for wav in teile_wav:
                with wave.open(wav, "rb") as w:
                    rate = w.getframerate()
                    pcm += w.readframes(w.getnframes())
            import tempfile
            with tempfile.NamedTemporaryFile(suffix="_kette.wav", delete=False) as tf:
                gesamt_wav = tf.name
            with wave.open(gesamt_wav, "wb") as w:
                w.setnchannels(1); w.setsampwidth(2); w.setframerate(rate)
                w.writeframes(pcm)
            erkannt, sim, _schwelle = await self._speaker_identify(gesamt_wav)
            self._sprecher_details.pop(gesamt_wav, None)
            if erkannt != name:
                return
            for e in offen:
                d = self._sprecher_dict(e)
                d["kette"] = {"name": name, "sim": round(sim, 3), "teile": len(kette)}
                await loop.run_in_executor(
                    None, _archive.set_callsign_aus_kette, e["id"], name,
                    json.dumps(d, ensure_ascii=False))
            log.info("[%s] Archiv: %s aus Kette nachgetragen (%d Teile, %.2f): %s", room, name,
                     len(kette), sim, ", ".join(f"#{e['id']}" for e in offen))
        except Exception as e:
            log.warning("Archiv: Namen aus Kette fehlgeschlagen: %s", e)
        finally:
            for p in teile_wav + [gesamt_wav]:
                if p:
                    try:
                        os.unlink(p)
                    except OSError:
                        pass

    async def archive_auto_kleben(self, room: str, new_id: int) -> None:
        """Klebt einen neuen Archiv-Eintrag automatisch an den vorigen, wenn es
        offensichtlich derselbe Sprecher in einem Zug war: gleiches, bekanntes
        Rufzeichen, gleicher Raum, Luecke <= max_gap_s, nichts dazwischen.
        Bei jedem Zweifel oder Fehler bleiben beide Originale unveraendert."""
        cfg = (self.cfg.get("voice", {}) or {}).get("archive_auto_kleben", {}) or {}
        if not cfg.get("enabled", True):
            return
        max_gap = float(cfg.get("max_gap_s", 2.0))
        max_total = float(cfg.get("max_total_s", 90.0))
        ids = ()
        try:
            loop = asyncio.get_running_loop()
            new = await loop.run_in_executor(None, _archive.get_entry, new_id)
            if not new or not new.get("audio_file") or not (new.get("callsign") or "").strip():
                return
            prev = await loop.run_in_executor(
                None, _archive.get_previous_entry, room, new["timestamp"], new_id)
            if not prev:
                return
            call = new["callsign"].strip()
            if (prev["callsign"] or "").strip() != call:
                return
            # Namen aus einer Kette sind weniger sicher: getrennt lassen
            prev_voll = await loop.run_in_executor(None, _archive.get_entry, prev["id"])
            if any("kette" in self._sprecher_dict(x or {}) for x in (new, prev_voll)):
                return
            if call.lower() in [n.lower() for n in self._bot_namen_alle()]:
                return
            gap = new["timestamp"] - (prev["timestamp"] + (prev["duration_s"] or 0.0))
            if gap > max_gap:
                return
            if (prev["duration_s"] or 0.0) + (new["duration_s"] or 0.0) + max(gap, 0.0) > max_total:
                return
            ids = (prev["id"], new_id)
            if any(i in self._archive_busy_entries for i in ids):
                ids = ()
                return
            self._archive_busy_entries.update(ids)
            resp = await self._do_archive_merge(prev["id"], new_id)
            if getattr(resp, "status", 200) == 200:
                try:
                    merged_id = json.loads(resp.text).get("new_id")
                except Exception:
                    merged_id = None
                log.info("[%s] Archiv: #%d + #%d automatisch geklebt (%s, Luecke %.1fs) -> #%s",
                         room, prev["id"], new_id, call, max(gap, 0.0), merged_id)
            else:
                log.info("[%s] Archiv: automatisches Kleben #%d + #%d nicht moeglich (HTTP %s)",
                         room, prev["id"], new_id, resp.status)
        except Exception as e:
            log.warning("Archiv: automatisches Kleben fehlgeschlagen: %s", e)
        finally:
            self._archive_busy_entries.difference_update(ids)

    async def _do_archive_merge(self, id_a: int, id_b: int):
        loop = asyncio.get_running_loop()
        entry_a = await loop.run_in_executor(None, _archive.get_entry, id_a)
        entry_b = await loop.run_in_executor(None, _archive.get_entry, id_b)
        if not entry_a or not entry_b:
            return web.json_response({"error": "Eintrag/Einträge nicht gefunden"}, status=404)
        if entry_a["room"] != entry_b["room"]:
            return web.json_response({"error": "Einträge sind aus unterschiedlichen Räumen"}, status=400)

        first, second = ((entry_a, entry_b) if entry_a["timestamp"] <= entry_b["timestamp"]
                         else (entry_b, entry_a))
        between = await loop.run_in_executor(
            None, _archive.count_entries_between, first["room"], first["timestamp"], second["timestamp"])
        if between > 0:
            return web.json_response(
                {"error": "Dazwischen liegt noch ein anderer Eintrag — der müsste erst mit dazu"},
                status=400)

        entry_a_full, wav_a, err = await self._archive_entry_wav(first["id"])
        if err:
            return err
        entry_b_full, wav_b, err = await self._archive_entry_wav(second["id"])
        if err:
            try:
                os.unlink(wav_a)
            except OSError:
                pass
            return err

        merged_path = None
        try:
            with wave.open(wav_a, "rb") as w:
                sr = w.getframerate()
                data_a = np.frombuffer(w.readframes(w.getnframes()), dtype=np.int16)
            with wave.open(wav_b, "rb") as w:
                data_b = np.frombuffer(w.readframes(w.getnframes()), dtype=np.int16)

            # Luecke zwischen den beiden Original-Aufnahmen als Stille
            # einfuegen, damit der zeitliche Abstand nicht einfach
            # verschwindet -- gedeckelt auf 2s (kein Sinn, 30s echte Stille
            # einzufuegen, falls die beiden weiter auseinander liegen als
            # fuer einen versehentlichen Fehlschnitt plausibel waere).
            gap_s = max(0.0, second["timestamp"] - (first["timestamp"] + len(data_a) / sr))
            gap_s = min(gap_s, 2.0)
            gap = np.zeros(int(gap_s * sr), dtype=np.int16)
            combined = np.concatenate([data_a, gap, data_b])

            import tempfile
            with tempfile.NamedTemporaryFile(suffix="_merged.wav", delete=False) as tf:
                merged_path = tf.name
            with wave.open(merged_path, "wb") as w:
                w.setnchannels(1); w.setsampwidth(2); w.setframerate(sr)
                w.writeframes(combined.tobytes())

            transcfg = self._transcription_cfg or {}
            model_size = transcfg.get("whisper_model", "medium")
            language   = transcfg.get("whisper_language", "de")

            text = ""
            if _TRANSCRIPTION_AVAILABLE:
                try:
                    text = await transcribe_wav(merged_path, model_size, language)
                except Exception as e:
                    log.warning("Zusammenkleben: Transkription fehlgeschlagen: %s", e)

            callsign = first["callsign"] or second["callsign"] or ""
            if self._speaker_id_cfg().get("enabled"):
                try:
                    identified, sim, threshold = await self._speaker_identify(merged_path)
                    if identified:
                        callsign = identified
                except Exception as e:
                    log.debug("Zusammenkleben: Speaker-ID fehlgeschlagen: %s", e)

            new_id = await _archive.add_entry(
                merged_path, first["room"], callsign, first["timestamp"], text)
            new_entry = await loop.run_in_executor(None, _archive.get_entry, new_id) if new_id else None
            if not new_entry or not new_entry.get("audio_file"):
                # Wie beim Zerlegen: lieber beide Originale behalten als mit
                # einem kaputten/audiolosen Ergebnis dazustehen.
                if new_id:
                    await loop.run_in_executor(None, _archive.delete_entry, new_id)
                return web.json_response(
                    {"error": "Zusammenkleben fehlgeschlagen — beide Originale bleiben erhalten"},
                    status=500)

            await loop.run_in_executor(None, _archive.delete_entry, first["id"])
            await loop.run_in_executor(None, _archive.delete_entry, second["id"])
            return web.json_response({"ok": True, "new_id": new_id})
        finally:
            for p in (wav_a, wav_b, merged_path):
                if p:
                    try:
                        os.unlink(p)
                    except OSError:
                        pass

    async def handle_admin_mistral_models(self, request):
        """Mistral-Chat-Modelle fuer das Nachspielen auf der Analyse-Seite;
        leer, solange kein Schluessel eingetragen ist."""
        _, err = await self._require_admin(request)
        if err:
            return err
        key = (self._bot_cfg().get("mistral_api_key") or "").strip()
        cloud = (self._bot_cfg().get("ollama_cloud_api_key") or "").strip()
        return web.json_response({"models": list(self._MISTRAL_REPLAY_MODELLE) if key else [],
                                  "cloud": [self._bot_cfg().get("ollama_cloud_model") or "beam"] if cloud else []})

    async def handle_admin_gemini_models(self, request):
        """Verfügbare Gemini-Modell-IDs (Text-Chat) für das Dropdown.
        Verhindert, dass versehentlich ein Anzeigename statt der API-ID
        eingetragen wird."""
        _, err = await self._require_admin(request)
        if err:
            return err
        key = (self._bot_cfg().get("gemini_api_key") or "").strip()
        if not key:
            return web.json_response({"models": [], "error": "kein API-Key"})
        try:
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.get(
                    "https://generativelanguage.googleapis.com/v1beta/models",
                    headers={"x-goog-api-key": key}) as resp:
                    data = await resp.json()
            skip = ("tts", "image", "embedding", "aqa", "vision")
            models = sorted(
                m["name"].replace("models/", "")
                for m in data.get("models", [])
                if "generateContent" in m.get("supportedGenerationMethods", [])
                and not any(s in m["name"].lower() for s in skip))
            return web.json_response({"models": models})
        except Exception as e:
            return web.json_response({"models": [], "error": str(e)})

    _CROSSLINK_MASK = "••••••••"

    async def handle_admin_crosslink(self, request):
        """GET/POST fuer die Raum-Crosslink-Bruecke (frn_crosslink.py als
        eigener systemd-Dienst frn-crosslink.service). Diese App laeuft als
        root, daher kein Sudoers-Umweg noetig fuer systemctl."""
        _, err = await self._require_admin(request)
        if err:
            return err
        cl = self.cfg.setdefault("crosslink", {})

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            for key in ("email", "callsign", "room_a", "room_b"):
                if key in body and isinstance(body[key], str):
                    cl[key] = body[key].strip()
            if "password" in body and isinstance(body["password"], str):
                pw = body["password"].strip()
                if pw != self._CROSSLINK_MASK:
                    cl["password"] = pw
            if "enabled" in body:
                cl["enabled"] = bool(body["enabled"])
            try:
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                disk.setdefault("crosslink", {}).update(
                    {k: v for k, v in cl.items() if not k.startswith("_")})
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                return web.json_response(
                    {"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            # Dienst passend zum enabled-Flag schalten
            try:
                # In einem Thread: bis zu 15 s haette sonst der ganze Server
                # gestanden (PTT, Bot, alle Seiten)
                aktion = "enable" if cl.get("enabled") else "disable"
                await asyncio.to_thread(
                    subprocess.run, ["systemctl", aktion, "--now", "frn-crosslink"],
                    capture_output=True, timeout=15)
            except Exception as e:
                log.warning("Crosslink-Dienst konnte nicht umgeschaltet werden: %s", e)

        r = await asyncio.to_thread(
            subprocess.run, ["systemctl", "is-active", "frn-crosslink"],
            capture_output=True, text=True, timeout=10)
        active = r.stdout.strip() == "active"
        out = dict(cl)
        out["password"] = self._CROSSLINK_MASK if cl.get("password") else ""
        out["active"] = active
        return web.json_response(out)

    async def handle_admin_zello(self, request):
        """GET/POST fuer die Zello-Bruecke (frn_zello.py als eigener Dienst
        frn-zello.service): ein FRN-Raum <-> ein Zello-Kanal."""
        _, err = await self._require_admin(request)
        if err:
            return err
        z = self._zello_cfg()
        geheim = ("password", "private_key")
        meldung = ""
        dienst = self._zello_dienst

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            neu = dict(z)
            for key in ("raum", "kanal", "callsign", "username", "issuer"):
                if isinstance(body.get(key), str):
                    neu[key] = re.sub(r"[\r\n<>]+", " ", body[key]).strip()
            for key in geheim:
                v = body.get(key)
                if isinstance(v, str) and v.strip() and v.strip() != self._CROSSLINK_MASK:
                    neu[key] = v.strip()
            for key in ("nur_nutzer", "kanaele"):
                if isinstance(body.get(key), list):
                    neu[key] = [str(n).strip() for n in body[key] if str(n).strip()]
            if "enabled" in body:
                neu["enabled"] = bool(body["enabled"])
            for key in ("funkbefehl", "chat", "robert_text"):
                if key in body:
                    neu[key] = bool(body[key])
            if "funk_zurueck_min" in body:
                try:
                    neu["funk_zurueck_min"] = max(0, min(1440, int(body["funk_zurueck_min"])))
                except (TypeError, ValueError):
                    pass
            for key in ("funk_raum", "funk_kanal", "funk_seit", "funk_vorher_aus"):
                neu.pop(key, None)          # Speichern gilt fuer den Stammraum
            if neu.get("enabled"):
                fehlt = [t for k, t in (("raum", "FRN-Raum"), ("kanal", "Zello-Kanal"),
                                        ("username", "Zello-Benutzer"), ("password", "Zello-Passwort"),
                                        ("issuer", "Issuer"), ("private_key", "Private Key"))
                         if not neu.get(k)]
                if fehlt:
                    return web.json_response(
                        {"error": "Zum Einschalten fehlt: " + ", ".join(fehlt)}, status=400)
            if neu.get("private_key") and neu.get("private_key") != z.get("private_key"):
                try:
                    from cryptography.hazmat.primitives.serialization import load_pem_private_key
                    load_pem_private_key(neu["private_key"].encode(), None)
                except Exception:
                    return web.json_response(
                        {"error": "Private Key ist nicht lesbar (mit BEGIN- und END-Zeile einfügen)"}, status=400)
            try:
                self._zello_speichern(neu)
            except Exception as e:
                return web.json_response(
                    {"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            z = neu
            if neu.get("enabled"):
                await dienst("enable")
                r = await dienst("restart")     # neue Werte uebernehmen
            else:
                r = await dienst("disable", "--now")
            if r is None or r.returncode:
                meldung = "Gespeichert, aber der Dienst frn-zello ließ sich nicht schalten."

        r = await dienst("is-active")
        out = {k: v for k, v in z.items() if k not in geheim and not k.startswith(("_", "frn_"))}
        for key in geheim:
            out[key] = self._CROSSLINK_MASK if z.get(key) else ""
        out["active"] = bool(r and r.stdout.strip() == "active")
        out["hinweis"] = meldung
        out["raeume"] = [x.name for x in self.rooms.values() if not x.relay]
        st = self._zello_status()
        if out["active"] and st:
            out["status"] = st
        return web.json_response(out)

    async def handle_admin_tts(self, request):
        """GET: aktive TTS-Engine + URLs; POST {engine: piper|xtts|google}: umschalten.

        piper/xtts schalten voice.remote_url zwischen dem Piper-Dienst und dem
        XTTS-Voice-Clone um -- BEIDE laufen auf der GPU-Box (GPU-Box), die
        Oberflaeche nannte Piper frueher faelschlich "lokal" (2026-09-16
        korrigiert). Lokales Piper gibt es nur als Rueckfallebene, wenn die
        GPU-Box nicht antwortet (voice.tts_fallback_local, siehe
        _piper_local_wav). google nutzt den kostenlosen,
        inoffiziellen Google-Translate-TTS-Endpunkt (siehe _google_tts_pcm) --
        braucht keine remote_url, die bleibt beim zuletzt aktiven Wert stehen.
        """
        _, err = await self._require_admin(request)
        if err:
            return err
        v = self.cfg.setdefault("voice", {})
        piper = (v.get("piper_url") or "http://127.0.0.1:9003/tts").strip()
        xtts  = (v.get("xtts_url") or v.get("_remote_url_xtts_backup")
                 or "http://127.0.0.1:9002/tts").strip()

        if request.method == "POST":
            try:
                body = await request.json()
            except Exception:
                return web.json_response({"error": "bad request"}, status=400)
            engine = (body.get("engine") or "").strip().lower()
            if engine not in ("piper", "xtts", "google"):
                return web.json_response(
                    {"error": "engine muss 'piper', 'xtts' oder 'google' sein"},
                    status=400)
            # Adressen aenderbar (2026-09-16, User-Frage "wo kann ich das
            # alles konfigurieren?"): vorher nahm der Handler nur die Engine
            # entgegen und schrieb die bestehenden URLs unveraendert zurueck --
            # sie liessen sich also NUR per Hand in der config.json aendern.
            for key, name in (("piper_url", "Piper-Adresse"),
                              ("xtts_url", "XTTS-Adresse")):
                if key in body:
                    val = str(body[key] or "").strip()
                    if not val.startswith(("http://", "https://")):
                        return web.json_response(
                            {"error": f"{name} muss mit http:// oder https:// beginnen"},
                            status=400)
                    if key == "piper_url":
                        piper = val
                    else:
                        xtts = val
            update = {"tts_engine": engine, "piper_url": piper, "xtts_url": xtts}
            if "fallback_local" in body:
                update["tts_fallback_local"] = bool(body["fallback_local"])
            if "local_host" in body:
                update["local_host"] = str(body["local_host"] or "").strip() or self._PIPER_LOCAL_HOST
            if "local_port" in body:
                try:
                    prt = int(body["local_port"])
                    if not 1 <= prt <= 65535:
                        raise ValueError
                except (TypeError, ValueError):
                    return web.json_response({"error": "Lokaler Port muss 1-65535 sein"}, status=400)
                update["local_port"] = prt
            if "local_voice" in body:
                update["local_voice"] = str(body["local_voice"] or "").strip() or self._PIPER_LOCAL_VOICE
            if "xtts_speaker" in body:
                sp = str(body["xtts_speaker"] or "").strip()
                if sp and not re.fullmatch(r"[a-z0-9_\-]{1,40}", sp):
                    return web.json_response({"error": "XTTS-Sprecher: nur a-z, 0-9, _ und -"}, status=400)
                if sp:   # leer = unveraendert lassen (nicht still auf den Standard)
                    update["xtts_speaker"] = sp
            if "xtts_stream" in body:
                update["xtts_stream"] = bool(body["xtts_stream"])
            if "remote_voice" in body:
                # Leer = der Dienst auf der GPU-Box nimmt sein Standardmodell.
                update["remote_voice"] = str(body["remote_voice"] or "").strip()
            if engine in ("piper", "xtts"):
                update["remote_url"] = piper if engine == "piper" else xtts
            v.update(update)
            try:
                cfg_path = Path(self.args.config)
                disk = json.loads(cfg_path.read_text(encoding="utf-8"))
                disk.setdefault("voice", {}).update(update)
                _cfg_atomar(cfg_path, disk)
            except Exception as e:
                return web.json_response(
                    {"error": f"Speichern fehlgeschlagen: {e}"}, status=500)
            log.info("Sprachausgabe umgestellt auf %s (%s)", engine,
                     update.get("remote_url", "kostenloser Google-Endpunkt"))

        engine = v.get("tts_engine")
        if not engine:   # aus aktiver URL ableiten (Alt-Configs ohne tts_engine)
            cur = (v.get("remote_url") or "").strip()
            engine = "xtts" if cur == xtts else "piper"
        host, port, voice = self._piper_local_cfg()
        return web.json_response({"engine": engine,
                                  "piper_url": piper, "xtts_url": xtts,
                                  "fallback_local": bool(v.get("tts_fallback_local", True)),
                                  "local_host": host, "local_port": port,
                                  "local_voice": voice,
                                  "remote_voice": (v.get("remote_voice") or ""),
                                  "xtts_speaker": (v.get("xtts_speaker") or "aaron_dreschner"),
                                  "xtts_stream": bool(v.get("xtts_stream", True))})
    # Neue XTTS-Stimme aus einer Datei (2026-10-22): Name + Audiodatei (WAV,
    # MP3, M4A, Handy-Aufnahme ...) -> 24 kHz mono wie beim Mikrofon-Weg
    # (handle_voice_sample_upload) -> Voice-Server /speaker/{name}. Danach
    # steht sie in der Auswahl fuer Robert und Susi.
    _STIMME_MAX_BYTES = 40 * 1024 * 1024
    _STIMME_MAX_S     = 60     # XTTS nutzt vom Referenz-Sample ohnehin nur ~30 s

    async def _xtts_sprecher(self) -> tuple[list, list]:
        """(eigene, Studio-Stimmen) laut /speakers des XTTS-Servers."""
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
            async with sess.get(self._voice_server_base() + "/speakers") as resp:
                xd = await resp.json() if resp.status == 200 else {}
        return xd.get("speakers") or [], xd.get("builtin") or []

    async def handle_admin_tts_stimme(self, request):
        """POST /api/admin/tts/stimme?name=..&ersetzen=1 -- Body: Audiodatei."""
        _, err = await self._require_admin(request)
        if err:
            return err
        name = (request.query.get("name") or "").strip().lower()
        if not re.fullmatch(r"[a-z0-9_\-]{2,40}", name):
            return web.json_response(
                {"error": "Name: 2–40 Zeichen, nur a–z, 0–9, _ und -"}, status=400)
        if name == "default":
            return web.json_response({"error": "„default“ ist reserviert"}, status=400)
        base = self._voice_server_base()
        if not base:
            return web.json_response({"error": "XTTS-Server nicht konfiguriert"}, status=503)
        try:
            eigene, studio = await self._xtts_sprecher()
        except Exception as e:
            return web.json_response({"error": f"XTTS-Server: {e}"}, status=502)
        if name in studio:
            return web.json_response({"error": "So heißt schon eine Studio-Stimme"}, status=400)
        if name in eigene and request.query.get("ersetzen") != "1":
            return web.json_response({"error": f"Stimme „{name}“ gibt es schon",
                                      "existiert": True}, status=409)
        # request.read() ist auf 1 MB begrenzt (client_max_size) -- Dateien
        # sind groesser, darum selbst lesen, mit eigener Grenze
        raw = bytearray()
        async for chunk in request.content.iter_chunked(65536):
            raw += chunk
            if len(raw) > self._STIMME_MAX_BYTES:
                return web.json_response({"error": "Datei zu groß (max. 40 MB)"}, status=413)
        if len(raw) < 10000:
            return web.json_response({"error": "Datei zu klein"}, status=400)

        voices_dir = _DATEN / "voices"
        voices_dir.mkdir(exist_ok=True)
        wav_path = voices_dir / f".{name}-{uuid.uuid4().hex[:8]}.wav"
        # Datei statt pipe: MP4/M4A braucht einen durchsuchbaren Eingang
        roh_path = voices_dir / f".{name}-{uuid.uuid4().hex[:8]}.roh"
        roh_path.write_bytes(bytes(raw))
        try:
            ffm = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-i", str(roh_path), "-vn", "-t", str(self._STIMME_MAX_S),
                "-af", "loudnorm=I=-16:TP=-1.5:LRA=11",
                "-ar", "24000", "-ac", "1", "-sample_fmt", "s16",
                str(wav_path),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await ffm.wait()
        finally:
            roh_path.unlink(missing_ok=True)
        if ffm.returncode != 0 or not wav_path.exists():
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": "Datei ist kein lesbares Audio"}, status=400)
        import wave as _wave
        try:
            with _wave.open(str(wav_path), "rb") as wf:
                dur = wf.getnframes() / wf.getframerate()
        except Exception:
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": "ungültiges Audio"}, status=400)
        if dur < 6.0:
            wav_path.unlink(missing_ok=True)
            return web.json_response(
                {"error": f"Probe zu kurz ({dur:.1f}s) — 10–30 Sekunden sind gut"}, status=400)
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as sess:
                async with sess.post(f"{base}/speaker/{name}",
                                     data=wav_path.read_bytes(),
                                     headers=self._voice_server_hdrs()) as resp:
                    rdata = await resp.json()
                    if resp.status != 200:
                        wav_path.unlink(missing_ok=True)
                        return web.json_response(
                            {"error": rdata.get("error", "XTTS-Server-Fehler")}, status=502)
        except Exception as e:
            wav_path.unlink(missing_ok=True)
            return web.json_response({"error": f"XTTS-Server: {e}"}, status=502)
        os.replace(wav_path, voices_dir / f"{name}.wav")
        log.info("Neue XTTS-Stimme '%s' gespeichert (%.1fs)", name, dur)
        return web.json_response({"ok": True, "speaker": name, "duration_s": round(dur, 1),
                                  "gekuerzt": dur >= self._STIMME_MAX_S - 0.5})

    async def handle_admin_tts_stimme_probe(self, request):
        """POST {name, text} -- Hoerprobe einer XTTS-Stimme (WAV, kein Funk)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        name = str(body.get("name") or "").strip()
        text = str(body.get("text") or "").strip()[:300]
        if not name or not text:
            return web.json_response({"error": "Name und Text nötig"}, status=400)
        vcfg = self.cfg.get("voice", {})
        url  = (vcfg.get("xtts_url") or "").strip()
        if not url:
            return web.json_response({"error": "XTTS-Server nicht konfiguriert"}, status=503)
        payload = {"text": text, "language": vcfg.get("language", "de"), "speaker": name}
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as sess:
                async with sess.post(url, json=payload) as resp:
                    if resp.status != 200:
                        return web.json_response(
                            {"error": (await resp.text())[:120]}, status=502)
                    wav = await resp.read()
        except Exception as e:
            return web.json_response({"error": str(e)}, status=502)
        return web.Response(body=wav, content_type="audio/wav")

    async def handle_admin_tts_voices(self, request):
        """GET /api/admin/tts/voices — installierte Stimmen des lokalen Piper
        (Wyoming "describe"), deutsche zuerst. Fuer die Auswahlliste in der
        Verwaltung (User-Wunsch 2026-09-16: alles ueber die Weboberflaeche
        einstellbar, statt den Stimmnamen abtippen zu muessen)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        loop = asyncio.get_running_loop()
        antwort = {}
        try:
            antwort["voices"] = await loop.run_in_executor(None, self._piper_local_voices)
        except Exception as e:
            log.warning("Stimmen des lokalen Piper nicht abrufbar: %s", e)
            antwort["voices"], antwort["error"] = [], str(e)[:150]
        # Stimmen des entfernten Piper (GPU-Box). Aelterer Dienst ohne
        # /voices -> leere Liste, die Oberflaeche zeigt dann nur das Textfeld.
        # XTTS-Sprecher (2026-09-27): eigene Aufnahmen + Studio-Stimmen fuer
        # die Auswahlliste "XTTS-Sprecher fuer Robert".
        try:
            xurl = (self.cfg.get("voice", {}).get("xtts_url") or "").strip()
            xbasis = xurl[:-len("/tts")] if xurl.rstrip("/").endswith("/tts") else xurl.rstrip("/")
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as sess:
                async with sess.get(xbasis + "/speakers") as resp:
                    xd = await resp.json() if resp.status == 200 else {}
            antwort["xtts_eigene"] = xd.get("speakers") or []
            # Namen mit Sonderzeichen (alma_maría …) lehnt der Voice-Server ab
            antwort["xtts_studio"] = [n for n in (xd.get("builtin") or [])
                                      if re.fullmatch(r"[a-z0-9_\-]{1,40}", n)]
        except Exception as e:
            log.debug("XTTS-Sprecher nicht abrufbar: %s", e)
            antwort["xtts_eigene"], antwort["xtts_studio"] = [], []
        try:
            antwort["remote"], antwort["remote_default"] = await self._piper_remote_voices()
        except Exception as e:
            log.debug("Stimmen der GPU-Box nicht abrufbar: %s", e)
            antwort["remote"], antwort["remote_error"] = [], str(e)[:150]
        return web.json_response(antwort)

    async def _piper_remote_voices(self) -> tuple[list, str]:
        """(Stimmen, Standardstimme) vom entfernten Piper. Fragt /voices an der
        Basis von voice.remote_url (…/tts -> …/voices)."""
        url = (self.cfg.get("voice", {}).get("remote_url") or "").strip()
        if not url:
            return [], ""
        basis = url.rsplit("/", 1)[0] if url.rstrip("/").endswith("/tts") else url.rstrip("/")
        timeout = aiohttp.ClientTimeout(total=8)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.get(basis + "/voices") as resp:
                if resp.status != 200:
                    return [], ""
                d = await resp.json()
        return (d.get("voices") or []), (d.get("default") or "")

    def _piper_local_voices(self) -> list:
        """Stimmenliste vom lokalen Piper (blockierend -- Executor)."""
        import socket
        host, port, _ = self._piper_local_cfg()
        sock = socket.create_connection((host, port), timeout=10)
        sock.settimeout(10)
        try:
            sock.sendall(b'{"type": "describe"}\n')
            f = sock.makefile("rb")
            head = json.loads(f.readline().decode())
            data = json.loads(f.read(head.get("data_length") or 0).decode())
        finally:
            sock.close()
        out = []
        for prog in data.get("tts") or []:
            for v in prog.get("voices") or []:
                langs = v.get("languages") or ([v["language"]] if v.get("language") else [])
                lang = str(langs[0]) if langs else ""
                out.append({"name": v.get("name"), "lang": lang,
                            "info": v.get("description") or ""})
        # Deutsch zuerst, danach alphabetisch -- die Liste ist lang (150)
        out.sort(key=lambda v: (not v["lang"].lower().startswith("de"), v["name"] or ""))
        return out


    # ── Robert-Gespraechsanalyse (2026-09-17, User-Wunsch) ────────────────
    # Die Debug-Spuren liegen nur im Arbeitsspeicher (80 Stueck, nach jedem
    # Neustart weg). Fuer die Analyse ZURUECKLIEGENDER Gespraeche wird der
    # Verlauf daher aus dem Archiv rekonstruiert: Roberts Sendung plus die
    # Durchsagen davor (Anlass) und danach (Reaktion der Runde).
    _CHAT_CONTEXT_BEFORE_S = 180.0
    _CHAT_CONTEXT_AFTER_S  = 120.0

    async def handle_admin_bot_chats(self, request):
        """GET /api/admin/bot-chats?date=YYYY-MM-DD&limit=N — Roberts
        Sendungen des Tages mit Gespraechskontext aus dem Archiv."""
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        q     = request.rel_url.query
        datum = (q.get("date") or "").strip()
        raumf = (q.get("room") or "").strip()      # Raum-Filter (14.11.)
        limit = int(self._begrenzt("bot_chats", "limit", q.get("limit", 50) or 50))
        name  = (self._bot_cfg().get("name") or "Robert")
        # Alle KI-Funker (seit 2026-10-14 auch Susi), nicht nur Robert
        namen = self._bot_namen_alle()
        loop  = asyncio.get_running_loop()

        def _laden():
            import sqlite3
            conn = sqlite3.connect(str(_archive.DB_PATH))
            conn.row_factory = sqlite3.Row
            platz = ",".join("?" * len(namen))
            rf = " AND room=?" if raumf else ""
            ra = (raumf,) if raumf else ()
            if datum:
                rows = conn.execute(
                    f"SELECT * FROM transmissions WHERE callsign IN ({platz}) "
                    f"AND date(timestamp,'unixepoch','localtime')=?{rf} "
                    "ORDER BY timestamp DESC LIMIT ?", (*namen, datum, *ra, limit)).fetchall()
            else:
                rows = conn.execute(
                    f"SELECT * FROM transmissions WHERE callsign IN ({platz}){rf} "
                    "ORDER BY timestamp DESC LIMIT ?", (*namen, *ra, limit)).fetchall()
            eintraege = [dict(r) for r in rows]
            # Antworten aus dem Protokoll ergaenzen: sie fehlen im Archiv immer
            # dann, wenn Roberts Sendung mit der eines anderen in EINEM
            # Mitschnitt gelandet ist (dichter Funkverkehr) -- siehe
            # _bot_protokoll. Die passende Aufnahme wird ueber die Ueberlappung
            # mit dem Sendefenster gesucht, damit Anhoeren/Pruefen weiter geht.
            for e in self._bot_protokoll_lesen(datum, limit):
                if raumf and e["room"] != raumf:
                    continue
                # Protokoll-ts liegt VOR der Sprachausgabe, der Archiv-Eintrag
                # beginnt erst beim Senden (oft > 5 s spaeter): derselbe Bot
                # irgendwo im Sendefenster ist dieselbe Antwort (04.12.2026).
                if any(x["room"] == e["room"]
                       and (abs(x["timestamp"] - e["ts"]) < 5
                            or (x["callsign"] == (e.get("bot") or name)
                                and e["ts"] - 2 <= x["timestamp"] <= e["ende"]))
                       for x in eintraege):
                    continue        # steht schon als Archiv-Eintrag drin
                treffer = conn.execute(
                    "SELECT id,timestamp,audio_file,duration_s,text FROM transmissions "
                    "WHERE room=? AND timestamp < ? AND timestamp + duration_s > ? "
                    "ORDER BY timestamp", (e["room"], e["ende"], e["ts"])).fetchall()
                auf = max(treffer, key=lambda x: (min(x["timestamp"] + (x["duration_s"] or 0), e["ende"])
                                                  - max(x["timestamp"], e["ts"])), default=None)
                eintraege.append({
                    "id": auf["id"] if auf else None,
                    "timestamp": e["ts"], "room": e["room"], "callsign": e.get("bot") or name,
                    "text": e["text"], "duration_s": round(e["ende"] - e["ts"], 1),
                    "audio_file": auf["audio_file"] if auf else None,
                    "confidence": None,
                    "aus_protokoll": True,
                    "gemischt": bool(auf),   # Aufnahme enthaelt auch andere Sprecher
                    "aufnahme_text": auf["text"] if auf else "",
                    "gehoert": e.get("gehoert", ""),
                })
            eintraege.sort(key=lambda x: x["timestamp"], reverse=True)
            eintraege = eintraege[:limit]
            out = []
            for r in eintraege:
                def _umfeld(a, b, grenze, raum=r["room"], eigen=r["id"]):
                    res = conn.execute(
                        "SELECT id,timestamp,callsign,text,audio_file,duration_s,confidence "
                        "FROM transmissions WHERE room=? AND timestamp>=? AND timestamp<? "
                        "AND id IS NOT ? ORDER BY timestamp", (raum, a, b, eigen)).fetchall()
                    return [dict(x) for x in res][-grenze:] if grenze else [dict(x) for x in res]
                vorher  = _umfeld(r["timestamp"] - self._CHAT_CONTEXT_BEFORE_S, r["timestamp"], 5)
                nachher = _umfeld(r["timestamp"] + (r["duration_s"] or 0),
                                  r["timestamp"] + (r["duration_s"] or 0) + self._CHAT_CONTEXT_AFTER_S, 0)[:3]
                out.append({**r, "vorher": vorher, "nachher": nachher})
            conn.close()
            return out

        try:
            chats = await loop.run_in_executor(None, _laden)
        except Exception as e:
            log.warning("Robert-Gespräche nicht geladen: %s", e)
            return web.json_response({"error": str(e)[:200]}, status=500)
        raeume = sorted({r.name for r in self.rooms.values()} | {c["room"] for c in chats})
        return web.json_response({"name": name, "chats": chats, "raeume": raeume})

    async def handle_admin_bot_prompt(self, request):
        """GET /api/admin/bot-prompt?bot=<id>&room=<raum> -- der komplette
        Prompt, wie er jetzt ans Modell ginge (2026-10-15, User-Wunsch: die
        im Code angehaengten Teile sind im Panel sonst unsichtbar). Ohne
        Websuche (die entsteht erst beim konkreten Spruch). Sendet nichts."""
        _, err = await self._require_admin(request)
        if err:
            return err
        q = request.rel_url.query
        bots = []
        for bid in self._bot_ids():
            tok = self._bot_im(bid)
            try:
                bots.append({"id": bid, "name": self._bot_cfg().get("name") or "Robert"})
            finally:
                _BOT_KONTEXT.reset(tok)
        raeume = sorted(self._room_hist)
        bid = q.get("bot", "")
        if bid not in self._bot_ids():
            bid = ""
        raum = q.get("room", "")
        if raum not in self._room_hist:
            raum = raeume[0] if raeume else ""
        tok, tok_r = self._bot_im(bid), self._raum_setzen(raum)
        try:
            bot = self._bot_cfg()   # mit Raum: Abweichungen je Raum und Gruppe
            # Anker sichern: der Aufruf darf den Prompt-Cache-Anker des
            # echten Funkbetriebs nicht verschieben.
            anker = getattr(self, "_prompt_anker", {})
            alt = anker.get(raum, None) if raum else None
            system, messages = self._bot_build_prompt(
                bot, list(self._room_hist.get(raum, [])), anker_key=raum or None, raum=raum)
            if raum:
                if alt is None:
                    anker.pop(raum, None)
                else:
                    anker[raum] = alt
        finally:
            _BOT_RAUM.reset(tok_r)
            _BOT_KONTEXT.reset(tok)
        return web.json_response({
            "bots": bots, "raeume": raeume, "bot": bid, "room": raum,
            "system": system, "messages": messages,
            "zeichen": len(system) + sum(len(m.get("content") or "") for m in messages),
        })

    async def handle_admin_bot_replay_archive(self, request):
        """POST /api/admin/bot-replay-archive {entry_id, model} — laesst das
        Modell den Gespraechsstand von DAMALS erneut beantworten (aus dem
        Archiv rekonstruiert, sendet nichts). Gegenstueck zu
        handle_admin_debug_replay, das nur frische Spuren aus dem Speicher
        kann."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        try:
            entry_id = int(body.get("entry_id"))
        except (TypeError, ValueError):
            return web.json_response({"error": "entry_id fehlt/ungültig"}, status=400)
        model    = (body.get("model") or "").strip()
        provider = (body.get("provider") or "").strip().lower()
        loop  = asyncio.get_running_loop()
        eintrag = await loop.run_in_executor(None, _archive.get_entry, entry_id)
        if not eintrag:
            return web.json_response({"error": "Eintrag nicht gefunden"}, status=404)

        def _verlauf():
            import sqlite3
            conn = sqlite3.connect(str(_archive.DB_PATH)); conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT timestamp,callsign,text FROM transmissions WHERE room=? "
                "AND timestamp>=? AND timestamp<? AND text<>'' ORDER BY timestamp",
                (eintrag["room"], eintrag["timestamp"] - self._CHAT_CONTEXT_BEFORE_S,
                 eintrag["timestamp"])).fetchall()
            conn.close()
            return [dict(r) for r in rows]

        rows = await loop.run_in_executor(None, _verlauf)
        if not rows:
            return web.json_response({"error": "kein Gesprächskontext im Archiv"}, status=404)
        # Mit dem Bot nachspielen, der damals gesendet hat (Susi mit ihrer
        # Persona); fremde Rufzeichen -> Robert.
        # body.bot kommt von der Analyse-Seite (Protokoll-Eintraege haengen an
        # gemischten Aufnahmen mit fremdem Rufzeichen).
        wer = str(body.get("bot") or eintrag.get("callsign") or "")
        tok = self._bot_im(self._bot_id_von_name(wer) or "")
        try:
            return await self._bot_replay_archiv(eintrag, rows, model, provider)
        finally:
            _BOT_KONTEXT.reset(tok)

    # Nachspielen mit gewaehltem Anbieter (Mistral seit 05.11.2026)
    _REPLAY_MODELL_FELD = {"ollama": "ollama_model", "gemini": "gemini_model",
                           "mistral": "mistral_model", "ollama_cloud": "ollama_cloud_model",
                           "grok": "grok_model", "openrouter": "openrouter_model",
                           "openai": "openai_model", "anthropic": "anthropic_model"}
    _REPLAY_ANBIETER = tuple(_REPLAY_MODELL_FELD)
    # Vorschlaege fuer die Anbieter ohne Modell-Abfrage (Auswahl fuer das Nachspielen)
    _REPLAY_VORSCHLAEGE = {
        "grok": ("grok-4-fast-non-reasoning", "grok-4-fast-reasoning", "grok-3-mini"),
        "openrouter": ("google/gemma-4-31b-it:free", "nvidia/nemotron-3-super-120b-a12b:free",
                       "meta-llama/llama-3.3-70b-instruct:free"),
        "openai": ("gpt-5-mini", "gpt-5-nano", "gpt-5"),
        "anthropic": ("claude-haiku-5-5", "claude-sonnet-5-5"),
    }

    # Antwortzeiten je Anbieter (15.12.): Eine einzelne 10-s-Antwort von Gemini
    # liess Robert auf ein veraltetes Thema antworten. Jeder Modellaufruf (je Stufe
    # der Kette) wird mit Anbieter, Modell, Dauer und Erfolg protokolliert, die
    # Auswertung steht im Admin unter KI-Dienste.
    _LLM_ZEITEN_MAX = 20000

    def _llm_zeit_merken(self, anbieter: str, modell: str, dt: float, ok: bool, fehler: str = "") -> None:
        try:
            pfad = _DATEN / "llm_zeiten.jsonl"
            zeile = json.dumps({"ts": round(time.time(), 1), "a": anbieter, "m": modell or "",
                                "dt": round(dt, 2), "ok": bool(ok), "f": fehler[:60]},
                               ensure_ascii=False)
            n = getattr(self, "_llm_zeiten_n", None)
            if n is None:
                try:
                    n = sum(1 for _ in open(pfad, "rb"))
                except OSError:
                    n = 0
            if n > self._LLM_ZEITEN_MAX:
                zeilen = pfad.read_text(encoding="utf-8").splitlines()[-self._LLM_ZEITEN_MAX // 2:]
                pfad.write_text("\n".join(zeilen) + "\n", encoding="utf-8")
                n = len(zeilen)
            with open(pfad, "a", encoding="utf-8") as f:
                f.write(zeile + "\n")
            self._llm_zeiten_n = n + 1
        except Exception as e:
            log.warning("LLM-Zeit nicht protokolliert: %s", e)

    async def handle_admin_llm_zeiten(self, request):
        """GET ?tage=3: je Anbieter/Modell Anzahl, Erfolgsquote, Median, 95. Perzentil, Maximum;
        dazu die langsamsten und fehlgeschlagenen Aufrufe der letzten Tage."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            tage = max(1, min(30, int(request.query.get("tage", "3"))))
        except ValueError:
            tage = 3
        grenze = time.time() - tage * 86400
        zeilen = []
        try:
            for l in open(_DATEN / "llm_zeiten.jsonl", encoding="utf-8"):
                try:
                    z = json.loads(l)
                except ValueError:
                    continue
                if z.get("ts", 0) >= grenze:
                    zeilen.append(z)
        except OSError:
            pass
        je: dict = {}
        for z in zeilen:
            je.setdefault((z["a"], z.get("m", "")), []).append(z)

        def pz(werte, q):
            werte = sorted(werte)
            return werte[min(len(werte) - 1, int(q * len(werte)))] if werte else 0.0
        stat = []
        for (a, m), l in sorted(je.items()):
            gut = [x["dt"] for x in l if x.get("ok")]
            stat.append({"anbieter": self._KETTE_NAME.get(a, a), "id": a, "modell": m, "n": len(l),
                         "ok": round(100 * len(gut) / len(l)), "median": round(pz(gut, .5), 1),
                         "p95": round(pz(gut, .95), 1), "max": round(max(gut, default=0.0), 1),
                         "ueber10": sum(1 for x in gut if x > 10)})
        auff = sorted((x for x in zeilen if not x.get("ok") or x["dt"] > 8), key=lambda x: -x["ts"])[:15]
        for x in auff:
            x["zeit"] = datetime.fromtimestamp(x["ts"]).strftime("%d.%m. %H:%M:%S")
            x["anbieter"] = self._KETTE_NAME.get(x["a"], x["a"])
        return web.json_response({"tage": tage, "statistik": stat, "auffaellig": auff})

    _OR_GRATIS = (0.0, [])
    _OR_ALLE: set = set()

    async def _openrouter_modell_pruefen(self, model: str) -> str:
        """Vor dem Aufruf: gibt es das eingestellte OpenRouter-Modell noch?
        Gratis-Modelle verschwinden oft (dann HTTP 404/400 und Robert schweigt).
        Fehlt ein ':free'-Modell im Katalog, nimmt der Aufruf ein aktuelles
        Gratis-Modell, bevorzugt vom selben Hersteller. Bezahlte Modelle bleiben
        unangetastet. Die Liste liegt 1 h im Speicher; ist sie veraltet, wird sie
        im Hintergrund erneuert, die Antwort wartet nicht darauf."""
        t, liste = self._OR_GRATIS
        if time.time() - t >= 3600:
            if not liste:
                await self._openrouter_gratis()        # erster Aufruf nach Start
            else:
                asyncio.create_task(self._openrouter_gratis())
            t, liste = self._OR_GRATIS
        if not liste or not self._OR_ALLE or model in self._OR_ALLE or not model.endswith(":free"):
            return model
        hersteller = model.split("/", 1)[0]
        ersatz = next((m for m in liste if m.split("/", 1)[0] == hersteller), liste[0])
        log.warning("KI-Funker: OpenRouter-Modell %s gibt es nicht mehr -- nehme %s "
                    "(bitte in der Konfiguration ersetzen)", model, ersatz)
        try:
            asyncio.create_task(self._or_fehlt_melden(model, ersatz, liste))
        except Exception as e:
            log.warning("OpenRouter-Meldung nicht gestartet: %s", e)
        return ersatz

    async def _or_fehlt_melden(self, alt: str, ersatz: str, liste: list):
        """Telegram: das eingestellte OpenRouter-Modell gibt es nicht mehr; die
        aktuellen Gratis-Modelle kommen als Tasten, ein Druck stellt um (17.12.).
        Je fehlendem Modell hoechstens alle 6 Stunden. Tasten nur, wenn die
        Telegram-Steuerung an ist (sonst wuerde niemand den Druck auswerten)."""
        c = (self.cfg.get("voice") or {}).get("benachrichtigung") or {}
        tg = c.get("telegram") or {}
        if not c.get("enabled") or not tg.get("enabled") or not tg.get("token") or not tg.get("chat_id"):
            return
        if "stoerung" not in (c.get("bei") or ["aus", "an", "stoerung", "behoben"]):
            return
        gemeldet = self.__dict__.setdefault("_or_gemeldet", {})
        if time.time() - gemeldet.get(alt, 0) < 6 * 3600:
            return
        gemeldet[alt] = time.time()
        wahl = [m for m in liste if m != ersatz][:7]
        wahl = [ersatz] + wahl if ersatz else wahl
        self._or_wahl = {"alt": alt, "liste": wahl, "ts": time.time()}
        text = (f"⚠️ OpenRouter: das Modell {alt} gibt es nicht mehr. "
                f"Bis zur Umstellung nimmt der KI-Funker {ersatz}.")
        body = {"chat_id": tg["chat_id"], "text": text}
        if self._tg_konfig() and wahl:
            body["text"] += "\n\nNeues Modell wählen:"
            body["reply_markup"] = {"inline_keyboard":
                                    [[{"text": m, "callback_data": f"orm:{i}"}] for i, m in enumerate(wahl)]}
        basis = (tg.get("api_url") or "https://api.telegram.org").rstrip("/")
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                async with sess.post(f"{basis}/bot{tg['token']}/sendMessage", json=body) as r:
                    if r.status != 200:
                        log.warning("OpenRouter-Meldung Telegram: HTTP %s", r.status)
                    else:
                        log.info("OpenRouter-Meldung Telegram gesendet (%s fehlt)", alt)
        except Exception as e:
            log.warning("OpenRouter-Meldung Telegram fehlgeschlagen: %s", type(e).__name__)

    def _or_modell_setzen(self, alt: str, neu: str) -> str:
        """Ersetzt das OpenRouter-Modell `alt` durch `neu` (voice.bot und weitere
        Funker: openrouter_model und Ketten-Stufen). Ist `alt` nirgends eingetragen,
        wird openrouter_model des Hauptfunkers gesetzt. Fehlertext oder ""."""
        def _setzen(voice: dict) -> None:
            ziele = [voice.setdefault("bot", {})] + [b for b in voice.get("bots_weitere") or []
                                                    if isinstance(b, dict)]
            getroffen = False
            for z in ziele:
                if z.get("openrouter_model") == alt:
                    z["openrouter_model"] = neu
                    getroffen = True
                for st in z.get("kette") or []:
                    if isinstance(st, dict) and st.get("anbieter") == "openrouter" and st.get("modell") == alt:
                        st["modell"] = neu
                        getroffen = True
            if not getroffen:
                ziele[0]["openrouter_model"] = neu
        _setzen(self.cfg.setdefault("voice", {}))
        return self._voice_auf_platte(_setzen)

    async def _openrouter_gratis(self) -> list:
        """Aktuelle Gratis-Textmodelle von OpenRouter (die Liste wechselt oft;
        die Modellliste ist oeffentlich, ein Schluessel ist dafuer nicht noetig).
        1 Stunde im Speicher gehalten; bei Fehler leer -> feste Vorschlaege."""
        t, liste = self._OR_GRATIS
        if liste and time.time() - t < 3600:
            return liste
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as sess:
                async with sess.get("https://openrouter.ai/api/v1/models") as resp:
                    daten = (await resp.json()).get("data") or []
            jetzt = datetime.now().strftime("%Y-%m-%d")
            ids = [m["id"] for m in daten
                   if isinstance(m, dict) and str(m.get("id", "")).endswith(":free")
                   and not str(m["id"]).startswith("~")
                   # reine Werkzeug-Modelle (antworten nur mit Tool-Aufrufen, 17.12.
                   # HTTP 400 "requires a non-empty 'tools' array") und Waechter
                   and not re.search(r"toolcall|guard|embed", str(m["id"]), re.I)
                   and "text" in ((m.get("architecture") or {}).get("output_modalities") or [])
                   and not (m.get("expiration_date") and str(m["expiration_date"]) < jetzt)]
            ids.sort(key=lambda i: (not i.startswith("google/gemma"), i))
            if ids:
                TXServer._OR_GRATIS = (time.time(), ids)
                TXServer._OR_ALLE = {str(m.get("id")) for m in daten if isinstance(m, dict)}
                return ids
        except Exception as e:
            log.warning("OpenRouter-Modellliste nicht geladen: %s", e)
        return liste

    async def handle_admin_replay_anbieter(self, request):
        """GET: weitere Anbieter fuer das Modell-Dropdown des Nachspielens
        (nur solche mit hinterlegtem API-Schluessel), je mit dem eingestellten
        Modell zuerst."""
        _, err = await self._require_admin(request)
        if err:
            return err
        bot = self._bot_cfg()
        out = []
        for a in ("grok", "openrouter", "openai", "anthropic"):
            if not (bot.get(self._KETTE_SCHLUESSEL[a]) or "").strip():
                continue
            aktuell = self._kette_modell(bot, a)
            vorschlaege = self._REPLAY_VORSCHLAEGE[a]
            if a == "openrouter":
                vorschlaege = await self._openrouter_gratis() or vorschlaege
            modelle = [aktuell] + [m for m in vorschlaege if m != aktuell]
            out.append({"id": a, "name": self._KETTE_NAME[a]
                        + (" – kostet API-Guthaben" if a == "anthropic" else ""),
                        "models": [m for m in modelle if m]})
        return web.json_response({"anbieter": out})
    # Fest, weil im Gratis-Zugang nur diese Chat-Modelle Anfragen erlauben
    _MISTRAL_REPLAY_MODELLE = ("ministral-14b-latest", "ministral-14b-latest", "ministral-8b-latest")

    async def _bot_replay_archiv(self, eintrag, rows, model, provider):
        name = self._bot_cfg().get("name") or "Robert"
        hist = [(r["timestamp"], f"{name} (du)" if r["callsign"] == name else (r["callsign"] or "Funker"),
                 r["text"]) for r in rows]
        bot = dict(self._bot_cfg())
        # Anbieter waehlbar (2026-09-17): vorher konnte nur das Ollama-Modell
        # getauscht werden, obwohl Gemini konfiguriert ist und antwortet.
        if provider in self._REPLAY_ANBIETER:
            bot["provider"] = provider
        if model:
            bot[self._REPLAY_MODELL_FELD.get(bot.get("provider") or "ollama", "ollama_model")] = model
        t0 = time.time()
        answer, raw = await self._bot_ollama(
            bot, hist, with_raw=True,
            force_model=bool(model) and (bot.get("provider") or "ollama") == "ollama",
            jetzt_ts=float(eintrag["timestamp"]) + 3)   # Uhrzeit von damals, nicht von jetzt
        # Stimmungs-Markierung wie im Funkbetrieb abtrennen (2026-09-25: die
        # Analyse-Seite zeigte "[neutral] Stimmt, ..." roh an).
        answer, stimmung = self._emotion_abtrennen(answer or "", bot)
        return web.json_response({
            "provider": bot.get("provider") or "ollama",
            "damals": eintrag.get("text", ""),
            "jetzt": answer.strip() or "SKIP", "stimmung": stimmung, "raw": raw,
            "model": bot.get(self._REPLAY_MODELL_FELD.get(bot.get("provider") or "ollama", "ollama_model")),
            "seconds": round(time.time() - t0, 1),
            "kontext": [{"wer": w, "text": t} for _ts, w, t in hist],
        })

    # Transkript gegenpruefen: dieselbe Aufnahme durch mehrere Whisper-Quellen
    # (User-Wunsch 2026-09-17). Gemessen auf dem Pi: GPU-Box 0.5s,
    # lokal tiny 2.2s, base 3.4s, small 10.5s. Eigener Modell-Zwischenspeicher,
    # damit der globale in frn_transcription (Live-Fallback) unberuehrt bleibt.
    # "gemini" (2026-09-17): unabhaengige zweite Meinung ohne Whisper. Gemessen:
    # sauberer Clip #23120 korrekt (1.1s), verrauschter #23415 ehrlich
    # "[unverständlich]", wo Whisper dreimal Verschiedenes geraten hatte.
    _WHISPER_QUELLEN = ("remote", "tiny", "base", "small", "medium", "gemini", "mistral")
    _GEMINI_TRANSKRIPT_PROMPT = (
        "Transkribiere diese Aufnahme aus dem deutschen CB-Funk wortgetreu. "
        "Gib nur den gesprochenen Text aus, ohne Kommentar. Ist nichts "
        "verständlich, gib genau [unverständlich] aus.")
    _vergleich_modelle: dict = {}

    def _transkribiere_lokal(self, quelle: str, wav_path: str, sprache: str = "de") -> str:
        """Nur die lokalen Modellgroessen -- die GPU-Box laeuft ueber die
        regulaere transcribe_wav (async, mit denselben Filtern wie live)."""
        from faster_whisper import WhisperModel
        modell = self._vergleich_modelle.get(quelle)
        if modell is None:
            modell = WhisperModel(quelle, device="cpu", compute_type="int8")
            self._vergleich_modelle[quelle] = modell
        segmente, _info = modell.transcribe(wav_path, language=sprache)
        return "".join(s.text for s in segmente).strip()

    # Lite gibt bei schwierigem Funk zu frueh auf (#23467/#23462/#23461:
    # "[unverständlich]", flash-latest schrieb sie ab) -- daher erst das
    # groessere Modell, bei Ueberlast (503 im Gratis-Kontingent haeufig) oder
    # Timeout das konfigurierte.
    _GEMINI_TRANSKRIPT_MODELL = "gemini-flash-latest"

    async def _transkribiere_gemini_mit_ausweich(self, opus_path: Path):
        """Liefert (text, modell)."""
        bot = (self.cfg.get("voice", {}) or {}).get("bot", {}) or {}
        modelle = [self._GEMINI_TRANSKRIPT_MODELL]
        key = (bot.get("gemini_api_key") or "").strip()
        if key:
            for m in await self._gemini_modellkette(bot, key):
                if m not in modelle:
                    modelle.append(m)
        elif (bot.get("gemini_model") or "gemini-flash-lite-latest") not in modelle:
            modelle.append(bot.get("gemini_model") or "gemini-flash-lite-latest")
        fehler = None
        for modell in modelle[:self._GEMINI_MAX_VERSUCHE + 1]:
            try:
                return await self._transkribiere_gemini(opus_path, modell), modell
            except Exception as e:
                fehler = e
                log.info("Gemini-Transkript %s fehlgeschlagen: %s", modell,
                         str(e) or type(e).__name__)
                if "HTTP 404" in str(e):
                    self._gemini_tot[modell] = time.time()
        raise fehler

    async def _transkribiere_gemini(self, opus_path: Path, model: str = "") -> str:
        """Schickt die Opus-Datei direkt an Gemini (Modell/Schluessel aus der
        KI-Funker-Konfiguration). Fehler werden als Exception gemeldet, damit
        sie in der Vergleichsliste sichtbar sind statt als leerer Text."""
        bot = (self.cfg.get("voice", {}) or {}).get("bot", {}) or {}
        key = (bot.get("gemini_api_key") or "").strip()
        if not key:
            raise RuntimeError("kein gemini_api_key gesetzt")
        model = model or bot.get("gemini_model") or "gemini-flash-lite-latest"
        daten = base64.b64encode(opus_path.read_bytes()).decode("ascii")
        body = {"contents": [{"parts": [
                    {"text": self._GEMINI_TRANSKRIPT_PROMPT},
                    {"inline_data": {"mime_type": "audio/ogg", "data": daten}}]}],
                "generationConfig": {"temperature": 0}}
        url = ("https://generativelanguage.googleapis.com/v1beta/models/"
               f"{model}:generateContent")
        timeout = aiohttp.ClientTimeout(total=45)
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(url, json=body,
                                 headers={"x-goog-api-key": key}) as resp:
                data = await resp.json(content_type=None)
                if resp.status != 200:
                    msg = (data.get("error", {}) or {}).get("message", "")
                    raise RuntimeError(f"Gemini HTTP {resp.status}: {str(msg)[:100]}")
        cands = data.get("candidates") or []
        if not cands:
            raise RuntimeError("Gemini lieferte keine Antwort")
        parts = (cands[0].get("content", {}) or {}).get("parts", []) or []
        return "".join(p.get("text", "") for p in parts).strip()

    def _transkribiere_voxtral(self, wav_path: str):
        """Voxtral (Mistral) fuer den Vergleich, ROH -- ohne die Filter des
        Live-Ausweichs, damit man sieht, was Voxtral wirklich liefert.
        Liefert (text, modell)."""
        import requests
        key = ((self.cfg.get("voice", {}) or {}).get("bot", {}) or {}).get("mistral_api_key", "").strip()
        if not key:
            raise RuntimeError("kein mistral_api_key gesetzt")
        modell = ((self.cfg.get("whisper", {}) or {}).get("ausweich_modell")
                  or "voxtral-mini-transcribe-3").strip()
        for versuch in range(2):
            with open(wav_path, "rb") as f:
                r = requests.post("https://api.mistral.ai/v1/audio/transcriptions",
                                  headers={"Authorization": f"Bearer {key}"},
                                  files={"file": ("a.wav", f, "audio/wav")},
                                  data={"model": modell, "language": "de"}, timeout=60)
            if r.status_code == 429 and not versuch:
                time.sleep(3)
                continue
            break
        if r.status_code != 200:
            raise RuntimeError(f"Mistral HTTP {r.status_code}: {r.text[:100]}")
        return (r.json().get("text") or "").strip(), modell

    async def handle_admin_transcribe_compare(self, request):
        """POST /api/admin/transcribe-compare {entry_id, sources:[…]} —
        transkribiert eine Archiv-Aufnahme erneut ueber mehrere Quellen und
        liefert sie neben dem gespeicherten Text zum Vergleich."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        try:
            entry_id = int(body.get("entry_id"))
        except (TypeError, ValueError):
            return web.json_response({"error": "entry_id fehlt/ungültig"}, status=400)
        quellen = [q for q in (body.get("sources") or ["remote", "base"])
                   if q in self._WHISPER_QUELLEN]
        if not quellen:
            return web.json_response({"error": "keine gültige Quelle"}, status=400)
        loop = asyncio.get_running_loop()
        eintrag = await loop.run_in_executor(None, _archive.get_entry, entry_id)
        if not eintrag or not eintrag.get("audio_file"):
            return web.json_response({"error": "Eintrag/Aufnahme nicht gefunden"}, status=404)
        opus = _archive.AUDIO_DIR / eintrag["audio_file"]
        if not opus.exists():
            return web.json_response({"error": "Audio-Datei fehlt"}, status=404)
        # 16 kHz statt der 8 kHz aus _archive_entry_wav: Whisper rechnet intern
        # mit 16 kHz, mit 8-kHz-Material fallen die lokalen Modelle deutlich ab
        # (2026-09-17 gemessen: base lieferte voellig anderen Text).
        import tempfile
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
            wav_path = tmp.name
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-i", str(opus), "-ar", "16000", "-ac", "1", wav_path,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        await proc.wait()
        if proc.returncode != 0:
            try:
                os.unlink(wav_path)
            except OSError:
                pass
            return web.json_response({"error": "Audio-Konvertierung fehlgeschlagen"}, status=500)
        ergebnisse = []
        try:
            for quelle in quellen:
                t0 = time.time()
                modell = ""
                try:
                    if quelle == "remote":
                        if not _TRANSCRIPTION_AVAILABLE:
                            raise RuntimeError("Transkription nicht verfügbar")
                        text = await transcribe_wav(wav_path, "medium", "de")
                    elif quelle == "gemini":
                        text, modell = await self._transkribiere_gemini_mit_ausweich(opus)
                    elif quelle == "mistral":
                        text, modell = await loop.run_in_executor(
                            None, self._transkribiere_voxtral, wav_path)
                    else:
                        text = await loop.run_in_executor(
                            None, self._transkribiere_lokal, quelle, wav_path)
                    nr = sum(1 for e in ergebnisse if e["quelle"] == quelle) + 1
                    ergebnisse.append({"quelle": quelle, "lauf": nr, "text": text,
                                       "modell": modell,
                                       "sekunden": round(time.time() - t0, 1)})
                except Exception as e:
                    # Timeouts haben keinen Meldungstext -- dann den Typ zeigen
                    ergebnisse.append({"quelle": quelle, "text": "",
                                       "fehler": (str(e) or type(e).__name__)[:150],
                                       "sekunden": round(time.time() - t0, 1)})
        finally:
            try:
                os.unlink(wav_path)
            except OSError:
                pass
        # Uebereinstimmung der Laeufe = Verlaesslichkeitsmass. Whisper ist bei
        # unverstaendlichem Funk nicht deterministisch: derselbe Clip lieferte
        # am 2026-09-17 in drei Laeufen der GPU-Box drei voellig verschiedene
        # Texte -- dann ist das Transkript geraten, nicht gehoert.
        texte = [e["text"] for e in ergebnisse if e.get("text")]
        paare = [difflib.SequenceMatcher(None, a.lower(), b.lower(), autojunk=False).ratio()
                 for i, a in enumerate(texte) for b in texte[i + 1:]]
        uebereinstimmung = round(100 * sum(paare) / len(paare)) if paare else None
        if uebereinstimmung is None:
            urteil = "kein Ergebnis"
        elif uebereinstimmung >= 80:
            urteil = "verlaesslich"
        elif uebereinstimmung >= 50:
            urteil = "teilweise verlässlich"
        else:
            urteil = "unverlässlich -- Quellen widersprechen sich"
        return web.json_response({
            "entry_id": entry_id, "gespeichert": eintrag.get("text", ""),
            "dauer_s": eintrag.get("duration_s"), "ergebnisse": ergebnisse,
            "uebereinstimmung": uebereinstimmung, "urteil": urteil,
        })

    # Pegel-Angleichung fuer Web-Sendungen (2026-09-14). Gemessen: ueber das
    # Tablet kam der User Faktor 3.2 (10 dB) leiser rein als Sprueche ueber
    # Funk -- Sprach-RMS roh ~1280 gegen ~4145 im Median von 40 Aufnahmen.
    # Grund: am Funkgeraet macht der Mikrofonverstaerker den Pegel, der
    # Browser liefert dagegen nur, was das Mikrofon hergibt (autoGainControl
    # ist in den getUserMedia-Constraints der TX-Seite nicht gesetzt).
    # Bewusst auf den SPRACH-DURCHSCHNITT geregelt statt auf Peak: Funkaudio
    # ist komprimiert (niedriger Crest-Faktor), Mikrofonaudio hat einzelne
    # Spitzen bei niedrigem Schnitt -- eine Peak-Regelung wuerde deutlich zu
    # leise bleiben. Ziel knapp UNTER dem Funk-Median, damit niemand lauter
    # reinkommt als die anderen (Uebersteuerung klingt schlechter als etwas
    # zu leise -- siehe Repeater-Pegel-Aktion im August).
    _TX_AGC_TARGET_RMS = 4000.0
    _TX_AGC_MAX_GAIN   = 6.0
    _TX_AGC_FLOOR_RMS  = 250.0          # darunter Ruhe/Rauschen -> Gain halten
    _TX_AGC_LIMIT      = 0.92 * 32767   # harter Begrenzer gegen Clipping

    def _tx_agc(self, state: dict, x):
        """Regelt einen PCM-Block (float32, 8 kHz) auf Funk-Lautstaerke.
        state haelt den Gain ueber die Bloecke hinweg (pro WS-Verbindung),
        damit der Pegel nicht innerhalb eines Satzes pumpt."""
        cfg = (self.cfg.get("voice", {}) or {}).get("tx_agc", {}) or {}
        if not cfg.get("enabled", True) or not x.size:
            return x
        target = float(cfg.get("target_rms", self._TX_AGC_TARGET_RMS))
        max_g  = float(cfg.get("max_gain", self._TX_AGC_MAX_GAIN))
        g = state.get("gain", 1.0)
        rms = float(np.sqrt(np.mean(x * x)))
        if rms > self._TX_AGC_FLOOR_RMS:
            want = min(max(target / rms, 1.0), max_g)
            g += 0.25 * (want - g)      # langsam nachfuehren statt springen
            state["gain"] = g
        y = x * g
        peak = float(np.max(np.abs(y)))
        if peak > self._TX_AGC_LIMIT:
            y = y * (self._TX_AGC_LIMIT / peak)
        return y

    def _user_tx_lock(self, email: str) -> asyncio.Lock:
        lock = self._user_tx_locks.get(email)
        if lock is None:
            lock = asyncio.Lock()
            self._user_tx_locks[email] = lock
        return lock

    async def _resolve_user_tx_conn(self, user_key, frn_email: str, frn_password: str,
                                    room: "FRNTXRoom", callsign: str, info: dict) -> "FRNTXRoom | None":
        """Liefert die persoenliche FRN-TX-Verbindung eines Users fuer ein
        Raum (email+mount), legt bei Bedarf eine neue an -- gemeinsame
        Logik fuer PTT_START/PLAY_CLIP/SPEAK_VOICE (war 3x fast identisch
        dupliziert). None, wenn keine FRN-Zugangsdaten vorhanden sind oder
        der Verbindungsaufbau fehlschlaegt; Aufrufer faellt dann auf die
        Stream-eigene Verbindung (room) zurueck.

        Serialisiert ueber _user_tx_lock(frn_email): ohne das konnten zwei
        gleichzeitige Aktionen desselben Users (zwei Tabs/Raeume, oder ein
        gleichzeitiger Logout) sich die gerade aufgebaute bzw. AKTIV
        SENDENDE Verbindung des jeweils anderen wegreissen -- eine
        Race Condition ueber self._user_tx_conns, die vorher an jeder der
        drei Kopien einzeln haette gefixt werden muessen (2026-08-19
        Review-Fund)."""
        if not (frn_email and frn_password):
            return None
        async with self._user_tx_lock(frn_email):
            existing = self._user_tx_conns.get(user_key)
            if existing and existing._connected:
                return existing
            # Verbindungen für andere Räume (gleiche Email) trennen
            for k in list(self._user_tx_conns):
                if k[0] == frn_email and k != user_key:
                    old = self._user_tx_conns.pop(k)
                    try:
                        await old.disconnect()
                    except Exception:
                        pass
                    log.info("[%s] User-TX anderer Raum getrennt: %s", room.name, k[1])
            for attempt in range(4):
                try:
                    conn = FRNTXRoom(
                        name=room.name,
                        frn_server=room.server,
                        frn_port=room.port,
                        email=frn_email,
                        password=frn_password,
                        callsign=callsign,
                    )
                    await conn.ensure_connected()
                    self._user_tx_conns[user_key] = conn
                    log.info("[%s] User-TX verbunden: %s (%s)", room.name, info["user"], callsign)
                    return conn
                except Exception as e:
                    if "BLOCK" in str(e) and attempt < 3:
                        log.info("[%s] AL=BLOCK — warte 8s (Versuch %d/4)", room.name, attempt + 1)
                        await asyncio.sleep(8)
                    else:
                        log.warning("[%s] User-TX fehlgeschlagen (%s) — Fallback", room.name, e)
                        return None
        return None

    async def _disconnect_user_tx(self, email: str):
        """Trennt alle persistenten User-TX-Verbindungen für eine E-Mail-Adresse."""
        async with self._user_tx_lock(email):
            to_del = [k for k in self._user_tx_conns if k[0] == email]
            for k in to_del:
                conn = self._user_tx_conns.pop(k)
                try:
                    await conn.disconnect()
                except Exception:
                    pass

    def _validate_token(self, token: str) -> dict | None:
        info = self.tokens.get(token)
        if not info:
            return None
        if time.time() > info["expires"]:
            del self.tokens[token]
            self._save_tokens()
            return None
        # Geloeschte Nutzer verlieren den Zugang, herabgestufte Admins die
        # Admin-Rechte -- auch mit Tokens von vor der Aenderung (2026-10-19).
        user = self.users.get(info.get("user", ""))
        if user is None:
            del self.tokens[token]
            self._save_tokens()
            return None
        if info.get("is_admin") and not user.get("is_admin"):
            info["is_admin"] = False
        # Sliding window — Token bei jeder Nutzung verlängern
        info["expires"] = time.time() + self.TOKEN_LIFETIME
        return info

    @staticmethod
    def _token_from(request) -> str:
        """Token aus X-Token-Header (bevorzugt) oder WS-Subprotocol holen.

        Tokens gehören NICHT in die URL: Query-Params landen im Traefik-
        Access-Log. Browser-WebSockets können keine Header setzen — dort
        schickt das Frontend das Token als Subprotocol 'frn.token.<hex>'.
        Der Query-Param bleibt als Legacy-Fallback (alte offene Tabs).
        """
        tok = request.headers.get("X-Token", "")
        if tok:
            return tok
        for p in request.headers.get("Sec-WebSocket-Protocol", "").split(","):
            p = p.strip()
            if p.startswith("frn.token."):
                return p[len("frn.token."):]
        return request.rel_url.query.get("token", "")

    def _client_ip(self, request) -> str:
        """Echte Client-IP: hinter Traefik ist request.remote nur die
        Docker-Gateway-IP — die echte IP steht in X-Forwarded-For. Nur dem
        LETZTEN Eintrag trauen (den haengt Traefik an) und nur, wenn die
        Anfrage aus dem eigenen Netz kommt -- den ersten Eintrag setzt der
        Client selbst (2026-10-19 Review-Fund: Rate-Limit umgehbar)."""
        remote = request.remote or "?"
        xff = request.headers.get("X-Forwarded-For", "")
        if xff:
            try:
                intern = ipaddress.ip_address(remote).is_private
            except ValueError:
                intern = False
            if intern:
                return xff.split(",")[-1].strip() or remote
        return remote

    def _mqtt_cfg(self) -> dict | None:
        """MQTT-Zugangsdaten aus config.ini [transcription] (gleiche Quelle wie
        die Transkription — kein doppeltes Passwort). Einmal gecacht."""
        if hasattr(self, "_mqtt_cfg_cache"):
            return self._mqtt_cfg_cache
        cfg = None
        try:
            import configparser
            ini = _DATEN / "config.ini"
            if ini.exists():
                cp = configparser.ConfigParser()
                cp.read(ini)
                if cp.has_section("transcription") and cp.has_option("transcription", "mqtt_broker"):
                    t = cp["transcription"]
                    cfg = {
                        "broker":   t.get("mqtt_broker", "localhost"),
                        "port":     t.getint("mqtt_port", 1883),
                        "user":     t.get("mqtt_user", ""),
                        "password": t.get("mqtt_password", ""),
                        "prefix":   t.get("mqtt_topic_prefix", "Home/FRN").rstrip("/"),
                    }
        except Exception as e:
            log.warning("MQTT-Config lesen fehlgeschlagen: %s", e)
        self._mqtt_cfg_cache = cfg
        return cfg

    async def _notify_new_user(self, username: str, callsign: str, ip: str, how: str):
        """Bei Neuanmeldung eine MQTT-Nachricht auf <prefix>/new_login posten.
        Nicht-blockierend (Publish läuft im ThreadPool). Fehler werden nur
        geloggt — eine Anmeldung darf daran nie scheitern."""
        m = self._mqtt_cfg()
        if not m:
            return
        try:
            import paho.mqtt.publish as publish
            payload = json.dumps({
                "user":     username,
                "callsign": callsign,
                "ip":       ip,
                "auth":     how,   # "local" | "frn"
                "time":     time.strftime("%Y-%m-%d %H:%M:%S"),
            }, ensure_ascii=False)
            topic = f"{m['prefix']}/new_login"
            auth  = {"username": m["user"], "password": m["password"]} if m["user"] else None
            loop  = asyncio.get_running_loop()
            await loop.run_in_executor(
                None,
                lambda: publish.single(topic, payload=payload, hostname=m["broker"],
                                       port=m["port"], auth=auth, qos=0, retain=False))
            log.info("Neuanmeldung gemeldet → MQTT %s: %s (%s)", topic, username, ip)
        except Exception as e:
            log.warning("Neuanmeldung-MQTT fehlgeschlagen: %s", e)

    # ── FRN authentication ─────────────────────────────────────────────────

    async def _fetch_frn_networks(self, email: str, password: str) -> list:
        """Connect to FRN server and return list of available room names.

        After the text-mode CT/AL handshake the server sends a binary stream.
        We watch for MARKER_NETWORKS (0x05) and parse the count + N name lines.
        """
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.args.frn_server, self.args.frn_port),
                timeout=5.0,
            )
        except Exception as e:
            log.warning("FRN discover: connection failed: %s", e)
            return []

        inbuf: bytes = b""

        async def read_more(timeout=1.0):
            nonlocal inbuf
            try:
                chunk = await asyncio.wait_for(reader.read(4096), timeout=timeout)
                if chunk:
                    inbuf += chunk
                    return True
            except asyncio.TimeoutError:
                pass
            return False

        async def get_line(timeout=3.0):
            nonlocal inbuf
            loop     = asyncio.get_event_loop()
            deadline = loop.time() + timeout
            while True:
                idx = inbuf.find(b"\r\n")
                if idx >= 0:
                    line = inbuf[:idx].decode(errors="replace")
                    inbuf = inbuf[idx + 2:]
                    return line
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return None
                await read_more(timeout=min(remaining, 0.5))

        try:
            ct = (
                f"CT:"
                f"<VX>{FRN_PROTO_VERSION}</VX>"
                f"<EA>{email}</EA>"
                f"<PW>{password}</PW>"
                f"<ON>{email.split('@')[0][:8].upper()}</ON>"
                f"<CL>{FRN_TYPE_PC_ONLY}</CL>"
                f"<BC>0</BC>"
                f"<DS>NetDiscover</DS>"
                f"<NN>DE</NN>"
                f"<CT>Stream</CT>"
                f"<NT></NT>"
                f"\r\n"
            )
            writer.write(ct.encode())
            await writer.drain()

            await get_line(timeout=5)           # version line
            al_line = await get_line(timeout=5) # AL result line
            if not al_line:
                return []
            m  = re.search(r"<AL>(.*?)</AL>", al_line)
            al = m.group(1) if m else "?"
            if al not in ("OK", "ADMIN", "OWNER", "NETOWNER"):
                log.warning("FRN discover: auth failed AL=%s", al)
                return []

            writer.write(b"RX0\r\n")
            await writer.drain()

            # Process binary marker stream until we get MARKER_NETWORKS
            loop     = asyncio.get_event_loop()
            deadline = loop.time() + 8.0
            networks: list = []

            while loop.time() < deadline:
                if not inbuf:
                    if not await read_more(timeout=0.5):
                        break

                if not inbuf:
                    continue

                marker = inbuf[0]
                inbuf  = inbuf[1:]

                if marker == 0x00:  # MARKER_KEEPALIVE
                    pass

                elif marker == 0x03:  # MARKER_CLIENTS — 2 extra bytes + count + N lines
                    while len(inbuf) < 2:
                        if not await read_more(timeout=1.0):
                            return networks
                    inbuf = inbuf[2:]
                    cs = await get_line(timeout=2)
                    if cs is None:
                        return networks
                    try:
                        for _ in range(int(cs.strip())):
                            await get_line(timeout=2)
                    except ValueError:
                        pass

                elif marker == 0x05:  # MARKER_NETWORKS — count + N name lines
                    cs = await get_line(timeout=2)
                    if cs is None:
                        return networks
                    try:
                        count = int(cs.strip())
                    except ValueError:
                        return networks
                    for _ in range(count):
                        line = await get_line(timeout=2)
                        if line is None:
                            break
                        # Network name is in <NT>…</NT>; fall back to raw text
                        nm = re.search(r"<NT>(.*?)</NT>", line)
                        if not nm:
                            nm = re.search(r"<\w+>(.*?)<", line)
                        name = nm.group(1) if nm else line.strip()
                        if name:
                            networks.append(name)
                    log.info("FRN networks discovered: %s", networks)
                    return networks

                elif marker in (0x01, 0x04, 0x06, 0x07, 0x08, 0x09, 0x0A):
                    # Other line-list markers — skip count + N lines
                    cs = await get_line(timeout=1)
                    if cs is None:
                        break
                    try:
                        for _ in range(int(cs.strip())):
                            await get_line(timeout=1)
                    except ValueError:
                        pass

                # Unknown / binary-only markers: just continue consuming

            return networks

        except Exception as e:
            log.warning("FRN discover error: %s", e)
            return []
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _discover_rooms(self):
        """Auto-populate rooms from FRN server if no rooms loaded from tx_rooms.json.

        Reads ``frn_stream_account`` from config.json:
          {
            "frn_stream_account": {
              "email":            "stream@example.de",
              "password":         "secret",
              "callsign_prefix":  "WEB"   // optional, default "WEB"
            }
          }
        Each discovered network gets a mount name derived from the FRN room name.
        """
        if self.rooms:
            return  # rooms already configured — nothing to do

        acct = self.cfg.get("frn_stream_account", {})
        email    = acct.get("email",    "").strip()
        password = acct.get("password", "").strip()
        if not email or not password:
            log.info("No rooms configured and no frn_stream_account — starting empty")
            return

        prefix   = acct.get("callsign_prefix", "WEB")
        log.info("Auto-discovering FRN networks via %s …", email)
        networks = await self._fetch_frn_networks(email, password)
        if not networks:
            log.warning("FRN network discovery returned no rooms")
            return

        for i, name in enumerate(networks):
            # derive a safe mount name (lowercase alphanum, max 20 chars)
            mount = re.sub(r"[^a-z0-9]+", "", name.lower())[:20] or f"room{i + 1}"
            if mount in self.rooms:
                mount = f"{mount}{i + 1}"
            room = FRNTXRoom(
                name       = name,
                frn_server = self.args.frn_server,
                frn_port   = self.args.frn_port,
                email      = email,
                password   = password,
                callsign   = f"{prefix}-{i + 1:02d}",
            )
            self._set_room_callback(room)
            self.rooms[mount] = room
        log.info("Auto-configured %d rooms: %s", len(self.rooms), list(self.rooms))

    async def _try_frn_auth(self, email: str, password: str, callsign: str) -> bool:
        """Validate credentials by making a test connection to the FRN server.
        Returns True if the server responds with AL=OK (or ADMIN/OWNER/NETOWNER)."""
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.args.frn_server, self.args.frn_port),
                timeout=5.0,
            )
        except Exception as e:
            log.warning("FRN auth: connection failed: %s", e)
            return False

        try:
            ct = (
                f"CT:"
                f"<VX>{FRN_PROTO_VERSION}</VX>"
                f"<EA>{email}</EA>"
                f"<PW>{password}</PW>"
                f"<ON>{callsign}</ON>"
                f"<CL>{FRN_TYPE_PC_ONLY}</CL>"
                f"<BC>0</BC>"
                f"<DS>WebAuth</DS>"
                f"<NN>DE</NN>"
                f"<CT>Stream</CT>"
                f"<NT></NT>"
                f"\r\n"
            )
            writer.write(ct.encode())
            await writer.drain()
            await asyncio.wait_for(reader.readline(), timeout=5)  # version line
            result_raw = await asyncio.wait_for(reader.readline(), timeout=5)
            result = result_raw.decode(errors="replace")
            m  = re.search(r"<AL>(.*?)</AL>", result)
            al = m.group(1) if m else "?"
            log.info("FRN auth for %s: AL=%s", email, al)
            if al in ("OK", "ADMIN", "OWNER", "NETOWNER"):
                return True
            # AL=BLOCK kann bedeuten dass wir selbst noch verbunden sind. Die
            # laufende Verbindung beweist aber nur, dass DEREN Passwort stimmt
            # -- ohne Vergleich kam jeder mit beliebigem Passwort rein, solange
            # das Opfer gerade verbunden war (2026-10-19 Review-Fund).
            if al == "BLOCK":
                own_conn = any(
                    k[0] == email and hmac.compare_digest(
                        str(c.password).encode(), password.encode())
                    for k, c in self._user_tx_conns.items())
                if own_conn:
                    log.info("FRN auth %s: AL=BLOCK, aber eigene Verbindung aktiv — OK", email)
                    return True
            return False
        except Exception as e:
            log.warning("FRN auth error: %s", e)
            return False
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _require_admin(self, request) -> tuple[dict | None, web.Response | None]:
        token = self._token_from(request)
        info  = self._validate_token(token)
        if not info:
            return None, web.json_response({"error": "unauthorized"}, status=401)
        if not info.get("is_admin"):
            return None, web.json_response({"error": "forbidden"}, status=403)
        return info, None

    # ── HTTP handlers ──────────────────────────────────────────────────────

    def _namen_ersetzen(self, text: str) -> str:
        """Setzt in den Seitentexten die Standardnamen Robert/Susi durch die
        eingestellten Namen der KI-Funker ein (Bezeichner wie loadRobertChats
        bleiben, nur ganze Woerter). Heissen sie wie im Standard, bleibt alles."""
        v = self.cfg.get("voice", {})
        n1 = str((v.get("bot") or {}).get("name") or "Robert").strip() or "Robert"
        weitere = [str(b.get("name") or b.get("id") or "").strip() for b in (v.get("bots_weitere") or [])
                   if isinstance(b, dict)]
        n2 = next((x for x in weitere if x), "")
        if n1 == "Robert" and n2 == "Susi":
            return text
        gen = lambda n: n + ("'" if n[-1:].lower() in "sxzß" else "s")
        if n2:
            t = re.sub(r"\bRoberts\b", gen(n1), text)
            t = re.sub(r"\bRobert\b", n1, t)
            t = re.sub(r"\bSusis\b", gen(n2), t)
            return re.sub(r"\bSusi\b", n2, t)
        # nur ein KI-Funker: "Robert und Susi" -> nur sein Name, Rest neutral
        t = re.sub(r"\bRobert(?: und |, | &amp; | & )Susi\b", n1, text)
        t = re.sub(r"\bRoberts\b", gen(n1), t)
        t = re.sub(r"\bRobert\b", n1, t)
        t = re.sub(r"\bSusis\b", "des zweiten Funkers", t)
        return re.sub(r"\bSusi\b", "der zweite Funker", t)

    def _seite(self, pfad: Path, header: dict | None = None) -> web.Response:
        return web.Response(text=self._namen_ersetzen(pfad.read_text(encoding="utf-8")),
                            content_type="text/html", charset="utf-8", headers=header or {})

    async def handle_root(self, request):
        html_path = Path(__file__).parent.parent / "web" / "tx_page.html"
        if not html_path.exists():
            html_path = Path(__file__).parent / "tx_page.html"
        if html_path.exists():
            # no-cache: die Verwaltungsseite aendert sich haeufig; ein
            # Browser-Cache zeigte sonst eine aeltere Fassung mit anderer
            # Feld-Anordnung (2026-09-16: Felder schienen vertauscht).
            return self._seite(html_path, {"Cache-Control": "no-cache"})
        return web.Response(text="TX server running. tx_page.html not found.",
                            content_type="text/html")

    async def handle_worklet(self, request):
        js_path = Path(__file__).parent.parent / "web" / "tx_processor.js"
        if not js_path.exists():
            js_path = Path(__file__).parent / "tx_processor.js"
        if js_path.exists():
            return web.FileResponse(js_path, headers={
                "Content-Type": "application/javascript"
            })
        return web.Response(status=404, text="tx_processor.js not found")

    async def handle_login(self, request):
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)

        username = body.get("username", "").strip().lower()
        password = body.get("password", "")
        # auth_mode: "local" | "frn" | "both" (default: "both")
        auth_mode = self.cfg.get("auth", {}).get("mode", "both")

        # Rate-Limit: max. 5 Fehlversuche pro IP und Minute. Die 1s-Verzögerung
        # unten gilt nur pro Request — parallele Versuche umgehen sie sonst.
        # Wichtig auch, weil der FRN-Auth-Pfad Credentials ans Sysman durchreicht
        # (sonst Passwort-Orakel für fremde FRN-Konten).
        ip  = self._client_ip(request)
        now = time.time()
        fails = [t for t in self._login_fails.get(ip, ()) if now - t < 60]
        self._login_fails[ip] = fails
        # Groessenbegrenzung MUSS hier greifen (jeder Request, nicht nur
        # Fehlversuche) -- vorher stand die Begrenzung nur im Fehlerpfad
        # unten, den erfolgreiche Logins nie erreichen. Bei ueberwiegend
        # legitimem Traffic (viele verschiedene IPs, wenige Fehlversuche)
        # waechst das Dict dann unbegrenzt (2026-08-19 Review-Fund).
        if len(self._login_fails) > 1000:
            cutoff = now - 60
            self._login_fails = {k: [t for t in v if t > cutoff]
                                 for k, v in self._login_fails.items()}
            self._login_fails = {k: v for k, v in self._login_fails.items() if v}
        if len(fails) >= 5:
            log.warning("Login rate-limit für %s (user=%r)", ip, username)
            return web.json_response(
                {"error": "Zu viele Fehlversuche — bitte eine Minute warten"},
                status=429)
        # Versuch VOR der (langsamen) Pruefung zaehlen, sonst kommen parallele
        # Anfragen alle an der Grenze vorbei; Erfolg nimmt ihn wieder zurueck.
        versuch = time.time()
        fails.append(versuch)

        def _erfolg():
            try:
                self._login_fails.get(ip, []).remove(versuch)
            except ValueError:
                pass

        # ── 1. Lokale Authentifizierung ──────────────────────────────────
        if auth_mode in ("local", "both"):
            user = self.users.get(username)
            if user and verify_password(password, user.get("password_hash", "")):
                # Legacy-SHA256-Hashes bei erfolgreichem Login auf PBKDF2 migrieren
                if needs_rehash(user.get("password_hash", "")):
                    user["password_hash"] = hash_password(password)
                    self._save_users()
                    log.info("Passwort-Hash für '%s' auf PBKDF2 migriert", username)
                _erfolg()
                token = self._token_for(username)
                rooms = [{"mount": m, "name": r.name} for m, r in self.rooms.items()]
                return web.json_response({
                    "token":        token,
                    "callsign":     user["callsign"],
                    "is_admin":     user.get("is_admin", False),
                    "default_room": user.get("default_room", ""),
                    "rooms":        rooms,
                })

        # ── 2. FRN-Authentifizierung ──────────────────────────────────────
        # Benutzername = FRN-E-Mail-Adresse, Callsign = Teil vor dem @
        if auth_mode in ("frn", "both"):
            # Callsign: aus optionalem Feld oder aus E-Mail ableiten
            callsign = body.get("callsign", "").strip()
            if not callsign:
                callsign = username.split("@")[0].upper()
            # email/password/callsign landen unescaped als <EA>/<PW>/<ON> in
            # der rohen CT:-Zeile, die WIR an den vertrauenswuerdigen
            # Upstream-FRN-Server schicken (_try_frn_auth). Ohne diese
            # Pruefung koennte ein Feld mit eingebettetem \r\n oder
            # </PW><ON>x</ON>... zusaetzliche Protokoll-Angaben in unsere
            # eigene Verbindung einschleusen (2026-08-19 Review-Fund,
            # Sicherheitsluecke -- dieselbe Klasse Problem wie die Sender-
            # Faelschung bei _parse_message_line, nur in die andere
            # Richtung: WIR sind hier der potenzielle Angriffsvektor
            # gegenueber dem Upstream-Server). Diese Zeichen ergeben in
            # E-Mail/Passwort/Rufzeichen ohnehin nie einen legitimen Sinn.
            if any(c in v for v in (username, password, callsign) for c in "\r\n<>"):
                log.warning("FRN-Login abgelehnt: unzulässiges Zeichen in Feld (ip=%s)", ip)
                return web.json_response({"error": "Ungültige Zeichen in Zugangsdaten"}, status=400)
            ok = await self._try_frn_auth(username, password, callsign)
            if ok:
                _erfolg()
                # Präferenzen aus gespeichertem FRN-Eintrag laden (falls vorhanden)
                prefs = self.users.get(username, {})
                if prefs.get("frn_only"):
                    callsign = prefs.get("callsign") or callsign
                elif username not in self.users:
                    # Erster Login: Nutzer automatisch als frn_only anlegen
                    self.users[username] = {
                        "callsign":     callsign,
                        "is_admin":     False,
                        "default_room": "",
                        "frn_only":     True,
                    }
                    self._save_users()
                    log.info("FRN auto-created user '%s' (%s)", username, callsign)
                    prefs = self.users[username]
                    # Neuanmeldung melden → du entscheidest, ob abgesichert wird.
                    await self._notify_new_user(username, callsign, ip, "frn")
                token = secrets.token_hex(24)
                self.tokens[token] = {
                    "user":         username,
                    "callsign":     callsign,
                    "is_admin":     False,   # FRN-User bekommen keinen Admin-Zugang
                    "expires":      time.time() + self.TOKEN_LIFETIME,
                    "frn_email":    username,   # für eigene TX-Verbindung
                    "frn_password": password,   # nur im RAM, nicht auf Disk
                }
                rooms = [{"mount": m, "name": r.name} for m, r in self.rooms.items()]
                log.info("FRN login: %s (%s)", username, callsign)
                return web.json_response({
                    "token":        token,
                    "callsign":     callsign,
                    "is_admin":     False,
                    "default_room": prefs.get("default_room", ""),
                    "rooms":        rooms,
                })

        await asyncio.sleep(1)
        return web.json_response(
            {"error": "Ungültiger Benutzername oder Passwort"}, status=401)

    async def handle_logout(self, request):
        token = request.headers.get("X-Token", "")
        info  = self.tokens.get(token)
        if info:
            email = info.get("frn_email", "") or info.get("user", "")
            await self._disconnect_user_tx(email)
            del self.tokens[token]
            self._save_tokens()
        return web.json_response({"ok": True})


    async def handle_rooms(self, request):
        token = self._token_from(request)
        if not self._validate_token(token):
            return web.json_response({"error": "unauthorized"}, status=401)
        rooms = [{"mount": m, "name": r.name} for m, r in self.rooms.items()]
        return web.json_response({"rooms": rooms})

    async def handle_config(self, request):
        """Return non-sensitive config for the frontend."""
        ui      = self.cfg.get("ui", {})
        icecast = self.cfg.get("icecast", {})
        # ui.streams in config.json ist optional — Fallback auf tx_rooms.json
        streams = ui.get("streams") or [
            {"name": r.name, "mount": mount, "channel": f"CH-{i+1:02d}"}
            for i, (mount, r) in enumerate(self.rooms.items())
        ]
        return web.json_response({
            "title":        ui.get("title",    "FRN Webstreams"),
            "subtitle":     ui.get("subtitle", "Free Radio Network"),
            "streams":      streams,
            "icecast_host": icecast.get("host", "localhost"),
            "icecast_port": icecast.get("port", 8000),
            "tx_timeout":   self.cfg.get("frn", {}).get("tx_timeout", 180),
            "voice_enabled": bool(self.cfg.get("voice", {}).get("enabled", False)
                                  and (self.cfg.get("voice", {}).get("remote_url") or "").strip()),
            # Welche Admin-Reiter es gibt: Basis-Installation ohne KI blendet sie aus
            "features": self._features(),
        })

    def _features(self) -> dict:
        v = self.cfg.get("voice", {})
        sc = self._status_cfg()
        return {"ki": bool(v.get("enabled") or (v.get("bot") or {}).get("enabled")),
                "sprecher": bool((v.get("speaker_id") or {}).get("enabled")),
                "dienste": bool(sc["pi_units"] or sc["pi_docker"] or sc["pi_http"] or self._status_box_host())}

    # ── Admin API handlers ─────────────────────────────────────────────────

    async def handle_admin_users_list(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        return web.json_response({"users": [
            {"username":     u,
             "callsign":     d["callsign"],
             "is_admin":     d.get("is_admin", False),
             "default_room": d.get("default_room", ""),
             "frn_only":     d.get("frn_only", False)}
            for u, d in self.users.items()
        ]})

    async def handle_admin_users_create(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)

        username = body.get("username", "").strip().lower()
        callsign = body.get("callsign", "").strip()
        password = body.get("password", "")
        is_admin = bool(body.get("is_admin", False))
        frn_only = bool(body.get("frn_only", False))

        if not username:
            return web.json_response({"error": "username required"}, status=400)
        if username in self.users:
            # Vorher still ueberschrieben -- samt Stimme und Einstellungen
            return web.json_response({"error": "Benutzer existiert bereits"}, status=409)
        if not frn_only:
            if not password:
                return web.json_response({"error": "password required"}, status=400)
            if len(password) < 4:
                return web.json_response({"error": "password too short (min 4)"}, status=400)

        entry = {
            "callsign":     callsign or username.split("@")[0].upper(),
            "is_admin":     is_admin,
            "default_room": body.get("default_room", ""),
            "frn_only":     frn_only,
        }
        if not frn_only:
            entry["password_hash"] = hash_password(password)
        self.users[username] = entry
        self._save_users()
        log.info("Admin: created user '%s'", username)
        return web.json_response({"ok": True})

    async def handle_admin_users_update(self, request):
        info, err = await self._require_admin(request)
        if err:
            return err
        username = request.match_info["username"].lower()
        if username not in self.users:
            return web.json_response({"error": "not found"}, status=404)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)

        u = self.users[username]
        if "callsign" in body:
            u["callsign"] = body["callsign"].strip()
        if "password" in body and body["password"]:
            if len(body["password"]) < 4:
                return web.json_response({"error": "password too short"}, status=400)
            u["password_hash"] = hash_password(body["password"])
            # Neues Passwort = alte Sitzungen raus (die eigene bleibt)
            self._tokens_widerrufen(username, ausser=self._token_from(request))
        if "is_admin" in body:
            u["is_admin"] = bool(body["is_admin"])
        if "default_room" in body:
            u["default_room"] = body["default_room"]
        if "callsign" in body and body["callsign"]:
            u["callsign"] = body["callsign"].strip()

        self._save_users()
        log.info("Admin: updated user '%s'", username)
        return web.json_response({"ok": True})

    async def handle_admin_users_delete(self, request):
        info, err = await self._require_admin(request)
        if err:
            return err
        username = request.match_info["username"].lower()
        if username == info["user"]:
            return web.json_response({"error": "Eigenen Account nicht löschbar"}, status=400)
        if username not in self.users:
            return web.json_response({"error": "not found"}, status=404)
        del self.users[username]
        self._tokens_widerrufen(username)   # auch auf Disk, sonst nach Neustart wieder gueltig
        self._save_users()
        log.info("Admin: deleted user '%s'", username)
        return web.json_response({"ok": True})

    async def handle_admin_rooms_list(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        result = []
        for mount, r in self.rooms.items():
            d = r.to_dict()
            d.pop("password", None)
            d["mount"] = mount
            env = self._stream_env_lesen(mount)
            d["stream"] = env is not None
            d["stream_server"] = ((env or {}).get("FRN_SERVER") or "localhost") if env is not None else ""
            d["stream_port"] = int((env or {}).get("FRN_PORT") or 10024) if env is not None else 0
            d["stream_aktiv"] = (await self._systemctl("is-active", "--quiet",
                                                       f"frn-stream@{mount}") == "") if env is not None else False
            if self._RUNNER:
                d["stream"] = not r.stream_aus
                d["stream_server"], d["stream_port"] = r.server, r.port
                # Ohne systemd nur im Relay-Modus bekannt (liest der Stream mit?)
                d["stream_aktiv"] = bool(r._relay_ziele) if r.relay else None
            d["fremd"] = not self._ist_hauptserver(r.server, r.port)
            d["relay"] = r.relay
            d["aus"] = r.aus
            d["frn_land"], d["frn_stadt"], d["frn_band"] = r.land, r.stadt, r.band
            d["eintritt_gruss"] = r.eintritt_gruss
            d["abschied_text"], d["abschied_nach"] = r.abschied_text, r.abschied_nach
            result.append(d)
        return web.json_response({"rooms": result,
                                  "hauptserver": f"{self.args.frn_server}:{self.args.frn_port}"})

    # ── Zweiter FRN-Server (22.12.): Raeume auf anderen Servern ─────────────
    # TX ging schon je Raum (frn_server/frn_port in tx_rooms.json). Fuer den
    # Empfang (Icecast-Stream, Aufnahme, Robert) braucht jeder Raum seinen
    # frn-stream@<mount>-Dienst; dessen env-Datei bekommt Server und Port.

    _STREAM_DIR = Path(__file__).parent

    def _ist_hauptserver(self, server: str, port) -> bool:
        lokal = {"localhost", "127.0.0.1", "::1"}
        a, b = (server or "").strip().lower(), (self.args.frn_server or "").strip().lower()
        gleich = a == b or (a in lokal and b in lokal)
        return gleich and int(port or 0) == int(self.args.frn_port or 0)

    # Docker: frn_stream_runner.py liest tx_rooms.json selbst und gleicht die
    # Streams alle 15 s ab -- kein systemd, keine env-Dateien.
    _RUNNER = os.environ.get("FRN_STREAM_RUNNER") == "1"
    _STREAM_UNIT = Path("/etc/systemd/system/frn-stream@.service")

    def _stream_env_pfad(self, mount: str) -> Path:
        """Die env-Datei, die der Dienst wirklich liest: setup.sh legt
        config/stream-<mount>.env an, aeltere Installationen env.<mount>."""
        try:
            m = re.search(r"^EnvironmentFile=-?(/\S*%i\S*)\s*$",
                          self._STREAM_UNIT.read_text(encoding="utf-8"), re.M)
            if m:
                return Path(m.group(1).replace("%i", mount))
        except OSError:
            pass
        return self._STREAM_DIR / f"env.{mount}"

    def _stream_env_sichern(self, mount: str) -> str:
        """env-Datei wegraeumen (Sicherung statt Loeschen). Fehlertext oder ''."""
        p = self._stream_env_pfad(mount)
        ziel = Path("/opt/FRN/backups")
        try:
            if not ziel.is_dir():
                ziel = p.parent / "sicherung"
                ziel.mkdir(mode=0o700, exist_ok=True)
            bak = ziel / f"env.{mount}.bak-{time.strftime('%Y%m%d-%H%M%S')}"
            shutil.move(str(p), str(bak))
            os.chmod(bak, 0o600)
        except Exception as e:
            log.warning("env von %s nicht verschoben: %s", mount, e)
            return str(e)
        return ""

    def _stream_env_lesen(self, mount: str) -> dict | None:
        p = self._stream_env_pfad(mount)
        if not p.exists():
            return None
        env = {}
        try:
            for z in p.read_text(encoding="utf-8").splitlines():
                z = z.strip()
                if not z or z.startswith("#") or "=" not in z:
                    continue
                k, _, v = z.partition("=")
                v = v.strip()
                if len(v) >= 2 and v[0] == v[-1] == '"':
                    v = v[1:-1].replace('\\"', '"').replace("\\\\", "\\")
                env[k.strip()] = v
        except Exception as e:
            log.warning("env.%s nicht lesbar: %s", mount, e)
        return env

    def _stream_env_schreiben(self, mount: str, env: dict) -> None:
        def q(v):
            v = str(v).replace("\n", " ").replace("\r", " ")
            return '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'
        reihenfolge = ["FRN_ROOM", "FRN_MOUNT", "FRN_SERVER", "FRN_PORT",
                       "FRN_CALLSIGN", "FRN_EMAIL", "FRN_PASSWORD"]
        keys = [k for k in reihenfolge if env.get(k) not in (None, "")]
        keys += [k for k in env if k not in reihenfolge and env[k] not in (None, "")]
        text = "".join(f"{k}={q(env[k])}\n" for k in keys)
        p = self._stream_env_pfad(mount)
        tmp = p.with_name(p.name + ".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.chmod(tmp, 0o600)
        os.replace(tmp, p)

    _RELAY_DIR = Path("/run/frn-relay")

    def _relay_pfad(self, mount: str) -> Path:
        return self._RELAY_DIR / f"{mount}.sock"

    async def _relay_loop(self):
        """Ein Konto (22.12.): fuer Raeume mit relay=True den Unix-Socket
        bereitstellen, an dem frn-stream@<mount> mitliest, und die
        TX-Verbindung dauerhaft halten (sonst hoert der Stream nichts)."""
        server = self.__dict__.setdefault("_relay_server", {})
        gemeldet: dict = {}
        while True:
            try:
                for mount in [m for m in server if m not in self.rooms or not self.rooms[m].relay
                              or self.rooms[m].aus]:
                    srv = server.pop(mount)
                    srv.close()
                    try:
                        self._relay_pfad(mount).unlink()
                    except FileNotFoundError:
                        pass
                    room = self.rooms.get(mount)
                    if room:
                        for w in list(room._relay_ziele):
                            w.close()
                        room._relay_ziele.clear()
                for mount, room in list(self.rooms.items()):
                    if not room.relay or room.aus:
                        continue
                    if mount not in server:
                        self._RELAY_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
                        pfad = self._relay_pfad(mount)
                        try:
                            pfad.unlink()
                        except FileNotFoundError:
                            pass
                        server[mount] = await asyncio.start_unix_server(
                            lambda r, w, room=room: self._relay_leser(room, r, w), path=str(pfad))
                        os.chmod(pfad, 0o600)
                        log.info("Relay %s: Socket %s bereit", mount, pfad)
                    if not room._connected and not room._tx_lock.locked():
                        try:
                            await asyncio.wait_for(room.ensure_connected(), timeout=20)
                            gemeldet.pop(mount, None)
                            log.info("Relay %s: TX-Verbindung steht (empfängt für den Stream)", mount)
                            self._eintritt_planen(room)
                        except Exception as e:
                            if time.time() - gemeldet.get(mount, 0) > 600:
                                gemeldet[mount] = time.time()
                                log.warning("Relay %s: Verbindung zu %s:%s fehlgeschlagen: %s",
                                            mount, room.server, room.port, e)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Relay-Schleife: %s", e)
            await asyncio.sleep(10)

    def _eintritt_planen(self, room: "FRNTXRoom") -> None:
        rooms = (self.cfg.get("voice", {}).get("bot", {}) or {}).get("rooms") or []
        if rooms and room.name not in rooms:
            return
        if room.abschied_ab and room.abschied_text:
            a = getattr(room, "_abschied_task", None)
            if a is None or a.done():
                room._abschied_task = asyncio.create_task(self._abschied_warten(room))
        text = room.eintritt_gruss
        if not text or text == room.eintritt_gesagt:
            return
        t = getattr(room, "_eintritt_task", None)
        if t is None or t.done():
            room._eintritt_task = asyncio.create_task(self._eintritt_senden(room, text))

    async def _eintritt_senden(self, room: "FRNTXRoom", text: str) -> None:
        # Erst den Stream andocken lassen, damit die Begruessung auch im
        # Livestream/Archiv landet; dann in der naechsten Funkpause.
        await asyncio.sleep(20)
        tok = _BOT_RAUM.set(room.name)
        try:
            ok = await self._spontan_senden(room, room.name, text, "Begrüßung beim Betreten",
                                            warten_s=900)
        finally:
            _BOT_RAUM.reset(tok)
        if ok:
            room.eintritt_gesagt = text
            if room.abschied_text:
                room.abschied_ab = time.time()
                room._abschied_task = asyncio.create_task(self._abschied_warten(room))
            self._save_rooms()
        else:
            log.info("[%s] Begrüßung beim Betreten nicht gesendet (kein freier Kanal/aus)", room.name)

    async def _abschied_warten(self, room: "FRNTXRoom") -> None:
        """Nach abschied_nach eigenen Spruechen seit der Begruessung den
        Abschied sagen und den Raum auf "nur auf Ansprache" stellen."""
        grenze = time.time() + 6 * 3600
        while time.time() < grenze and room.abschied_ab:
            await asyncio.sleep(5)
            if room.name not in {r.name for r in self.rooms.values()}:
                return
            gesagt = len({round(t0, 1) for t0, _t1, _x in self._bot_own_tx.get(room.name, [])
                          if t0 > room.abschied_ab})
            if gesagt < room.abschied_nach:
                continue
            # Laeuft noch ein Wortwechsel? Dann die naechste Pause abwarten.
            if time.time() - self._bot_last_reply.get(room.name, 0.0) < 20:
                continue
            tok = _BOT_RAUM.set(room.name)
            try:
                ok = await self._spontan_senden(room, room.name, room.abschied_text,
                                                "Abschied in den Hintergrund", warten_s=600)
            finally:
                _BOT_RAUM.reset(tok)
            if not ok:
                continue
            room.abschied_ab = 0.0
            self._save_rooms()
            self._raum_nur_ansprache(room.name)
            return
        if room.abschied_ab:
            room.abschied_ab = 0.0      # nach 6 h ohne genug Sprueche: vergessen
            self._save_rooms()

    def _raum_nur_ansprache(self, raum: str) -> None:
        def setzen(v):
            v.setdefault("bot", {}).setdefault("raeume", {}).setdefault(raum, {})["only_when_addressed"] = True
        setzen(self.cfg.setdefault("voice", {}))
        try:
            if self.args.config:
                p = Path(self.args.config)
                disk = json.loads(p.read_text(encoding="utf-8"))
                setzen(disk.setdefault("voice", {}))
                _cfg_atomar(p, disk)
            log.info("[%s] im Hintergrund: ab jetzt nur auf Ansprache", raum)
        except Exception as e:
            log.warning("[%s] nur-auf-Ansprache nicht gespeichert: %s", raum, e)

    async def _relay_leser(self, room: "FRNTXRoom", reader, writer):
        """Ein Stream-Prozess liest mit. Zuerst die letzte Teilnehmerliste,
        damit er die Sender gleich zuordnen kann."""
        if room._relay_liste:
            writer.write(room._relay_liste)
        room._relay_ziele.add(writer)
        log.info("Relay %s: Stream liest mit (%d)", room.name, len(room._relay_ziele))
        try:
            while await reader.read(4096):
                pass            # der Stream sendet im Relay-Modus nichts
        except Exception:
            pass
        finally:
            room._relay_ziele.discard(writer)
            writer.close()

    async def _stream_einrichten(self, mount: str, name: str, server: str, port: int,
                                 email: str = "", password: str = "", callsign: str = "",
                                 relay: bool = False) -> str:
        if self._RUNNER:
            self.rooms[mount].stream_aus = False
            self._save_rooms()
            if not relay and not self._ist_hauptserver(server, port):
                return "unter Docker geht ein fremder Server nur mit „Ein Konto“"
            return ""
        env = self._stream_env_lesen(mount) or {}
        env.update({"FRN_ROOM": name, "FRN_MOUNT": mount})
        if not env.get("ICECAST_PASS"):
            # ohne: Icecast lehnt den Stream mit 401 ab (NRWFUNK 22.12.)
            pw = (self.cfg.get("icecast") or {}).get("source_password") or ""
            if pw:
                env["ICECAST_PASS"] = pw
        ice = self.cfg.get("icecast") or {}
        for k, feld in (("ICECAST_HOST", "host"), ("ICECAST_PORT", "port")):
            if not env.get(k) and ice.get(feld):
                env[k] = str(ice[feld])
        if relay:
            # Ein Konto: kein eigenes Stream-Konto mehr, Zugangsdaten raus
            env["FRN_RELAY"] = str(self._relay_pfad(mount))
            for k in ("FRN_EMAIL", "FRN_PASSWORD", "FRN_CALLSIGN"):
                env.pop(k, None)
            email = password = ""
        else:
            env.pop("FRN_RELAY", None)
        if server.lower() in ("localhost", "127.0.0.1", "::1") and int(port) == 10024:
            env.pop("FRN_SERVER", None)      # Vorgabe von run_stream.sh
            env.pop("FRN_PORT", None)
        else:
            env["FRN_SERVER"], env["FRN_PORT"] = server, str(int(port))
        if email and password:
            env.update({"FRN_EMAIL": email, "FRN_PASSWORD": password,
                        "FRN_CALLSIGN": callsign or f"Stream-{mount}"})
        self._stream_env_schreiben(mount, env)
        fehler = await self._systemctl("enable", f"frn-stream@{mount}")
        fehler = fehler or await self._systemctl("restart", f"frn-stream@{mount}")
        log.info("Stream %s → %s:%s %s", mount, server, port, fehler or "gestartet")
        return fehler

    async def handle_admin_rooms_update(self, request):
        """PUT /api/admin/rooms/{mount}: FRN-Server/Port eines Raums aendern,
        Empfang (Stream) ein-/ausschalten, eigenes Stream-Konto setzen."""
        _, err = await self._require_admin(request)
        if err:
            return err
        mount = request.match_info["mount"]
        room = self.rooms.get(mount)
        if not room:
            return web.json_response({"error": "not found"}, status=404)
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        srv = str(body.get("frn_server") or room.server).strip()
        try:
            port = int(body.get("frn_port") or room.port)
            if not 1 <= port <= 65535:
                raise ValueError
        except (TypeError, ValueError):
            return web.json_response({"error": "Ungültiger Port"}, status=400)
        if not re.match(r"^[A-Za-z0-9.:\[\]_-]+$", srv):
            return web.json_response({"error": "Ungültiger Server"}, status=400)
        geaendert = server_neu = (srv, port) != (room.server, room.port)
        meldungen = []
        if geaendert:
            room.server, room.port = srv, port
            await room.disconnect()
            meldungen.append(f"TX → {srv}:{port}")
        for feld in ("email", "password", "callsign"):
            v = str(body.get(feld) or "").strip()
            if v and v != getattr(room, feld) and not (self._zentral_tx_konto(mount)
                          and self._ist_hauptserver(room.server, room.port)):
                setattr(room, feld, re.sub(r"[<>\r\n]", "", v) if feld == "callsign" else v)
                geaendert = True
                if not room._tx_lock.locked():
                    await room.disconnect()
        if geaendert:
            self._save_rooms()
        if "abschied_text" in body:
            g = re.sub(r"\s+", " ", str(body.get("abschied_text") or "")).strip()[:400]
            try:
                n = max(1, min(50, int(body.get("abschied_nach") or room.abschied_nach)))
            except (TypeError, ValueError):
                n = room.abschied_nach
            if (g, n) != (room.abschied_text, room.abschied_nach):
                room.abschied_text, room.abschied_nach = g, n
                if not g:
                    room.abschied_ab = 0.0
                self._save_rooms()
                meldungen.append(f"Abschied nach {n} Sprüchen " + ("gesetzt" if g else "aus"))
        if "eintritt_gruss" in body:
            g = re.sub(r"\s+", " ", str(body.get("eintritt_gruss") or "")).strip()[:400]
            if g != room.eintritt_gruss:
                room.eintritt_gruss = g
                self._save_rooms()
                meldungen.append("Begrüßung beim Betreten " + ("gesetzt" if g else "aus"))
        alt_angaben = (room.land, room.stadt, room.band)
        self._anmeldeangaben_setzen(room, body)
        if (room.land, room.stadt, room.band) != alt_angaben:
            self._save_rooms()
            await room.disconnect()
            meldungen.append(f"Anmeldung: {room.land} / {room.stadt} / {room.band}")
        relay_neu = False
        if "relay" in body and bool(body["relay"]) != room.relay:
            room.relay = bool(body["relay"])
            relay_neu = True
            self._save_rooms()
            meldungen.append("ein Konto (Empfang über TX-Verbindung)" if room.relay
                             else "eigenes Stream-Konto")
            if room.relay:
                room.eintritt_gesagt = ""      # neu betreten -> neu begruessen
            if not room.relay and not room._tx_lock.locked():
                await room.disconnect()
        stream = body.get("stream")
        s_mail = str(body.get("stream_email") or "").strip()
        s_pw = str(body.get("stream_password") or "").strip()
        s_cs = str(body.get("stream_callsign") or "").strip()
        hat_env = self._stream_env_lesen(mount) is not None
        if stream is False and self._RUNNER:
            if not room.stream_aus:
                room.stream_aus = True
                self._save_rooms()
                meldungen.append("Empfang aus")
        elif stream is False and hat_env:
            fehler = await self._systemctl("disable", "--now", f"frn-stream@{mount}")
            fehler = self._stream_env_sichern(mount) or fehler
            meldungen.append(f"Empfang aus{': ' + fehler if fehler else ''}")
        elif stream is True or ((hat_env or (self._RUNNER and not room.stream_aus))
                                and (server_neu or s_mail or relay_neu)):
            fehler = await self._stream_einrichten(mount, room.name, room.server, room.port,
                                                  s_mail, s_pw, s_cs, relay=room.relay)
            meldungen.append(f"Empfang {room.server}:{room.port}"
                             f"{': ' + fehler if fehler else ' neu gestartet'}")
        if "aus" in body and bool(body["aus"]) != room.aus:
            meldungen.append(await self._raum_schalten(mount, room, bool(body["aus"])))
        elif room.aus and self._stream_env_lesen(mount) is not None:
            await self._systemctl("disable", "--now", f"frn-stream@{mount}")   # bleibt aus
        log.info("Admin: Raum %s geändert: %s", mount, "; ".join(meldungen) or "nichts")
        return web.json_response({"ok": True, "meldungen": meldungen})

    async def _raum_schalten(self, mount: str, room: "FRNTXRoom", aus: bool) -> str:
        """Ausschalter (22.12.): aus = vom FRN-Server abmelden, Empfang stoppen
        (env bleibt fuer das Wiedereinschalten), kein Senden. Ein = Empfang
        starten, Relay-Schleife verbindet neu und begruesst neu."""
        room.aus = aus
        hat_env = self._stream_env_lesen(mount) is not None
        fehler = ""
        if aus:
            room.abschied_ab = 0.0
            if hat_env:
                fehler = await self._systemctl("disable", "--now", f"frn-stream@{mount}")
            await room.disconnect()
        else:
            room.eintritt_gesagt = ""          # neu betreten -> neu begruessen
            if hat_env:
                fehler = await self._systemctl("enable", "--now", f"frn-stream@{mount}")
        self._save_rooms()
        log.info("Admin: Raum %s %s", mount, "AUSGESCHALTET" if aus else "eingeschaltet")
        return ("Raum aus (abgemeldet)" if aus else "Raum ein") + (f": {fehler}" if fehler else "")

    async def handle_admin_rooms_create(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)

        mount    = body.get("mount", "").strip().lower()
        name     = body.get("name", "").strip()
        callsign = body.get("callsign", "").strip()
        email    = body.get("email", "").strip()
        password = body.get("password", "").strip()
        frn_srv  = body.get("frn_server", self.args.frn_server)
        frn_port = int(body.get("frn_port", self.args.frn_port))

        if not all([mount, name, email, password]):
            return web.json_response(
                {"error": "mount, name, email, password required"}, status=400)
        if not re.match(r"^[a-z0-9_-]+$", mount):
            return web.json_response(
                {"error": "mount: only a-z, 0-9, _ and - allowed"}, status=400)
        if mount in self.rooms:
            return web.json_response({"error": f"mount '{mount}' already exists"}, status=409)
        if any(r.name.lower() == name.lower() for r in self.rooms.values()):
            return web.json_response(
                {"error": f"Raumname '{name}' gibt es schon (Namen müssen eindeutig sein, "
                          "auch über verschiedene FRN-Server)"}, status=409)
        frn_srv = str(frn_srv or self.args.frn_server).strip()
        if not re.match(r"^[A-Za-z0-9.:\[\]_-]+$", frn_srv) or not 1 <= frn_port <= 65535:
            return web.json_response({"error": "Ungültiger Server/Port"}, status=400)

        room = FRNTXRoom(
            name=name, frn_server=frn_srv, frn_port=frn_port,
            email=email, password=password,
            callsign=callsign or f"TX-{mount.title()}")
        room.relay = bool(body.get("relay"))
        self._anmeldeangaben_setzen(room, body)
        room.eintritt_gruss = re.sub(r"\s+", " ", str(body.get("eintritt_gruss") or "")).strip()[:400]
        self._set_room_callback(room)
        self.rooms[mount] = room
        self._save_rooms()
        log.info("Admin: created room '%s' → /%s (%s:%s)%s", name, mount, frn_srv, frn_port,
                 " ein Konto (Relay)" if room.relay else "")
        fehler = ""
        if body.get("stream", True):
            # Eigenes Stream-Konto: FRN laesst ein Konto nur einmal zu (AL=BLOCK).
            fehler = await self._stream_einrichten(
                mount, name, frn_srv, frn_port,
                str(body.get("stream_email") or "").strip(),
                str(body.get("stream_password") or "").strip(),
                str(body.get("stream_callsign") or "").strip(),
                relay=room.relay)
        return web.json_response({"ok": True, "stream_fehler": fehler})

    async def handle_admin_rooms_delete(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        mount = request.match_info["mount"]
        if mount not in self.rooms:
            return web.json_response({"error": "not found"}, status=404)
        room = self.rooms.pop(mount)
        asyncio.create_task(room.disconnect())
        self._save_rooms()
        if self._stream_env_lesen(mount) is not None:
            await self._systemctl("disable", "--now", f"frn-stream@{mount}")
            self._stream_env_sichern(mount)
        log.info("Admin: deleted room '%s'", mount)
        return web.json_response({"ok": True})

    # ── Zentrale FRN-Konten (2026-11-09) ────────────────────────────────────
    # Passwoerter nur in der FRNPasswd.xml, Zuordnung in konten.json
    # (frn_konten.py). Aenderungen werden erst bei Funkstille angewendet:
    # Stream-/Server-Neustart bzw. TX-Raum neu verbinden.

    _KONTEN_RUHE_S = 240

    def _funkstille_s(self) -> float:
        if any(r._tx_lock.locked() for r in self.rooms.values()):
            return 0.0
        letzte = max((r._rx_letzt for r in self.rooms.values()), default=0.0)
        # Live-Meldungen von frn_stream zaehlen mit: die TX-Verbindung eines
        # Raums kann getrennt sein und das Archiv bei Whisper-Stau hinterherhinken.
        for quelle in (self._rx_zuletzt, self._rx_puls, self._rx_offen):
            letzte = max([letzte] + [float(v or 0) for v in quelle.values()])
        if _ARCHIVE_AVAILABLE:
            try:
                con = sqlite3.connect(str(_archive.DB_PATH), timeout=5)
                try:
                    t = con.execute("SELECT MAX(timestamp) FROM transmissions").fetchone()[0]
                finally:
                    con.close()
                letzte = max(letzte, float(t or 0))
            except Exception:
                pass
        return time.time() - letzte

    def _konten_vormerken(self, aktionen):
        offen = getattr(self, "_konten_offen", None)
        if offen is None:
            offen = self._konten_offen = set()
        offen.update(aktionen)
        task = getattr(self, "_konten_task", None)
        if offen and (task is None or task.done()):
            self._konten_task = asyncio.create_task(self._konten_anwenden_loop())

    async def _konten_anwenden_loop(self, sofort: bool = False):
        if sofort:
            self._konten_sofort = True
        while getattr(self, "_konten_offen", None):
            if getattr(self, "_konten_sofort", False) or self._funkstille_s() >= self._KONTEN_RUHE_S:
                # Kein return: was waehrend des Anwendens neu dazukam, laeuft
                # in der naechsten Runde mit (sonst blieb es liegen).
                self._konten_laeuft = True
                try:
                    await self._konten_anwenden()
                finally:
                    self._konten_laeuft = False
                continue
            await asyncio.sleep(15)
        self._konten_sofort = False

    async def _systemctl(self, *args) -> str:
        if self._RUNNER and any(str(a).startswith("frn-stream@") for a in args):
            return ""        # erledigt frn_stream_runner.py (Abgleich alle 15 s)
        if not shutil.which("systemctl"):
            return "systemctl fehlt – bitte manuell neu starten"
        p = await asyncio.create_subprocess_exec(
            "systemctl", *args, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT)
        out, _ = await p.communicate()
        return "" if p.returncode == 0 else (out.decode(errors="replace").strip() or f"rc={p.returncode}")

    async def _konten_anwenden(self):
        offen = sorted(self._konten_offen)
        self._konten_offen = set()
        ergebnis = []
        if "server" in offen:
            try:
                k = _konten.konto(_konten.lade_zuordnung().get("server", ""))
                if k and k["password"]:
                    await asyncio.to_thread(_konten.setze_server_properties, k["email"], k["password"])
                    fehler = await self._systemctl("restart", "frn-server")
                    ergebnis.append(f"FRN-Server ({k['name']}): {fehler or 'neu gestartet'}")
                    await asyncio.sleep(5)
            except Exception as e:
                ergebnis.append(f"FRN-Server: Fehler {e}")
        for a in offen:
            rolle, _, mount = a.partition(":")
            if rolle == "stream":
                fehler = await self._systemctl("restart", f"frn-stream@{mount}")
                ergebnis.append(f"Stream {mount}: {fehler or 'neu gestartet'}")
            elif rolle == "tx":
                room = self.rooms.get(mount)
                k = self._zentral_tx_konto(mount)
                if room and k and self._ist_hauptserver(room.server, room.port):
                    room.email, room.password, room.callsign = k["email"], k["password"], k["name"]
                    await room.disconnect()
                    self._save_rooms()
                    ergebnis.append(f"TX {mount}: {k['name']} (verbindet beim naechsten Senden)")
        self._konten_ergebnis = {"zeit": time.time(), "text": ergebnis}
        for zeile in ergebnis:
            log.info("Konten angewendet: %s", zeile)

    def _konten_betroffen(self, email: str) -> set:
        z = _konten.lade_zuordnung()
        e = (email or "").lower()
        a = set()
        for mount, raum in z.get("raeume", {}).items():
            for rolle in _konten.ROLLEN:
                if (raum.get(rolle) or "").lower() == e:
                    a.add(f"{rolle}:{mount}")
        if (z.get("server") or "").lower() == e:
            a.add("server")
        return a

    def _konten_verwendung(self, z: dict) -> dict:
        v = {}
        def add(email, text):
            if email:
                v.setdefault(email.lower(), []).append(text)
        for mount, raum in z.get("raeume", {}).items():
            name = self.rooms[mount].name if mount in self.rooms else mount
            add(raum.get("stream"), f"Stream {name}")
            add(raum.get("tx"), f"TX {name}")
        add(z.get("server"), "FRN-Server")
        for e in z.get("repeater", []):
            add(e, "Repeater")
        return v

    async def handle_admin_konten(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        if not _konten:
            return web.json_response({"error": "frn_konten.py fehlt"}, status=500)
        z = _konten.lade_zuordnung()
        try:
            konten = _konten.lade_konten(z)
        except Exception as e:
            return web.json_response({"error": f"FRNPasswd.xml: {e}"}, status=500)
        verw = self._konten_verwendung(z)
        return web.json_response({
            "aktiv": _konten.aktiv(),
            "passwd_xml": str(_konten.passwd_pfad(z)),
            "konten": [{"name": k["name"], "email": k["email"], "disabled": k["disabled"],
                        "passwort": bool(k["password"]),
                        "verwendet": verw.get(k["email"].lower(), [])} for k in konten],
            "zuordnung": {"server": z.get("server", ""),
                          "raeume": z.get("raeume", {}),
                          "repeater": z.get("repeater", [])},
            "raeume": [{"mount": m, "name": r.name} for m, r in self.rooms.items()],
            "offen": sorted(getattr(self, "_konten_offen", set()) or []),
            "funkstille_s": round(self._funkstille_s()),
            "ruhe_s": self._KONTEN_RUHE_S,
            "ergebnis": getattr(self, "_konten_ergebnis", None),
        })

    async def handle_admin_konten_zuordnung(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        alt = _konten.lade_zuordnung()
        konten = _konten.lade_konten(alt)
        def pruefe(email):
            email = (email or "").strip()
            if email and not _konten.konto(email, konten):
                raise ValueError(f"Konto {email} steht nicht in der FRNPasswd.xml")
            return email
        try:
            neu = {
                **alt,      # unbekannte Schluessel bleiben erhalten
                "passwd_xml": alt.get("passwd_xml", str(_konten.passwd_pfad(alt))),
                "server_properties": alt.get("server_properties", "/opt/FRN/server.properties"),
                "server": pruefe(body.get("server")),
                "raeume": {},
                "repeater": [pruefe(e) for e in body.get("repeater", []) if (e or "").strip()],
            }
            # Zuordnungen von Mounts, die die Anfrage nicht nennt (z. B. ein
            # Stream ohne TX-Raum), bleiben stehen -- sonst meldete sich deren
            # Stream beim naechsten Neustart mit Vorgabe-Zugangsdaten an.
            genannt = body.get("raeume") or {}
            for mount, raum in (alt.get("raeume") or {}).items():
                if mount not in genannt:
                    neu["raeume"][mount] = dict(raum)
            for mount, raum in genannt.items():
                if mount not in self.rooms and mount not in (alt.get("raeume") or {}):
                    continue
                neu["raeume"][mount] = {r: pruefe(raum.get(r)) for r in _konten.ROLLEN
                                        if (raum.get(r) or "").strip()}
        except ValueError as e:
            return web.json_response({"error": str(e)}, status=400)
        # Ein Konto darf nur einmal gleichzeitig online sein (AL=BLOCK)
        benutzt = [e.lower() for raum in neu["raeume"].values() for e in raum.values()]
        doppelt = sorted({e for e in benutzt if benutzt.count(e) > 1})
        if doppelt:
            return web.json_response(
                {"error": "Konto mehrfach zugeordnet (FRN erlaubt pro Konto nur eine "
                          "Verbindung): " + ", ".join(doppelt)}, status=400)
        aktionen = set()
        if (alt.get("server") or "").lower() != neu["server"].lower() and neu["server"]:
            aktionen.add("server")
        for mount in set(alt.get("raeume", {})) | set(neu["raeume"]):
            a = alt.get("raeume", {}).get(mount, {})
            n = neu["raeume"].get(mount, {})
            for rolle in _konten.ROLLEN:
                if (a.get(rolle) or "").lower() != (n.get(rolle) or "").lower():
                    aktionen.add(f"{rolle}:{mount}")
        _konten.speichere_zuordnung(neu)
        self._konten_vormerken(aktionen)
        log.info("Admin: Kontenzuordnung gespeichert, offen: %s", sorted(aktionen))
        return web.json_response({"ok": True, "offen": sorted(aktionen)})

    async def handle_admin_konten_konto(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        email = (body.get("email") or "").strip()
        name = (body.get("name") or "").strip()
        pw = body.get("password") or ""
        if not re.fullmatch(r"[^@\s<>]+@[^@\s<>]+\.[^@\s<>]+", email):
            return web.json_response({"error": "E-Mail ungültig"}, status=400)
        if not name or len(name) > 60 or any(c in name for c in "<>\r\n\t"):
            return web.json_response({"error": "Name fehlt oder ungültig (max. 60 Zeichen)"}, status=400)
        if any(c in pw for c in "\r\n"):
            return web.json_response({"error": "Passwort ungültig"}, status=400)
        z = _konten.lade_zuordnung()
        konten = [dict(k) for k in _konten.lade_konten(z)]
        k = _konten.konto(email, konten)
        if k is None:
            if not pw:
                return web.json_response({"error": "Neues Konto braucht ein Passwort"}, status=400)
            konten.append({"name": name, "email": email, "password": pw,
                           "disabled": bool(body.get("disabled"))})
            aktionen = set()
        else:
            pw_neu = bool(pw and pw != k["password"])
            geaendert = k["name"] != name or pw_neu \
                or k["disabled"] != bool(body.get("disabled", k["disabled"]))
            k["name"] = name
            if pw:
                k["password"] = pw
            k["disabled"] = bool(body.get("disabled", k["disabled"]))
            aktionen = self._konten_betroffen(email) if geaendert else set()
            if not pw_neu:
                aktionen.discard("server")   # Name zaehlt nur fuer Clients, nicht fuer sysman
        await asyncio.to_thread(_konten.speichere_konten, konten, z)
        self._konten_vormerken(aktionen)
        log.info("Admin: Konto %s gespeichert (%s), offen: %s", email, name, sorted(aktionen))
        return web.json_response({"ok": True, "offen": sorted(aktionen)})

    async def handle_admin_konten_konto_delete(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        email = (request.query.get("email") or "").strip()
        z = _konten.lade_zuordnung()
        if self._konten_verwendung(z).get(email.lower()):
            return web.json_response({"error": "Konto ist noch zugeordnet"}, status=409)
        konten = [k for k in _konten.lade_konten(z) if k["email"].lower() != email.lower()]
        await asyncio.to_thread(_konten.speichere_konten, konten, z)
        log.info("Admin: Konto %s gelöscht", email)
        return web.json_response({"ok": True})

    async def handle_admin_konten_anwenden(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        if not getattr(self, "_konten_offen", None):
            return web.json_response({"ok": True, "text": "nichts offen"})
        task = getattr(self, "_konten_task", None)
        if task and not task.done():
            if getattr(self, "_konten_laeuft", False):
                # Mitten im Anwenden nicht abbrechen (der Rest des Durchgangs
                # ginge verloren) -- die laufende Schleife nimmt Neues gleich mit.
                self._konten_sofort = True
                return web.json_response({"ok": True})
            task.cancel()
        self._konten_task = asyncio.create_task(self._konten_anwenden_loop(sofort=True))
        return web.json_response({"ok": True})

    async def handle_admin_status(self, request):
        _, err = await self._require_admin(request)
        if err:
            return err
        return web.json_response({
            "rooms": [
                {
                    "mount":     mount,
                    "name":      r.name,
                    "connected": r._connected,
                    "tx_locked": r._tx_lock.locked(),
                }
                for mount, r in self.rooms.items()
            ],
            "active_tokens": len(self.tokens),
            "users":         len(self.users),
            "frn_server":    self.args.frn_server,
            "frn_port":      self.args.frn_port,
        })

    async def handle_admin_debug_traces(self, request):
        """GET /api/admin/debug-traces — Ablaufverfolgung fuer die letzten
        gehoerten Durchsagen: pro Durchsage eine Spur mit einzelnen Schritten
        (Aufnahme/Whisper/Bot-Trigger/Websuche/LLM/TTS+Senden), je mit Status
        (ok/warn/error/skip) und Zeitmessung, neueste zuerst."""
        _, err = await self._require_admin(request)
        if err:
            return err
        traces = []
        for tr in self._debug_traces:
            traces.append({
                "room":     tr["room"],
                "ts":       tr["ts"],
                "started":  tr["started"],
                "done":     tr["done"],
                "total_s":  tr["total_s"],
                "steps":    tr["steps"],
                "replayable": bool(tr.get("hist")),
                "namen":    tr.get("namen", []),
                "sprecher": tr.get("sprecher"),
            })
        return web.json_response({"traces": traces, "bot_namen": list(self._bot_namen()),
                                 "ki_raum": self._spiel_cfg().get("raum") or ""})

    _SPIEL_DBG_DATEI = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spiel_debug.jsonl")

    async def handle_admin_spiel_debug(self, request):
        """GET /api/admin/spiel-debug — Gespraechs-Debug: die letzten Spielwiesen-
        Gespraeche Wechsel fuer Wechsel (Art, Anweisung, Text, Dauer), neueste
        zuerst; laufendes Gespraech zuerst. ?raum=... filtert."""
        _, err = await self._require_admin(request)
        if err:
            return err
        raum = request.query.get("raum", "")
        gespraeche = [g for g in self._spiel_dbg if not raum or g.get("raum") == raum]
        return web.json_response({
            "gespraeche": gespraeche[:40],
            "raeume": sorted({g.get("raum", "") for g in self._spiel_dbg}),
            "laeuft": bool(self._spiel_zust.get("laeuft")),
        })

    async def handle_admin_debug_audio(self, request):
        """GET /api/admin/debug-audio/{name} — spielt die WAV-Aufnahme zu
        einem "Aufnahme"-Schritt im Debug-Panel ab. Name wird auf den reinen
        Dateinamen reduziert (kein Pfad-Escape aus wav_dir möglich)."""
        _, err = await self._require_admin(request)
        if err:
            return err
        name = Path(request.match_info.get("name", "")).name
        if not name or not name.lower().endswith(".wav"):
            return web.json_response({"error": "ungültiger Dateiname"}, status=400)
        wav_dir = Path(self.cfg.get("transcription", {}).get(
            "wav_dir", "/opt/FRN/recordings"))
        wav_path = wav_dir / name
        if not wav_path.exists():
            return web.json_response({"error": "Aufnahme nicht mehr vorhanden"},
                                     status=404)
        return web.FileResponse(wav_path)

    async def handle_admin_overview(self, request):
        """GET /api/admin/overview — alle wichtigen Einstellungen auf einen
        Blick (live aus config.json), gruppiert, mit Angabe wo man ändert.

        Reine Lese-Ansicht — geändert wird weiter im jeweiligen Fach-Reiter.
        Passwörter/Tokens werden NICHT ausgegeben.
        """
        _, err = await self._require_admin(request)
        if err:
            return err
        cfg   = self.cfg
        voice = cfg.get("voice", {})
        bot   = {**self._BOT_DEFAULTS, **voice.get("bot", {})}
        ar    = {**self._AUTO_REPLY_DEFAULTS, **voice.get("auto_reply", {})}
        wh    = cfg.get("whisper", {})

        def _host(url: str) -> str:
            return re.sub(r"^https?://", "", (url or "").strip()).rstrip("/") \
                   or "—"

        gemini = (bot.get("provider") or "ollama").strip().lower() == "gemini"
        groups = [
            {"title": "KI-Funker (Robert)", "tab": "bot", "icon": "🤖",
             "items": [
                ("Aktiv",            ("AN" if bot.get("enabled") else "AUS") + (
                                         f" (aus in: {', '.join(self._aus_in_raeumen(voice.get('bot')))})"
                                         if bot.get("enabled") and self._aus_in_raeumen(voice.get("bot")) else ""),
                                     bool(bot.get("enabled"))),
                ("Name",             bot.get("name"), None),
                ("Trigger-Wörter",   ", ".join(bot.get("trigger", [])), None),
                ("Stimme",           voice.get("xtts_speaker") or "—", None),
                ("Stimmung (nur Piper)", bot.get("speaker") or "—", None),
                ("KI-Modell",        (bot.get("anthropic_model") or "claude-haiku-5-5")
                                     if (bot.get("provider") or "").strip().lower() == "anthropic"
                                     else (bot.get("gemini_model") if gemini
                                      else (bot.get("mistral_model") or "ministral-14b-latest")
                                      if (bot.get("provider") or "").strip().lower() == "mistral"
                                      else bot.get("ollama_model")), None),
                ("KI-Server",        "Claude (Anthropic)"
                                     if (bot.get("provider") or "").strip().lower() == "anthropic"
                                     else "Gemini" if gemini else "Mistral"
                                     if (bot.get("provider") or "").strip().lower() == "mistral"
                                     else _host(bot.get("ollama_url")), None),
                ("Ausweich-Modell",  (" → ".join(f"{n} {m}" for n, m, _f in self._ausweich_stufen(bot)) + ", "
                                      + (f"wenn die Box nach {float(bot.get('ausweich_nach_s', 20)):g} s "
                                         "nicht geantwortet hat oder ausfällt"
                                         if float(bot.get('ausweich_nach_s', 20) or 0) > 0
                                         else "nur wenn die Box ausfällt"))
                                     if self._ausweich_stufen(bot) else "aus", None),
                ("Cooldown",         f"{int(bot.get('cooldown_s', 0))} s", None),
                ("Gesprächsfenster", f"{int(bot.get('conversation_window_s', 0))} s", None),
                ("Räume",            ", ".join(bot.get("rooms")) or "alle", None),
                ("Begrüßung",        "AN" if bot.get("begruessung_enabled", True) else "AUS",
                                     bool(bot.get("begruessung_enabled", True))),
                ("Nicht reagieren auf", ", ".join(bot.get("ignorieren") or []) or "—", None),
                ("Nachfragen",       f"{round(100 * float(bot.get('nachfragen', 0.5)))} % "
                                     "(nur wenn zuletzt keine Frage)", None),
             ]},
        ]
        # Weitere KI-Funker (Susi …): erben alles von Robert, nur das Eigene zeigen
        for b in voice.get("bots_weitere") or []:
            if not isinstance(b, dict) or not b.get("id"):
                continue
            groups.append(
            {"title": f"KI-Funkerin/-Funker ({b.get('name') or b['id']})", "tab": "bot:sprache",
             "icon": "🤖",
             "items": [
                ("Aktiv",          ("AN" if b.get("enabled") else "AUS") + (
                                       f" (aus in: {', '.join(self._aus_in_raeumen(b))})"
                                       if b.get("enabled") and self._aus_in_raeumen(b) else ""),
                                   bool(b.get("enabled"))),
                ("Trigger-Wörter", ", ".join(b.get("trigger") or []) or "—", None),
                ("Stimme",         b.get("xtts_speaker") or "—", None),
                ("Alles andere",   f"wie {bot.get('name') or 'Robert'} (Modell, Räume, Bremsen)",
                                   None),
             ]})
        if len(groups) > 1:
            groups.append(
            {"title": "Zusammenspiel der KI-Funker", "tab": "bot", "icon": "🔁",
             "items": [
                ("Nachlegen", "AN" if bot.get("nachlegen", True) else "AUS",
                              bool(bot.get("nachlegen", True))),
                ("Nachlegen höchstens alle",
                              f"{int(bot.get('nachlegen_abstand_s', 180))} s je Raum", None),
             ]})
        # Einstellungen je Raum (03.11.): nur Abweichungen und Gruppen
        je_raum = []
        alle_bots = [voice.get("bot", {})] + [b for b in voice.get("bots_weitere") or []
                                               if isinstance(b, dict) and b.get("id")]
        for b in alle_bots:
            wer = b.get("name") or b.get("id") or "Robert"
            for raum, w in (b.get("raeume") or {}).items():
                if not isinstance(w, dict) or not w:
                    continue
                teile = []
                for k, v in w.items():
                    if k == "enabled":
                        teile.append("aus")
                    elif isinstance(v, bool):
                        teile.append(f"{self._RAUM_LABEL.get(k, k)} {'an' if v else 'aus'}")
                    elif k == "persona":
                        teile.append("eigene Persona")
                    else:
                        teile.append(f"{self._RAUM_LABEL.get(k, k)} {v:g}" if isinstance(v, (int, float))
                                     else f"{self._RAUM_LABEL.get(k, k)} {v}")
                je_raum.append((f"{wer} · {raum}", ", ".join(teile), None))
        for g, rs in self._gruppen().items():
            if g:
                je_raum.append((f"Gruppe {g}", ", ".join(rs) + " (eigenes Notizbuch und Rückblick)", None))
        if not je_raum:
            je_raum.append(("Abweichungen", "keine, überall gelten die Grundwerte", None))
        groups.append({"title": "KI-Funker je Raum", "tab": "bot:raeume", "icon": "🏠",
                       "items": je_raum})
        groups += [
            {"title": "Roberts Quellen", "tab": "bot:quellen", "icon": "📰",
             "items": [
                ("Tagesprogramm",   "AN" if bot.get("tagesprogramm_enabled") else "AUS",
                                    bool(bot.get("tagesprogramm_enabled"))),
                ("Neu um",          str(bot.get("tagesprogramm_zeit")) + " Uhr"
                                    + (f" und {bot.get('tagesprogramm_zeit_abend')} Uhr"
                                       if bot.get("tagesprogramm_zeit_abend") else ""), None),
                ("Themen",          ", ".join(bot.get("tagesprogramm_themen") or []) or "—", None),
                ("Websuche",        "AN" if (bot.get("websearch") or {}).get("enabled") else "AUS",
                                    bool((bot.get("websearch") or {}).get("enabled"))),
                ("Sprachsteuerung", "AN" if (bot.get("control") or {}).get("enabled", True) else "AUS",
                                    bool((bot.get("control") or {}).get("enabled", True))),
             ]},
            {"title": "Automatik (Namens-Antwort)", "tab": "autoreply", "icon": "💬",
             "items": [
                ("Aktiv",       "AN" if ar.get("enabled") else "AUS",
                                bool(ar.get("enabled"))),
                ("Trigger-Namen", ", ".join(ar.get("names", [])), None),
                ("KI-Modell",   ar.get("ollama_model"), None),
                ("KI-Server",   _host(ar.get("ollama_url")), None),
                ("Cooldown",    f"{int(ar.get('cooldown_s', 0))} s", None),
             ]},
            {"title": "Stimme (Text-zu-Sprache)", "tab": "bot:stimme", "icon": "🎙",
             "items": [
                ("Aktiv",   "AN" if voice.get("enabled") else "AUS",
                            bool(voice.get("enabled"))),
                ("Sprache", voice.get("language", "de"), None),
                ("Engine",  voice.get("tts_engine") or "—", None),
                ("TTS-Server", _host(voice.get("remote_url") or voice.get("xtts_url")), None),
             ]},
            {"title": "Transkription & Archiv", "tab": "audio", "icon": "📝",
             "items": [
                ("Modell",  wh.get("model", "—"), None),
                ("Sprache", wh.get("language", "de"), None),
                ("Whisper-Server", _host(wh.get("remote_url")) + " (leer = lokal auf dem Pi)"
                                   if not wh.get("remote_url") else _host(wh.get("remote_url")),
                                   None),
                ("Archiv: Kleben", "AN" if ((voice.get("archive_auto_kleben") or {}).get("enabled", True))
                                   else "AUS",
                                   bool((voice.get("archive_auto_kleben") or {}).get("enabled", True))),
                ("Archiv: Entrauschen", "AN" if (voice.get("archive_denoise") or {}).get("enabled") else "AUS",
                                   bool((voice.get("archive_denoise") or {}).get("enabled"))),
                ("Sprecher-Erkennung", "AN" if (voice.get("speaker_id") or {}).get("enabled") else "AUS",
                                   bool((voice.get("speaker_id") or {}).get("enabled"))),
             ]},
            {"title": "FRN-Server & Räume", "tab": "server", "icon": "📡",
             "items": [
                ("FRN-Server", f"{self.args.frn_server}:{self.args.frn_port}", None),
                ("Räume", ", ".join(
                    f"{r.name}{'●' if r._connected else '○'}"
                    for r in self.rooms.values()) or "—", None),
                ("Benutzer", str(len(self.users)), None),
             ]},
        ]
        # Raeume, in denen ein KI-Funker stumm ist (z.B. per Funkbefehl, 13.11.):
        # die Uebersicht zeigt sie mit "Wieder einschalten"
        stumm = [{"bot": "", "name": voice.get("bot", {}).get("name") or "Robert", "raum": r}
                 for r in self._aus_in_raeumen(voice.get("bot"))]
        for b in voice.get("bots_weitere") or []:
            if isinstance(b, dict) and b.get("id"):
                stumm += [{"bot": b["id"], "name": b.get("name") or b["id"], "raum": r}
                          for r in self._aus_in_raeumen(b)]
        return web.json_response({"groups": groups, "stumm": stumm})

    async def handle_admin_server_get(self, request):
        """GET /api/admin/server — return current FRN server."""
        _, err = await self._require_admin(request)
        if err:
            return err
        return web.json_response({
            "frn_server": self.args.frn_server,
            "frn_port":   self.args.frn_port,
        })

    async def handle_admin_server_set(self, request):
        """POST /api/admin/server — switch all rooms to a different FRN server."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "Invalid JSON"}, status=400)

        new_host = str(body.get("frn_server", "")).strip()
        new_port = body.get("frn_port", self.args.frn_port)
        try:
            new_port = int(new_port)
            if not (1 <= new_port <= 65535):
                raise ValueError
        except (ValueError, TypeError):
            return web.json_response({"error": "Ungültiger Port"}, status=400)
        if not new_host:
            return web.json_response({"error": "Kein Server angegeben"}, status=400)

        new_email    = str(body.get("frn_email",    "")).strip() or None
        new_password = str(body.get("frn_password", "")).strip() or None

        old_host = self.args.frn_server
        old_port = self.args.frn_port
        same_server = (new_host == old_host and new_port == old_port)
        if same_server and not new_email and not new_password:
            return web.json_response({"status": "unchanged"})

        log.info("Admin: FRN-Server wechsel %s:%d → %s:%d%s",
                 old_host, old_port, new_host, new_port,
                 f" (credentials: {new_email})" if new_email else "")

        self.args.frn_server = new_host
        self.args.frn_port   = new_port

        # Reconnect all rooms that use the old default server
        for mount, room in list(self.rooms.items()):
            if room.server == old_host and room.port == old_port:
                room.server = new_host
                room.port   = new_port
                if new_email:
                    room.email    = new_email
                if new_password:
                    room.password = new_password
                room._connected = False
                if room._reader_task:
                    room._reader_task.cancel()
                if room._keepalive_task:
                    room._keepalive_task.cancel()
                if room._writer:
                    try:
                        room._writer.close()
                    except Exception:
                        pass
                if not room.aus:
                    asyncio.create_task(room.ensure_connected())
                log.info("Raum %s → neu verbinden mit %s:%d%s",
                         mount, new_host, new_port,
                         f" als {new_email}" if new_email else "")

        return web.json_response({
            "status":     "switching",
            "frn_server": new_host,
            "frn_port":   new_port,
        })

    @staticmethod
    def _build_frn_register_msg(callsign: str, name: str, email: str,
                                 city: str, description: str = "FRN WebTX",
                                 band_channel: str = "PC Only",
                                 country: str = "Germany") -> bytes:
        # Aufbau wie im aktuellen Java-FRN_Client (Build 02/2026, aus dem
        # Bytecode gelesen, 07.11.2026): ohne den <U8TF>-Block, den der
        # im Mai mitgeschnittene aeltere Client noch anhaengte -- der Sysman
        # lehnte damit drei Registrierungen mit "NOK" ab.
        on_field   = f"{callsign}, {name}"
        city_field = f"{city} - "
        msg = (
            f"IG:<ON>{on_field}</ON><EA>{email}</EA>"
            f"<BC>{band_channel}</BC><DS>{description}</DS>"
            f"<NN>{country}</NN><CT>{city_field}</CT>\r\n"
        )
        # Der Client laeuft laut Anleitung mit -Dfile.encoding=CP1252 und
        # schickt Umlaute so. Als UTF-8 kam "Jörg" beim Sysman als "JÃ¶rg"
        # an -- verletzt die Namensregel (Gross-/Kleinschreibung je
        # Buchstabenfolge) und gibt NOK.
        try:
            return msg.encode("cp1252")
        except UnicodeEncodeError:
            return msg.encode()

    @staticmethod
    def _frn_operator_fehler(callsign: str, name: str) -> str:
        """Regeln des FRN-Systems DE fuer neue Passwortanfragen (seit
        01.01.2025, freeradionetwork.de/please_read.html#operatorname).
        Liefert eine Fehlermeldung oder "" wenn alles passt."""
        erlaubt = re.compile(r"^[^\W_]+(?:[ \-/][^\W_]+)*$")   # Buchstaben/Ziffern, Leerzeichen - /
        if len(callsign) < 2 or callsign.isdigit():
            return "Rufzeichen: mindestens 2 Zeichen und nicht nur Ziffern."
        if not (callsign[0].isdigit() or callsign[0].isupper()) or callsign != callsign.upper():
            return "Rufzeichen: nur Großbuchstaben, erstes Zeichen Großbuchstabe oder Ziffer."
        if not erlaubt.match(callsign):
            return "Rufzeichen: nur Buchstaben, Ziffern, Leerzeichen, - und / (keine Satzzeichen)."
        if not erlaubt.match(name):
            return "Name: nur Buchstaben, Ziffern, Leerzeichen, - und / (keine Satzzeichen wie . , ;)."
        for folge in re.findall(r"[^\W\d_]+", name):
            if not (folge[0].isupper() and (len(folge) == 1 or folge[1:].islower())):
                return (f"Name: „{folge}“ — jede Buchstabenfolge beginnt mit einem Großbuchstaben, "
                        "der Rest klein (z. B. „Jörg“, „Repeater Lp1“ statt „REPEATER LP1“).")
        return ""

    async def handle_admin_register(self, request):
        """POST /api/admin/register — request a new FRN account password via sysman."""
        _, err = await self._require_admin(request)
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "Invalid JSON"}, status=400)

        callsign = str(body.get("callsign", "")).strip().upper()
        name     = str(body.get("name",     "")).strip()
        email    = str(body.get("email",    "")).strip()
        city     = str(body.get("city",     "")).strip()
        if not callsign or not name or not email or not city:
            return web.json_response({"error": "callsign, name, email und city sind Pflichtfelder"}, status=400)
        regel = self._frn_operator_fehler(callsign, name)
        if regel:
            return web.json_response({"error": regel}, status=400)

        # Prüfe ob die MX-Server der Email-Domain per IPv4 erreichbar sind (Sysman ist IPv4-only)
        email_domain = email.split("@")[-1]
        ipv4_warning = None
        try:
            import socket as _socket, struct as _struct

            def _dns_mx(domain):
                """Minimaler DNS-MX-Query (UDP, kein dnspython nötig)."""
                header = b'\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00'
                qname = b''.join(bytes([len(p)]) + p.encode() for p in domain.split('.')) + b'\x00'
                s = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
                s.settimeout(3)
                try:
                    s.sendto(header + qname + b'\x00\x0f\x00\x01', ('8.8.8.8', 53))
                    resp = s.recv(512)
                finally:
                    s.close()
                # Antwort parsen: Labels nach den Antwort-RRs lesen
                offset = 12  # Header überspringen
                # Question überspringen
                while resp[offset] != 0:
                    offset += resp[offset] + 1
                offset += 5  # 0x00 + QTYPE + QCLASS
                # Antwort-RRs lesen
                hosts = []
                ancount = _struct.unpack('>H', resp[6:8])[0]
                for _ in range(ancount):
                    if offset >= len(resp):
                        break
                    # Name (ggf. pointer)
                    if resp[offset] & 0xC0 == 0xC0:
                        offset += 2
                    else:
                        while resp[offset] != 0:
                            offset += resp[offset] + 1
                        offset += 1
                    rtype, _, _, rdlen = _struct.unpack('>HHIH', resp[offset:offset+10])
                    offset += 10
                    if rtype == 15:  # MX
                        pref_end = offset + 2
                        # MX-Hostname dekodieren (mit pointer support)
                        name, pos = [], pref_end
                        while pos < len(resp) and resp[pos] != 0:
                            if resp[pos] & 0xC0 == 0xC0:
                                ptr = _struct.unpack('>H', resp[pos:pos+2])[0] & 0x3FFF
                                pos = ptr
                            else:
                                length = resp[pos]
                                name.append(resp[pos+1:pos+1+length].decode())
                                pos += 1 + length
                        hosts.append('.'.join(name))
                    offset += rdlen
                return hosts

            mx_hosts = []
            try:
                mx_hosts = await asyncio.to_thread(_dns_mx, email_domain)
            except Exception:
                pass
            if not mx_hosts:
                mx_hosts = [email_domain]
            has_ipv4 = False
            for mx in mx_hosts:
                try:
                    if await asyncio.get_running_loop().getaddrinfo(
                            mx.rstrip('.'), 25, family=_socket.AF_INET,
                            type=_socket.SOCK_STREAM):
                        has_ipv4 = True
                        break
                except Exception:
                    pass
            if not has_ipv4:
                ipv4_warning = (f"'{email_domain}' hat keine IPv4-Mailserver — "
                                "der FRN-Sysman kann dort keine E-Mail zustellen. "
                                "Bitte Gmail, iCloud oder einen anderen großen Anbieter verwenden.")
        except Exception:
            pass  # Im Zweifel keine Warnung

        sysman_host = "sysman.freeradionetwork.de"
        sysman_port = 10025
        msg = self._build_frn_register_msg(callsign, name, email, city)
        log.info("FRN-Registrierung: %r <%s> Stadt %r via %s:%d", f"{callsign}, {name}", email, city,
                 sysman_host, sysman_port)
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(sysman_host, sysman_port), timeout=10
            )
            writer.write(msg)
            await writer.drain()
            response = await asyncio.wait_for(reader.readline(), timeout=10)
            writer.close()
            await writer.wait_closed()
        except Exception as e:
            log.warning("FRN-Registrierung fehlgeschlagen: %s", e)
            return web.json_response({"error": f"Verbindung zum Sysman fehlgeschlagen: {e}"}, status=502)

        resp_text = response.strip().decode(errors="replace")
        log.info("FRN-Sysman Antwort: %r", resp_text)
        if resp_text.upper() == "OK":
            result = {"status": "ok", "email": email}
            if ipv4_warning:
                result["warning"] = ipv4_warning
            return web.json_response(result)
        elif resp_text.upper() == "NOK":
            return web.json_response({
                "error": "Sysman hat abgelehnt (NOK). Mögliche Ursachen: "
                         "Rufzeichen+Name schon mit anderer E-Mail vergeben, Wegwerf-Adresse, "
                         "Name verstößt gegen die FRN-Regeln (freeradionetwork.de/please_read.html), "
                         "zu viele Anfragen, oder der Account ist gerade online. "
                         "Bitte direkt auf freeradionetwork.de registrieren."
            }, status=400)
        else:
            return web.json_response({"error": resp_text or "Unbekannte Sysman-Antwort"}, status=400)

    async def handle_clips(self, request):
        """Return list of configured quick-send clips (requires valid token)."""
        token = self._token_from(request)
        if not self._validate_token(token):
            return web.json_response({"error": "unauthorized"}, status=401)
        return web.json_response({"clips": self._load_clips()})

    async def handle_clip_recording_upload(self, request):
        """POST /api/clips/{id}/recording — save custom audio for a clip."""
        import re as _re
        # Clips sind fuer alle gleich -- aendern nur Admins (2026-10-19)
        _, err = await self._require_admin(request)
        if err:
            return err

        clip_id = request.match_info["id"]
        if not _re.match(r'^[a-z0-9_]{1,40}$', clip_id):
            return web.json_response({"error": "Ungültige Clip-ID"}, status=400)
        if not any(c["id"] == clip_id for c in self._load_clips()):
            return web.json_response({"error": "Clip nicht gefunden"}, status=404)

        data = await request.read()
        if len(data) < 200:
            return web.json_response({"error": "Audio zu kurz"}, status=400)
        if len(data) > 10 * 1024 * 1024:
            return web.json_response({"error": "Audio zu groß (max 10 MB)"}, status=400)

        self._CLIPS_DIR.mkdir(exist_ok=True)
        # Eindeutiger Temp-Name pro Request (nicht nur clip_id-basiert) --
        # sonst koennten zwei gleichzeitige Uploads fuer denselben Clip
        # (Doppelklick, zwei Tabs) sich denselben Temp-Pfad teilen und beim
        # Schreiben/ffmpeg-Lesen/Loeschen gegenseitig ins Gehege kommen,
        # bis hin zu einer aus beiden Uploads vermischten dest-Datei
        # (2026-08-19 Review-Fund).
        tmp  = self._CLIPS_DIR / f"_{clip_id}-{uuid.uuid4().hex}.tmp"
        dest = self._CLIPS_DIR / f"{clip_id}.wav"
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, tmp.write_bytes, data)
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-i", str(tmp),
                "-ar", "8000", "-ac", "1", str(dest),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await proc.wait()
        finally:
            tmp.unlink(missing_ok=True)

        if not dest.exists() or dest.stat().st_size < 100:
            return web.json_response({"error": "Konvertierung fehlgeschlagen"}, status=500)

        log.info("Clip '%s': eigene Aufnahme gespeichert (%d Bytes)", clip_id, dest.stat().st_size)
        return web.json_response({"ok": True})

    async def handle_clip_recording_delete(self, request):
        """DELETE /api/clips/{id}/recording — remove custom recording, fall back to TTS."""
        import re as _re
        # Clips sind fuer alle gleich -- aendern nur Admins (2026-10-19)
        _, err = await self._require_admin(request)
        if err:
            return err

        clip_id = request.match_info["id"]
        if not _re.match(r'^[a-z0-9_]{1,40}$', clip_id):
            return web.json_response({"error": "Ungültige Clip-ID"}, status=400)

        recorded = self._CLIPS_DIR / f"{clip_id}.wav"
        if recorded.exists():
            recorded.unlink()
            log.info("Clip '%s': eigene Aufnahme gelöscht → TTS", clip_id)
        return web.json_response({"ok": True})

    async def handle_frn_networks(self, request):
        """Return list of available FRN room names (requires valid token).

        Uses the configured ``frn_stream_account`` credentials to query the FRN
        server, or falls back to the names of already-loaded rooms.
        """
        token = self._token_from(request)
        if not self._validate_token(token):
            return web.json_response({"error": "unauthorized"}, status=401)

        acct     = self.cfg.get("frn_stream_account", {})
        email    = acct.get("email",    "").strip()
        password = acct.get("password", "").strip()

        if email and password:
            networks = await self._fetch_frn_networks(email, password)
        else:
            # Fall back to currently loaded rooms
            networks = [r.name for r in self.rooms.values()]

        return web.json_response({"networks": networks})

    async def handle_stream_proxy(self, request):
        """Proxy Icecast stream → same-origin for Web Audio API (local/direct access)."""
        mount   = request.match_info["mount"]
        icecast = self.cfg.get("icecast", {})
        url     = f"http://{icecast.get('host','localhost')}:{icecast.get('port',8000)}/{mount}.mp3"
        try:
            async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(connect=5, total=None)) as s:
                async with s.get(url) as ice:
                    if ice.status != 200:
                        return web.Response(status=ice.status)
                    resp = web.StreamResponse(headers={
                        "Content-Type": "audio/mpeg",
                        "Cache-Control": "no-cache",
                        "Access-Control-Allow-Origin": "*",
                    })
                    await resp.prepare(request)
                    try:
                        async for chunk in ice.content.iter_chunked(8192):
                            await resp.write(chunk)
                    except (asyncio.CancelledError, ConnectionResetError):
                        pass
                    return resp
        except Exception as e:
            log.debug("Stream proxy [%s]: %s", mount, e)
            return web.Response(status=502, text="Stream unavailable")

    async def handle_room_clients(self, request):
        """Return list of clients currently in a room (requires valid token).

        Triggers a FRN connection for the room if it is not yet connected,
        so the client list arrives as soon as possible.
        """
        token = self._token_from(request)
        if not self._validate_token(token):
            return web.json_response({"error": "unauthorized"}, status=401)
        mount = request.match_info["mount"]
        room  = self.rooms.get(mount)
        if not room:
            return web.json_response({"error": "not found"}, status=404)

        # Ensure we have a live connection so MARKER_CLIENTS updates flow in
        if not room._connected:
            try:
                await asyncio.wait_for(room.ensure_connected(), timeout=5.0)
                # Wait briefly for the initial client-list packet
                for _ in range(15):
                    if room._clients:
                        break
                    await asyncio.sleep(0.2)
            except Exception as e:
                log.debug("room clients connect error [%s]: %s", mount, e)

        return web.json_response({
            "mount":   mount,
            "name":    room.name,
            "clients": [
                {
                    "callsign": c.get("ON", "?"),
                    "desc":     c.get("DS", ""),
                    "type":     c.get("CL", "2"),  # 0=crosslink 1=gateway 2=PC
                }
                for c in room._clients
            ],
        })

    async def handle_rx_ws(self, request):
        """WebSocket endpoint that streams decoded PCM audio from an FRN room.

        The client receives raw s16le PCM frames at 8 kHz mono (3200 bytes each,
        200 ms per frame). Use Web Audio API on the browser side to schedule
        and play the buffers.
        """
        token = self._token_from(request)
        if not self._validate_token(token):
            return await self._ws_abweisen(request)

        mount = request.rel_url.query.get("room", "")
        room  = self.rooms.get(mount)
        if not room:
            return web.Response(status=404, text=f"Room '{mount}' not found")

        if room._gsm_dec is None:
            return web.Response(status=503, text="GSM decoder not available")

        ws = web.WebSocketResponse(protocols=("frn",))
        await ws.prepare(request)

        if not room._connected:
            try:
                await asyncio.wait_for(room.ensure_connected(), timeout=5.0)
            except Exception as e:
                await ws.close(message=f"FRN connect failed: {e}".encode())
                return ws

        room._rx_clients.add(ws)
        log.info("RX WS connected: room=%s total_rx=%d", mount, len(room._rx_clients))
        try:
            async for _msg in ws:
                pass   # keep connection alive; client sends nothing
        except Exception:
            pass
        finally:
            room._rx_clients.discard(ws)
            log.info("RX WS closed: room=%s total_rx=%d", mount, len(room._rx_clients))

        return ws

    # ── WebSocket ──────────────────────────────────────────────────────────

    async def _ws_abweisen(self, request):
        """Ungueltiger/widerrufener Token: WS annehmen und mit 4001 schliessen.
        Ein HTTP-401 vor dem Upgrade sieht der Browser nur als 1006 -- die
        Seite versuchte es dann alle 5 s neu, statt zum Login zu wechseln."""
        ws = web.WebSocketResponse(protocols=("frn",))
        if not ws.can_prepare(request).ok:
            return web.Response(status=401, text="Unauthorized")
        await ws.prepare(request)
        await ws.close(code=4001, message=b"unauthorized")
        return ws

    async def handle_ws(self, request):
        token = self._token_from(request)
        info  = self._validate_token(token)
        if not info:
            return await self._ws_abweisen(request)

        mount = request.rel_url.query.get("room", "")
        room  = self.rooms.get(mount)
        if not room:
            return web.Response(status=404, text=f"Room '{mount}' not found")

        ws = web.WebSocketResponse(protocols=("frn",))
        await ws.prepare(request)
        callsign = info["callsign"]
        log.info("WS connected: user=%s room=%s", info["user"], mount)
        # Sendefenster der Web-Sendung (19.12.): Archiv und Roberts Verlauf
        # bekommen den Namen des Web-Senders statt der Stimmerkennung (XTTS-Klon)
        web_sprecher = self._web_sprecher(info)
        web_t0: float | None = None

        def _web_start():
            nonlocal web_t0
            web_t0 = time.time()

        def _web_ende():
            nonlocal web_t0
            if web_t0 is not None:
                self._web_tx_merken(room.name, web_t0, time.time(), web_sprecher)
                web_t0 = None

        in_tx        = False
        waiting_tx   = False          # TX beantragt, Genehmigung ausstehend
        pre_buf: list[bytes] = []     # PCM-Puffer während der Wartezeit
        _tx_approval_task = None
        src_rate     = 48000
        native_buf   = np.array([], dtype=np.float32)
        native_block = 960
        agc_state: dict = {"gain": 1.0}   # Pegel-Angleichung, siehe _tx_agc
        block_8k     = 160

        frn_email    = info.get("frn_email", "")
        frn_password = info.get("frn_password", "")
        user_key     = (frn_email, mount) if frn_email else None
        # Bestehende User-TX-Verbindung wiederverwenden (kein Disconnect zwischen Drücken)
        user_tx_conn = self._user_tx_conns.get(user_key) if user_key else None
        tx_conn      = user_tx_conn or room

        room._chat_clients.add(ws)
        self._ws_users[id(ws)] = info["user"].lower()
        try:
            await ws.send_json({"type": "ready", "callsign": callsign,
                                "room": room.name})

            async for msg in ws:
                if msg.type == web.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        data = {"cmd": msg.data}

                    cmd = data.get("cmd", "")

                    if cmd == "PTT_START":
                        src_rate     = int(data.get("sampleRate", 48000))
                        native_block = max(1, int(block_8k * src_rate / 8000))
                        native_buf   = np.array([], dtype=np.float32)
                        pre_buf      = []

                        if room._tx_lock.locked():
                            await ws.send_json({"type": "error",
                                                "msg": "Raum belegt (jemand sendet)"})
                            continue

                        # Lock sofort belegen — kein yield zwischen check und acquire
                        # (asyncio.Lock.acquire() ist atomisch wenn Lock frei ist)
                        await room._tx_lock.acquire()
                        waiting_tx = True
                        await ws.send_json({"type": "tx_waiting"})

                        async def _request_and_notify():
                            nonlocal in_tx, waiting_tx, pre_buf, user_tx_conn, tx_conn
                            ok = False
                            try:
                                try:
                                    # Eigene FRN-Verbindung aufbauen (lazy, Retry bei BLOCK)
                                    conn = await self._resolve_user_tx_conn(
                                        user_key, frn_email, frn_password, room, callsign, info)
                                    if conn:
                                        user_tx_conn = conn
                                        tx_conn = conn
                                    ok = await tx_conn.request_tx(sofort=True)
                                finally:
                                    room._tx_lock.release()
                                    waiting_tx = False

                                if ok:
                                    in_tx = True
                                    _web_start()
                                    for chunk in pre_buf:
                                        await tx_conn.send_pcm(chunk)
                                    pre_buf = []
                                    try:
                                        await ws.send_json({"type": "tx_active", "beep": True})
                                    except Exception:
                                        # WS already closed — release TX immediately
                                        await tx_conn.end_tx()
                                        _web_ende()
                                        in_tx = False
                                elif not asyncio.current_task().cancelled():
                                    pre_buf = []
                                    await ws.send_json({"type": "error",
                                                        "msg": "TX nicht genehmigt (Kanal belegt)"})
                            except asyncio.CancelledError:
                                raise
                            except Exception as e:
                                log.warning("[%s] TX-Task Fehler: %s", room.name, e)
                                try:
                                    await ws.send_json({"type": "error", "msg": f"TX-Fehler: {e}"})
                                except Exception:
                                    pass

                        _tx_approval_task = asyncio.create_task(_request_and_notify())

                    elif cmd == "PTT_STOP":
                        was_active = in_tx or waiting_tx
                        waiting_tx = False
                        if _tx_approval_task and not _tx_approval_task.done():
                            _tx_approval_task.cancel()
                            _tx_approval_task = None
                        if in_tx:
                            await tx_conn.end_tx()
                            _web_ende()
                            in_tx = False
                        if was_active:
                            await ws.send_json({"type": "tx_stopped"})

                    elif cmd == "CHAT":
                        text = str(data.get("text", "")).strip()
                        if text:
                            await room.ensure_connected()
                            await room.send_text(text)
                            # Echo back to all chat clients including sender
                            await room._dispatch_message(callsign, text)
                            if _ARCHIVE_AVAILABLE:
                                _archive.add_chat_message(room.name, callsign, text)

                    elif cmd == "PLAY_CLIP":
                        if in_tx or waiting_tx:
                            await ws.send_json({"type": "error",
                                                "msg": "PTT aktiv — bitte erst loslassen"})
                            continue
                        if room._tx_lock.locked():
                            await ws.send_json({"type": "error",
                                                "msg": "Raum belegt (jemand sendet)"})
                            continue

                        clip_id   = data.get("id", "")
                        clip_list = self._load_clips()
                        clip      = next((c for c in clip_list if c["id"] == clip_id), None)
                        if not clip:
                            await ws.send_json({"type": "error",
                                                "msg": f"Clip '{clip_id}' nicht gefunden"})
                            continue

                        clip_text = clip["text"].replace("{callsign}", callsign)
                        clip_lang = "de"

                        await room._tx_lock.acquire()
                        waiting_tx = True
                        await ws.send_json({"type": "tx_waiting"})

                        async def _play_clip_task(ct=clip_text, cl=clip_lang):
                            nonlocal in_tx, waiting_tx, user_tx_conn, tx_conn
                            ok = False
                            try:
                                try:
                                    conn = await self._resolve_user_tx_conn(
                                        user_key, frn_email, frn_password, room, callsign, info)
                                    if conn:
                                        user_tx_conn = conn
                                        tx_conn = conn
                                    ok = await tx_conn.request_tx(timeout=10.0)
                                finally:
                                    room._tx_lock.release()
                                    waiting_tx = False

                                if ok:
                                    in_tx = True
                                    _web_start()
                                    await ws.send_json({"type": "tx_active", "beep": True})
                                    try:
                                        pcm = await self._get_clip_pcm(clip_id, ct, cl)
                                        for i in range(0, len(pcm), PCM_PACKET_BYTES):
                                            await tx_conn.send_pcm(pcm[i:i + PCM_PACKET_BYTES])
                                            await asyncio.sleep(PCM_PACKET_BYTES / (8000 * 2))
                                    except asyncio.CancelledError:
                                        raise  # PTT_STOP übernimmt end_tx + tx_stopped
                                    except Exception as e:
                                        log.warning("[%s] Clip-PCM-Fehler: %s", room.name, e)
                                    finally:
                                        if in_tx:
                                            await tx_conn.end_tx()
                                            _web_ende()
                                            in_tx = False
                                    if not asyncio.current_task().cancelled():
                                        await ws.send_json({"type": "tx_stopped"})
                                elif not asyncio.current_task().cancelled():
                                    await ws.send_json({"type": "error",
                                                        "msg": "TX nicht genehmigt (Kanal belegt)"})
                            except asyncio.CancelledError:
                                raise
                            except Exception as e:
                                log.warning("[%s] Clip-Task Fehler: %s", room.name, e)
                                try:
                                    await ws.send_json({"type": "error", "msg": f"TX-Fehler: {e}"})
                                except Exception:
                                    pass

                        _tx_approval_task = asyncio.create_task(_play_clip_task())

                    elif cmd == "SPEAK_VOICE":
                        if in_tx or waiting_tx:
                            await ws.send_json({"type": "error",
                                                "msg": "PTT aktiv — bitte erst loslassen"})
                            continue
                        if room._tx_lock.locked():
                            await ws.send_json({"type": "error",
                                                "msg": "Raum belegt (jemand sendet)"})
                            continue
                        vcfg = self.cfg.get("voice", {})
                        if not (vcfg.get("enabled", False)
                                and (vcfg.get("xtts_url") or "").strip()):
                            await ws.send_json({"type": "error",
                                                "msg": "Sprach-Funktion ist deaktiviert"})
                            continue

                        voice_text = (data.get("text") or "").strip()
                        if not voice_text:
                            await ws.send_json({"type": "error", "msg": "Kein Text"})
                            continue
                        if len(voice_text) > 500:
                            voice_text = voice_text[:500]
                        voice_lang = vcfg.get("language", "de")

                        await room._tx_lock.acquire()
                        waiting_tx = True
                        await ws.send_json({"type": "voice_synth"})

                        async def _speak_voice_task(vt=voice_text, vl=voice_lang):
                            nonlocal in_tx, waiting_tx, user_tx_conn, tx_conn
                            ok = False
                            # room._tx_lock wurde oben SYNCHRON vor dem Erzeugen dieses
                            # Tasks belegt. lock_held verfolgt, ob WIR sie noch freigeben
                            # muessen -- die zweite Phase (Verbindungsaufbau/request_tx)
                            # hat ihr eigenes finally, das lock_held auf False setzt,
                            # BEVOR sie selbst freigibt. Ohne dieses aeussere try/finally
                            # (frueher: nur "except Exception" um die TTS-Synthese) blieb
                            # der Lock fuer immer belegt, wenn der Task waehrend der
                            # Synthese abgebrochen wurde (WS-Verbindung weg waehrend XTTS
                            # noch rechnet) -- asyncio.CancelledError ist seit Python 3.8
                            # eine BaseException, "except Exception" faengt sie NICHT,
                            # der Raum blieb fuer ALLE Nutzer bis zum Prozess-Neustart
                            # gesperrt (2026-08-19 Review-Fund, live-brechender Bug).
                            lock_held = True
                            try:
                                # Stimme ERST synthetisieren (dauert einige Sekunden), bevor
                                # der Sender getastet wird — sonst toter Träger während TTS.
                                try:
                                    pcm = await self._get_voice_pcm(
                                        vt, vl, self._user_speaker(info["user"]),
                                        force_xtts=True)
                                except asyncio.CancelledError:
                                    raise
                                except Exception as e:
                                    log.warning("[%s] Voice-TTS-Fehler: %s", room.name, e)
                                    await ws.send_json({"type": "error",
                                                        "msg": f"Sprach-Fehler: {e}"})
                                    return

                                await ws.send_json({"type": "tx_waiting"})
                                try:
                                    conn = await self._resolve_user_tx_conn(
                                        user_key, frn_email, frn_password, room, callsign, info)
                                    if conn:
                                        user_tx_conn = conn
                                        tx_conn = conn
                                    ok = await tx_conn.request_tx(timeout=10.0)
                                finally:
                                    room._tx_lock.release()
                                    lock_held = False
                                    waiting_tx = False

                                if ok:
                                    in_tx = True
                                    _web_start()
                                    await ws.send_json({"type": "tx_active", "beep": True})
                                    try:
                                        for i in range(0, len(pcm), PCM_PACKET_BYTES):
                                            await tx_conn.send_pcm(pcm[i:i + PCM_PACKET_BYTES])
                                            await asyncio.sleep(PCM_PACKET_BYTES / (8000 * 2))
                                    except asyncio.CancelledError:
                                        raise
                                    except Exception as e:
                                        log.warning("[%s] Voice-PCM-Fehler: %s", room.name, e)
                                    finally:
                                        if in_tx:
                                            await tx_conn.end_tx()
                                            _web_ende()
                                            in_tx = False
                                    if not asyncio.current_task().cancelled():
                                        await ws.send_json({"type": "tx_stopped"})
                                elif not asyncio.current_task().cancelled():
                                    await ws.send_json({"type": "error",
                                                        "msg": "TX nicht genehmigt (Kanal belegt)"})
                            except asyncio.CancelledError:
                                raise
                            except Exception as e:
                                log.warning("[%s] Voice-Task Fehler: %s", room.name, e)
                                try:
                                    await ws.send_json({"type": "error", "msg": f"TX-Fehler: {e}"})
                                except Exception:
                                    pass
                            finally:
                                if lock_held:
                                    room._tx_lock.release()
                                    waiting_tx = False

                        _tx_approval_task = asyncio.create_task(_speak_voice_task())

                elif msg.type == web.WSMsgType.BINARY:
                    if not in_tx and not waiting_tx:
                        continue
                    pcm_in = np.frombuffer(msg.data, dtype="<i2").astype(np.float32)
                    if src_rate == 8000:
                        pcm_8k = np.clip(self._tx_agc(agc_state, pcm_in),
                                         -32768, 32767).astype("<i2").tobytes()
                        if waiting_tx:
                            pre_buf.append(pcm_8k)
                        else:
                            await tx_conn.send_pcm(pcm_8k)
                    else:
                        native_buf = np.append(native_buf, pcm_in)
                        while len(native_buf) >= native_block:
                            chunk      = native_buf[:native_block]
                            native_buf = native_buf[native_block:]
                            resampled  = sp_resample(chunk, block_8k)
                            pcm_bytes  = np.clip(self._tx_agc(agc_state, resampled),
                                                 -32768, 32767).astype("<i2").tobytes()
                            if waiting_tx:
                                pre_buf.append(pcm_bytes)
                            else:
                                await tx_conn.send_pcm(pcm_bytes)

                elif msg.type in (web.WSMsgType.ERROR, web.WSMsgType.CLOSE):
                    break

        except Exception as e:
            log.error("WS error: %s", e)
        finally:
            # Cancel pending TX-approval task first
            if _tx_approval_task and not _tx_approval_task.done():
                _tx_approval_task.cancel()
            # Send RX0 if TX0 was already sent but WS closed before PTT_STOP.
            # This covers both: in_tx (TX active) and waiting_tx (TX0 sent,
            # TX_APPROVE not yet received). Without RX0 the FRN server keeps
            # the client locked in TX-pending state and won't approve the next TX0.
            if in_tx or waiting_tx:
                try:
                    await tx_conn.end_tx()
                    _web_ende()
                except Exception:
                    pass
            # user_tx_conn bleibt am Leben (in self._user_tx_conns) für nächsten PTT-Druck
            room._chat_clients.discard(ws)
            self._ws_users.pop(id(ws), None)
            log.info("WS closed: user=%s", info["user"])

        return ws

    # ── Archiv-Handler ─────────────────────────────────────────────────────

    async def handle_archive_page(self, request):
        html_path = Path(__file__).parent / "archive_page.html"
        if html_path.exists():
            return self._seite(html_path)
        return web.Response(text="Archive page not found.", content_type="text/html")

    async def handle_debug_page(self, request):
        """GET /debug -- eigenstaendige Seite fuer die Ablaufverfolgung
        (Login + API-Aufrufe wie das DEBUG-Reiter im Hauptpanel, nur als
        eigenes Fenster/Tab nutzbar, siehe debug_page.html)."""
        html_path = Path(__file__).parent / "debug_page.html"
        if html_path.exists():
            return web.FileResponse(html_path)
        return web.Response(text="Debug page not found.", content_type="text/html")

    async def handle_archive_api(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        q      = request.rel_url.query
        limit  = self._int_param(q, "limit", 100, 1, 500)
        offset = self._int_param(q, "offset", 0, 0, 10**9)
        room   = q.get("room",   "")
        search = q.get("search", "")
        date_from = q.get("from", "")
        date_to   = q.get("to",   "")
        # name=Robert oder name=alle: nur Durchsagen, in denen der KI-Funker
        # genannt wird -- seine eigenen und die der anderen Bots nicht.
        bot_namen = self._bot_namen()
        name = q.get("name", "")
        namen = None
        if name == "alle":
            namen = [t for trig in bot_namen.values() for t in trig]
        elif name in bot_namen:
            namen = bot_namen[name]
        ohne = list(bot_namen) if namen else None
        loop = asyncio.get_running_loop()
        gesondert = self._archiv_gesondert()
        entries, total = await loop.run_in_executor(
            None, _archive.query_entries, limit, offset, room, search, date_from, date_to,
            namen, ohne, gesondert
        )
        rooms = await loop.run_in_executor(None, _archive.get_rooms)
        # Sprecher-Details (Aehnlichkeiten) nur fuer Admins -- das Archiv ist
        # oeffentlich, die Werte sind ein Admin-Werkzeug.
        info = self._validate_token(self._token_from(request))
        if not (info and info.get("is_admin")):
            for e in entries:
                e.pop("sprecher", None)
        # Warteschlange: .meta-Dateien die noch nicht transkribiert wurden
        wav_dir = Path(self.cfg.get("transcription", {}).get("wav_dir", "/opt/FRN/recordings"))
        pending = len(list(wav_dir.glob("*.meta")))
        return web.json_response({"entries": entries, "total": total, "rooms": rooms,
                                  "pending": pending, "bot_namen": list(bot_namen),
                                  "gesondert": gesondert})

    def _archiv_gesondert(self) -> list[str]:
        """Raeume, die im Archiv getrennt stehen (nicht unter "Alle Raeume"):
        die Spielwiese der KI-Funker (10.11.2026)."""
        raum = (self.cfg.get("voice", {}).get("spielwiese") or {}).get("raum")
        return [raum] if raum else []

    async def handle_archive_stats(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        days = self._int_param(request.rel_url.query, "days", 30, 1, 3650)
        loop = asyncio.get_running_loop()
        stats = await loop.run_in_executor(None, _archive.get_stats, days,
                                           self._archiv_gesondert())
        return web.json_response(stats)

    async def handle_archive_comments_get(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        entry_id = int(request.match_info["id"])
        loop = asyncio.get_running_loop()
        comments = await loop.run_in_executor(None, _archive.get_comments, entry_id)
        return web.json_response({"comments": comments})

    async def handle_archive_comments_post(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        entry_id = int(request.match_info["id"])
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "bad request"}, status=400)
        text = str(body.get("text", "")).strip()
        if not text:
            return web.json_response({"error": "text required"}, status=400)
        if len(text) > 500:
            return web.json_response({"error": "text too long (max 500)"}, status=400)
        loop = asyncio.get_running_loop()
        cid = await loop.run_in_executor(None, _archive.add_comment, entry_id, text)
        if cid is None:
            return web.json_response({"error": "Eintrag existiert nicht (mehr)"}, status=404)
        return web.json_response({"ok": True, "id": cid})

    async def handle_archive_chat_api(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.json_response({"error": "archive not available"}, status=503)
        q      = request.rel_url.query
        limit  = self._int_param(q, "limit", 100, 1, 500)
        offset = self._int_param(q, "offset", 0, 0, 10**9)
        room   = q.get("room",   "")
        search = q.get("search", "")
        loop = asyncio.get_running_loop()
        messages, total = await loop.run_in_executor(
            None, _archive.query_chat_messages, limit, offset, room, search,
            self._archiv_gesondert()
        )
        rooms = await loop.run_in_executor(None, _archive.get_chat_rooms)
        return web.json_response({"messages": messages, "total": total, "rooms": rooms,
                                  "gesondert": self._archiv_gesondert()})

    # Safari auf iPhone/iPad spielt kein Opus im Ogg-Container: der Balken
    # rast beim Druck auf Play durch, ohne dass ein Ton kommt (2026-09-22 vom
    # User gemeldet). Deshalb auf Anfrage (?fmt=m4a) eine AAC-Fassung
    # ausliefern, die iOS beherrscht. Die Seite entscheidet selbst, ob sie sie
    # braucht -- ueber canPlayType, nicht ueber die Browser-Kennung.
    # Gemessen auf dem Pi: 0,18 s je Aufnahme, 16 kB statt 3,7 kB. Ergebnis
    # landet im Zwischenspeicher, jede Aufnahme wird also hoechstens einmal
    # umgewandelt.
    _M4A_CACHE_MAX = 3000        # Dateien; darueber fliegen die aeltesten raus

    _m4a_sperren: dict = {}

    def _m4a_pfad(self, opus_path: Path) -> Path:
        d = _archive.AUDIO_DIR.parent / "audio-m4a"
        d.mkdir(parents=True, exist_ok=True)
        return d / (opus_path.stem + ".m4a")

    def _m4a_aufraeumen(self, ordner: Path) -> None:
        dateien = sorted(ordner.glob("*.m4a"), key=lambda f: f.stat().st_mtime)
        for f in dateien[:-self._M4A_CACHE_MAX]:
            try:
                f.unlink()
            except OSError:
                pass

    @staticmethod
    def _int_param(q, name: str, standard: int, mini: int, maxi: int) -> int:
        """Zahl aus der Query, begrenzt. limit=-1 hiess fuer SQLite "alles"
        (ganzes Archiv ohne Anmeldung), limit=abc gab einen 500 (2026-10-19)."""
        try:
            wert = int(q.get(name, standard))
        except (TypeError, ValueError):
            wert = standard
        return max(mini, min(maxi, wert))

    async def handle_archive_audio(self, request):
        if not _ARCHIVE_AVAILABLE:
            return web.Response(status=503)
        filename  = request.match_info["filename"]
        # Sicherheit: kein Pfad-Traversal
        if "/" in filename or "\\" in filename or ".." in filename:
            return web.Response(status=400)
        audio_path = _archive.AUDIO_DIR / filename
        if not audio_path.exists():
            return web.Response(status=404)

        if request.query.get("fmt") == "m4a":
            ziel = self._m4a_pfad(audio_path)
            # Je Datei nur eine Umwandlung; Safari schickt beim Abspielen
            # mehrere Bereichsanfragen parallel. Die zweite wartete nicht und
            # lieferte die halb geschriebene Datei, oder ein zweites ffmpeg -y
            # kuerzte sie unter der ersten weg (2026-10-19 Review-Fund).
            if len(self._m4a_sperren) > 500:   # nur belegte behalten
                self._m4a_sperren = {k: v for k, v in self._m4a_sperren.items() if v.locked()}
            sperre = self._m4a_sperren.setdefault(ziel.name, asyncio.Lock())
            async with sperre:
                # Aelter als das Original = Cache eines frueheren Eintrags mit
                # demselben (wiederverwendeten) Dateinamen -> neu umwandeln
                veraltet = (not ziel.exists() or ziel.stat().st_size == 0
                            or ziel.stat().st_mtime < audio_path.stat().st_mtime)
                if veraltet:
                    tmp = ziel.with_name(f".{ziel.stem}-{uuid.uuid4().hex[:8]}.m4a")
                    proc = await asyncio.create_subprocess_exec(
                        "ffmpeg", "-y", "-loglevel", "error", "-i", str(audio_path),
                        "-c:a", "aac", "-b:a", "48k", "-movflags", "+faststart",
                        str(tmp),
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.PIPE)
                    try:
                        _, err = await asyncio.wait_for(proc.communicate(), timeout=60.0)
                    except asyncio.TimeoutError:
                        proc.kill()
                        err = b"Zeitueberschreitung"
                    if proc.returncode != 0 or not tmp.exists() or tmp.stat().st_size == 0:
                        log.warning("AAC-Umwandlung fehlgeschlagen (%s): %.200s",
                                    filename, (err or b"").decode("utf-8", "replace"))
                        tmp.unlink(missing_ok=True)
                        # Lieber das Original ausliefern als gar nichts
                        return web.FileResponse(audio_path,
                                                headers={"Content-Type": "audio/ogg"})
                    os.replace(tmp, ziel)   # erst fertig, dann sichtbar
                    self._m4a_aufraeumen(ziel.parent)
            # FileResponse beherrscht Bereichsanfragen -- die braucht Safari.
            return web.FileResponse(ziel, headers={"Content-Type": "audio/mp4"})

        return web.FileResponse(audio_path, headers={"Content-Type": "audio/ogg"})

    # ── CORS middleware ────────────────────────────────────────────────────

    @web.middleware
    async def cors_middleware(self, request, handler):
        if request.method == "OPTIONS":
            return web.Response(headers={
                "Access-Control-Allow-Origin":  "*",
                "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS",
                "Access-Control-Allow-Headers": "Content-Type, X-Token",
            })
        resp = await handler(request)
        resp.headers["Access-Control-Allow-Origin"] = "*"
        return resp

    # ── App ────────────────────────────────────────────────────────────────

    async def _on_startup(self, _app):
        await self._discover_rooms()
        self._tagesprogramm_task = asyncio.create_task(self._tagesprogramm_loop())
        self._rueckblick_task = asyncio.create_task(self._rueckblick_loop())
        self._spiel_task = asyncio.create_task(self._spiel_loop())
        self._panel_warm_task = asyncio.create_task(self._panel_warm_loop())
        self._telegram_task = asyncio.create_task(self._telegram_loop())
        self._suchhinweis_task = asyncio.create_task(self._suchhinweis_vorbereiten())
        self._stoerung_task = asyncio.create_task(self._stoerung_loop())
        self._relay_task = asyncio.create_task(self._relay_loop())

    def build_app(self) -> web.Application:
        app = web.Application(middlewares=[self.cors_middleware])
        app.router.add_route("OPTIONS", "/{path:.*}", lambda r: web.Response())
        app.on_startup.append(self._on_startup)
        app.on_cleanup.append(self._on_cleanup_bot_state)

        # Public
        app.router.add_get ("/",                   self.handle_root)
        app.router.add_get ("/tx_processor.js",    self.handle_worklet)
        app.router.add_post("/api/login",           self.handle_login)
        app.router.add_post("/api/logout",          self.handle_logout)
        app.router.add_get ("/api/rooms",           self.handle_rooms)
        app.router.add_get ("/api/config",          self.handle_config)
        app.router.add_get ("/stream/{mount}.mp3",            self.handle_stream_proxy)
        app.router.add_get   ("/api/clips",                          self.handle_clips)
        app.router.add_post  ("/api/clips/{id}/recording",          self.handle_clip_recording_upload)
        app.router.add_delete("/api/clips/{id}/recording",          self.handle_clip_recording_delete)
        app.router.add_get ("/api/frn-networks",              self.handle_frn_networks)
        app.router.add_get ("/api/rooms/{mount}/clients",    self.handle_room_clients)
        app.router.add_get ("/api/voice/auto-reply",         self.handle_voice_auto_reply)
        app.router.add_post("/api/voice/auto-reply",         self.handle_voice_auto_reply)
        app.router.add_get ("/api/voice/my-settings",        self.handle_voice_my_settings)
        app.router.add_post("/api/voice/my-settings",        self.handle_voice_my_settings)
        app.router.add_post("/api/voice/sample",             self.handle_voice_sample_upload)
        app.router.add_post("/api/voice/preview",            self.handle_voice_preview)
        app.router.add_get ("/ws",                           self.handle_ws)
        app.router.add_get ("/rx",                           self.handle_rx_ws)

        # Debug (eigene Seite -- User-Wunsch 2026-08-13, war nur Reiter im
        # Hauptpanel und liess sich schwer als eigenes Fenster/Tab offen halten)
        app.router.add_get("/debug",                          self.handle_debug_page)

        # Archiv
        app.router.add_get("/archive",                        self.handle_archive_page)
        app.router.add_get("/api/archive",                    self.handle_archive_api)
        app.router.add_get("/api/archive/audio/{filename}",   self.handle_archive_audio)
        app.router.add_get("/api/archive/chat",               self.handle_archive_chat_api)
        app.router.add_get("/api/archive/stats",              self.handle_archive_stats)
        app.router.add_get ("/api/archive/{id}/comments",    self.handle_archive_comments_get)
        app.router.add_post("/api/archive/{id}/comments",    self.handle_archive_comments_post)

        # Admin (require token + is_admin)
        app.router.add_get   ("/api/admin/users",           self.handle_admin_users_list)
        app.router.add_post  ("/api/admin/users",           self.handle_admin_users_create)
        app.router.add_put   ("/api/admin/users/{username}", self.handle_admin_users_update)
        app.router.add_patch ("/api/admin/users/{username}", self.handle_admin_users_update)
        app.router.add_delete("/api/admin/users/{username}", self.handle_admin_users_delete)

        app.router.add_get   ("/api/admin/rooms",         self.handle_admin_rooms_list)
        app.router.add_post  ("/api/admin/rooms",         self.handle_admin_rooms_create)
        app.router.add_delete("/api/admin/rooms/{mount}", self.handle_admin_rooms_delete)
        app.router.add_put   ("/api/admin/rooms/{mount}", self.handle_admin_rooms_update)
        app.router.add_get   ("/api/admin/konten",            self.handle_admin_konten)
        app.router.add_get   ("/api/admin/spielwiese",        self.handle_admin_spielwiese)
        app.router.add_post  ("/api/admin/spielwiese",        self.handle_admin_spielwiese)
        app.router.add_post  ("/api/admin/spielwiese/start", self.handle_admin_spielwiese_start)
        app.router.add_post  ("/api/admin/spielwiese/stopp", self.handle_admin_spielwiese_stopp)
        app.router.add_post  ("/api/admin/spielwiese/trocken", self.handle_admin_spielwiese_trocken)
        app.router.add_post  ("/api/admin/konten/zuordnung",  self.handle_admin_konten_zuordnung)
        app.router.add_post  ("/api/admin/konten/konto",      self.handle_admin_konten_konto)
        app.router.add_delete("/api/admin/konten/konto",      self.handle_admin_konten_konto_delete)
        app.router.add_post  ("/api/admin/konten/anwenden",   self.handle_admin_konten_anwenden)

        app.router.add_get("/api/admin/status", self.handle_admin_status)
        app.router.add_get("/api/admin/debug-traces", self.handle_admin_debug_traces)
        app.router.add_get("/api/admin/spiel-debug", self.handle_admin_spiel_debug)
        app.router.add_get("/api/admin/plaene", self.handle_admin_plaene)
        app.router.add_post("/api/admin/plaene", self.handle_admin_plaene)
        app.router.add_post("/api/admin/debug-replay", self.handle_admin_debug_replay)
        app.router.add_get("/api/admin/speaker-id", self.handle_admin_speaker_id)
        app.router.add_post("/api/admin/speaker-id", self.handle_admin_speaker_id)
        app.router.add_post("/api/admin/speaker-id/enroll", self.handle_admin_speaker_enroll)
        app.router.add_get("/api/admin/speaker-id/uebersicht", self.handle_admin_speaker_uebersicht)
        app.router.add_delete("/api/admin/speaker-id/enrollments/{name}/{index}",
                              self.handle_admin_speaker_probe_delete)
        app.router.add_delete("/api/admin/speaker-id/enrollments/{name}",
                              self.handle_admin_speaker_delete)
        app.router.add_post("/api/admin/archive/{id}/enroll", self.handle_admin_archive_enroll)
        app.router.add_post("/api/admin/archive/{id}/callsign", self.handle_admin_archive_callsign)
        app.router.add_post("/api/admin/archive/{id}/kontrolle", self.handle_admin_archive_kontrolle)
        app.router.add_post("/api/admin/archive/{id}/kontrolle-ok", self.handle_admin_archive_kontrolle_ok)
        app.router.add_post("/api/admin/archive/{id}/whispertest", self.handle_admin_archive_whispertest)
        app.router.add_get ("/api/admin/archive/{id}/split-suggest", self.handle_admin_archive_split_suggest)
        app.router.add_post("/api/admin/archive/{id}/split", self.handle_admin_archive_split)
        app.router.add_post("/api/admin/archive/{id}/merge", self.handle_admin_archive_merge)
        app.router.add_get("/api/admin/debug-audio/{name}", self.handle_admin_debug_audio)
        app.router.add_get("/api/admin/overview", self.handle_admin_overview)

        app.router.add_get ("/api/admin/server",   self.handle_admin_server_get)
        app.router.add_post("/api/admin/server",   self.handle_admin_server_set)
        app.router.add_post("/api/admin/register", self.handle_admin_register)

        app.router.add_get ("/api/admin/auto-reply",        self.handle_admin_auto_reply)
        app.router.add_post("/api/admin/auto-reply",        self.handle_admin_auto_reply)
        app.router.add_get ("/api/admin/auto-reply/models", self.handle_admin_auto_reply_models)
        app.router.add_post("/api/admin/auto-reply/test",   self.handle_admin_auto_reply_test)
        app.router.add_get ("/api/admin/bot",       self.handle_admin_bot)
        app.router.add_get ("/api/admin/settings",  self.handle_admin_settings)
        app.router.add_post("/api/admin/settings",  self.handle_admin_settings)
        app.router.add_get ("/api/admin/nachrichten", self.handle_admin_nachrichten)
        app.router.add_post("/api/admin/nachrichten", self.handle_admin_nachrichten)
        app.router.add_get ("/api/admin/bots_weitere", self.handle_admin_bots_weitere)
        app.router.add_post("/api/admin/bots_weitere", self.handle_admin_bots_weitere)
        app.router.add_get ("/api/admin/rueckblick", self.handle_admin_rueckblick)
        app.router.add_post("/api/admin/rueckblick", self.handle_admin_rueckblick)
        app.router.add_get ("/api/admin/tagesprogramm", self.handle_admin_tagesprogramm)
        app.router.add_post("/api/admin/tagesprogramm", self.handle_admin_tagesprogramm)
        app.router.add_post("/api/admin/bot",       self.handle_admin_bot)
        app.router.add_get ("/api/admin/bot/raeume", self.handle_admin_bot_raeume)
        app.router.add_get ("/api/admin/gpubox", self.handle_admin_gpubox)
        app.router.add_post("/api/admin/gpubox", self.handle_admin_gpubox)
        app.router.add_get ("/api/admin/ki_dienste", self.handle_admin_ki_dienste)
        app.router.add_post("/api/admin/ki_dienste", self.handle_admin_ki_dienste)
        app.router.add_post("/api/admin/bot/raeume", self.handle_admin_bot_raeume)
        app.router.add_post("/api/admin/bot/test",  self.handle_admin_bot_test)
        app.router.add_post("/api/admin/bot/zwiegespraech", self.handle_admin_bot_zwiegespraech)
        app.router.add_post("/api/admin/bot/probe", self.handle_admin_bot_probe)
        app.router.add_post("/api/intern/sprechbeginn", self.handle_intern_sprechbeginn)
        app.router.add_post("/api/intern/sprechende", self.handle_intern_sprechende)
        app.router.add_get("/status",                self.handle_status_page)
        app.router.add_get("/api/admin/dienste",     self.handle_admin_dienste)
        app.router.add_get ("/api/admin/tts",       self.handle_admin_tts)
        app.router.add_post("/api/admin/tts",       self.handle_admin_tts)
        app.router.add_get ("/api/admin/tts/voices", self.handle_admin_tts_voices)
        app.router.add_post("/api/admin/tts/stimme", self.handle_admin_tts_stimme)
        app.router.add_post("/api/admin/tts/stimme-probe", self.handle_admin_tts_stimme_probe)
        app.router.add_get ("/api/admin/bot-chats",  self.handle_admin_bot_chats)
        app.router.add_get ("/api/admin/bot-prompt", self.handle_admin_bot_prompt)
        app.router.add_get ("/api/admin/notiz-vorschlaege", self.handle_admin_notiz_vorschlaege)
        app.router.add_post("/api/admin/prompt-groesse", self.handle_admin_prompt_groesse)
        app.router.add_post("/api/admin/notiz-vorschlaege", self.handle_admin_notiz_vorschlaege)
        app.router.add_post("/api/admin/bot-replay-archive", self.handle_admin_bot_replay_archive)
        app.router.add_post("/api/admin/transcribe-compare", self.handle_admin_transcribe_compare)
        app.router.add_get ("/api/admin/crosslink", self.handle_admin_crosslink)
        app.router.add_post("/api/admin/crosslink", self.handle_admin_crosslink)
        app.router.add_get ("/api/admin/zello", self.handle_admin_zello)
        app.router.add_post("/api/admin/zello", self.handle_admin_zello)
        app.router.add_get ("/api/admin/gemini-models", self.handle_admin_gemini_models)
        app.router.add_get ("/api/admin/llm-zeiten", self.handle_admin_llm_zeiten)
        app.router.add_get ("/api/admin/replay-anbieter", self.handle_admin_replay_anbieter)
        app.router.add_get ("/api/admin/mistral-models", self.handle_admin_mistral_models)

        return app


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="FRN Web TX Server")
    parser.add_argument("--config",     default=None,
                        help="Path to config.json (overrides defaults)")
    parser.add_argument("--host",       default="0.0.0.0")
    parser.add_argument("--port",       type=int, default=8765)
    parser.add_argument("--frn-server", default="localhost")
    parser.add_argument("--frn-port",   type=int, default=10024)
    parser.add_argument("--users",
        default=str(Path(__file__).parent.parent / "config" / "tx_users.json"))
    parser.add_argument("--rooms",
        default=str(Path(__file__).parent.parent / "config" / "tx_rooms.json"))
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    # Die Transkription liest dieselbe config.json wie der Server -- auch
    # wenn FRN_CONFIG nicht gesetzt ist (Start von Hand mit --config). Sonst
    # blieben Ausweich-Transkription und MQTT-Ausschluss still wirkungslos.
    if args.config and not os.environ.get("FRN_CONFIG"):
        os.environ["FRN_CONFIG"] = str(Path(args.config).resolve())
        try:
            import frn_transcription as _ft_cfg
            _ft_cfg._CFG_PFAD = Path(args.config).resolve()
        except ImportError:
            pass

    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(levelname)-5s %(name)s %(message)s",
    )

    server = TXServer(args)
    server.load_config()
    server.load_users()
    server.load_rooms()

    # ── Transkriptions-Pipeline initialisieren ────────────────────────────────
    if _TRANSCRIPTION_AVAILABLE:
        transcfg = server.cfg.get("transcription", {})
        # Fallback: config.ini einlesen falls kein JSON-Config
        if not transcfg:
            import configparser
            ini = configparser.ConfigParser()
            ini_path = _DATEN / "config.ini"
            if ini_path.exists():
                ini.read(ini_path)
                if ini.has_section("transcription"):
                    transcfg = dict(ini["transcription"])
        server._transcription_cfg = transcfg  # fuer handle_admin_archive_split (Whisper-Modell/Sprache)
        if transcfg.get("enabled", "yes").lower() in ("yes", "true", "1"):
            pipeline = TranscriptionPipeline.__new__(TranscriptionPipeline)
            pipeline.cfg      = transcfg
            pipeline.wav_dir  = Path(transcfg.get("wav_dir", "/opt/FRN/recordings"))
            pipeline.wav_dir.mkdir(parents=True, exist_ok=True)
            pipeline.log_file = Path(transcfg.get("log_file",
                                                    "/opt/FRN/stream/transcription.log"))
            # Auto-Antwort-Hook: Namensnennung → Ollama-Vorschlag an Web-Clients
            pipeline.on_transcript = server.on_transcript
            pipeline.resolve_callsign = server.bot_archive_callsign
            pipeline.sprecher_info = server.sprecher_info
            pipeline.on_archived = server.archive_nachbearbeiten
            pipeline.resolve_known_text = server.resolve_known_text
            pipeline.ist_angesprochen = server.bot_angesprochen
            pipeline.debug_trace = server.debug_trace_step
            log.info("Transkription aktiviert (Aufnahmen via frn_stream.py)")

            # Tasks erst im laufenden Loop starten (on_startup)
            async def _start_pipeline(app):
                pipeline._setup_cleanup()

            # Ohne das hier laeuft der Meta-Watcher (alle 2s, Backlog-Aufholung)
            # bei SIGTERM einfach unbeirrt weiter -- aiohttp kennt den Task nicht
            # und wartet nicht auf ihn, aber der Prozess haengt trotzdem, bis
            # systemd nach TimeoutStopSec (90s) mit SIGKILL nachhilft. Sauber
            # abbrechen statt totschlagen lassen.
            async def _stop_pipeline(app):
                log.info("Beende Transkriptions-Pipeline (Meta-Watcher/Cleanup)...")
                for t in (getattr(pipeline, "_task_cleanup", None),
                          getattr(pipeline, "_task_meta", None)):
                    if t:
                        t.cancel()
                try:
                    # Obergrenze: falls die Kuendigung ausnahmsweise mitten in
                    # einer laufenden Whisper-Anfrage (Thread-Pool, nicht
                    # sofort abbrechbar) haengen bleibt, trotzdem spaetestens
                    # nach 5s weitermachen statt wieder auf den 90s-SIGKILL
                    # von systemd zu warten.
                    await asyncio.wait_for(
                        asyncio.gather(pipeline._task_cleanup, pipeline._task_meta,
                                       return_exceptions=True),
                        timeout=5.0)
                except asyncio.TimeoutError:
                    log.warning("Meta-Watcher reagiert nicht auf Abbruch (5s) — "
                                "beende trotzdem weiter.")

            app = server.build_app()
            app.on_startup.append(_start_pipeline)
            app.on_cleanup.append(_stop_pipeline)
        else:
            log.info("Transkription deaktiviert (enabled=no)")
            app = server.build_app()
    else:
        log.info("frn_transcription.py nicht gefunden — Transkription deaktiviert")
        app = server.build_app()

    # SIGTERM/SIGINT-Sicherheitsnetz: normalerweise reicht aiohttps eigener
    # Graceful-Shutdown (raise GracefulExit über den Signal-Handler). Aber ein
    # laufender Whisper-Remote-Call haengt in einem Thread-Pool-Worker in einem
    # blockierenden urllib.request.urlopen(..., timeout=280) -- ein
    # ThreadPoolExecutor-Future, das schon laeuft, laesst sich von außen nicht
    # abbrechen (siehe process_wav in frn_transcription.py). Trifft SIGTERM
    # genau in so ein offenes Zeitfenster, wartet aiohttps runner.cleanup()
    # brav auf dieses eine Future, bis es (im schlimmsten Fall nach 280s)
    # natuerlich endet -- lange genug, dass systemd (TimeoutStopSec 90s)
    # vorher SIGKILLt. Deshalb hier zusaetzlich ein hartes Zeitlimit: nach
    # 15s ohne sauberes Ende erzwingen wir os._exit() selbst, statt auf den
    # harten Kill von systemd zu warten.
    async def _install_shutdown_watchdog(app):
        loop = asyncio.get_event_loop()

        def _on_alarm(signum, frame):
            log.warning("Shutdown hängt (>15s, vermutlich laufender "
                        "Whisper-Request) -- erzwinge Beendigung.")
            server._bot_state_save()
            os._exit(1)

        def _on_term():
            # KI-Funker-Gedaechtnis SOFORT sichern: die aiohttp-Aufraeum-Haken
            # (on_cleanup) laufen bei haengendem Shutdown nie, weil der
            # Watchdog unten os._exit() erzwingt (2026-09-17 beim Test gesehen).
            server._bot_state_save()
            signal.signal(signal.SIGALRM, _on_alarm)
            signal.alarm(15)
            raise web.GracefulExit()

        try:
            loop.add_signal_handler(signal.SIGINT, _on_term)
            loop.add_signal_handler(signal.SIGTERM, _on_term)
        except NotImplementedError:
            pass  # z.B. Windows

    app.on_startup.append(_install_shutdown_watchdog)

    web.run_app(app, host=args.host, port=args.port,
                access_log=log if args.debug else None)


if __name__ == "__main__":
    main()
