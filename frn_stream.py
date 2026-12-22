#!/usr/bin/env python3
"""
FRN Audio Stream Client

Connects to an FRN server as a listener, decodes WAV49 GSM audio, and
writes raw PCM (s16le 8 kHz mono) to stdout for piping to FFmpeg.

Silence = true PCM zeros → no hum/buzz.
Audio   = libgsm WAV49 decode (return value ignored so broken frames
          still produce output instead of being zeroed out).

Protocol reference: frnprotocol.htm + Net::FRN Perl module (Client.pm)
"""

import argparse
import ctypes
import ctypes.util
import json
import logging
import os
import queue
import re
import select
import signal
import socket
import struct
import sys
import threading
import time
import wave

import numpy as np
from scipy.signal import butter, sosfiltfilt
from pathlib import Path

try:
    import frn_konten as _konten   # zentrale Kontenliste (2026-11-09)
except Exception:
    _konten = None

# --- Constants ---

FRN_PROTO_VERSION = "2014003"

FRN_TYPE_CROSSLINK = "0"
FRN_TYPE_GATEWAY   = "1"
FRN_TYPE_PC_ONLY   = "2"
FRN_CLIENT_DS      = "[jCLNT 5.03.3] Java FRN Client (Windows+Linux)"   # wie Java-FRN_Client

MARKER_KEEPALIVE   = 0x00
MARKER_TX_APPROVE  = 0x01
MARKER_SOUND       = 0x02
MARKER_CLIENTS     = 0x03
MARKER_MESSAGE     = 0x04
MARKER_NETWORKS    = 0x05
MARKER_ADMIN_LIST  = 0x06
MARKER_ACCESS_LIST = 0x07
MARKER_BAN         = 0x08
MARKER_MUTE        = 0x09
MARKER_ACCESS_MODE = 0x0A

WAV49_BLOCK_SIZE        = 65   # One WAV49 frame pair (33 + 32 bytes)
WAV49_BLOCKS_PER_PACKET = 5    # 5 pairs per FRN audio packet = 200 ms
AUDIO_PACKET_SIZE       = 325  # 5 × 65 bytes
RX_PACKET_SIZE          = 327  # 2-byte client index + 325-byte audio

PCM_BLOCK_BYTES = 640   # 320 samples × 2 bytes (one decoded WAV49 pair = 40 ms)
PCM_SILENCE     = b"\x00" * PCM_BLOCK_BYTES   # true digital silence

GSM_OPT_WAV49      = 4
KEEPALIVE_INTERVAL = 1.0

log = logging.getLogger("frn_stream")


# ---------------------------------------------------------------------------
# GSM decoder (WAV49 mode)
# ---------------------------------------------------------------------------

class GSMDecoder:
    """Decode WAV49 GSM audio to 16-bit signed PCM using libgsm.

    Key points:
    * argtypes use c_void_p to avoid ctypes null-termination quirks with c_char_p
    * gsm_decode return value is intentionally ignored — the library still writes
      output even for frames it flags as erroneous, and silence insertion would
      be more disruptive than a mildly imperfect frame.
    """

    def __init__(self):
        lib_path = ctypes.util.find_library("gsm")
        if not lib_path:
            for path in [
                "/usr/lib/aarch64-linux-gnu/libgsm.so.1",
                "/usr/lib/x86_64-linux-gnu/libgsm.so.1",
                "/usr/lib/libgsm.so.1",
                "libgsm.so.1",
            ]:
                if os.path.exists(path):
                    lib_path = path
                    break
        if not lib_path:
            raise RuntimeError("libgsm not found. Install libgsm1-dev.")

        self.lib = ctypes.CDLL(lib_path)

        self.lib.gsm_create.restype  = ctypes.c_void_p
        self.lib.gsm_create.argtypes = []

        self.lib.gsm_option.restype  = ctypes.c_int
        self.lib.gsm_option.argtypes = [ctypes.c_void_p, ctypes.c_int,
                                         ctypes.POINTER(ctypes.c_int)]

        # c_void_p avoids the null-termination behaviour of c_char_p
        self.lib.gsm_decode.restype  = ctypes.c_int
        self.lib.gsm_decode.argtypes = [ctypes.c_void_p,  # gsm handle
                                         ctypes.c_void_p,  # gsm_byte *src
                                         ctypes.c_void_p]  # gsm_signal *dst

        self.lib.gsm_destroy.restype  = None
        self.lib.gsm_destroy.argtypes = [ctypes.c_void_p]

        self.handle = self.lib.gsm_create()
        if not self.handle:
            raise RuntimeError("gsm_create() failed")

        val = ctypes.c_int(1)
        self.lib.gsm_option(self.handle, GSM_OPT_WAV49, ctypes.byref(val))

        # Output buffer: 160 samples × 2 bytes = 320 bytes per GSM frame
        self._pcm_buf = ctypes.create_string_buffer(320)

    def decode_pair(self, pair_65):
        """Decode one 65-byte WAV49 pair → 640 bytes of PCM (320 samples, 40 ms).

        Returns bytes even if gsm_decode signals an error — imperfect audio
        beats sudden silence mid-transmission.
        """
        if len(pair_65) != WAV49_BLOCK_SIZE:
            return PCM_SILENCE

        pcm_out = bytearray()

        # Odd frame: first 33 bytes
        src = ctypes.create_string_buffer(bytes(pair_65[:33]), 33)
        self.lib.gsm_decode(self.handle, src, self._pcm_buf)
        pcm_out.extend(self._pcm_buf.raw)

        # Even frame: next 32 bytes
        src = ctypes.create_string_buffer(bytes(pair_65[33:65]), 32)
        self.lib.gsm_decode(self.handle, src, self._pcm_buf)
        pcm_out.extend(self._pcm_buf.raw)

        return bytes(pcm_out)   # 640 bytes

    def close(self):
        if self.handle:
            self.lib.gsm_destroy(self.handle)
            self.handle = None


# ---------------------------------------------------------------------------
# FRN protocol client
# ---------------------------------------------------------------------------

class FRNClient:
    """FRN protocol client — receive-only listener."""

    def __init__(self, server, port, email, password, room,
                 callsign="WebStream", description=FRN_CLIENT_DS,
                 country="DE", city="Stream",
                 client_type=FRN_TYPE_PC_ONLY):
        self.server      = server
        self.port        = port
        self.email       = email
        self.password    = password
        self.room        = room
        self.callsign    = callsign
        self.description = description
        self.country     = country
        self.city        = city
        self.client_type = client_type

        self.sock           = None
        self.inbuffer       = b""
        self.clients        = []
        self.connected      = False
        self.last_keepalive = 0
        self.rx_sent        = False
        self.relay          = False

    # Eigene Sendungen des TX-Servers im Relay-Modus (siehe connect_relay)
    RELAY_TX_IDX = 0xFFFF

    def connect_relay(self, pfad: str):
        """Ein Konto fuer Senden und Empfang (22.12.): statt eigener Anmeldung
        liest der Stream ueber einen Unix-Socket mit, was die TX-Verbindung
        des TX-Servers vom FRN-Server bekommt -- derselbe Bytestrom, nur ohne
        Login. Eigene Sendungen fuegt der TX-Server als Tonpakete mit dem
        Index RELAY_TX_IDX ein. Gesendet wird hier nichts."""
        log.info("Relay: lese mit ueber %s (Raum '%s')", pfad, self.room)
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect(pfad)
        self.sock.setblocking(False)
        self.connected = True
        self.relay = True
        self.last_keepalive = time.time()
        self.rx_sent = True

    def connect(self):
        log.info("Connecting to %s:%d room '%s'...", self.server, self.port, self.room)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(30)
        self.sock.connect((self.server, self.port))
        self.sock.setblocking(False)
        self.connected = True

        ct = (
            f"CT:"
            f"<VX>{FRN_PROTO_VERSION}</VX>"
            f"<EA>{self.email}</EA>"
            f"<PW>{self.password}</PW>"
            f"<ON>{self.callsign}</ON>"
            f"<CL>{self.client_type}</CL>"
            f"<BC>0</BC>"
            f"<DS>{self.description}</DS>"
            f"<NN>{self.country}</NN>"
            f"<CT>{self.city}</CT>"
            f"<NT>{self.room}</NT>"
            f"\r\n"
        )
        self._send_raw(ct.encode("utf-8"))

        version_line = self._read_line(timeout=10)
        log.info("Server version: %s", version_line)

        result_line  = self._read_line(timeout=10)
        result       = self._parse_xml_tags(result_line)
        access_level = result.get("AL", "UNKNOWN")
        log.info("Login: AL=%s SV=%s", access_level, result.get("SV", "?"))

        if access_level in ("OK", "ADMIN", "OWNER", "NETOWNER"):
            log.info("Logged in as %s", access_level)
        elif access_level == "WRONG":
            raise ConnectionError("Authentication failed")
        elif access_level == "BLOCK":
            raise ConnectionError("Blocked by server")
        else:
            raise ConnectionError(f"Login failed: AL={access_level}")

        self.last_keepalive = time.time()
        self.rx_sent = False

    def run(self, pcm_callback, debug=False, boundary_callback=None):
        """Receive loop.  pcm_callback(pcm_640_bytes, callsign) called per decoded WAV49 pair.

        boundary_callback() wird bei jedem Durchgangswechsel gerufen, den der
        Server meldet -- siehe MARKER_CLIENTS unten.
        """
        gsm = GSMDecoder()
        try:
            while self.connected:
                now = time.time()

                if now - self.last_keepalive > KEEPALIVE_INTERVAL:
                    self._send_ping()
                    self.last_keepalive = now

                if not self.rx_sent:
                    self._send_rx0()
                    self.rx_sent = True

                ready = select.select([self.sock], [], [], 0.05)
                if ready[0]:
                    try:
                        data = self.sock.recv(8192)
                    except (ConnectionError, OSError) as exc:
                        log.error("Socket error: %s", exc)
                        break
                    if not data:
                        log.warning("Server closed connection")
                        break
                    self.inbuffer += data

                while self._has_bytes(1):
                    marker = self.inbuffer[0]

                    if marker == MARKER_KEEPALIVE:
                        self._consume(1)

                    elif marker == MARKER_SOUND:
                        if not self._has_bytes(1 + RX_PACKET_SIZE):
                            break
                        self._consume(1)      # marker
                        idx_bytes = self._consume(2)
                        client_idx = struct.unpack(">H", bytes(idx_bytes))[0]
                        gsm_data = self._consume(AUDIO_PACKET_SIZE)
                        # client_idx ist die Position des Senders in der Client-Liste,
                        # gezaehlt AB 1 (verifiziert 09.10. mit Repeater und einem
                        # zweiten, direkt sendenden FRN-Client: 23 von 23 Durchgaengen).
                        sender = (self.clients[client_idx - 1]
                                  if 1 <= client_idx <= len(self.clients) else {})
                        relay_tx = self.relay and client_idx == self.RELAY_TX_IDX
                        resolved = sender.get("ON", "")
                        if debug:
                            log.debug("SOUND idx=%d resolved=%s (nicht gespeichert)", client_idx, resolved)
                        callsign = "@tx" if relay_tx else self._sender_kennung(sender)
                        # Decode each of the 5 WAV49 pairs individually
                        for i in range(WAV49_BLOCKS_PER_PACKET):
                            pair = gsm_data[i * WAV49_BLOCK_SIZE :
                                            (i + 1) * WAV49_BLOCK_SIZE]
                            pcm = gsm.decode_pair(pair)
                            pcm_callback(pcm, callsign)

                    elif marker == MARKER_TX_APPROVE:
                        if not self._has_bytes(3):
                            break
                        self._consume(3)

                    elif marker == MARKER_CLIENTS:
                        self._consume(1)
                        # Durchgangsgrenze vom Server (2026-09-19): der Server
                        # schickt die Teilnehmerliste bei JEDEM Sende-Start und
                        # -Stopp unveraendert neu. Das ist der einzige Hinweis
                        # im Protokoll, dass ein Durchgang wechselt -- ein
                        # "Ende"-Marker existiert nicht, der Ton hoert einfach
                        # auf. Die Stopp-Liste kommt oft erst mit der naechsten
                        # Start-Liste zusammen an (Pufferung beim Server, bis
                        # ~0,5 s), aber TCP vertauscht nie die Reihenfolge: sie
                        # liegt im Strom garantiert ZWISCHEN dem letzten Ton des
                        # einen und dem ersten des naechsten Sprechers. Gemessen
                        # 19.09. 05-11 Uhr: 574 Durchgaenge, 1148 Listen, jeder
                        # einzelne eingerahmt.
                        # Kommt oder geht jemand, aendert sich die Besetzung --
                        # das ist kein Durchgangswechsel und darf nicht
                        # schneiden, sonst zerfiele eine laufende Durchsage.
                        besetzung_alt = frozenset(c.get("ON", "") for c in self.clients)
                        self._parse_client_list()
                        besetzung_neu = frozenset(c.get("ON", "") for c in self.clients)
                        if (boundary_callback and besetzung_alt
                                and besetzung_alt == besetzung_neu):
                            boundary_callback()

                    elif marker == MARKER_MESSAGE:
                        self._consume(1)
                        self._parse_message()

                    elif marker == MARKER_NETWORKS:
                        self._consume(1)
                        self._parse_line_list("networks")

                    elif marker in (MARKER_BAN, MARKER_MUTE,
                                    MARKER_ADMIN_LIST, MARKER_ACCESS_LIST,
                                    MARKER_ACCESS_MODE):
                        self._consume(1)
                        self._parse_line_list(f"0x{marker:02x}")

                    else:
                        log.warning("Unknown marker 0x%02x, skipping", marker)
                        self._consume(1)
        finally:
            gsm.close()

    def close(self):
        self.connected = False
        if self.sock:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.sock.close()
            self.sock = None

    # --- Protocol helpers ---

    def _send_raw(self, data):
        if self.relay:      # Relay: die TX-Verbindung haelt Keepalive und RX0
            return
        try:
            self.sock.sendall(data)
        except (ConnectionError, OSError) as exc:
            log.error("Send error: %s", exc)
            self.connected = False

    def _send_ping(self):
        self._send_raw(b"P\r\n")

    def _send_rx0(self):
        self._send_raw(b"RX0\r\n")
        log.debug("Sent RX0")

    def _read_line(self, timeout=10):
        deadline = time.time() + timeout
        while True:
            idx = self.inbuffer.find(b"\r\n")
            if idx >= 0:
                line = self.inbuffer[:idx].decode("utf-8", errors="replace")
                self.inbuffer = self.inbuffer[idx + 2:]
                return line
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError("Timeout reading server response")
            self.sock.setblocking(True)
            self.sock.settimeout(remaining)
            try:
                data = self.sock.recv(4096)
            except socket.timeout:
                raise TimeoutError("Timeout reading server response")
            finally:
                self.sock.setblocking(False)
            if not data:
                raise ConnectionError("Server closed connection during login")
            self.inbuffer += data

    def _has_bytes(self, n):
        return len(self.inbuffer) >= n

    def _consume(self, n):
        data = self.inbuffer[:n]
        self.inbuffer = self.inbuffer[n:]
        return data

    def _wait_for_line(self, timeout=2.0):
        deadline = time.time() + timeout
        while True:
            idx = self.inbuffer.find(b"\r\n")
            if idx >= 0:
                line = self.inbuffer[:idx].decode("utf-8", errors="replace")
                self.inbuffer = self.inbuffer[idx + 2:]
                return line
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            ready = select.select([self.sock], [], [], min(remaining, 0.5))
            if ready[0]:
                try:
                    data = self.sock.recv(4096)
                except (ConnectionError, OSError):
                    return None
                if not data:
                    return None
                self.inbuffer += data

    @staticmethod
    def _sender_kennung(sender: dict) -> str:
        """Was ueber den Sender in die .meta kommt:
        "@gateway" = Funkgeraet-Gateway (wer spricht, sagt die Stimmerkennung),
        "@tx" = unser TX-Konto (Robert oder Web-Sender),
        sonst der Name eines direkt sendenden FRN-Clients ("RUF, Name" -> "Name")."""
        name = (sender.get("ON") or "").strip()
        if not name:
            return ""
        if sender.get("CL") == "1":
            return "@gateway"
        rolle = _konten.rolle_von(name) if _konten else ""
        if rolle == "tx":
            return "@tx"
        if rolle in ("stream", "server"):
            return ""
        if name.lower().startswith(("tx-", "web-")):
            return "@tx"
        if name.lower().startswith(("stream-", "stream,", "stream2,", "stream3,")):   # Alt-Fallback ohne konten.json
            return ""
        return name.split(",", 1)[1].strip() if "," in name else name

    def _parse_client_list(self):
        if self._has_bytes(2):
            self._consume(2)
        count_str = self._wait_for_line()
        if count_str is None:
            return
        try:
            count = int(count_str.strip())
        except ValueError:
            return
        self.clients = []
        for _ in range(count):
            line = self._wait_for_line()
            if line is None:
                break
            self.clients.append(self._parse_xml_tags(line))
        log.info("Client list: %d clients", len(self.clients))
        for c in self.clients:
            log.debug("  %s (%s)", c.get("ON", "?"), c.get("DS", ""))

    def _parse_message(self):
        count_str = self._wait_for_line()
        if count_str is None:
            return
        try:
            count = int(count_str.strip())
        except ValueError:
            return
        for _ in range(count):
            self._wait_for_line()

    def _parse_line_list(self, name):
        count_str = self._wait_for_line()
        if count_str is None:
            return
        try:
            count = int(count_str.strip())
        except ValueError:
            return
        for _ in range(count):
            self._wait_for_line()
        log.debug("Parsed %s: %d entries", name, count)

    @staticmethod
    def _parse_xml_tags(text):
        result = {}
        for m in re.finditer(r"<(\w+)>(.*?)(?:</\1>)?(?=<\w+>|$)", text):
            result[m.group(1)] = m.group(2)
        return result


# ---------------------------------------------------------------------------
# RoomRecorder — erkennt TX-Sessions, speichert WAV + Metadaten
# ---------------------------------------------------------------------------

class RoomRecorder:
    """
    Puffert PCM-Audio, erkennt Sendepausen und speichert abgeschlossene
    Übertragungen als WAV + .meta JSON.  Die Transkription übernimmt der
    TX-Server (zentraler Whisper-Prozess).
    """

    SILENCE_TIMEOUT = 1.0    # Sekunden Stille nach letztem Audio → Session beendet.
                             # War 4.0s, dann kurz 0.5s (2026-08-14, siehe unten
                             # fuer die Begruendung dafuer). 0.5s erwies sich als
                             # zu aggressiv: bei einem durchgehenden Hin-und-Her-
                             # Gespraech (normale Sprechpausen, PTT bleibt quasi
                             # laufend gehalten) wurde ständig mitten drin
                             # zerschnitten -- jeder isolierte 2-4s-Schnipsel
                             # ohne Zusammenhang liess Whisper haeufiger
                             # halluzinieren (User bemerkt an einem echten
                             # Gespraech, 2026-08-15: "Dr. Eickel" statt
                             # zusammenhaengendem Text). 1.0s als Mittelweg zum
                             # Testen -- deutlich schneller als die alten 4s,
                             # aber mehr Puffer gegen normale Pausen als 0.5s.
                             #
                             # Ursprüngliche Begruendung fuer die drastische
                             # Absenkung von 4.0s bleibt gueltig: live mit dem
                             # offiziellen FRN-Client verglichen, sobald die
                             # Sendetaste wirklich losgelassen wird, kommen
                             # schlicht KEINE Netzwerk-Pakete mehr an -- die
                             # "Stille", die diese Klasse hier sieht, ist bereits
                             # lokal synthetisierte Fuellung (siehe output_thread
                             # im __main__), kein unsicheres Rateergebnis.
    MIN_DURATION    = 1.5    # Sekunden Mindestlänge (kürzere werden verworfen)
    MAX_DURATION    = 90.0   # Sekunden Maximallänge (erzwungener Schnitt) --
                             # war 300s, dann 90s (2026-08-07), dann kurz 240s
                             # (2026-08-12, seit large-v3-turbo kein Warte-
                             # schlangen-Problem mehr). Wieder auf 90s zurueck
                             # (2026-08-13): bei den laengeren Chunks (bis 165s)
                             # begann Whisper trotz beam_size=5 auf undeutlichem
                             # Audio zu "kreisen" -- inhaltliche Wiederholungs-
                             # /Drift-Schleifen (z.B. dieselbe Passage leicht
                             # variiert doppelt), User hat das an echten
                             # Aufnahmen bestaetigt. Kuerzere Chunks sind fuers
                             # Modell offenbar leichter sauber zu halten als die
                             # verlorenen Wortfetzen an den Schnittpunkten wert
                             # sind. CHUNK_OVERLAP_S unten faengt die Schnitt-
                             # stellen weiterhin ab.
    CHUNK_OVERLAP_S = 1.5    # Bei erzwungenem MAX_DURATION-Schnitt werden die
                             # letzten CHUNK_OVERLAP_S Sekunden in den naechsten
                             # Chunk uebernommen (Session bleibt aktiv) --
                             # verhindert, dass ein Wort exakt am Schnittpunkt
                             # halb verloren geht.
    SAMPLE_RATE     = 8000
    SAMPLE_WIDTH    = 2      # int16

    # Rausch-Schwelle gegen kurze Rauschsperren-Oeffnungen (2026-08-11): die
    # Rauschsperre oeffnet gelegentlich kurz durch ein Rauschen, ohne dass
    # wirklich gesprochen wird -- PCM_SILENCE (echte digitale Stille) greift
    # dabei NICHT, weil das Rauschen echte (wenn auch leise) Samples liefert.
    # Ergebnis bisher: Whisper macht aus dem Rauschen ein Zufallswort wie
    # "Ciao", Robert reagiert faelschlich. Schwelle konservativ UNTER echter
    # (auch leiser) Sprache gewaehlt -- Referenzwerte aus echten Aufnahmen:
    # Rausch-RMS ~160 (Uebergang Rauschsperre, gemessen 2026-08-01) vs.
    # leise-aber-echte-Sprache-RMS ~1550 ("Ciao, schoenen Tag", 2026-08-04).
    NOISE_RMS_THRESHOLD = 300

    # Auto-Zerlegen beim Speichern an SCHLIESSUNGEN DER RAUSCHSPERRE
    # (2026-09-11). Mehrere Sprecher im schnellen Wechsel (Pausen kuerzer
    # als SILENCE_TIMEOUT) landeten bisher in EINEM Chunk (v.a. die
    # MAX_DURATION=90s-Zwangsschnitte) und wurden einem einzigen Callsign
    # zugeschrieben. Messung an 982 Roh-WAVs (109 davon >= 20s):
    #   - Exakte PCM_SILENCE-Bloecke kommen INNERHALB eines Chunks nie vor
    #     (auch nicht 20ms) -- der GSM-Decoder liefert fuer digitale Stille
    #     winzige Restwerte. Ein Bytevergleich greift daher nie.
    #   - Rauschsperre ZU (Traeger weg = Sprecher hat PTT losgelassen):
    #     roh RMS p50=2.5, p90=4, max=15, Dauer im Puffer 45-150ms (danach
    #     faellt das Gateway-TX, Loch im Puffer bis zum naechsten Sprecher).
    #   - Rauschsperre OFFEN, Sprechpause bei gehaltener PTT: Rauschteppich
    #     roh p1=75, p50=295 -- Faktor 5-20 ueber der Zu-Phase.
    #   Eine Pause desselben Sprechers laesst sich per Pegel also NICHT von
    #   einem Wechsel unterscheiden (beides "leise"), die Zu-Phase dagegen
    #   sehr wohl -- genau die haben wir schon beim Sendeende als Signatur
    #   gesehen (User-Diagnose "Schliessen der Rauschsperre = Luecke").
    # SILENCE_TIMEOUT/Session-Ende bleiben unangetastet (0.5s hatte frueher
    # zu Fragmentierung gefuehrt); es kommen nur ZUSAETZLICHE Schnitte im
    # fertigen Chunk hinzu. Jeder Teil durchlaeuft danach ganz normal die
    # Pro-Clip Transkription+Speaker-ID (resolve_callsign in frn_tx_server).
    # Simulation auf den 109 langen Aufnahmen: 355 Teile, median 3/Datei,
    # Dauern ueberwiegend 2-20s -- ganze Durchgaenge, keine Satzfetzen.
    # 2026-09-14 WIEDER AUSGESCHALTET: im Livebetrieb feuerte das Kriterium
    # 167x an einem Vormittag -- auch INNERHALB einer Durchsage (z.B. "Chunk
    # (2.2s) -> 3 Teile: 0.7s, 1.3s"). Kurze Null-Laeufe entstehen eben nicht
    # nur beim Loslassen der PTT, sondern auch bei VOX-/Paket-Luecken mitten
    # im Sprechen. Folgen: zerhackte Eintraege, Roberts eigene TTS-Sendungen
    # bis zu 5x im Archiv (synthetische Sprechpausen sind echte digitale
    # Stille), dadurch Whisper-Rueckstau bis 22 Minuten und ein Bot, der
    # laengst Vergangenes beantwortete. Erst mit einem geschaerften Kriterium
    # wieder einschalten (Messung noetig, u.a. Mindestlaenge des Chunks und
    # laengere Zu-Phase).
    SPLIT_ON_CLOSURE = False
    CLOSE_RMS_RAW    = 20.0   # roh-RMS-Schwelle fuer "Rauschsperre zu"
    CLOSE_WIN_S      = 0.03
    CLOSE_HOP_S      = 0.015
    CLOSE_MIN_RUN    = 3      # Fenster in Folge unter Schwelle (>= 45ms);
                              # Einzelfenster (< 30ms) sind Nulldurchgaenge
    SPLIT_EDGE_S     = 0.5    # keine Schnitte naeher als 0.5s an Anfang/Ende
    SPLIT_MIN_PART_S = 0.5    # Schnitte enger als 0.5s zusammenfassen

    def __init__(self, room_name: str, wav_dir: str):
        self.room_name = room_name
        self.wav_dir   = Path(wav_dir)
        self.wav_dir.mkdir(parents=True, exist_ok=True)
        self._buf: list[bytes] = []
        self._callsign  = ""
        self._start_ts  = 0.0
        self._last_ts   = 0.0
        self._active    = False
        self._puls_ts   = 0.0   # letzte "laeuft noch"-Meldung an den TX-Server
        self._lock      = threading.Lock()
        self._timer: threading.Timer | None = None

    def feed(self, pcm: bytes, callsign: str = ""):
        """640-Byte PCM-Block einreichen."""
        is_silence = (pcm == PCM_SILENCE or pcm == b"\x00" * len(pcm))

        with self._lock:
            if is_silence:
                if not self._active:
                    return  # Noch keine Session — Stille ignorieren
                # Session aktiv: Stille in Puffer schreiben (korrekte Zeitstempel)
                # Timer läuft bereits — nicht zurücksetzen
                self._buf.append(pcm)
                return

            # Echte Audio-Daten
            if not self._active:
                self._active   = True
                self._start_ts = time.time()
                self._buf      = []
                self._callsign = callsign or ""
                log.debug("[%s] TX-Session gestartet (%s)", self.room_name, callsign)
                _sprechbeginn_melden(self.room_name, self._start_ts)
                self._puls_ts = time.time()
            elif callsign:
                self._callsign = callsign
            # Alle 2 s Lebenszeichen: geht die Ende-Meldung verloren (Neustart,
            # Zeitueberschreitung), gibt der TX-Server den Kanal nach 5 s frei
            if time.time() - self._puls_ts >= 2.0:
                self._puls_ts = time.time()
                _intern_melden("sprechbeginn", {"room": self.room_name,
                                                "beginn": self._start_ts, "puls": True})

            self._buf.append(pcm)
            self._last_ts = time.time()

            # Maximallänge überschritten → Chunk speichern, Session laeuft
            # aber WEITER (nicht als beendet markieren) -- bei durchgehenden
            # Gespraechen ohne echte Sendepause sonst dauerhafte Hart-Schnitte.
            # Die letzten CHUNK_OVERLAP_S Sekunden wandern in den naechsten
            # Chunk, damit kein Wort exakt am Schnittpunkt verloren geht.
            max_bytes = int(self.MAX_DURATION * self.SAMPLE_RATE) * self.SAMPLE_WIDTH
            if sum(len(b) for b in self._buf) >= max_bytes:
                log.info("[%s] MAX_DURATION erreicht — Chunk wird gespeichert, "
                         "Session laeuft weiter", self.room_name)
                pcm_data      = b"".join(self._buf)
                callsign_snap = self._callsign
                start_ts      = self._start_ts
                overlap_bytes = (int(self.CHUNK_OVERLAP_S * self.SAMPLE_RATE)
                                 * self.SAMPLE_WIDTH)
                carry         = pcm_data[-overlap_bytes:] if overlap_bytes else b""
                self._buf     = [carry] if carry else []
                self._start_ts = time.time() - (
                    len(carry) / (self.SAMPLE_RATE * self.SAMPLE_WIDTH))
                # Gleicher Rausch-Filter wie in _on_silence() -- ohne den
                # koennte eine 90s durchgehend offene Rauschsperre (Traeger
                # ohne Modulation, kein echtes Stille-Ende) ungefiltert bei
                # Whisper landen (2026-08-19 Review-Fund: der Filter war
                # bisher nur auf dem natuerlichen Stille-Ende-Pfad aktiv).
                rms = self._rms(pcm_data)
                if rms < self.NOISE_RMS_THRESHOLD:
                    log.debug("[%s] MAX_DURATION-Chunk nur Rauschen (RMS=%.0f < %.0f) — verworfen",
                             self.room_name, rms, self.NOISE_RMS_THRESHOLD)
                else:
                    threading.Thread(
                        target=self._save, args=(pcm_data, callsign_snap, start_ts),
                        daemon=True).start()
                # Timer NICHT abbrechen -- Session bleibt aktiv, wird unten
                # wie bei normalem Audio neu gestartet.

            # Timer zurücksetzen — nur bei echtem Audio (die is_silence-
            # Zweige oben kehren beide vorher per return zurueck). MUSS
            # innerhalb des Locks passieren, sonst Race mit _on_silence()
            # (laeuft im Timer-Thread, liest/nullt self._timer ebenfalls
            # unter self._lock) -- 2026-08-19 Review-Fund: stand frueher
            # AUSSERHALB des with-Blocks, ein exakt zeitgleich feuernder
            # alter Timer und diese Neuzuweisung konnten sich gegenseitig
            # ueberschreiben.
            if self._timer:
                self._timer.cancel()
            self._timer = threading.Timer(self.SILENCE_TIMEOUT, self._on_silence)
            self._timer.daemon = True
            self._timer.start()

    def cut(self):
        """Der Server hat einen Durchgangswechsel gemeldet -> Aufnahme abschliessen.

        Bis 2026-09-19 endete eine Aufnahme ausschliesslich nach
        SILENCE_TIMEOUT Sekunden ohne Ton. Wer schneller als das nach dem
        Vorredner drueckte, landete mit ihm in derselben Datei: morgens
        verschluckte die Regel 296 von 574 Durchgangsgrenzen (52 %), 118
        Aufnahmen enthielten mehrere Sprecher. Die Stilleregel bleibt als
        Rueckfall, falls die Server-Meldung einmal ausbleibt.

        Wird aus der Empfangsschleife gerufen, also im selben Thread und in
        derselben Reihenfolge wie feed() -- der Schnitt sitzt damit exakt
        zwischen den Tonpaketen der beiden Sprecher.
        """
        with self._lock:
            if not self._active:
                return
            if self._timer:
                self._timer.cancel()
                self._timer = None
        log.debug("[%s] Durchgangswechsel vom Server -- Aufnahme abgeschlossen",
                  self.room_name)
        self._on_silence()

    def _on_silence(self):
        with self._lock:
            if not self._active:
                return
            self._active  = False
            self._timer   = None
            pcm_data      = b"".join(self._buf)
            self._buf     = []
            callsign      = self._callsign
            start_ts      = self._start_ts
            last_ts       = self._last_ts
        _sprechende_melden(self.room_name, last_ts)

        min_bytes = int(self.MIN_DURATION * self.SAMPLE_RATE) * self.SAMPLE_WIDTH
        if len(pcm_data) < min_bytes:
            log.debug("[%s] Session zu kurz — verworfen", self.room_name)
            return

        rms = self._rms(pcm_data)
        if rms < self.NOISE_RMS_THRESHOLD:
            log.debug("[%s] Session nur Rauschen (RMS=%.0f < %.0f) — verworfen",
                     self.room_name, rms, self.NOISE_RMS_THRESHOLD)
            return

        threading.Thread(
            target=self._save,
            args=(pcm_data, callsign, start_ts),
            daemon=True,
        ).start()

    @staticmethod
    def _rms(pcm_data: bytes) -> float:
        if not pcm_data:
            return 0.0
        audio = np.frombuffer(pcm_data, dtype=np.int16).astype(np.float64)
        return float(np.sqrt(np.mean(audio ** 2)))

    @classmethod
    def _find_squelch_closures(cls, pcm_data: bytes) -> list[float]:
        """Schnittzeiten (Sekunden ab Chunk-Start) am ENDE jeder Zu-Phase
        der Rauschsperre -- der naechste Teil beginnt dann mit dem
        Oeffnen der Rauschsperre fuer den naechsten Sprecher. Leer, wenn
        keine Schliessung im Inneren liegt (siehe Kommentar bei
        CLOSE_RMS_RAW)."""
        audio = np.frombuffer(pcm_data, dtype=np.int16).astype(np.float64)
        sr  = cls.SAMPLE_RATE
        win = int(cls.CLOSE_WIN_S * sr)
        hop = int(cls.CLOSE_HOP_S * sr)
        n   = (len(audio) - win) // hop + 1
        if n < cls.CLOSE_MIN_RUN + 2:
            return []
        dur = len(audio) / sr
        rms = np.sqrt(np.mean(
            np.lib.stride_tricks.as_strided(
                audio, shape=(n, win), strides=(audio.strides[0] * hop, audio.strides[0])) ** 2,
            axis=1))
        low = rms < cls.CLOSE_RMS_RAW
        cuts = []
        i = 0
        while i < n:
            if low[i]:
                j = i
                while j < n and low[j]:
                    j += 1
                if j - i >= cls.CLOSE_MIN_RUN:
                    cuts.append((j * hop + win) / sr)
                i = j
            else:
                i += 1
        cuts = [c for c in cuts if cls.SPLIT_EDGE_S < c < dur - cls.SPLIT_EDGE_S]
        merged: list[float] = []
        for c in cuts:
            if merged and c - merged[-1] < cls.SPLIT_MIN_PART_S:
                continue
            merged.append(c)
        return merged

    @classmethod
    def _clean_audio(cls, pcm_data: bytes, room_name: str = "", callsign: str = "") -> bytes:
        """Bandpass (Sprachband) + sanfte Normalisierung vor dem Schreiben.

        Bandpass 300-3400 Hz (klassisches Telefonie-/Sprachband) draengt
        Brummen/Rauschen ausserhalb des Sprachbereichs zurueck, was Whisper
        hilft. Normalisierung hebt leise Durchsagen an, damit Whisper genug
        Pegel zum Erkennen hat -- Ziel bewusst nur 70% Vollaussteuerung (nicht
        100%), weil GSM 06.10 bei sehr lauten/tonalen Passagen ueberschwingen
        und klippen kann (siehe Kratz-Test 2026-08-04) -- Headroom lassen ist
        hier wichtiger als maximale Lautstaerke. Verstaerkung zusaetzlich
        gedeckelt, damit sehr leise Aufnahmen nicht nur hochgerauscht werden.
        Bei jedem Fehler (z.B. zu kurzes Signal fuer den Filter) wird das
        Original unveraendert zurueckgegeben -- lieber unbehandelt als eine
        Aufnahme durch einen Bug verlieren.
        """
        try:
            audio = np.frombuffer(pcm_data, dtype=np.int16).astype(np.float64)
            if len(audio) < 64:
                return pcm_data
            sos = butter(4, [300, 3400], btype="bandpass",
                        fs=cls.SAMPLE_RATE, output="sos")
            filtered = sosfiltfilt(sos, audio)
            peak = np.max(np.abs(filtered))
            if peak > 0:
                target = 0.70 * 32767
                gain = min(target / peak, 8.0)
                # Diagnose-Log: Rohpegel VOR der Normalisierung -- danach
                # liegt praktisch JEDE Aufnahme bei ~70% Vollaussteuerung
                # (Zielwert), das archivierte Ergebnis verraet also nichts
                # mehr ueber die tatsaechliche Eingangslautstaerke. Ein
                # Rohpegel schon nahe am Ziel (Gain nahe 1.0x) heisst: das
                # Signal kam von sich aus schon "heiss" rein -- Verdacht auf
                # Uebersteuerung am Sender. User-Frage 2026-08-20 (Gotfried
                # 07:31:04, Whisper-Ergebnis unbefriedigend) -- bisher gab es
                # dafuer keine Messgrundlage, weil nur der (immer gleich
                # normalisierte) Endpegel im Archiv sichtbar ist.
                log.info("[%s] Rohpegel %s vor Normalisierung: peak=%.0f "
                         "(%.0f%% Vollaussteuerung), Gain=%.2fx%s",
                         room_name or cls.__name__, callsign or "?", peak,
                         100 * peak / 32767, gain,
                         " [Gain-Deckel erreicht -- Signal war leise]" if gain >= 7.99 else "")
                filtered = filtered * gain
            return np.clip(filtered, -32768, 32767).astype(np.int16).tobytes()
        except Exception as e:
            log.warning("Audio-Aufbereitung fehlgeschlagen, nutze Original: %s", e)
            return pcm_data

    def _save(self, pcm_data: bytes, callsign: str, ts: float):
        """Zerlegt den Chunk an Schliessungen der Rauschsperre (siehe
        _find_squelch_closures) und schreibt jeden Teil einzeln. Ohne Fund
        genau ein Teil -- identisches Verhalten wie vor 2026-09-11."""
        cuts = []
        if self.SPLIT_ON_CLOSURE:
            try:
                cuts = self._find_squelch_closures(pcm_data)
            except Exception as e:
                log.warning("[%s] Rauschsperren-Analyse fehlgeschlagen, speichere ungeteilt: %s",
                            self.room_name, e)
                cuts = []
        bytes_per_s = self.SAMPLE_RATE * self.SAMPLE_WIDTH
        # Schnitt auf Sample-Grenze (2 Byte) runden
        offsets = [0] + [int(c * self.SAMPLE_RATE) * self.SAMPLE_WIDTH for c in cuts] + [len(pcm_data)]
        if cuts:
            log.info("[%s] Chunk (%.1fs) an %d Rauschsperre-Schliessungen zerlegt -> %d Teile: %s",
                     self.room_name, len(pcm_data) / bytes_per_s, len(cuts), len(cuts) + 1,
                     ", ".join(f"{c:.1f}s" for c in cuts))
        for k in range(len(offsets) - 1):
            part = pcm_data[offsets[k]:offsets[k + 1]]
            if len(offsets) > 2:
                rms = self._rms(part)
                if rms < self.NOISE_RMS_THRESHOLD:
                    log.debug("[%s] Teil %d nur Rauschen (RMS=%.0f < %.0f) — verworfen",
                              self.room_name, k + 1, rms, self.NOISE_RMS_THRESHOLD)
                    continue
            self._write_wav_meta(part, callsign, ts + offsets[k] / bytes_per_s)

    def _write_wav_meta(self, pcm_data: bytes, callsign: str, ts: float):
        from datetime import datetime
        dt   = datetime.fromtimestamp(ts)
        # Raum in den Dateinamen aufnehmen: alle Raum-Dienste schreiben ins
        # selbe wav_dir. Ohne Raum kollidieren Übertragungen, die in zwei
        # Räumen in derselben Sekunde starten — eine Aufnahme würde die andere
        # überschreiben (Datenverlust). safe_room wie in frn_archive.add_entry.
        safe_room = re.sub(r"[^A-Za-z0-9_-]", "_", self.room_name) or "room"
        base = dt.strftime(f"frn-%Y%m%d-%H%M%S-{safe_room}")
        # Sekundenaufloesung deckt Raum-Kollisionen ab (safe_room oben), aber
        # NICHT zwei Sessions im SELBEN Raum, die in derselben Sekunde starten
        # (kurze Schnellwechsel, z.B. "ja"/"roger"-Antworten). Gleiche Klasse
        # Bug wie beim Archiv-Zerlegen gefunden (2026-08-18, siehe
        # frn_archive._unique_opus_path) -- dort hat genau dieses Muster
        # eine Aufnahme durch ueberschreiben+loeschen zerstoert. Reservierung
        # ATOMAR (os.O_CREAT|O_EXCL) statt nur per exists()-Check, sonst
        # bleibt dasselbe TOCTOU-Fenster wie dort urspruenglich (2026-08-19
        # Review-Fund: _save() lief hier selbst wieder in genau diese Race,
        # weil _save() aus einem eigenen threading.Thread pro Chunk gestartet
        # wird -- zwei Chunks (z.B. MAX_DURATION-Schnitt und ein neuer, kurz
        # danach beendeter Aufruf) koennten den exists()-Check gleichzeitig
        # sehen, bevor einer von beiden geschrieben hat).
        n = 1
        name = base
        while True:
            wav_path = self.wav_dir / f"{name}.wav"
            try:
                fd = os.open(str(wav_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.close(fd)
                break
            except FileExistsError:
                n += 1
                name = f"{base}-{n}"
        meta_path = self.wav_dir / f"{name}.meta"

        # Rohfassung vor der Aufbereitung ablegen (2026-12-02): daraus entrauscht die
        # GPU-Box die Hoerfassung fuers Archiv. Whisper bekommt sie nicht.
        try:
            raw_dir = self.wav_dir / "raw"
            raw_dir.mkdir(exist_ok=True)
            with wave.open(str(raw_dir / f"{name}.wav"), "wb") as rf:
                rf.setnchannels(1)
                rf.setsampwidth(self.SAMPLE_WIDTH)
                rf.setframerate(self.SAMPLE_RATE)
                rf.writeframes(pcm_data)
        except Exception as e:
            log.debug("[%s] Rohfassung nicht geschrieben: %s", self.room_name, e)

        pcm_data = self._clean_audio(pcm_data, self.room_name, callsign)

        # WAV schreiben
        try:
            with wave.open(str(wav_path), "wb") as wf:
                wf.setnchannels(1)
                wf.setsampwidth(self.SAMPLE_WIDTH)
                wf.setframerate(self.SAMPLE_RATE)
                wf.writeframes(pcm_data)
        except Exception as e:
            log.warning("[%s] WAV-Schreibfehler: %s", self.room_name, e)
            return

        # Meta-Datei schreiben (wird vom TX-Server aufgegriffen)
        meta = {
            "room":      self.room_name,
            "callsign":  callsign,
            "timestamp": ts,
            "wav":       str(wav_path),
        }
        try:
            meta_path.write_text(json.dumps(meta), encoding="utf-8")
        except Exception as e:
            log.warning("[%s] Meta-Schreibfehler: %s", self.room_name, e)
            return

        log.info("[%s] Aufnahme gespeichert: %s (%s)", self.room_name, wav_path.name, callsign)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _sprechbeginn_melden(room: str, beginn: float):
    """TX-Server ueber den Beginn einer Durchsage informieren (2026-09-28):
    dort wird das Sprachmodell vorgewaermt, waehrend noch gesprochen wird.
    Eigener Thread + kurzer Timeout -- darf die Aufnahme nie aufhalten."""
    _intern_melden("sprechbeginn", {"room": room, "beginn": beginn})


def _sprechende_melden(room: str, ende: float):
    """Ende der Durchsage melden (2026-10-19): ohne das sah der TX-Server
    in diesen Raeumen nur den Beginn und hielt den Kanal fuer frei, waehrend
    noch gesprochen wurde (Nachlegen mitten in eine Durchsage)."""
    _intern_melden("sprechende", {"room": room, "ende": ende})


def _intern_melden(pfad: str, daten: dict):
    def _senden():
        import urllib.request
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{os.environ.get('FRN_TX_PORT') or 8765}/api/intern/{pfad}",
                data=json.dumps(daten).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            urllib.request.urlopen(req, timeout=1).close()
        except Exception as e:
            log.debug("Meldung %s fehlgeschlagen: %s", pfad, e)
    threading.Thread(target=_senden, daemon=True).start()


def main():
    parser = argparse.ArgumentParser(
        description="FRN Audio Stream Client — writes PCM s16le 8 kHz to stdout")
    parser.add_argument("--server",      default="localhost")
    parser.add_argument("--port",        type=int, default=10024)
    parser.add_argument("--room",        required=True)
    parser.add_argument("--email",       default="")
    parser.add_argument("--password",    default="")
    parser.add_argument("--relay",       default="",
                        help="Unix-Socket des TX-Servers: mitlesen statt eigener Anmeldung")
    parser.add_argument("--callsign",    default="WebStream")
    parser.add_argument("--description", default=FRN_CLIENT_DS)
    parser.add_argument("--country",     default="DE")
    parser.add_argument("--city",        default="Stream")
    parser.add_argument("--debug",       action="store_true")
    parser.add_argument("--record",      action="store_true",
                        help="WAV-Aufnahmen + Meta für Transkription speichern")
    parser.add_argument("--wav-dir",     default="/opt/FRN/recordings",
                        help="Verzeichnis für WAV-Aufnahmen (default: /opt/FRN/recordings)")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(levelname)-5s %(message)s",
        stream=sys.stderr,
    )

    stdout_bin = os.fdopen(sys.stdout.fileno(), "wb", buffering=0)

    # ---- Recorder (optional) ----
    recorder = None
    if args.record:
        recorder = RoomRecorder(room_name=args.room, wav_dir=args.wav_dir)
        log.info("Aufnahme aktiv: %s → %s", args.room, args.wav_dir)

    # ---- Timed output thread ----
    # Each slot = 640 bytes = 320 samples = 40 ms at 8 kHz 16-bit mono.
    # 40 ms granularity: a missed slot is a barely-perceptible 40 ms gap.
    # maxsize = 10 → 400 ms jitter buffer (low latency).
    audio_q = queue.Queue(maxsize=10)
    BLOCK_DURATION = 0.040   # 40 ms per block

    def output_thread():
        next_t = time.monotonic()
        while True:
            now  = time.monotonic()
            wait = next_t - now
            if wait > 0:
                time.sleep(wait)
            try:
                block = audio_q.get_nowait()
            except queue.Empty:
                block = PCM_SILENCE   # true digital zeros — no hum
            try:
                stdout_bin.write(block)
            except BrokenPipeError:
                log.info("Stdout pipe closed")
                os._exit(0)
            next_t += BLOCK_DURATION

    threading.Thread(target=output_thread, daemon=True).start()

    def pcm_callback(pcm_block, callsign=""):
        """Receive one decoded 640-byte PCM block from FRNClient.run()."""
        try:
            audio_q.put_nowait(pcm_block)
        except queue.Full:
            log.debug("Audio queue full, dropping block")
        if recorder:
            recorder.feed(pcm_block, callsign)

    def signal_handler(signum, _frame):
        log.info("Signal %d, exiting", signum)
        sys.exit(0)

    signal.signal(signal.SIGINT,  signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    client = FRNClient(
        server=args.server, port=args.port,
        email=args.email,   password=args.password,
        room=args.room,     callsign=args.callsign,
        description=args.description,
        country=args.country, city=args.city,
    )

    try:
        if args.relay:
            client.connect_relay(args.relay)
        else:
            if not (args.email and args.password):
                parser.error("--email und --password noetig (oder --relay)")
            client.connect()
        client.run(pcm_callback, debug=args.debug,
                   boundary_callback=recorder.cut if recorder else None)
    except (ConnectionError, TimeoutError, OSError) as exc:
        log.error("Connection error: %s", exc)
        sys.exit(1)
    finally:
        client.close()


if __name__ == "__main__":
    main()
