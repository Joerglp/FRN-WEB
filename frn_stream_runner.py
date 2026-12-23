#!/usr/bin/env python3
"""
FRN Stream Runner — Docker entrypoint
Liest config/config.json + config/tx_rooms.json und startet pro Raum
einen frn_stream.py + ffmpeg Prozess. Watchdog startet abgestürzte Streams neu
und gleicht alle 15 s mit tx_rooms.json/konten.json ab: neue, geänderte,
ausgeschaltete und gelöschte Räume werden ohne Container-Neustart übernommen.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

try:
    import frn_konten as _konten   # zentrale Konten (konten.json), optional
except Exception:
    _konten = None

BASE        = Path(__file__).parent
CONFIG_PATH = Path(os.environ.get("CONFIG",    BASE / "config" / "config.json"))
ROOMS_PATH  = Path(os.environ.get("ROOMS",     BASE / "config" / "tx_rooms.json"))
STREAM_PY   = BASE / "frn_stream.py"
RELAY_DIR   = Path("/run/frn-relay")     # wie TXServer._RELAY_DIR
WAV_DIR     = os.environ.get("WAV_DIR", "/opt/FRN/recordings")


def load_config():
    with open(CONFIG_PATH) as f:
        cfg = json.load(f)
    with open(ROOMS_PATH) as f:
        rooms_data = json.load(f)
    return cfg, rooms_data.get("rooms", [])


def baue_befehle(room_cfg, cfg):
    """(stream_cmd, ffmpeg_cmd) fuer einen Raum -- oder None, wenn er nicht
    laufen soll. Aendert sich das Ergebnis, startet main() den Stream neu."""
    if room_cfg.get("aus") or room_cfg.get("stream_aus"):
        return None
    haupt = (os.environ.get("FRN_SERVER", str(cfg["frn"]["server"])),
             os.environ.get("FRN_PORT",   str(cfg["frn"]["port"])))
    frn_server = str(room_cfg.get("frn_server") or haupt[0])
    frn_port   = str(room_cfg.get("frn_port") or haupt[1])
    fremd      = (frn_server.lower(), frn_port) != (haupt[0].lower(), haupt[1])
    relay      = bool(room_cfg.get("relay"))
    ice_host   = os.environ.get("ICECAST_HOST", cfg["icecast"]["host"])
    ice_port   = os.environ.get("ICECAST_PORT", str(cfg["icecast"]["port"]))
    ice_pass   = os.environ.get("ICECAST_PASS", cfg["icecast"]["source_password"])

    mount    = room_cfg["mount"]
    room     = room_cfg["name"]
    callsign = room_cfg.get("callsign", f"Stream-{mount.title()}")
    email    = room_cfg.get("email",    f"stream-{mount}@local")
    password = room_cfg.get("password", "streampass")
    # Eigenes Stream-Konto aus konten.json: FRN laesst jedes Konto nur einmal
    # gleichzeitig zu -- mit dem TX-Konto aus tx_rooms.json gaebe es AL=BLOCK,
    # sobald der TX-Server sendet.
    # Nur fuer den Hauptserver: Konten nie an einen anderen Server schicken.
    if fremd and not relay:
        return None     # braeuchte ein zweites Konto dort -> "Ein Konto" nutzen
    try:
        k = _konten.fuer(mount, "stream") if _konten and not relay else None
    except Exception as e:      # kaputte konten.json/Passwortliste: nicht abstuerzen
        print(f"[runner] {mount}: konten.json nicht lesbar ({e}) -- nehme tx_rooms.json", flush=True)
        k = None
    if k and k.get("password"):
        callsign, email, password = k["name"], k["email"], k["password"]
    record   = os.environ.get("ENABLE_RECORDING", "yes") == "yes"

    ice_url = f"icecast://source:{ice_pass}@{ice_host}:{ice_port}/{mount}.mp3"

    stream_cmd = [
        "python3", str(STREAM_PY),
        "--server", frn_server, "--port", frn_port,
        "--room", room, "--callsign", callsign,
    ]
    if relay:       # Ein Konto: Ton kommt von der TX-Verbindung, kein Login
        stream_cmd += ["--relay", str(RELAY_DIR / f"{mount}.sock")]
    else:
        stream_cmd += ["--email", email, "--password", password]
    if record:
        stream_cmd += ["--record", "--wav-dir", WAV_DIR]

    ffmpeg_cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "warning",
        "-f", "s16le", "-ar", "8000", "-ac", "1", "-i", "pipe:0",
        "-codec:a", "libmp3lame", "-b:a", "64k", "-ar", "22050", "-ac", "1",
        "-content_type", "audio/mpeg",
        "-ice_name", f"FRN {room}",
        "-ice_description", f"FRN Room: {room}",
        "-ice_genre", "Amateur Radio",
        "-f", "mp3", ice_url,
    ]

    return stream_cmd, ffmpeg_cmd


def start_stream(mount, befehle):
    stream_cmd, ffmpeg_cmd = befehle
    art = "ein Konto (Relay)" if "--relay" in stream_cmd else "eigenes Stream-Konto"
    print(f"[runner] Starte /{mount}.mp3 ({art})", flush=True)
    stream_proc = subprocess.Popen(stream_cmd, stdout=subprocess.PIPE)
    ffmpeg_proc = subprocess.Popen(ffmpeg_cmd, stdin=stream_proc.stdout)
    stream_proc.stdout.close()

    return stream_proc, ffmpeg_proc


def stop_stream(procs):
    for p in procs:
        try:
            p.terminate()
        except Exception:
            pass


def _erreichbar(host: str, port: int) -> bool:
    import socket
    try:
        socket.create_connection((host, port), timeout=3).close()
        return True
    except OSError:
        return False


def _netz_tot(cfg) -> bool:
    """Weder Icecast noch der TX-Server erreichbar. Im Docker-Stack teilt
    dieser Container das Netz von frn-web; startet frn-web allein neu, bleibt
    hier ein totes Netz zurueck, ohne dass ein Prozess endet."""
    ice_host = os.environ.get("ICECAST_HOST", cfg["icecast"].get("host", "localhost"))
    ice_port = int(os.environ.get("ICECAST_PORT", cfg["icecast"].get("port", 8000)))
    tx_port = int(os.environ.get("FRN_TX_PORT") or 8765)
    return not _erreichbar(ice_host, ice_port) and not _erreichbar("127.0.0.1", tx_port)


def soll_zustand(cfg, rooms):
    soll = {}
    for r in rooms:
        b = baue_befehle(r, cfg)
        if b:
            soll[r["mount"]] = b
    return soll


def main():
    processes = {}      # mount -> (befehle, (stream_proc, ffmpeg_proc))
    netz_weg = 0
    leer_gemeldet = False
    cfg = None
    while True:
        try:
            cfg, rooms = load_config()
            soll = soll_zustand(cfg, rooms)
        except Exception as e:      # halb geschriebene Datei: alten Stand behalten
            print(f"[runner] Config-Fehler: {e}", flush=True)
            soll = {m: b for m, (b, _p) in processes.items()}
        if not soll and not leer_gemeldet:
            print("[runner] Kein Raum mit Empfang in tx_rooms.json -- warte.", flush=True)
        leer_gemeldet = not soll

        for mount in [m for m in processes if m not in soll]:
            print(f"[runner] Stream '{mount}' ausgeschaltet oder entfernt", flush=True)
            stop_stream(processes.pop(mount)[1])
        for mount, befehle in soll.items():
            alt = processes.get(mount)
            if alt:
                tot = any(p.poll() is not None for p in alt[1])
                if alt[0] == befehle and not tot:
                    continue
                print(f"[runner] Stream '{mount}' {'abgestürzt' if tot else 'geändert'}, "
                      "Neustart …", flush=True)
                stop_stream(alt[1])
                time.sleep(5)
            processes[mount] = (befehle, start_stream(mount, befehle))

        time.sleep(15)
        # ~90 s ohne Icecast UND ohne TX-Server: Netz ist weg -> beenden,
        # die Restart-Policy startet den Container mit frischem Netz neu.
        netz_weg = netz_weg + 1 if cfg and _netz_tot(cfg) else 0
        if netz_weg >= 6:
            print("[runner] Netz weg (Icecast und TX-Server nicht erreichbar) -- beende, "
                  "Neustart durch Docker", flush=True)
            for _b, procs in processes.values():
                stop_stream(procs)
            sys.exit(1)


if __name__ == "__main__":
    main()
