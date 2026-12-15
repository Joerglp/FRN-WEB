#!/usr/bin/env python3
"""
FRN-Repeater-Admin — schlanke Status-/Config-Seite fuer die Gateways
frn-gw1 (Eickelborn-CH74) und frn-gw2 (Eickelborn-Freenet) auf diesem Pi.

Ersetzt NICHT die alte PiCQ-Weboberflaeche 1:1 -- eigenstaendig, zugeschnitten
auf das neue systemd/FRNClientConsole-Setup.

Login: einzelnes Passwort (ADMIN_PASSWORD unten), Session-Token wie im
Haupt-FRN-WEB-Stack (X-Token-Header, im RAM gehalten, kein Cookie noetig).
"""

import asyncio
import configparser
import re
import secrets
import subprocess
import time
from pathlib import Path

from aiohttp import web

def _admin_passwort() -> str:
    """Kein Passwort im Quelltext: Umgebung FRN_ADMIN_PASSWORD oder Datei
    /etc/frn-admin/passwort (Rechte 0600, nur fuer den Dienstbenutzer)."""
    import os
    pw = os.environ.get("FRN_ADMIN_PASSWORD", "")
    if not pw:
        try:
            pw = Path("/etc/frn-admin/passwort").read_text(encoding="utf-8").strip()
        except OSError:
            pw = ""
    return pw


ADMIN_PASSWORD = _admin_passwort()
GW_CTL = "/opt/frn-admin/gw_ctl.sh"
CONFIGS = {
    "gw1": Path("/opt/frn-gw1/frnconsole.cfg.unix"),
    "gw2": Path("/opt/frn-gw2/frnconsole.cfg.unix"),
}
NAMES = {"gw1": "Eickelborn-CH74", "gw2": "Eickelborn-Freenet"}
CARDS = {"gw1": 1, "gw2": 2}   # ALSA-Kartennummer je Gateway (USB-Port 1.3/1.4)

tokens: dict[str, float] = {}
TOKEN_LIFETIME = 8 * 3600

# Felder, die die Seite anzeigen/bearbeiten darf (Section, Key). Alles andere
# in der Config bleibt beim Speichern unangetastet erhalten.
EDITABLE = [
    ("Auth", "Callsign"), ("Auth", "OperatorName"), ("Auth", "EMailAddress"),
    ("Auth", "Password"), ("Auth", "City"), ("Auth", "CityPart"),
    ("Auth", "BandChannel"), ("Auth", "Description"),
    ("Audio", "InDevice"), ("Audio", "OutDevice"),
    ("Radio", "PTT"), ("Radio", "COS"),
    ("Server", "ServerAddress"), ("Server", "ServerPort"), ("Server", "Network"),
]
SECRET_KEYS = {"Password"}


def _require_token(request) -> bool:
    tok = request.headers.get("X-Token", "")
    exp = tokens.get(tok)
    if not exp or exp < time.time():
        return False
    return True


async def handle_login(request):
    body = await request.json()
    if not ADMIN_PASSWORD or body.get("password") != ADMIN_PASSWORD:
        await asyncio.sleep(1)
        return web.json_response({"error": "Falsches Passwort"}, status=401)
    tok = secrets.token_hex(24)
    tokens[tok] = time.time() + TOKEN_LIFETIME
    return web.json_response({"token": tok})


def _run_ctl(gw: str, action: str, timeout: int = 15) -> str:
    r = subprocess.run(["sudo", GW_CTL, gw, action],
                       capture_output=True, text=True, timeout=timeout)
    return r.stdout


# Numerische ALSA-Control-IDs statt der "simple mixer" sset-Schnittstelle:
# 'amixer sset Mic ... capture' aendert auf diesen Karten FAELSCHLICH auch
# den Playback-Anteil mit (getestet/bestaetigt 2026-07-21) -- nur cset mit
# der numid trifft wirklich ausschliesslich die gewuenschte Seite.
LEVEL_NUMID = {
    ("Speaker", "Playback"): 6,   # Speaker Playback Volume (verifiziert auf Karte 1+2)
    ("Mic", "Capture"):      8,   # Mic Capture Volume (Mic Playback = 4, unberuehrt)
}
AGC_NUMID = 9   # Auto Gain Control (BOOLEAN) -- regelt Mic Capture Volume
                # automatisch/live, solange sie an ist (verifiziert Karte 1+2)


def _get_level(gw: str, control: str, kind: str) -> int | None:
    """Aktueller Pegel (%) eines Mixer-Reglers (nur die angegebene Seite)."""
    card = CARDS[gw]
    numid = LEVEL_NUMID[(control, kind)]
    r = subprocess.run(["amixer", "-c", str(card), "cget", f"numid={numid}"],
                       capture_output=True, text=True, timeout=10)
    # ACHTUNG: die Metadaten-Zeile ("; type=...,values=2,...") zaehlt nur die
    # KANAL-ANZAHL, nicht den Pegel! Der echte Wert steht in der Datenzeile
    # (": values=151,151" o.ae.) -- nur die darf hier ausgewertet werden.
    m_val = re.search(r"^\s*:\s*values=(\d+)", r.stdout, re.MULTILINE)
    m_max = re.search(r";.*max=(\d+)", r.stdout)
    if not m_val or not m_max or int(m_max.group(1)) == 0:
        return None
    return round(int(m_val.group(1)) / int(m_max.group(1)) * 100)


def _set_level(gw: str, control: str, kind: str, percent: int) -> int | None:
    """Setzt NUR diese eine Seite (Playback ODER Capture) eines Mixer-Reglers
    ueber ihre numid und speichert dauerhaft (uebersteht Reboot). Speaker/
    Playback ist kritisch fuer VOX-Gateways: zu leise = Funkgeraet tastet nie
    (siehe Freenet-Vorfall 2026-07-18/21)."""
    card = CARDS[gw]
    numid = LEVEL_NUMID[(control, kind)]
    percent = max(0, min(100, int(percent)))
    subprocess.run(["amixer", "-c", str(card), "cset", f"numid={numid}", f"{percent}%"],
                  capture_output=True, text=True, timeout=10)
    subprocess.run(["sudo", GW_CTL, gw, "persist-audio"],
                  capture_output=True, text=True, timeout=10)
    return _get_level(gw, control, kind)


def _get_volume(gw: str) -> int | None:
    return _get_level(gw, "Speaker", "Playback")


def _set_volume(gw: str, percent: int) -> int | None:
    return _set_level(gw, "Speaker", "Playback", percent)


def _get_mic(gw: str) -> int | None:
    return _get_level(gw, "Mic", "Capture")


def _set_mic(gw: str, percent: int) -> int | None:
    return _set_level(gw, "Mic", "Capture", percent)


def _get_agc(gw: str) -> bool | None:
    """Auto Gain Control an/aus. Solange an, aendert die Hardware den
    Mic-Capture-Pegel selbststaendig live -- ein manueller Regler waere dann
    irrefuehrend (wird beim naechsten Durchgang ueberschrieben)."""
    card = CARDS[gw]
    r = subprocess.run(["amixer", "-c", str(card), "cget", f"numid={AGC_NUMID}"],
                       capture_output=True, text=True, timeout=10)
    m = re.search(r"^\s*:\s*values=(on|off)", r.stdout, re.MULTILINE)
    return (m.group(1) == "on") if m else None


def _set_agc(gw: str, on: bool) -> bool | None:
    card = CARDS[gw]
    subprocess.run(["amixer", "-c", str(card), "cset", f"numid={AGC_NUMID}",
                    "on" if on else "off"],
                  capture_output=True, text=True, timeout=10)
    subprocess.run(["sudo", GW_CTL, gw, "persist-audio"],
                  capture_output=True, text=True, timeout=10)
    return _get_agc(gw)


def _read_cfg(gw: str) -> configparser.ConfigParser:
    cp = configparser.ConfigParser(strict=False, interpolation=None)
    cp.optionxform = str   # Gross/Kleinschreibung der Keys erhalten
    cp.read(CONFIGS[gw], encoding="utf-8")
    return cp


def _tcp_verbunden(gw: str) -> bool:
    """Steht eine TCP-Verbindung des Gateway-Prozesses zum FRN-Server?
    Zuverlaessiger als das Journal: die Zeile "FRN protocol is initiated" steht
    nur einmal beim Verbinden und wird bei langer Laufzeit aus dem kleinen
    (RAM-)Journal verdraengt -> Anzeige "getrennt" trotz bestehender Verbindung."""
    try:
        cp = _read_cfg(gw)
        port = cp.get("Server", "ServerPort", fallback="10024").strip() or "10024"
        pid = subprocess.run(["systemctl", "show", "-p", "MainPID", "--value", f"frn-{gw}"],
                             capture_output=True, text=True, timeout=10).stdout.strip()
        if not pid or pid == "0":
            return False
        r = subprocess.run(["ss", "-tnp", "state", "established", f"( dport = :{port} )"],
                           capture_output=True, text=True, timeout=10)
        return f"pid={pid}," in r.stdout
    except Exception:
        return False


# Zuletzt bekannte Client-Liste/Netzwerk je Gateway. Das Journal ist klein (RAM)
# und verliert die Zeilen bei langer Ruhe; "list" der Konsole ist defekt.
# Darum merkt sich der Admin-Server die letzte Liste und fragt dafuer
# im Hintergrund alle 60 s das Journal ab.
_LETZTE: dict = {}


def _clients_aus_log(log: str) -> list:
    out = []
    for line in log.splitlines():
        m = re.search(r"Client: (AV;.*)$", line)
        if m:
            parts = m.group(1).split(";")
            if len(parts) >= 6:
                c = parts[5].strip() + " (" + parts[4].strip() + ")"
                if c not in out:
                    out.append(c)
    return out


def _merken(gw: str, clients: list, network: str):
    d = _LETZTE.setdefault(gw, {"clients": [], "network": ""})
    if clients:
        d["clients"] = clients[-10:]
    if network:
        d["network"] = network


def _beobachten_einmal():
    for gw in ("gw1", "gw2"):
        try:
            log = _run_ctl(gw, "log")
            conn = _run_ctl(gw, "connlog")
            network = ""
            for l in conn.splitlines():
                if "FRN protocol is initiated" in l:
                    nm = re.search(r":(\d+):([^:]+)$", l.strip())
                    if nm:
                        network = nm.group(2)
            _merken(gw, _clients_aus_log(log), network)
        except Exception:
            pass


async def _beobachten_loop(app):
    async def schleife():
        loop = asyncio.get_running_loop()
        while True:
            await loop.run_in_executor(None, _beobachten_einmal)
            await asyncio.sleep(60)
    app["beobachter"] = asyncio.create_task(schleife())


async def handle_status(request):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    out = {}
    for gw in ("gw1", "gw2"):
        loop = asyncio.get_running_loop()
        active = (await loop.run_in_executor(None, _run_ctl, gw, "status")).strip()
        log = await loop.run_in_executor(None, _run_ctl, gw, "log")
        connlog = await loop.run_in_executor(None, _run_ctl, gw, "connlog")
        clients: list[str] = []
        network = ""
        connected = False
        tx_active = False   # "PTT: ON" -- Netzwerk sendet gerade RAUS zum Funkgeraet
        rx_active = False   # "Carrier ON" -- Funkgeraet hat gerade Signal, geht REIN ins Netzwerk
        # Verbindungsstatus ueber eine EIGENE, auf die paar Marker-Zeilen
        # begrenzte Abfrage (siehe "connlog" in gw_ctl.sh) statt aus dem
        # "-n 200"-Fenster von `log`: an sendungsreichen Tagen scrollt "FRN
        # protocol is initiated" dort sonst raus und taeuscht "nicht
        # verbunden" vor, obwohl der Client durchgehend verbunden ist.
        conn_lines = connlog.splitlines()
        init_lines = [l for l in conn_lines if "FRN protocol is initiated" in l]
        if init_lines:
            nm = re.search(r":(\d+):([^:]+)$", init_lines[-1].strip())
            if nm:
                network = nm.group(2)
        # Massgeblich ist die echte TCP-Verbindung, nicht das Journal.
        connected = await loop.run_in_executor(None, _tcp_verbunden, gw)
        for line in log.splitlines():
            m = re.search(r"Client: (AV;.*)$", line)
            if m:
                parts = m.group(1).split(";")
                if len(parts) >= 6:
                    clients.append(parts[5].strip() + " (" + parts[4].strip() + ")")
            if "PTT: ON" in line:
                tx_active = True
            elif "PTT: OFF" in line:
                tx_active = False
            if "Carrier ON" in line:
                rx_active = True
            elif "Carrier OFF" in line:
                rx_active = False
        if not connected:
            clients = []
        # letzte Client-Liste: nur die zuletzt bekannte Menge behalten
        seen = []
        for c in clients:
            if c not in seen:
                seen.append(c)
        _merken(gw, seen, network)
        if connected:
            _d = _LETZTE.get(gw, {})
            if not seen:
                seen = list(_d.get("clients", []))
            if not network:
                network = _d.get("network", "")
        volume = await loop.run_in_executor(None, _get_volume, gw)
        mic = await loop.run_in_executor(None, _get_mic, gw)
        agc = await loop.run_in_executor(None, _get_agc, gw)
        cp = await loop.run_in_executor(None, _read_cfg, gw)
        ptt = cp.get("Radio", "PTT", fallback="")
        # VOX-Warnung nur relevant, wenn die Sendetastung tatsaechlich vom
        # Audiopegel abhaengt (kein Hardware-PTT ueber GPIO konfiguriert) --
        # z.B. CH74 hat PTT=GPIODEV:... (Lautstaerke egal fuers Senden),
        # Freenet hat PTT= leer (Funkgeraet tastet nur ueber den Pegel selbst).
        vox_dependent = "GPIO" not in ptt.upper()
        out[gw] = {
            "name": NAMES[gw],
            "active": active == "active",
            "connected": connected,
            "network": network,
            "clients": seen[-10:],
            "volume": volume,
            "mic": mic,
            "agc": agc,
            "tx_active": tx_active,
            "rx_active": rx_active,
            "vox_dependent": vox_dependent,
        }
    return web.json_response(out)


async def handle_agc_post(request):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    gw = request.match_info["gw"]
    if gw not in CARDS:
        return web.json_response({"error": "unknown gateway"}, status=404)
    body = await request.json()
    loop = asyncio.get_running_loop()
    result = await loop.run_in_executor(None, _set_agc, gw, bool(body.get("on")))
    return web.json_response({"ok": True, "agc": result})


async def _handle_level_post(request, setter):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    gw = request.match_info["gw"]
    if gw not in CARDS:
        return web.json_response({"error": "unknown gateway"}, status=404)
    body = await request.json()
    try:
        percent = int(body["percent"])
    except (KeyError, ValueError, TypeError):
        return web.json_response({"error": "percent (0-100) fehlt/ungültig"}, status=400)
    loop = asyncio.get_running_loop()
    result = await loop.run_in_executor(None, setter, gw, percent)
    return web.json_response({"ok": True, "value": result})


async def handle_volume_post(request):
    return await _handle_level_post(request, _set_volume)


async def handle_mic_post(request):
    return await _handle_level_post(request, _set_mic)


async def handle_config_get(request):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    gw = request.match_info["gw"]
    if gw not in CONFIGS:
        return web.json_response({"error": "unknown gateway"}, status=404)
    cp = _read_cfg(gw)
    out = {}
    for section, key in EDITABLE:
        val = cp.get(section, key, fallback="")
        if key in SECRET_KEYS:
            val = "••••••••" if val else ""
        out[f"{section}.{key}"] = val
    return web.json_response(out)


async def handle_config_post(request):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    gw = request.match_info["gw"]
    if gw not in CONFIGS:
        return web.json_response({"error": "unknown gateway"}, status=404)
    body = await request.json()
    cp = _read_cfg(gw)
    changed = False
    for section, key in EDITABLE:
        field = f"{section}.{key}"
        if field not in body:
            continue
        val = str(body[field])
        if key in SECRET_KEYS and "•" in val:
            continue   # Maske unveraendert -> nicht ueberschreiben
        if not cp.has_section(section):
            cp.add_section(section)
        if cp.get(section, key, fallback=None) != val:
            cp.set(section, key, val)
            changed = True
    if changed:
        with open(CONFIGS[gw], "w", encoding="utf-8") as f:
            cp.write(f, space_around_delimiters=False)
    restarted = False
    if body.get("restart"):
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, _run_ctl, gw, "restart")
        restarted = True
    return web.json_response({"ok": True, "changed": changed, "restarted": restarted})


async def handle_restart(request):
    if not _require_token(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    gw = request.match_info["gw"]
    if gw not in CONFIGS:
        return web.json_response({"error": "unknown gateway"}, status=404)
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _run_ctl, gw, "restart")
    return web.json_response({"ok": True})


async def handle_index(request):
    html_path = Path(__file__).parent / "admin_page.html"
    return web.FileResponse(html_path)


app = web.Application()
app.on_startup.append(_beobachten_loop)
app.router.add_get("/", handle_index)
app.router.add_post("/api/login", handle_login)
app.router.add_get("/api/status", handle_status)
app.router.add_get("/api/config/{gw}", handle_config_get)
app.router.add_post("/api/config/{gw}", handle_config_post)
app.router.add_post("/api/restart/{gw}", handle_restart)
app.router.add_post("/api/volume/{gw}", handle_volume_post)
app.router.add_post("/api/mic/{gw}", handle_mic_post)
app.router.add_post("/api/agc/{gw}", handle_agc_post)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=8088, access_log=None)
