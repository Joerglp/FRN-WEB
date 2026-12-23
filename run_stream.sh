#!/bin/bash
# FRN Audio Stream Wrapper
# Usage: run_stream.sh <room_name> <mountpoint> [<callsign> <email> <password>]
# Ohne die letzten drei: FRN_CALLSIGN/FRN_EMAIL/FRN_PASSWORD aus der Umgebung,
# mit FRN_RELAY gar kein Konto (Empfang ueber die TX-Verbindung).
#
# Starts a Python FRN client piped to FFmpeg, streaming to Icecast.
# Automatically reconnects on failure.

set -euo pipefail

ROOM="${1:?Usage: run_stream.sh <room> <mount> <callsign> <email> <password>}"
MOUNT="${2:?Missing mountpoint}"
CALLSIGN="${3:-${FRN_CALLSIGN:-Stream-${MOUNT}}}"
EMAIL="${4:-${FRN_EMAIL:-stream-${MOUNT}@local}}"
PASSWORD="${5:-${FRN_PASSWORD:-streampass}}"

# FRN server
FRN_SERVER="${FRN_SERVER:-localhost}"
FRN_PORT="${FRN_PORT:-10024}"

# Icecast
ICECAST_HOST="${ICECAST_HOST:-localhost}"
ICECAST_PORT="${ICECAST_PORT:-8005}"
ICECAST_PASS="${ICECAST_PASS:-ICECAST_SOURCE_PW}"
ICECAST_URL="icecast://source:${ICECAST_PASS}@${ICECAST_HOST}:${ICECAST_PORT}/${MOUNT}.mp3"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# Aufnahme aktivieren wenn Verzeichnis existiert (TX-Server transkribiert zentral)
RECORD_FLAG=""
WAV_DIR="${WAV_DIR:-/opt/FRN/recordings}"
if [ "${ENABLE_RECORDING:-yes}" = "yes" ]; then
    RECORD_FLAG="--record --wav-dir ${WAV_DIR}"
fi

# Hauptserver laut config.json (neben konten.json oder neben diesem Skript).
# Steht dort ein entfernter FRN-Server, gelten die zentralen Konten auch dort.
ist_hauptserver() {
    case "${FRN_SERVER}" in localhost|127.0.0.1|::1) return 0 ;; esac
    python3 - "${FRN_SERVER}" "${FRN_PORT}" "${FRN_CONFIG:-}" \
        "${FRN_KONTEN:+$(dirname "${FRN_KONTEN}")/config.json}" "${SCRIPT_DIR}/config.json" <<'PY'
import json, sys
server, port, *pfade = sys.argv[1:]
for p in filter(None, pfade):
    try:
        frn = json.load(open(p, encoding="utf-8")).get("frn", {})
    except (OSError, ValueError):
        continue
    gleich = str(frn.get("server", "")).lower() == server.lower() and str(frn.get("port", 10024)) == port
    sys.exit(0 if gleich else 1)
sys.exit(1)
PY
}

echo "[$(date)] Starting stream: room='${ROOM}' mount='/${MOUNT}.mp3' record=${ENABLE_RECORDING:-yes}" >&2

while true; do
    # Zentrale Konten (konten.json + FRNPasswd.xml) haben Vorrang vor den
    # Aufrufparametern; bei jedem Neuverbinden neu gelesen (2026-11-09).
    # Gilt nur fuer den Hauptserver: Raeume auf einem weiteren Server
    # (FRN_SERVER in der env-Datei, 22.12.) nehmen ihr Konto von dort.
    if ist_hauptserver; then ZENTRAL=1; else ZENTRAL=0; fi
    # Ein Konto (22.12.): FRN_RELAY = Unix-Socket des TX-Servers, dessen
    # TX-Verbindung auch empfaengt -- kein eigenes Stream-Konto, kein Login.
    RELAY_ARGS=()
    if [ -n "${FRN_RELAY:-}" ]; then
        ZENTRAL=0
        RELAY_ARGS=(--relay "${FRN_RELAY}")
        EMAIL=""; PASSWORD=""
    fi
    if [ "${ZENTRAL}" = 1 ] && KONTO="$(python3 "${SCRIPT_DIR}/frn_konten.py" env stream "${MOUNT}" 2>/dev/null)"; then
        eval "${KONTO}"
        CALLSIGN="${FRN_CALLSIGN}"; EMAIL="${FRN_EMAIL}"; PASSWORD="${FRN_PASSWORD}"
        echo "[$(date)] Konto aus zentraler Verwaltung: '${CALLSIGN}' <${EMAIL}>" >&2
    fi

    echo "[$(date)] Connecting FRN client to ${FRN_SERVER}:${FRN_PORT} room '${ROOM}'..." >&2

    python3 "${SCRIPT_DIR}/frn_stream.py" \
        --server "${FRN_SERVER}" \
        --port "${FRN_PORT}" \
        --room "${ROOM}" \
        --email "${EMAIL}" \
        --password "${PASSWORD}" \
        --callsign "${CALLSIGN}" \
        "${RELAY_ARGS[@]}" \
        ${RECORD_FLAG} \
    | ffmpeg -hide_banner -loglevel warning \
        -f s16le -ar 8000 -ac 1 -i pipe:0 \
        -codec:a libmp3lame -b:a 64k -ar 22050 -ac 1 \
        -content_type audio/mpeg \
        -ice_name "FRN ${ROOM}" \
        -ice_description "FRN Room: ${ROOM}" \
        -ice_genre "Amateur Radio" \
        -f mp3 "${ICECAST_URL}" \
    || true

    if [ -n "${FRN_RELAY:-}" ]; then
        echo "[$(date)] Stream '${ROOM}' (Relay) getrennt, neu in 10s..." >&2
        sleep 10
    else
        echo "[$(date)] Stream '${ROOM}' disconnected, restarting in 45s..." >&2
        sleep 45
    fi
done
