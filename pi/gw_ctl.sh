#!/bin/bash
# Eng begrenztes Kontroll-Skript fuer den FRN-Gateway-Admin-Webdienst.
# Nur diese Kombinationen sind erlaubt -- kein freier Shell-Zugriff.
set -euo pipefail
GW="$1"
ACTION="$2"

case "$GW" in
  gw1|gw2) ;;
  *) echo "invalid gateway" >&2; exit 1 ;;
esac

case "$ACTION" in
  status)
    systemctl is-active "frn-$GW" || true
    ;;
  restart)
    systemctl restart "frn-$GW"
    ;;
  log)
    journalctl -u "frn-$GW" -n 200 --no-pager -o short-iso
    ;;
  connlog)
    # Nur die Verbindungs-Marker (unabhaengig von der Menge an TX/RX-Chat-
    # Zeilen dazwischen -- an sendungsreichen Tagen fallen die sonst aus
    # einem festen "-n 200"-Fenster raus und taeuschen "nicht verbunden" vor,
    # obwohl der Client durchgehend verbunden ist). Neueste Zeile zuerst.
    journalctl -u "frn-$GW" -g 'FRN protocol is initiated|Disconnecting \.\.\.|CLIENT DISCONNECT|end of stream' \
      -n 3 --no-pager -o short-iso
    ;;
  persist-audio)
    # Sichert ALLE Kartenpegel dauerhaft (alsactl kennt keine Einzelkarte-Auswahl
    # beim Speichern); wird nach amixer-Aenderungen aufgerufen, die selbst kein
    # sudo brauchen (User ist in Gruppe "audio").
    /usr/sbin/alsactl store
    ;;
  *)
    echo "invalid action" >&2; exit 1
    ;;
esac
