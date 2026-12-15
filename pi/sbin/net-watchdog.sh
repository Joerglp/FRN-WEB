#!/bin/bash
# Netz-Ueberwachung fuer PiCQ (WLAN ueber USB-Stick, Treiber rtl8xxxu).
# Router nicht erreichbar -> Stufe 1: NetworkManager neu (3 min), Stufe 2: WLAN-Treiber neu laden (6 min),
# Stufe 3: Neustart (10 min, nur wenn der Pi laenger als 30 min laeuft -> keine Neustart-Schleife).
log() { logger -t net-watchdog "$*"; }
fehl=0
while true; do
  gw=$(ip route show default 2>/dev/null | awk '/default/{print $3; exit}')
  if [ -n "$gw" ] && ping -c2 -W2 "$gw" >/dev/null 2>&1; then
    [ "$fehl" -ge 6 ] && log "Netz wieder da nach $((fehl*30)) s"
    fehl=0
  else
    fehl=$((fehl+1))
    [ "$fehl" -eq 1 ] && log "Router ${gw:-?} nicht erreichbar"
    if [ "$fehl" -eq 6 ]; then
      log "Stufe 1: NetworkManager neu starten"; systemctl restart NetworkManager
    elif [ "$fehl" -eq 12 ]; then
      log "Stufe 2: WLAN-Treiber rtl8xxxu neu laden"
      systemctl stop NetworkManager; modprobe -r rtl8xxxu; sleep 3; modprobe rtl8xxxu; sleep 5; systemctl start NetworkManager
    elif [ "$fehl" -ge 20 ]; then
      up=$(cut -d. -f1 /proc/uptime)
      if [ "$up" -gt 1800 ]; then log "Stufe 3: Neustart (kein Netz seit $((fehl*30)) s)"; sleep 1; systemctl reboot; fi
      fehl=14
    fi
  fi
  sleep 30
done
