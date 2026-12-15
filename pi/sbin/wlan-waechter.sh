#!/bin/bash
# WLAN-Waechter fuer den FRN-Repeater (07.10.2026).
# Fehler = Router UND FRN-Server nicht erreichbar (startet also nicht neu,
# nur weil server01 gerade neu startet).
# 2 Min. Fehler -> WLAN neu aufbauen, 6 Min. -> Neustart (hoechstens 1x/Std.).
ROUTER=192.168.0.254
SERVER=192.168.0.101
CON=netplan-wlan0-Home
ZAEHLER=/run/wlan-waechter.zaehler
LETZTER_BOOT=/var/lib/wlan-waechter.letzter-neustart

erreichbar() { ping -c2 -W3 -q "$1" >/dev/null 2>&1; }

if erreichbar "$ROUTER" || erreichbar "$SERVER"; then
    if [ -s "$ZAEHLER" ]; then
        logger -t wlan-waechter "Netz wieder da nach $(cat "$ZAEHLER") Min."
        rm -f "$ZAEHLER"
    fi
    exit 0
fi

n=$(( $(cat "$ZAEHLER" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$ZAEHLER"
logger -t wlan-waechter "Router und Server nicht erreichbar ($n Min.)"

if [ "$n" -ge 6 ]; then
    jetzt=$(date +%s)
    zuletzt=$(cat "$LETZTER_BOOT" 2>/dev/null || echo 0)
    if [ $(( jetzt - zuletzt )) -ge 3600 ]; then
        echo "$jetzt" > "$LETZTER_BOOT"
        logger -t wlan-waechter "Seit $n Min. kein Netz -- starte neu"
        sync
        systemctl reboot
    else
        logger -t wlan-waechter "Kein Netz, Neustart aber erst vor $(( (jetzt - zuletzt) / 60 )) Min. -- warte"
    fi
elif [ "$n" -ge 2 ]; then
    logger -t wlan-waechter "WLAN-Verbindung wird neu aufgebaut"
    nmcli connection down "$CON" >/dev/null 2>&1
    sleep 3
    nmcli connection up "$CON" >/dev/null 2>&1 || nmcli device connect wlan0 >/dev/null 2>&1
fi
