# Repeater-Pi (PiCQ): Gateways, Admin-Seite, Wächter

Der Pi bindet zwei CB-Funkgeräte als FRN-Gateways ins Netz. Die Dateien dafür liegen
unter `pi/` (Stand der laufenden Anlage, **ohne** Passwörter und Gateway-Konfigurationen).

| Datei in `pi/` | Ziel auf dem Pi | Aufgabe |
|---|---|---|
| `systemd/frn-gw1.service`, `frn-gw2.service` | `/etc/systemd/system/` | Gateway 1 (Eickelborn-CH74, PTT über GPIO4) und Gateway 2 (Eickelborn-Freenet, VOX) |
| `systemd/frn-admin.service` | `/etc/systemd/system/` | Admin-Webseite (Port 8088) |
| `admin_server.py`, `admin_page.html`, `gw_ctl.sh` | `/opt/frn-admin/` | Status, Konfiguration, Neustart je Gateway |
| `systemd/net-watchdog.service`, `sbin/net-watchdog.sh` | `/etc/systemd/system/`, `/usr/local/sbin/` | pingt den Router; bei Ausfall NetworkManager, dann WLAN-Treiber, zuletzt Neustart |
| `systemd/wlan-waechter.service/.timer`, `sbin/wlan-waechter.sh` | dito | jede Minute Router und Server prüfen; nach 2 min WLAN neu aufbauen, nach 6 min Neustart (höchstens 1× je Stunde) |

## Admin-Passwort

Nicht im Quelltext. `admin_server.py` liest `FRN_ADMIN_PASSWORD` aus der Umgebung oder die
Datei `/etc/frn-admin/passwort` (Rechte `0600`, Besitzer `joerg`). Ohne eines von beiden
ist die Anmeldung gesperrt.

## Verbunden-Anzeige

Der Status „verbunden“ kommt aus einer echten TCP-Prüfung (`ss` auf den Server-Port des
Gateway-Prozesses), nicht aus dem Journal. Das Journal des Pi liegt im RAM und ist klein,
der Anmelde-Marker rotiert dort nach einigen Stunden heraus (Fehlanzeige „getrennt“ am
13.12.). Die Clientliste und das Netz werden alle 60 s aus dem Journal gelesen und
zwischengespeichert, damit sie nach der Rotation stehen bleiben.

## Änderungen am Pi (Overlay-Dateisystem)

Der Pi läuft mit schreibgeschütztem Wurzeldateisystem (Overlay). Dauerhaft ändern:

```bash
sudo raspi-config nonint do_overlayfs 1   # Overlay aus (nimmt beim nächsten Start Wirkung)
sudo reboot
# ... Dateien ändern, Dienst neu starten ...
sudo raspi-config nonint do_overlayfs 0   # Overlay wieder an
sudo reboot
```

Die Gateways sind bei jedem Neustart etwa 1 Minute offline.

## Meldung bei Ausfall

Der TX-Server (`frn_tx_server.py`) meldet per Telegram/Webhook, wenn ein Repeater (Gateway)
länger als 5 Minuten aus dem Raum verschwunden ist und wenn er wieder da ist
(`voice.benachrichtigung.bei` enthält `stoerung`/`behoben`).
