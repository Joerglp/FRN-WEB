# Betrieb – starten, prüfen, sichern, wiederherstellen

Stand 02.12.2026. Einstellungen: [`EINSTELLUNGEN.md`](EINSTELLUNGEN.md) · Aufbau: [`ARCHITEKTUR.md`](ARCHITEKTUR.md) · Routen: [`API.md`](API.md) · GPU-Box: [`../gpubox/README.md`](../gpubox/README.md)

## Dienste auf dem Pi (server01)

| Dienst | Aufgabe | Neustart wirkt auf |
|---|---|---|
| `frn-server` | FRN-Server (Java, `/opt/FRN`) | trennt **alle** Funker kurz |
| `frn-stream@quasel`, `@eickelborn`, `@eickelborn_ch74`, `@ki_raum` | je ein Stream-Client pro Raum (Audio → Icecast, Aufnahmen) | nur dieser Raum, laufende Aufnahme geht verloren |
| `frn-tx-server` | Web, Admin, Archiv, Transkription, KI-Funker (Robert, Susi) | Web-Sitzungen, laufende Antwort; Gespräch geht danach weiter |
| `frn-zello` | Zello-Brücke (nur an, wenn unter Admin › Zugang › Zello eingeschaltet) | Zello-Kanal kurz weg |
| `icecast2` | Streams für den Browser | Hörer müssen neu laden |
| Docker (SearXNG u. a.) | Websuche für den Bot (Port 8075) | Bot ohne Websuche, sonst nichts |

```bash
systemctl status frn-tx-server                     # läuft es?
sudo systemctl restart frn-tx-server               # nach Code-/Config-Änderung (Config wirkt teils sofort über Admin)
journalctl -u frn-tx-server -f                     # Live-Log; mit  -n 200 --no-pager  für die letzten Zeilen
journalctl -u frn-tx-server --since "10 min ago" | grep -i "error\|Traceback"
```

Nach `restart` zuerst `journalctl -u frn-tx-server -n 30` ansehen: dort steht, ob Config, Archiv und Pipeline sauber hochgekommen sind.
Python-Syntax vor dem Neustart prüfen: `python3 -c "import ast;ast.parse(open('/opt/FRN/stream/frn_tx_server.py').read())"`.

## Wo liegen die Logs?

| Was | Wo |
|---|---|
| TX-Server, Bot, Archiv | `journalctl -u frn-tx-server` |
| Stream-Clients | `journalctl -u frn-stream@<raum>` |
| Transkription (Whisper-Läufe, Verlässlichkeit) | `/opt/FRN/stream/transcription.log` |
| FRN-Server | `/opt/FRN/logs/server.log` (stündlich rotiert) |
| Bot-Antworten / Spielwiese (Rohdaten zum Auswerten) | `bot_replies.jsonl`, `spiel_debug.jsonl` in `/opt/FRN/stream/` |
| Claude-Verbrauch (Kosten) | `claude_usage.json`, Admin › KI-Technik › Antwort-Kette & Dienste |
| GPU-Box-Dienste | dort: `journalctl -u whisper-api` usw., `~/ecapa_server.log`, `/tmp/denoise.log` |

Live ansehen: Statusseite `/status` (Dienste, Modelle, Ausweichstufen), Admin › System › Ablaufverfolgung (Weg eines einzelnen Spruchs durch die Bot-Entscheidung).

## Sichern und Wiederherstellen

- **Code** liegt in Git (`/opt/FRN/stream` = Repo `Joerglp/FRN-WEB`). `config.json` ist **nicht** im Git (Geheimnisse, Rechte 0600).
- **Vor jeder Änderung** eine Kopie nach `/opt/FRN/backups/<datei>.bak-<JJJJMMTT>-<grund>` (so entstehen die vorhandenen ~150 Sicherungen). Zurück: Kopie über die Datei legen, Dienst neu starten.
- **Aufnahmen:** `/opt/FRN/recordings/` (aufbereitet) und `/opt/FRN/recordings/raw/` (unverändert) werden nach `max_age_days` = 14 Tagen gelöscht. Dauerhafte Kopien: `/opt/FRN/sicherung-wavs/` (kein Aufräumen, von Hand).
- **Archiv-Datenbank** (SQLite): `/opt/FRN/archive/frn_archive.db` (dort liegen auch die Opus-Dateien des Archivs). Konten, Räume, Benutzer, Notizbuch: Dateien in `/opt/FRN/stream/` (`konten.json`, `tx_rooms.json`, `tx_users.json`, …) – bei größeren Eingriffen mitsichern.
- **Zugangsdaten** (GPU-Box, API-Schlüssel): `/opt/FRN/zugangsdaten.txt`, Rechte 0600, nie ins Git oder in Doku schreiben.

## Häufige Handgriffe

| Aufgabe | Wie |
|---|---|
| Robert/Susi an- oder ausschalten | Admin › Robert › Verhalten (`enabled`), oder je Raum in der Raumtabelle |
| Meldung, wenn ein KI-Funker aus-/eingeschaltet wird | `voice.benachrichtigung` in `config.json`: Telegram (`token`, `chat_id`) und/oder Webhook (`url`, optional `secret` als Header `X-FRN-Token`), Vorlage in `config/config.ai.json.example`. Webhook-Inhalt: `event` (`bot_off`/`bot_on`), `bot`, `room`, `source`, `text`, `time`. Dienst neu starten |
| Störungsmeldung (GPU-Box-Dienste, Repeater, Antwort-Kette) | gleicher Block `voice.benachrichtigung`, `bei` um `stoerung` und `behoben` ergänzen. Geprüft wird jede Minute: Sprachmodell, Whisper und XTTS der GPU-Box (Meldung nach 3 Fehlversuchen), Repeater (Gateway) länger als 5 min aus dem Raum, alle Stufen der Antwort-Kette ohne Antwort (3× in Folge). Webhook-`event`: `stoerung`/`behoben`. Repeater-Pi: `docs/PI-REPEATER.md` |
| OpenRouter-Modell weg | Verschwindet ein eingestelltes `:free`-Modell, meldet der Server per Telegram (Ereignis `stoerung`) und bietet die aktuellen Gratis-Modelle als Tasten an (braucht `telegram.steuerung`). Ein Tastendruck ersetzt das Modell in `openrouter_model` und in den Ketten-Stufen und speichert es in der `config.json`. Bis dahin nimmt der Funker automatisch ein Ersatzmodell. Je Modell höchstens alle 6 h |
| Antwortzeiten der Modelle | Admin › KI-Technik › Antwort-Kette & Dienste › „Antwortzeiten der Anbieter“ (Median, 95 %, Quote je Anbieter; Rohdaten `llm_zeiten.jsonl`) |
| KI-Funker per Telegram steuern | `voice.benachrichtigung.telegram.steuerung: true` (eigener Bot, nur die eingetragene `chat_id` darf). Befehle: `/robert an\|aus [Raum]`, `/susi an\|aus [Raum]`, `/status`, `/hilfe`. Dienst neu starten |
| Sprachmodell wechseln / Ausweichkette ändern | Admin › KI-Technik › Antwort-Kette & Dienste (`provider`, `ausweich_provider`, `ausweich2_provider`) |
| Whisper wieder lokal statt GPU-Box | `whisper.remote_url` leer lassen (langsam!), zurück: `http://<GPU-Box>:9001/transcribe` |
| Neuen FRN-Raum/Stream | Admin › Zugang › Räume: anlegen, der Stream-Dienst wird mit eingerichtet. Anderer FRN-Server: Adresse/Port eintragen, „Ein Konto“ lassen, Land/Stadt/Band wie registriert |
| Raum aus-/einschalten | Admin › Zugang › Räume › ⏻ (meldet ab, stoppt `frn-stream@<raum>`; bleibt auch nach Neustart aus) |
| Ablaufplan/Doku aktualisieren | `python3 docs/gen_einstellungen.py && python3 docs/gen_api.py`, Artifact „Vom Funkspruch ins Archiv“ pflegen |
| Archiv-Eintrag mit Whisper prüfen | Archiv-Seite › Eintrag › „Mit Whisper testen“ (Admin-Login nötig, sonst „unauthorized“) |

## Fallstricke aus dem Betrieb

- **GPU-Box nicht erreichbar / Hänger bei großen Antworten:** MTU-Blackhole (Pakete über 1408 Byte werden verworfen); dauerhafte Host-Route im NetworkManager nötig (siehe Notiz im Gedächtnis „GPU-Box MTU-Blackhole“).
- **Lange Antworten des lokalen Modells sind normal**, wenn die Firma die Box nutzt (deren Anfragen haben Vorrang).
- **Dienst per `pkill -f` stoppen:** Muster so schreiben, dass es die eigene Befehlszeile nicht trifft (`[d]enoise_server`), sonst beendet man die SSH-Sitzung mit.
- **ffmpeg-Versionen unterscheiden sich** (Pi 7.1, GPU-Box 8.0): Filter wie `dynaudnorm` klingen dort anders; auf der Box wird `loudnorm` benutzt.
- **Nach Neustart der GPU-Box** starten ECAPA (Cron-Watchdog), Rauschfilter (`@reboot`) und gemma4-Vorladen über Cron, die übrigen über systemd; Whisper wird per Timer zwischen den Grafikkarten umgeschaltet (`switch_whisper_gpu.sh`).
- **Anmeldung „unauthorized“** im Archiv/Admin: Login-Token abgelaufen, neu anmelden.

## Sendetaste im Browser unterwegs

`tx_processor.js` rechnet den Mikrofonton im Gerät auf 8 kHz um (128 kbit/s statt rund 770, 25 Pakete/s).
Der Server puffert (`web_tx_puffer_ms`, Standard 500) und sendet gleichmäßig 200-ms-Pakete; bei einem Aussetzer hält
Stille die Sendung offen, weil der FRN-Server nach 1 s ohne Paket abbricht. Ab 6 s Rückstand wird vorn gekürzt.
Klingt jemand abgehackt: `journalctl -u frn-tx-server | grep "Web-TX"` zeigt je Sendung Aussetzer und größte Lücke.

## Zello-Brücke

`frn_zello.py` koppelt einen FRN-Raum mit einem Zello-Kanal, in beide Richtungen, über die offizielle [Zello Channel API](https://github.com/zelloptt/zello-channel-api). Gebraucht werden ein eigenes Zello-Konto für die Brücke, ein Kanal und ein Schlüssel von developers.zello.com (Issuer und Private Key). Das 30-Tage-Token von dort ist nicht nötig, die Brücke erzeugt ihre Token selbst.

```ini
# /etc/systemd/system/frn-zello.service
[Unit]
Description=FRN-Zello-Bruecke
After=network-online.target frn-tx-server.service
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/python3 /opt/FRN/stream/frn_zello.py --config /opt/FRN/stream/config.json
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Der Funkton geht aufbereitet nach Zello (`Funkfilter`: Sprachband, höchstens 8 dB weniger Rauschen, leise Sprüche lauter) und mit 32 statt rund 17 kbit/s; abschaltbar im Admin („Funkton aufbereiten“, `zello.filter`). Der stärkere KI-Filter der GPU-Box machte Sprache in der Messung unverständlicher.

Danach `systemctl daemon-reload`, eingeschaltet wird im Admin-Panel unter Zugang › Zello. Benötigt `libopus0` und das Python-Paket `cryptography`. Im Docker-Betrieb gibt es den Dienst nicht.

- **Per Funk:** „Robert, Zello dazuschalten“ holt die Brücke in den Raum, in dem das gesagt wird, „Robert, Zello aus“ schickt sie in den Stammraum zurück. Nach 120 Minuten ohne Zello-Durchgang geht sie von allein zurück (einstellbar). Es ist immer nur ein Raum gekoppelt. Den Befehl kann jeder geben, der im Raum funkt.
- **Kanal wechseln:** „Robert, Zello Kanal Paderborn“ schaltet auf einen Kanal, der im Admin unter „Weitere Kanäle“ steht (Zello liefert die Liste nicht selbst), „Robert, welche Zello-Kanäle gibt es?“ nennt die Liste. „Robert, Zello aus“ stellt auch den Stammkanal wieder her. Neue Kanäle suchen und beitreten geht nur in der Zello-App mit dem Brücken-Konto (die Brücke wird dabei getrennt, danach im Admin neu speichern).
- **Chat:** Textnachrichten laufen in beide Richtungen, der Name des Absenders steht davor. Auf Wunsch schreibt die Brücke auch die Antworten von Robert und Susi als Text nach Zello.
- Trifft ein Durchgang auf eine belegte Seite, wird er gepuffert und danach abgespielt (Wartezeit höchstens 30 s).
- Das Zello-Konto darf nur die Brücke benutzen: Zello lässt je Konto eine Anmeldung zu. Meldet sich jemand anders damit an, bleibt die Brücke getrennt, bis im Admin neu gespeichert wird.
- Das kostenlose Zello erlaubt laut Doku nur einen Kanal je Verbindung.
- Hängt am FRN-Raum ein Funkgerät, gehen Zello-Nutzer darüber auf Sendung. Mit „Nur diese Zello-Nutzer“ lässt sich das eingrenzen.
- Log: `journalctl -u frn-zello -f`
