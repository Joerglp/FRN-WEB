# GPU-Box (Whisper, ECAPA, Piper, XTTS)

In den Beispielen steht `BENUTZER@GPU-BOX` fuer den SSH-Zugang zur Box (Benutzer
und Adresse sind installationsabhaengig) und `~` fuer dessen Home-Verzeichnis.
Pfade wie `~/whisper_server.py` und `~/whisper-env` sind der Stand der
Referenz-Installation, keine feste Vorgabe; Dienstnamen und Ports stehen in
den jeweiligen systemd-Units.

`whisper_server.py` ist der Dienst, der auf der GPU-Box unter
`~/whisper_server.py` laeuft (systemd `whisper-api.service`,
Port 9001). Die Datei hier ist die Arbeitskopie im Repo — die Box ist die
Produktion, das Repo nur die Sicherung.

Stand 2026-09-17: **eingespielt und aktiv**, die Box laeuft seitdem auf
`large-v3`. Sicherung der Vorversion liegt dort als
`whisper_server.py.bak-20260917-vor-hotwords`. Gegenueber der Vorversion:

- `WHISPER_MODEL` wirkt endlich. Bisher stand in der systemd-Unit
  `Environment=WHISPER_MODEL=large-v3`, der Code lud aber fest
  `large-v3-turbo` — und `/health` meldete das auch dann, wenn etwas anderes
  eingestellt war.
- `hotwords` als Formularfeld (Rufnamen der Runde). Der Pi schickt es seit
  2026-09-17 mit; ein `initial_prompt` aus der Anfrage hat jetzt Vorrang vor
  dem der Box, die Prompt-Echo-Pruefung nutzt dann denselben Text.
- Die Antwort liefert `avg_logprob` und `no_speech_prob` mit. Der Pi spart
  sich damit in gut der Haelfte der Faelle den zweiten Whisper-Lauf, den er
  sonst zur Verlaesslichkeitspruefung braucht. Leere Ergebnisse melden `null`,
  nicht `0.0` (das waere der bestmoegliche Wert).

Gemessener Modellvergleich (30 Archiv-Aufnahmen, je mit Hotwords):
`large-v3` mittlerer avg_logprob **-0.36** gegen **-0.53** bei
`large-v3-turbo`, inhaltlich klar besser ("Joerg, Joerg, Oi, Matsu." ->
"Robert, hier Eickelborn, Lippstadt."), dafuer 1.57x langsamer — Median
1.14 s pro Aufnahme, rund 10x Echtzeit.

## Einspielen

```bash
ssh BENUTZER@GPU-BOX 'cp -a ~/whisper_server.py ~/whisper_server.py.bak-$(date +%Y%m%d-%H%M%S)'
scp gpubox/whisper_server.py BENUTZER@GPU-BOX:whisper_server.py
ssh BENUTZER@GPU-BOX 'sudo systemctl restart whisper-api && sleep 40 && curl -s localhost:9001/health'
```

Die Unit setzt `WHISPER_MODEL=large-v3` — nach dem Neustart laeuft also
large-v3. Zurueck geht es ohne Code-Aenderung ueber die Variable. `sudo`
verlangt auf der Box ein Passwort, `sudo -n` schlaegt also fehl.

Beim Testen: Kill- und Start-Befehl NIE in denselben ssh-Aufruf legen —
`pkill -f whisper_server_neu.py` trifft die eigene Remote-Shell mit, weil
ihre Kommandozeile das Muster enthaelt (Exit 255). Muster als
`"[w]hisper_server_neu"` schreiben und in getrennten Aufrufen absetzen.

## Sprecher-Erkennung: ECAPA statt Resemblyzer (2026-09-18)

`ecapa_server.py` laeuft auf der Box als `~/ecapa_server.py`
im venv `~/ecapa-env` (SpeechBrain `spkrec-ecapa-voxceleb`, CPU, **Port 9005**).
Der alte Resemblyzer-Dienst (`speaker_id_server.py`, systemd
`speaker-id-api.service`, Port 9004) laeuft unveraendert weiter, wird vom Pi
aber nicht mehr angefragt — er ist der Rueckweg.

**Kein systemd**, weil `sudo` auf der Box ein Passwort verlangt: Start und
Wiederanlauf uebernimmt `~/ecapa_watchdog.sh` per crontab (`@reboot` und alle
5 Minuten, prueft `/health` auf 9005).

Warum der Wechsel (gemessen an Archiv-Aufnahmen):

- Resemblyzer trennte im 8-kHz-GSM-Funkkanal kaum — Roberts Computerstimme
  gegen menschliche Stimmen: 0.71 zu 0.67. Fehlerrate im Gleichgewicht 43 %.
- ECAPA: 0.70 zu 0.17, Fehlerrate 30 %. WavLM-base-plus-sv war schlechter als
  beide und wurde wieder entfernt.
- Andere Zahlenskala: Schwellen im Pi jetzt 0.65 (Basis), 0.72/0.68 fuer kurze
  Clips, Mindestabstand 0.05. Embedding hat 192 statt 256 Werte — beim Wechsel
  muessen ALLE Stimmproben neu eingelernt werden.

Einspielen:

```bash
scp gpubox/ecapa_server.py BENUTZER@GPU-BOX:ecapa_server.py
ssh BENUTZER@GPU-BOX "pkill -f '[e]capa_server.py'"
ssh BENUTZER@GPU-BOX "~/ecapa_watchdog.sh && sleep 40 && curl -s localhost:9005/health"
```

## Piper: mehrere deutsche Stimmen (2026-09-23)

`piper_server.py` (Arbeitskopie hier, Produktion auf der Box als
`~/piper_server.py`, systemd `piper-api.service`, Port 9003)
kann jetzt mehrere Modelle statt nur dem einen aus `PIPER_MODEL`:

- Alle `.onnx` in `~/piper_models/` stehen zur Auswahl.
- `POST /tts` nimmt zusaetzlich `voice` (Modellname). Fehlt es oder ist der
  Name unbekannt, bleibt es beim Standardmodell aus `PIPER_MODEL` -- alte
  Aufrufer merken nichts.
- Neu `GET /voices`: Liste mit Sprechern/Emotionen je Modell (liest die
  kleine `.onnx.json`, laedt dafuer kein Modell).
- Geladene Modelle bleiben im Speicher (LRU, `PIPER_CACHE`, Standard 3), damit
  ein Stimmwechsel nicht jedes Mal 60-110 MB nachlaedt.

Installiert sind acht deutsche Stimmen: thorsten in high/medium,
thorsten_emotional-medium (8 Stimmungen), karlsson-low, pavoque-low,
eva_k-x_low, kerstin-low, ramona-low. Nachladen mit:

```bash
cd ~/piper_models && BASIS=https://huggingface.co/rhasspy/piper-voices/resolve/main/de/de_DE
curl -sSLO "$BASIS/<stimme>/<qualitaet>/de_DE-<stimme>-<qualitaet>.onnx"
curl -sSLO "$BASIS/<stimme>/<qualitaet>/de_DE-<stimme>-<qualitaet>.onnx.json"
```

Der Pi schickt die Auswahl als `voice` mit (`voice.remote_voice` in der
config.json, einstellbar im Reiter Sprachausgabe). Leer = Standard der Box.

**Einspielen** (sudo verlangt auf der Box ein Passwort, also nicht von hier):

```bash
scp gpubox/piper_server.py BENUTZER@GPU-BOX:piper_server.py
ssh BENUTZER@GPU-BOX 'sudo systemctl restart piper-api && sleep 20 && curl -s localhost:9003/voices'
```

## XTTS stueckweise (2026-09-27)

`voice_server.py` (Arbeitskopie hier, Produktion `~/voice/voice_server.py`,
systemd `voice-api`, Port 9002, seit 25.09. dauerhaft auf der T1000:
`VOICE_DEVICE=cuda`, `CUDA_VISIBLE_DEVICES=1` in `10-gpu.conf`) hat einen
zweiten Eingang `POST /tts_stream`: gleicher JSON-Aufbau wie `/tts`, Antwort
rohes PCM 16 Bit mono 24 kHz, stueckweise, sobald XTTS es erzeugt.

- Erster Ton nach ~0,6 s statt nach der ganzen Synthese (1,8-5,6 s).
- Laengenbremse 1,5 s + 0,09 s je Zeichen gegen das XTTS-Gebrabbel am
  Satzende (kurzer Satz vorher 6,9 s, jetzt 2,8 s).
- Der Pi rechnet 24 -> 8 kHz selbst um (FIR, Stueckgrenzen getestet), hebt um
  1,5 dB an (XTTS roh -17,5 LUFS, Ziel -16) und sendet nach 0,4 s Vorlauf.
  Scheitert der Stream, faellt er auf `/tts` zurueck, danach auf Piper.
- Gemessen ueber den Pi: Taste gedrueckt nach 0,69-0,80 s, keine Luecken.

Robert ueber XTTS spricht fest mit `voice.xtts_speaker` (Web: "XTTS-Sprecher
fuer Robert"); Stimmungen gibt es dort nicht, die Stimmungsregel wird dann
automatisch aus dem Prompt genommen.

Einspielen: Datei kopieren, dann `sudo systemctl restart voice-api`.

**Upload-Schluessel (seit 2026-10-19):** `POST /speaker/{name}` verlangt den
Header `X-Voice-Token`, sobald die Unit `VOICE_TOKEN` setzt -- vorher konnte
jeder im Netz fremde Stimmproben ersetzen. Der Wert steht auf der Box in
`/etc/systemd/system/voice-api.service.d/20-token.conf` (root, 0600) und auf
dem Pi in `config.json` unter `voice.voice_server_token`; beide muessen gleich
sein. Ohne `VOICE_TOKEN` nimmt der Dienst Uploads wie frueher ohne Schluessel.
Beim Aufraeumen von Testinstanzen `pkill` NIE mit einem Muster, das im
eigenen ssh-Befehl vorkommt (trifft die eigene Shell).
