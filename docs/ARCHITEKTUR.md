# Architektur – Wegweiser durch den Code

Kurzkarte: **was läuft wo, wie kommt ein Funkspruch zur Antwort, wo schaue ich bei welchem Problem nach.**
Funktionsnamen sind die verlässliche Anker, Zeilennummern (Stand 02.12.2026) driften – mit `grep -n "def name"` neu finden.
Einstellungen und ihre Orte: [`EINSTELLUNGEN.md`](EINSTELLUNGEN.md) · HTTP-Routen: [`API.md`](API.md) · Betrieb, Logs, Sicherung: [`BETRIEB.md`](BETRIEB.md) · GPU-Box: [`../gpubox/README.md`](../gpubox/README.md) (alles automatisch erzeugt bzw. gepflegt).

## 1. Prozesse und Rechner

| Was | Wo | Dienst / Port |
|---|---|---|
| **FRN-Server** (Java, Funknetz) | Pi (server01) | `frn-server.service`, FRN-Port 10024 |
| **Stream-Clients** (je Raum einer) | Pi | `frn-stream@<raum>.service` → `run_stream.sh` → `frn_stream_runner.py` / `frn_stream.py`; Audio nach Icecast |
| **Icecast** | Pi | `icecast2.service`, 8005 |
| **TX-Server** (Web, Admin, Archiv, **KI-Funker**, Transkriptions-Pipeline) | Pi | `frn-tx-server.service` → `frn_tx_server.py`, 8765 |
| Whisper (Turbo-German) | GPU-Box | 9001 |
| TTS XTTS / Piper | GPU-Box | 9002 / 9003 |
| Sprecher-Erkennung (ECAPA) | GPU-Box | 9005 |
| Rauschfilter (nur Archiv-Anhörfassung) | GPU-Box | 9007 |
| Sprachmodell lokal (gemma4) | GPU-Box | 11439: **nicht** das Funk-Hauptmodell (das ist Claude Haiku), nur Nebenaufgaben (z. B. Rückblick) und die Firma, die Vorrang hat; einzelne lange Zeiten sind normal |
| Sprachmodell Funk | Cloud | Claude Haiku (`anthropic`), dann GPU-Box (gemma4), dann Gemini (Mistral seit 03.12.2026 aus der Kette, kostenlose API endet 01.01.2027) |
| Websuche | Pi (Docker) | SearXNG |

Die Transkriptions-Pipeline läuft **im TX-Server-Prozess**; ihr Hook `pipeline.on_transcript` zeigt auf `TXServer.on_transcript` (`frn_tx_server.py`, Start in `main`).
GPU-Box-Dienste: Arbeitskopien in `gpubox/`, die Box selbst ist die Produktion.

## 2. Der Weg eines Funkspruchs

```
FRN-Raum ──► frn_stream.py  FRNClient/RoomRecorder   (Audio, Sprecherwechsel, Pausen)
              _save()  → Rohaufnahme /opt/FRN/recordings/raw/<name>.wav
                       → _clean_audio() (Bandpass 300–3400, Normalisieren) → /opt/FRN/recordings/<name>.wav
                 │
                 ▼
frn_transcription.py  TranscriptionPipeline.process_wav
              _transcribe_remote → Whisper (GPU-Box 9001), Hotwords + initial_prompt
              Verlässlichkeit (avg_logprob/no_speech), Halluzinations-Filter
                 │
                 ├──► frn_archive.py  add_entry   → SQLite-Archiv /opt/FRN/archive/frn_archive.db, Opus-Datei (audio_file)
                 │        └─ Hintergrund: _clean_erzeugen → entrauschte Hörfassung (audio_clean, GPU-Box 9007)
                 ▼
frn_tx_server.py  on_transcript → _on_transcript_kern
              Filter: eigene Sendungen, ignore_callsigns, Konten
                 ▼
              _bot_observe          Verlauf führen, entscheiden: antworten?
                 ├─ _namensruf / _nur_erwaehnt   Name gefallen? echt / kurz / angehängt / nur erwähnt
                 ├─ Sperren: cooldown_s, max_transcript_age_s, min_confidence, Raum erlaubt?
                 ▼
              _bot_reply            Prompt bauen (_bot_build_prompt), Modell fragen
                 ├─ _llm_mit_ausweich → _llm_anthropic / _llm_ollama / _llm_mistral / _llm_gemini
                 ├─ _Vorstart        Vorstart: sendet los, sobald der erste Satz fertig ist, während der Rest noch geschrieben wird
                 ├─ _antwort_ueberholt / antwort_verfall_s   veraltete Antwort verwerfen
                 ▼
              _auto_send_voice → _auto_send_voice_kern   (_xtts_ist_aktiv → XTTS, sonst Piper)
                 ▼
              FRNTXRoom.request_tx → send_pcm → end_tx     zurück in den FRN-Raum
```

Nebenläufe im TX-Server: `_tagesprogramm_loop` (Tagesprogramm 05:30/20:15), Rückblick (03:00), Begrüßung, **Spielwiese** (`_spiel_loop` → `_spiel_gespraech`: Robert und Susi unterhalten sich im KI-Raum).

## 3. Welche Datei macht was

| Datei | Aufgabe | Größe |
|---|---|---|
| `frn_tx_server.py` | Web-Server, Admin-API, FRN-Sendeclient, KI-Funker, TTS, Spielwiese, Tagesprogramm | ~15 400 Zeilen |
| `frn_stream.py` / `frn_stream_runner.py` | FRN-Empfang pro Raum, WAV schreiben, Icecast | ~1 100 |
| `frn_transcription.py` | Whisper-Anbindung, Pipeline, Aufräumen der WAVs | ~1 500 |
| `frn_archive.py` | Archiv (SQLite), Opus, Entrausch-Hörfassung, Chat-Verlauf | ~760 |
| `frn_konten.py` / `konten.json` | zentrale FRN-Konten | |
| `frn_crosslink.py` | Raum-Kopplung | |
| `frn_zello.py` | Zello-Brücke: ein FRN-Raum ↔ ein Zello-Kanal (Zello Channel API) | ~500 |
| `tx_page.html`, `archive_page.html`, `status_page.html`, `debug_page.html` | Oberflächen (Admin = Zahnrad in `tx_page.html`, Reiter in `ADMIN_GROUPS`) | |
| `voice_server.py`, `gpubox/` | TTS- und Whisper-Dienste (Arbeitskopien) | |

In `frn_tx_server.py` gibt es **eine** Klasse `TXServer` (ab ca. Zeile 1030) und davor die Hilfsklassen `_Vorstart`, `_SatzQuelle`, `GSMEncoder/Decoder`, `FRNTXRoom`. Orientierung dort: Inhaltsverzeichnis im Kopf der Datei und Abschnittsmarker (`grep -n "# ──" frn_tx_server.py`).

## 4. Wo schaue ich bei welchem Symptom zuerst nach?

| Symptom | Zuerst ansehen |
|---|---|
| Robert antwortet nicht | Admin › Robert › Verhalten: `enabled`, Raum in `rooms`, `only_when_addressed`; `cooldown_s`; Debug-Seite (Ablaufverfolgung); `_bot_observe` |
| Robert antwortet ungefragt | `only_when_addressed`, Anschlussfenster `follow_up_window_s/_max`, `_nur_erwaehnt`, Ruf nach Stille `silence_call_threshold_s` |
| Antwort kommt zu spät / auf Altes | `antwort_verfall_s`, `max_transcript_age_s`, Modellkette und `ausweich_nach_s`, `_Vorstart` |
| Antwort klingt falsch / erfindet | `persona`, `system_prompt`, `temperature`, Admin › Kompletter Prompt, `_bot_build_prompt` |
| Falsch verstanden (Whisper) | Archiv „Mit Whisper testen“, Hotwords/Prompt in `whisper.*`, Rohdatei `recordings/raw/` vs. aufbereitet |
| Archiv ohne Ton / ohne Hörfassung | `frn_archive.add_entry`, `archive_denoise` (GPU-Box 9007), `recordings/` |
| Stimme klingt falsch | `tts_engine`, `xtts_speaker` (Robert/Susi je eigener), `speaker`, `_xtts_ist_aktiv`; Emotionen wirken nur mit Piper |
| Sprachmodell hakt | Admin › KI-Technik › Antwort-Kette & Dienste, `provider`, `ausweich_provider/ausweich2`; GPU-Box-Auslastung; `claude_usage.json` |
| Funk-Gegenstelle hört nichts | FRN-Konto (Admin › FRN-Konten), `FRNTXRoom.request_tx` (TX wird nur einzeln vergeben, wartet bis 15 s) |
| Keine Verbindung zur GPU-Box | MTU-Blackhole (Pakete > 1408 Byte), Host-Route im NetworkManager |
| Anmeldung „unauthorized“ | Login-Token abgelaufen → neu anmelden (`tx_tokens.json`) |

## 5. Regeln, die man leicht vergisst

- **Claude-API nur für echten Funk**, nicht für die Spielwiese (die hat ein eigenes Modell).
- **Susi erbt alles von Robert**; sie ist nur je Bot und Raum ein-/ausgeschaltet.
- **Grenzen der Zahlenfelder stehen nur in `_GRENZEN`**; die Admin-Seite liest sie vom Server.
- Änderung am Signalweg → Ablaufplan-Artifact „Vom Funkspruch ins Archiv“ mit aktualisieren.
- `config.json` ist nicht im Git; vor Änderungen Kopie nach `/opt/FRN/backups/`.
- Rohaufnahmen und WAVs werden nach `max_age_days` (14) gelöscht; Sicherungen liegen in `/opt/FRN/sicherung-wavs/`.
- Nach Änderung der Einstellungen den Generator laufen lassen: `python3 docs/gen_einstellungen.py`.
