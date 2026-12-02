# Einstellungen – wo steht was, wo wird es geregelt

*Automatisch erzeugt mit `python3 docs/gen_einstellungen.py` (Stand 02.12.2026). Nicht von Hand ändern – Änderungen gehören in den Code bzw. die Admin-Seite, danach Skript neu laufen lassen.*
Geheimnisse (Token, Passwörter, API-Schlüssel) stehen hier nie im Klartext.

## 1. Wo liegt welche Datei

| Datei | Inhalt | Wer ändert es |
|---|---|---|
| `config.json` | Alle Einstellungen des Servers (`tx_server`, `frn`, `icecast`, `auth`, `whisper`, `voice`, `ui`, `crosslink`). **Nicht im Git** (enthält Geheimnisse), Rechte 0600. | Admin-Seite (schreibt zurück), von Hand mit Sicherung davor |
| `config.ini` | Stream-Dienst: Transkription (`[transcription]`), FRN-Server, Icecast, `[streams]` (je ein Stream pro Raum), `[clips]` (Schnelltasten). | von Hand, dann `frn-stream` neu starten |
| `konten.json` + `FRNPasswd.xml` | FRN-Konten (ein Konto je Verbindung) | Admin › Zugang › FRN-Konten |
| `tx_rooms.json`, `tx_users.json`, `tx_tokens.json` | Räume, Web-Benutzer, Login-Tokens | Admin › Zugang |
| `speaker_enrollments.json` | Sprecher-Stimmabdrücke | Admin › Funk & Audio › Sprecher-Erkennung |
| `tagesprogramm.json`, `tagesrueckblick.json`, `nachrichten.json`, `notiz_vorschlaege.json` | täglich erzeugte Inhalte / Notizbuch-Vorschläge | automatisch |
| `bot_state.json`, `bot_replies.jsonl`, `spiel_debug.jsonl`, `claude_usage.json` | Laufzeit-Zustand und Protokolle des Bots | automatisch |
| `voices/`, `stimmen_ref/`, `piper/` | Sprachdateien / Referenzstimmen | von Hand |

## 2. Rangfolge beim KI-Funker (`_bot_cfg`, `frn_tx_server.py`)

1. **Standard im Code** (`_BOT_DEFAULTS`, Tabelle unten)
2. überlagert von **`voice.bot`** in `config.json` (= Robert; Admin › Robert › KI-Funker)
3. weitere Funker (**Susi**) stehen in `voice.bots_weitere[]` und **erben alles von Robert**; nur die dort eingetragenen Schlüssel weichen ab
4. zuletzt die **Raum-Einstellungen** (`voice.bot.raeume.<Raum>` bzw. `bots_weitere[i].raeume.<Raum>`): nur die Schlüssel aus `_RAUM_BOOL/_RAUM_ZAHL/_RAUM_TEXT`, sonst gilt der Wert aus 1–3
5. `rooms` (Liste je Bot) bestimmt, in welchen Räumen der Funker überhaupt sprechen darf

Zahlen werden beim Speichern auf die Grenzen in `_GRENZEN` gestutzt. Die Admin-Seite holt die Grenzen vom Server (`_grenzen`), dort nichts doppelt eintragen.

## 3. Sprachmodell-Kette (Funk, `voice.bot.provider`)

Claude Haiku (`anthropic`) → bei Fehler oder nach `ausweich_nach_s` → `ausweich_provider` (Mistral) → `ausweich2` (Gemini). Lokale Modelle (`ollama`) laufen auf der GPU-Box. Die Spielwiese hat ein eigenes Modell (`voice.spielwiese.anbieter/modell`) und nutzt **nicht** die Claude-API.


## 4. Tabellen

### `voice.bot` – KI-Funker (Robert, Susi erbt)

| Schlüssel | Standard | Grenzen | Admin-Ort | in config.json | Bedeutung |
|---|---|---|---|---|---|
| `enabled` | false |  | ? › None | abweichend |  |
| `only_when_addressed` | false |  | Robert › KI-Funker | abweichend | Zweiter Schalter neben "enabled": antwortet dann NUR, wenn sein Name faellt -- nicht im laufenden Gespraech, nicht auf allgemeine Anrufe, nicht nach langer Funkstille (User-Wunsch 2026-09-16). |
| `follow_up_window_s` | 120 | 0 … 3600 | Robert › KI-Funker › „Anschlussfragen (Sek.)“ | = Standard | Anschlussfragen bei "nur auf Ansprache" (2026-09-24): nachdem Robert geantwortet hat, zaehlt sein Name fuer diese Zeit als gefallen -- man kann ihm also antworten, ohne ihn jedes Mal neu zu rufen. 0 = aus (dann muss der Name wirklich in jedem Spruch stehen). |
| `follow_up_max` | 3 | 0 … 50 | Robert › KI-Funker › „Max. Anschluss-Antworten“ | = Standard |  |
| `antwort_verfall_s` | 30 | 0 … 600 | Robert › KI-Funker › „Antwort verfällt nach (Sek.)“ | — | Antwort auf einen Namensruf verfaellt, wenn sie vor dem Senden aelter als so viele Sekunden ist (Kanal belegt) UND inzwischen jemand anderes gesprochen hat. 0 = nie verwerfen. |
| `history_max_age_s` | 10800 | 600 … 86400 | Robert › KI-Funker | = Standard | Wie weit der Verlauf hoechstens zurueckreicht (Sekunden). Die Anzahl begrenzt history_len; diese Grenze wirkt nur in ruhigen Phasen. |
| `begruessung_enabled` | true |  | Robert › KI-Funker | abweichend | Robert meldet sich einmal in der Runde, wenn nach laengerer Ruhe wieder Betrieb ist -- nicht sofort, sondern wenn sich ein Gespraech entwickelt hat, nach zufaelliger Wartezeit, in einer Funkpause. |
| `begruessung_ruhe_h` | 3 | 0.5 … 48 | Robert › KI-Funker | abweichend | so lange Ruhe vorher = "wieder da" |
| `begruessung_min_sprueche` | 6 | 1 … 200 | Robert › KI-Funker | = Standard | erst wenn das Gespraech laeuft |
| `begruessung_warte_min` | 3 | 0 … 180 | Robert › KI-Funker | = Standard | danach zufaellig 3..10 Minuten |
| `begruessung_warte_max` | 10 | 0 … 180 | Robert › KI-Funker | = Standard |  |
| `tagesprogramm_enabled` | true |  | Robert › KI-Funker | = Standard | Tagesprogramm (2026-09-30): einmal taeglich frisch aus echten Quellen (Wetter, Nachrichten, Fussball, Lippstadt), Robert darf daraus von sich aus ein Thema einbringen -- damit er nicht immer dasselbe erzaehlt. |
| `tagesprogramm_zeit` | 05:30 |  | Robert › KI-Funker › „Neu bauen um“ | = Standard |  |
| `tagesprogramm_zeit_abend` | 20:15 |  | Robert › KI-Funker › „Abends aktualisieren um“ | = Standard | leer = nur morgens |
| `tagesprogramm_themen` | ["wetter", "nachrichten", "lippstadt"] |  |  | abweichend |  |
| `rueckblick_enabled` | true |  | Robert › KI-Funker | = Standard |  |
| `rueckblick_zeit` | 03:00 |  | Robert › KI-Funker › „Bauen um“ | = Standard |  |
| `rueckblick_tage` | 30 |  | Robert › KI-Funker › „Aufbewahren“ | = Standard |  |
| `nachrichten_enabled` | true |  | Robert › KI-Funker | = Standard |  |
| `nachrichten_tage` | 7 |  | Robert › KI-Funker › „Verfällt nach“ | = Standard | so viele Themen je Anfrage im Hinweis |
| `name` | Robert |  | Robert › KI-Funker › „Name“ | = Standard |  |
| `trigger` | ["robert", "roboter", "funk-roboter"] |  | Robert › KI-Funker › „Zusätzliche Trigger-Wörter“ | abweichend |  |
| `speaker` | damien_black |  | Robert › KI-Funker › „Feste Stimmung“ | abweichend |  |
| `persona` | Du bist Robert, ein freundlicher Funk-Roboter mit künstliche… |  | ? › None › „Meine Persona — wer antwortet?“ | abweichend |  |
| `cooldown_s` | 20 | 0 … 3600 | Robert › Namens-Antwort › „Cooldown (Sek.)“ | abweichend |  |
| `conversation_window_s` | 180 | 0 … 3600 | Robert › KI-Funker › „Gesprächsfenster (Sek.)“ | abweichend |  |
| `history_len` | 30 | 0 … 200 | Robert › KI-Funker › „Verlaufslänge“ | = Standard |  |
| `max_transcript_age_s` | 120 | 0 … 3600 | Robert › KI-Funker › „Rückstau-Bremse (Sek.)“ | = Standard | Durchsagen, die aelter sind, werden nicht mehr beantwortet (gegen Antworten auf laengst Vergangenes bei Whisper-Rueckstau). |
| `repeat_block_s` | 3600 | 0 … 86400 | Robert › KI-Funker › „Wiederholungssperre (Sek.)“ | = Standard | So lange gilt eine fast gleiche eigene Antwort als Wiederholung. |
| `silence_call_threshold_s` | 300 | 0 … 86400 | Robert › KI-Funker › „Anruf nach Funkstille (Sek.)“ | = Standard | Ab so viel Funkstille zaehlt fast jeder Spruch als allgemeiner Anruf. |
| `min_confidence` | 0.65 | 0.0 … 1.0 | Robert › KI-Funker › „Mindest-Verständlichkeit (%)“ | = Standard | Mindest-Uebereinstimmung der beiden Whisper-Laeufe (0..1), ab der ein Transkript als "gehoert" statt "geraten" gilt. Stichprobe vom 2026-09-17 ueber 30 Aufnahmen: Median 93 %, alles unter 65 % war Halluzination ("Beheufe, Beheufe", "this is the police department"). |
| `unsicher_markieren` | false |  | Robert › KI-Funker | = Standard | Zeilen zwischen min_confidence und 0.8 im Verlauf als "[schlecht verstanden]" kennzeichnen, damit das Modell sie nicht woertlich nimmt. Darunter kommen sie gar nicht erst in den Verlauf (siehe on_transcript). 2026-09-25 gemessen (6 echte Faelle x 3 Laeufe): kein Nutzen, 0/18 uebernommene Hoerfehler mit wie ohne Vermerk. Dafuer markierte er eine sauber verstandene, wichtige Rueckfrage ("Geht deine Suche nicht?", Kontroll-Lauf < 0.8), waehrend echte Verhoerer ("Skange") 1.0 hatten. Deshalb standardmaessig AUS. |
| `ollama_num_ctx` | 97280 | -1 … 262144 | Robert › KI-Funker › „Kontextfenster“ | abweichend | Ollama-Kontextfenster (num_ctx) -- muss zu dem passen, mit dem andere Clients (z.B. Open WebUI) dasselbe Modell laden, sonst erzwingt jede Abweichung einen kompletten Neu-Load (~10-15s), siehe _llm_ollama. Konfigurierbar, da der Wert bei Bedarf noch nach oben angepasst wird. |
| `temperature` | 0.4 | 0.0 … 2.0 | Robert › KI-Funker › „Temperatur“ | abweichend | Temperatur fuer Roberts Antworten, gilt fuer Ollama UND Gemini (2026-09-23 konfigurierbar gemacht, vorher fest 0.4 bzw. 0.6). Niedrig = sachlich und wiederholt sich, hoch = abwechslungsreicher, erfindet aber eher etwas dazu. |
| `emotion_auto` | false |  | Robert › KI-Funker | abweichend | Stimmung der Sprachausgabe vom Modell waehlen lassen (2026-09-23): es stellt seiner Antwort [stimmung] voran, der Server schneidet das ab und schickt es als speaker mit. Kein zweiter Modellaufruf, also keine zusaetzliche Wartezeit. AUS = feste Stimmung aus bot.speaker. |
| `emotion_list` | neutral, amused, surprised, sleepy |  | Robert › KI-Funker › „Erlaubte Stimmungen“ | abweichend | Erlaubte Stimmungen (Komma). Leer = die des thorsten_emotional- Modells. Was nicht in der Liste steht, wird verworfen. |
| `ollama_num_predict` | 150 | 0 … 4096 | Robert › KI-Funker › „Max. Antwort“ | abweichend | Max. Antwortlaenge in Tokens. Konfigurierbar (statt fest 150), weil manche Modelle (z.B. lfm2.5, getestet 2026-08-14) intern laenger "denken" bevor die eigentliche Antwort kommt -- bei zu knappem Budget bricht die Antwort mitten im Denken ab und wird dadurch komplett verworfen (siehe <think>-Kaputt-Filter in _bot_ollama). Bewusst NICHT pauschal global hochgesetzt, damit das eingespielte Hauptmodell (kurze, knappe CB-Antworten) nicht beeinflusst wird -- pro Bot-Konfiguration einstellbar. |
| `memory` | [] |  |  | abweichend | Personen-Gedaechtnis: manuell gepflegte Notizen pro Name, siehe _bot_build_prompt. Liste aus {"name": ..., "notes": ...}. |
| `notebook_enabled` | false |  | Robert › KI-Funker | abweichend | Notizbuch: Robert merkt sich SELBST Dinge per Tool-Call (siehe Nachgang/_bot_save_note), im Unterschied zum Personen- Gedaechtnis oben (das pflegt der Admin manuell). Liste aus {"ts": ..., "text": ...}, aelteste zuerst raus (siehe _bot_save_note). |
| `mitschreiber_enabled` | true |  | Robert › KI-Funker | = Standard | Stiller Mitschreiber: hoert ALLE Sprueche mit und schlaegt bei Stichworten (Geburtstag, Urlaub, krank ...) Notizen vor -- auch aus Gespraechen, die nicht an Robert gerichtet waren. Nur Vorschlaege, Robert benutzt sie erst nach Freigabe im Web. |
| `notebook` | [] |  |  | abweichend |  |
| `system_prompt` |  |  | Robert › KI-Funker › „Anweisung fürs Modell — Platzhalter“ | abweichend | System-Anweisung fürs Modell (leer = _BOT_SYSTEM_DEFAULT). Platzhalter {name} und {persona} werden eingesetzt. |
| `provider` | ollama |  | Robert › KI-Funker › „KI-Anbieter“ | abweichend | Anbieter des Sprachmodells: "ollama" (lokal/eigener Server) oder "gemini" (Google-Cloud, schneller). Bei gemini gelten gemini_*. |
| `gemini_api_key` |  |  | Robert › KI-Funker › „Gemini API-Key“ | gesetzt |  |
| `gemini_model` | gemini-flash-lite-latest |  | Robert › KI-Funker › „Gemini-Modell“ | = Standard |  |
| `ollama_url` |  |  | Robert › Namens-Antwort › „Ollama-Server“ | abweichend |  |
| `ollama_model` | qwen3:14b |  | Robert › Namens-Antwort › „KI-Modell“ | abweichend |  |
| `ollama_keep_alive` | 0 |  |  | abweichend | 0 = Modell nach jeder Antwort entladen (geteilte GPU), "2h" o.Ä. = im RAM halten (eigener CPU-Server, spart den ~1 min Erst-Load) |
| `ollama_token` |  |  | Robert › KI-Funker › „Zugangs-Token (falls Server passwortgeschützt)“ | gesetzt | Optionaler Zugangs-Token, wenn der Ollama-Server hinter einem Passwort-Proxy steht (Basic-Auth, Benutzer "frn"). Leer = ohne. |
| `rooms` | [] |  | Robert › KI-Funker › „Nur diese Räume“ | abweichend |  |
| `websearch` | {"enabled": false, "searxng_url": "http://127.0.0.1:8075/sea… |  |  | abweichend | Websuche: "Robert, such mal nach ..." / "Robert, google mal ..." fragt die lokale SearXNG-Instanz ab, Treffer landen als Zusatz- Kontext im System-Prompt (siehe _bot_websearch). Kostenlos, da selbst gehostet — kein Cloud-Suchdienst mit Zusatzkosten. |
| `control` | {"enabled": true, "off": ["aus", "sendepause", "schlafen", "… |  |  | abweichend | Sprachsteuerung über Funk: "<Name> aus" macht stumm, "<Name> start" weckt wieder. Greift auch bei deaktiviertem Bot (sonst kein Wecken). |

### `voice.auto_reply` – Jörg-Automatik

| Schlüssel | Standard | Grenzen | Admin-Ort | in config.json | Bedeutung |
|---|---|---|---|---|---|
| `enabled` | false |  | ? › None | abweichend |  |
| `auto_send` | false |  | ? › None | = Standard |  |
| `names` | ["jörg"] |  | ? › None › „Meine Trigger-Wörter (Komma-getrennt)“ | abweichend |  |
| `ignore_callsigns` | ["tx-", "stream-", "stream,", "stream2,", "stream3,", "web-"… |  | Robert › Namens-Antwort › „Ignorierte Rufzeichen-Präfixe“ | abweichend |  |
| `cooldown_s` | 90 | 0 … 3600 | Robert › Namens-Antwort › „Cooldown (Sek.)“ | = Standard |  |
| `ollama_url` | http://192.0.0.17:11434 |  | Robert › Namens-Antwort › „Ollama-Server“ | abweichend |  |
| `ollama_model` | llama3.2:3B |  | Robert › Namens-Antwort › „KI-Modell“ | abweichend |  |
| `ollama_token` |  |  | Robert › KI-Funker › „Zugangs-Token (falls Server passwortgeschützt)“ | — |  |
| `persona` | Du bist Jörg, ein CB-Funker aus Eickelborn (Kanal 74). |  | ? › None › „Meine Persona — wer antwortet?“ | = Standard |  |

### `voice.spielwiese` – Robert & Susi unter sich

| Schlüssel | Standard | Grenzen | Admin-Ort | in config.json | Bedeutung |
|---|---|---|---|---|---|
| `enabled` | false |  | ? › None | abweichend | ── Spielwiese (10.11.2026) ──────────────────────────────────────────── Robert und Susi unterhalten sich ab und zu im eigenen Hausraum (KI-Raum), echt per Sprache. Je Gespraech ein neues Thema (eigene Liste, Schlagzeilen oder frei gewaehlt), 4-8 Wechsel, dann Pause. Spricht ein Mensch im Raum, hoert die Spielwiese auf und die normale Antwortlogik uebernimmt. |
| `raum` | KI-Raum |  |  | = Standard | ── Spielwiese (10.11.2026) ──────────────────────────────────────────── Robert und Susi unterhalten sich ab und zu im eigenen Hausraum (KI-Raum), echt per Sprache. Je Gespraech ein neues Thema (eigene Liste, Schlagzeilen oder frei gewaehlt), 4-8 Wechsel, dann Pause. Spricht ein Mensch im Raum, hoert die Spielwiese auf und die normale Antwortlogik uebernimmt. |
| `pause_min` | 45 |  |  | abweichend | ── Spielwiese (10.11.2026) ──────────────────────────────────────────── Robert und Susi unterhalten sich ab und zu im eigenen Hausraum (KI-Raum), echt per Sprache. Je Gespraech ein neues Thema (eigene Liste, Schlagzeilen oder frei gewaehlt), 4-8 Wechsel, dann Pause. Spricht ein Mensch im Raum, hoert die Spielwiese auf und die normale Antwortlogik uebernimmt. |
| `pause_max` | 90 |  |  | = Standard |  |
| `wechsel_min` | 4 |  |  | abweichend |  |
| `wechsel_max` | 8 |  |  | abweichend |  |
| `von` | 08:00 |  | Robert › KI-Funker › „Von“ | = Standard |  |
| `bis` | 21:00 |  |  | = Standard |  |
| `themen` | [] |  |  | = Standard |  |
| `nachrichten` | true |  | ? › status | = Standard |  |
| `ruhe_nach_mensch_s` | 600 |  |  | = Standard |  |
| `anbieter` |  |  |  | abweichend | Eigenes Sprachmodell nur fuer die Spielwiese (10.11.): anbieter "" = wie Robert/Susi sonst, modell "" = dessen Standard |
| `modell` |  |  | ? › status › „Modell“ | abweichend | Eigenes Sprachmodell nur fuer die Spielwiese (10.11.): anbieter "" = wie Robert/Susi sonst, modell "" = dessen Standard |
| `endlos` | false |  | ? › status | = Standard | Endlos (10.11.): nach jedem Gespraech -- auch wenn einer SKIP sagt -- sofort ein neues Thema, bis Stopp/Schalter aus |
| `funk_raeume` | [] |  |  | abweichend | Echte Funkraeume (10.11.), in denen "unterhaltet euch ueber ..." ein kurzes Gespraech startet -- ohne Endlos |
| `funk_wechsel` | 4 |  |  | = Standard | Echte Funkraeume (10.11.), in denen "unterhaltet euch ueber ..." ein kurzes Gespraech startet -- ohne Endlos |
| `themenwechsel_nach` | 5 |  |  | abweichend | Neues Thema nach so vielen Wechseln auf einem Thema (oder frueher, wenn es sich festfaehrt); 0 = nie |
| `websuche` | true |  | ? › status | = Standard | Zu jedem neuen Thema vorab im Netz nachschlagen (SearXNG) |
| `wikipedia` | true |  | ? › status | = Standard | Freie Themen teils aus einem Wikipedia-Zufallsartikel (11.11.) |

### `voice.bot` – weitere Schlüssel (ohne Standard im Code, Lesestelle: `self.bot.get(...)`)

| Schlüssel | Typ / Wert |
|---|---|
| `tagesprogramm_pro_antwort` | 2 |
| `ignorieren` | Liste, 1 Einträge |
| `openrouter_api_key` | (geheim) |
| `mistral_api_key` | (geheim) |
| `ausweich_provider` | mistral |
| `mistral_model` | ministral-14b-latest |
| `ausweich_nach_s` | 10.0 |
| `ollama_cloud_api_key` | (geheim) |
| `ollama_cloud_model` | beam |
| `ausweich2_provider` | gemini |
| `raeume` | Gruppe, 1 Einträge |
| `mistral_reasoning_effort` | low |
| `anthropic_api_key` | (geheim) |
| `anthropic_model` | claude-haiku-5-5 |
| `anthropic_budget_eur_monat` | 2 |
| `prompt_zusatz` | Gruppe, 1 Einträge |
| `fussball_panel_url` | (gesetzt) |
| `anthropic_stream` | true |

## 5. Übrige Bereiche von `config.json`

### `tx_server`

| Schlüssel | Typ / Wert |
|---|---|
| `host` | (gesetzt) |
| `port` | 8765 |

### `frn`

| Schlüssel | Typ / Wert |
|---|---|
| `server` | (gesetzt) |
| `port` | 10024 |

### `icecast`

| Schlüssel | Typ / Wert |
|---|---|
| `host` | (gesetzt) |
| `port` | 8005 |
| `source_password` | (geheim) |
| `admin_password` | (geheim) |

### `auth`

| Schlüssel | Typ / Wert |
|---|---|
| `mode` | both |

### `whisper`

| Schlüssel | Typ / Wert |
|---|---|
| `remote_url` | (gesetzt) |
| `model` | Turbo-German (CT2) auf der GPU-Box |
| `language` | de |
| `initial_prompt` | CB-Funk, Kanal 74, Eickelborn, Lippstadt, Hamm, Soest, NRW. … |
| `hotwords` | Peter, Hans, Robert, Susi, Anton, Heinrich, Jörg, Ingo, Gott… |
| `ausweich` |  |
| `ausweich_modell` | voxtral-small-transcribe-3 |

### `ui`

| Schlüssel | Typ / Wert |
|---|---|
| `title` | FRN Webstreams |
| `subtitle` | Free Radio Network |

### `crosslink`

| Schlüssel | Typ / Wert |
|---|---|
| `enabled` | false |
| `email` |  |
| `password` |  |
| `callsign` | (gesetzt) |
| `room_a` | Eickelborn-CH74 |
| `room_b` | Eickelborn-Freenet |

### `voice` (ohne bot / auto_reply / spielwiese)

| Schlüssel | Typ / Wert |
|---|---|
| `enabled` | true |
| `remote_url` | (gesetzt) |
| `language` | de |
| `piper_url` | (gesetzt) |
| `xtts_url` | (gesetzt) |
| `tts_engine` | xtts |
| `speaker_id` | Gruppe, 6 Einträge |
| `tts_fallback_local` | true |
| `local_host` | (gesetzt) |
| `local_port` | 10200 |
| `local_voice` | de_DE-thorsten_emotional-medium |
| `remote_voice` | de_DE-thorsten_emotional-medium |
| `xtts_speaker` | viktor_eka |
| `xtts_stream` | true |
| `archive_auto_kleben` | Gruppe, 3 Einträge |
| `bots_weitere` | Liste, 1 Einträge |
| `voice_server_token` | (geheim) |
| `tts_ausweich` |  |
| `tts_pegel_db` | Gruppe, 1 Einträge |
| `aussprache` | Gruppe, 2 Einträge |
| `archive_denoise` | Gruppe, 3 Einträge |

## 6. `config.ini`

### `[transcription]`

| Schlüssel | Wert |
|---|---|
| `enabled` | yes |
| `wav_dir` | /opt/FRN/recordings |
| `max_age_days` | 14 |
| `whisper_model` | medium |
| `whisper_language` | de |
| `mqtt_broker` | (gesetzt) |
| `mqtt_port` | 1883 |
| `mqtt_user` | (gesetzt) |
| `mqtt_password` | (geheim) |
| `mqtt_topic_prefix` | Home/FRN |
| `log_file` | /opt/FRN/stream/transcription.log |

### `[frn]`

| Schlüssel | Wert |
|---|---|
| `server` | (gesetzt) |
| `port` | 10024 |

### `[icecast]`

| Schlüssel | Wert |
|---|---|
| `host` | (gesetzt) |
| `port` | 8005 |
| `source_password` | (geheim) |

### `[streams]`

3 Einträge (Format siehe Kommentar in der Datei).

### `[clips]`

8 Einträge (Format siehe Kommentar in der Datei).
