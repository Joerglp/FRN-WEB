# HTTP-API des TX-Servers

*Automatisch erzeugt mit `python3 docs/gen_api.py` (Stand 25.12.2026), 121 Routen.*
Anmeldung: Token im Header/Query (Login über `/api/login`); „Admin“ braucht ein Admin-Konto (`_require_admin`). Einstellungsschlüssel: siehe `EINSTELLUNGEN.md`.

| Pfad | Methode | Zugriff | Handler | Zweck |
|---|---|---|---|---|
| `/` | GET | offen/Seite | `handle_root` |  |
| `/api/admin/archive/{id}/callsign` | POST | Admin | `handle_admin_archive_callsign` | POST /api/admin/archive/{id}/callsign — {callsign} korrigiert das |
| `/api/admin/archive/{id}/enroll` | POST | Admin | `handle_admin_archive_enroll` | POST /api/admin/archive/{id}/enroll — {name} lernt die Stimme aus |
| `/api/admin/archive/{id}/kontrolle` | POST | Admin | `handle_admin_archive_kontrolle` | POST /api/admin/archive/{id}/kontrolle — tauscht Haupttext und |
| `/api/admin/archive/{id}/kontrolle-ok` | POST | Admin | `handle_admin_archive_kontrolle_ok` | POST /api/admin/archive/{id}/kontrolle-ok -- der jetzige Haupttext stimmt |
| `/api/admin/archive/{id}/merge` | POST | Admin | `handle_admin_archive_merge` | POST /api/admin/archive/{id}/merge — {with_id} klebt zwei |
| `/api/admin/archive/{id}/split` | POST | Admin | `handle_admin_archive_split` | POST /api/admin/archive/{id}/split — {cut_s} zerlegt einen |
| `/api/admin/archive/{id}/split-suggest` | GET | Admin | `handle_admin_archive_split_suggest` | GET /api/admin/archive/{id}/split-suggest — schlaegt moegliche |
| `/api/admin/archive/{id}/whispertest` | POST | Admin | `handle_admin_archive_whispertest` | POST /api/admin/archive/{id}/whispertest -- schickt die Aufnahme (und, falls |
| `/api/admin/auto-reply` | GET | Admin | `handle_admin_auto_reply` | GET: alle Automatik-Einstellungen; POST: speichern (Admin). |
| `/api/admin/auto-reply` | POST | Admin | `handle_admin_auto_reply` | GET: alle Automatik-Einstellungen; POST: speichern (Admin). |
| `/api/admin/auto-reply/models` | GET | Admin | `handle_admin_auto_reply_models` | Verfügbare Ollama-Modelle vom konfigurierten Server (Admin). |
| `/api/admin/auto-reply/test` | POST | Admin | `handle_admin_auto_reply_test` | Testlauf: Satz einwerfen → Ollama-Vorschlag zurück (Admin). |
| `/api/admin/bot` | GET | Admin | `handle_admin_bot` | GET: KI-Funker-Einstellungen; POST: speichern (Admin). |
| `/api/admin/bot` | POST | Admin | `handle_admin_bot` | GET: KI-Funker-Einstellungen; POST: speichern (Admin). |
| `/api/admin/bot-chats` | GET | Admin | `handle_admin_bot_chats` | GET /api/admin/bot-chats?date=YYYY-MM-DD&limit=N — Roberts |
| `/api/admin/bot-prompt` | GET | Admin | `handle_admin_bot_prompt` | GET /api/admin/bot-prompt?bot=<id>&room=<raum> -- der komplette |
| `/api/admin/bot-replay-archive` | POST | Admin | `handle_admin_bot_replay_archive` | POST /api/admin/bot-replay-archive {entry_id, model} — laesst das |
| `/api/admin/bot/probe` | POST | Admin | `handle_admin_bot_probe` | Mit mehreren KI-Funkern: der per Namen gemeinte bearbeitet den Satz. |
| `/api/admin/bot/raeume` | GET | Admin | `handle_admin_bot_raeume` | Einstellungen je Raum (03.11.). |
| `/api/admin/bot/raeume` | POST | Admin | `handle_admin_bot_raeume` | Einstellungen je Raum (03.11.). |
| `/api/admin/bot/test` | POST | Admin | `handle_admin_bot_test` | Mit mehreren KI-Funkern: der per Namen gemeinte bearbeitet den Satz. |
| `/api/admin/bot/zwiegespraech` | POST | Admin | `handle_admin_bot_zwiegespraech` | POST {verlauf: [{wer, text, bot?}], bot?} → nächster Wechsel. |
| `/api/admin/bots_weitere` | GET | Admin | `handle_admin_bots_weitere` | GET: weitere KI-Funker (voice.bots_weitere); POST {id, enabled, name, |
| `/api/admin/bots_weitere` | POST | Admin | `handle_admin_bots_weitere` | GET: weitere KI-Funker (voice.bots_weitere); POST {id, enabled, name, |
| `/api/admin/crosslink` | GET | Admin | `handle_admin_crosslink` | GET/POST fuer die Raum-Crosslink-Bruecke (frn_crosslink.py als |
| `/api/admin/crosslink` | POST | Admin | `handle_admin_crosslink` | GET/POST fuer die Raum-Crosslink-Bruecke (frn_crosslink.py als |
| `/api/admin/debug-audio/{name}` | GET | Admin | `handle_admin_debug_audio` | GET /api/admin/debug-audio/{name} — spielt die WAV-Aufnahme zu |
| `/api/admin/debug-replay` | POST | Admin | `handle_admin_debug_replay` | Trockenlauf mit dem ECHTEN Gespraechsverlauf einer bereits im |
| `/api/admin/debug-traces` | GET | Admin | `handle_admin_debug_traces` | GET /api/admin/debug-traces — Ablaufverfolgung fuer die letzten |
| `/api/admin/dienste` | GET | Admin | `handle_admin_dienste` |  |
| `/api/admin/gemini-models` | GET | Admin | `handle_admin_gemini_models` | Verfügbare Gemini-Modell-IDs (Text-Chat) für das Dropdown. |
| `/api/admin/gpubox` | GET | Admin | `handle_admin_gpubox` | GET: Katalog + eingetragene Adressen. POST {pruefen: port} \| {host, ssh_user} \| |
| `/api/admin/gpubox` | POST | Admin | `handle_admin_gpubox` | GET: Katalog + eingetragene Adressen. POST {pruefen: port} \| {host, ssh_user} \| |
| `/api/admin/ki_dienste` | GET | Admin | `handle_admin_ki_dienste` | GET: Anbieter + Aufgaben. POST {pruefen: id} \| {anbieter: id, |
| `/api/admin/ki_dienste` | POST | Admin | `handle_admin_ki_dienste` | GET: Anbieter + Aufgaben. POST {pruefen: id} \| {anbieter: id, |
| `/api/admin/konten` | GET | Admin | `handle_admin_konten` |  |
| `/api/admin/konten/anwenden` | POST | Admin | `handle_admin_konten_anwenden` |  |
| `/api/admin/konten/konto` | DELETE | Admin | `handle_admin_konten_konto_delete` |  |
| `/api/admin/konten/konto` | POST | Admin | `handle_admin_konten_konto` |  |
| `/api/admin/konten/zuordnung` | POST | Admin | `handle_admin_konten_zuordnung` |  |
| `/api/admin/llm-zeiten` | GET | Admin | `handle_admin_llm_zeiten` | GET ?tage=3: je Anbieter/Modell Anzahl, Erfolgsquote, Median, 95. Perzentil, Maximum; |
| `/api/admin/mistral-models` | GET | Admin | `handle_admin_mistral_models` | Mistral-Chat-Modelle fuer das Nachspielen auf der Analyse-Seite; |
| `/api/admin/nachrichten` | GET | Admin | `handle_admin_nachrichten` | GET: hinterlegte Nachrichten; POST {loeschen: id}. |
| `/api/admin/nachrichten` | POST | Admin | `handle_admin_nachrichten` | GET: hinterlegte Nachrichten; POST {loeschen: id}. |
| `/api/admin/notiz-vorschlaege` | GET | Admin | `handle_admin_notiz_vorschlaege` | GET: offene Vorschlaege des Mitschreibers. POST {id, aktion: |
| `/api/admin/notiz-vorschlaege` | POST | Admin | `handle_admin_notiz_vorschlaege` | GET: offene Vorschlaege des Mitschreibers. POST {id, aktion: |
| `/api/admin/overview` | GET | Admin | `handle_admin_overview` | GET /api/admin/overview — alle wichtigen Einstellungen auf einen |
| `/api/admin/plaene` | GET | Admin | `handle_admin_plaene` | GET: Pläne je Gruppe. POST {aktion: loeschen\|hinzu, gruppe, id\|text,tag}. |
| `/api/admin/plaene` | POST | Admin | `handle_admin_plaene` | GET: Pläne je Gruppe. POST {aktion: loeschen\|hinzu, gruppe, id\|text,tag}. |
| `/api/admin/prompt-groesse` | POST | Admin | `handle_admin_prompt_groesse` | POST {persona?, system_prompt?} -- geschaetzte Groesse von Roberts |
| `/api/admin/register` | POST | Admin | `handle_admin_register` | POST /api/admin/register — request a new FRN account password via sysman. |
| `/api/admin/replay-anbieter` | GET | Admin | `handle_admin_replay_anbieter` | GET: weitere Anbieter fuer das Modell-Dropdown des Nachspielens |
| `/api/admin/rooms` | GET | Admin | `handle_admin_rooms_list` |  |
| `/api/admin/rooms` | POST | Admin | `handle_admin_rooms_create` |  |
| `/api/admin/rooms/{mount}` | DELETE | Admin | `handle_admin_rooms_delete` |  |
| `/api/admin/rooms/{mount}` | PUT | Admin | `handle_admin_rooms_update` | PUT /api/admin/rooms/{mount}: FRN-Server/Port eines Raums aendern, |
| `/api/admin/rueckblick` | GET | Admin | `handle_admin_rueckblick` | GET: gespeicherte Tagesrueckblicke; POST {datum}: diesen Tag (Standard |
| `/api/admin/rueckblick` | POST | Admin | `handle_admin_rueckblick` | GET: gespeicherte Tagesrueckblicke; POST {datum}: diesen Tag (Standard |
| `/api/admin/server` | GET | Admin | `handle_admin_server_get` | GET /api/admin/server — return current FRN server. |
| `/api/admin/server` | POST | Admin | `handle_admin_server_set` | POST /api/admin/server — switch all rooms to a different FRN server. |
| `/api/admin/settings` | GET | Admin | `handle_admin_settings` | GET/POST /api/admin/settings -- Transkription (Whisper), Archiv-Kleben |
| `/api/admin/settings` | POST | Admin | `handle_admin_settings` | GET/POST /api/admin/settings -- Transkription (Whisper), Archiv-Kleben |
| `/api/admin/speaker-id` | GET | Admin | `handle_admin_speaker_id` | GET: Sprecher-ID-Einstellungen + Enrollment-Uebersicht; |
| `/api/admin/speaker-id` | POST | Admin | `handle_admin_speaker_id` | GET: Sprecher-ID-Einstellungen + Enrollment-Uebersicht; |
| `/api/admin/speaker-id/enroll` | POST | Admin | `handle_admin_speaker_enroll` | POST /api/admin/speaker-id/enroll — {name, audio} lernt ein neues |
| `/api/admin/speaker-id/enrollments/{name}` | DELETE | Admin | `handle_admin_speaker_delete` | DELETE /api/admin/speaker-id/enrollments/{name} — Person komplett |
| `/api/admin/speaker-id/enrollments/{name}/{index}` | DELETE | Admin | `handle_admin_speaker_probe_delete` | DELETE /api/admin/speaker-id/enrollments/{name}/{index}?fp=... -- |
| `/api/admin/speaker-id/uebersicht` | GET | Admin | `handle_admin_speaker_uebersicht` | GET /api/admin/speaker-id/uebersicht -- Guete der Stimmproben, siehe |
| `/api/admin/spiel-debug` | GET | Admin | `handle_admin_spiel_debug` | GET /api/admin/spiel-debug — Gespraechs-Debug: die letzten Spielwiesen- |
| `/api/admin/spielwiese` | GET | Admin | `handle_admin_spielwiese` | GET: Einstellungen + Zustand. POST: Einstellungen speichern. |
| `/api/admin/spielwiese` | POST | Admin | `handle_admin_spielwiese` | GET: Einstellungen + Zustand. POST: Einstellungen speichern. |
| `/api/admin/spielwiese/start` | POST | Admin | `handle_admin_spielwiese_start` |  |
| `/api/admin/spielwiese/stopp` | POST | Admin | `handle_admin_spielwiese_stopp` |  |
| `/api/admin/spielwiese/trocken` | POST | Admin | `handle_admin_spielwiese_trocken` | POST {verlauf: [{bot, wer, text}], thema, n} → naechster Satz, sendet NICHTS. |
| `/api/admin/status` | GET | Admin | `handle_admin_status` |  |
| `/api/admin/tagesprogramm` | GET | Admin | `handle_admin_tagesprogramm` | GET: aktuelles Tagesprogramm; POST: jetzt neu bauen. |
| `/api/admin/tagesprogramm` | POST | Admin | `handle_admin_tagesprogramm` | GET: aktuelles Tagesprogramm; POST: jetzt neu bauen. |
| `/api/admin/transcribe-compare` | POST | Admin | `handle_admin_transcribe_compare` | POST /api/admin/transcribe-compare {entry_id, sources:[…]} — |
| `/api/admin/tts` | GET | Admin | `handle_admin_tts` | GET: aktive TTS-Engine + URLs; POST {engine: piper\|xtts\|google}: umschalten. |
| `/api/admin/tts` | POST | Admin | `handle_admin_tts` | GET: aktive TTS-Engine + URLs; POST {engine: piper\|xtts\|google}: umschalten. |
| `/api/admin/tts/stimme` | POST | Admin | `handle_admin_tts_stimme` | POST /api/admin/tts/stimme?name=..&ersetzen=1 -- Body: Audiodatei. |
| `/api/admin/tts/stimme-probe` | POST | Admin | `handle_admin_tts_stimme_probe` | POST {name, text} -- Hoerprobe einer XTTS-Stimme (WAV, kein Funk). |
| `/api/admin/tts/voices` | GET | Admin | `handle_admin_tts_voices` | GET /api/admin/tts/voices — installierte Stimmen des lokalen Piper |
| `/api/admin/users` | GET | Admin | `handle_admin_users_list` |  |
| `/api/admin/users` | POST | Admin | `handle_admin_users_create` |  |
| `/api/admin/users/{username}` | DELETE | Admin | `handle_admin_users_delete` |  |
| `/api/admin/users/{username}` | PUT | Admin | `handle_admin_users_update` |  |
| `/api/admin/zello` | GET | Admin | `handle_admin_zello` | GET/POST fuer die Zello-Bruecke (frn_zello.py als eigener Dienst |
| `/api/admin/zello` | POST | Admin | `handle_admin_zello` | GET/POST fuer die Zello-Bruecke (frn_zello.py als eigener Dienst |
| `/api/archive` | GET | Login | `handle_archive_api` |  |
| `/api/archive/audio/{filename}` | GET | Login | `handle_archive_audio` |  |
| `/api/archive/chat` | GET | Login | `handle_archive_chat_api` |  |
| `/api/archive/stats` | GET | Login | `handle_archive_stats` |  |
| `/api/archive/{id}/comments` | GET | Login | `handle_archive_comments_get` |  |
| `/api/archive/{id}/comments` | POST | Login | `handle_archive_comments_post` |  |
| `/api/clips` | GET | Login | `handle_clips` | Return list of configured quick-send clips (requires valid token). |
| `/api/clips/{id}/recording` | DELETE | Admin | `handle_clip_recording_delete` | DELETE /api/clips/{id}/recording — remove custom recording, fall back to TTS. |
| `/api/clips/{id}/recording` | POST | Admin | `handle_clip_recording_upload` | POST /api/clips/{id}/recording — save custom audio for a clip. |
| `/api/config` | GET | Login | `handle_config` | Return non-sensitive config for the frontend. |
| `/api/frn-networks` | GET | Login | `handle_frn_networks` | Return list of available FRN room names (requires valid token). |
| `/api/intern/sprechbeginn` | POST | Login | `handle_intern_sprechbeginn` | POST {room} von frn_stream.py beim Beginn einer Durchsage. Die |
| `/api/intern/sprechende` | POST | Login | `handle_intern_sprechende` | POST {room, ende} von frn_stream.py, wenn eine Durchsage zu Ende |
| `/api/login` | POST | Login | `handle_login` |  |
| `/api/logout` | POST | Login | `handle_logout` |  |
| `/api/rooms` | GET | Login | `handle_rooms` |  |
| `/api/rooms/{mount}/clients` | GET | Login | `handle_room_clients` | Return list of clients currently in a room (requires valid token). |
| `/api/voice/auto-reply` | GET | Login | `handle_voice_auto_reply` | GET: Automatik-Status; POST {enabled}: ein/aus (persistiert, nur Admin). |
| `/api/voice/auto-reply` | POST | Login | `handle_voice_auto_reply` | GET: Automatik-Status; POST {enabled}: ein/aus (persistiert, nur Admin). |
| `/api/voice/my-settings` | GET | Login | `handle_voice_my_settings` | GET/POST: persönliche Automatik-Einstellungen des angemeldeten Users. |
| `/api/voice/my-settings` | POST | Login | `handle_voice_my_settings` | GET/POST: persönliche Automatik-Einstellungen des angemeldeten Users. |
| `/api/voice/preview` | POST | Login | `handle_voice_preview` | POST {text}: kurze Hörprobe in der eigenen Stimme (WAV, kein Funk). |
| `/api/voice/sample` | POST | Login | `handle_voice_sample_upload` | POST: eigenes Stimm-Sample hochladen (Browser-Aufnahme, webm/wav). |
| `/archive` | GET | offen/Seite | `handle_archive_page` |  |
| `/debug` | GET | offen/Seite | `handle_debug_page` | GET /debug -- eigenstaendige Seite fuer die Ablaufverfolgung |
| `/rx` | GET | offen/Seite | `handle_rx_ws` | WebSocket endpoint that streams decoded PCM audio from an FRN room. |
| `/status` | GET | offen/Seite | `handle_status_page` |  |
| `/stream/{mount}.mp3` | GET | offen/Seite | `handle_stream_proxy` | Proxy Icecast stream → same-origin for Web Audio API (local/direct access). |
| `/tx_processor.js` | GET | offen/Seite | `handle_worklet` |  |
| `/ws` | GET | offen/Seite | `handle_ws` |  |
| `/{path:.*}` | OPTIONS | offen/Seite | `?` |  |
