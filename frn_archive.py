"""
FRN Archive
-----------
Speichert TX-Sessions in SQLite, konvertiert WAV → Opus (komprimiert).
Stellt JSON-API und Audio-Serving bereit.
"""

import asyncio
import json
import logging
import os
import shlex
import sqlite3
import subprocess
import re
import time
from datetime import datetime
from pathlib import Path

log = logging.getLogger(__name__)

DB_PATH    = Path("/opt/FRN/archive/frn_archive.db")
AUDIO_DIR  = Path("/opt/FRN/archive/audio")
OPUS_KBPS  = 12   # kbps — gut für Sprachqualität bei 8 kHz


# ── Datenbank ─────────────────────────────────────────────────────────────────

def _get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")   # sonst kaskadiert ON DELETE CASCADE nicht (siehe delete_entry)
    return conn


def init_db():
    AUDIO_DIR.mkdir(parents=True, exist_ok=True)
    with _get_conn() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS transmissions (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp   REAL    NOT NULL,           -- Unix-Zeit
                room        TEXT    NOT NULL DEFAULT '',
                callsign    TEXT    NOT NULL DEFAULT '',
                text        TEXT    NOT NULL DEFAULT '',
                audio_file  TEXT    NOT NULL DEFAULT '', -- Dateiname in AUDIO_DIR
                duration_s  REAL    NOT NULL DEFAULT 0,
                wav_source  TEXT    NOT NULL DEFAULT '', -- Original-WAV-Pfad (Referenz)
                confidence  REAL    DEFAULT NULL         -- Uebereinstimmung zweier
                                                         -- Whisper-Laeufe (0..1),
                                                         -- NULL = nicht geprueft
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_timestamp ON transmissions(timestamp DESC)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_room ON transmissions(room)
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS chat_messages (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL    NOT NULL,
                room      TEXT    NOT NULL DEFAULT '',
                callsign  TEXT    NOT NULL DEFAULT '',
                text      TEXT    NOT NULL DEFAULT ''
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_chat_ts   ON chat_messages(timestamp DESC)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_chat_room ON chat_messages(room)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS comments (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                entry_id   INTEGER NOT NULL REFERENCES transmissions(id) ON DELETE CASCADE,
                timestamp  REAL    NOT NULL,
                text       TEXT    NOT NULL DEFAULT ''
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_comments_entry ON comments(entry_id)")
        # Sprecher-Erkennung je Eintrag (2026-09-29): JSON mit bestem und
        # zweitem Kandidaten, Aehnlichkeit, Schwelle und Ergebnis -- vorher
        # stand nur der vergebene Name im Rufzeichen, nicht wie sicher er war.
        spalten = {r[1] for r in conn.execute("PRAGMA table_info(transmissions)")}
        if "sprecher" not in spalten:
            conn.execute("ALTER TABLE transmissions ADD COLUMN sprecher TEXT NOT NULL DEFAULT ''")
        # Kontroll-Lauf je Eintrag (2026-10-13): JSON mit dem abweichenden
        # zweiten Whisper-Text und beiden avg_logprob ("lp" = Haupttext,
        # "lp_k" = Alternative); leer = kein Kontroll-Lauf oder gleicher Text.
        if "kontrolle" not in spalten:
            conn.execute("ALTER TABLE transmissions ADD COLUMN kontrolle TEXT NOT NULL DEFAULT ''")
        # Entrauschte Fassung zum Anhoeren (2026-12-02): audio_file bleibt, was
        # Whisper bekommen hat; audio_clean ist dieselbe Aufnahme nach arnndn auf
        # der GPU-Box. Leer = nicht erzeugt (Schalter aus, Box nicht erreichbar,
        # zusammengefuegte/zerlegte Eintraege).
        if "audio_clean" not in spalten:
            conn.execute("ALTER TABLE transmissions ADD COLUMN audio_clean TEXT NOT NULL DEFAULT ''")
    log.info("FRN Archive DB bereit: %s", DB_PATH)


# ── Opus-Konvertierung ────────────────────────────────────────────────────────

def wav_to_opus(wav_path: str, opus_path: str) -> float:
    """
    Konvertiert WAV → Opus (OGG-Container).
    Gibt die Audiodauer in Sekunden zurück.
    Blockierend — im ThreadPool aufrufen.
    """
    cmd = [
        "ffmpeg", "-y",
        "-i", wav_path,
        "-c:a", "libopus",
        "-b:a", f"{OPUS_KBPS}k",
        "-vbr", "on",
        "-compression_level", "10",
        "-ar", "8000",
        "-ac", "1",
        opus_path
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"ffmpeg Fehler: {result.stderr[-300:]}")

    # Dauer ermitteln
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "default=noprint_wrappers=1:nokey=1", opus_path],
        capture_output=True, text=True
    )
    try:
        return float(probe.stdout.strip())
    except ValueError:
        return 0.0


def _unique_opus_path(dt: datetime, safe_room: str) -> tuple[str, str]:
    """Liefert (Dateiname, voller Pfad) fuer einen neuen Archiv-Eintrag,
    kollisionssicher. Reiner Zeitstempel (Sekundenaufloesung) reicht NICHT
    -- beim Zerlegen einer Aufnahme (siehe handle_admin_archive_split)
    behaelt der erste Teil exakt denselben Start-Zeitstempel wie das
    Original, was denselben Dateinamen ergab: die spaetere ffmpeg -y
    Konvertierung ueberschrieb dabei unbemerkt die noch existierende
    Original-Datei, und deren Loeschung (delete_entry) riss dann auch den
    neuen Teil mit -- Datenverlust, live beobachtet am 2026-08-16.

    Reserviert den Namen ATOMAR (os.O_CREAT|os.O_EXCL) statt nur per
    exists()-Check zu pruefen -- ein reiner Check waere ein TOCTOU-Fenster:
    zwei parallele add_entry()-Aufrufe koennten beide denselben freien Namen
    sehen, bevor einer von ihnen tatsaechlich schreibt (2026-08-18 Review-
    Fund, dieselbe Bug-Klasse nur enger). Die anschliessende WAV->Opus-
    Konvertierung (ffmpeg -y) ueberschreibt die hier angelegte leere
    Platzhalterdatei normal."""
    # AUDIO_DIR sicherstellen -- init_db() tut das normalerweise beim
    # Server-Start, aber retranscribe_today.py (Batch-Skript) ruft init_db()
    # nie auf; ohne das wuerde os.open() unten mit FileNotFoundError statt
    # der erwarteten FileExistsError-Kollisionsbehandlung scheitern
    # (2026-08-19 Review-Fund). Billig/idempotent, kein Problem im Normalfall.
    AUDIO_DIR.mkdir(parents=True, exist_ok=True)
    # safe_room wird ANGEHAENGT statt in den strftime()-Format-String
    # eingesetzt -- ein Raumname mit einem woertlichen '%' gefolgt von
    # einem Direktiven-Buchstaben (z.B. "%d") wuerde sonst von strftime
    # als Formatanweisung interpretiert statt als Text uebernommen, was
    # den Dateinamen still verfaelscht (2026-08-19 Review-Fund).
    base = dt.strftime("frn-%Y%m%d-%H%M%S") + f"-{safe_room}"
    n = 1
    filename = f"{base}.opus"
    while True:
        path = AUDIO_DIR / filename
        try:
            fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.close(fd)
            return filename, str(path)
        except FileExistsError:
            n += 1
            filename = f"{base}-{n}.opus"


# ── Entrauschte Fassung (nur zum Anhoeren, Whisper bekommt sie nicht) ─────────

_CONFIG_PFAD = Path(__file__).with_name("config.json")


def _denoise_cfg() -> dict | None:
    """config.json: voice.archive_denoise {enabled, url, timeout_s}; None = aus."""
    try:
        c = (json.loads(_CONFIG_PFAD.read_text(encoding="utf-8")).get("voice") or {}).get("archive_denoise") or {}
    except Exception:
        return None
    if not c.get("enabled") or not (c.get("url") or "").strip():
        return None
    return c


def _clean_erzeugen(wav_path: str, opus_name: str) -> str:
    """Schickt die WAV an den Entrausch-Dienst der GPU-Box und legt die Antwort als
    <name>-clean.opus ab. Gibt den Dateinamen zurueck, "" bei jedem Fehler.
    Blockierend -- im Executor aufrufen."""
    cfg = _denoise_cfg()
    if not cfg:
        return ""
    import urllib.request
    try:
        # Rohfassung (vor Bandpass/Normalisierung) bevorzugen, sonst die aufbereitete WAV
        roh = Path(wav_path).parent / "raw" / Path(wav_path).name
        with open(roh if roh.exists() else wav_path, "rb") as f:
            daten = f.read()
        req = urllib.request.Request(cfg["url"].strip(), data=daten,
                                     headers={"Content-Type": "audio/wav"}, method="POST")
        with urllib.request.urlopen(req, timeout=float(cfg.get("timeout_s", 20))) as r:
            wav = r.read()
        if len(wav) < 200:
            return ""
        name = Path(opus_name).stem + "-clean.opus"
        ziel = AUDIO_DIR / name
        p = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", "pipe:0",
                            "-c:a", "libopus", "-b:a", "16k", "-vbr", "on",
                            "-compression_level", "10", "-ar", "8000", "-ac", "1", str(ziel)],
                           input=wav, capture_output=True, timeout=30)
        if p.returncode != 0 or not ziel.exists() or ziel.stat().st_size == 0:
            ziel.unlink(missing_ok=True)
            return ""
        return name
    except Exception as e:
        log.info("Entrauschte Fassung nicht erzeugt (%s): %s", Path(wav_path).name, e)
        return ""


async def _clean_nachliefern(entry_id: int, wav_path: str, opus_name: str) -> None:
    """Hintergrund: Der Eintrag steht schon im Archiv, die entrauschte Fassung kommt nach."""
    try:
        name = await asyncio.get_running_loop().run_in_executor(
            None, _clean_erzeugen, wav_path, opus_name)
        if name:
            with _get_conn() as conn:
                conn.execute("UPDATE transmissions SET audio_clean=? WHERE id=?", (name, entry_id))
    except Exception as e:
        log.info("Entrauschte Fassung fuer #%s fehlgeschlagen: %s", entry_id, e)


# ── Eintrag hinzufügen ────────────────────────────────────────────────────────

async def add_entry(
    wav_path: str,
    room: str,
    callsign: str,
    timestamp: float,
    text: str,
    confidence: float | None = None,
    sprecher: str = "",
    kontrolle: str = "",
) -> int | None:
    """
    Konvertiert WAV → Opus und speichert Eintrag in DB.
    sprecher: JSON der Sprecher-Erkennung (siehe init_db), leer = nicht gelaufen.
    kontrolle: JSON des abweichenden Kontroll-Laufs (siehe init_db).
    Gibt die neue ID zurück, oder None bei Fehler.
    """
    dt        = datetime.fromtimestamp(timestamp)
    safe_room = room.replace("/", "_").replace(" ", "_")
    loop = asyncio.get_running_loop()
    # _unique_opus_path() macht blockierende os.open()/os.close()-Syscalls
    # (potenziell mehrfach bei Kollision) -- das gehoert wie wav_to_opus in
    # den Executor, sonst haengt bei einer langsamen/vollen Platte der
    # EINZIGE Event-Loop, der auch das Live-Audio-Streaming/WebSockets
    # bedient (2026-08-19 Review-Fund).
    try:
        filename, opus_path = await loop.run_in_executor(None, _unique_opus_path, dt, safe_room)
    except OSError as e:
        log.warning("Dateinamens-Reservierung fehlgeschlagen (%s): %s", wav_path, e)
        return None
    try:
        duration = await loop.run_in_executor(
            None, wav_to_opus, wav_path, opus_path
        )
    except Exception as e:
        log.warning("Opus-Konvertierung fehlgeschlagen (%s): %s", wav_path, e)
        # Die per _unique_opus_path reservierte leere Platzhalterdatei wieder
        # entfernen, sonst bleibt eine 0-Byte-Leiche liegen.
        try:
            os.unlink(opus_path)
        except OSError:
            pass
        filename = ""
        duration = 0.0

    try:
        with _get_conn() as conn:
            cur = conn.execute(
                """INSERT INTO transmissions
                   (timestamp, room, callsign, text, audio_file, duration_s, wav_source,
                    confidence, sprecher, kontrolle)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (timestamp, room, callsign, text, filename, duration, wav_path, confidence,
                 sprecher or "", kontrolle or "")
            )
            entry_id = cur.lastrowid
        log.debug("Archiv-Eintrag #%d: [%s] %s → %s", entry_id, room, callsign, filename)
        if filename and _denoise_cfg():
            asyncio.create_task(_clean_nachliefern(entry_id, wav_path, filename))
        return entry_id
    except Exception as e:
        log.warning("DB-Fehler beim Archivieren: %s", e)
        return None


def add_entry_sync(
    wav_path: str,
    room: str,
    callsign: str,
    timestamp: float,
    text: str,
    confidence: float | None = None,
) -> int | None:
    """Synchrone Version für Batch-Verarbeitung. None bei Fehler (auch bei
    Datei-I/O-Problemen bei der Dateinamens-Reservierung, nicht nur bei der
    Opus-Konvertierung) -- konsistent mit der dokumentierten Rueckgabe."""
    dt        = datetime.fromtimestamp(timestamp)
    safe_room = room.replace("/", "_").replace(" ", "_")
    try:
        filename, opus_path = _unique_opus_path(dt, safe_room)
    except OSError as e:
        log.warning("Dateinamens-Reservierung fehlgeschlagen (%s): %s", wav_path, e)
        return None

    try:
        duration = wav_to_opus(wav_path, opus_path)
    except Exception as e:
        log.warning("Opus-Konvertierung fehlgeschlagen (%s): %s", wav_path, e)
        try:
            os.unlink(opus_path)
        except OSError:
            pass
        filename = ""
        duration = 0.0

    try:
        with _get_conn() as conn:
            cur = conn.execute(
                """INSERT INTO transmissions
                   (timestamp, room, callsign, text, audio_file, duration_s, wav_source,
                    confidence)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (timestamp, room, callsign, text, filename, duration, wav_path, confidence)
            )
            return cur.lastrowid
    except Exception as e:
        log.warning("DB-Fehler: %s", e)
        return None


# ── Abfrage-API ───────────────────────────────────────────────────────────────

def _such_klausel(search: str, clauses: list, params: list) -> None:
    """Freitext (Text/Rufzeichen) oder Eintrags-IDs: "#41588 #41565 id:40026" (16.11.)."""
    ids = re.findall(r"(?:#|id:)(\d+)", search, re.IGNORECASE)
    if ids and not re.sub(r"(?:#|id:)\d+|[\s,;]+", "", search, flags=re.IGNORECASE):
        clauses.append("id IN (" + ",".join("?" for _ in ids) + ")")
        params.extend(int(i) for i in ids)
    else:
        clauses.append("(text LIKE ? OR callsign LIKE ?)")
        params.extend([f"%{search}%", f"%{search}%"])


def query_entries(
    limit: int = 50,
    offset: int = 0,
    room: str = "",
    search: str = "",
    date_from: str = "",   # "YYYY-MM-DD"
    date_to: str = "",
    namen: list[str] | None = None,        # einer dieser Begriffe faellt im Text
    ohne_callsigns: list[str] | None = None,
    ohne_raeume: list[str] | None = None,  # z. B. Spielwiese (KI-Raum) nicht unter "alle"
) -> list[dict]:
    clauses = []
    params  = []

    if room:
        clauses.append("room = ?")
        params.append(room)
    elif ohne_raeume:
        clauses.append("room NOT IN (" + ",".join("?" for _ in ohne_raeume) + ")")
        params.extend(ohne_raeume)
    if search:
        _such_klausel(search, clauses, params)
    if namen:
        clauses.append("(" + " OR ".join("text LIKE ?" for _ in namen) + ")")
        params.extend(f"%{n}%" for n in namen)
    if ohne_callsigns:
        clauses.append("callsign NOT IN (" + ",".join("?" for _ in ohne_callsigns) + ")")
        params.extend(ohne_callsigns)
    if date_from:
        try:
            has_time = "T" in date_from
            fmt = "%Y-%m-%dT%H:%M" if has_time else "%Y-%m-%d"
            ts = datetime.strptime(date_from, fmt).timestamp()
            clauses.append("timestamp >= ?")
            params.append(ts)
        except ValueError:
            pass
    if date_to:
        try:
            has_time = "T" in date_to
            fmt = "%Y-%m-%dT%H:%M" if has_time else "%Y-%m-%d"
            ts = datetime.strptime(date_to, fmt).timestamp()
            if not has_time:
                ts += 86400  # ohne Uhrzeit: bis Ende des Tages
            clauses.append("timestamp < ?")
            params.append(ts)
        except ValueError:
            pass

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params.extend([limit, offset])

    with _get_conn() as conn:
        rows = conn.execute(
            f"""SELECT id, timestamp, room, callsign, text, audio_file,
                       duration_s, confidence, sprecher, kontrolle, audio_clean
                FROM transmissions
                {where}
                ORDER BY timestamp DESC
                LIMIT ? OFFSET ?""",
            params
        ).fetchall()

        # params ohne die angehängten limit/offset für die COUNT-Abfrage
        total = conn.execute(
            f"SELECT COUNT(*) FROM transmissions {where}",
            params[:-2]
        ).fetchone()[0]

    result = []
    for r in rows:
        result.append({
            "id":         r["id"],
            "timestamp":  r["timestamp"],
            "time":       datetime.fromtimestamp(r["timestamp"]).strftime("%Y-%m-%d %H:%M:%S"),
            "room":       r["room"],
            "callsign":   r["callsign"],
            "text":       r["text"],
            "audio_file": r["audio_file"],
            "duration_s": round(r["duration_s"], 1),
            "has_audio":  bool(r["audio_file"]),
            "audio_clean": r["audio_clean"] or "",   # entrauschte Fassung (nur zum Hoeren)
            # 0 = Whisper hat geraten statt verstanden; die Oberflaeche
            # markiert solche Eintraege, statt sie zu verschweigen.
            "confidence": r["confidence"],
            "sprecher":   r["sprecher"] or "",   # JSON, nur fuer Admins ausgeliefert
            "kontrolle":  r["kontrolle"] or "",  # JSON, abweichender Kontroll-Lauf
        })
    return result, total


def add_chat_message(room: str, callsign: str, text: str, timestamp: float | None = None) -> None:
    """Speichert eine FRN-Textnachricht im Archiv."""
    if timestamp is None:
        timestamp = time.time()
    try:
        with _get_conn() as conn:
            conn.execute(
                "INSERT INTO chat_messages (timestamp, room, callsign, text) VALUES (?, ?, ?, ?)",
                (timestamp, room, callsign, text)
            )
    except Exception as e:
        log.warning("Chat-DB-Fehler: %s", e)


def query_chat_messages(
    limit: int = 100,
    offset: int = 0,
    room: str = "",
    search: str = "",
    ohne_raeume: list[str] | None = None,
) -> tuple[list[dict], int]:
    clauses, params = [], []
    if room:
        clauses.append("room = ?")
        params.append(room)
    elif ohne_raeume:
        clauses.append("room NOT IN (" + ",".join("?" for _ in ohne_raeume) + ")")
        params.extend(ohne_raeume)
    if search:
        _such_klausel(search, clauses, params)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    count_params = params[:]
    params.extend([limit, offset])
    with _get_conn() as conn:
        rows = conn.execute(
            f"SELECT id, timestamp, room, callsign, text FROM chat_messages "
            f"{where} ORDER BY timestamp DESC LIMIT ? OFFSET ?",
            params
        ).fetchall()
        total = conn.execute(
            f"SELECT COUNT(*) FROM chat_messages {where}", count_params
        ).fetchone()[0]
    return [
        {
            "id":        r["id"],
            "timestamp": r["timestamp"],
            "time":      datetime.fromtimestamp(r["timestamp"]).strftime("%Y-%m-%d %H:%M:%S"),
            "room":      r["room"],
            "callsign":  r["callsign"],
            "text":      r["text"],
        }
        for r in rows
    ], total


def get_chat_rooms() -> list[str]:
    with _get_conn() as conn:
        rows = conn.execute(
            "SELECT DISTINCT room FROM chat_messages ORDER BY room"
        ).fetchall()
    return [r[0] for r in rows if r[0]]


def get_rooms() -> list[str]:
    with _get_conn() as conn:
        rows = conn.execute(
            "SELECT DISTINCT room FROM transmissions ORDER BY room"
        ).fetchall()
    return [r[0] for r in rows if r[0]]


# ── Statistiken ───────────────────────────────────────────────────────────────

def get_stats(days: int = 30, ohne_raeume: list[str] | None = None) -> dict:
    """Liefert Archiv-Statistiken für das Dashboard. ohne_raeume (Spielwiese)
    zaehlen nicht mit, stehen aber gesondert unter "gesondert" und in den
    Top-Raeumen."""
    since = time.time() - days * 86400
    ohne = list(ohne_raeume or [])
    platz = ",".join("?" for _ in ohne) or "''"
    with _get_conn() as conn:
        total_tx = conn.execute(f"SELECT COUNT(*) FROM transmissions WHERE room NOT IN ({platz})",
                                ohne).fetchone()[0]
        total_dur = conn.execute(
            f"SELECT COALESCE(SUM(duration_s),0) FROM transmissions WHERE room NOT IN ({platz})", ohne
        ).fetchone()[0]
        total_chat = conn.execute(f"SELECT COUNT(*) FROM chat_messages WHERE room NOT IN ({platz})",
                                  ohne).fetchone()[0]
        gesondert = [{"room": r[0], "count": r[1], "duration_s": round(r[2], 1)}
                     for r in conn.execute(
                         f"SELECT room, COUNT(*), COALESCE(SUM(duration_s),0) FROM transmissions "
                         f"WHERE room IN ({platz}) GROUP BY room", ohne).fetchall()] if ohne else []

        # Übertragungen pro Tag (letzte `days` Tage)
        rows = conn.execute("""
            SELECT date(timestamp,'unixepoch','localtime') AS d, COUNT(*) AS n,
                   COALESCE(SUM(duration_s),0) AS dur
            FROM transmissions WHERE timestamp >= ? AND room NOT IN (%s)
            GROUP BY d ORDER BY d
        """ % platz, (since, *ohne)).fetchall()
        per_day = [{"date": r["d"], "count": r["n"], "duration_s": round(r["dur"], 1)}
                   for r in rows]

        # Top-Rufzeichen
        top_cs = conn.execute("""
            SELECT callsign, COUNT(*) AS n, COALESCE(SUM(duration_s),0) AS dur
            FROM transmissions WHERE callsign != '' AND room NOT IN (%s)
            GROUP BY callsign ORDER BY n DESC LIMIT 10
        """ % platz, ohne).fetchall()
        top_callsigns = [{"callsign": r["callsign"], "count": r["n"],
                          "duration_s": round(r["dur"], 1)} for r in top_cs]

        # Top-Räume
        top_rm = conn.execute("""
            SELECT room, COUNT(*) AS n, COALESCE(SUM(duration_s),0) AS dur
            FROM transmissions WHERE room != ''
            GROUP BY room ORDER BY n DESC LIMIT 10
        """).fetchall()
        top_rooms = [{"room": r["room"], "count": r["n"],
                      "duration_s": round(r["dur"], 1)} for r in top_rm]

    return {
        "total_transmissions": total_tx,
        "total_duration_s":    round(total_dur, 1),
        "total_chat_messages": total_chat,
        "per_day":             per_day,
        "top_callsigns":       top_callsigns,
        "top_rooms":           top_rooms,
        "gesondert":           gesondert,
    }


# ── Kommentare ────────────────────────────────────────────────────────────────

def get_comments(entry_id: int) -> list[dict]:
    with _get_conn() as conn:
        rows = conn.execute(
            "SELECT id, timestamp, text FROM comments WHERE entry_id = ? ORDER BY timestamp",
            (entry_id,)
        ).fetchall()
    return [{"id": r["id"],
             "time": datetime.fromtimestamp(r["timestamp"]).strftime("%H:%M"),
             "text": r["text"]} for r in rows]


def add_comment(entry_id: int, text: str) -> int | None:
    """None, wenn entry_id nicht (mehr) existiert. Seit PRAGMA foreign_keys=ON
    (siehe _get_conn, fuer delete_entry's Kaskade noetig) schlaegt das
    INSERT dafuer jetzt mit IntegrityError fehl statt frueher eine
    verwaiste Kommentar-Zeile anzulegen -- kann z.B. passieren, wenn ein
    Browser-Tab noch einen Eintrag zeigt, der inzwischen zerlegt/geloescht
    wurde (2026-08-18 Review-Fund)."""
    ts = time.time()
    try:
        with _get_conn() as conn:
            cur = conn.execute(
                "INSERT INTO comments (entry_id, timestamp, text) VALUES (?, ?, ?)",
                (entry_id, ts, text.strip())
            )
            return cur.lastrowid
    except sqlite3.IntegrityError:
        log.info("Kommentar verworfen: Eintrag #%d existiert nicht (mehr)", entry_id)
        return None


def get_entry(entry_id: int) -> dict | None:
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT id, timestamp, room, callsign, text, audio_file, duration_s, audio_clean, sprecher "
            "FROM transmissions WHERE id = ?", (entry_id,)
        ).fetchone()
    if not row:
        return None
    return {"id": row["id"], "timestamp": row["timestamp"], "room": row["room"],
            "callsign": row["callsign"], "text": row["text"],
            "audio_file": row["audio_file"], "duration_s": row["duration_s"],
            "audio_clean": row["audio_clean"] or "", "sprecher": row["sprecher"] or ""}


def count_entries_between(room: str, ts_start: float, ts_end: float) -> int:
    """Anzahl Eintraege in einem Raum mit Zeitstempel STRIKT zwischen
    ts_start und ts_end -- fuer's Zusammenkleben zweier Eintraege (nur
    erlaubt, wenn nichts dazwischen liegt, sonst wuerde das Zwischenstueck
    stillschweigend uebersprungen)."""
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM transmissions WHERE room = ? AND timestamp > ? AND timestamp < ?",
            (room, ts_start, ts_end)
        ).fetchone()
    return row[0]


def get_previous_entry(room: str, timestamp: float, exclude_id: int) -> dict | None:
    """Letzter Eintrag im Raum VOR timestamp (fuer das automatische Kleben)."""
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT id, timestamp, room, callsign, duration_s FROM transmissions "
            "WHERE room = ? AND timestamp < ? AND id != ? "
            "ORDER BY timestamp DESC LIMIT 1", (room, timestamp, exclude_id)
        ).fetchone()
    if not row:
        return None
    return {"id": row["id"], "timestamp": row["timestamp"], "room": row["room"],
            "callsign": row["callsign"], "duration_s": row["duration_s"]}


def get_entries_bis(room: str, timestamp: float, limit: int) -> list[dict]:
    """Eintraege im Raum bis einschliesslich timestamp, neueste zuerst."""
    with _get_conn() as conn:
        rows = conn.execute(
            "SELECT id, timestamp, callsign, duration_s, audio_file, sprecher FROM transmissions "
            "WHERE room = ? AND timestamp <= ? ORDER BY timestamp DESC LIMIT ?",
            (room, timestamp, limit)
        ).fetchall()
    return [dict(r) for r in rows]


def set_callsign_aus_kette(entry_id: int, callsign: str, sprecher: str) -> bool:
    """Nachgetragener Name; nur wenn der Eintrag noch keinen hat."""
    with _get_conn() as conn:
        cur = conn.execute(
            "UPDATE transmissions SET callsign = ?, sprecher = ? WHERE id = ? AND callsign = ''",
            (callsign, sprecher, entry_id)
        )
        return cur.rowcount > 0


def update_callsign(entry_id: int, callsign: str) -> bool:
    with _get_conn() as conn:
        cur = conn.execute(
            "UPDATE transmissions SET callsign = ? WHERE id = ?",
            (callsign.strip(), entry_id)
        )
        return cur.rowcount > 0


def _kontroll_urteil_merken(conn, entry_id: int, haupt: str, k: dict, getauscht: bool,
                            dauer: float | None) -> str:
    """Zaehler fuers Auswerten des Kontroll-Laufs (16.11.): welcher der beiden
    Whisper-Laeufe hat gestimmt? Gemerkt wird, was der Admin am Ende als Haupttext
    stehen laesst (Tausch) oder ausdruecklich bestaetigt. Je Eintrag zaehlt das letzte
    Urteil. lauf: 'lauf1' = unveraenderter erster Lauf, 'lauf2' = Kontroll-Lauf."""
    conn.execute("""CREATE TABLE IF NOT EXISTS kontroll_urteil (
        entry_id INTEGER PRIMARY KEY, ts REAL, richtig TEXT,
        lp_lauf1 REAL, lp_lauf2 REAL, text_lauf1 TEXT, text_lauf2 TEXT, dauer_s REAL)""")
    lp_haupt, lp_alt = k.get("lp"), k.get("lp_k")
    if getauscht:      # Haupttext ist der Kontroll-Lauf
        richtig, t1, t2, l1, l2 = "lauf2", k.get("text", ""), haupt, lp_alt, lp_haupt
    else:
        richtig, t1, t2, l1, l2 = "lauf1", haupt, k.get("text", ""), lp_haupt, lp_alt
    conn.execute("INSERT OR REPLACE INTO kontroll_urteil VALUES (?,?,?,?,?,?,?,?)",
                 (entry_id, time.time(), richtig, l1, l2, t1, t2, dauer))
    return richtig


def swap_kontrolle(entry_id: int) -> str | None:
    """Tauscht Haupttext und Kontroll-Text eines Eintrags (beide logprobs
    wandern mit), so dass ein zweiter Tausch alles wiederherstellt. Gibt den
    neuen Haupttext zurueck, None wenn Eintrag oder Kontroll-Text fehlt.
    Das Ergebnis des Tauschs wird als Urteil gezaehlt (siehe oben)."""
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT text, kontrolle, duration_s FROM transmissions WHERE id = ?", (entry_id,)
        ).fetchone()
        if not row or not row["kontrolle"]:
            return None
        try:
            k = json.loads(row["kontrolle"])
        except ValueError:
            return None
        if not isinstance(k, dict) or not k.get("text"):
            return None
        neu = {"text": row["text"], "lp": k.get("lp_k"), "lp_k": k.get("lp"),
               "getauscht": not k.get("getauscht", False)}
        # neuer Haupttext = k["text"]; neu["text"] ist der alte Haupttext
        neu["urteil"] = _kontroll_urteil_merken(
            conn, entry_id, k["text"], neu, neu["getauscht"], row["duration_s"])
        conn.execute(
            "UPDATE transmissions SET text = ?, kontrolle = ? WHERE id = ?",
            (k["text"], json.dumps(neu, ensure_ascii=False), entry_id)
        )
        return k["text"]


def bestaetige_kontrolle(entry_id: int) -> bool:
    """Admin sagt: der jetzige Haupttext stimmt (kein Tausch). Zaehlt als Urteil."""
    with _get_conn() as conn:
        row = conn.execute(
            "SELECT text, kontrolle, duration_s FROM transmissions WHERE id = ?", (entry_id,)
        ).fetchone()
        if not row or not row["kontrolle"]:
            return False
        try:
            k = json.loads(row["kontrolle"])
        except ValueError:
            return False
        if not isinstance(k, dict) or not k.get("text"):
            return False
        k["urteil"] = _kontroll_urteil_merken(
            conn, entry_id, row["text"], k, bool(k.get("getauscht", False)), row["duration_s"])
        conn.execute("UPDATE transmissions SET kontrolle = ? WHERE id = ?",
                     (json.dumps(k, ensure_ascii=False), entry_id))
        return True


def delete_entry(entry_id: int) -> bool:
    """Loescht einen Archiv-Eintrag inkl. Audio-Datei (z.B. nach dem
    Zerlegen einer Mehr-Sprecher-Aufnahme in mehrere neue Eintraege)."""
    entry = get_entry(entry_id)
    if not entry:
        return False
    with _get_conn() as conn:
        conn.execute("DELETE FROM transmissions WHERE id = ?", (entry_id,))
    if entry.get("audio_file"):
        try:
            (AUDIO_DIR / entry["audio_file"]).unlink(missing_ok=True)
            # iOS-Cache (frn_tx_server._m4a_pfad) mit -- der Dateiname wird
            # wiederverwendet, sonst spielte ein neuer Eintrag den alten Ton
            (AUDIO_DIR.parent / "audio-m4a" / (Path(entry["audio_file"]).stem + ".m4a")).unlink(missing_ok=True)
            if entry.get("audio_clean"):
                (AUDIO_DIR / entry["audio_clean"]).unlink(missing_ok=True)
                (AUDIO_DIR.parent / "audio-m4a" / (Path(entry["audio_clean"]).stem + ".m4a")).unlink(missing_ok=True)
        except OSError as e:
            log.warning("Audio-Datei nicht geloescht (%s): %s", entry["audio_file"], e)
    return True
