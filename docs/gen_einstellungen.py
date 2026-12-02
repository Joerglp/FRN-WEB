#!/usr/bin/env python3
"""Erzeugt docs/EINSTELLUNGEN.md aus dem Code (nicht von Hand pflegen).

Quellen: _BOT_DEFAULTS / _GRENZEN / _AUTO_REPLY_DEFAULTS / _SPIEL_DEFAULTS in
frn_tx_server.py (per ast, ohne den Server zu importieren), die Admin-Seite
tx_page.html (Feld -> Reiter), config.json (nur Schluessel und "abweichend",
nie Geheimnisse) und config.ini.   Aufruf:  python3 docs/gen_einstellungen.py
"""
import ast, json, re, sys, configparser, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = (ROOT / "frn_tx_server.py").read_text(encoding="utf-8")
LINES = SRC.splitlines()
HTML = (ROOT / "tx_page.html").read_text(encoding="utf-8")
HLINES = HTML.splitlines()
GEHEIM = re.compile(r"(token|password|passwort|pass$|api_key|secret|_key)", re.I)

def dict_aus_klasse(name):
    """(dict, {key: kommentar}) fuer die Klassen-Konstante `name`."""
    tree = ast.parse(SRC)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == name for t in node.targets):
            d = ast.literal_eval(node.value)
            kom = {}
            for k, v in zip(node.value.keys, node.value.values):
                zeile = k.lineno - 1
                c = []
                i = zeile - 1
                while i >= 0 and LINES[i].strip().startswith("#"):
                    c.insert(0, LINES[i].strip().lstrip("# ").strip()); i -= 1
                m = re.search(r"#\s*(.+)$", LINES[zeile]) if "#" in LINES[zeile] else None
                if m: c.append(m.group(1).strip())
                kom[k.value] = " ".join(c)
            return d, kom
    raise SystemExit(f"{name} nicht gefunden")

# --- Admin-Seite: Feld-ID -> Reiter -------------------------------------
reiter_name = {}
gruppe_von = {}
m = re.search(r"const ADMIN_GROUPS = \[(.*?)\n\];", HTML, re.S)
for g in re.finditer(r'label:\s*"([^"]+)",\s*tabs:\s*\[(.*?)\]\},?\n', m.group(1), re.S):
    for t in re.finditer(r'\["(\w+)",\s*"([^"]+)"\]', g.group(2)):
        reiter_name[t.group(1)] = t.group(2); gruppe_von[t.group(1)] = g.group(1)
tab_start = [(i, mm.group(1)) for i, l in enumerate(HLINES)
             if (mm := re.search(r'id="admin-tab-(\w+)" class="admin-tab-content"', l))]
def reiter_zu_zeile(i):
    r = None
    for z, n in tab_start:
        if z <= i: r = n
    return r
id_zeile = {}
for i, l in enumerate(HLINES):
    for mm in re.finditer(r'\bid="([\w-]+)"', l):
        id_zeile.setdefault(mm.group(1), i)
def label_zu_id(i):
    for j in range(i, max(i - 4, -1), -1):
        mm = re.search(r"<label[^>]*>(.*?)(?:<|$)", HLINES[j])
        if mm and mm.group(1).strip():
            return re.sub(r"\s+", " ", mm.group(1)).strip(" :")
    return ""
key_zu_id = {}
for mm in re.finditer(r'(\w+):\s*(?:\(?parseFloat\(\s*)?(?:\(?\s*)?(?:document\.getElementById\(|numOderStandard\()\s*"([\w-]+)"', HTML):
    key_zu_id.setdefault(mm.group(1), mm.group(2))
def admin_ort(key):
    fid = key_zu_id.get(key)
    if not fid or fid not in id_zeile: return ""
    z = id_zeile[fid]; r = reiter_zu_zeile(z)
    lab = label_zu_id(z)
    return f"{gruppe_von.get(r,'?')} › {reiter_name.get(r,r)}" + (f" › „{lab}“" if lab else "")

# --- Daten ---------------------------------------------------------------
BOT, BOT_K = dict_aus_klasse("_BOT_DEFAULTS")
AR, AR_K = dict_aus_klasse("_AUTO_REPLY_DEFAULTS")
SP, SP_K = dict_aus_klasse("_SPIEL_DEFAULTS")
GR, _ = dict_aus_klasse("_GRENZEN")
cfg = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))
voice = cfg.get("voice", {})

def kurz(v, n=60):
    if isinstance(v, str): v = v.replace("\n", " ")
    s = json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else v
    return (s[:n] + "…") if len(s) > n else s
def md(s): return str(s).replace("|", "\\|").replace("\n", " ")
PRIVAT = re.compile(r"(url|host|broker|user|e?mail|callsign|rufzeichen|server$)", re.I)
def zeigen(key, v, aus_config=False):
    if GEHEIM.search(key) and v: return "(geheim)"
    if aus_config and PRIVAT.search(key) and v: return "(gesetzt)"   # Repo ist oeffentlich
    return kurz(v)

def tabelle(titel, defaults, kom, bereich, aktuell, ohne=()):
    out = [f"### {titel}", "", "| Schlüssel | Standard | Grenzen | Admin-Ort | in config.json | Bedeutung |", "|---|---|---|---|---|---|"]
    for k, dv in defaults.items():
        if k in ohne: continue
        g = GR.get(bereich, {}).get(k)
        gt = f"{g[0]} … {g[1]}" if g else ""
        if k in aktuell:
            ab = "abweichend" if aktuell[k] != dv else "= Standard"
            if GEHEIM.search(k): ab = "gesetzt"
        else: ab = "—"
        out.append(f"| `{k}` | {md(zeigen(k, dv))} | {gt} | {md(admin_ort(k))} | {ab} | {md(kom.get(k,''))} |")
    return "\n".join(out) + "\n"

def schluessel_liste(titel, d, mit_admin=False):
    # Admin-Ort nur dort, wo der Schluesselname eindeutig ist (voice.bot);
    # gleiche Namen in anderen Abschnitten (remote_url) wuerden falsch zugeordnet.
    out = [f"### {titel}", "", "| Schlüssel | Typ / Wert |" + (" Admin-Ort |" if mit_admin else ""), "|---|---|" + ("---|" if mit_admin else "")]
    for k, v in d.items():
        if k.startswith("_"): continue
        if isinstance(v, dict): t = f"Gruppe, {len(v)} Einträge"
        elif isinstance(v, list): t = f"Liste, {len(v)} Einträge"
        else: t = md(zeigen(k, v, True))
        out.append(f"| `{k}` | {t} |" + (f" {md(admin_ort(k))} |" if mit_admin else ""))
    return "\n".join(out) + "\n"

kopf = f"""# Einstellungen – wo steht was, wo wird es geregelt

*Automatisch erzeugt mit `python3 docs/gen_einstellungen.py` (Stand {datetime.date.today():%d.%m.%Y}). Nicht von Hand ändern – Änderungen gehören in den Code bzw. die Admin-Seite, danach Skript neu laufen lassen.*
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

"""
teile = [kopf, "## 4. Tabellen\n",
    tabelle("`voice.bot` – KI-Funker (Robert, Susi erbt)", BOT, BOT_K, "bot", voice.get("bot", {})),
    tabelle("`voice.auto_reply` – Jörg-Automatik", AR, AR_K, "auto_reply", voice.get("auto_reply", {})),
    tabelle("`voice.spielwiese` – Robert & Susi unter sich", SP, SP_K, "spielwiese", voice.get("spielwiese", {}))]
bot_extra = {k: v for k, v in voice.get("bot", {}).items() if k not in BOT}
if bot_extra:
    teile.append(schluessel_liste("`voice.bot` – weitere Schlüssel (ohne Standard im Code, Lesestelle: `self.bot.get(...)`)", bot_extra))
teile.append("## 5. Übrige Bereiche von `config.json`\n")
for sek in ("tx_server", "frn", "icecast", "auth", "whisper", "ui", "crosslink"):
    if isinstance(cfg.get(sek), dict): teile.append(schluessel_liste(f"`{sek}`", cfg[sek]))
rest = {k: v for k, v in voice.items() if k not in ("bot", "auto_reply", "spielwiese")}
teile.append(schluessel_liste("`voice` (ohne bot / auto_reply / spielwiese)", rest))
ini = configparser.ConfigParser(interpolation=None); ini.read(ROOT / "config.ini", encoding="utf-8")
teile.append("## 6. `config.ini`\n")
for s in ini.sections():
    if s in ("streams", "clips"):
        teile.append(f"### `[{s}]`\n\n{len(ini[s])} Einträge (Format siehe Kommentar in der Datei).\n")
        continue
    z = ["| Schlüssel | Wert |", "|---|---|"]
    for k, v in ini[s].items():
        z.append(f"| `{k}` | {md(zeigen(k, v, True))} |")
    teile.append(f"### `[{s}]`\n\n" + "\n".join(z) + "\n")
(ROOT / "docs" / "EINSTELLUNGEN.md").write_text("\n".join(teile), encoding="utf-8")
print("geschrieben:", ROOT / "docs" / "EINSTELLUNGEN.md")
