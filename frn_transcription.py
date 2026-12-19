"""
FRN Transcription Pipeline
--------------------------
Puffert PCM-Audio einer TX-Session, speichert WAV, transkribiert via
Remote-Whisper-API (KI-Rechner) oder lokal als Fallback.
"""

import asyncio
import difflib
import json
import logging
import os
import re as _re
import tempfile
import time
import wave
import numpy as np
from datetime import datetime, timedelta
from pathlib import Path

# Wie beim TX-Server: im Docker-Image liegt die config unter /app/config/
# (FRN_CONFIG), sonst neben dem Programm.
_CFG_PFAD = Path(os.environ.get("FRN_CONFIG") or Path(__file__).parent / "config.json")

log = logging.getLogger(__name__)

# ── Remote Whisper API ────────────────────────────────────────────────────────
# URL wird zur Laufzeit aus config.json gelesen (whisper.remote_url).
# Leer lassen → lokales medium-Modell auf dem Pi als Fallback.

_whisper_lock = asyncio.Lock()

# Generische Whisper-Halluzinationen (leere/rauschende Audiodateien) -- bisher
# nur im lokalen CPU-Fallback gefiltert, obwohl die Remote-API (Produktion)
# genau denselben Effekten unterliegt (2026-08-11 live beobachtet: "Vielen
# Dank.", "Untertitelung des ZDF, 2020" auf reinem Rauschen).
# "Bis zum naechsten Mal." (+ Varianten) 2026-08-12 ergaenzt: erschien seit
# Tagen dutzende Male, oft zu unplausiblen Uhrzeiten (00:37, 04:07, 04:11) --
# betroffene Aufnahmen jeweils nur 2-4s, Peak exakt auf unserem
# Normalisierungsziel (Rauschen wurde hochverstaerkt, wie beim Eickel-Fall).
# Nur als EXAKTER Gesamttext gefiltert (siehe _is_generic_hallucination),
# nicht als Substring -- ein echtes "...bis zum naechsten Mal" am Ende eines
# laengeren echten Gespraechs bleibt daher unangetastet.
_HALLUCINATION_PHRASES = {
    "", ".", "..", "...", "…",
    "vielen dank.", "vielen dank", "danke.", "danke", "tschüss.", "auf wiedersehen.",
    "bis zum nächsten mal.", "bis zum nächsten mal",
    "bis zum nächsten mal, tschüss.", "bis zum nächsten mal, tschüss",
    "das war's für heute. bis zum nächsten mal. tschüss.",
    "das war's für heute. bis zum nächsten mal.",
    "das war's für heute. bis zum nächsten mal. auf wiedersehen.",
    "untertitel", "untertitelung", "untertitel:",
    "untertitel des zdf", "untertitel: zdf", "untertitel zdf",
    "untertitel von zdf", "untertitel im ersten",
    "untertitel der ard", "untertitel: ard",
    "untertitel ndr", "untertitel: ndr",
    "untertitel wdr", "untertitel: wdr",
    "untertitel mdr", "untertitel: mdr",
    "untertitel br", "untertitel: br",
    "untertitelung des zdf", "untertitelung der ard",
    "copyright", "www.", "alle rechte vorbehalten.",
    "♪", "♫", "musik", "[musik]", "[applaus]", "[gelächter]",
    "[stille]", "(stille)", "[no audio]",
}
_HALLUCINATION_SUBSTRINGS = (
    "untertitel", "zdf 20", "ndr 20", "ard 20", "wdr 20", "mdr 20", "br 20",
)


def _is_generic_hallucination(text: str) -> bool:
    t = text.strip().lower()
    if t in _HALLUCINATION_PHRASES:
        return True
    return any(sub in t for sub in _HALLUCINATION_SUBSTRINGS)


# Sprache wird an Whisper erzwungen (language=de), aber bei sehr unsicherem/
# verrauschtem Audio kann das Modell trotzdem englische Woerter/Saetze
# ausgeben -- der Sprach-Parameter steuert nur das Sprach-Token fuer die
# Dekodierung, verbietet aber nicht grundsaetzlich englische Tokens im
# Ergebnis (dokumentiertes Whisper-Verhalten, das Modell "faellt zurueck"
# auf sein staerkstes Trainingssignal). Live beobachtet 2026-08-19: mehrere
# Gotfried/Hans/Peter-Eintraege an einem Vormittag mit schlechtem Empfang
# (Robert beklagte selbst mehrfach "Funkmuell") kamen komplett auf Englisch
# zurueck, obwohl eindeutig deutsch gesprochen wurde -- z.B. "We are going
# through, which I don't want to press, that's running through." Ueberpruefung
# des GESAMTEN Archivs (11337 Eintraege, User-Nachfrage "manchmal englische
# Texte") zeigt: kein Einzelfall, 24 weitere, teils Monate alte Faelle im
# selben Muster, alle eindeutig Halluzination (z.B. "Could you love the
# lungs?", "Robert, in order of you having used the information, it began to
# rhyme."). Heuristik gegen den gesamten Bestand getestet: 0 Fehlalarme bei
# 24 Treffern. "was"/"im" bewusst NICHT in der englischen Liste, weil sie
# mit sehr haeufigen deutschen Woertern kollidieren (frueher Fehlalarme wie
# "Was alle hier schreiben, Jörg!" -> faelschlich als Englisch erkannt).
_EN_HALLUCINATION_WORDS = frozenset({
    "the", "and", "you", "have", "that", "this", "are", "were", "don't",
    "i'm", "its", "doesn't", "isn't", "didn't", "going", "would", "could",
    "should", "been", "your", "with", "for", "not", "just", "like",
    "get", "got", "want", "what", "house", "load", "press", "running",
    "through", "morning", "breakfast", "leave", "now", "which", "we've",
    "well",
})
_DE_MARKER_WORDS = frozenset({
    "ich", "und", "ist", "nicht", "das", "der", "die", "ein", "eine",
    "auf", "mit", "ja", "nein", "war", "habe", "hab", "auch", "wenn",
    "aber", "da", "noch", "schon", "doch", "dann", "wir", "du", "sie",
    "hat", "kann", "muss", "mal", "im", "was",
})


def _is_english_hallucination(text: str) -> bool:
    words = _re.sub(r"[^\w äöüß']", " ", text.lower()).split()
    if not words:
        return False
    en = sum(1 for w in words if w in _EN_HALLUCINATION_WORDS)
    de = sum(1 for w in words if w in _DE_MARKER_WORDS)
    return en >= 2 and en > de


# Echte, oft als kompletter Einzel-Spruch gesagte CB-Jargon-Woerter -- kommen
# im initial_prompt vor (damit Whisper sie erkennt), sind aber legitimer
# Inhalt und duerfen die Prompt-Echo-Erkennung unten NICHT ausloesen.
_CB_JARGON_ALLOWLIST = {
    "roger", "over", "qrv", "kanal", "frei", "basis", "mobile", "standort",
    "signalstärke", "rapport", "qrm", "guten", "morgen", "abend", "tschüss",
    "später", "ja", "nein", "hallo", "danke", "ciao", "tag",
}


def _is_prompt_echo(text: str, prompt: str) -> bool:
    """Erkennt kurze Ausgaben, die fast nur aus initial_prompt-eigenen Woertern
    bestehen -- typisches Whisper-Verhalten bei Rauschsperren-Rauschen: es
    halluziniert Bruchstuecke des Prompts zurueck statt echten Inhalt (live
    beobachtet 2026-08-11: initial_prompt enthaelt "Eickelborn"/"CB-Funk",
    Whisper macht aus purem Rauschen "Eickel"/"Eickel-Funk"). Nur bei sehr
    kurzen Ausgaben aktiv, damit echte kurze Durchsagen nicht faelschlich
    verworfen werden. Echte CB-Jargon-Einzelworte (Roger, Over, ...) sind
    per Allowlist ausgenommen, da die genau deswegen im Prompt stehen, weil
    sie oft als vollstaendiger, echter Spruch vorkommen.
    """
    words = [w.strip(".,!?…").lower() for w in _re.split(r"[\s-]+", text.strip())]
    words = [w for w in words if len(w) >= 3]
    if not words or len(words) > 2:
        return False
    prompt_tokens = [w.strip(".,!?…").lower() for w in _re.split(r"[\s-]+", prompt)]
    prompt_tokens = [w for w in prompt_tokens if len(w) >= 4]
    matched_distinctive = False
    for w in words:
        if w in _CB_JARGON_ALLOWLIST:
            continue
        if any(w in pt or pt in w for pt in prompt_tokens):
            matched_distinctive = True
        else:
            return False
    return matched_distinctive


_EN_FUNKTIONSWOERTER = {"the", "to", "be", "let's", "we'll", "have", "see", "an", "of", "and",
                        "you", "is", "it", "in", "that", "this", "with", "for", "are", "was"}


def _ist_wortsalat(text: str, prompt: str, hotwords: str) -> str:
    """Grund (str) oder "" -- fuer GERATENE Transkripte (confidence 0).

    Whisper macht aus Rauschen/Datenstoessen Wortsalat: Bruchstuecke aus
    initial_prompt und hotwords, Zufallswoerter, Englisch, Fremdschrift,
    Wiederholungen (03.12.2026: "Gängige Ausdrücke, Gingrich, Gingrich ...",
    "Let's be good.", "O.O.O.O ..."). Greift nur bei confidence 0; echte
    Saetze mit Fuellwoertern bleiben unberuehrt."""
    if not text.strip():
        return ""
    if any(ord(c) > 0x024F and c.isalpha() or c == "\ufffd" for c in text):
        return "fremdschrift"
    if _re.search(r"(?:\b\w\.){6,}", text):
        return "wiederholung"
    woerter = [w.strip(".,!?…;:\"'()-").lower() for w in _re.split(r"[\s]+", text.strip())]
    woerter = [w for w in woerter if w]
    if not woerter:
        return ""
    # Ein Wort mindestens viermal
    zaehl = {}
    for w in woerter:
        if len(w) >= 2:
            zaehl[w] = zaehl.get(w, 0) + 1
    if zaehl and max(zaehl.values()) >= 4:
        return "wiederholung"
    # Englisch statt Deutsch
    if sum(1 for w in woerter if w in _EN_FUNKTIONSWOERTER) >= 2 and not any(
            w in _DE_MARKER_WORDS for w in woerter):
        return "englisch"
    # Kurzer Zuruf mit Bot-Namen ("Morgen, Robert!") ist echte Sprache, auch
    # wenn der Name in den Hotwords steht (Fehlalarm 04.12.2026)
    if len(woerter) <= 4 and any(w in ("robert", "susi") for w in woerter):
        return ""
    # Prompt-/Hotword-Bruchstuecke
    pt = {t.strip(".,!?…;:").lower() for t in _re.split(r"[\s,]+", prompt + " " + hotwords)}
    pt = {t for t in pt if len(t) >= 3 and (t not in _CB_JARGON_ALLOWLIST or t == "rapport")}
    def trifft(w):
        return len(w) >= 3 and any(w == t or (len(w) >= 5 and len(t) >= 5 and t.startswith(w[:5])) for t in pt)
    treffer = sum(1 for w in woerter if trifft(w))
    de = sum(1 for w in woerter if w in _DE_MARKER_WORDS)
    if de >= 2 and de >= len(woerter) * 0.25:
        return ""      # sieht nach einem echten deutschen Satz aus
    if treffer >= 2 and treffer / len(woerter) >= 0.15:
        return "prompt_salat"
    if treffer >= 1 and len(woerter) <= 4 and not any(w in _DE_MARKER_WORDS for w in woerter):
        return "prompt_salat"
    return ""


def _get_whisper_remote_url() -> str:
    """Liest remote_url: zuerst Umgebungsvariable, dann config.json."""
    import os
    env_url = os.environ.get("WHISPER_REMOTE_URL", "").strip()
    if env_url:
        return env_url
    try:
        cfg_path = _CFG_PFAD
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        return cfg.get("whisper", {}).get("remote_url", "").strip()
    except Exception:
        return ""


def _get_whisper_initial_prompt() -> str:
    try:
        cfg_path = _CFG_PFAD
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        return cfg.get("whisper", {}).get("initial_prompt", "").strip()
    except Exception:
        return ""


def _get_whisper_hotwords() -> str:
    """Namen/Begriffe, die Whisper bevorzugt erkennen soll (faster-whisper).

    Die Rufnamen der Runde sind der haeufigste Erkennungsfehler; sie stehen
    weder im Standardwortschatz noch im initial_prompt.
    """
    try:
        cfg_path = _CFG_PFAD
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        return cfg.get("whisper", {}).get("hotwords", "").strip()
    except Exception:
        return ""


def _remove_repetitions(text: str) -> str:
    """Entfernt Whisper-typische Halluzinations-Wiederholungen wie 'ja, ja, ja'."""
    text = _re.sub(r'\b(\w+)(?:[,.]?\s+\1){2,}\b', r'\1', text, flags=_re.IGNORECASE)
    text = _re.sub(r'(.{3,}?)\s+\1(\s+\1)+', r'\1', text)
    return text.strip()


def _collapse_phrase_repeats(text: str, min_words: int = 2, max_words: int = 6) -> str:
    """Wie _remove_repetitions, aber fuer MEHRWORTIGE Phrasen statt nur
    Einzelwoerter -- User-Meldung 2026-09-09 ("da muss noch ein Fehlerteufel
    sein"): "Ja, mein Lugger, privata Liga, du weisst ja, privata Liga, du
    weisst ja, privata Liga, du weisst ja." blieb komplett unangetastet, weil
    _remove_repetitions() nur Wiederholungen EINES Wortes erkennt (die
    Backreference fasst nur \\w+) und _dedupe_cascade() erst auf Satzebene
    (Split an . ! ?) greift -- hier war aber alles EIN Satz (nur Kommas
    dazwischen), die Phrase also fuer beide bestehenden Filter unsichtbar.

    Verifiziert gegen den gesamten Archiv-Bestand (14367 Eintraege): 268
    Treffer, durchweg eindeutige Wiederholungsschleifen ("Was ist das denn
    jetzt?" 3x, "da, da, da, ..." 23x, "Gaengige Ausdruecke" 3x -- Letzteres
    ist sogar eine unserer eigenen bekannten Halluzinations-Phrasen, nur die
    3x-wiederholte Form wurde bisher nicht erkannt). Schwelle bewusst gleich
    konservativ wie bei _remove_repetitions (mind. 3x hintereinander, nicht
    schon bei 2x) -- ein einmaliges Wiederholen ("Kanal frei, Kanal frei")
    ist im CB-Funk-Jargon oft absichtliche Betonung, kein Halluzinations-
    Zeichen, und soll nicht verschwinden."""
    for n in range(max_words, min_words - 1, -1):
        pattern = r'\b((?:\S+\s+){' + str(n - 1) + r'}\S+?)(?:[,.]?\s+\1){2,}\b'
        text = _re.sub(pattern, r'\1', text, flags=_re.IGNORECASE)
    return text


# Wortlose "Deko-Schleife": ein kurzes Zeichen-Muster wird OHNE Leerzeichen/
# Satzzeichen dutzende Male hintereinander wiederholt und bildet dabei ein
# einziges, absurd langes "Wort" (live beobachtet 2026-08-18, 06:37:53, 4.3s
# Aufnahme: "Ach, die Hotschleitleitleitleitleit..." -- "leit" > 100x in
# Folge). _remove_repetitions greift hier nicht, weil es durch Leerzeichen
# getrennte GANZE Wortwiederholungen erwartet (z.B. "ja, ja, ja"); dafuer ist
# es zustaendig, nicht dieser Filter -- deshalb hier bewusst nur Treffer OHNE
# Leerzeichen im Wiederholungslauf (Woerter mit Komma+Leerzeichen dazwischen
# sollen weiterhin _remove_repetitions ueberlassen bleiben, das dabei den
# Rest des Satzes NACH der Wiederholung erhaelt -- dieser Filter hier
# schneidet ab dem Fundort einfach alles Weitere ab). _dedupe_cascade
# arbeitet ausserdem auf Satzebene (Split an . ! ?), hier gibt es aber gar
# keine Satzzeichen, das Muster steckt IN einem Token.
_CHAR_REPEAT_RE = _re.compile(r'(\S{2,8}?)\1{4,}')


def _strip_char_repeat_garbage(text: str) -> str:
    """Entfernt Zeichen-Wiederholungsschleifen aus dem Text. Macht die
    Wiederholung insgesamt den Grossteil des Textes aus, gilt die ganze
    Aussage als Halluzination (analog zur >50%-Regel in _dedupe_cascade).
    Sonst wird NUR der/die Wiederholungs-Lauf(e) entfernt und der Rest
    (davor UND danach) zusammengefuegt erhalten -- ein simples "alles ab
    Fundstelle abschneiden" waere falsch, wenn die Schleife nicht am Ende
    sitzt: bei "leitleitleit..., guten Morgen hier ist DL1ABC mit einem
    laengeren Wetterbericht" wuerde das faelschlich den ganzen echten Rest
    nach der Schleife mit wegwerfen (2026-08-18 Review-Fund)."""
    matches = list(_CHAR_REPEAT_RE.finditer(text))
    if not matches:
        return text
    garbage_len = sum(len(m.group(0)) for m in matches)
    if garbage_len > 0.4 * len(text):
        log.info("Transkript als Zeichen-Wiederholungsschleife verworfen: %.60s...", text)
        return ""
    cleaned = _CHAR_REPEAT_RE.sub(" ", text)
    cleaned = _re.sub(r"\s+", " ", cleaned).strip()
    log.info("Zeichen-Wiederholungsschleife(n) entfernt: %.60s -> %.60s", text, cleaned)
    return cleaned


_CASCADE_SIM = 0.62   # ab dieser SequenceMatcher-Aehnlichkeit gilt ein Satz
                      # als Wiederholung eines frueheren (nicht 1.0, weil
                      # Whisper beim "Kreisen" den Satz meist leicht variiert
                      # statt ihn exakt zu wiederholen)


def _dedupe_cascade(text: str) -> str:
    """Erkennt Whisper-Wiederhol-Kaskaden auf Satzebene -- im Unterschied zu
    _remove_repetitions (nur EXAKTE Wort-/Phrasenwiederholung wie 'ja, ja,
    ja') geht es hier um ganze Saetze, die sich leicht VARIIERT wiederholen
    (beobachtet 2026-08-13 bei langen, unklaren Aufnahmen: z.B. "polierst du
    den gerade die Augen da?" taucht mit anderem Drumherum ein zweites Mal
    auf -- das Modell "kreist" um dieselbe Aussage statt neuen Inhalt zu
    erkennen). Verfahren angelehnt an RadioTranscriber
    (github.com/Nite01007/RadioTranscriber):
      - Kaskade ueber die GANZE Aussage (>50% der Saetze sind Duplikate)
        -> komplett verwerfen, vermutlich ohnehin kaum echter Inhalt.
      - Kaskade am ENDE (durchgehende Duplikat-Serie bis zum Schluss)
        -> abschneiden, den Anfang (meist der eigentliche Inhalt) behalten.
      - Kaskade am ANFANG (Modell wiederholt sich zu Beginn, findet danach
        aber zu echtem/neuem Inhalt) -> Kopf verwerfen, Rest behalten,
        statt die ganze Aussage wegzuwerfen.
      - Vereinzelte Duplikate dazwischen -> nur die einzelnen Saetze raus,
        erstes Vorkommen bleibt.
    """
    parts = [p.strip() for p in _re.split(r'(?<=[.!?])\s+', text.strip()) if p.strip()]
    if len(parts) < 3:
        return text   # zu kurz fuer eine sinnvolle Kaskaden-Analyse

    def sim(a, b):
        return difflib.SequenceMatcher(None, a.lower(), b.lower(), autojunk=False).ratio()

    def dup_flags(seq):
        flags = [False] * len(seq)
        for i in range(1, len(seq)):
            for j in range(i):
                if not flags[j] and sim(seq[i], seq[j]) > _CASCADE_SIM:
                    flags[i] = True
                    break
        return flags

    flags = dup_flags(parts)
    if sum(flags) / len(parts) > 0.5:
        return ""

    # Kaskade am Ende: durchgehende Duplikat-Serie bis zum Schluss (min. 2)
    tail = len(parts)
    while tail > 0 and flags[tail - 1]:
        tail -= 1
    if len(parts) - tail >= 2:
        parts, flags = parts[:tail], flags[:tail]

    # Kaskade am Anfang: die ersten Saetze wiederholen sich untereinander,
    # danach kommt (nicht mehr komplett doppelter) Inhalt.
    if len(parts) >= 3 and flags[1] and not all(flags):
        head_end = 1
        while head_end < len(parts) and flags[head_end]:
            head_end += 1
        if head_end < len(parts):
            parts, flags = parts[head_end:], flags[head_end:]

    # Verstreute Einzel-Duplikate: raus, erstes Vorkommen bleibt.
    return " ".join(p for p, d in zip(parts, flags) if not d).strip()


def _transcribe_remote(wav_path: str, url: str, language: str,
                       messwerte: dict | None = None) -> str:
    """Schickt WAV per multipart/form-data an den Remote-Whisper-Server."""
    import urllib.request
    boundary = "----FRNWhisperBoundary"
    with open(wav_path, "rb") as f:
        wav_data = f.read()
    # Neben Datei und Sprache gehen initial_prompt und hotwords mit, sobald
    # sie konfiguriert sind. Der aktuelle Dienst auf der GPU-Box (Flask, nur
    # /transcribe und /health) wertet sie noch nicht aus und ignoriert
    # unbekannte Formularfelder stillschweigend -- schaden also nicht und
    # wirken in dem Moment, in dem der Dienst sie annimmt (2026-09-17).
    felder = [("language", language)]
    _prompt = _get_whisper_initial_prompt()
    if _prompt:
        felder.append(("initial_prompt", _prompt))
    _hot = _get_whisper_hotwords()
    if _hot:
        felder.append(("hotwords", _hot))
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="audio.wav"\r\n'
        f"Content-Type: audio/wav\r\n\r\n"
    ).encode() + wav_data
    for name, wert in felder:
        body += (
            f"\r\n--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{wert}"
        ).encode()
    body += f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        url, data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    # War 60s -- zu kurz fuer ungewoehnlich lange Aufnahmen (bis zu
    # MAX_DURATION=300s in frn_stream.py), die auf der GPU auch mal 190s+
    # brauchen. Client gab dann vorzeitig auf, obwohl der (single-threaded)
    # Whisper-Server im Hintergrund trotzdem weiterrechnete -- 3 sinnlose
    # Fehlversuche a 60s+30s Wartezeit spaeter blockierte das die ganze
    # Warteschlange. Jetzt knapp unter dem aeusseren 300s-Timeout in
    # process_wav (asyncio.wait_for), damit lange Clips eine faire Chance
    # bekommen statt garantiert zu scheitern.
    with urllib.request.urlopen(req, timeout=280) as resp:
        result = json.loads(resp.read())
    if messwerte is not None:
        for schluessel in ("avg_logprob", "no_speech_prob", "model",
                           "verworfen_text", "verworfen_grund"):
            if result.get(schluessel) is not None:
                messwerte[schluessel] = result[schluessel]
    text = _strip_char_repeat_garbage(result.get("text", "").strip())
    text = _remove_repetitions(text)
    text = _collapse_phrase_repeats(text)
    deduped = _dedupe_cascade(text)
    if deduped != text:
        log.info("Remote-Transkript Kaskade bereinigt: %.80s -> %.80s", text, deduped)
        text = deduped
    log.debug("Remote-Transkript (%.1fs): %s", result.get("duration_s", 0), text[:80])
    # Was die Filter hier aussortieren, wird gemeldet statt verschwiegen --
    # der Aufrufer archiviert die Durchsage dann als unbrauchbar markiert,
    # statt sie ganz zu verlieren (2026-09-17, User-Wunsch).
    def _verwerfen(grund: str) -> str:
        if messwerte is not None and text:
            messwerte["verworfen_text"] = text[:500]
            messwerte["verworfen_grund"] = grund
        return ""

    if _is_generic_hallucination(text):
        log.info("Remote-Transkript als generische Halluzination verworfen: %.80s", text)
        return _verwerfen("halluzination")
    prompt = _get_whisper_initial_prompt()
    if prompt and _is_prompt_echo(text, prompt):
        log.info("Remote-Transkript als Prompt-Echo verworfen (Rauschsperre?): %.80s", text)
        return _verwerfen("prompt_echo")
    if language.startswith("de") and _is_english_hallucination(text):
        log.info("Remote-Transkript als Englisch-Halluzination verworfen (Sprache war %s): %.80s", language, text)
        return _verwerfen("englisch")
    return text


_local_model = None

def _transcribe_local(wav_path: str, model_size: str, language: str) -> str:
    """Lokales faster-whisper (CPU, medium) als Fallback."""
    try:
        from scipy.signal import resample_poly
        from faster_whisper import WhisperModel
    except ImportError:
        log.error("faster-whisper nicht installiert und kein remote_url konfiguriert — "
                  "bitte WITH_WHISPER=true beim Docker-Build oder remote_url in config.json setzen")
        return ""

    global _local_model
    if _local_model is None:
        log.info("Lade lokales Fallback-Modell '%s' ...", model_size)
        _local_model = WhisperModel(model_size, device="cpu", compute_type="int8")

    with wave.open(wav_path, "rb") as wf:
        src_rate = wf.getframerate()
        pcm = np.frombuffer(wf.readframes(wf.getnframes()), dtype=np.int16)
    audio = pcm.astype(np.float32) / 32768.0
    if src_rate != 16000:
        audio = resample_poly(audio, 16000, src_rate)
    rms = np.sqrt(np.mean(audio ** 2))
    if rms > 0:
        audio = audio * min(0.1 / rms, 10.0)
        peak = np.max(np.abs(audio))
        if peak > 1.0:
            audio = audio / peak

    HALLUCINATIONS = {
        "", ".", "..", "...", "…",
        "vielen dank.", "danke.", "tschüss.", "auf wiedersehen.",
        "untertitel", "untertitelung", "untertitel:",
        "untertitel des zdf", "untertitel: zdf", "untertitel zdf",
        "untertitel von zdf", "untertitel im ersten",
        "untertitel der ard", "untertitel: ard",
        "untertitel ndr", "untertitel: ndr",
        "untertitel wdr", "untertitel: wdr",
        "untertitel mdr", "untertitel: mdr",
        "untertitel br", "untertitel: br",
        "untertitelung des zdf", "untertitelung der ard",
        "copyright", "www.", "alle rechte vorbehalten.",
        "♪", "♫", "musik", "[musik]", "[applaus]", "[gelächter]",
        "[stille]", "(stille)", "[no audio]",
    }
    # Prompt und Rufnamen auch lokal mitgeben -- der Remote-Weg schickt sie
    # ebenfalls mit (dort wertet der Dienst sie derzeit noch nicht aus).
    _extra = {}
    if _get_whisper_initial_prompt():
        _extra["initial_prompt"] = _get_whisper_initial_prompt()
    if _get_whisper_hotwords():
        _extra["hotwords"] = _get_whisper_hotwords()
    try:
        segments, _ = _local_model.transcribe(
            audio, language=language, beam_size=5,
            condition_on_previous_text=False,
            vad_filter=True,
            vad_parameters={"min_silence_duration_ms": 500, "speech_pad_ms": 200},
            no_speech_threshold=0.8,
            **_extra,
        )
    except TypeError:   # aeltere faster-whisper-Version ohne hotwords
        _extra.pop("hotwords", None)
        segments, _ = _local_model.transcribe(
            audio, language=language, beam_size=5,
            condition_on_previous_text=False,
            vad_filter=True,
            vad_parameters={"min_silence_duration_ms": 500, "speech_pad_ms": 200},
            no_speech_threshold=0.8,
            **_extra,
        )
    HALLUCINATION_SUBSTRINGS = (
        "untertitel", "untertitelung", "zdf 20", "ndr 20", "ard 20",
        "wdr 20", "mdr 20", "br 20",
    )

    def _is_hallucination(text: str) -> bool:
        t = text.lower()
        if t in HALLUCINATIONS:
            return True
        return any(sub in t for sub in HALLUCINATION_SUBSTRINGS)

    parts = [s.text.strip() for s in segments
             if getattr(s, "no_speech_prob", 0.0) <= 0.8
             and not _is_hallucination(s.text.strip())]
    text = _collapse_phrase_repeats(_remove_repetitions(_strip_char_repeat_garbage(" ".join(parts).strip())))
    text = _dedupe_cascade(text)
    if language.startswith("de") and _is_english_hallucination(text):
        log.info("Lokales Transkript als Englisch-Halluzination verworfen (Sprache war %s): %.80s", language, text)
        return ""
    return text


# Grenzen fuer Whispers eigenes Sicherheitsmass avg_logprob, kalibriert an
# large-v3 mit dem 8-kHz-Funkmaterial (Stichprobe 30 Aufnahmen, 2026-09-17):
# klar verstaendliche Sprueche lagen bei -0.20 bis -0.45, erkennbarer Murks
# ("In der Sued-Sued-Bus-Bus-Bus", "One, two, three, go") bei -0.64 bis -0.74.
# Dazwischen ist das Mass allein nicht eindeutig -- nur dort lohnt der teure
# Kontroll-Lauf mit veraendertem Tempo. Ausserhalb des Bandes wird er
# gespart, das ist gut die Haelfte aller Aufnahmen.
LOGPROB_SICHER   = -0.40    # darueber: verstanden, kein zweiter Lauf
LOGPROB_GERATEN  = -0.90    # darunter: geraten, kein zweiter Lauf noetig


async def _tempo_variante(wav_path: str, tempo: float = 1.03) -> str | None:
    """Rendert eine minimal schneller abgespielte Kopie fuer den Kontroll-Lauf.

    Ein zweiter Lauf mit *derselben* Datei ist wertlos: der Whisper-Dienst
    antwortet auf 8-kHz-Material deterministisch -- dreimal dieselbe Datei
    ergab dreimal exakt denselben (teils komplett geratenen) Text, also immer
    100 % "Uebereinstimmung". Erst eine leichte Stoerung deckt auf, ob das
    Modell wirklich etwas gehoert hat: 3 % Tempo aendert die Mel-Frames genug,
    dass unsichere Dekodierungen kippen, verstaendliche Sprache aber stabil
    bleibt (Stichprobe 30 Clips: Median 93 %, die drei Ausreisser unter 35 %
    waren durchweg Halluzinationen). Eine Pegelaenderung reicht nicht --
    Whisper normalisiert intern ohnehin.
    """
    out = os.path.join(tempfile.gettempdir(),
                       f"frn-konf-{os.getpid()}-{int(time.time()*1000)}.wav")
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-loglevel", "error", "-i", wav_path,
            "-af", f"atempo={tempo}", "-ar", "8000", "-ac", "1", out,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(proc.communicate(), timeout=30.0)
        if proc.returncode != 0 or not os.path.exists(out):
            log.debug("Kontroll-Variante fehlgeschlagen: %s", err[:200] if err else "?")
            _unlink(out)
            return None
        return out
    except Exception as e:
        log.debug("Kontroll-Variante fehlgeschlagen: %r", e)
        _unlink(out)
        return None


def _gerufen(fn, text: str, room: str) -> bool:
    """Ruft den Hook ist_angesprochen -- mit Raum, falls er ihn kennt (seit
    2026-09-25: Anschlussfenster), sonst wie frueher nur mit dem Text."""
    try:
        return bool(fn(text, room))
    except TypeError:
        return bool(fn(text))


def _unlink(path: str | None) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except OSError:
        pass


def _mark_archived(wav_path: str) -> None:
    """Benennt die zugehoerige .meta.done zu .meta.archived um -- Marker fuer
    "fertig verarbeitet UND archiviert". Nur so kann _recover_lost_meta
    einen echt abgebrochenen Lauf von einem spaeter im Archiv zerlegten/
    zusammengeklebten/geloeschten Eintrag unterscheiden (siehe dort)."""
    try:
        done_path = Path(wav_path).with_suffix(".meta.done")
        if done_path.exists():
            done_path.rename(Path(wav_path).with_suffix(".meta.archived"))
    except Exception as e:
        log.debug("_mark_archived fehlgeschlagen (%s): %s", wav_path, e)


def _mark_discarded(wav_path: str) -> None:
    """Benennt die zugehoerige .meta.done zu .meta.discarded um -- Marker fuer
    "vollstaendig verarbeitet, aber bewusst nicht archiviert" (reines Rauschen/
    Halluzination), damit _recover_lost_meta das beim naechsten Neustart nicht
    faelschlich als verlorenen Lauf erneut durch Whisper jagt (siehe dort)."""
    try:
        done_path = Path(wav_path).with_suffix(".meta.done")
        if done_path.exists():
            done_path.rename(Path(wav_path).with_suffix(".meta.discarded"))
    except Exception as e:
        log.debug("_mark_discarded fehlgeschlagen (%s): %s", wav_path, e)


# ── Ausweich-Transkription (03.11.): Mistral Voxtral ──────────────────────
# Ist der Whisper-Dienst der Box nicht erreichbar oder schlaegt er fehl,
# transkribiert Voxtral -- statt die Warteschlange anzuhalten. Im Test
# (10 Clips) bei klarer Sprache gleich gut, bei kurzen/verrauschten
# Spruechen schwaecher (leer, Englisch/Russisch) -- daher nur Ausweich.
# config: whisper.ausweich = "mistral", whisper.ausweich_modell,
# Schluessel aus voice.bot.mistral_api_key.
AUSWEICH_LETZT: tuple | None = None   # (Zeit, Grund, Sekunden, Text vorhanden)


def _ausweich_cfg() -> dict | None:
    try:
        cfg = json.loads((_CFG_PFAD).read_text(encoding="utf-8"))
    except Exception:
        return None
    w = cfg.get("whisper", {})
    key = (cfg.get("voice", {}).get("bot", {}).get("mistral_api_key") or "").strip()
    if (w.get("ausweich") or "").strip().lower() != "mistral" or not key:
        return None
    return {"key": key, "modell": (w.get("ausweich_modell") or "voxtral-mini-transcribe-3").strip()}


def _transcribe_mistral(wav_path: str, language: str, key: str, modell: str) -> str:
    """Voxtral-Transkription (blockierend, fuer run_in_executor)."""
    import requests
    with open(wav_path, "rb") as f:
        r = requests.post("https://api.mistral.ai/v1/audio/transcriptions",
                          headers={"Authorization": f"Bearer {key}"},
                          files={"file": (Path(wav_path).name, f, "audio/wav")},
                          data={"model": modell, "language": language or "de"},
                          timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"Mistral HTTP {r.status_code}: {r.text[:120]}")
    text = (r.json().get("text") or "").strip()
    # Voxtral springt bei Rauschen trotz language=de in andere Sprachen
    # ("Спасибо.", "Oh, are you there?") -- das ist nichts Gehoertes.
    if text and (_re.search(r"[^\x00-\u024f\u2010-\u203a\u20ac\s]", text)
                 or _is_english_hallucination(text) or _is_generic_hallucination(text)):
        log.info("Ausweich-Transkription verworfen (fremde Sprache/Floskel): %.60s", text)
        return ""
    return _remove_repetitions(text)


async def _ausweich_versuch(wav_path: str, language: str, room: str, ts: float,
                            grund: str, dbg=None) -> str | None:
    """Transkript per Ausweich, None wenn keiner eingerichtet ist oder er versagt."""
    global AUSWEICH_LETZT
    aw = _ausweich_cfg()
    if not aw:
        return None
    _t0 = time.time()
    try:
        loop = asyncio.get_running_loop()
        text = await asyncio.wait_for(loop.run_in_executor(
            None, _transcribe_mistral, wav_path, language, aw["key"], aw["modell"]), timeout=70)
    except Exception as e:
        log.warning("[%s] Ausweich-Transkription fehlgeschlagen: %s", room, e)
        AUSWEICH_LETZT = (time.time(), grund, round(time.time() - _t0, 1), False)
        return None
    dt = time.time() - _t0
    AUSWEICH_LETZT = (time.time(), grund, round(dt, 1), bool(text))
    log.warning("[%s] %s -- Ausweich %s: %.1fs", room, grund, aw["modell"], dt)
    if dbg:
        dbg(room, ts, "Whisper", "warn", dt, f"{grund} -- Ausweich {aw['modell']}: {text[:160]}")
    return text


def _is_remote_available(url: str) -> bool:
    """Prüft ob der Remote-Whisper-Server erreichbar ist (Health-Check)."""
    import urllib.request as _ur
    health = url.rsplit("/", 1)[0] + "/health"
    try:
        _ur.urlopen(_ur.Request(health), timeout=5)
        return True
    except Exception:
        return False


def _transcribe_sync(wav_path: str, model_size: str, language: str,
                     messwerte: dict | None = None) -> str:
    """Remote-API wenn konfiguriert, sonst lokales Modell."""
    remote_url = _get_whisper_remote_url()
    if remote_url:
        return _transcribe_remote(wav_path, remote_url, language, messwerte)
    return _transcribe_local(wav_path, model_size, language)


# Typische Whisper-Hoerfehler fuer den Bot-Namen (22.11.2026: Peter sagte
# "Robert", Whisper schrieb "Rupert", Robert reagierte beleidigt). Es gibt im
# Funkkanal kein Rupert/Ruprecht, die Korrektur ist daher unkritisch.
_NAME_FIX_RE = _re.compile(r"\b(?:Rupert|Ruppert|Ruprecht|Rupprecht|Rubert|Rudbert)\b")


def _name_fix(text: str) -> str:
    return _NAME_FIX_RE.sub("Robert", text) if text else text


async def transcribe_wav(wav_path: str, model_size: str = "medium",
                         language: str = "de",
                         messwerte: dict | None = None) -> str:
    """Whisper-Lauf plus Namenskorrektur (Rupert -> Robert)."""
    text = await _transcribe_wav_roh(wav_path, model_size, language, messwerte)
    if language.startswith("de"):
        neu = _name_fix(text)
        if neu != text:
            log.info("Namenskorrektur: %.80s -> %.80s", text, neu)
        return neu
    return text


async def _transcribe_wav_roh(wav_path: str, model_size: str = "medium",
                              language: str = "de",
                              messwerte: dict | None = None) -> str:
    """Transkribiert eine WAV-Datei via faster-whisper (CPU, non-blocking).

    In messwerte legt der Remote-Weg avg_logprob und no_speech_prob ab, sofern
    der Dienst sie mitliefert (aeltere Fassungen tun das nicht -- dann bleibt
    das Dict leer und der Aufrufer faellt auf den Kontroll-Lauf zurueck).
    """
    # Sprachmodus (16.11.2026): Hat jemand Robert/Susi gebeten, in einer anderen
    # Sprache zu sprechen, hoert Whisper zuerst in DIESER Sprache. Der Dienst
    # auf der GPU-Box kennt kein "auto" (HTTP 500), deshalb: wird der Text
    # leer oder unsicher (Funker antwortet doch auf Deutsch), laeuft der
    # Standard-Lauf noch dazu, und der bessere Text gewinnt.
    fremd = _SPRACHE_FREMD[0] if time.time() < _SPRACHE_FREMD[1] else ""
    if fremd and fremd != language:
        mw1 = {} if messwerte is None else messwerte
        async with _whisper_lock:
            loop = asyncio.get_running_loop()
            t1 = await loop.run_in_executor(None, _transcribe_sync, wav_path, model_size, fremd, mw1)
            lp1 = mw1.get("avg_logprob")
            if t1.strip() and lp1 is not None and lp1 >= -0.9:
                return t1
            mw2: dict = {}
            t2 = await loop.run_in_executor(None, _transcribe_sync, wav_path, model_size, language, mw2)
            lp2 = mw2.get("avg_logprob")
            log.info("Sprachmodus %s: Lauf %s lp=%s, Standard-Lauf lp=%s", fremd,
                     "leer" if not t1.strip() else "unsicher", lp1, lp2)
            if t2.strip() and (not t1.strip() or lp2 is None or lp1 is None or lp2 > lp1):
                if messwerte is not None:
                    messwerte.clear(); messwerte.update(mw2)
                return t2
            return t1
    async with _whisper_lock:           # nie zwei Inferenzen gleichzeitig
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, _transcribe_sync, wav_path, model_size, language, messwerte
        )


# [Sprache, gilt bis (Unix-Zeit)] -- vom tx-Server gesetzt (Sprachmodus)
_SPRACHE_FREMD: list = ["", 0.0]


def sprache_fremd_setzen(code: str, bis: float) -> None:
    """Whisper-Sprache fuer den Sprachmodus setzen (code leer = aus)."""
    _SPRACHE_FREMD[0] = (code or "").strip().lower()
    _SPRACHE_FREMD[1] = float(bis) if code else 0.0


# ── MQTT-Publisher ────────────────────────────────────────────────────────────

_MQTT_OHNE = [None, []]


def mqtt_ohne_raeume() -> list[str]:
    """Raeume, die NICHT per MQTT gemeldet werden (10.11.2026): die Spielwiese
    der KI-Funker (voice.spielwiese.raum) plus optional mqtt_ohne_raeume."""
    try:
        mt = _CFG_PFAD.stat().st_mtime
        if mt != _MQTT_OHNE[0]:
            c = json.loads(_CFG_PFAD.read_text(encoding="utf-8"))
            raeume = [str(r) for r in c.get("mqtt_ohne_raeume") or []]
            r = (c.get("voice", {}).get("spielwiese") or {}).get("raum")
            if r:
                raeume.append(r)
            _MQTT_OHNE[:] = [mt, raeume]
    except Exception as e:
        log.debug("mqtt_ohne_raeume: %s", e)
    return _MQTT_OHNE[1]


def mqtt_publish(broker: str, port: int, topic: str, payload: str,
                 user: str = "", password: str = ""):
    """Synchrones MQTT-Publish (läuft im ThreadPool)."""
    try:
        import paho.mqtt.publish as publish
        auth = {"username": user, "password": password} if user else None
        publish.single(topic, payload=payload, hostname=broker, port=port,
                       auth=auth, qos=0, retain=False)
        log.debug("MQTT → %s: %s", topic, payload[:80])
    except Exception as e:
        log.warning("MQTT publish failed: %s", e)


# ── SessionRecorder ───────────────────────────────────────────────────────────

class SessionRecorder:
    """
    Puffert PCM-Daten einer TX-Session und schreibt am Ende eine WAV-Datei.
    Löst die Transkriptions-Pipeline aus sobald der Sender schweigt.
    """

    SILENCE_TIMEOUT = 1.5   # Sekunden ohne Audio → Session beendet
    SAMPLE_RATE     = 8000
    SAMPLE_WIDTH    = 2     # int16

    def __init__(self, room_name: str, cfg: dict,
                 pipeline: "TranscriptionPipeline"):
        self.room_name  = room_name
        self.cfg        = cfg
        self.pipeline   = pipeline
        self._buf: list[bytes] = []
        self._callsign  = ""
        self._start_ts  = 0.0
        self._timer: asyncio.TimerHandle | None = None
        self._active    = False

    def feed(self, pcm: bytes, callsign: str = ""):
        """PCM-Daten (s16le 8 kHz mono) einreichen."""
        if not self._active:
            self._active   = True
            self._start_ts = time.time()
            self._callsign = callsign
            self._buf.clear()
            log.debug("[%s] TX-Session gestartet (%s)", self.room_name, callsign)
        elif callsign:
            self._callsign = callsign

        self._buf.append(pcm)

        # Silence-Timer zurücksetzen
        if self._timer:
            self._timer.cancel()
        loop = asyncio.get_event_loop()
        self._timer = loop.call_later(self.SILENCE_TIMEOUT, self._on_silence)

    def _on_silence(self):
        if not self._active:
            return
        self._active = False
        self._timer  = None
        pcm_data     = b"".join(self._buf)
        self._buf.clear()
        if len(pcm_data) < self.SAMPLE_RATE * self.SAMPLE_WIDTH:
            log.debug("[%s] Session zu kurz — verworfen", self.room_name)
            return
        asyncio.ensure_future(
            self.pipeline.process(pcm_data, self.room_name,
                                  self._callsign, self._start_ts)
        )


# ── TranscriptionPipeline ─────────────────────────────────────────────────────

class TranscriptionPipeline:
    """Nimmt PCM entgegen, speichert WAV, transkribiert, loggt, MQTT."""

    def __init__(self, cfg: dict):
        self.cfg      = cfg
        self.wav_dir  = Path(cfg.get("wav_dir", "/opt/FRN/recordings"))
        self.wav_dir.mkdir(parents=True, exist_ok=True)
        self.log_file = Path(cfg.get("log_file", os.path.join(
            os.environ.get("FRN_DATEN") or "/opt/FRN/stream", "transcription.log")))
        self._setup_cleanup()

    def _setup_cleanup(self):
        """Startet stündlichen Cleanup + Meta-Datei-Watcher."""
        async def cleanup_loop():
            while True:
                await asyncio.sleep(3600)
                self._cleanup_old_wavs()

        async def meta_watcher():
            """Alle 0.5s nach neuen .meta-Dateien aus frn_stream.py suchen
            (war 10s, dann 2s -- reine Warteschlangen-Latenz vor der
            Transkription, ohne Zusatzkosten reduzierbar da nur ein
            Datei-Listing)."""
            # Beim Start: .meta.done ohne DB-Eintrag zurücksetzen
            await self._recover_lost_meta()
            while True:
                await asyncio.sleep(0.5)
                await self._process_meta_files()

        loop = asyncio.get_event_loop()
        # Referenzen halten damit Tasks nicht garbage-collected werden
        self._task_cleanup = loop.create_task(cleanup_loop())
        self._task_meta    = loop.create_task(meta_watcher())

    async def _recover_lost_meta(self):
        """Beim Start: .meta.done Dateien ohne DB-Eintrag zurück zu .meta setzen.

        Nur echte "verloren gegangene" Laeufe (z.B. Absturz/Neustart mitten in
        der Verarbeitung) sollen hier erneut versucht werden. Aufnahmen, die
        VOLLSTAENDIG verarbeitet, aber bewusst NICHT archiviert wurden (reines
        Rauschen/Halluzination -- process_wav._mark_discarded benennt deren
        .meta.done zu .meta.discarded um), tauchen hier gar nicht erst auf
        (Glob unten matcht nur *.meta.done), werden also nicht mehr bei JEDEM
        Neustart erneut sinnlos durch Whisper gejagt (2026-08-14 gefunden:
        ~210 Dateien kamen bei zwei aufeinanderfolgenden Neustarts fast
        identisch wieder -- allesamt korrekt verworfenes Rauschen, kein
        echter Verlust)."""
        try:
            from frn_archive import _get_conn
            with _get_conn() as conn:
                sources = {r[0] for r in conn.execute(
                    "SELECT wav_source FROM transmissions WHERE wav_source != ''"
                ).fetchall()}
        except Exception as e:
            log.warning("_recover_lost_meta: DB-Fehler: %s", e)
            return

        # Fertig archivierte Aufnahmen tragen seit 2026-09-14 .meta.archived
        # (siehe process_wav). Vorher blieb es bei .meta.done, und "verloren"
        # hiess nur "WAV ist keine wav_source mehr" -- das trifft aber auch zu,
        # wenn ein Eintrag im Archiv ZERLEGT, ZUSAMMENGEKLEBT oder GELOESCHT
        # wurde (die neuen Teile haben eine /tmp-Quelle). Folge: der naechste
        # Neustart las die Original-WAV (solange noch im 2-Tage-Fenster)
        # erneut als Duplikat ein -- 2026-09-11 21:34 so 25 Stueck. Jetzt:
        # .meta.done MIT Archiv-Eintrag = fertig (Altbestand) -> .meta.archived;
        # nur .meta.done OHNE Eintrag = echt abgebrochener Lauf -> zuruecksetzen.
        recovered = archived = 0
        for done_path in self.wav_dir.glob("*.meta.done"):
            try:
                meta = json.loads(done_path.read_text(encoding="utf-8"))
                wav = meta.get("wav", "")
                if wav and wav in sources:
                    done_path.rename(done_path.with_suffix(".archived"))  # .meta.done → .meta.archived
                    archived += 1
                elif wav and Path(wav).exists():
                    meta_path = done_path.with_suffix("")  # .meta.done → .meta
                    done_path.rename(meta_path)
                    recovered += 1
            except Exception:
                pass
        if recovered or archived:
            log.info("_recover_lost_meta: %d Dateien zurückgesetzt, %d als archiviert markiert",
                     recovered, archived)

    async def _process_meta_files(self):
        """Verarbeitet .meta-Dateien die frn_stream.py abgelegt hat.

        Verarbeitet immer die NEUESTE zuerst und scannt nach JEDER Datei neu
        (statt einmal eine Liste zu bilden und die stur abzuarbeiten) — sonst
        blockiert ein angestauter Rückstau alter Dateien den Live-Betrieb:
        eine gerade eingehende Aufnahme müsste sonst hinter Dutzenden alten
        Karteileichen warten, bis die durch sind. So bekommt Live immer
        Vorrang, der Rückstau wird nebenbei aufgeholt, wenn gerade nichts
        Neueres ansteht."""
        while True:
            pending = sorted(self.wav_dir.glob("*.meta"), reverse=True)
            if not pending:
                return
            # 19.12.: Frische Aufnahmen (unter 5 min) der Reihe nach, aelteste
            # zuerst -- sonst kam bei kurzem Stau die Frage mitten im Gespraech
            # als letzte dran und war dann zu alt fuer eine Antwort (18.12.
            # 07:42). Alter Rueckstau weiter neueste zuerst.
            jetzt = time.time()
            frisch = []
            for _p in pending:
                try:
                    if jetzt - _p.stat().st_mtime < 300:
                        frisch.append(_p)
                except OSError:
                    pass
            meta_path = min(frisch) if frisch else pending[0]
            try:
                import json as _json
                meta = _json.loads(meta_path.read_text(encoding="utf-8"))
                wav_path = meta.get("wav", "")
                room     = meta.get("room", "")
                callsign = meta.get("callsign", "")
                ts       = float(meta.get("timestamp", 0))

                if not wav_path or not Path(wav_path).exists():
                    meta_path.rename(meta_path.with_suffix(".meta.done"))
                    continue

                # Als erledigt markieren BEVOR Verarbeitung (verhindert Doppelverarbeitung)
                meta_path.rename(meta_path.with_suffix(".meta.done"))

                poll_delay = time.time() - ts
                log.info("[%s] Meta-Datei gefunden: %s (%s) — Warteschlange: %.1fs",
                         room, Path(wav_path).name, callsign, poll_delay)
                dbg = getattr(self, "debug_trace", None)
                if dbg:
                    dbg(room, ts, "Aufnahme", "ok", poll_delay,
                        f"{Path(wav_path).name} ({callsign or 'kein Rufzeichen'})",
                        audio=Path(wav_path).name)
                # Sequenziell abarbeiten — verhindert Timeout wenn viele Dateien warten
                await self.process_wav(wav_path, room, callsign, ts)

            except Exception as e:
                log.warning("Meta-Datei Fehler (%s): %s", meta_path.name, e)
                try:
                    meta_path.rename(meta_path.with_suffix(".meta.err"))
                except Exception:
                    pass

    async def process_wav(self, wav_path: str, room: str, callsign: str, ts: float):
        """Transkribiert eine fertige WAV-Datei (von frn_stream.py aufgezeichnet)."""
        # Eigene KI-Funker-Sendungen (Robert) muessen NICHT durch Whisper --
        # der Text ist bereits exakt bekannt (die generierte LLM-Antwort).
        # frn_tx_server setzt pipeline.resolve_known_text und liefert ihn ueber
        # dasselbe Zeitfenster wie die Echo-Erkennung fuers Rufzeichen. Spart
        # ~10-15s GPU-Zeit pro Bot-Antwort und vermeidet, dass Whisper Roberts
        # eigene synthetisierte Stimme fehlerhaft zurueck-transkribiert.
        dbg = getattr(self, "debug_trace", None)
        rkt = getattr(self, "resolve_known_text", None)
        # Dauer mitgeben: der Bot-Text darf nur uebernommen werden, wenn die
        # Aufnahme KOMPLETT in seiner eigenen Sendung liegt (siehe
        # _bot_own_recording in frn_tx_server) -- sonst erbte eine fremde
        # Durchsage, die kurz davor/danach beginnt, seinen Text.
        dur_s = 0.0
        try:
            with wave.open(wav_path, "rb") as _w:
                dur_s = _w.getnframes() / float(_w.getframerate() or 8000)
        except Exception:
            pass
        text = (rkt(room, ts, dur_s) if rkt else None) or ""
        confidence = None      # Verlaesslichkeit des Transkripts (0..1)
        messwerte = {}         # avg_logprob/Verworfenes vom Whisper-Dienst
        ausweich_leer = False  # Ausweich (Voxtral) lieferte nichts -- siehe unten
        kontroll_info = ""     # JSON: abweichender Kontroll-Text + beide logprobs
        if text:
            log.info("[%s] Bekannter Bot-Text übernommen (kein Whisper nötig)", room)
            if dbg:
                dbg(room, ts, "Whisper", "skip", 0.0, "bekannter Bot-Text übernommen")
        else:
            model_size = self.cfg.get("whisper_model", "medium")
            language   = self.cfg.get("whisper_language", "de")

            # Bei konfiguriertem Remote-Server: bei Fehler warten und erneut versuchen.
            # Server-weg (Health-Check) zählt NICHT als Fehlversuch. Echte Timeouts/Fehler
            # bei der Transkription werden gezählt — nach MAX_FAILS wird die Datei
            # übersprungen, damit eine einzelne kaputte/zu große Datei nicht die ganze
            # Warteschlange dauerhaft blockiert.
            MAX_FAILS = 3
            remote_url = _get_whisper_remote_url()
            fails = 0
            # Leeres Transkript bei klar langem Clip nochmal versuchen: der
            # Remote-Whisper (large-v3, Temperature-Fallback) liefert fuer
            # dieselbe Audio nicht deterministisch und gelegentlich "" --
            # beim Reparaturlauf 2026-09-11 bei 3 von 29 Clips (11-25s, klar
            # verstaendlich); 2. oder 3. Versuch lieferte dann Text. Unter
            # 3s nicht wiederholen (dort ist "" meist korrekt: Rauschen,
            # verworfene Halluzination).
            EMPTY_RETRIES = 2
            empty_tries = 0
            try:
                with wave.open(wav_path, "rb") as _w:
                    _dur_s = _w.getnframes() / float(_w.getframerate() or 8000)
            except Exception:
                _dur_s = 0.0
            # Kontroll-/Tempo-Laeufe sind nur eine Gegenprobe: Whisper braucht
            # ~1 s je Aufnahme. Vorher 120 s Grenze -- hing die Box, stand die
            # ganze Warteschlange 2 min (18.12. 07:41).
            _kontroll_grenze = max(20.0, 10.0 + _dur_s)
            while True:
                ausgewichen = None
                if remote_url:
                    loop = asyncio.get_event_loop()
                    while not await loop.run_in_executor(None, _is_remote_available, remote_url):
                        ausgewichen = await _ausweich_versuch(
                            wav_path, language, room, ts, "Whisper nicht erreichbar", dbg)
                        if ausgewichen is not None:
                            break
                        log.warning("Remote-Whisper nicht erreichbar — Warteschlange pausiert, "
                                    "nächster Versuch in 30s …")
                        await asyncio.sleep(30)
                if ausgewichen is not None:
                    text = ausgewichen
                    ausweich_leer = not text
                    break
                try:
                    _t0 = time.time()
                    messwerte.clear()
                    text = await asyncio.wait_for(
                        transcribe_wav(wav_path, model_size, language, messwerte),
                        timeout=300.0
                    )
                    _wdt = time.time() - _t0
                    if (not text.strip() and _dur_s >= 3.0 and remote_url
                            and empty_tries < EMPTY_RETRIES):
                        empty_tries += 1
                        log.info("[%s] Whisper: %.1fs, leeres Transkript bei %.1fs Clip -- "
                                 "Wiederholung %d/%d", room, _wdt, _dur_s, empty_tries, EMPTY_RETRIES)
                        if dbg:
                            dbg(room, ts, "Whisper", "retry", _wdt,
                                f"leer bei {_dur_s:.1f}s, Wiederholung {empty_tries}/{EMPTY_RETRIES}")
                        continue
                    # Zweitlauf bei aussortiertem Text (22.11.2026): Meldet Whisper
                    # "Halluzination"/"Prompt-Echo" ("Die Sendung wurde vom NDR
                    # live untertitelt"), hat es meist nur nichts Sicheres
                    # gehoert -- manchmal ging so Gesprochenes verloren. Zwei
                    # Laeufe mit leicht anderem Tempo (0.94 / 1.06): Nur wenn
                    # BEIDE Text liefern (avg_logprob >= -1.0) und sich zu
                    # >= 60 % gleichen, war wirklich etwas zu hoeren. Test an
                    # echten Fehlern: bei Rauschen kamen zwei voellig
                    # verschiedene Saetze -- die werden so nicht angenommen.
                    if (not text.strip() and remote_url and _dur_s >= 2.0
                            and messwerte.get("verworfen_grund") in ("halluzination", "prompt_echo")):
                        _alt = (messwerte.get("verworfen_text") or "")[:50]
                        _erg = []
                        for _tp in (0.94, 1.06):
                            _var = await _tempo_variante(wav_path, tempo=_tp)
                            if not _var:
                                break
                            _mw2: dict = {}
                            try:
                                _t2 = await asyncio.wait_for(
                                    transcribe_wav(_var, model_size, language, _mw2), timeout=_kontroll_grenze)
                            except Exception as _e2:
                                log.debug("Tempo-Zweitlauf %.2f fehlgeschlagen: %r", _tp, _e2)
                                _t2 = ""
                            finally:
                                _unlink(_var)
                            _lp2 = _mw2.get("avg_logprob")
                            if not (_t2.strip() and _lp2 is not None and _lp2 >= -1.0):
                                break
                            _erg.append((_t2.strip(), _mw2))
                        if len(_erg) == 2:
                            _aehn = difflib.SequenceMatcher(
                                None, _erg[0][0].lower(), _erg[1][0].lower(), autojunk=False).ratio()
                            if _aehn >= 0.6:
                                _best = max(_erg, key=lambda e: e[1].get("avg_logprob", -9))
                                log.info("[%s] Zweitlauf rettet Aufnahme (Uebereinstimmung %.0f%%): %.80s | vorher verworfen: %s",
                                         room, 100 * _aehn, _best[0], _alt)
                                if dbg:
                                    dbg(room, ts, "Whisper", "retry", None,
                                        f"Zweitlauf Tempo, {100 * _aehn:.0f}% gleich: {_best[0][:150]}")
                                text = _best[0]
                                messwerte.clear(); messwerte.update(_best[1])
                            else:
                                log.info("[%s] Zweitlauf uneinig (%.0f%%) -- bleibt verworfen: %.50s | %.50s",
                                         room, 100 * _aehn, _erg[0][0], _erg[1][0])
                    log.info("[%s] Whisper: %.1fs", room, _wdt)
                    if dbg:
                        dbg(room, ts, "Whisper", "ok", _wdt, text[:200])
                    # Wie verlaesslich ist dieses Transkript? (2026-09-17)
                    # Whisper liefert bei unverstaendlichem Funk keinen leeren
                    # Text, sondern einen erfundenen -- der sieht wie Sprache
                    # aus. Zwei Masse trennen "gehoert" von "geraten":
                    #   1. avg_logprob vom Dienst selbst, kostenlos, entscheidet
                    #      ausserhalb des Graubereichs allein;
                    #   2. im Graubereich ein zweiter Durchlauf mit 3 %
                    #      schnellerem Audio (_tempo_variante) -- geratene
                    #      Ergebnisse kippen dabei, verstandene bleiben stehen.
                    # Beides landet als confidence (0..1) im Archiv und haelt
                    # Robert von Antworten auf Rateergebnisse ab. Die Aussage
                    # ist einseitig: ein niedriger Wert heisst zuverlaessig
                    # "geraten", ein hoher ist keine Garantie fuer Richtigkeit.
                    logprob = messwerte.get("avg_logprob")
                    if logprob is not None and text.strip():
                        # Whispers eigenes Mass ist gratis und braucht keinen
                        # zweiten GPU-Lauf -- es entscheidet ausserhalb des
                        # Graubereichs allein.
                        if logprob >= LOGPROB_SICHER:
                            confidence = 1.0
                        elif logprob <= LOGPROB_GERATEN:
                            confidence = 0.0
                        log.info("[%s] avg_logprob %.2f%s", room, logprob,
                                 "" if confidence is None else
                                 (" -- verstanden" if confidence else
                                  " -- geraten, keine Bot-Antwort"))
                        if dbg:
                            dbg(room, ts, "Sicherheit",
                                "warn" if confidence == 0.0 else "ok", 0.0,
                                f"avg_logprob {logprob:.2f}" + (
                                    "" if confidence is None
                                    else (" -- verstanden" if confidence
                                          else " -- geraten")))
                    # Robert beim Namen gerufen? Dann den Kontroll-Lauf sparen
                    # (2026-09-24, ~1s Wartezeit bis zur Antwort in jedem
                    # dritten Fall). Die Pruefung soll Rateergebnisse aus dem
                    # Rauschen abfangen -- ein erkannter Name heisst aber: da
                    # hat jemand ihn gemeint, er soll antworten. confidence
                    # bleibt dann None (= unbewertet, keine Sperre).
                    gerufen = getattr(self, "ist_angesprochen", None)
                    if (text.strip() and remote_url and _dur_s >= 1.5
                            and confidence is None and gerufen and _gerufen(gerufen, text, room)):
                        log.info("[%s] Kontroll-Lauf gespart -- Robert angesprochen", room)
                    elif (text.strip() and remote_url and _dur_s >= 1.5
                            and confidence is None):
                        _var = None
                        try:
                            _t1 = time.time()
                            _var = await _tempo_variante(wav_path)
                            if _var is None:
                                raise RuntimeError("keine Kontroll-Variante")
                            mw_k = {}
                            kontrolle = await asyncio.wait_for(
                                transcribe_wav(_var, model_size, language, mw_k), timeout=_kontroll_grenze)
                            if not kontrolle.strip():
                                # Kontroll-Lauf vom Halluzinationsfilter geleert
                                # (2026-09-25): bisher ergab das 0 % und warf den
                                # Spruch weg -- 49x seit 17.09., darunter sauber
                                # verstandene ("Das war jetzt ein bisschen kurz,
                                # das war ein bisschen wie abgebrochen."). Ein
                                # leerer Kontroll-Lauf ist aber nur EIN Indiz:
                                # zweiter Versuch mit 3 % langsamer. Bleibt auch
                                # der leer, war es wirklich Rauschen.
                                _unlink(_var)
                                _var = await _tempo_variante(wav_path, tempo=0.97)
                                if _var is not None:
                                    mw_k = {}
                                    kontrolle = await asyncio.wait_for(
                                        transcribe_wav(_var, model_size, language, mw_k), timeout=_kontroll_grenze)
                                    log.info("[%s] Kontroll-Lauf leer -- zweiter Versuch (langsamer): %s",
                                             room, "auch leer" if not kontrolle.strip() else "Text erkannt")
                            confidence = difflib.SequenceMatcher(
                                None, text.lower(), kontrolle.lower(), autojunk=False).ratio()
                            log.info("[%s] Kontroll-Lauf: %.1fs, Übereinstimmung %.0f%%%s",
                                     room, time.time() - _t1, 100 * confidence,
                                     "" if confidence >= 0.8 else "  -- unsicher, Whisper rät")
                            if dbg:
                                dbg(room, ts, "Kontrolle",
                                    "ok" if confidence >= 0.8 else "warn", time.time() - _t1,
                                    f"Übereinstimmung {100 * confidence:.0f}%: {kontrolle[:150]}")
                            # Abweichenden Kontroll-Text mit ins Archiv
                            # (2026-10-13): er ist nicht selten der richtige
                            # ("Pferden" statt "Fernen"). Beide logprobs dazu,
                            # um spaeter eine Auswahlregel daraus abzuleiten --
                            # der hoehere Wert allein taugt nicht, der
                            # Kontroll-Lauf erfindet auch Hotword-Ketten.
                            if (kontrolle.strip()
                                    and kontrolle.strip().lower() != text.strip().lower()):
                                kontroll_info = json.dumps({
                                    "text": kontrolle.strip(),
                                    "lp": logprob, "lp_k": mw_k.get("avg_logprob"),
                                }, ensure_ascii=False)
                        except Exception as e:
                            log.warning("[%s] Kontroll-Lauf fehlgeschlagen: %r", room, e)
                        finally:
                            _unlink(_var)
                    break  # Erfolg
                except asyncio.TimeoutError:
                    log.warning("[%s] Whisper-Timeout für %s", room, Path(wav_path).name)
                    if not remote_url:
                        if dbg:
                            dbg(room, ts, "Whisper", "error", time.time() - _t0,
                               "Timeout (lokal, kein Fallback)", final=True)
                        break  # lokaler Fehler → überspringen
                    fails += 1
                    if fails >= MAX_FAILS:
                        log.warning("[%s] %s nach %d Timeouts übersprungen",
                                    room, Path(wav_path).name, fails)
                        if dbg:
                            dbg(room, ts, "Whisper", "error", time.time() - _t0,
                               f"nach {fails} Timeouts übersprungen", final=True)
                        return
                    ausgewichen = await _ausweich_versuch(
                        wav_path, language, room, ts, "Whisper-Timeout", dbg)
                    if ausgewichen:
                        text = ausgewichen
                        break
                    # Leerer Ausweich-Text zaehlt hier wie "kein Ausweich":
                    # Whisper ist erreichbar und wird nochmal versucht.
                    log.warning("Warte 30s und versuche erneut (Versuch %d/%d) …", fails, MAX_FAILS)
                    await asyncio.sleep(30)
                except Exception as e:
                    log.warning("[%s] Whisper-Fehler für %s: %r", room, Path(wav_path).name, e)
                    # WAV inzwischen weg (z.B. vom Cleanup gelöscht) → permanent, nicht retryen
                    if not Path(wav_path).exists():
                        log.warning("[%s] WAV %s existiert nicht mehr — übersprungen",
                                    room, Path(wav_path).name)
                        if dbg:
                            dbg(room, ts, "Whisper", "error", None,
                               "WAV existiert nicht mehr", final=True)
                        return
                    if not remote_url:
                        if dbg:
                            dbg(room, ts, "Whisper", "error", None, str(e)[:200], final=True)
                        break  # lokaler Fehler → überspringen
                    fails += 1
                    if fails >= MAX_FAILS:
                        log.warning("[%s] %s nach %d Fehlern übersprungen",
                                    room, Path(wav_path).name, fails)
                        if dbg:
                            dbg(room, ts, "Whisper", "error", None,
                               f"nach {fails} Fehlern übersprungen: {e}"[:200], final=True)
                        return
                    ausgewichen = await _ausweich_versuch(
                        wav_path, language, room, ts, f"Whisper-Fehler ({str(e)[:60]})", dbg)
                    if ausgewichen:
                        text = ausgewichen
                        break
                    # Leerer Ausweich-Text zaehlt hier wie "kein Ausweich":
                    # Whisper ist erreichbar und wird nochmal versucht.
                    log.warning("Warte 30s und versuche erneut (Versuch %d/%d) …", fails, MAX_FAILS)
                    await asyncio.sleep(30)

        # Geratener Wortsalat (confidence 0) wird als unbrauchbar markiert und
        # ohne Text archiviert (03.12.2026, User-Wunsch). Aufnahme bleibt hoerbar.
        if text.strip() and confidence == 0.0:
            _ws = _ist_wortsalat(text, _get_whisper_initial_prompt(), _get_whisper_hotwords())
            if _ws:
                messwerte["verworfen_text"] = text[:500]
                messwerte["verworfen_grund"] = "wortsalat:" + _ws
                log.info("[%s] Wortsalat (%s) -- als unbrauchbar archiviert: %.60s", room, _ws, text)
                text = ""
        if not text:
            # Haben die Filter etwas aussortiert, war da sehr wohl etwas zu
            # hoeren -- nur unbrauchbar. Solche Durchsagen kommen mit
            # confidence 0 ins Archiv und werden in der Oberflaeche markiert,
            # statt spurlos zu verschwinden (User-Wunsch 2026-09-17: "lieber
            # nur markieren, das schlecht ist und Robert nicht anbieten").
            # Nur echte Stille entfaellt weiterhin.
            aussortiert = (messwerte.get("verworfen_text") or "").strip()
            grund = messwerte.get("verworfen_grund", "unbrauchbar")
            # Whisper war nicht erreichbar und der schwaechere Ausweich
            # (Voxtral) lieferte nichts: einen Clip ab 3 s nicht verwerfen,
            # sondern textlos mit confidence 0 archivieren -- frueher haette
            # er auf Whisper gewartet (Review 12.11.). Kuerzere bleiben Ausschuss.
            if ausweich_leer and not aussortiert and dur_s >= 3.0:
                aussortiert, grund = "(leer)", "ausweich_leer"
            if aussortiert:
                # Zwei Sorten von Ausschuss, unterschiedlich behandelt:
                # Prompt-Echo und die bekannten Standard-Halluzinationen
                # ("bin auf der Basis, bis spaeter, 77, tschuess", "Kein
                # Rufzeichen.", "Untertitel...") sind nachweislich Textbausteine
                # aus Vorgabe bzw. Trainingsdaten -- die hat niemand gesagt,
                # sie werden nicht als Transkript hinterlegt. Der Eintrag
                # bleibt dann textlos, die Aufnahme ist trotzdem im Archiv und
                # laesst sich anhoeren. Wiederholungsmurks ("Beheufe, Beheufe,
                # Beheufe") und Englisch-Ausrutscher bleiben dagegen stehen:
                # das ist Whispers echter Versuch am vorhandenen Ton.
                text = "" if (grund in ("prompt_echo", "halluzination", "ausweich_leer") or grund.startswith("wortsalat")) else aussortiert
                confidence = 0.0
                log.info("[%s] Unbrauchbares Transkript archiviert (%s): %.80s",
                         room, grund, text)
                if dbg:
                    dbg(room, ts, "Whisper", "warn", None,
                        f"unbrauchbar ({grund}), markiert archiviert: {text[:150]}")
            else:
                if dbg:
                    dbg(room, ts, "Whisper", "skip", None,
                       "kein Text erkannt (Stille/VAD)", final=True)
                _mark_discarded(wav_path)
                return

        # Rufzeichen-Auflösung: frn_tx_server setzt pipeline.resolve_callsign,
        # damit z.B. eigene KI-Funker-Sendungen im Archiv unter dem Bot-Namen
        # geführt werden statt ohne Rufzeichen.
        rc = getattr(self, "resolve_callsign", None)
        if rc:
            try:
                callsign = await rc(room, callsign, ts, text, wav_path) or callsign
            except Exception as e:
                log.debug("resolve_callsign-Hook: %s", e)
        # Sender-Markierungen aus frn_stream ("@gateway", "@tx") sind kein Name
        if callsign.startswith("@"):
            callsign = ""

        self._log(ts, room, callsign, text)

        # Hook für Auto-Antwort: frn_tx_server setzt pipeline.on_transcript.
        cb = getattr(self, "on_transcript", None)
        if cb:
            try:
                asyncio.create_task(cb(room, callsign, text, ts, confidence))
            except Exception as e:
                log.debug("on_transcript-Hook: %s", e)

        # Sprecher-Erkennung dieser Aufnahme (Name, Aehnlichkeit, Zweiter) fuers
        # Archiv -- frn_tx_server setzt pipeline.sprecher_info (2026-09-29).
        sprecher = ""
        si = getattr(self, "sprecher_info", None)
        if si:
            try:
                sprecher = si(wav_path) or ""
            except Exception as e:
                log.debug("sprecher_info-Hook: %s", e)

        try:
            from frn_archive import add_entry
            new_id = await add_entry(wav_path, room, callsign, ts, text, confidence, sprecher=sprecher,
                                   kontrolle=kontroll_info)
            if new_id:
                _mark_archived(wav_path)
                oa = getattr(self, "on_archived", None)
                if oa:
                    try:
                        asyncio.create_task(oa(room, new_id))
                    except Exception as e:
                        log.debug("on_archived-Hook: %s", e)
        except Exception as e:
            log.warning("[%s] Archiv-Fehler: %s", room, e)

        # ── MQTT ── (nicht fuer die Spielwiese)
        if room in mqtt_ohne_raeume():
            log.debug("[%s] kein MQTT (Raum ausgenommen)", room)
            return
        broker   = self.cfg.get("mqtt_broker", "localhost")
        port_m   = int(self.cfg.get("mqtt_port", 1883))
        user     = self.cfg.get("mqtt_user", "")
        password = self.cfg.get("mqtt_password", "")
        prefix   = self.cfg.get("mqtt_topic_prefix", "Home/FRN").rstrip("/")
        topic    = f"{prefix}/{room}"
        payload  = json.dumps({
            "callsign": callsign,
            "text":     text,
            "room":     room,
            "time":     datetime.fromtimestamp(ts).isoformat(),
            # Damit Empfaenger unbrauchbare Transkripte aussieben koennen,
            # statt sie als gesprochenen Satz anzuzeigen.
            "confidence":  confidence,
            "unbrauchbar": confidence == 0.0,
        }, ensure_ascii=False)
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, mqtt_publish, broker, port_m,
                                   topic, payload, user, password)

    def _cleanup_old_wavs(self):
        max_age = int(self.cfg.get("max_age_days", 2))
        cutoff  = datetime.now() - timedelta(days=max_age)
        removed = 0
        for p in self.wav_dir.glob("*.wav"):
            try:
                if datetime.fromtimestamp(p.stat().st_mtime) >= cutoff:
                    continue
                # Nicht löschen wenn noch eine .meta-Datei (ausstehend) existiert
                if p.with_suffix(".meta").exists():
                    continue
                p.unlink()
                # .meta.done/.meta.discarded Sidecar ebenfalls entfernen
                for suffix in (".meta.done", ".meta.discarded", ".meta.archived"):
                    sidecar = p.with_suffix(suffix)
                    if sidecar.exists():
                        sidecar.unlink()
                removed += 1
            except Exception:
                pass
        # Rohfassungen (Unterordner raw/) gleich alt weg
        for p in (self.wav_dir / "raw").glob("*.wav"):
            try:
                if datetime.fromtimestamp(p.stat().st_mtime) < cutoff:
                    p.unlink()
            except Exception:
                pass
        if removed:
            log.info("Cleanup: %d alte WAV(s) gelöscht", removed)

    def _save_wav(self, pcm: bytes, ts: float) -> Path:
        dt   = datetime.fromtimestamp(ts)
        name = dt.strftime("frn-%Y%m%d-%H%M%S") + ".wav"
        path = self.wav_dir / name
        with wave.open(str(path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(SessionRecorder.SAMPLE_WIDTH)
            wf.setframerate(SessionRecorder.SAMPLE_RATE)
            wf.writeframes(pcm)
        return path

    def _log(self, ts: float, room: str, callsign: str, text: str):
        dt   = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
        line = f"{dt} [{room}] {callsign}: {text}\n"
        try:
            with open(self.log_file, "a", encoding="utf-8") as f:
                f.write(line)
        except Exception as e:
            log.warning("Log write failed: %s", e)
        log.info("Transkript %s", line.rstrip())

    async def process(self, pcm: bytes, room: str, callsign: str, ts: float):
        """WAV speichern → transkribieren → loggen → Archiv → MQTT."""
        wav_path = self._save_wav(pcm, ts)
        log.debug("[%s] WAV gespeichert: %s", room, wav_path)

        model_size = self.cfg.get("whisper_model", "medium")
        language   = self.cfg.get("whisper_language", "de")
        text = ""
        try:
            text = await asyncio.wait_for(
                transcribe_wav(str(wav_path), model_size, language),
                timeout=300.0
            )
        except asyncio.TimeoutError:
            log.warning("[%s] Whisper-Timeout (>300s) — übersprungen", room)
        except Exception as e:
            log.warning("[%s] Whisper-Fehler: %r", room, e)

        if not text:
            log.debug("[%s] Kein Transkript erhalten", room)
            return

        self._log(ts, room, callsign, text)

        # ── Archiv ──
        try:
            from frn_archive import add_entry
            await add_entry(str(wav_path), room, callsign, ts, text)
        except Exception as e:
            log.warning("[%s] Archiv-Fehler: %s", room, e)

        # ── MQTT ── (nicht fuer die Spielwiese)
        if room in mqtt_ohne_raeume():
            log.debug("[%s] kein MQTT (Raum ausgenommen)", room)
            return
        broker   = self.cfg.get("mqtt_broker", "localhost")
        port_m   = int(self.cfg.get("mqtt_port", 1883))
        user     = self.cfg.get("mqtt_user", "")
        password = self.cfg.get("mqtt_password", "")
        prefix   = self.cfg.get("mqtt_topic_prefix", "Home/FRN").rstrip("/")
        topic    = f"{prefix}/{room}"
        payload  = json.dumps({
            "callsign": callsign,
            "text":     text,
            "room":     room,
            "time":     datetime.fromtimestamp(ts).isoformat(),
        }, ensure_ascii=False)
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, mqtt_publish, broker, port_m,
                                   topic, payload, user, password)
