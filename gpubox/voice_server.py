#!/usr/bin/env python3
"""
Voice-Clone-TTS HTTP-Server für FRN — synthetisiert Text in Jörgs Stimme.

Läuft als eigenständiger Dienst (Docker), analog zum whisper_server.py.
frn_tx_server.py verbindet sich via voice.remote_url in config.json.

Engine: Coqui XTTS-v2 (Zero-Shot-Voice-Cloning aus einem kurzen Referenz-Sample).

Endpunkte:
    POST /tts     Form/JSON {text, language=de, speed=1.0} -> WAV (24 kHz mono)
    GET  /health  Status

Umgebungsvariablen:
    VOICE_PORT      HTTP-Port           (default: 9002)
    VOICE_DEVICE    cpu | cuda          (default: cpu)
    VOICE_REF       Referenz-WAV-Pfad   (default: /ref/joerg.wav)
    VOICE_LANG      Standardsprache     (default: de)
    COQUI_TOS_AGREED  muss "1" sein (XTTS-Lizenz akzeptiert)
"""

import asyncio
import io
import logging
import os
import re
import threading
import time
import wave
from pathlib import Path

import numpy as np
from aiohttp import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("voice")

PORT      = int(os.environ.get("VOICE_PORT", 9002))
DEVICE    = os.environ.get("VOICE_DEVICE", "cpu")   # cpu | cuda | cuda-ondemand
REF_WAV   = os.environ.get("VOICE_REF", "/ref/joerg.wav")
DEF_LANG  = os.environ.get("VOICE_LANG", "de")
UPLOAD_TOKEN = os.environ.get("VOICE_TOKEN", "")   # leer = Uploads ohne Schluessel (wie bisher)
MODEL_ID  = "tts_models/multilingual/multi-dataset/xtts_v2"

# Geräte-Logik:
#   cpu            → Modell dauerhaft auf CPU (kein VRAM)
#   cuda           → Modell dauerhaft auf GPU (schnell, belegt VRAM permanent)
#   cuda-ondemand  → Modell im CPU-RAM; pro Synthese kurz auf GPU, danach zurück.
#                    Belegt VRAM nur während der ~2 s Rechnung. Bei GPU-OOM → CPU.
_ONDEMAND     = DEVICE == "cuda-ondemand"
_STORE_DEVICE = "cuda" if DEVICE == "cuda" else "cpu"
_COMPUTE_CUDA = DEVICE in ("cuda", "cuda-ondemand")

# Nur eine Synthese gleichzeitig (CPU/GPU-gebunden)
_synth_lock = asyncio.Lock()
_tts  = None
_xtts = None
# Sprecher-Latents-Cache: name -> (gpt_cond_latent, speaker_embedding)
_latents: dict = {}
_sample_nr: dict = {}   # Sprecher -> Versionsnummer der Probe (Upload +1)

SPEAKER_DIR = Path(os.environ.get("VOICE_REF_DIR", str(Path(REF_WAV).parent)))
SPEAKER_RE  = re.compile(r"^[a-z0-9_\-]{1,40}$")
_load_model_lock = threading.Lock()   # siehe _load_model()


def _speaker_wav(name: str) -> Path:
    """Referenz-WAV für einen Sprecher. 'default' = das klassische REF_WAV."""
    if name == "default":
        return Path(REF_WAV)
    return SPEAKER_DIR / f"{name}.wav"


def _load_model():
    """Lädt XTTS einmalig. Sprecher-Latents werden pro Sprecher lazily
    berechnet und gecacht (spart pro Synthese mehrere Sekunden).

    _synth_lock (asyncio.Lock) serialisiert nur Anfragen auf dem Event-Loop
    -- diese Funktion laeuft aber in einem Executor-Thread, und der
    Hintergrund-Warmup (_warmup) ruft sie aus einem EIGENEN Executor-Thread
    auf, ohne je _synth_lock zu halten. Ohne einen echten Thread-Lock
    koennten Warmup und die erste echte /tts-Anfrage beide gleichzeitig
    `_xtts is None` sehen und das Modell doppelt laden (2026-08-19
    Review-Fund)."""
    global _tts, _xtts
    if _xtts is not None:
        return
    with _load_model_lock:
        if _xtts is not None:
            return
        log.info("Lade XTTS-v2 (Modus '%s', Ablage '%s') …", DEVICE, _STORE_DEVICE)
        from TTS.api import TTS
        _tts  = TTS(MODEL_ID).to(_STORE_DEVICE)
        _xtts = _tts.synthesizer.tts_model
        log.info("Modell geladen.")


def _builtin_latents(speaker: str):
    """Latents eines eingebauten XTTS-Studio-Sprechers.

    Sprecher-Namen kommen als Slug an ('aaron_dreschner' → 'Aaron Dreschner').
    None, wenn kein Builtin passt oder das Modell noch nicht geladen ist.
    """
    if _xtts is None:
        return None
    sm = getattr(_xtts, "speaker_manager", None)
    if sm is None or not getattr(sm, "speakers", None):
        return None
    want = speaker.replace("_", " ").lower()
    for name, data in sm.speakers.items():
        if name.lower() == want:
            return data["gpt_cond_latent"], data["speaker_embedding"]
    return None


def _get_latents(speaker: str):
    """Latents aus Cache oder frisch aus dem Referenz-WAV berechnen.
    Ohne eigenes Sample fällt die Suche auf die eingebauten Studio-Sprecher
    des XTTS-Modells zurück."""
    if speaker in _latents:
        return _latents[speaker]
    nr = _sample_nr.get(speaker, 0)   # Stand der Probe VOR dem Rechnen
    wav = _speaker_wav(speaker)
    if not wav.exists():
        built = _builtin_latents(speaker)
        if built is not None:
            log.info("Sprecher '%s': eingebauter XTTS-Studio-Sprecher", speaker)
            if _sample_nr.get(speaker, 0) == nr:   # nicht ueber eine frische Probe legen
                _latents[speaker] = built
            return built
        raise FileNotFoundError(f"Kein Stimm-Sample für Sprecher '{speaker}'")
    log.info("Berechne Sprecher-Latents für '%s' aus %s …", speaker, wav)
    gpt, emb = _xtts.get_conditioning_latents(
        audio_path=[str(wav)], gpt_cond_len=30, max_ref_length=60,
    )
    if _sample_nr.get(speaker, 0) == nr:   # inzwischen neue Probe? dann nicht cachen
        _latents[speaker] = (gpt, emb)
    return gpt, emb


def _infer(dev: str, text: str, language: str, speed: float, speaker: str, params=None):
    gpt, emb = _get_latents(speaker)
    kw = dict(temperature=0.6, repetition_penalty=3.0, top_k=50, top_p=0.85)
    kw.update(params or {})   # nur wenn der Aufrufer (HA, niedrige Prioritaet) etwas vorgibt
    return _xtts.inference(
        text=text,
        language=language,
        gpt_cond_latent=gpt.to(dev),
        speaker_embedding=emb.to(dev),
        temperature=kw["temperature"],
        length_penalty=1.0,
        repetition_penalty=kw["repetition_penalty"],
        top_k=kw["top_k"],
        top_p=kw["top_p"],
        speed=speed,
        enable_text_splitting=True,
    )


def _trim_tail(wav: "np.ndarray", rate: int = 24000,
               thresh: float = 0.02, pad_s: float = 0.20) -> "np.ndarray":
    """Entfernt NUR führende/abschließende Stille (RMS-basiert). Kein Schnitt an
    Innenlücken — XTTS setzt lange Pausen mitten in den Satz, die von einem
    Halluzinations-Schwanz nicht sicher zu unterscheiden sind; ein Lücken-Schnitt
    würde echten Text kappen. Ein evtl. Plapper-Schwanz bleibt lieber stehen, als
    dass ein Spruch zerhackt wird."""
    if wav.size == 0:
        return wav
    frame = max(1, int(0.02 * rate))
    n = wav.size // frame
    if n == 0:
        return wav
    blk = wav[:n * frame].reshape(n, frame)
    env = np.sqrt((blk.astype(np.float64) ** 2).mean(axis=1))
    speech = env > thresh
    if not speech.any():
        return wav
    first = int(np.argmax(speech))
    last  = n - 1 - int(np.argmax(speech[::-1]))
    start = max(0, first * frame - int(pad_s * rate))
    end   = min(wav.size, (last + 1) * frame + int(pad_s * rate))
    return wav[start:end]


def _synth_to_wav_bytes(text: str, language: str, speed: float,
                        speaker: str = "default", params=None) -> bytes:
    _load_model()
    import torch

    use_cuda = _COMPUTE_CUDA and torch.cuda.is_available()

    if _ONDEMAND and use_cuda:
        # Modell nur für diese Synthese auf die GPU schieben, danach VRAM freigeben.
        try:
            _xtts.to("cuda")
            try:
                out = _infer("cuda", text, language, speed, speaker, params)
            finally:
                _xtts.to("cpu")
                torch.cuda.empty_cache()
        except (torch.cuda.OutOfMemoryError, RuntimeError) as e:
            if isinstance(e, torch.cuda.OutOfMemoryError) or "out of memory" in str(e).lower():
                log.warning("GPU belegt/OOM — weiche für diese Ansage auf CPU aus")
                try:
                    _xtts.to("cpu")
                except Exception:
                    pass
                torch.cuda.empty_cache()
                out = _infer("cpu", text, language, speed, speaker, params)
            else:
                raise
    elif use_cuda:
        out = _infer("cuda", text, language, speed, speaker, params)
    else:
        out = _infer("cpu", text, language, speed, speaker, params)

    wav   = np.asarray(out["wav"], dtype=np.float32)
    wav   = _trim_tail(wav, rate=24000)
    pcm16 = (np.clip(wav, -1.0, 1.0) * 32767.0).astype("<i2")
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(24000)
        wf.writeframes(pcm16.tobytes())
    return buf.getvalue()


async def handle_tts(request: web.Request) -> web.Response:
    text = ""
    language = DEF_LANG
    speed = 1.0
    speaker = "default"

    if request.content_type and "application/json" in request.content_type:
        data = await request.json()
        text     = (data.get("text") or "").strip()
        language = (data.get("language") or DEF_LANG).strip()
        speaker  = (data.get("speaker") or "default").strip()
        try:
            speed = float(data.get("speed") or 1.0)
        except (TypeError, ValueError):
            speed = 1.0
    else:
        data = await request.post()
        text     = (data.get("text") or "").strip()
        language = (data.get("language") or DEF_LANG).strip()
        speaker  = (data.get("speaker") or "default").strip()
        try:
            speed = float(data.get("speed") or 1.0)
        except (TypeError, ValueError):
            speed = 1.0

    if not text:
        return web.json_response({"error": "kein Text"}, status=400)
    if speaker != "default" and not SPEAKER_RE.match(speaker):
        return web.json_response({"error": "ungültiger Sprecher-Name"}, status=400)
    if (not _speaker_wav(speaker).exists() and _xtts is not None
            and _builtin_latents(speaker) is None):
        return web.json_response(
            {"error": f"Sprecher '{speaker}' hat kein Stimm-Sample"}, status=404)
    if len(text) > 1000:
        text = text[:1000]
    speed = max(0.5, min(2.0, speed))

    t0 = time.time()
    # Niedrige Prioritaet (z.B. Home Assistant): erst starten, wenn der Server
    # frei ist, damit FRN nie hinter einer HA-Anfrage in der Schlange steht.
    params = None
    if request.headers.get("X-Priority", "").lower() == "low":
        if isinstance(data, dict) or hasattr(data, "get"):
            lim = {"temperature": (0.1, 1.0), "repetition_penalty": (1.0, 10.0), "top_p": (0.1, 1.0), "top_k": (1, 100)}
            params = {}
            for k, (lo, hi) in lim.items():
                try:
                    v = float(data.get(k)) if data.get(k) not in (None, "") else None
                except (TypeError, ValueError):
                    v = None
                if v is not None:
                    v = max(lo, min(hi, v)); params[k] = int(v) if k == "top_k" else v
        warte_bis = time.time() + 20
        while _synth_lock.locked():
            if time.time() > warte_bis:
                return web.json_response({"error": "belegt"}, status=503,
                                         headers={"Retry-After": "5"})
            await asyncio.sleep(0.15)
        if len(text) > 300:
            text = text[:300]
    try:
        async with _synth_lock:
            loop = asyncio.get_running_loop()
            wav_bytes = await loop.run_in_executor(
                None, _synth_to_wav_bytes, text, language, speed, speaker, params
            )
    except Exception as e:
        log.exception("TTS-Fehler")
        return web.json_response({"error": str(e)}, status=500)

    elapsed = time.time() - t0
    log.info("Synthese %.1fs (%d Zeichen, Sprecher %s): %s",
             elapsed, len(text), speaker, text[:60])
    return web.Response(
        body=wav_bytes,
        content_type="audio/wav",
        headers={"X-Synth-Seconds": f"{elapsed:.2f}"},
    )


async def handle_speaker_upload(request: web.Request) -> web.Response:
    """Stimm-Sample für einen Sprecher hochladen (roher WAV-Body).

    Ersetzt ein evtl. vorhandenes Sample und invalidiert den Latents-Cache.
    """
    # Optionaler Schluessel: der Dienst lauscht auf 0.0.0.0, ohne ihn konnte
    # jeder im Netz fremde Stimmen ersetzen (2026-10-19 Review-Fund)
    if UPLOAD_TOKEN and request.headers.get("X-Voice-Token", "") != UPLOAD_TOKEN:
        return web.json_response({"error": "forbidden"}, status=403)
    name = request.match_info["name"].strip().lower()
    if not SPEAKER_RE.match(name):
        return web.json_response({"error": "ungültiger Sprecher-Name"}, status=400)
    # "default" ist reserviert -- _speaker_wav() gibt fuer diesen Namen immer
    # REF_WAV zurueck, ein hierueber hochgeladenes Sample wuerde also nie
    # gelesen, die eigene Stimme des Users still ignoriert (2026-08-19
    # Review-Fund; SPEAKER_RE selbst laesst "default" als Namen durch).
    if name == "default":
        return web.json_response({"error": "'default' ist reserviert"}, status=400)
    body = await request.read()
    if len(body) < 40000:   # < ~1 s bei 24 kHz s16 — sicher zu kurz
        return web.json_response({"error": "Sample zu kurz"}, status=400)
    dest = SPEAKER_DIR / f"{name}.wav"
    tmp  = SPEAKER_DIR / f"_{name}.tmp"
    loop = asyncio.get_running_loop()
    # Blockierendes Disk-I/O (bis zu 32MB) nicht direkt auf dem Event-Loop --
    # sonst stehen waehrend eines grossen Uploads alle anderen Requests
    # (inkl. /health) still (2026-08-19 Review-Fund).
    await loop.run_in_executor(None, tmp.write_bytes, body)
    try:
        with wave.open(str(tmp), "rb") as wf:
            dur = wf.getnframes() / wf.getframerate()
    except Exception:
        tmp.unlink(missing_ok=True)
        return web.json_response({"error": "kein gültiges WAV"}, status=400)
    if dur < 5.0:
        tmp.unlink(missing_ok=True)
        return web.json_response(
            {"error": f"Sample zu kurz ({dur:.1f}s) — mindestens 5 s"}, status=400)
    # Versionsnummer statt Sperre: eine gerade laufende Synthese, die noch die
    # alte Probe gelesen hat, legt ihr Ergebnis dann nicht mehr im Cache ab.
    # Unter _synth_lock zu warten dauerte bei langer Synthese ueber 30 s, und
    # der TX-Server meldete einen Fehler, obwohl die Probe ankam (2026-10-19).
    tmp.replace(dest)
    _sample_nr[name] = _sample_nr.get(name, 0) + 1
    _latents.pop(name, None)   # Cache invalidieren → nächste Synthese rechnet neu
    log.info("Sprecher '%s': neues Sample gespeichert (%.1fs)", name, dur)
    return web.json_response({"ok": True, "speaker": name,
                              "duration_s": round(dur, 1)})


async def handle_speakers_list(request: web.Request) -> web.Response:
    speakers = ["default"] + sorted(
        p.stem for p in SPEAKER_DIR.glob("*.wav")
        if not p.name.startswith("_") and SPEAKER_RE.match(p.stem)
        and p != Path(REF_WAV)
    )
    builtin = []
    if _xtts is not None:
        sm = getattr(_xtts, "speaker_manager", None)
        if sm is not None and getattr(sm, "speakers", None):
            builtin = sorted(n.lower().replace(" ", "_") for n in sm.speakers)
    return web.json_response({"speakers": speakers, "builtin": builtin})


async def handle_health(request: web.Request) -> web.Response:
    ref_ok = Path(REF_WAV).exists()
    # "loaded": False ist waehrend des normalen Warmup-Fensters kurz nach dem
    # Start erwartet, kein Fehlerzustand -- deshalb NICHT Teil des HTTP-
    # Status. Fehlendes REF_WAV dagegen ist eine echte Fehlkonfiguration,
    # die Docker's HEALTHCHECK (curl -sf, prueft nur den Statuscode) bisher
    # nie sah, weil hier immer 200 zurueckkam (2026-08-19 Review-Fund).
    return web.json_response({
        "status": "ok" if ref_ok else "no_ref",
        "engine": "xtts_v2",
        "device": DEVICE,
        "ref":    REF_WAV,
        "loaded": _xtts is not None,
        "busy":   _synth_lock.locked(),
    }, status=200 if ref_ok else 503)


async def _warmup(app):
    # Modell im Hintergrund vorladen, damit die erste echte Anfrage schnell ist
    def _warm():
        _load_model()
        try:
            _get_latents("default")
        except Exception:
            log.warning("Default-Latents nicht vorberechenbar (kein REF_WAV?)")

    async def _bg():
        try:
            await asyncio.get_running_loop().run_in_executor(None, _warm)
        except Exception:
            log.exception("Warmup fehlgeschlagen")
    app["warmup"] = asyncio.create_task(_bg())


app = web.Application(client_max_size=32 * 1024 * 1024)
# ── Stueckweise Ausgabe (2026-09-27) ─────────────────────────────────────
# Der erste Ton kommt nach ~0,5 s statt erst nach der ganzen Synthese (1,8 bis
# 5,6 s gemessen) -- damit ist XTTS beim Sendebeginn so schnell wie Piper.
# Antwort: rohes PCM, 16 Bit mono, 24 kHz, stueckweise (chunked).
# Laengenbremse statt _trim_tail: XTTS haengt an kurze Saetze gern Gebrabbel
# an ("Ja, bin da, was gibt's?" ergab einmal 6,9 s statt ~2 s); am ganzen
# Stueck konnte man das hinterher abschneiden, beim Streamen nicht.
STREAM_SEK_JE_ZEICHEN = 0.09
STREAM_SEK_GRUNDZEIT  = 1.5


def _stream_arbeit(text, language, speed, speaker, abgabe, fertig):
    """Laeuft im Executor-Thread: erzeugt Stuecke und reicht sie per
    abgabe(bytes) weiter; fertig(fehler_oder_None) am Ende."""
    fehler = None
    try:
        _load_model()
        import torch
        use_cuda = _COMPUTE_CUDA and torch.cuda.is_available()
        dev = "cuda" if use_cuda else "cpu"
        if _ONDEMAND and use_cuda:
            _xtts.to("cuda")
        try:
            gpt, emb = _get_latents(speaker)
            grenze = int(24000 * (STREAM_SEK_GRUNDZEIT + STREAM_SEK_JE_ZEICHEN * len(text)) / speed)
            n = 0
            for chunk in _xtts.inference_stream(
                    text, language, gpt.to(dev), emb.to(dev),
                    stream_chunk_size=20, temperature=0.6, length_penalty=1.0,
                    repetition_penalty=3.0, top_k=50, top_p=0.85, speed=speed,
                    enable_text_splitting=True):
                a = chunk.detach().float().cpu().numpy().ravel()
                if n + a.size > grenze:
                    a = a[:max(0, grenze - n)]
                if a.size:
                    abgabe((np.clip(a, -1.0, 1.0) * 32767.0).astype("<i2").tobytes())
                n += a.size
                if n >= grenze:
                    log.info("Stream: Laengenbremse bei %.1fs gegriffen", n / 24000)
                    break
        finally:
            if _ONDEMAND and use_cuda:
                _xtts.to("cpu")
                torch.cuda.empty_cache()
    except Exception as e:
        fehler = e
    fertig(fehler)


async def handle_tts_stream(request: web.Request) -> web.StreamResponse:
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"error": "JSON erwartet"}, status=400)
    text     = (data.get("text") or "").strip()[:1000]
    language = (data.get("language") or DEF_LANG).strip()
    speaker  = (data.get("speaker") or "default").strip()
    try:
        speed = max(0.5, min(2.0, float(data.get("speed") or 1.0)))
    except (TypeError, ValueError):
        speed = 1.0
    if not text:
        return web.json_response({"error": "kein Text"}, status=400)
    if speaker != "default" and not SPEAKER_RE.match(speaker):
        return web.json_response({"error": "ungültiger Sprecher-Name"}, status=400)
    if (not _speaker_wav(speaker).exists() and _xtts is not None
            and _builtin_latents(speaker) is None):
        return web.json_response(
            {"error": f"Sprecher '{speaker}' hat kein Stimm-Sample"}, status=404)

    loop = asyncio.get_running_loop()
    q: asyncio.Queue = asyncio.Queue()
    abgabe = lambda b: loop.call_soon_threadsafe(q.put_nowait, b)
    fertig = lambda f: loop.call_soon_threadsafe(q.put_nowait, ("ENDE", f))
    resp = web.StreamResponse(headers={"Content-Type": "audio/L16; rate=24000; channels=1",
                                       "X-Sample-Rate": "24000"})
    t0 = time.time()
    erst = None
    async with _synth_lock:
        await resp.prepare(request)
        arbeit = loop.run_in_executor(None, _stream_arbeit, text, language, speed,
                                      speaker, abgabe, fertig)
        try:
            while True:
                item = await q.get()
                if isinstance(item, tuple) and item and item[0] == "ENDE":
                    if item[1] is not None:
                        log.warning("Stream-Synthese fehlgeschlagen: %s", item[1])
                    break
                if erst is None:
                    erst = time.time() - t0
                await resp.write(item)
        finally:
            await arbeit
    await resp.write_eof()
    log.info("Stream-Synthese: erster Ton nach %.2fs, fertig nach %.1fs (%d Zeichen, Sprecher %s)",
             erst or -1, time.time() - t0, len(text), speaker)
    return resp


app.router.add_post("/tts_stream",      handle_tts_stream)
app.router.add_post("/tts",             handle_tts)
app.router.add_get ("/health",          handle_health)
app.router.add_post("/speaker/{name}",  handle_speaker_upload)
app.router.add_get ("/speakers",        handle_speakers_list)
app.on_startup.append(_warmup)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT, access_log=None)
