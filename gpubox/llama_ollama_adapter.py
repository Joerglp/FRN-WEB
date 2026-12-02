"""Ollama inference compatibility for Gemma/Aura on llama.cpp router mode.

No model-management operations: keep_alive does not control the fixed server.
Streaming tool arguments are assembled before emitting an Ollama tool_call.
"""
import asyncio
import base64
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

UPSTREAM = os.getenv("LLAMA_BRIDGE_UPSTREAM", "http://127.0.0.1:11438")
MODEL = os.getenv("LLAMA_BRIDGE_MODEL", "gemma4:latest")
CONTEXT = int(os.getenv("LLAMA_BRIDGE_CONTEXT", "97280"))
THINKING = os.getenv("LLAMA_BRIDGE_THINK", "")
MODEL_DETAILS = {
    "gemma4:latest": {"format": "gguf", "family": "gemma4", "families": ["gemma4"],
                      "parameter_size": "11.9B", "quantization_level": "Q4_K_M"},
    "aura-medium:latest": {"format": "gguf", "family": "gemma4", "families": ["gemma4"],
                           "parameter_size": "11B", "quantization_level": "Q4_K_M"},
    "mellum21:latest": {"format": "gguf", "family": "mellum", "families": ["mellum"],
                         "parameter_size": "12B", "quantization_level": "Q4_K_M"},
}
MODEL_ALIASES = {"gemma4": "gemma4:latest", "gemma4:latest": "gemma4:latest",
                 "aura-medium": "aura-medium:latest", "aura-medium:latest": "aura-medium:latest",
                 "mellum21": "mellum21:latest", "mellum21:latest": "mellum21:latest"}
MODEL_BACKEND_IDS = {"gemma4:latest": "gemma4", "aura-medium:latest": "aura-medium",
                     "mellum21:latest": "mellum21"}
MODEL_IDS = tuple(MODEL_DETAILS)
TIMEOUT = httpx.Timeout(600, connect=5)


class BadRequest(ValueError):
    pass


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def tool_calls(calls):
    result = []
    for index, call in enumerate(calls or []):
        fn = call.get("function", {})
        args = fn.get("arguments", {})
        if isinstance(args, str):
            args = json.loads(args or "{}")
        if not isinstance(args, dict) or not fn.get("name"):
            raise ValueError("Backend returned invalid tool arguments")
        result.append({"function": {"index": index, "name": fn["name"], "arguments": args}})
    return result


def chat_messages(source):
    if not isinstance(source, list):
        raise BadRequest("messages must be an array")
    result, pending = [], []
    for i, item in enumerate(source):
        if not isinstance(item, dict) or item.get("role") not in {"system", "user", "assistant", "tool"}:
            raise BadRequest("Invalid message role")
        message = {"role": item["role"], "content": item.get("content", "")}
        if not isinstance(message["content"], str):
            raise BadRequest("Ollama message content must be text")
        if item.get("thinking"):
            message["reasoning_content"] = item["thinking"]
        if item.get("images"):
            if item["role"] != "user" or not isinstance(item["images"], list):
                raise BadRequest("images must be an array on a user message")
            content = [{"type": "text", "text": message["content"]}]
            for img in item["images"]:
                if not isinstance(img, str):
                    raise BadRequest("images must contain base64 strings")
                try:
                    head = base64.b64decode(img[:32], validate=True)
                except (ValueError, TypeError) as exc:
                    raise BadRequest("Invalid base64 image") from exc
                mime = "image/png" if head.startswith(b"\x89PNG") else "image/jpeg"
                if head.startswith(b"RIFF"):
                    mime = "image/webp"
                if head.startswith(b"GIF"):
                    mime = "image/gif"
                content.append({"type": "image_url", "image_url": {"url": f"data:{mime};base64,{img}"}})
            message["content"] = content
        if item.get("tool_calls"):
            message["tool_calls"] = []
            for j, call in enumerate(item["tool_calls"]):
                fn = call.get("function", {})
                if not fn.get("name") or not isinstance(fn.get("arguments", {}), dict):
                    raise BadRequest("Tool call requires name and arguments object")
                ident = call.get("id") or f"call_{i}_{j}"
                pending.append((ident, fn["name"]))
                message["tool_calls"].append({"id": ident, "type": "function", "function": {
                    "name": fn["name"], "arguments": json.dumps(fn.get("arguments", {}), ensure_ascii=False)}})
        if item["role"] == "tool":
            match = next((p for p in pending if (not item.get("tool_call_id") or p[0] == item["tool_call_id"])
                          and (not item.get("tool_name") or p[1] == item["tool_name"])), None)
            if match is None:
                raise BadRequest("Tool result has no matching preceding tool call")
            message["tool_call_id"] = match[0]
            pending.remove(match)
        result.append(message)
    return result


def translate(payload, generate=False):
    if not isinstance(payload, dict):
        raise BadRequest("JSON body must be an object")
    if generate and payload.get("tools"):
        raise BadRequest("Tool calls require /api/chat, not /api/generate")
    if not generate and any(key in payload for key in ("prompt", "system", "images", "raw")):
        raise BadRequest("Use messages for /api/chat; prompt/system/images/raw belong to /api/generate")
    if generate and "messages" in payload:
        raise BadRequest("Use prompt for /api/generate")
    if not isinstance(payload.get("raw", False), bool):
        raise BadRequest("raw must be a boolean")
    requested = payload.get("model", MODEL)
    if requested not in MODEL_ALIASES:
        raise BadRequest(f"Model {requested!r} is unavailable; choose one of: {', '.join(MODEL_IDS)}")
    model = MODEL_ALIASES[requested]
    opts = payload.get("options") or {}
    if not isinstance(opts, dict):
        raise BadRequest("options must be an object")
    for key in ("context", "suffix", "template", "logprobs", "top_logprobs"):
        if payload.get(key):
            raise BadRequest(f"{key} is not supported by this compatibility endpoint")
    if str(payload.get("keep_alive", "")) in {"0", "0s", "0m"}:
            raise BadRequest("keep_alive=0 cannot unload a model; model lifetime is managed by the llama.cpp router")
    allowed = {"model", "messages", "prompt", "system", "images", "raw", "stream", "keep_alive",
               "think", "tools", "format", "options", "context", "suffix", "template",
               "logprobs", "top_logprobs"}
    if set(payload) - allowed:
        raise BadRequest("Unsupported fields: " + ", ".join(sorted(set(payload) - allowed)))
    fixed = {"num_batch": 512}
    mapping = {"num_predict": "max_tokens", "temperature": "temperature", "top_p": "top_p",
               "top_k": "top_k", "min_p": "min_p", "seed": "seed", "stop": "stop",
               "repeat_penalty": "repeat_penalty", "repeat_last_n": "repeat_last_n",
               "presence_penalty": "presence_penalty", "frequency_penalty": "frequency_penalty"}
    if not isinstance(payload.get("stream", True), bool):
        raise BadRequest("stream must be a boolean")
    out = {"model": MODEL_BACKEND_IDS[model], "stream": payload.get("stream", True), "cache_prompt": True}
    for key, value in opts.items():
        # Context is selected when llama-server starts; ignore client-side hints.
        if key == "num_ctx":
            continue
        if key in fixed:
            if value != fixed[key]:
                raise BadRequest(f"{key} is fixed at {fixed[key]} on this server")
        elif key in mapping:
            if key == "num_predict" and value == -1:
                continue
            if key == "num_predict" and (not isinstance(value, int) or value < 1):
                raise BadRequest("num_predict must be positive or -1")
            out[mapping[key]] = value
        else:
            raise BadRequest(f"Unsupported option {key}; backend settings are fixed by its service")
    raw = generate and payload.get("raw", False)
    if raw:
        if any(payload.get(key) for key in ("system", "images", "tools", "think", "format")):
            raise BadRequest("raw generation cannot be combined with system/images/tools/think/format")
        out["prompt"] = payload.get("prompt", "")
        if not isinstance(out["prompt"], str):
            raise BadRequest("prompt must be text")
    else:
        source = payload.get("messages", [])
        if generate:
            source = []
            if payload.get("system"):
                source.append({"role": "system", "content": payload["system"]})
            source.append({"role": "user", "content": payload.get("prompt", ""), "images": payload.get("images", [])})
        out["messages"] = chat_messages(source)
        if "think" in payload:
            if not isinstance(payload["think"], bool):
                raise BadRequest("Gemma thinking must be true or false")
            out["chat_template_kwargs"] = {"enable_thinking": payload["think"], "thinking": payload["think"]}
        elif model == "mellum21:latest":
            out["chat_template_kwargs"] = {"enable_thinking": False, "thinking": False}
        if payload.get("tools"):
            out["tools"] = payload["tools"]
        fmt = payload.get("format")
        if fmt == "json":
            out["response_format"] = {"type": "json_object"}
        elif isinstance(fmt, dict) and fmt:
            out["response_format"] = {"type": "json_schema", "json_schema": {"name": "response", "schema": fmt, "strict": True}}
        elif fmt not in (None, "", {}):
            raise BadRequest("format must be 'json' or a JSON schema object")
    if out["stream"]:
        out["stream_options"] = {"include_usage": True}
    return ("/v1/completions" if raw else "/v1/chat/completions"), out, model


def metrics(data, started):
    usage, timings = data.get("usage") or {}, data.get("timings") or {}
    result = {"total_duration": time.perf_counter_ns() - started}
    for source, dest in (("prompt_tokens", "prompt_eval_count"), ("completion_tokens", "eval_count")):
        if source in usage:
            result[dest] = usage[source]
    cache = (usage.get("prompt_tokens_details") or {}).get("cached_tokens", timings.get("cache_n"))
    if cache is not None:
        result["prompt_eval_cached_count"] = cache
    for source, dest in (("prompt_ms", "prompt_eval_duration"), ("predicted_ms", "eval_duration")):
        if source in timings:
            result[dest] = int(timings[source] * 1_000_000)
    return result


def packet(model, generate, content="", thinking="", calls=None, done=False):
    data = {"model": model, "created_at": now(), "done": done}
    if generate:
        data["response"] = content
        if thinking:
            data["thinking"] = thinking
    else:
        data["message"] = {"role": "assistant", "content": content}
        if thinking:
            data["message"]["thinking"] = thinking
        if calls:
            data["message"]["tool_calls"] = calls
    return data


def ndjson(obj):
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode()


def create_app(enter_guard=None, leave_guard=None):
    app = FastAPI(title="BUV Ollama to llama.cpp bridge")
    # Router mode is configured to keep at most one model resident in VRAM.
    # Serialize the full request/stream so a model switch cannot interrupt a response.
    model_lock = asyncio.Lock()

    def model_entry(model):
        return {"name": model, "model": model, "details": MODEL_DETAILS[model]}

    @asynccontextmanager
    async def guard():
        entered = False
        try:
            if enter_guard:
                # Shield setup so a client disconnect cannot strand Whisper stopped.
                task = asyncio.create_task(asyncio.to_thread(enter_guard))
                try:
                    entered = bool(await asyncio.shield(task))
                except asyncio.CancelledError:
                    entered = bool(await task)
                    raise
            yield
        finally:
            if entered and leave_guard:
                await asyncio.to_thread(leave_guard)

    async def ready():
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                r = await client.get(UPSTREAM + "/health")
                return r.status_code == 200
        except httpx.HTTPError:
            return False

    @app.get("/health")
    async def health():
        ok = await ready()
        return JSONResponse({"status": "ok" if ok else "backend_unavailable", "models": list(MODEL_IDS),
                             "context_length": CONTEXT}, status_code=200 if ok else 503)

    @app.get("/api/version")
    async def version():
        return {"version": "0.0.1", "backend": "llama.cpp-compatibility-bridge"}

    @app.get("/api/tags")
    async def tags():
        return {"models": [model_entry(model) for model in MODEL_IDS]}

    @app.get("/api/ps")
    async def ps():
        if not await ready():
            return {"models": []}
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                response = await client.get(UPSTREAM + "/models")
            response.raise_for_status()
            entries = response.json().get("data", [])
            loaded = {str(entry.get("id", "")).casefold() for entry in entries
                      if (entry.get("status") or {}).get("value") in {"loaded", "sleeping"}}
            return {"models": [dict(model_entry(model), context_length=CONTEXT)
                               for model in MODEL_IDS if MODEL_BACKEND_IDS[model].casefold() in loaded]}
        except (httpx.HTTPError, ValueError, AttributeError):
            return {"models": []}

    @app.post("/api/show")
    async def show(request: Request):
        try:
            body = await request.json()
            requested = body.get("model", body.get("name", MODEL))
            if requested not in MODEL_ALIASES:
                return JSONResponse({"error": "Model not found"}, status_code=404)
        except (ValueError, AttributeError):
            return JSONResponse({"error": "Invalid JSON object"}, status_code=400)
        model = MODEL_ALIASES[requested]
        details = MODEL_DETAILS[model]
        return {"details": details, "capabilities": ["completion", "tools", "vision"],
                "parameters": f"num_ctx {CONTEXT}", "model_info": {"general.architecture": "gemma4", "gemma4.context_length": CONTEXT}}

    async def upstream_error(response):
        try:
            body = response.json()
            error = body.get("error", body)
            message = error.get("message", str(error)) if isinstance(error, dict) else str(error)
        except ValueError:
            message = f"llama-server returned HTTP {response.status_code}"
        return JSONResponse({"error": message}, status_code=response.status_code)

    async def infer(request, generate):
        started = time.perf_counter_ns()
        try:
            payload = await request.json()
            path, body, model = translate(payload, generate)
        except (ValueError, TypeError, AttributeError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        if not await ready():
            return JSONResponse({"error": "llama.cpp is not running. Activate llama test mode on PC-KI."}, status_code=503)

        async def stream():
            finish, calls, last, complete = None, {}, {}, False
            try:
                async with model_lock, guard(), httpx.AsyncClient(timeout=TIMEOUT) as client:
                    async with client.stream("POST", UPSTREAM + path, json=body) as response:
                        if response.status_code >= 400:
                            await response.aread()
                            error = await upstream_error(response)
                            yield error.body + b"\n"
                            return
                        async for line in response.aiter_lines():
                            if not line.startswith("data:"):
                                continue
                            raw = line[5:].strip()
                            if raw == "[DONE]":
                                complete = True
                                break
                            event = json.loads(raw)
                            if event.get("error"):
                                raise ValueError("Backend reported a streaming error")
                            for key in ("usage", "timings"):
                                if event.get(key):
                                    last[key] = event[key]
                            for choice in event.get("choices", []):
                                delta = choice.get("delta") or {}
                                text = delta.get("content") or choice.get("text") or ""
                                thought = delta.get("reasoning_content") or delta.get("reasoning") or ""
                                if text or thought:
                                    yield ndjson(packet(model, generate, text, thought))
                                for call in delta.get("tool_calls", []):
                                    index = call.get("index", 0)
                                    target = calls.setdefault(index, {"function": {"name": "", "arguments": ""}})["function"]
                                    fn = call.get("function", {})
                                    target["name"] += fn.get("name") or ""
                                    args = fn.get("arguments", "")
                                    target["arguments"] += args if isinstance(args, str) else json.dumps(args)
                                finish = choice.get("finish_reason") or finish
                        if not complete or not finish:
                            raise ValueError("Backend stream ended before completion")
                        if calls:
                            yield ndjson(packet(model, generate, calls=tool_calls([calls[i] for i in sorted(calls)])))
                        final = packet(model, generate, done=True)
                        final.update(metrics(last, started))
                        final["done_reason"] = "length" if finish == "length" else "stop"
                        yield ndjson(final)
            except (httpx.HTTPError, ValueError, TypeError) as exc:
                yield ndjson({"error": "llama.cpp stream failed: " + type(exc).__name__})

        if body["stream"]:
            return StreamingResponse(stream(), media_type="application/x-ndjson", headers={"X-Accel-Buffering": "no"})
        try:
            async with model_lock, guard(), httpx.AsyncClient(timeout=TIMEOUT) as client:
                response = await client.post(UPSTREAM + path, json=body)
            if response.status_code >= 400:
                return await upstream_error(response)
            result = response.json()
            choice = result["choices"][0]
            msg = choice.get("message") or {}
            data = packet(model, generate, msg.get("content") or choice.get("text") or "",
                          msg.get("reasoning_content") or msg.get("reasoning") or "",
                          tool_calls(msg.get("tool_calls")), done=True)
            data["done_reason"] = "length" if choice.get("finish_reason") == "length" else "stop"
            data.update(metrics(result, started))
            return data
        except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as exc:
            return JSONResponse({"error": "llama.cpp request failed: " + type(exc).__name__}, status_code=502)

    @app.post("/api/chat")
    async def chat(request: Request):
        return await infer(request, False)

    @app.post("/api/generate")
    async def generate(request: Request):
        return await infer(request, True)

    @app.get("/v1/models")
    async def models():
        return {"object": "list", "data": [
            {"id": model, "object": "model", "owned_by": "buv-llama"} for model in MODEL_IDS]}

    @app.post("/v1/chat/completions")
    async def openai_chat(request: Request):
        try:
            body = await request.json()
            if not isinstance(body, dict) or body.get("model") not in MODEL_ALIASES:
                raise BadRequest("Choose one of: " + ", ".join(MODEL_IDS))
            model = MODEL_ALIASES[body["model"]]
            if not isinstance(body.get("stream", False), bool):
                raise BadRequest("stream must be a boolean")
            # Engine lifetime and context size belong to the fixed systemd service.
            if any(key in body for key in ("num_ctx", "options", "keep_alive")):
                raise BadRequest("Use Ollama options on /api/chat; this is the OpenAI-compatible endpoint")
            request_think = body.pop("think", None)
            if request_think is None and THINKING.lower() in {"true", "false"}:
                request_think = THINKING.lower() == "true"
            if request_think is not None:
                if not isinstance(request_think, bool):
                    raise BadRequest("think must be a boolean")
                template_kwargs = body.get("chat_template_kwargs", {})
                if not isinstance(template_kwargs, dict):
                    raise BadRequest("chat_template_kwargs must be an object")
                template_kwargs = dict(template_kwargs)
                template_kwargs["enable_thinking"] = request_think
                template_kwargs["thinking"] = request_think
                body["chat_template_kwargs"] = template_kwargs
            body["model"] = MODEL_BACKEND_IDS[model]
        except (ValueError, TypeError) as exc:
            return JSONResponse({"error": {"message": str(exc)}}, status_code=400)
        if not await ready():
            return JSONResponse({"error": {"message": "llama.cpp test mode is inactive"}}, status_code=503)
        if body.get("stream"):
            async def passthrough():
                try:
                    async with model_lock, guard(), httpx.AsyncClient(timeout=TIMEOUT) as client:
                        async with client.stream("POST", UPSTREAM + "/v1/chat/completions", json=body) as response:
                            if response.status_code >= 400:
                                await response.aread()
                                error = await upstream_error(response)
                                yield b"data: " + error.body + b"\n\n"
                                return
                            async for chunk in response.aiter_bytes():
                                yield chunk
                except httpx.HTTPError:
                    yield b'data: {"error":{"message":"Backend stream failed"}}\n\n'
            return StreamingResponse(passthrough(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})
        try:
            async with model_lock, guard(), httpx.AsyncClient(timeout=TIMEOUT) as client:
                response = await client.post(UPSTREAM + "/v1/chat/completions", json=body)
            return Response(response.content, status_code=response.status_code, media_type="application/json")
        except httpx.HTTPError:
            return JSONResponse({"error": {"message": "Backend request failed"}}, status_code=502)

    @app.api_route("/{path:path}", methods=["GET", "POST", "DELETE"])
    async def unsupported(path: str):
        return JSONResponse({"error": f"/{path} is not implemented; model management remains in Ollama"}, status_code=501)

    return app
