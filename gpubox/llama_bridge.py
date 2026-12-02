#!/usr/bin/env python3
"""Ollama-kompatible Bruecke vor dem llama-server (gemma4, Port 11438).

Der Pi (und die Firma) sprechen Ollama-API (/api/chat, /api/generate, /api/tags, /api/ps);
diese Datei uebersetzt auf llama-server. Ersetzt den frueheren Host a2000_priority_guard.py,
dessen Whisper-Vorrang-Logik (Ports 11437/9010) nicht mehr gebraucht wird.
Port: Umgebungsvariable LLAMA_BRIDGE_PORT (Standard 11439); Kontext: LLAMA_BRIDGE_CONTEXT."""
import os
import uvicorn
from llama_ollama_adapter import create_app

if __name__ == "__main__":
    uvicorn.run(create_app(), host="0.0.0.0", port=int(os.getenv("LLAMA_BRIDGE_PORT", "11439")), log_level="info")
