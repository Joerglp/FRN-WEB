#!/usr/bin/env python3
"""Entrauscht Funkaufnahmen fuer die Archiv-Wiedergabe (nur zum Anhoeren, nicht fuer Whisper).
POST /denoise  Body: WAV  ->  Antwort: WAV (8 kHz mono, entrauscht und angehoben)
GET  /health
arnndn rechnet mit 48 kHz; ohne die Umrechnung kommt fast Stille heraus (02.12.)."""
import subprocess, os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
MODEL = os.path.expanduser("~/models/rnn_std.rnnn")
FILTER = f"aresample=48000,arnndn=m={MODEL},loudnorm=I=-18:TP=-2:LRA=11,aresample=8000"
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        self.send_response(200 if self.path == "/health" else 404); self.end_headers()
        if self.path == "/health": self.wfile.write(b"ok")
    def do_POST(self):
        if self.path != "/denoise":
            self.send_response(404); self.end_headers(); return
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0 or n > 50_000_000:
            self.send_response(400); self.end_headers(); return
        data = self.rfile.read(n)
        try:
            p = subprocess.run(["ffmpeg", "-loglevel", "error", "-i", "pipe:0", "-af", FILTER,
                                "-ac", "1", "-ar", "8000", "-f", "wav", "pipe:1"],
                               input=data, capture_output=True, timeout=60)
        except Exception:
            self.send_response(500); self.end_headers(); return
        if p.returncode != 0 or len(p.stdout) < 100:
            self.send_response(500); self.end_headers(); return
        self.send_response(200); self.send_header("Content-Type", "audio/wav")
        self.send_header("Content-Length", str(len(p.stdout))); self.end_headers()
        self.wfile.write(p.stdout)
if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(sys.argv[1]) if len(sys.argv) > 1 else 9007), H).serve_forever()
