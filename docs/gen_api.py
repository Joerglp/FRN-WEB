#!/usr/bin/env python3
"""Erzeugt docs/API.md: alle HTTP-/WebSocket-Routen aus frn_tx_server.py (add_get/add_post/...),
mit der ersten Zeile des Handler-Docstrings und dem Zugriffsniveau (Admin/Login/offen).
Aufruf: python3 docs/gen_api.py"""
import ast, re, datetime
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent
src = (ROOT / "frn_tx_server.py").read_text(encoding="utf-8")
tree = ast.parse(src)
doc, adminfn = {}, set()
for n in ast.walk(tree):
    if isinstance(n, (ast.AsyncFunctionDef, ast.FunctionDef)):
        d = ast.get_docstring(n) or ""
        doc[n.name] = d.strip().splitlines()[0] if d.strip() else ""
        body = ast.get_source_segment(src, n) or ""
        if "_require_admin" in body[:600]: adminfn.add(n.name)
rows = []
for n in ast.walk(tree):
    if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in ("add_get", "add_post", "add_put", "add_delete", "add_route"):
        a = n.args
        if n.func.attr == "add_route" and len(a) >= 3: m, path, h = a[0].value, a[1], a[2]
        elif len(a) >= 2: m, path, h = n.func.attr[4:].upper(), a[0], a[1]
        else: continue
        if not isinstance(path, ast.Constant): continue
        hn = h.attr if isinstance(h, ast.Attribute) else getattr(h, "id", "?")
        zug = "Admin" if (hn in adminfn or "/admin/" in path.value) else ("Login" if path.value.startswith("/api/") else "offen/Seite")
        rows.append((path.value, m, zug, hn, doc.get(hn, "")))
rows.sort()
out = [f"# HTTP-API des TX-Servers\n\n*Automatisch erzeugt mit `python3 docs/gen_api.py` (Stand {datetime.date.today():%d.%m.%Y}), {len(rows)} Routen.*\nAnmeldung: Token im Header/Query (Login über `/api/login`); „Admin“ braucht ein Admin-Konto (`_require_admin`). Einstellungsschlüssel: siehe `EINSTELLUNGEN.md`.\n",
       "| Pfad | Methode | Zugriff | Handler | Zweck |", "|---|---|---|---|---|"]
for p, m, z, h, d in rows:
    out.append(f"| `{p}` | {m} | {z} | `{h}` | {d.replace('|','\\|')} |")
(ROOT / "docs" / "API.md").write_text("\n".join(out) + "\n", encoding="utf-8")
print(len(rows), "Routen")
