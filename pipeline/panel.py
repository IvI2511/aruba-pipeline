"""Panel web local del pipeline: `python -m pipeline panel` y se abre http://127.0.0.1:8770.

Muestra la carga en vivo (lee los eventos que cada ejecución escribe en lago/_control/progreso/<id>.jsonl), deja
lanzar y detener ejecuciones y reproducir ejecuciones pasadas. Solo escucha en 127.0.0.1; las órdenes (POST) exigen la
cabecera X-Panel, que una página de otro sitio no puede mandar sin permiso (CORS), así que no se pueden disparar desde
fuera. Sin dependencias: http.server de la biblioteca estándar y una página HTML con su JS y su CSS.
"""
from __future__ import annotations

import json
import mimetypes
import os
import subprocess
import sys
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from . import config as C
from .control import MarcasAgua, leer_ejecuciones

ESTATICOS = Path(__file__).with_name("panel")
PROGRESO = C.CONTROL / "progreso"
OPCIONES = {"--sin-extraccion", "--sin-mysql", "--demo", "--semilla-fase1", "--web"}


class Lanzador:
    """Una ejecución a la vez, lanzada desde el panel."""

    def __init__(self):
        self.proc: subprocess.Popen | None = None
        self.cerrojo = threading.Lock()

    def corriendo(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def lanzar(self, modo: str, opciones: list[str]) -> dict:
        if modo not in ("completo", "incremental"):
            return {"ok": False, "error": "modo no válido"}
        opciones = [o for o in opciones if o in OPCIONES]
        with self.cerrojo:
            if self.corriendo():
                return {"ok": False, "error": "ya hay una ejecución en curso"}
            C.LOGS.mkdir(parents=True, exist_ok=True)
            salida = open(C.LOGS / "panel_ultima_salida.txt", "w", encoding="utf-8")
            flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
            self.proc = subprocess.Popen([sys.executable, "-m", "pipeline", modo, *opciones], cwd=C.RAIZ, stdout=salida,
                                         stderr=subprocess.STDOUT, env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                                         creationflags=flags)
            return {"ok": True, "pid": self.proc.pid, "orden": " ".join(["python -m pipeline", modo, *opciones])}

    def detener(self) -> dict:
        if not self.corriendo():
            return {"ok": False, "error": "no hay ninguna ejecución en curso"}
        if sys.platform == "win32":  # también los procesos hijos (Spark, Java)
            subprocess.run(["taskkill", "/PID", str(self.proc.pid), "/T", "/F"], capture_output=True)
        else:
            self.proc.terminate()
        return {"ok": True}


def ejecuciones() -> list[dict]:
    registradas = {e["ejecucion_id"]: e for e in leer_ejecuciones()}
    salida = []
    for f in sorted(PROGRESO.glob("*.jsonl"), reverse=True):
        eid = f.stem
        e = registradas.get(eid, {})
        salida.append({"ejecucion_id": eid, "modo": e.get("modo", eid.split("-")[-1]), "estado": e.get("estado", "en_curso_o_cortada"),
                       "segundos": e.get("segundos"), "inicio_utc": e.get("inicio_utc"), "demo": bool(e.get("opciones", {}).get("demo")),
                       "con_eventos": True})
    for eid, e in sorted(registradas.items(), reverse=True):
        if not (PROGRESO / f"{eid}.jsonl").exists():
            salida.append({"ejecucion_id": eid, "modo": e["modo"], "estado": e["estado"], "segundos": e.get("segundos"),
                           "inicio_utc": e.get("inicio_utc"), "demo": False, "con_eventos": False})
    return salida


def leer_eventos(eid: str, desde: int) -> tuple[list[dict], bool]:
    f = PROGRESO / f"{Path(eid).name}.jsonl"
    if not f.exists():
        return [], True
    eventos, fin = [], False
    for linea in f.read_text(encoding="utf-8").splitlines():
        try:
            ev = json.loads(linea)
        except json.JSONDecodeError:  # la última línea puede estar a medio escribir
            continue
        if ev["tipo"] == "ejecucion_fin":
            fin = True
        if ev["seq"] > desde:
            eventos.append(ev)
    return eventos, fin


def resumen() -> dict:
    cat_f, mod_f = C.RAIZ / "lago" / "_catalogo.json", C.RAIZ / "lago" / "_modelo.json"
    capas = {}
    if cat_f.exists():
        for t in json.loads(cat_f.read_text(encoding="utf-8"))["tablas"].values():
            c = capas.setdefault(t["capa"], {"tablas": 0, "filas": 0})
            c["tablas"] += 1
            c["filas"] += t["filas"]
    modelo = json.loads(mod_f.read_text(encoding="utf-8"))["tablas"] if mod_f.exists() else {}
    marcas = MarcasAgua().datos
    codigos = {}
    if (C.DATA_API / "stations.parquet").exists():
        import pandas as pd
        codigos = dict(pd.read_parquet(C.DATA_API / "stations.parquet", columns=["id", "code"]).values)

    def nombre(recurso):
        if recurso.startswith("readings:"):
            return "lecturas · " + codigos.get(recurso.split(":", 1)[1], recurso[9:17])
        return {"events": "eventos"}.get(recurso, recurso)
    return {"capas": capas, "hechos": sum(t.startswith("hecho_") for t in modelo), "dimensiones": sum(t.startswith("dim_") for t in modelo),
            "marcas": [{"recurso": k, "nombre": nombre(k), **v} for k, v in sorted(marcas.items(), key=lambda kv: nombre(kv[0]))], "api": C.API_HOST}


def manejador(lanzador: Lanzador):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _json(self, obj, st=200):
            cuerpo = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(st)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path == "/api/actual":
                actual = PROGRESO / "actual.json"
                eid = json.loads(actual.read_text(encoding="utf-8"))["ejecucion_id"] if actual.exists() else None
                return self._json({"ejecucion_id": eid, "corriendo": lanzador.corriendo()})
            if u.path == "/api/eventos":
                ev, fin = leer_eventos(q.get("id", ""), int(q.get("desde", 0)))
                return self._json({"eventos": ev, "fin": fin})
            if u.path == "/api/ejecuciones":
                return self._json(ejecuciones())
            if u.path == "/api/resumen":
                return self._json(resumen())
            archivo = ESTATICOS / ("index.html" if u.path in ("/", "") else Path(u.path).name)
            if not archivo.is_file():
                return self._json({"error": "no existe"}, 404)
            datos = archivo.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", (mimetypes.guess_type(archivo.name)[0] or "text/plain") + "; charset=utf-8")
            self.send_header("Content-Length", str(len(datos)))
            self.end_headers()
            self.wfile.write(datos)

        def do_POST(self):
            if self.headers.get("X-Panel") != "1":
                return self._json({"error": "falta la cabecera X-Panel"}, 403)
            n = int(self.headers.get("Content-Length", 0) or 0)
            cuerpo = json.loads(self.rfile.read(n) or b"{}")
            if self.path == "/api/ejecutar":
                return self._json(lanzador.lanzar(cuerpo.get("modo", ""), cuerpo.get("opciones", [])))
            if self.path == "/api/detener":
                return self._json(lanzador.detener())
            return self._json({"error": "no existe"}, 404)

    return H


def servir(puerto: int = 8770, abrir: bool = True) -> int:
    srv = ThreadingHTTPServer(("127.0.0.1", puerto), manejador(Lanzador()))
    url = f"http://127.0.0.1:{puerto}/"
    print(f"Panel del pipeline en {url}  (Ctrl+C para cerrarlo)")
    if abrir:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0
