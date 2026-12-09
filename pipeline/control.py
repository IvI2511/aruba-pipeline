"""Control de ejecuciones: identificador, log, pasos con su duración y marcas de agua de la carga incremental.

- `Ejecucion`: cada corrida del pipeline tiene un id (`AAAAMMDDTHHMMSSZ-modo`), un log de texto en logs/<id>.log y, al
  cerrarse, una línea en lago/_control/ejecuciones.jsonl con inicio, fin, estado, cada paso (duración, filas,
  errores) y lo extraído por recurso. Ese archivo es el registro de ejecuciones que pide la Tarea 2.
- Progreso en vivo: cada ejecución escribe sus eventos (pasos, ventanas, peticiones, tablas, controles, líneas del
  log) en lago/_control/progreso/<id>.jsonl. Los lee el panel (python -m pipeline panel) para animar la carga y
  para reproducir ejecuciones pasadas.
- `MarcasAgua`: hasta qué instante se cargó cada recurso (eventos y las lecturas de cada estación). Se guardan en
  lago/_control/marcas_agua.json y solo avanzan cuando los datos ya están escritos en la zona de aterrizaje: si
  una ejecución falla a mitad, la siguiente vuelve a pedir desde la última marca confirmada (no hay huecos).
"""
from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from . import config as C


def _escribir_json(ruta: Path, obj) -> None:
    """Escritura atómica: a un temporal y después se reemplaza (un corte no deja el archivo a medias)."""
    ruta.parent.mkdir(parents=True, exist_ok=True)
    tmp = ruta.with_suffix(ruta.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, ruta)


class MarcasAgua:
    def __init__(self, ruta: Path | None = None):
        self.ruta = ruta or C.CONTROL / "marcas_agua.json"
        self.datos = json.loads(self.ruta.read_text(encoding="utf-8")) if self.ruta.exists() else {}

    def get(self, recurso: str) -> datetime | None:
        d = self.datos.get(recurso)
        return datetime.fromisoformat(d["hasta_utc"]) if d else None

    def set(self, recurso: str, hasta: datetime, ejecucion_id: str, filas: int) -> None:
        anterior = self.get(recurso)
        if anterior and hasta < anterior:  # una marca nunca retrocede
            return
        self.datos[recurso] = {"hasta_utc": hasta.isoformat(), "ejecucion_id": ejecucion_id, "filas_ultima_carga": filas,
                               "actualizada_utc": C.ahora_utc().isoformat()}

    def guardar(self) -> None:
        _escribir_json(self.ruta, self.datos)


class _LogAProgreso(logging.Handler):
    """Manda cada línea del log también al archivo de progreso (consola del panel)."""

    def __init__(self, ej: "Ejecucion"):
        super().__init__()
        self.ej = ej

    def emit(self, r):
        self.ej.emitir("log", nivel=r.levelname, texto=r.getMessage())


class Ejecucion:
    def __init__(self, modo: str, opciones: dict | None = None, raiz_control: Path | None = None,
                 raiz_logs: Path | None = None):
        self.inicio = C.ahora_utc()
        self.modo = modo
        self.id = f"{self.inicio.strftime('%Y%m%dT%H%M%SZ')}-{modo}"
        self.opciones = opciones or {}
        self.pasos: list[dict] = []
        self.extraccion: dict[str, dict] = {}
        self.errores: list[str] = []
        self.control = raiz_control or C.CONTROL
        self._seq, self._cerrojo = 0, threading.Lock()
        progreso = self.control / "progreso"
        progreso.mkdir(parents=True, exist_ok=True)
        self.archivo_progreso = progreso / f"{self.id}.jsonl"
        self._prog = open(self.archivo_progreso, "a", encoding="utf-8")
        _escribir_json(progreso / "actual.json", {"ejecucion_id": self.id})
        self.emitir("ejecucion_inicio", ejecucion_id=self.id, modo=modo, opciones=self.opciones)
        logs = raiz_logs or C.LOGS
        logs.mkdir(parents=True, exist_ok=True)
        self.archivo_log = logs / f"{self.id}.log"
        self.log = logging.getLogger(f"pipeline.{self.id}")
        self.log.setLevel(logging.INFO)
        self.log.propagate = False
        fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%S")
        for h in (logging.FileHandler(self.archivo_log, encoding="utf-8"), logging.StreamHandler(sys.stdout)):
            h.setFormatter(fmt)
            self.log.addHandler(h)
        self.log.addHandler(_LogAProgreso(self))
        self.log.info("ejecución %s (modo %s) opciones=%s", self.id, modo, self.opciones)

    def emitir(self, tipo: str, **datos) -> None:
        """Un evento de progreso (una línea JSON). Nunca rompe la ejecución si falla."""
        try:
            with self._cerrojo:
                self._seq += 1
                self._prog.write(json.dumps({"seq": self._seq, "t": time.time(), "tipo": tipo, **datos},
                                            ensure_ascii=False, default=str) + "\n")
                self._prog.flush()
        except (OSError, ValueError):
            pass

    @contextmanager
    def paso(self, nombre: str):
        """Registra un paso: inicio, fin, segundos, estado y el detalle que el código ponga en el dict devuelto."""
        detalle: dict = {}
        t0, inicio = time.perf_counter(), C.ahora_utc()
        self.log.info("── paso %s", nombre)
        self.emitir("paso_inicio", paso=nombre)
        estado = "ok"
        try:
            yield detalle
        except Exception as e:  # se anota y se propaga: el orquestador decide si sigue
            estado = "error"
            self.errores.append(f"{nombre}: {e}")
            self.log.error("paso %s falló: %s\n%s", nombre, e, traceback.format_exc())
            raise
        finally:
            seg = round(time.perf_counter() - t0, 1)
            self.pasos.append({"paso": nombre, "inicio_utc": inicio.isoformat(), "fin_utc": C.ahora_utc().isoformat(),
                               "segundos": seg, "estado": estado, **detalle})
            self.log.info("   %s: %s en %s s %s", nombre, estado, seg, detalle or "")
            self.emitir("paso_fin", paso=nombre, estado=estado, segundos=seg, detalle=detalle)

    def anotar_extraccion(self, recurso: str, peticiones: int, filas: int, nuevas: int, errores: int = 0, **extra):
        self.extraccion[recurso] = {"peticiones": peticiones, "filas_recibidas": filas, "filas_nuevas": nuevas,
                                    "errores": errores, **extra}
        self.emitir("extraccion_recurso", recurso=recurso, **self.extraccion[recurso])
        self.log.info("   extraído %s: %s peticiones, %s filas recibidas, %s nuevas%s", recurso, peticiones, filas, nuevas,
                      f", {errores} errores" if errores else "")

    def resumen(self, estado: str) -> dict:
        return {"ejecucion_id": self.id, "modo": self.modo, "opciones": self.opciones, "inicio_utc": self.inicio.isoformat(),
                "fin_utc": C.ahora_utc().isoformat(), "estado": estado,
                "segundos": round((C.ahora_utc() - self.inicio).total_seconds()), "pasos": self.pasos,
                "extraccion": self.extraccion, "errores": self.errores, "log": str(self.archivo_log.name)}

    def cerrar(self, estado: str) -> dict:
        r = self.resumen(estado)
        self.control.mkdir(parents=True, exist_ok=True)
        with open(self.control / "ejecuciones.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")
        _escribir_json(self.control / "ultima_ejecucion.json", r)
        self.log.info("fin de la ejecución %s: %s en %s s", self.id, estado, r["segundos"])
        self.emitir("ejecucion_fin", estado=estado, segundos=r["segundos"], errores=self.errores)
        self._prog.close()
        for h in list(self.log.handlers):
            h.close()
            self.log.removeHandler(h)
        return r


def leer_ejecuciones(raiz_control: Path | None = None) -> list[dict]:
    f = (raiz_control or C.CONTROL) / "ejecuciones.jsonl"
    if not f.exists():
        return []
    return [json.loads(x) for x in f.read_text(encoding="utf-8").splitlines() if x.strip()]
