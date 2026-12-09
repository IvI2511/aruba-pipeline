"""Cliente HTTP de la API del cliente, robusto y respetuoso, que guarda cada respuesta original en la capa raw.

- Tiempo de espera por petición (`timeout`) y pausa fija entre peticiones (no satura la API).
- Reintentos con espera progresiva (exponencial con un poco de azar y un tope) ante errores de red, 429 y 5xx.
  Con 429 o 503 respeta la cabecera Retry-After si viene. Los 4xx restantes (400, 401, 404, 422) no se reintentan:
  repetir la misma petición daría el mismo error.
- Cada respuesta (también las de error) se guarda tal cual, comprimida, en
  data/raw/api/<recurso>/ejecucion=<id>/<n>.json.gz junto con sus metadatos de ingesta: ejecución, endpoint, URL,
  parámetros, código HTTP, fecha de extracción, duración y número de registros.
"""
from __future__ import annotations

import gzip
import json
import random
import time
from pathlib import Path

import requests

from . import config as C

REINTENTABLES = {429, 500, 502, 503, 504}


def sin_eventos(*_a, **_k) -> None:
    """Emisor vacío: sin panel no se registra el progreso."""


class ErrorAPI(Exception):
    def __init__(self, mensaje: str, status: int | None = None, cuerpo=None):
        super().__init__(mensaje)
        self.status, self.cuerpo = status, cuerpo


class ClienteAPI:
    def __init__(self, ejecucion_id: str, base: str = C.API_BASE, raw: Path = C.RAW_API, timeout: float = C.TIMEOUT_S,
                 reintentos: int = C.REINTENTOS, pausa: float = C.PAUSA_S, espera_base: float = C.ESPERA_BASE_S,
                 espera_max: float = C.ESPERA_MAX_S, sesion=None, dormir=time.sleep, azar=random.random, log=None, emitir=None):
        self.ejecucion_id, self.base, self.raw = ejecucion_id, base.rstrip("/"), raw
        self.timeout, self.reintentos, self.pausa = timeout, reintentos, pausa
        self.espera_base, self.espera_max = espera_base, espera_max
        self.s = sesion or requests.Session()
        self.dormir, self.azar, self.log = dormir, azar, log
        self.emitir = emitir or sin_eventos  # eventos para el panel
        self.peticiones = self.reintentos_hechos = self.errores = 0
        self._n: dict[str, int] = {}

    def espera(self, intento: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                return min(self.espera_max, float(retry_after))
            except ValueError:
                pass
        return min(self.espera_max, self.espera_base * 2 ** intento) * (1 + 0.25 * self.azar())

    def get(self, ruta: str, recurso: str, **params):
        url = f"{self.base}/{ruta.lstrip('/')}"
        params = {k: v for k, v in params.items() if v is not None}
        ultimo = None
        for intento in range(self.reintentos + 1):
            t0 = time.perf_counter()
            self.peticiones += 1
            try:
                r = self.s.get(url, params=params, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as e:
                ultimo = ErrorAPI(f"{type(e).__name__} en {ruta}: {e}")
                retry_after = None
            else:
                seg = time.perf_counter() - t0
                try:
                    cuerpo = r.json()
                except ValueError:
                    cuerpo = r.text
                n = self._guardar(recurso, ruta, url, params, r.status_code, cuerpo, seg)
                self.emitir("peticion", recurso=recurso, endpoint=ruta, status=r.status_code, segundos=round(seg, 3), n=n)
                if r.status_code == 200:
                    self.dormir(self.pausa)
                    return cuerpo
                ultimo = ErrorAPI(f"HTTP {r.status_code} en {ruta} {params}", r.status_code, cuerpo)
                if r.status_code not in REINTENTABLES:
                    self.errores += 1
                    raise ultimo
                retry_after = r.headers.get("Retry-After")
            if intento == self.reintentos:
                break
            espera = self.espera(intento, retry_after)
            self.reintentos_hechos += 1
            self.emitir("reintento", recurso=recurso, endpoint=ruta, intento=intento + 1, espera=round(espera, 2),
                        error=str(ultimo)[:160])
            if self.log:
                self.log.warning("   reintento %s/%s de %s en %.1f s: %s", intento + 1, self.reintentos, ruta, espera, ultimo)
            self.dormir(espera)
        self.errores += 1
        raise ErrorAPI(f"agotados {self.reintentos} reintentos: {ultimo}", getattr(ultimo, "status", None))

    def _guardar(self, recurso, ruta, url, params, status, cuerpo, segundos):
        n = self._n[recurso] = self._n.get(recurso, 0) + 1
        carpeta = self.raw / recurso.replace("/", "_") / f"ejecucion={self.ejecucion_id}"
        carpeta.mkdir(parents=True, exist_ok=True)
        if isinstance(cuerpo, list):
            registros = len(cuerpo)
        elif isinstance(cuerpo, dict) and isinstance(cuerpo.get("items"), list):
            registros = len(cuerpo["items"])
        else:
            registros = 1 if status == 200 else 0
        sobre = {"ejecucion_id": self.ejecucion_id, "recurso": recurso, "endpoint": ruta, "url": url, "params": params,
                 "status": status, "extraido_utc": C.ahora_utc().isoformat(), "segundos": round(segundos, 3),
                 "n_registros": registros, "cuerpo": cuerpo}
        with gzip.open(carpeta / f"{n:05d}.json.gz", "wt", encoding="utf-8") as f:
            json.dump(sobre, f, ensure_ascii=False)
        return registros
