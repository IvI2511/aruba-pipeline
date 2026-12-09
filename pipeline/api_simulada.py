"""API simulada que se comporta como la del cliente (lo visto en la Fase 1): la usan las pruebas y el modo demo
(`python -m pipeline incremental --demo`), para ver la extracción funcionando sin VPN.

- /api/v1/stations, /pois, /roads: paginadas con limit/offset -> {items, total, has_more}
- /api/v1/pois/types, /roads/types: listas
- /api/v1/events y /api/v1/stations/{id}/readings: con from/to (ambos incluidos) y limit; devuelven como mucho
  `limit` filas, de la más reciente a la más antigua, y nada posterior al "ahora" del servidor
- /api/v1/events/{id}: un evento
`ahora` se puede mover (para simular el paso del tiempo), `fallar` mete errores 503 antes de responder y
`fallar_cada` devuelve un 503 cada N peticiones (para ver los reintentos en el panel).
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

INICIO = datetime(2026, 1, 1, tzinfo=timezone.utc)
Z = "%Y-%m-%dT%H:%M:%SZ"


class Estado:
    def __init__(self, ahora: datetime, estaciones: list[dict] | None = None, fallar_cada: int = 0):
        self.ahora = ahora
        self.estaciones = estaciones or [{"id": f"st-{i}", "code": f"WS-{i:02d}", "name": f"Estación {i}", "latitude": 12.5,
                                          "longitude": -70.0, "elevation_m": 5.0, "district": "Oranjestad", "is_active": True}
                                         for i in (1, 2)]
        self.fallar = 0          # cuántas respuestas 503 dar antes de volver a responder bien
        self.fallar_cada = fallar_cada
        self.n = 0
        self.peticiones: list[str] = []
        self.eventos = {}
        t, k = INICIO, 0
        while t < INICIO + timedelta(days=400):  # un evento cada 6 horas; los últimos, abiertos 3 días
            k += 1
            self.eventos[f"ev-{k}"] = {"id": f"ev-{k}", "type": "accident", "severity": "low", "title": "t", "description": "d",
                                      "latitude": 12.5, "longitude": -70.0, "radius_m": 50, "geometry": None, "road_id": None,
                                      "started_at": t.strftime(Z), "resolved_at": (t + timedelta(days=3)).strftime(Z),
                                      "kafka_published": False}
            t += timedelta(hours=6)

    def lecturas(self, est: str, desde: datetime, hasta: datetime):
        t = max(desde, INICIO)
        t = t + timedelta(minutes=(-t.minute) % 5, seconds=-t.second)
        while t <= hasta:
            yield {"id": f"{est}-{t.strftime('%Y%m%d%H%M')}", "station_id": est, "timestamp": t.strftime(Z),
                   "temperature_c": 28.0, "humidity_pct": 75.0, "wind_speed_kmh": 20.0, "wind_direction_deg": 90,
                   "pressure_hpa": 1012.0, "precipitation_mm": 0.0, "visibility_km": 10.0, "uv_index": 5.0}
            t += timedelta(minutes=5)


def servidor(estado: Estado):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _r(self, st, obj, cab=None):
            self.send_response(st)
            self.send_header("Content-Type", "application/json")
            for k, v in (cab or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(json.dumps(obj).encode())

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            estado.peticiones.append(self.path)
            estado.n += 1
            if estado.fallar_cada and estado.n % estado.fallar_cada == 0:
                estado.fallar = max(estado.fallar, 1)
            if estado.fallar:
                estado.fallar -= 1
                return self._r(503, {"detail": "ocupado"}, {"Retry-After": "0"})
            ruta = u.path.removeprefix("/api/v1")
            if ruta in ("/stations", "/pois", "/roads"):
                datos = estado.estaciones if ruta == "/stations" else [{"id": f"{ruta[1:]}-{i}", "name": "x", "type": "a"} for i in range(5)]
                lim, off = int(q.get("limit", 20)), int(q.get("offset", 0))
                return self._r(200, {"items": datos[off:off + lim], "total": len(datos), "has_more": off + lim < len(datos)})
            if ruta in ("/pois/types", "/roads/types"):
                return self._r(200, [{"value": "a", "label": "A"}])
            if ruta.startswith("/events/"):
                ev = estado.eventos.get(ruta.split("/")[-1])
                return self._r(200, ev) if ev else self._r(404, {"detail": "not found"})
            if ruta == "/events" or ruta.endswith("/readings"):
                ini = datetime.fromisoformat(q["from"]).replace(tzinfo=timezone.utc)
                fin = min(datetime.fromisoformat(q["to"]).replace(tzinfo=timezone.utc), estado.ahora)
                lim = min(int(q.get("limit", 1000)), 10000)
                if ruta == "/events":
                    filas = [e for e in estado.eventos.values()
                             if ini <= datetime.strptime(e["started_at"], Z).replace(tzinfo=timezone.utc) <= fin]
                    filas.sort(key=lambda e: e["started_at"], reverse=True)
                else:
                    filas = sorted(estado.lecturas(ruta.split("/")[2], ini, fin), key=lambda x: x["timestamp"], reverse=True)
                return self._r(200, filas[:lim])
            return self._r(404, {"detail": "no existe"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
