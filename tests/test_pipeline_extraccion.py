"""Pruebas de la extracción del pipeline (sin VPN): ventanas, reintentos, capa raw, carga incremental y ciclo de vida."""
import gzip
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import config as C  # noqa: E402
from pipeline.api_simulada import Estado, servidor  # noqa: E402
from pipeline.api import ClienteAPI, ErrorAPI  # noqa: E402
from pipeline.control import Ejecucion, MarcasAgua, leer_ejecuciones  # noqa: E402
from pipeline.extraccion import abiertos, bajar_ventana, extraer, ventanas  # noqa: E402

UTC = timezone.utc


# ---------------- ventanas ----------------
def test_ventanas_contiguas_sin_huecos_ni_solapes():
    a, b = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 3, 5, 13, 7, tzinfo=UTC)
    vs = ventanas(a, b, timedelta(days=7))
    assert vs[0][0] == a and vs[-1][1] == b
    assert all(x[1] == y[0] for x, y in zip(vs, vs[1:]))          # el fin de una es el inicio de la siguiente
    assert all(x[0] < x[1] <= x[0] + timedelta(days=7) for x in vs)
    assert sum((y - x for x, y in vs), timedelta()) == b - a       # cubren el periodo exacto


def test_ventanas_vacias_y_tamano_invalido():
    a = datetime(2026, 1, 1, tzinfo=UTC)
    assert ventanas(a, a, timedelta(days=1)) == []
    assert ventanas(a, a - timedelta(days=1), timedelta(days=1)) == []
    with pytest.raises(ValueError):
        ventanas(a, a + timedelta(days=1), timedelta(0))


# ---------------- cliente: reintentos y capa raw ----------------
class Resp:
    def __init__(self, status, cuerpo, cab=None):
        self.status_code, self._c, self.headers = status, cuerpo, cab or {}

    def json(self):
        return self._c


class SesionGuionada:
    def __init__(self, guion):
        self.guion, self.llamadas = list(guion), 0

    def get(self, url, params=None, timeout=None):
        self.llamadas += 1
        x = self.guion.pop(0)
        if isinstance(x, Exception):
            raise x
        return x


def cliente(tmp_path, guion, **kw):
    esperas = []
    cli = ClienteAPI("prueba", base="http://x/api/v1", raw=tmp_path / "raw", sesion=SesionGuionada(guion), dormir=esperas.append,
                     azar=lambda: 0, pausa=0, espera_base=1, **kw)
    return cli, esperas


def test_reintenta_red_429_y_5xx_con_espera_progresiva(tmp_path):
    cli, esperas = cliente(tmp_path, [requests.ConnectionError("caída"), Resp(503, {}), Resp(429, {}, {"Retry-After": "7"}),
                                      Resp(200, [{"id": 1}])], reintentos=5)
    assert cli.get("/events", "events", limit=10) == [{"id": 1}]
    assert esperas[:3] == [1, 2, 7] and cli.reintentos_hechos == 3   # 1·2^0, 1·2^1 y lo que pide Retry-After


def test_no_reintenta_4xx_y_agota_reintentos(tmp_path):
    cli, esperas = cliente(tmp_path, [Resp(422, {"detail": "mal"})])
    with pytest.raises(ErrorAPI) as e:
        cli.get("/events", "events")
    assert e.value.status == 422 and cli.s.llamadas == 1 and not esperas
    cli, esperas = cliente(tmp_path, [Resp(500, {})] * 3, reintentos=2)
    with pytest.raises(ErrorAPI, match="agotados"):
        cli.get("/events", "events")
    assert cli.s.llamadas == 3


def test_guarda_cada_respuesta_con_metadatos(tmp_path):
    cli, _ = cliente(tmp_path, [Resp(503, {}), Resp(200, [{"id": 1}, {"id": 2}])])
    cli.get("/events", "events", **{"from": "2026-01-01T00:00:00", "to": "2026-01-02T00:00:00"})
    archivos = sorted((tmp_path / "raw" / "events" / "ejecucion=prueba").glob("*.json.gz"))
    assert len(archivos) == 2
    sobre = json.loads(gzip.open(archivos[1], "rt", encoding="utf-8").read())
    assert sobre["status"] == 200 and sobre["n_registros"] == 2 and sobre["ejecucion_id"] == "prueba"
    assert sobre["params"]["from"] == "2026-01-01T00:00:00" and sobre["endpoint"] == "/events" and "extraido_utc" in sobre


# ---------------- extracción contra la API falsa ----------------
@pytest.fixture
def api():
    est = Estado(datetime(2026, 3, 1, tzinfo=UTC))
    srv = servidor(est)
    yield est, f"http://127.0.0.1:{srv.server_address[1]}/api/v1"
    srv.shutdown()


def test_bajar_ventana_sigue_hacia_atras_si_llega_al_limite(api, tmp_path):
    est, base = api
    cli = ClienteAPI("p", base=base, raw=tmp_path / "raw", pausa=0)
    a, b = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 31, tzinfo=UTC)
    filas = bajar_ventana(cli, "/events", "events", "started_at", a, b, limite=25)
    esperados = [e for e in est.eventos.values() if a <= pd.Timestamp(e["started_at"]) < b]
    assert len(filas) == len(esperados) == 120                      # 4 al día × 30 días, en bloques de 25
    assert len({f["id"] for f in filas}) == len(filas)               # sin repetidos
    assert cli.peticiones > 4                                        # tuvo que paginar hacia atrás
    assert max(pd.Timestamp(f["started_at"]) for f in filas) < b     # b no se incluye (ventana semiabierta)


def ejecutar(modo, base, tmp_path, ahora, dias=10):
    ej = Ejecucion(modo, raiz_control=tmp_path / "control", raiz_logs=tmp_path / "logs")
    cli = ClienteAPI(ej.id, base=base, raw=tmp_path / "raw", pausa=0, espera_base=0)
    marcas = MarcasAgua(tmp_path / "control" / "marcas.json")
    r = extraer(ej, modo, cli=cli, marcas=marcas, hasta=ahora, dias_lecturas=dias, aterrizaje=tmp_path / "api")
    ej.cerrar("ok")
    return r, marcas


def test_incremental_sin_huecos_ni_solapes_y_ciclo_de_vida(api, tmp_path, monkeypatch):
    est, base = api
    monkeypatch.setattr(C, "VENTANA_EVENTOS", timedelta(days=20))
    t1 = est.ahora
    r1, m1 = ejecutar("completo", base, tmp_path, t1)
    ev1 = pd.read_parquet(tmp_path / "api" / "events.parquet")
    assert len(ev1) == 4 * 59                                      # ene + feb de 2026 (desde el primer evento)
    assert m1.get("events") == t1 and r1["readings"] == 2 * 10 * 288  # 2 estaciones × 10 días × 288 lecturas
    abiertos1 = abiertos(ev1, t1)
    assert len(abiertos1) == 11                                    # empezados en los últimos 3 días: siguen abiertos

    # pasa el tiempo: 2 días más, y la API da por resuelto antes de tiempo uno que seguía abierto
    est.ahora = t2 = t1 + timedelta(days=2)
    cambia = next(k for k, e in est.eventos.items() if e["started_at"] == "2026-02-28T12:00:00Z")
    est.eventos[cambia]["resolved_at"] = (t1 + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    est.peticiones.clear()
    r2, m2 = ejecutar("incremental", base, tmp_path, t2)
    pedidas_ev = [p for p in est.peticiones if p.startswith("/api/v1/events?")]
    assert len(pedidas_ev) == 1 and "from=2026-03-01T00%3A00%3A00" in pedidas_ev[0]   # empieza justo en la marca
    assert r2["events"] == 8 and r2["readings"] == 2 * 2 * 288                        # solo lo nuevo
    ev2 = pd.read_parquet(tmp_path / "api" / "events.parquet")
    assert len(ev2) == len(ev1) + 8 and ev2.id.is_unique
    lect = pd.read_parquet(tmp_path / "api" / "readings.parquet")
    assert lect.id.is_unique and len(lect) == 2 * 12 * 288
    # ciclo de vida: se volvió a pedir el detalle de los abiertos y quedó la versión corregida
    assert sum(p.startswith("/api/v1/events/ev-") for p in est.peticiones) == 3       # los 3 del 28/2 aún abiertos
    assert ev2.set_index("id").loc[cambia, "resolved_at"].startswith("2026-03-01T01:00")
    obs = pd.read_parquet(tmp_path / "api" / "eventos_observaciones.parquet")
    assert (obs.evento_id == cambia).sum() == 2                                       # dos observaciones: dos estados
    assert set(obs.origen) == {"lista", "detalle"}

    # repetir sin datos nuevos no cambia nada (idempotente)
    r3, _ = ejecutar("incremental", base, tmp_path, t2)
    assert r3["events"] == 0 and r3["readings"] == 0
    assert len(pd.read_parquet(tmp_path / "api" / "events.parquet")) == len(ev2)
    assert len(leer_ejecuciones(tmp_path / "control")) == 3


def test_soporta_errores_transitorios_de_la_api(api, tmp_path):
    est, base = api
    est.fallar = 2
    r, _ = ejecutar("completo", base, tmp_path, est.ahora, dias=2)
    assert r["reintentos"] == 2 and r["errores"] == 0
