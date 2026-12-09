"""Pruebas de las funciones de transformación: cuarentena, deduplicado, rangos y la tabla de trazabilidad.

Las de Spark necesitan Java 17 o 21 (las salta si no lo encuentran)."""
import json
import shutil
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
sys.path.insert(0, str(RAIZ / "scripts"))
from pipeline import reglas as R  # noqa: E402


# ---------------- trazabilidad (sin Spark) ----------------
def test_cada_problema_de_la_fase1_tiene_regla():
    assert sorted(R.PROBLEMAS) == list(range(1, 22))
    sin_regla = [f["problema"] for f in R.tabla_trazabilidad() if not f["reglas"]]
    assert sin_regla == []


def test_las_reglas_apuntan_a_problemas_que_existen_y_tienen_accion_valida():
    for rid, (problemas, tabla, accion, desc, donde) in R.REGLAS.items():
        assert set(problemas) <= set(R.PROBLEMAS), rid
        assert accion in {"cuarentena", "bandera", "corrección", "documentación"}, rid
        assert desc and donde and tabla


def test_las_reglas_usadas_en_plata_estan_en_el_catalogo():
    import re
    texto = (RAIZ / "scripts" / "21_lago_plata.py").read_text(encoding="utf-8")
    usadas = set(re.findall(r'"([RVC][0-9]{2})"', texto))
    assert usadas and usadas <= set(R.REGLAS)


# ---------------- Spark ----------------
@pytest.fixture(scope="module")
def spark():
    if not shutil.which("java"):
        pytest.skip("sin Java no hay Spark")
    import lago_comun as L
    s = L.sesion_spark("pruebas-reglas", memoria="1g")
    yield s
    s.stop()


def test_separar_manda_a_cuarentena_con_motivo_y_fila_original(spark):
    spark.createDataFrame(
        [("a", 12.5, -70.0, "2026-01-01T10:00:00Z", "2026-01-01T11:00:00Z"),
         ("b", 40.0, -70.0, "2026-01-01T10:00:00Z", "2026-01-01T11:00:00Z"),      # fuera de la isla
         ("c", 12.5, -70.0, "2026-01-01T10:00:00Z", "2026-01-01T09:00:00Z"),      # fin antes del inicio
         ("d", None, -70.0, "2026-01-01T10:00:00Z", None)],                        # sin coordenadas
        "id string, latitude double, longitude double, started_at string, resolved_at string").createOrReplaceTempView("ev")
    ok, q = R.separar(spark, "ev", "eventos", "id", [
        ("R09", "latitude IS NULL OR NOT (latitude BETWEEN 12.4 AND 12.64 AND longitude BETWEEN -70.08 AND -69.85)"),
        ("R11", "CAST(resolved_at AS TIMESTAMP) < CAST(started_at AS TIMESTAMP)")])
    assert [r.id for r in ok.collect()] == ["a"]
    filas = {r.clave: r for r in q.collect()}
    assert {k: v.regla_id for k, v in filas.items()} == {"b": "R09", "c": "R11", "d": "R09"}
    assert filas["c"].motivo == R.motivo("R11")
    assert json.loads(filas["b"].registro)["latitude"] == 40.0          # la fila original, entera
    assert ok.count() + q.count() == 4                                  # nada se pierde en silencio


def test_deduplicar_se_queda_la_ultima_y_manda_las_demas_a_cuarentena(spark):
    spark.createDataFrame(
        [("x1", "s1", "2026-10-31T10:00:00Z", 1, 20.0), ("x2", "s1", "2026-10-31T10:00:00Z", 2, 21.0),
         ("x3", "s1", "2026-10-31T10:05:00Z", 3, 22.0), ("x4", "s2", "2026-10-31T10:00:00Z", 4, 23.0)],
        "id string, station_id string, timestamp string, _fila long, temperature_c double").createOrReplaceTempView("lec")
    unicas, q = R.deduplicar(spark, "lec", "lecturas", "station_id, timestamp", "_fila DESC",
                             "concat(station_id, ' ', timestamp)", "R01")
    assert sorted(r.id for r in unicas.collect()) == ["x2", "x3", "x4"]   # de las repetidas gana la última
    (fila,) = q.collect()
    assert fila.regla_id == "R01" and json.loads(fila.registro)["id"] == "x1"


def test_rango_fisico_de_lecturas(spark):
    cols = list(R.RANGO_LECTURAS)
    buena = [28.0, 75.0, 20.0, 1012.0, 0.0, 10.0, 5.0]
    filas = [("ok", *buena), ("frio", 2.0, *buena[1:]), ("humedad", 28.0, 120.0, *buena[2:]), ("nulo", None, *buena[1:])]
    spark.createDataFrame(filas, "id string, " + ", ".join(f"{c} double" for c in cols)).createOrReplaceTempView("r")
    fuera = " OR ".join(f"{c} IS NULL OR NOT ({c} BETWEEN {a} AND {b})" for c, (a, b) in R.RANGO_LECTURAS.items())
    ok, q = R.separar(spark, "r", "lecturas", "id", [("R03", fuera)])
    assert [r.id for r in ok.collect()] == ["ok"] and q.count() == 3
