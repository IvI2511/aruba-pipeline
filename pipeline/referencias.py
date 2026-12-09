"""Referencias geográficas que necesita la limpieza (problemas 9 y 19 de la Fase 1), calculadas en Python.

- eventos_tierra: si cada evento cae dentro de la isla (polígono de la costa de OpenStreetMap, data/externos/
  osm_costa_aruba.json). Spark no trae operaciones geométricas, así que se calcula aquí con shapely.
- estaciones_relieve: altitud del terreno en la posición de cada estación (rejilla de elevación de
  data/externos/elevacion_grid.json), para comparar con la altitud declarada.
Se escriben en data/externos/ref_*.parquet: bronce las ingiere como cualquier otra fuente (origen "interno").
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from . import config as C

EXT = C.RAIZ / "data" / "externos"


def isla(ext: Path = EXT):
    import shapely  # noqa: F401
    from shapely.geometry import LineString
    from shapely.ops import linemerge, polygonize, unary_union
    costa = json.loads((ext / "osm_costa_aruba.json").read_text(encoding="utf-8"))
    lineas = [LineString([(p["lon"], p["lat"]) for p in w["geometry"]]) for w in costa["elements"]]
    return max(polygonize(linemerge(unary_union(lineas))), key=lambda p: p.area)


def calcular(aterrizaje: Path = C.DATA_API, ext: Path = EXT) -> dict:
    import shapely
    ev = pd.read_parquet(aterrizaje / "events.parquet", columns=["id", "latitude", "longitude"])
    tierra = shapely.contains_xy(isla(ext), ev.longitude.to_numpy(), ev.latitude.to_numpy())
    pd.DataFrame({"evento_id": ev.id, "en_tierra": tierra}).to_parquet(ext / "ref_eventos_tierra.parquet", index=False)
    est = pd.read_parquet(aterrizaje / "stations.parquet", columns=["id", "code", "latitude", "longitude", "elevation_m"])
    g = json.loads((ext / "elevacion_grid.json").read_text(encoding="utf-8"))
    lats, lons = np.array(g["lats"]), np.array(g["lons"])
    E = np.array(g["elev"]).reshape(len(lats), len(lons))
    relieve = [float(E[np.abs(lats - la).argmin(), np.abs(lons - lo).argmin()]) for la, lo in zip(est.latitude, est.longitude)]
    pd.DataFrame({"estacion_id": est.id, "elevacion_relieve_m": np.round(relieve, 0)}).to_parquet(
        ext / "ref_estaciones_relieve.parquet", index=False)
    return {"eventos": len(ev), "en_el_mar": int((~tierra).sum()), "estaciones": len(est)}
