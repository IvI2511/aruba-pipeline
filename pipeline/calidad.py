"""Calidad automatizada (Tarea 6): controles en cada carga e informe con métricas, comparado con la Fase 1.

Controles (cada uno da ok, fallo o aviso; un fallo marca la ejecución como fallida):
  completitud            columnas obligatorias sin nulos (plata y claves de los hechos)
  unicidad               claves de plata y claves declaradas de cada tabla del oro (lago/_modelo.json)
  rangos                 valores dentro de su rango físico o lógico (lecturas, duraciones, tiempos de llegada)
  integridad referencial cada clave foránea de un hecho existe en su dimensión
  recuentos              aterrizaje = bronce; bronce = plata + cuarentena; plata = oro
  integración            porcentaje de filas que cruzan con cada fuente externa (informativo)
Salida: informe/calidad/Informe_calidad.md (la última ejecución), lago/_control/calidad/<ejecucion>.json y
lago/_control/controles.jsonl (todas las ejecuciones; se carga en MySQL como ctl_control_calidad).
Se lee con pandas: el oro y la plata caben en memoria (≈ 1,3 M de lecturas por año).
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from . import config as C
from . import reglas as R

LAGO = C.RAIZ / "lago"


def leer(capa: str, tabla: str, columnas=None) -> pd.DataFrame:
    return pd.read_parquet(LAGO / capa / tabla, columns=columnas)


def ultima_carga(origen: str, tabla: str) -> pd.DataFrame:
    base = LAGO / "bronce" / origen / tabla
    ultima = max(p.name for p in base.iterdir() if p.name.startswith("fecha_ingesta="))
    return pd.read_parquet(base / ultima)


class Controles:
    def __init__(self):
        self.filas: list[dict] = []

    def add(self, tipo: str, tabla: str, control: str, ok: bool, valor, esperado="", aviso=False, detalle=""):
        res = "ok" if ok else ("aviso" if aviso else "fallo")
        self.filas.append({"tipo": tipo, "tabla": tabla, "control": control, "resultado": res, "valor": valor,
                           "esperado": esperado, "detalle": detalle})

    def info(self, tabla: str, control: str, valor, detalle=""):
        self.filas.append({"tipo": "integración", "tabla": tabla, "control": control, "resultado": "info", "valor": valor,
                           "esperado": "", "detalle": detalle})


def pct(a, b) -> float:
    return round(100 * a / b, 2) if b else 0.0


def ejecutar_controles() -> tuple[list[dict], dict]:
    c = Controles()
    modelo = json.loads((LAGO / "_modelo.json").read_text(encoding="utf-8"))["tablas"]
    ev = leer("plata", "eventos")
    lec = leer("plata", "lecturas")
    vias = leer("plata", "vias")
    est = leer("plata", "estaciones")
    cuar = leer("plata", "cuarentena", ["tabla", "regla_id", "motivo"])
    reglas = leer("plata", "calidad_reglas")
    oro = {t: leer("oro", t) for t in modelo}

    # completitud
    obligatorias = {"eventos": (ev, ["evento_id", "tipo", "severidad", "inicio_utc", "latitud", "longitud"]),
                    "lecturas": (lec, ["lectura_id", "estacion_id", "ts_utc", "temperatura_c", "humedad_pct", "viento_kmh",
                                       "presion_hpa", "lluvia_mm", "visibilidad_km", "uv"]),
                    "vias": (vias, ["via_id", "tipo_via", "limite_kmh"]), "estaciones": (est, ["estacion_id", "codigo"])}
    for t, (df, cols) in obligatorias.items():
        for col in cols:
            nulos = int(df[col].isna().sum())
            c.add("completitud", f"plata.{t}", f"{col} sin nulos", nulos == 0, nulos, 0)
    for t, meta in modelo.items():
        if t.startswith("hecho_"):
            nulos = int(oro[t][list(meta.get("fk", {}))].isna().sum().sum())
            c.add("completitud", f"oro.{t}", "claves foráneas sin nulos", nulos == 0, nulos, 0)

    # unicidad
    for t, df, k in [("eventos", ev, ["evento_id"]), ("lecturas", lec, ["estacion_id", "ts_utc"]), ("vias", vias, ["via_id"]),
                     ("estaciones", est, ["estacion_id"])]:
        rep = int(df.duplicated(k).sum())
        c.add("unicidad", f"plata.{t}", f"clave ({', '.join(k)}) única", rep == 0, rep, 0)
    for t, meta in modelo.items():
        rep = int(oro[t].duplicated(meta["pk"]).sum())
        c.add("unicidad", f"oro.{t}", f"clave ({', '.join(meta['pk'])}) única", rep == 0, rep, 0)

    # rangos
    nombres = {"temperature_c": "temperatura_c", "humidity_pct": "humedad_pct", "wind_speed_kmh": "viento_kmh",
               "pressure_hpa": "presion_hpa", "precipitation_mm": "lluvia_mm", "visibility_km": "visibilidad_km",
               "uv_index": "uv"}
    for api, col in nombres.items():
        a, b = R.RANGO_LECTURAS[api]
        fuera = int((~lec[col].between(a, b)).sum())
        c.add("rangos", "plata.lecturas", f"{col} entre {a} y {b}", fuera == 0, fuera, 0)
    lat0, lat1, lon0, lon1 = 12.40, 12.64, -70.08, -69.85
    fuera = int((~(ev.latitud.between(lat0, lat1) & ev.longitud.between(lon0, lon1))).sum())
    c.add("rangos", "plata.eventos", "coordenadas dentro de la isla", fuera == 0, fuera, 0)
    neg = int((ev.duracion_min < 0).sum())
    c.add("rangos", "plata.eventos", "duración ≥ 0", neg == 0, neg, 0)
    neg = int((oro["hecho_respuestas"].eta_min < 0).sum())
    c.add("rangos", "oro.hecho_respuestas", "tiempo de llegada ≥ 0", neg == 0, neg, 0)
    h = oro["hecho_lecturas_horarias"]
    mal = int((~h.n_lecturas.between(1, 12)).sum())
    c.add("rangos", "oro.hecho_lecturas_horarias", "entre 1 y 12 lecturas por hora (cada 5 min)", mal == 0, mal, "0")
    fut = int((pd.to_datetime(ev.inicio_utc, utc=True) > pd.Timestamp.now(tz="UTC")).sum())
    c.add("rangos", "plata.eventos", "ningún evento empieza en el futuro", fut == 0, fut, 0)

    # integridad referencial
    for t, meta in modelo.items():
        for fk, dim in meta.get("fk", {}).items():
            pk = modelo[dim]["pk"][0]
            huerf = int((~oro[t][fk].isin(oro[dim][pk])).sum())
            c.add("integridad referencial", f"oro.{t}", f"{fk} -> {dim}", huerf == 0, huerf, 0)

    # recuentos entre capas
    qn = cuar.groupby("tabla").size().to_dict()
    lect_fuente = "readings" if (C.DATA_API / "readings.parquet").exists() else "readings_365d"
    for api, plata, n_plata in [("events", "eventos", len(ev)), (lect_fuente, "lecturas", len(lec)), ("roads", "vias", len(vias))]:
        b = len(ultima_carga("api", api))
        if (C.DATA_API / f"{api}.parquet").exists():
            import pyarrow.parquet as pq
            a = pq.ParquetFile(C.DATA_API / f"{api}.parquet").metadata.num_rows
            c.add("recuentos", f"bronce.api.{api}", "aterrizaje = bronce (última carga)", a == b, b, a)
        q = qn.get(plata, 0)
        c.add("recuentos", f"plata.{plata}", "bronce = plata + cuarentena", b == n_plata + q, n_plata + q, b,
              detalle=f"{n_plata:,} en plata + {q:,} en cuarentena")
    c.add("recuentos", "oro.hecho_eventos", "plata.eventos = oro.hecho_eventos", len(oro["hecho_eventos"]) == len(ev),
          len(oro["hecho_eventos"]), len(ev))
    s = int(h.n_lecturas.sum())
    c.add("recuentos", "oro.hecho_lecturas_horarias", "suma de n_lecturas = plata.lecturas", s == len(lec), s, len(lec))
    estados = leer("plata", "eventos_estados", ["evento_id"])
    c.add("recuentos", "oro.hecho_eventos_estado", "plata.eventos_estados = oro.hecho_eventos_estado",
          len(oro["hecho_eventos_estado"]) == len(estados), len(oro["hecho_eventos_estado"]), len(estados))
    sin_estado = int((~ev.evento_id.isin(estados.evento_id)).sum())
    c.add("recuentos", "plata.eventos_estados", "cada evento tiene al menos un estado", sin_estado == 0, sin_estado, 0)

    # integración con fuentes externas: porcentaje que cruza
    clima = oro["hecho_clima_real_horario"]
    con_celda = h[h.estacion_sk.isin(clima.estacion_sk.unique())]
    cruza = con_celda.merge(clima[["estacion_sk", "fecha_sk", "hora_sk"]].drop_duplicates(), how="inner")
    c.info("oro.hecho_lecturas_horarias", "horas de estación con clima real (Open-Meteo) de su celda",
           pct(len(cruza), len(con_celda)), f"{len(cruza):,} de {len(con_celda):,} horas de las 6 estaciones con celda")
    vu = oro["hecho_vuelos"]
    c.info("oro.hecho_vuelos", "vuelos con aerolínea identificada", pct((vu.aerolinea_sk != -1).sum(), len(vu)), f"{len(vu):,} vuelos")
    c.info("oro.hecho_vuelos", "vuelos con aeropuerto de origen o destino", pct((vu.aeropuerto_sk != -1).sum(), len(vu)))
    cr = oro["hecho_escalas_cruceros"]
    c.info("oro.hecho_escalas_cruceros", "escalas con muelle identificado", pct((cr.muelle_sk != -1).sum(), len(cr)), f"{len(cr):,} escalas")
    he = oro["hecho_eventos"]
    c.info("oro.hecho_eventos", "eventos con tiempo de llegada calculado (red vial OSM)", pct(he.eta_min.notna().sum(), len(he)))
    c.info("oro.hecho_eventos", "eventos con estación meteorológica asignada", pct((he.estacion_sk != -1).sum(), len(he)))

    metricas = {"plata": {"eventos": len(ev), "lecturas": len(lec), "vias": len(vias), "estaciones": len(est)},
                "oro": {t: len(df) for t, df in oro.items()},
                "cuarentena": cuar.groupby(["tabla", "regla_id", "motivo"]).size().rename("filas").reset_index().to_dict("records"),
                "reglas": reglas.to_dict("records")}
    return c.filas, metricas


def comparar_fase1(reglas: pd.DataFrame) -> list[dict]:
    """Por cada problema de la Fase 1: filas entonces y qué hizo el pipeline ahora con cada regla."""
    salida = []
    for fila in R.tabla_trazabilidad():
        rs = reglas[reglas.regla_id.isin(fila["reglas"])]
        ahora = "; ".join(f"{r.regla_id}: {int(r.filas_afectadas):,} ({r.accion})".replace(",", ".") for r in rs.itertuples())
        salida.append({**fila, "ahora": ahora or "documentado (sin filas que tratar)"})
    return salida


def _fmt(v):
    if isinstance(v, float):
        return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    if isinstance(v, int):
        return f"{v:,}".replace(",", ".")
    return str(v)


def informe(ejecucion: dict, controles: list[dict], metricas: dict, salida: Path = C.INFORME_CALIDAD) -> Path:
    salida.mkdir(parents=True, exist_ok=True)
    reglas = pd.DataFrame(metricas["reglas"])
    fallos = [x for x in controles if x["resultado"] == "fallo"]
    L = [f"# Informe de calidad: ejecución {ejecucion.get('ejecucion_id', '?')}", "",
         "> Generado por `pipeline/calidad.py` al final de cada carga. No editar a mano.", "",
         f"- Modo: **{ejecucion.get('modo', '?')}** · inicio {ejecucion.get('inicio_utc', '?')} UTC",
         f"- Controles: **{sum(x['resultado'] == 'ok' for x in controles)} correctos**, "
         f"**{len(fallos)} fallidos**, {sum(x['resultado'] == 'aviso' for x in controles)} avisos, "
         f"{sum(x['resultado'] == 'info' for x in controles)} métricas de integración", ""]
    ext = ejecucion.get("extraccion", {})
    if ext:
        L += ["## Extracción", "", "| Recurso | Peticiones | Filas recibidas | Nuevas | Errores |", "|---|---:|---:|---:|---:|"]
        L += [f"| {k} | {_fmt(v.get('peticiones', 0))} | {_fmt(v.get('filas_recibidas', 0))} | {_fmt(v.get('filas_nuevas', 0))} | "
              f"{_fmt(v.get('errores', 0))} |" for k, v in ext.items()]
        L.append("")
    L += ["## Filas por capa", "", "| Tabla | Filas |", "|---|---:|"]
    L += [f"| plata.{k} | {_fmt(v)} |" for k, v in metricas["plata"].items()]
    L += [f"| oro.{k} | {_fmt(v)} |" for k, v in metricas["oro"].items()]
    L += ["", "## Cuarentena por motivo", "", "| Tabla | Regla | Motivo | Filas |", "|---|---|---|---:|"]
    L += [f"| {q['tabla']} | {q['regla_id']} | {q['motivo']} | {_fmt(int(q['filas']))} |" for q in metricas["cuarentena"]]
    if not metricas["cuarentena"]:
        L.append("| (vacía) | | | 0 |")
    L += ["", "## Antes y después: los problemas de la Fase 1", "",
          "| # | Dataset | Problema | Filas en la Fase 1 | Reglas | Qué hizo esta carga |", "|---:|---|---|---:|---|---|"]
    L += [f"| {f['problema']} | {f['dataset']} | {f['descripcion']} | {_fmt(f['filas_fase1']) if f['filas_fase1'] is not None else '-'} | "
          f"{', '.join(f['reglas'])} | {f['ahora']} |" for f in comparar_fase1(reglas)]
    L += ["", "## Controles", "", "| Tipo | Tabla | Control | Resultado | Valor | Esperado |", "|---|---|---|---|---:|---:|"]
    marca = {"ok": "✅ ok", "fallo": "❌ fallo", "aviso": "⚠️ aviso", "info": "ℹ️"}
    L += [f"| {x['tipo']} | {x['tabla']} | {x['control']} | {marca[x['resultado']]} | {_fmt(x['valor'])}"
          f"{' %' if x['resultado'] == 'info' else ''} | {_fmt(x['esperado'])} |" for x in controles]
    archivo = salida / "Informe_calidad.md"
    archivo.write_text("\n".join(L) + "\n", encoding="utf-8")
    return archivo


def guardar_resultados(ejecucion_id: str, controles: list[dict], metricas: dict) -> None:
    d = C.CONTROL / "calidad"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{ejecucion_id}.json").write_text(json.dumps({"controles": controles, "metricas": metricas}, ensure_ascii=False,
                                                       indent=1, default=str), encoding="utf-8")
    with open(C.CONTROL / "controles.jsonl", "a", encoding="utf-8") as f:
        for x in controles:
            f.write(json.dumps({"ejecucion_id": ejecucion_id, **x}, ensure_ascii=False, default=str) + "\n")


def escribir_trazabilidad(archivo: Path = C.RAIZ / "docs" / "Trazabilidad_calidad.md") -> Path:
    L = ["# Trazabilidad de la limpieza: problema de la Fase 1 -> regla -> dónde se aplica", "",
         "> Generado desde `pipeline/reglas.py` (`python -m pipeline trazabilidad`). No editar a mano: cambiar las reglas allí.",
         "", "| # | Dataset | Dimensión | Problema (Fase 1) | Filas Fase 1 | Tratamiento propuesto | Reglas | Acción | Dónde |",
         "|---:|---|---|---|---:|---|---|---|---|"]
    for f in R.tabla_trazabilidad():
        L.append(f"| {f['problema']} | {f['dataset']} | {f['dimension']} | {f['descripcion']} | "
                 f"{_fmt(f['filas_fase1']) if f['filas_fase1'] is not None else '-'} | {f['tratamiento_fase1']} | "
                 f"{', '.join(f['reglas'])} | {', '.join(f['acciones'])} | {'<br>'.join(f['donde'])} |")
    L += ["", "## Reglas", "", "| Regla | Problemas | Tabla | Acción | Qué hace | Módulo y función |", "|---|---|---|---|---|---|"]
    for k, (ps, t, acc, desc, donde) in R.REGLAS.items():
        L.append(f"| {k} | {', '.join(map(str, ps)) or '-'} | {t} | {acc} | {desc} | {donde} |")
    archivo.parent.mkdir(parents=True, exist_ok=True)
    archivo.write_text("\n".join(L) + "\n", encoding="utf-8")
    return archivo
