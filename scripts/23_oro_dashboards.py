"""Dashboards desde la capa ORO (modelo estrella) -> web/data/oro.js (window.ORO).

1. Dashboard operativo: exporta la tabla de hechos hecho_eventos (claves sustitutas y medidas, en columnas
   binarias) y sus dimensiones. En el navegador cada gráfico es un GROUP BY de los hechos unidos a sus
   dimensiones, con los filtros que elija la persona. Para el estado sin filtros se calculan las mismas cifras
   con Spark SQL sobre el oro (consultas en CONSULTAS) y la web comprueba al cargar que coinciden.
2. Dashboard de caso de negocio: consultas Spark SQL sobre los hechos (ver NEGOCIO más abajo).
3. Arquitectura: catálogo del lago (capas, tablas, filas, tamaño), reglas de calidad de plata y el modelo
   (tablas, columnas, claves, grano) para dibujar el diagrama en estrella.

Uso:  python scripts/23_oro_dashboards.py       (después de 20, 21 y 22)
"""
import base64
import json
from datetime import date, datetime, timezone
from decimal import Decimal

import numpy as np

import lago_comun as L

WEB = L.RAIZ_PROYECTO / "web"
SALIDA = WEB / "data" / "oro.js"

# --------------------------------------------------------------------------------------------- dashboard operativo
# Cada gráfico del Dashboard con su consulta canónica sobre el oro (estado sin filtros). La web muestra el texto.
CONSULTAS = {
    "kpi": """SELECT count(*) AS eventos,
       percentile(e.duracion_min, 0.5) AS duracion_mediana_min,
       100 * avg(CASE WHEN s.orden >= 3 THEN 1.0 ELSE 0.0 END) AS pct_alta_o_critica,
       avg(e.eta_min) AS llegada_media_min
FROM hecho_eventos e
JOIN dim_severidad s ON s.severidad_sk = e.severidad_sk""",
    "cMes": """SELECT f.anio_mes, t.codigo AS tipo, count(*) AS eventos
FROM hecho_eventos e
JOIN dim_fecha f ON f.fecha_sk = e.fecha_sk
JOIN dim_tipo_evento t ON t.tipo_evento_sk = e.tipo_evento_sk
GROUP BY f.anio_mes, t.codigo
ORDER BY f.anio_mes""",
    "cCal": """SELECT f.fecha, count(*) AS eventos
FROM hecho_eventos e
JOIN dim_fecha f ON f.fecha_sk = e.fecha_sk
GROUP BY f.fecha
ORDER BY f.fecha""",
    "cHxD": """SELECT f.dia_semana, h.hora, count(*) AS eventos
FROM hecho_eventos e
JOIN dim_fecha f ON f.fecha_sk = e.fecha_sk
JOIN dim_hora h ON h.hora_sk = e.hora_sk
GROUP BY f.dia_semana, h.hora""",
    "cZona": """SELECT z.distrito, count(*) AS eventos
FROM hecho_eventos e
JOIN dim_zona z ON z.zona_sk = e.zona_sk
GROUP BY z.distrito
ORDER BY z.distrito""",
    "cSev": """SELECT t.codigo AS tipo, s.codigo AS severidad, count(*) AS eventos
FROM hecho_eventos e
JOIN dim_tipo_evento t ON t.tipo_evento_sk = e.tipo_evento_sk
JOIN dim_severidad s ON s.severidad_sk = e.severidad_sk
GROUP BY t.codigo, s.codigo""",
    "cDur": """SELECT t.codigo AS tipo,
       percentile(e.duracion_min, 0.25) AS p25,
       percentile(e.duracion_min, 0.5) AS mediana,
       percentile(e.duracion_min, 0.75) AS p75,
       count(*) AS n
FROM hecho_eventos e
JOIN dim_tipo_evento t ON t.tipo_evento_sk = e.tipo_evento_sk
GROUP BY t.codigo""",
    "cEta": """SELECT z.distrito,
       avg(e.eta_min) AS llegada_media_min,
       100 * avg(CASE WHEN sv.objetivo_min IS NULL THEN NULL
                      WHEN e.eta_min > sv.objetivo_min THEN 1.0 ELSE 0.0 END) AS pct_fuera_de_objetivo,
       count(*) AS n
FROM hecho_eventos e
JOIN dim_zona z ON z.zona_sk = e.zona_sk
JOIN dim_servicio sv ON sv.servicio_sk = e.servicio_principal_sk
WHERE e.eta_min IS NOT NULL
GROUP BY z.distrito
ORDER BY z.distrito""",
    # grano: TRAMO de calle (un via_sk de /roads); una calle larga tiene muchos tramos
    "cVias": """SELECT v.via_sk, v.nombre, v.tipo_via_nombre, v.longitud_m, sum(e.duracion_min) / 60 AS horas_carril_cortado
FROM hecho_eventos e
JOIN dim_via v ON v.via_sk = e.via_sk
JOIN dim_tipo_evento t ON t.tipo_evento_sk = e.tipo_evento_sk
WHERE t.codigo IN ('lane_closure', 'construction') AND e.via_sk > 0
GROUP BY v.via_sk, v.nombre, v.tipo_via_nombre, v.longitud_m
ORDER BY horas_carril_cortado DESC
LIMIT 15""",
    # el denominador (días) sale de la dimensión fecha, no de los hechos: los días sin eventos también cuentan
    "cTemporada": """WITH r AS (SELECT min(fecha_sk) AS f0, max(fecha_sk) AS f1 FROM hecho_eventos),
dias AS (SELECT f.temporada, count(*) AS dias FROM dim_fecha f, r WHERE f.fecha_sk BETWEEN r.f0 AND r.f1 GROUP BY f.temporada)
SELECT f.temporada, t.categoria, count(*) AS eventos, count(*) / max(d.dias) AS eventos_por_dia
FROM hecho_eventos e
JOIN dim_fecha f ON f.fecha_sk = e.fecha_sk
JOIN dim_tipo_evento t ON t.tipo_evento_sk = e.tipo_evento_sk
JOIN dias d ON d.temporada = f.temporada
GROUP BY f.temporada, t.categoria""",
}


def b64(arr, tipo):
    return base64.b64encode(np.ascontiguousarray(np.asarray(arr).astype(tipo)).tobytes()).decode("ascii")


def limpio(o):
    if isinstance(o, dict):
        return {k: limpio(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [limpio(v) for v in o]
    if isinstance(o, Decimal):  # Spark devuelve DECIMAL en las cuentas con literales como 1.0
        o = float(o)
    if isinstance(o, (float, np.floating)):
        return None if not np.isfinite(o) else round(float(o), 4)
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    return o


def tamano(spark, ruta):
    """MB de una tabla del lago: con pathlib si es local, con el sistema de archivos de Hadoop si es hdfs://."""
    if "://" in ruta:
        p = spark._jvm.org.apache.hadoop.fs.Path(ruta)
        return round(p.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(p).getLength() / 2**20, 2)
    return L.tamano_mb(L.RAIZ_PROYECTO / ruta) or 0


def filas(spark, sql):
    return [r.asDict() for r in spark.sql(sql).collect()]


def main():
    spark = L.sesion_spark("aruba-dashboards")
    modelo = json.loads((L.RAIZ_PROYECTO / "lago" / "_modelo.json").read_text(encoding="utf-8"))
    for t in modelo["tablas"]:
        L.leer(spark, L.ruta("oro", t)).createOrReplaceTempView(t)

    # ---------------- hechos del dashboard operativo (columnas binarias) ----------------
    h = spark.sql("""SELECT fecha_sk, hora_sk, tipo_evento_sk, severidad_sk, zona_sk, via_sk, estacion_sk, servicio_principal_sk,
                            duracion_min, eta_min, latitud, longitud FROM hecho_eventos ORDER BY inicio_local""").toPandas()
    eta = h.eta_min.to_numpy()
    eventos = {
        "n": int(len(h)), "tabla": "hecho_eventos",
        "fecha_sk": b64(h.fecha_sk, "<i4"), "hora_sk": b64(h.hora_sk, "i1"),
        "tipo_evento_sk": b64(h.tipo_evento_sk, "i1"), "severidad_sk": b64(h.severidad_sk, "i1"),
        "zona_sk": b64(h.zona_sk, "i1"), "via_sk": b64(h.via_sk, "<i2"), "estacion_sk": b64(h.estacion_sk, "i1"),
        "servicio_principal_sk": b64(h.servicio_principal_sk, "i1"),
        "duracion_min": b64(np.clip(h.duracion_min.round(), 0, 65535), "<u2"),
        "eta_min_x100": b64(np.where(np.isnan(eta), -1, np.round(eta * 100)), "<i4"),
        "lat_1e4": b64(np.round((h.latitud - 12.52) * 1e4), "<i2"), "lon_1e4": b64(np.round((h.longitud + 69.965) * 1e4), "<i2"),
    }
    # ---------------- dimensiones ----------------
    f = spark.sql("SELECT * FROM dim_fecha ORDER BY fecha_sk").toPandas()
    dims = {
        "fecha": {"desde": str(f.fecha.iloc[0]), "n": int(len(f)), "fecha_sk": b64(f.fecha_sk, "<i4"),
                  "dia_semana": b64(f.dia_semana, "u1"), "es_festivo": b64(f.es_festivo, "u1"),
                  "temporada_alta": b64(f.temporada == "alta", "u1"),
                  "festivos": {int(k): v for k, v in zip(f.fecha_sk[f.es_festivo], f.nombre_festivo[f.es_festivo])}},
        "hora": filas(spark, "SELECT hora_sk, etiqueta, franja, es_hora_pico FROM dim_hora ORDER BY hora_sk"),
        "tipo_evento": filas(spark, "SELECT * FROM dim_tipo_evento ORDER BY tipo_evento_sk"),
        "severidad": filas(spark, "SELECT * FROM dim_severidad ORDER BY severidad_sk"),
        "zona": filas(spark, "SELECT * FROM dim_zona ORDER BY zona_sk"),
        "servicio": filas(spark, "SELECT * FROM dim_servicio ORDER BY servicio_sk"),
        "estacion": filas(spark, "SELECT estacion_sk, codigo, nombre, distrito FROM dim_estacion ORDER BY estacion_sk"),
    }
    # nombres de dim_via indexados por clave: posición k = via_sk - sk0, con hueco en las claves que no existen (0)
    v = spark.sql("SELECT via_sk, nombre, tipo_via_nombre, longitud_m FROM dim_via ORDER BY via_sk").toPandas()
    sk0, sk1 = int(v.via_sk.min()), int(v.via_sk.max())
    por_sk = {int(k): (n, t, lo) for k, n, t, lo in zip(v.via_sk, v.nombre, v.tipo_via_nombre, v.longitud_m)}
    dims["via"] = {"sk0": sk0, "nombre": [por_sk.get(k, (None,) * 3)[0] for k in range(sk0, sk1 + 1)],
                   "tipo": [por_sk.get(k, (None,) * 3)[1] for k in range(sk0, sk1 + 1)],
                   "longitud_m": [por_sk.get(k, (None,) * 3)[2] for k in range(sk0, sk1 + 1)]}

    # ---------------- consultas canónicas (estado sin filtros) ----------------
    resultados = {k: filas(spark, sql) for k, sql in CONSULTAS.items()}

    # ---------------- arquitectura: catálogo, calidad, modelo ----------------
    cat = json.loads(L.CATALOGO.read_text(encoding="utf-8"))
    capas = {}
    for k, t in cat["tablas"].items():
        c = capas.setdefault(t["capa"], {"tablas": 0, "filas": 0, "mb": 0.0, "lista": []})
        mb = tamano(spark, t["ruta"])
        c["tablas"] += 1
        c["filas"] += t["filas"]
        c["mb"] = round(c["mb"] + mb, 2)
        c["lista"].append({"tabla": t["tabla"], "filas": t["filas"], "mb": mb, "grano": t.get("grano"),
                           "particiones": t.get("particiones"), "desde": t.get("desde"), "descripcion": t.get("descripcion")})
    calidad = [r.asDict() for r in L.leer(spark, L.ruta("plata", "calidad_reglas")).collect()]

    ORO = {
        "generado_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
        "motor": f"Apache Spark {spark.version} (PySpark, " + ("modo local)" if spark.sparkContext.master.startswith("local")
                                                               else f"clúster {spark.sparkContext.master})"),
        "eventos": eventos, "dims": dims, "consultas": CONSULTAS, "resultados": resultados,
        "lago": {"capas": capas, "aterrizaje_no_tabular": len(cat.get("aterrizaje_no_tabular", []))},
        "calidad": calidad, "modelo": modelo["tablas"],
    }
    ORO["negocio"] = negocio(spark)
    txt = "window.ORO = " + json.dumps(limpio(ORO), ensure_ascii=False, separators=(",", ":"), allow_nan=False) + ";\n"
    SALIDA.write_text(txt, encoding="utf-8")
    print(f"web/data/oro.js: {len(txt) / 2**20:.2f} MB · {eventos['n']:,} hechos de eventos · {len(CONSULTAS)} consultas"
          f" · capas: " + ", ".join(f"{k} {v['tablas']} tablas/{v['filas']:,} filas/{v['mb']} MB" for k, v in capas.items()))
    spark.stop()


# --------------------------------------------------------------------------------------------- caso de negocio
# "Cobertura de emergencias: ¿dónde abrir la próxima base?" (Dirección de Gestión de Emergencias). Constelación de
# dos hechos (hecho_respuestas y hecho_eventos) con dimensiones conformadas. El objetivo de llegada vive en
# dim_servicio.objetivo_min (ambulancia 8 min, bomberos 10 min; la policía no tiene) y fuera_de_objetivo y
# minutos_de_exceso ya vienen calculados en el hecho. Periodo por defecto: los últimos 12 meses completos.
PERIODO = ("2025-11-01", "2026-10-31")
_F = f"f.fecha BETWEEN DATE'{PERIODO[0]}' AND DATE'{PERIODO[1]}'"
NEGOCIO = {
    "A1": f"""SELECT s.codigo AS servicio, s.objetivo_min, count(*) AS respuestas,
       avg(r.eta_min) AS llegada_media_min,
       100 * avg(CASE WHEN r.fuera_de_objetivo THEN 1.0 ELSE 0.0 END) AS pct_fuera_de_objetivo,
       percentile(r.eta_min, 0.9) AS p90_min,
       sum(CASE WHEN r.fuera_de_objetivo THEN 1 ELSE 0 END) AS fuera_de_objetivo
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
WHERE r.eta_min IS NOT NULL AND s.objetivo_min IS NOT NULL
  AND {_F}
GROUP BY s.codigo, s.objetivo_min
ORDER BY s.codigo""",
    "A2": f"""SELECT s.codigo AS servicio, z.distrito AS zona, count(*) AS respuestas,
       avg(r.eta_min) AS llegada_media_min,
       100 * avg(CASE WHEN r.fuera_de_objetivo THEN 1.0 ELSE 0.0 END) AS pct_fuera_de_objetivo,
       sum(CASE WHEN r.fuera_de_objetivo THEN 1 ELSE 0 END) AS fuera_de_objetivo,
       sum(r.minutos_de_exceso) AS minutos_de_exceso
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_zona z ON z.zona_sk = r.zona_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
WHERE r.eta_min IS NOT NULL AND s.objetivo_min IS NOT NULL
  AND {_F}
GROUP BY s.codigo, z.distrito
ORDER BY s.codigo, pct_fuera_de_objetivo DESC""",
    "A3": f"""WITH exceso AS (
  SELECT z.distrito AS zona, sum(r.minutos_de_exceso) AS minutos_de_exceso
  FROM hecho_respuestas r
  JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
  JOIN dim_zona z ON z.zona_sk = r.zona_sk
  JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
  WHERE r.eta_min IS NOT NULL AND s.codigo = 'ambulancia'
    AND {_F}
  GROUP BY z.distrito)
SELECT zona, minutos_de_exceso,
       100 * minutos_de_exceso / sum(minutos_de_exceso) OVER () AS pct_del_total,
       100 * sum(minutos_de_exceso) OVER (ORDER BY minutos_de_exceso DESC
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / sum(minutos_de_exceso) OVER () AS pct_acumulado
FROM exceso
ORDER BY minutos_de_exceso DESC""",
    "A4": f"""SELECT s.codigo AS servicio, b.nombre_visible AS base, count(*) AS salidas,
       count(*) / max(d.dias) AS salidas_por_dia,
       100 * count(*) / sum(count(*)) OVER (PARTITION BY s.codigo) AS pct_del_servicio,
       avg(r.eta_min) AS llegada_media_min
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_base b ON b.base_sk = r.base_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
CROSS JOIN (SELECT count(*) AS dias FROM dim_fecha f WHERE {_F}) d
WHERE r.base_sk > 0 AND s.objetivo_min IS NOT NULL
  AND {_F}
GROUP BY s.codigo, b.nombre_visible
ORDER BY s.codigo, salidas DESC""",
    "A5": f"""SELECT COALESCE(s.codigo, 'total') AS servicio, count(*) AS respuestas,
       sum(CASE WHEN r.eta_min IS NULL THEN 1 ELSE 0 END) AS sin_llegada_calculable,
       100 * avg(CASE WHEN r.eta_min IS NULL THEN 1.0 ELSE 0.0 END) AS pct_sin_llegada,
       grouping(s.codigo) AS es_total
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
WHERE {_F}
GROUP BY ROLLUP(s.codigo)
ORDER BY es_total, servicio""",
    "A6": f"""SELECT s.codigo AS servicio, least(CAST(floor(r.eta_min) AS INT), 20) AS minuto, count(*) AS respuestas,
       100 * count(*) / sum(count(*)) OVER (PARTITION BY s.codigo) AS pct
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
WHERE r.eta_min IS NOT NULL AND s.objetivo_min IS NOT NULL
  AND {_F}
GROUP BY s.codigo, least(CAST(floor(r.eta_min) AS INT), 20)
ORDER BY s.codigo, minuto""",
    "A8": """SELECT f.anio_mes, s.codigo AS servicio,
       100 * avg(CASE WHEN r.fuera_de_objetivo THEN 1.0 ELSE 0.0 END) AS pct_fuera_de_objetivo, count(*) AS respuestas
FROM hecho_respuestas r
JOIN dim_servicio s ON s.servicio_sk = r.servicio_sk
JOIN dim_fecha f ON f.fecha_sk = r.fecha_sk
WHERE r.eta_min IS NOT NULL AND s.objetivo_min IS NOT NULL
  AND f.fecha BETWEEN DATE'2024-11-01' AND DATE'2026-10-31'
GROUP BY f.anio_mes, s.codigo
ORDER BY f.anio_mes, s.codigo""",
}


def negocio(spark):
    """Hechos de respuestas para el navegador, dimensión de bases y resultados canónicos del periodo por defecto."""
    r = spark.sql("""SELECT fecha_sk, hora_sk, servicio_sk, base_sk, tipo_evento_sk, severidad_sk, zona_sk, eta_min, es_principal
                     FROM hecho_respuestas ORDER BY fecha_sk, hora_sk""").toPandas()
    eta = r.eta_min.to_numpy()
    respuestas = {
        "n": int(len(r)), "tabla": "hecho_respuestas",
        "fecha_sk": b64(r.fecha_sk, "<i4"), "hora_sk": b64(r.hora_sk, "i1"), "servicio_sk": b64(r.servicio_sk, "i1"),
        "base_sk": b64(r.base_sk, "i1"), "tipo_evento_sk": b64(r.tipo_evento_sk, "i1"),
        "severidad_sk": b64(r.severidad_sk, "i1"), "zona_sk": b64(r.zona_sk, "i1"),
        "eta_min_x100": b64(np.where(np.isnan(eta), -1, np.round(eta * 100)), "<i4"),
        "es_principal": b64(r.es_principal.fillna(False), "u1"),
    }
    bases = filas(spark, """SELECT base_sk, servicio, nombre, nombre_visible, latitud, longitud, lugar_cercano,
                                   metros_al_lugar_cercano FROM dim_base ORDER BY base_sk""")
    return {"periodo": list(PERIODO), "respuestas": respuestas, "bases": bases, "consultas": NEGOCIO,
            "resultados": {k: filas(spark, sql) for k, sql in NEGOCIO.items()}}


if __name__ == "__main__":
    main()
