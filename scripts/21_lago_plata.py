"""Lago de datos, capa PLATA: datos limpios, tipados, sin duplicados, con cuarentena y banderas de calidad (Spark SQL).

Lee la última carga de cada tabla de bronce y escribe lago/plata/<tabla>/ (Parquet; las grandes particionadas por
anio y mes de la hora de Aruba). Aplica los tratamientos de la Fase 1; cada regla tiene un id (R01...) que la une al
problema que resuelve en la tabla de trazabilidad (pipeline/reglas.py -> docs/Trazabilidad_calidad.md):
  - fechas ISO 8601 y épocas Unix -> TIMESTAMP en UTC, más la hora local de Aruba (UTC-4, zona America/Aruba,
    decisión #2: las horas de la API se toman como UTC; el desfase de unas 5 h del ciclo diario es un hallazgo
    de calidad documentado en informe/Desfase_horario.md y no se corrige aquí)
  - CUARENTENA: lo que no pasa una validación (duplicados, nulos en la clave, valores imposibles, coordenadas fuera
    de la isla, fin antes del inicio) no se borra en silencio: va a plata/cuarentena con la regla, el motivo y la
    fila original en JSON. Las filas válidas siguen.
  - BANDERAS, sin borrar filas: eventos en el mar, inicio redondeado, vías que no existen en el catálogo, régimen de
    humedad, atípicos de presión y viento, lluvia extrema, tramos gemelos, altitud dudosa
  - CORRECCIONES: límite de velocidad imposible imputado por tipo de vía, nombres genéricos de calles a nulo,
    direcciones vacías a nulo, "shelter" reclasificados como gazebos de playa
  - ciclo de vida de los eventos: estado (programado, en curso, resuelto) en cada observación y sus versiones
    (plata.eventos_estados), a partir de las observaciones que guarda la extracción
  - cruceros: horas "****" (sin dato) -> nulo; "6.00" -> 06:00; vuelos: aerolínea = prefijo ICAO del indicativo
  - nombres de columnas en español y sin ambigüedad

Uso:  python scripts/21_lago_plata.py
"""
from functools import reduce

from pyspark.sql import functions as F

import lago_comun as L
from pipeline import reglas as R

SCRIPT = "scripts/21_lago_plata.py"
ZONA = "America/Aruba"
BBOX = (12.40, 12.64, -70.08, -69.85)  # lat mín, lat máx, lon mín, lon máx (la isla con margen)
INICIO_REGIMEN_HUMEDAD = "2026-10-01"   # problema 3 de la Fase 1
RANGO = R.RANGO_LECTURAS  # rango físico de cada variable (fuera de él, el valor es imposible: cuarentena)
# tipo de evento -> servicio principal que acude (scripts/09_servicios_y_eta.py, SERVICIOS_EVENTO)
PRINCIPAL = {"fire": "bomberos", "hazmat_spill": "bomberos", "flood": "bomberos", "storm": "bomberos",
             "power_outage": "bomberos", "medical_emergency": "ambulancia", "accident": "ambulancia",
             "lane_closure": "policia", "construction": "policia", "public_event": "policia"}


def vista_bronce(spark, origen, tabla, nombre, historia=False):
    """Registra como vista la última carga (fecha_ingesta más reciente) de una tabla de bronce. Se lee SOLO la
    carpeta de esa carga, así el esquema sale de la última versión del archivo (una columna nueva o un cambio de
    tipo en una carga reciente no se pierden por leer primero una carga vieja). Con historia=True registra
    además todas las cargas (vista <nombre>_historia), para la dimensión de tipo 2."""
    base = L.ruta("bronce", origen, tabla)
    ultima = L.leer(spark, base).select("fecha_ingesta").agg(F.max("fecha_ingesta")).first()[0]
    L.leer(spark, L.ruta("bronce", origen, tabla, f"fecha_ingesta={ultima}")) \
        .withColumn("fecha_ingesta", F.lit(str(ultima))).createOrReplaceTempView(nombre)
    if historia:
        L.leer(spark, base).createOrReplaceTempView(nombre + "_historia")
    return f"bronce.{origen}.{tabla}"


def guardar(spark, sql, nombre, desde, descripcion, grano, particiones=None):
    df = spark.sql(sql) if isinstance(sql, str) else sql
    destino = L.ruta("plata", nombre)
    n = L.escribir(df, destino, particiones=particiones)
    L.registrar("plata", nombre, destino, df, n, origen=", ".join(desde), script=SCRIPT, descripcion=descripcion,
                particiones=particiones, desde=desde, grano=grano)
    L.leer(spark, destino).createOrReplaceTempView(f"p_{nombre}")
    print(f"plata/{nombre}: {n:,} filas ({L.tamano_mb(destino)} MB)")
    return n


def main():
    spark = L.sesion_spark("aruba-plata")
    lat0, lat1, lon0, lon1 = BBOX
    reglas = []       # (regla_id o "", tabla, regla, filas afectadas, acción)
    cuarentena = []   # DataFrames con (tabla, clave, regla_id, registro, motivo)

    def a_cuarentena(df, vista):
        df.createOrReplaceTempView(vista)
        cuarentena.append(spark.table(vista))
        return spark.table(vista)

    # lecturas: si la extracción del pipeline ya dejó readings (acumulado), se usa; si no, la descarga de la Fase 1
    lect = "readings" if L.existe(L.ruta("bronce", "api", "readings")) else "readings_365d"
    o_ev = vista_bronce(spark, "api", "events", "b_events")
    o_rd = vista_bronce(spark, "api", "roads", "b_roads")
    o_lec = vista_bronce(spark, "api", lect, "b_readings")
    o_st = vista_bronce(spark, "api", "stations", "b_stations", historia=True)
    o_po = vista_bronce(spark, "api", "pois", "b_pois")
    o_pt = vista_bronce(spark, "api", "pois_types", "b_pois_types")
    o_eta = vista_bronce(spark, "interno", "eta_eventos", "b_eta")
    o_vu = vista_bronce(spark, "opensky", "vuelos_tnca", "b_vuelos")
    o_cr = vista_bronce(spark, "aruba_ports", "cruceros_apa", "b_cruceros")
    o_tu = vista_bronce(spark, "ata", "turismo_ata_mensual", "b_turismo")
    o_cl = vista_bronce(spark, "open_meteo", "clima_real_6puntos_horario", "b_clima")
    o_mar = vista_bronce(spark, "open_meteo", "mar_3puntos_horario", "b_mar")
    o_sv = vista_bronce(spark, "osm", "osm_servicios", "b_servicios")
    o_tierra = vista_bronce(spark, "interno", "ref_eventos_tierra", "b_tierra")
    o_relieve = vista_bronce(spark, "interno", "ref_estaciones_relieve", "b_relieve")
    hay_obs = L.existe(L.ruta("bronce", "api", "eventos_observaciones"))
    o_obs = vista_bronce(spark, "api", "eventos_observaciones", "b_obs") if hay_obs else None

    # ---------------- catálogos: estaciones, vías, puntos de interés, servicios públicos ----------------
    guardar(spark, """
        SELECT s.id AS estacion_id, s.code AS codigo, s.name AS nombre, s.district AS distrito,
               s.latitude AS latitud, s.longitude AS longitud, s.elevation_m AS elevacion_m, s.is_active AS activa,
               r.elevacion_relieve_m, abs(s.elevation_m - r.elevacion_relieve_m) > 25 AS elevacion_dudosa
        FROM b_stations s LEFT JOIN b_relieve r ON r.estacion_id = s.id""", "estaciones", [o_st, o_relieve],
           "Estaciones meteorológicas de la API (última carga), con la altitud del relieve para comparar (R24).",
           "una estación")
    reglas.append(("R24", "estaciones", "altitud declarada a más de 25 m del relieve",
                   spark.sql("SELECT count(*) FROM p_estaciones WHERE elevacion_dudosa").first()[0], "bandera elevacion_dudosa"))
    # historia de las estaciones: una fila por estación y por carga diaria de bronce (alimenta la dimensión de tipo 2)
    guardar(spark, """
        SELECT id AS estacion_id, code AS codigo, name AS nombre, district AS distrito,
               latitude AS latitud, longitude AS longitud, elevation_m AS elevacion_m, is_active AS activa,
               CAST(fecha_ingesta AS DATE) AS fecha_carga
        FROM b_stations_historia""", "estaciones_historia", [o_st],
           "Cada estación en cada carga de bronce: con ella se arman las versiones de la dimensión de tipo 2.",
           "una estación en una carga")

    vias_unicas, q_vias = R.deduplicar(spark, "b_roads", "vias", "id", "_fila DESC", "id", "R17")
    vias_unicas.createOrReplaceTempView("b_roads_unicas")
    n_dup_vias = a_cuarentena(q_vias, "q_vias").count()
    guardar(spark, """
        WITH t AS (SELECT * FROM b_roads_unicas),
        med AS (SELECT road_type, percentile_approx(speed_limit_kmh, 0.5) AS mediana FROM t
                WHERE speed_limit_kmh >= 10 GROUP BY road_type),
        gem AS (SELECT id, min(id) OVER (PARTITION BY name, road_type, lanes, speed_limit_kmh, length_m, start_lat,
                                         start_lon, end_lat, end_lon, geometry) AS gemela FROM t)
        SELECT t.id AS via_id, t.name AS nombre, t.road_type AS tipo_via, t.lanes AS carriles,
               CASE WHEN t.speed_limit_kmh < 10 THEN m.mediana ELSE t.speed_limit_kmh END AS limite_kmh,
               t.speed_limit_kmh AS limite_kmh_original, t.speed_limit_kmh < 10 AS limite_imputado,
               t.length_m AS longitud_m, t.start_lat AS lat_inicio, t.start_lon AS lon_inicio, t.end_lat AS lat_fin,
               t.end_lon AS lon_fin, t.geometry AS geometria,
               t.name RLIKE '^Road [0-9]+$' AS nombre_generico,
               CASE WHEN t.name RLIKE '^Road [0-9]+$' THEN NULL ELSE t.name END AS nombre_oficial,
               CASE WHEN g.gemela <> t.id THEN g.gemela END AS via_gemela_id
        FROM t LEFT JOIN med m ON m.road_type = t.road_type LEFT JOIN gem g ON g.id = t.id""", "vias", [o_rd],
           "Calles y carreteras de la API (tramos), sin filas repetidas, con límites imputados y tramos gemelos marcados.",
           "un tramo de vía")
    q = spark.sql("""SELECT sum(CAST(limite_imputado AS INT)) imp, sum(CAST(nombre_generico AS INT)) gen,
                            sum(CAST(via_gemela_id IS NOT NULL AS INT)) gem FROM p_vias""").first()
    reglas += [("R17", "vias", "tramo repetido (mismo id)", n_dup_vias, "cuarentena (se queda la última fila)"),
               ("R16", "vias", "tramo con los mismos atributos que otro id", q.gem, "bandera via_gemela_id"),
               ("R18", "vias", "límite de velocidad < 10 km/h", q.imp, "imputado con la mediana de su tipo"),
               ("R19", "vias", "nombre genérico 'Road <número>'", q.gen, "nombre_oficial nulo")]
    guardar(spark, """
        SELECT p.id AS poi_id, p.name AS nombre, p.type AS tipo, t.label AS tipo_nombre,
               CASE WHEN p.type = 'shelter' THEN 'gazebo_playa' ELSE p.type END AS tipo_corregido,
               p.type = 'shelter' AS reclasificado, p.latitude AS latitud, p.longitude AS longitud,
               nullif(trim(p.address), '') AS direccion, p.capacity AS capacidad
        FROM b_pois p LEFT JOIN b_pois_types t ON t.value = p.type""", "pois", [o_po, o_pt],
           "Puntos de interés de la API con el nombre de su tipo (los 'shelter' son gazebos de playa).", "un punto de interés")
    q = spark.sql("SELECT sum(CAST(reclasificado AS INT)) sh, sum(CAST(direccion IS NULL AS INT)) dir, "
                  "sum(CAST(capacidad IS NULL AS INT)) cap FROM p_pois").first()
    reglas += [("R23", "pois", "'shelter' que es un gazebo de playa", q.sh, "tipo_corregido = gazebo_playa"),
               ("R22", "pois", "dirección vacía", q.dir, "nulo"),
               ("R21", "pois", "capacidad nula", q.cap, "documentado: no se usa")]
    guardar(spark, """
        SELECT tipo AS servicio, subtipo, COALESCE(nombre, concat('(', round(CAST(lat AS DOUBLE), 4), ', ',
               round(CAST(lon AS DOUBLE), 4), ')')) AS nombre, CAST(lat AS DOUBLE) AS latitud,
               CAST(lon AS DOUBLE) AS longitud, osm_id
        FROM b_servicios""", "servicios_osm", [o_sv],
           "Servicios públicos de OpenStreetMap (bomberos, policía, ambulancias, salud, educación, refugios...).",
           "un servicio público")

    # ---------------- eventos ----------------
    ev_unicos, q_dup = R.deduplicar(spark, "b_events", "eventos", "id", "_fila DESC", "id", "R08")
    n_dup_ev = a_cuarentena(q_dup, "q_ev_dup").count()
    ev_unicos.createOrReplaceTempView("b_events_unicos")
    ev_ok, q_ev = R.separar(spark, "b_events_unicos", "eventos", "id", [
        ("R09", f"latitude IS NULL OR longitude IS NULL OR NOT (latitude BETWEEN {lat0} AND {lat1} "
                f"AND longitude BETWEEN {lon0} AND {lon1})"),
        ("R11", "type IS NULL OR started_at IS NULL OR CAST(resolved_at AS TIMESTAMP) < CAST(started_at AS TIMESTAMP)")])
    a_cuarentena(q_ev, "q_ev")
    ev_ok.createOrReplaceTempView("b_events_ok")
    # observaciones de cada evento (extracción): estado en ese momento. Sin pipeline, la propia carga de bronce.
    if hay_obs:
        spark.sql("""SELECT evento_id, CAST(observado_utc AS TIMESTAMP) AS obs, origen, ejecucion_id, severity,
                            CAST(started_at AS TIMESTAMP) AS ini, CAST(resolved_at AS TIMESTAMP) AS fin
                     FROM b_obs""").createOrReplaceTempView("obs")
    else:
        spark.sql("""SELECT id AS evento_id, _ingesta_utc AS obs, 'bronce' AS origen, 'manual' AS ejecucion_id, severity,
                            CAST(started_at AS TIMESTAMP) AS ini, CAST(resolved_at AS TIMESTAMP) AS fin
                     FROM b_events_ok""").createOrReplaceTempView("obs")
    spark.sql("""
        WITH s AS (SELECT *, CASE WHEN ini > obs THEN 'programado' WHEN fin IS NULL OR fin > obs THEN 'en_curso'
                                  ELSE 'resuelto' END AS estado FROM obs WHERE evento_id IN (SELECT id FROM b_events_ok)),
        c AS (SELECT *, to_json(struct(estado, severity, fin)) AS atr,
                     LAG(to_json(struct(estado, severity, fin))) OVER (PARTITION BY evento_id ORDER BY obs) AS antes FROM s),
        v AS (SELECT * FROM c WHERE antes IS NULL OR antes <> atr)
        SELECT evento_id, CAST(ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY obs) AS INT) AS version, estado,
               severity AS severidad, ini AS inicio_utc, fin AS fin_publicado_utc, obs AS valido_desde_utc,
               LEAD(obs) OVER (PARTITION BY evento_id ORDER BY obs) AS valido_hasta_utc, origen, ejecucion_id
        FROM v""").createOrReplaceTempView("estados0")
    guardar(spark, f"""
        SELECT *, valido_hasta_utc IS NULL AS es_actual,
               CAST(from_utc_timestamp(valido_desde_utc, '{ZONA}') AS TIMESTAMP_NTZ) AS valido_desde_local
        FROM estados0""", "eventos_estados", [o_obs or o_ev],
           "Ciclo de vida de cada evento: una fila por versión de su estado (programado, en curso, resuelto), según lo "
           "observado en cada extracción (R14).", "una versión del estado de un evento")
    guardar(spark, f"""
        WITH t AS (
            SELECT id, type, severity, title, description, latitude, longitude, radius_m, road_id, geometry,
                   kafka_published, CAST(started_at AS TIMESTAMP) AS inicio_utc, CAST(resolved_at AS TIMESTAMP) AS fin_utc
            FROM b_events_ok)
        SELECT t.id AS evento_id, t.type AS tipo, t.severity AS severidad, t.title AS titulo, t.description AS descripcion,
               t.latitude AS latitud, t.longitude AS longitud, t.radius_m AS radio_m, t.road_id AS via_id,
               t.inicio_utc, t.fin_utc,
               CAST(from_utc_timestamp(t.inicio_utc, '{ZONA}') AS TIMESTAMP_NTZ) AS inicio_local,
               CAST(from_utc_timestamp(t.fin_utc, '{ZONA}') AS TIMESTAMP_NTZ) AS fin_local,
               CAST((unix_timestamp(t.fin_utc) - unix_timestamp(t.inicio_utc)) / 60 AS DOUBLE) AS duracion_min,
               t.kafka_published AS kafka_publicado, t.geometry AS geometria,
               true AS coord_en_aruba, true AS duracion_valida,
               COALESCE(ti.en_tierra, true) AS en_tierra,
               minute(t.inicio_utc) IN (0, 30) AND second(t.inicio_utc) = 0 AS inicio_redondeado,
               COALESCE(es.estado, 'sin_observar') AS estado_actual, es.valido_desde_utc AS estado_observado_utc,
               CASE WHEN t.road_id IS NULL THEN 'sin_via' WHEN r.id IS NULL THEN 'inexistente' ELSE 'ok' END AS estado_via,
               year(from_utc_timestamp(t.inicio_utc, '{ZONA}')) AS anio,
               month(from_utc_timestamp(t.inicio_utc, '{ZONA}')) AS mes
        FROM t LEFT JOIN (SELECT DISTINCT via_id AS id FROM p_vias) r ON r.id = t.road_id
        LEFT JOIN b_tierra ti ON ti.evento_id = t.id
        LEFT JOIN (SELECT * FROM p_eventos_estados WHERE es_actual) es ON es.evento_id = t.id""",
           "eventos", [o_ev, "plata.vias", "plata.eventos_estados", o_tierra],
           "Eventos de la API (simulados): tipados, con hora de Aruba, duración, estado actual y banderas de calidad.",
           "un evento", particiones=["anio", "mes"])
    q = spark.sql("""SELECT count(*) n, sum(CAST(NOT en_tierra AS INT)) mar, sum(CAST(inicio_redondeado AS INT)) red,
                     sum(CAST(estado_via = 'inexistente' AS INT)) inex, sum(CAST(estado_via = 'sin_via' AS INT)) sinvia,
                     sum(CAST(estado_actual <> 'resuelto' AS INT)) abiertos FROM p_eventos""").first()
    qe = {r.regla_id: r.n for r in spark.sql("SELECT regla_id, count(*) n FROM q_ev GROUP BY regla_id").collect()}
    reglas += [("R08", "eventos", "id duplicado (se queda el último)", n_dup_ev, "cuarentena"),
               ("R09", "eventos", "coordenadas nulas o fuera de la isla", qe.get("R09", 0), "cuarentena"),
               ("R11", "eventos", "tipo o inicio nulos, o fin antes del inicio", qe.get("R11", 0), "cuarentena"),
               ("R10", "eventos", "evento en el mar (costa de OSM)", q.mar, "bandera en_tierra"),
               ("R15", "eventos", "inicio redondeado a :00 o :30", q.red, "bandera inicio_redondeado"),
               ("R12", "eventos", "road_id que no existe en /roads", q.inex, "estado_via = inexistente"),
               ("R13", "eventos", "sin road_id", q.sinvia, "estado_via = sin_via"),
               ("R14", "eventos", "eventos no resueltos en su última observación", q.abiertos, "estado_actual")]

    # ---------------- lecturas de estaciones ----------------
    lec_unicas, q_dup = R.deduplicar(spark, "b_readings", "lecturas", "station_id, timestamp", "_fila DESC",
                                     "concat(station_id, ' ', timestamp)", "R01")
    n_dup_lec = a_cuarentena(q_dup, "q_lec_dup").count()
    lec_unicas.createOrReplaceTempView("b_readings_unicas")
    fuera = " OR ".join(f"{c} IS NULL OR NOT ({c} BETWEEN {a} AND {b})" for c, (a, b) in RANGO.items())
    lec_ok, q_lec = R.separar(spark, "b_readings_unicas", "lecturas", "concat(station_id, ' ', timestamp)", [
        ("R02", "station_id IS NULL OR timestamp IS NULL OR station_id NOT IN (SELECT id FROM b_stations)"),
        ("R03", fuera)])
    a_cuarentena(q_lec, "q_lec")
    lec_ok.createOrReplaceTempView("b_readings_ok")
    iqr = spark.sql("""SELECT percentile_approx(pressure_hpa, array(0.25, 0.75), 10000) AS p,
                              percentile_approx(wind_speed_kmh, array(0.25, 0.75), 10000) AS v FROM b_readings_ok""").first()
    p_lo, p_hi = iqr.p[0] - 3 * (iqr.p[1] - iqr.p[0]), iqr.p[1] + 3 * (iqr.p[1] - iqr.p[0])
    v_lo, v_hi = iqr.v[0] - 3 * (iqr.v[1] - iqr.v[0]), iqr.v[1] + 3 * (iqr.v[1] - iqr.v[0])
    guardar(spark, f"""
        WITH t AS (SELECT *, CAST(timestamp AS TIMESTAMP) AS ts_utc FROM b_readings_ok)
        SELECT id AS lectura_id, station_id AS estacion_id, ts_utc,
               CAST(from_utc_timestamp(ts_utc, '{ZONA}') AS TIMESTAMP_NTZ) AS ts_local,
               temperature_c AS temperatura_c, humidity_pct AS humedad_pct, wind_speed_kmh AS viento_kmh,
               wind_direction_deg AS viento_dir_grados, pressure_hpa AS presion_hpa, precipitation_mm AS lluvia_mm,
               visibility_km AS visibilidad_km, uv_index AS uv,
               false AS fuera_de_rango,
               CASE WHEN ts_utc >= TIMESTAMP'{INICIO_REGIMEN_HUMEDAD} 00:00:00' THEN 'desde_2026_10' ELSE 'antes_2026_10' END
                   AS regimen_humedad,
               NOT (pressure_hpa BETWEEN {p_lo} AND {p_hi}) AS atipico_presion,
               NOT (wind_speed_kmh BETWEEN {v_lo} AND {v_hi}) AS atipico_viento,
               precipitation_mm > 10 AS lluvia_extrema,
               year(from_utc_timestamp(ts_utc, '{ZONA}')) AS anio, month(from_utc_timestamp(ts_utc, '{ZONA}')) AS mes
        FROM t""", "lecturas", [o_lec], "Lecturas de las 12 estaciones (simuladas), sin duplicados, con hora de Aruba y "
           "banderas de calidad.", "una estación en un instante (cada 5 minutos)", particiones=["anio", "mes"])
    q = spark.sql("""SELECT sum(CAST(regimen_humedad = 'desde_2026_10' AS INT)) hum, sum(CAST(atipico_presion AS INT)) pr,
                            sum(CAST(atipico_viento AS INT)) vi, sum(CAST(lluvia_extrema AS INT)) ll FROM p_lecturas""").first()
    ql = {r.regla_id: r.n for r in spark.sql("SELECT regla_id, count(*) n FROM q_lec GROUP BY regla_id").collect()}
    reglas += [("R01", "lecturas", "misma estación y mismo instante repetidos (se queda la última)", n_dup_lec, "cuarentena"),
               ("R02", "lecturas", "estación o instante nulos, o estación inexistente", ql.get("R02", 0), "cuarentena"),
               ("R03", "lecturas", "valor físicamente imposible o nulo", ql.get("R03", 0), "cuarentena"),
               ("R05", "lecturas", "lecturas desde el cambio de régimen de humedad", q.hum, "bandera regimen_humedad"),
               ("R06", "lecturas", f"presión fuera de 3·IQR ({p_lo:.1f}-{p_hi:.1f} hPa)", q.pr, "bandera atipico_presion"),
               ("R26", "lecturas", f"viento fuera de 3·IQR ({v_lo:.1f}-{v_hi:.1f} km/h)", q.vi, "bandera atipico_viento"),
               ("R07", "lecturas", "más de 10 mm en una lectura de 5 minutos", q.ll, "bandera lluvia_extrema")]

    # ---------------- respuestas de emergencia (tiempo estimado de llegada, script 09) ----------------
    principal = " ".join(f"WHEN '{t}' THEN '{s}'" for t, s in PRINCIPAL.items())
    guardar(spark, f"""
        SELECT e.event_id AS evento_id, e.servicio, CAST(e.eta_min AS DOUBLE) AS eta_min,
               CAST(e.dist_km AS DOUBLE) AS distancia_km, CAST(e.nodo AS BIGINT) AS nodo_red,
               e.estacion AS base, CAST(e.acceso_m AS DOUBLE) AS acceso_m,
               (e.servicio = CASE ev.tipo {principal} END) AS es_principal
        FROM b_eta e LEFT JOIN p_eventos ev ON ev.evento_id = e.event_id""", "respuestas", [o_eta, "plata.eventos"],
           "Tiempo estimado de llegada de cada servicio a cada evento (Dijkstra sobre la red vial, script 09).",
           "un evento y un servicio que acude")

    # ---------------- vuelos (OpenSky) ----------------
    guardar(spark, f"""
        WITH t AS (
            SELECT tipo AS movimiento, icao24, nullif(trim(indicativo), '') AS indicativo, origen, destino,
                   timestamp_seconds(CAST(CAST(visto_desde_utc AS DOUBLE) AS BIGINT)) AS visto_desde_utc,
                   timestamp_seconds(CAST(CAST(visto_hasta_utc AS DOUBLE) AS BIGINT)) AS visto_hasta_utc
            FROM b_vuelos)
        SELECT movimiento, icao24, indicativo,
               CASE WHEN indicativo RLIKE '^[A-Z]{{3}}[0-9]' THEN substr(indicativo, 1, 3) END AS aerolinea_icao,
               origen, destino, CASE WHEN movimiento = 'llegada' THEN origen ELSE destino END AS aeropuerto_otro,
               visto_desde_utc, visto_hasta_utc,
               CASE WHEN movimiento = 'llegada' THEN visto_hasta_utc ELSE visto_desde_utc END AS momento_utc,
               CAST(from_utc_timestamp(CASE WHEN movimiento = 'llegada' THEN visto_hasta_utc ELSE visto_desde_utc END,
                    '{ZONA}') AS TIMESTAMP_NTZ) AS momento_local
        FROM t""", "vuelos", [o_vu],
           "Llegadas y salidas del aeropuerto TNCA vistas por OpenSky. momento = aterrizaje (última vez visto) o despegue (primera vez visto).",
           "un movimiento de un avión")
    q = spark.sql("SELECT sum(CAST(aerolinea_icao IS NULL AS INT)) a, sum(CAST(aeropuerto_otro IS NULL AS INT)) b FROM p_vuelos").first()
    reglas += [("V01", "vuelos", "indicativo sin prefijo de aerolínea (aviación general o vacío)", q.a, "aerolinea_icao nula"),
               ("V02", "vuelos", "aeropuerto de origen o destino desconocido", q.b, "aeropuerto_otro nulo")]

    # ---------------- cruceros (calendario de Aruba Ports Authority) ----------------
    # Una escala de varios días aparece en dos filas: la llegada (salida "****") y otra el día que se va (llegada
    # "****"), casi siempre con el nombre "BUQUE - Dept." pero no siempre (LEGEND OF THE SEAS, 30/12/2026). Se juntan
    # en una sola escala. Los días seguidos de un mismo buque sin ninguna hora (LOGOS HOPE, una semana de abril de
    # 2025) son una sola estadía. "24.00" = 00:00 del día siguiente. Erratas evidentes, con un mapa explícito.
    erratas = {"BRILLANCE OF THE SEAS": "BRILLIANCE OF THE SEAS", "CARIBBEAN PRICNESS": "CARIBBEAN PRINCESS",
               "CARNIVA LEGEND": "CARNIVAL LEGEND", "EXPLORA 1": "EXPLORA I", "SEABOUR OVATION": "SEABOURN OVATION"}
    caso = " ".join(f"WHEN '{a}' THEN '{b}'" for a, b in erratas.items())
    hora = ("CASE WHEN {c} IS NULL THEN NULL WHEN substr({c}, 1, 2) = '24' "
            "THEN to_timestamp_ntz(concat(fecha, ' 00.', substr({c}, 4, 2)), 'yyyy-MM-dd HH.mm') + INTERVAL 1 DAY "
            "ELSE to_timestamp_ntz(concat(fecha, ' ', {c}), 'yyyy-MM-dd HH.mm') END")
    guardar(spark, f"""
        WITH t AS (
            SELECT CAST(fecha AS DATE) AS fecha, upper(trim(buque)) AS buque_original, _fila,
                   upper(buque) RLIKE '\\\\s*-\\\\s*DEPT\\\\.?\\\\s*$' AS es_dept,
                   trim(regexp_replace(regexp_replace(regexp_replace(upper(trim(buque)), '\\\\s*-\\\\s*DEPT\\\\.?\\\\s*$', ''),
                        '\\\\s*\\\\(.*?\\\\)', ''), '^MS ', '')) AS buque0,
                   trim(muelle) AS muelle, pdf AS documento,
                   CASE WHEN llegada RLIKE '^[0-9]{{1,2}}[.][0-9]{{2}}$' THEN lpad(llegada, 5, '0') END AS lle,
                   CASE WHEN salida RLIKE '^[0-9]{{1,2}}[.][0-9]{{2}}$' THEN lpad(salida, 5, '0') END AS sal
            FROM b_cruceros),
        h0 AS (SELECT *, CASE buque0 {caso} ELSE buque0 END AS buque, {hora.format(c='lle')} AS t_lle,
                      {hora.format(c='sal')} AS t_sal,
                      CASE WHEN es_dept OR (lle IS NULL AND sal IS NOT NULL) THEN 'salida'
                           WHEN lle IS NULL AND sal IS NULL THEN 'sin_horas' ELSE 'llegada' END AS fila FROM t),
        -- días seguidos del mismo buque sin ninguna hora: una sola estadía (islas de fechas consecutivas)
        isla AS (SELECT *, date_sub(fecha, CAST(ROW_NUMBER() OVER (PARTITION BY buque ORDER BY fecha) AS INT)) AS grupo
                 FROM h0 WHERE fila = 'sin_horas'),
        estadia AS (SELECT buque, grupo, min(fecha) AS fecha, max(fecha) AS hasta, count(*) AS dias,
                           min_by(buque_original, fecha) AS buque_original, min_by(muelle, fecha) AS muelle,
                           min_by(documento, fecha) AS documento, min(_fila) AS _fila
                    FROM isla GROUP BY buque, grupo),
        h AS (SELECT fecha, buque_original, _fila, es_dept, buque0, muelle, documento, lle, sal, buque, t_lle, t_sal, fila
              FROM h0 WHERE fila <> 'sin_horas'),
        lleg AS (SELECT * FROM h WHERE fila = 'llegada'),
        sal AS (SELECT * FROM h WHERE fila = 'salida'),
        cand AS (  -- para cada fila de salida, la llegada más reciente del mismo buque sin hora de salida (hasta 21 días antes)
            SELECT s._fila AS fila_salida, s.t_sal, s.documento AS doc_salida, l._fila AS fila_llegada,
                   ROW_NUMBER() OVER (PARTITION BY s._fila ORDER BY l.fecha DESC) AS r1
            FROM sal s JOIN lleg l ON l.buque = s.buque AND l.fecha <= s.fecha AND l.fecha >= date_sub(s.fecha, 21)
                                  AND l.t_sal IS NULL),
        cierre AS (
            SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY fila_llegada ORDER BY t_sal) AS r2 FROM cand WHERE r1 = 1)
            WHERE r2 = 1),
        escalas AS (
            SELECT l.fecha, l.buque, l.buque_original, l.muelle, l.documento, l.t_lle AS llegada_local,
                   COALESCE(CASE WHEN l.t_sal < l.t_lle THEN l.t_sal + INTERVAL 1 DAY ELSE l.t_sal END, c.t_sal) AS salida_local,
                   c.fila_salida IS NOT NULL AS varios_dias, CAST(NULL AS BIGINT) AS dias_sin_horas
            FROM lleg l LEFT JOIN cierre c ON c.fila_llegada = l._fila
            UNION ALL  -- salidas cuya llegada no está en los calendarios bajados
            SELECT s.fecha, s.buque, s.buque_original, s.muelle, s.documento, CAST(NULL AS TIMESTAMP_NTZ), s.t_sal, true,
                   CAST(NULL AS BIGINT)
            FROM sal s LEFT ANTI JOIN cierre c ON c.fila_salida = s._fila
            UNION ALL  -- estadías sin horas (una fila por bloque de días seguidos)
            SELECT e.fecha, e.buque, e.buque_original, e.muelle, e.documento, CAST(NULL AS TIMESTAMP_NTZ),
                   CAST(NULL AS TIMESTAMP_NTZ), e.dias > 1, e.dias FROM estadia e)
        SELECT fecha, buque, buque_original, muelle, documento, llegada_local, salida_local, varios_dias,
               CAST((unix_timestamp(salida_local) - unix_timestamp(llegada_local)) / 3600 AS DOUBLE) AS horas_en_puerto,
               COALESCE(dias_sin_horas, datediff(CAST(salida_local AS DATE), fecha) + 1, 1) AS dias_en_puerto
        FROM escalas
        """, "cruceros", [o_cr], "Escalas de cruceros en Oranjestad (calendario público, hora local); las de varios días en una fila.",
           "una escala de un buque")
    q = spark.sql("""SELECT count(*) n, sum(CAST(llegada_local IS NULL AS INT)) a, sum(CAST(salida_local IS NULL AS INT)) b,
                            sum(CAST(varios_dias AND llegada_local IS NOT NULL AS INT)) v,
                            sum(CAST(llegada_local IS NULL AND salida_local IS NULL AND dias_en_puerto > 1 AS INT)) s,
                            sum(CAST(buque <> regexp_replace(buque_original, '\\\\s*-\\\\s*DEPT\\\\.?\\\\s*$', '') AS INT)) e
                     FROM p_cruceros""").first()
    q2 = spark.sql("""SELECT sum(CAST(llegada RLIKE '^24[.]' OR salida RLIKE '^24[.]' AS INT)) h24,
                             sum(CAST(NOT upper(buque) RLIKE 'DEPT' AND llegada = '****' AND salida RLIKE '^[0-9]' AS INT)) sin_dept
                      FROM b_cruceros""").first()
    reglas += [("C01", "cruceros", "escala de varios días partida en dos filas (llegada y salida)", q.v, "unir en una escala"),
               ("C02", "cruceros", "fila de salida sin el sufijo '- Dept.'", q2.sin_dept, "se reconoce como salida y se une"),
               ("C03", "cruceros", "estadía de varios días seguidos sin ninguna hora", q.s, "una escala por estadía (dias_en_puerto)"),
               ("C04", "cruceros", "hora '24.00'", q2.h24, "00:00 del día siguiente"),
               ("C05", "cruceros", "nombre de buque con errata, prefijo MS o paréntesis", q.e, "nombre normalizado"),
               ("C06", "cruceros", "escala sin hora de llegada en los datos", q.a, "llegada nula"),
               ("C06", "cruceros", "escala sin hora de salida en los datos", q.b, "salida nula"),
               ("C01", "cruceros", "filas del calendario -> escalas", spark.table("b_cruceros").count() - q.n, "filas unidas")]

    # ---------------- turismo, clima real y mar ----------------
    guardar(spark, """
        SELECT CAST(substr(mes, 1, 4) AS INT) AS anio, CAST(substr(mes, 6, 2) AS INT) AS mes,
               CAST(turistas_estancia AS BIGINT) AS turistas_estancia, fuente
        FROM b_turismo""", "turismo_mensual", [o_tu], "Turistas de estancia por mes (Aruba Tourism Authority).", "un mes")
    guardar(spark, """
        SELECT codigo AS punto, nombre AS punto_nombre, fecha_hora_utc AS ts_utc, fecha_hora_aruba AS ts_local,
               temperature_2m AS temperatura_c, relative_humidity_2m AS humedad_pct, precipitation AS lluvia_mm,
               cloud_cover AS nubosidad_pct, wind_speed_10m AS viento_kmh, wind_direction_10m AS viento_dir_grados,
               wind_gusts_10m AS rafagas_kmh, shortwave_radiation AS radiacion_wm2, uv_index AS uv,
               CAST(is_day AS BOOLEAN) AS es_de_dia, fuente
        FROM b_clima""", "clima_real_horario", [o_cl], "Clima real por hora en 6 puntos de la isla (reanálisis).",
           "un punto y una hora")
    guardar(spark, """
        SELECT punto, descripcion AS punto_nombre, fecha_hora_utc AS ts_utc,
               CAST(fecha_hora_utc - INTERVAL 4 HOURS AS TIMESTAMP_NTZ) AS ts_local,
               wave_height AS altura_ola_m, wave_period AS periodo_ola_s, wave_direction AS direccion_ola_grados,
               swell_wave_height AS altura_mar_fondo_m, wind_wave_height AS altura_mar_viento_m,
               sea_surface_temperature AS temperatura_mar_c, ocean_current_velocity AS corriente_kmh,
               sea_level_height_msl AS nivel_mar_m, CAST(celda_lat AS DOUBLE) AS latitud, CAST(celda_lon AS DOUBLE) AS longitud
        FROM b_mar""", "mar_horario", [o_mar], "Estado del mar por hora en 3 puntos (Open-Meteo Marine).", "un punto y una hora")

    # ---------------- cuarentena: lo que no pasó las validaciones, con la regla y el motivo ----------------
    q = reduce(lambda a, b: a.unionByName(b), cuarentena)
    q = (q.withColumn("ejecucion_id", F.lit(L.EJECUCION_ID)).withColumn("fecha_carga", F.current_date())
         .select("tabla", "clave", "regla_id", "motivo", "registro", "ejecucion_id", "fecha_carga"))
    guardar(spark, q, "cuarentena", ["plata (reglas de cuarentena)"],
            "Filas que no superaron una validación: tabla, clave, regla, motivo y la fila original en JSON.",
            "una fila rechazada por una regla")

    # ---------------- registro de reglas de calidad ----------------
    filas = [(rid, t, r, int(n or 0), a, ",".join(str(x) for x in R.REGLAS[rid][0]) if rid in R.REGLAS else "")
             for rid, t, r, n, a in reglas]
    reg = spark.createDataFrame(filas, "regla_id string, tabla string, regla string, filas_afectadas long, accion string, "
                                       "problemas_fase1 string")
    destino = L.ruta("plata", "calidad_reglas")
    n = L.escribir(reg, destino)
    L.registrar("plata", "calidad_reglas", destino, reg, n, origen="reglas de 21_lago_plata.py", script=SCRIPT,
                descripcion="Cuántas filas tocó cada regla de calidad en la última ejecución.", grano="una regla")
    for rid, t, r, k, a, _ in filas:
        print(f"  calidad · {rid} {t}: {r}: {k} ({a})")
    spark.stop()


if __name__ == "__main__":
    main()
