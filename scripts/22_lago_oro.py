"""Lago de datos, capa ORO: modelo estrella (Kimball) para los dashboards, construido con Spark SQL desde plata.

Procesos de negocio (una tabla de hechos cada uno) y su grano:
  hecho_eventos              un incidente (accidente, incendio, corte de carril...)            transaccional
  hecho_respuestas           un servicio que acude a un incidente (tiempo estimado de llegada) transaccional
  hecho_lecturas_horarias    una estación meteorológica en una hora                           instantánea periódica
  hecho_vuelos               un aterrizaje o despegue en el aeropuerto (OpenSky)               transaccional
  hecho_escalas_cruceros     una escala de un crucero en Oranjestad                            transaccional
  hecho_turismo_mensual      un mes (turistas de estancia, ATA)                                instantánea periódica
  hecho_clima_real_horario   una estación en una hora, con el clima real de su celda           instantánea periódica
  hecho_mar_horario          un punto del mar en una hora                                      instantánea periódica
Una dimensión es CONFORMADA cuando la usan dos o más hechos (se calcula a partir de las claves foráneas).
Claves sustitutas enteras (_sk); miembros especiales con clave negativa (-1 desconocido o no aplica, -2 vía
inexistente en el catálogo). dim_mes es un resumen conformado de dim_fecha para el hecho mensual.
dim_estacion es una dimensión lentamente cambiante de TIPO 2: sus versiones salen de la historia de cargas de
bronce (plata.estaciones_historia); cuando cambia un atributo vigilado se cierra la versión vieja y se abre otra,
y los hechos se enlazan con la versión vigente en la fecha del hecho (no con la actual).
El oro se reconstruye entero en cada corrida (hechos incluidos), así que las claves se asignan con ROW_NUMBER en un
orden determinista; en un almacén con carga incremental se asignarían como max(sk) + 1.

Además escribe:
  lago/_modelo.json             tablas, columnas, claves, grano, medidas y su aditividad (lo usan 23 y la web)
  sql/oro_modelo_estrella.sql   DDL del modelo (dialecto MySQL 8; probado en 8.4 con los datos: 24_oro_a_mysql.py)
  sql/oro_tablas_spark.sql      CREATE TABLE ... USING PARQUET para registrar el oro en Spark SQL

Uso:  python scripts/22_lago_oro.py
"""
import json
import re
from datetime import date, timedelta as td

from dateutil.easter import easter

import lago_comun as L

SCRIPT = "scripts/22_lago_oro.py"
WEB = L.RAIZ_PROYECTO / "web"
SQL_DIR = L.RAIZ_PROYECTO / "sql"
DESDE, HASTA = date(2019, 1, 1), date(2027, 12, 31)  # el primer evento (2020-01-01 UTC) es 31/12/2019 en Aruba

NOMBRE_TIPO = {"accident": "Accidente", "medical_emergency": "Emergencia médica", "lane_closure": "Corte de carril",
               "fire": "Incendio", "power_outage": "Corte de luz", "public_event": "Evento público", "flood": "Inundación",
               "hazmat_spill": "Vertido peligroso", "storm": "Tormenta", "construction": "Obra"}
CATEGORIA = {"accident": "Emergencias", "medical_emergency": "Emergencias", "fire": "Emergencias",
             "hazmat_spill": "Emergencias", "flood": "Clima", "storm": "Clima", "lane_closure": "Movilidad y obras",
             "construction": "Movilidad y obras", "power_outage": "Servicios públicos", "public_event": "Eventos"}
PRINCIPAL = {"fire": "bomberos", "hazmat_spill": "bomberos", "flood": "bomberos", "storm": "bomberos",
             "power_outage": "bomberos", "medical_emergency": "ambulancia", "accident": "ambulancia",
             "lane_closure": "policia", "construction": "policia", "public_event": "policia"}
SEVERIDAD = [("low", "Baja", 1), ("medium", "Media", 2), ("high", "Alta", 3), ("critical", "Crítica", 4)]
# objetivo orientativo de llegada (scripts/09_servicios_y_eta.py, UMBRAL); la policía no tiene uno definido
SERVICIOS = [("bomberos", "Bomberos", 10.0), ("ambulancia", "Ambulancia", 8.0), ("policia", "Policía", None)]
TIPO_VIA = {"highway": "Autopista", "primary": "Principal", "secondary": "Secundaria", "residential": "Residencial",
            "service": "De servicio"}
MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre",
         "noviembre", "diciembre"]
DIAS = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
PAIS_ICAO = {  # país o territorio por prefijo OACI (2 letras; K y C son Estados Unidos y Canadá)
    "TJ": "Puerto Rico", "TI": "Islas Vírgenes de EE. UU.", "TT": "Trinidad y Tobago", "TB": "Barbados",
    "TF": "Antillas francesas", "TA": "Antigua y Barbuda", "TU": "Islas Vírgenes Británicas", "TQ": "Anguila",
    "TK": "San Cristóbal y Nieves", "TL": "Santa Lucía", "TG": "Granada", "TV": "San Vicente", "TD": "Dominica",
    "TX": "Bermudas", "MD": "República Dominicana", "MK": "Jamaica", "MM": "México", "MP": "Panamá",
    "MR": "Costa Rica", "MU": "Cuba", "MY": "Bahamas", "MW": "Islas Caimán", "MT": "Haití", "MS": "El Salvador",
    "MG": "Guatemala", "MH": "Honduras", "MN": "Nicaragua", "MZ": "Belice", "SK": "Colombia", "SV": "Venezuela",
    "SB": "Brasil", "SD": "Brasil", "SN": "Brasil", "SS": "Brasil", "SW": "Brasil", "SA": "Argentina", "SP": "Perú",
    "SE": "Ecuador", "SC": "Chile", "SL": "Bolivia", "SG": "Paraguay", "SU": "Uruguay", "SM": "Surinam",
    "SY": "Guyana", "SO": "Guayana Francesa", "EH": "Países Bajos", "ED": "Alemania", "ET": "Alemania",
    "EG": "Reino Unido", "EB": "Bélgica", "EI": "Irlanda", "EK": "Dinamarca", "LE": "España", "LP": "Portugal",
    "LF": "Francia", "LI": "Italia", "LS": "Suiza"}
PAIS_TN = {"TNCA": "Aruba", "TNCC": "Curazao", "TNCB": "Bonaire", "TNCM": "Sint Maarten", "TNCE": "Sint Eustatius",
           "TNCS": "Saba"}

NO_ADITIVA = "no aditiva (promediar o recalcular desde los hechos)"
SEMI_ESPACIO = "semiaditiva: se suma en el tiempo, no entre estaciones o puntos (ahí se promedia)"
# claves (pk y fk -> dimensión), grano y, en los hechos, medidas con su aditividad y dimensiones degeneradas.
# Con esto se generan el DDL, la matriz bus y el diagrama en estrella de la web.
MODELO = {
    "dim_fecha": {"pk": ["fecha_sk"], "grano": "un día"},
    "dim_mes": {"pk": ["mes_sk"], "grano": "un mes (resumen conformado de dim_fecha)"},
    "dim_hora": {"pk": ["hora_sk"], "grano": "una hora del día"},
    "dim_estacion": {"pk": ["estacion_sk"], "scd": 2, "grano": "una versión de una estación (tipo 2)"},
    "dim_zona": {"pk": ["zona_sk"], "grano": "un distrito"},
    "dim_via": {"pk": ["via_sk"], "grano": "un tramo de vía"},
    "dim_tipo_evento": {"pk": ["tipo_evento_sk"], "grano": "un tipo de incidente"},
    "dim_severidad": {"pk": ["severidad_sk"], "grano": "un nivel de severidad"},
    "dim_servicio": {"pk": ["servicio_sk"], "grano": "un servicio de emergencia"},
    "dim_base": {"pk": ["base_sk"], "grano": "una base de salida de un servicio"},
    "dim_aerolinea": {"pk": ["aerolinea_sk"], "grano": "una aerolínea"},
    "dim_aeropuerto": {"pk": ["aeropuerto_sk"], "grano": "un aeropuerto"},
    "dim_buque": {"pk": ["buque_sk"], "grano": "un crucero"},
    "dim_muelle": {"pk": ["muelle_sk"], "grano": "un muelle"},
    "dim_punto_mar": {"pk": ["punto_mar_sk"], "grano": "un punto del mar"},
    "hecho_eventos": {
        "pk": ["evento_id"], "tipo": "hecho transaccional", "grano": "un incidente",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "tipo_evento_sk": "dim_tipo_evento",
               "severidad_sk": "dim_severidad", "via_sk": "dim_via", "zona_sk": "dim_zona",
               "estacion_sk": "dim_estacion", "servicio_principal_sk": "dim_servicio"},
        "degeneradas": ["evento_id"],
        "medidas": {"n_eventos": "aditiva", "duracion_min": "aditiva", "eta_min": NO_ADITIVA,
                    "distancia_km": NO_ADITIVA, "radio_m": NO_ADITIVA}},
    "hecho_respuestas": {
        "pk": ["evento_id", "servicio_sk"], "tipo": "hecho transaccional", "grano": "un servicio que acude a un incidente",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "servicio_sk": "dim_servicio", "base_sk": "dim_base",
               "tipo_evento_sk": "dim_tipo_evento", "severidad_sk": "dim_severidad", "zona_sk": "dim_zona"},
        "degeneradas": ["evento_id"],
        "medidas": {"n_respuestas": "aditiva", "minutos_de_exceso": "aditiva", "eta_min": NO_ADITIVA,
                    "fuera_de_objetivo": "bandera: se cuenta o se promedia (% fuera del objetivo)",
                    "distancia_km": NO_ADITIVA, "acceso_m": NO_ADITIVA}},
    "hecho_eventos_estado": {
        "pk": ["evento_id", "version"], "tipo": "hecho de historia de estados (ciclo de vida)",
        "grano": "una versión del estado de un incidente (programado, en curso o resuelto)",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "tipo_evento_sk": "dim_tipo_evento",
               "severidad_sk": "dim_severidad"},
        "degeneradas": ["evento_id", "version", "estado"],
        "medidas": {"n_versiones": "aditiva", "horas_en_estado": "aditiva (horas-evento; nula en la versión actual)"}},
    "hecho_lecturas_horarias": {
        "pk": ["estacion_sk", "fecha_sk", "hora_sk"], "tipo": "hecho de instantánea periódica",
        "grano": "una estación en una hora (hora de Aruba)",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "estacion_sk": "dim_estacion"}, "degeneradas": [],
        "medidas": {"n_lecturas": "aditiva", "lluvia_mm": SEMI_ESPACIO,
                    "temperatura_media": "no aditiva: para agregar, ponderar por n_lecturas",
                    "humedad_media": "no aditiva: ponderar por n_lecturas", "viento_medio": "no aditiva: ponderar por n_lecturas",
                    "presion_media": "no aditiva: ponderar por n_lecturas", "temperatura_max": "no aditiva (máximo)",
                    "temperatura_min": "no aditiva (mínimo)", "viento_max": "no aditiva (máximo)", "uv_max": "no aditiva (máximo)"}},
    "hecho_vuelos": {
        "pk": ["icao24", "movimiento", "momento_local"], "tipo": "hecho transaccional", "grano": "un aterrizaje o despegue en TNCA",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "aerolinea_sk": "dim_aerolinea", "aeropuerto_sk": "dim_aeropuerto"},
        "degeneradas": ["icao24", "indicativo", "movimiento"],
        "medidas": {"n_movimientos": "aditiva", "minutos_seguido": NO_ADITIVA}},
    "hecho_escalas_cruceros": {
        "pk": ["buque_sk", "fecha_sk"], "tipo": "hecho transaccional", "grano": "una escala de un crucero",
        "fk": {"fecha_sk": "dim_fecha", "hora_llegada_sk": "dim_hora", "buque_sk": "dim_buque", "muelle_sk": "dim_muelle"},
        "degeneradas": [],
        "medidas": {"n_escalas": "aditiva", "horas_en_puerto": "aditiva", "dias_en_puerto": "aditiva (días-buque)"}},
    "hecho_turismo_mensual": {
        "pk": ["mes_sk"], "tipo": "hecho de instantánea periódica", "grano": "un mes", "fk": {"mes_sk": "dim_mes"},
        "degeneradas": [], "medidas": {"turistas_estancia": "aditiva (llegadas del mes)"}},
    "hecho_clima_real_horario": {
        "pk": ["estacion_sk", "fecha_sk", "hora_sk"], "tipo": "hecho de instantánea periódica",
        "grano": "una estación en una hora (clima real de su celda)",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "estacion_sk": "dim_estacion"}, "degeneradas": [],
        "medidas": {"lluvia_mm": SEMI_ESPACIO, "temperatura_c": NO_ADITIVA, "humedad_pct": NO_ADITIVA,
                    "nubosidad_pct": NO_ADITIVA, "viento_kmh": NO_ADITIVA, "rafagas_kmh": NO_ADITIVA,
                    "radiacion_wm2": NO_ADITIVA, "uv": NO_ADITIVA}},
    "hecho_mar_horario": {
        "pk": ["punto_mar_sk", "fecha_sk", "hora_sk"], "tipo": "hecho de instantánea periódica", "grano": "un punto del mar en una hora",
        "fk": {"fecha_sk": "dim_fecha", "hora_sk": "dim_hora", "punto_mar_sk": "dim_punto_mar"}, "degeneradas": [],
        "medidas": {"altura_ola_m": NO_ADITIVA, "periodo_ola_s": NO_ADITIVA, "temperatura_mar_c": NO_ADITIVA,
                    "corriente_kmh": NO_ADITIVA, "nivel_mar_m": NO_ADITIVA}},
}

# dim_estacion de tipo 2: una versión por cada cambio de los atributos vigilados entre cargas de bronce
SQL_DIM_ESTACION = """
    WITH c AS (
        SELECT *, to_json(struct(codigo, nombre, distrito, activa, latitud, longitud, elevacion_m)) AS atributos
        FROM p_estaciones_historia),
    d AS (SELECT *, LAG(atributos) OVER (PARTITION BY estacion_id ORDER BY fecha_carga) AS antes FROM c),
    v AS (SELECT * FROM d WHERE antes IS NULL OR antes <> atributos),   -- primera carga de cada versión
    w AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY estacion_id ORDER BY fecha_carga) AS version,
                 LEAD(fecha_carga) OVER (PARTITION BY estacion_id ORDER BY fecha_carga) AS siguiente FROM v),
    u AS (SELECT estacion_id, max(fecha_carga) AS ultima_vista FROM p_estaciones_historia GROUP BY estacion_id),
    g AS (SELECT max(fecha_carga) AS ultima_carga FROM p_estaciones_historia)
    SELECT CAST(ROW_NUMBER() OVER (ORDER BY w.codigo, w.version) AS INT) AS estacion_sk, w.estacion_id, w.codigo,
           w.nombre, w.distrito, w.latitud, w.longitud, w.elevacion_m, w.activa, CAST(w.version AS INT) AS version,
           CASE WHEN w.version = 1 THEN DATE'1900-01-01' ELSE w.fecha_carga END AS valido_desde,
           COALESCE(date_sub(w.siguiente, 1), CASE WHEN u.ultima_vista < g.ultima_carga THEN u.ultima_vista
                                                   ELSE DATE'9999-12-31' END) AS valido_hasta,
           w.siguiente IS NULL AND u.ultima_vista = g.ultima_carga AS es_actual
    FROM w JOIN u ON u.estacion_id = w.estacion_id CROSS JOIN g
    UNION ALL SELECT -1, NULL, NULL, 'Desconocida', NULL, NULL, NULL, NULL, NULL, 1, DATE'1900-01-01', DATE'9999-12-31', true"""


def festivos(anio):
    """Feriados oficiales de Aruba (fijos y los que dependen de la Pascua)."""
    p = easter(anio)
    rey = date(anio, 4, 27) if date(anio, 4, 27).weekday() != 6 else date(anio, 4, 26)
    return {date(anio, 1, 1): "Año Nuevo", date(anio, 1, 25): "Día de Betico Croes",
            p - td(days=48): "Lunes de Carnaval", date(anio, 3, 18): "Día del Himno y la Bandera",
            p - td(days=2): "Viernes Santo", p + td(days=1): "Lunes de Pascua", rey: "Día del Rey",
            date(anio, 5, 1): "Día del Trabajo", p + td(days=39): "Día de la Ascensión",
            date(anio, 12, 25): "Navidad", date(anio, 12, 26): "Segundo día de Navidad"}


def mapa_js(nombre):
    """Lee un objeto {CLAVE: "texto"} de web/vuelos.js (aerolíneas y ciudades: una sola fuente de verdad)."""
    txt = (WEB / "vuelos.js").read_text(encoding="utf-8")
    m = re.search(r"const " + nombre + r" = \{(.*?)\};", txt, re.S)
    return dict(re.findall(r'(\w+): "([^"]+)"', m.group(1))) if m else {}


def tipo_tabla(nombre):
    """Tipo de una tabla: el de los hechos está en MODELO; una dimensión es conformada si la usan 2 o más hechos."""
    m = MODELO[nombre]
    if nombre.startswith("hecho_"):
        return m["tipo"]
    usos = [h for h, x in MODELO.items() if h.startswith("hecho_") and nombre in x.get("fk", {}).values()]
    t = "dimensión conformada" if len(usos) > 1 else "dimensión"
    return t + (" (lentamente cambiante, tipo 2)" if m.get("scd") == 2 else "")


def main():
    spark = L.sesion_spark("aruba-oro")
    for t in ["eventos", "eventos_estados", "respuestas", "lecturas", "estaciones", "estaciones_historia", "vias", "vuelos", "cruceros",
              "turismo_mensual", "clima_real_horario", "mar_horario", "servicios_osm"]:
        L.leer(spark, L.ruta("plata", t)).createOrReplaceTempView(f"p_{t}")
    vistas = {}

    def guardar(nombre, df, desde, descripcion, particiones=None):
        destino = L.ruta("oro", nombre)
        n = L.escribir(df, destino, particiones=particiones)
        L.registrar("oro", nombre, destino, df, n, origen=", ".join(desde), script=SCRIPT, descripcion=descripcion,
                    particiones=particiones, desde=desde, grano=MODELO[nombre]["grano"])
        v = L.leer(spark, destino)
        v.createOrReplaceTempView(nombre)
        vistas[nombre] = (v, n, particiones or [])
        print(f"oro/{nombre}: {n:,} filas ({L.tamano_mb(destino)} MB)")

    # ================= DIMENSIONES =================
    fest = [(d, n) for a in range(DESDE.year, HASTA.year + 1) for d, n in festivos(a).items()]
    spark.createDataFrame(fest, "fecha date, nombre_festivo string").createOrReplaceTempView("festivos")
    meses = ", ".join(f"'{m}'" for m in MESES)
    dias = ", ".join(f"'{d}'" for d in DIAS)
    guardar("dim_fecha", spark.sql(f"""
        WITH d AS (SELECT explode(sequence(DATE'{DESDE}', DATE'{HASTA}', INTERVAL 1 DAY)) AS fecha),
        e AS (SELECT d.fecha, ((dayofweek(d.fecha) + 5) % 7) + 1 AS dia_semana, f.nombre_festivo
              FROM d LEFT JOIN festivos f ON f.fecha = d.fecha)
        SELECT CAST(date_format(fecha, 'yyyyMMdd') AS INT) AS fecha_sk, fecha, year(fecha) AS anio,
               quarter(fecha) AS trimestre, month(fecha) AS mes, element_at(array({meses}), month(fecha)) AS nombre_mes,
               date_format(fecha, 'yyyy-MM') AS anio_mes, CAST(year(fecha) * 100 + month(fecha) AS INT) AS mes_sk,
               day(fecha) AS dia, dia_semana, element_at(array({dias}), dia_semana) AS nombre_dia,
               extract(YEAROFWEEK FROM fecha) AS anio_iso, weekofyear(fecha) AS semana_iso,
               concat(extract(YEAROFWEEK FROM fecha), '-W', lpad(CAST(weekofyear(fecha) AS STRING), 2, '0')) AS semana_etiqueta,
               dia_semana >= 6 AS es_fin_de_semana, nombre_festivo IS NOT NULL AS es_festivo, nombre_festivo,
               NOT (dia_semana >= 6 OR nombre_festivo IS NOT NULL) AS es_laborable,
               CASE WHEN (month(fecha) = 12 AND day(fecha) >= 15) OR month(fecha) IN (1, 2, 3)
                         OR (month(fecha) = 4 AND day(fecha) <= 14) THEN 'alta' ELSE 'baja' END AS temporada
        FROM e"""), ["calendario generado", "feriados de Aruba"],
            "Calendario 2019-2027 con feriados de Aruba, semana ISO y temporada turística.")
    guardar("dim_mes", spark.sql("""
        SELECT mes_sk, anio, trimestre, mes, first(nombre_mes) AS nombre_mes, first(anio_mes) AS anio_mes,
               count(*) AS dias, sum(CAST(temporada = 'alta' AS INT)) AS dias_temporada_alta,
               sum(CAST(es_festivo AS INT)) AS dias_festivos
        FROM dim_fecha GROUP BY mes_sk, anio, trimestre, mes"""), ["oro.dim_fecha"],
            "Meses: resumen conformado de dim_fecha (mismas etiquetas) para los hechos de grano mensual.")

    guardar("dim_hora", spark.sql("""
        SELECT h AS hora_sk, h AS hora, format_string('%02d:00', h) AS etiqueta,
               CASE WHEN h < 6 THEN 'madrugada' WHEN h < 12 THEN 'mañana' WHEN h < 18 THEN 'tarde' ELSE 'noche' END AS franja,
               h IN (7, 8, 17, 18) AS es_hora_pico
        FROM (SELECT explode(sequence(0, 23)) AS h)
        UNION ALL SELECT -1, NULL, 'sin hora', 'sin dato', false"""), ["generada"],
            "Horas del día (hora de Aruba) con franja y horas pico (7-8 y 17-18 h, las del tráfico del gemelo 3D).")

    guardar("dim_estacion", spark.sql(SQL_DIM_ESTACION), ["plata.estaciones_historia"],
            "Estaciones meteorológicas, tipo 2: una fila por versión; valido_desde, valido_hasta y es_actual.")

    guardar("dim_zona", spark.sql("""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY distrito) AS INT) AS zona_sk, distrito
        FROM (SELECT DISTINCT distrito FROM p_estaciones_historia)
        UNION ALL SELECT -1, 'Desconocida'"""), ["plata.estaciones_historia"],
            "Distritos. La zona de un incidente es el distrito de la estación meteorológica más cercana (aproximación).")

    tv = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in TIPO_VIA.items())
    guardar("dim_via", spark.sql(f"""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY via_id) AS INT) AS via_sk, via_id, nombre, tipo_via,
               CASE tipo_via {tv} ELSE tipo_via END AS tipo_via_nombre, carriles, limite_kmh, longitud_m
        FROM p_vias
        UNION ALL SELECT -1, NULL, 'Sin vía asociada', NULL, 'No aplica', NULL, NULL, NULL
        UNION ALL SELECT -2, NULL, 'Vía inexistente en el catálogo', NULL, 'Error de dato', NULL, NULL, NULL"""),
            ["plata.vias"], "Tramos de vía; -1 incidente sin vía, -2 road_id que no existe en /roads.")

    filas = [(i + 1, k, NOMBRE_TIPO[k], CATEGORIA[k], PRINCIPAL[k], CATEGORIA[k] == "Emergencias")
             for i, k in enumerate(NOMBRE_TIPO)] + [(-1, None, "Desconocido", "Desconocida", None, False)]
    guardar("dim_tipo_evento", spark.createDataFrame(
        filas, "tipo_evento_sk int, codigo string, nombre string, categoria string, servicio_principal string, es_emergencia boolean"),
            ["scripts/09 (servicio principal)"], "Tipos de incidente con categoría y servicio que acude primero.")
    guardar("dim_severidad", spark.createDataFrame([(o, c, n, o) for c, n, o in SEVERIDAD] + [(-1, None, "Desconocida", 0)],
                                                   "severidad_sk int, codigo string, nombre string, orden int"),
            ["API"], "Niveles de severidad ordenados.")
    guardar("dim_servicio", spark.createDataFrame(
        [(i + 1, c, n, o) for i, (c, n, o) in enumerate(SERVICIOS)] + [(-1, None, "Sin servicio", None)],
        "servicio_sk int, codigo string, nombre string, objetivo_min double"),
            ["scripts/09 (UMBRAL)"], "Servicios de emergencia con su tiempo objetivo de llegada (orientativo).")

    # bases de salida (las de scripts/09: OSM). Las que no tienen nombre en OSM vienen como "(lat, lon)": si hay una
    # base con nombre del mismo servicio a menos de 300 m, se nombra por ella. Una base con nombre pegada (menos de
    # 150 m) a un hospital que no es ella misma lleva el hospital entre paréntesis (p. ej. Respaldo, junto al Oduber).
    # El servicio queda como atributo de texto (no como clave foránea a dim_servicio: estrella, no copo de nieve).
    guardar("dim_base", spark.sql("""
        WITH b AS (SELECT DISTINCT servicio, base FROM p_respuestas WHERE base IS NOT NULL),
        c AS (
            SELECT b.servicio, b.base, b.base LIKE '(%' AS sin_nombre,
                   COALESCE(try_cast(nullif(regexp_extract(b.base, '^[(]([-0-9.]+),', 1), '') AS DOUBLE), o.lat) AS latitud,
                   COALESCE(try_cast(nullif(regexp_extract(b.base, ', ([-0-9.]+)[)]$', 1), '') AS DOUBLE), o.lon) AS longitud
            FROM b LEFT JOIN (SELECT nombre, first(latitud) AS lat, first(longitud) AS lon FROM p_servicios_osm
                              GROUP BY nombre) o ON o.nombre = b.base),
        d AS (
            SELECT c.servicio, c.base, o.nombre AS lugar, o.servicio AS servicio_lugar,
                   sqrt(pow(o.latitud - c.latitud, 2) + pow((o.longitud - c.longitud) * 0.9763, 2)) * 111320 AS metros
            FROM c JOIN p_servicios_osm o ON o.nombre NOT LIKE '(%' AND o.nombre <> c.base),
        cerca AS (
            SELECT servicio, base,
                   min_by(lugar, metros) FILTER (WHERE servicio_lugar = servicio) AS mismo_servicio,
                   min(metros) FILTER (WHERE servicio_lugar = servicio) AS metros_mismo,
                   min_by(lugar, metros) FILTER (WHERE lugar LIKE '%Hospital%') AS hospital,
                   min(metros) FILTER (WHERE lugar LIKE '%Hospital%') AS metros_hospital
            FROM d GROUP BY servicio, base)
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY c.servicio, c.base) AS INT) AS base_sk, c.servicio, c.base AS nombre,
               CASE WHEN c.sin_nombre AND k.metros_mismo < 300 THEN concat('Sin nombre en OSM, junto a ', k.mismo_servicio)
                    WHEN c.sin_nombre THEN concat('Sin nombre en OSM ', c.base)
                    WHEN c.base NOT LIKE '%Hospital%' AND k.metros_hospital < 150 THEN concat(c.base, ' (junto a ', k.hospital, ')')
                    ELSE c.base END AS nombre_visible,
               NOT c.sin_nombre AS tiene_nombre_osm, c.latitud, c.longitud,
               CASE WHEN c.sin_nombre AND k.metros_mismo < 300 THEN k.mismo_servicio
                    WHEN NOT c.sin_nombre AND c.base NOT LIKE '%Hospital%' AND k.metros_hospital < 150 THEN k.hospital END AS lugar_cercano,
               round(CASE WHEN c.sin_nombre AND k.metros_mismo < 300 THEN k.metros_mismo
                          WHEN NOT c.sin_nombre AND c.base NOT LIKE '%Hospital%' AND k.metros_hospital < 150 THEN k.metros_hospital END, 0)
                   AS metros_al_lugar_cercano
        FROM c LEFT JOIN cerca k ON k.servicio = c.servicio AND k.base = c.base
        UNION ALL SELECT -1, NULL, NULL, 'Sin base (evento fuera de la red vial)', false, NULL, NULL, NULL, NULL"""),
            ["plata.respuestas", "plata.servicios_osm"], "Bases de salida de ambulancias, bomberos y policía (OpenStreetMap).")

    aer = mapa_js("AEROLINEA")
    spark.createDataFrame(list(aer.items()) or [("", "")], "codigo string, nombre string").createOrReplaceTempView("mapa_aer")
    guardar("dim_aerolinea", spark.sql("""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.codigo) AS INT) AS aerolinea_sk, a.codigo AS codigo_icao,
               COALESCE(m.nombre, concat('Aerolínea ', a.codigo)) AS nombre,
               CASE WHEN a.codigo = 'MTN' THEN 'carga' WHEN m.nombre IS NULL THEN 'sin identificar' ELSE 'pasajeros' END AS tipo
        FROM (SELECT DISTINCT aerolinea_icao AS codigo FROM p_vuelos WHERE aerolinea_icao IS NOT NULL) a
        LEFT JOIN mapa_aer m ON m.codigo = a.codigo
        UNION ALL SELECT -1, NULL, 'Sin aerolínea (aviación general o sin indicativo)', 'aviación general'"""),
            ["plata.vuelos", "web/vuelos.js (nombres)"], "Aerolíneas por prefijo OACI del indicativo.")

    ciu = mapa_js("CIUDAD")
    spark.createDataFrame(list(ciu.items()) or [("", "")], "codigo string, nombre string").createOrReplaceTempView("mapa_ciu")
    spark.createDataFrame(list(PAIS_ICAO.items()), "prefijo string, pais string").createOrReplaceTempView("mapa_pais")
    spark.createDataFrame(list(PAIS_TN.items()), "codigo string, pais string").createOrReplaceTempView("mapa_tn")
    guardar("dim_aeropuerto", spark.sql("""
        WITH a AS (SELECT DISTINCT aeropuerto_otro AS codigo FROM p_vuelos WHERE aeropuerto_otro IS NOT NULL)
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.codigo) AS INT) AS aeropuerto_sk, a.codigo AS codigo_icao,
               COALESCE(c.nombre, a.codigo) AS nombre,
               COALESCE(t.pais, p.pais, CASE substr(a.codigo, 1, 1) WHEN 'K' THEN 'Estados Unidos' WHEN 'C' THEN 'Canadá' END,
                        'Otro') AS pais,
               CASE WHEN a.codigo LIKE 'TN%' THEN 'Caribe neerlandés'
                    WHEN substr(a.codigo, 1, 1) IN ('K', 'C') THEN 'Norteamérica'
                    WHEN substr(a.codigo, 1, 1) IN ('M', 'T') THEN 'Caribe y Centroamérica'
                    WHEN substr(a.codigo, 1, 1) = 'S' THEN 'Sudamérica'
                    WHEN substr(a.codigo, 1, 1) IN ('E', 'L') THEN 'Europa' ELSE 'Otra' END AS region
        FROM a LEFT JOIN mapa_ciu c ON c.codigo = a.codigo LEFT JOIN mapa_tn t ON t.codigo = a.codigo
        LEFT JOIN mapa_pais p ON p.prefijo = substr(a.codigo, 1, 2)
        UNION ALL SELECT -1, NULL, 'Desconocido', 'Desconocido', 'Desconocida'"""),
            ["plata.vuelos", "web/vuelos.js (ciudades)", "prefijos OACI"], "Aeropuertos del otro extremo del vuelo.")

    guardar("dim_buque", spark.sql("""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY buque) AS INT) AS buque_sk, buque AS nombre
        FROM (SELECT DISTINCT buque FROM p_cruceros)
        UNION ALL SELECT -1, 'Desconocido'"""), ["plata.cruceros"], "Cruceros (nombre normalizado).")
    guardar("dim_muelle", spark.sql("""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY muelle) AS INT) AS muelle_sk, muelle AS codigo,
               concat('Muelle ', muelle) AS nombre
        FROM (SELECT DISTINCT muelle FROM p_cruceros WHERE muelle IS NOT NULL AND muelle <> '')
        UNION ALL SELECT -1, NULL, 'Sin muelle asignado'"""), ["plata.cruceros"], "Muelles del puerto de cruceros.")
    guardar("dim_punto_mar", spark.sql("""
        SELECT CAST(ROW_NUMBER() OVER (ORDER BY punto) AS INT) AS punto_mar_sk, punto AS codigo, punto_nombre AS nombre,
               latitud, longitud
        FROM (SELECT punto, first(punto_nombre) AS punto_nombre, first(latitud) AS latitud, first(longitud) AS longitud
              FROM p_mar_horario GROUP BY punto)
        UNION ALL SELECT -1, NULL, 'Desconocido', NULL, NULL"""), ["plata.mar_horario"],
            "Puntos del mar con datos de oleaje (celda del modelo de Open-Meteo Marine).")

    # ================= HECHOS =================
    # Las búsquedas en dim_estacion usan la versión vigente en la fecha del hecho (tipo 2), no la actual.
    guardar("hecho_eventos", spark.sql("""
        WITH cerca AS (  -- estación meteorológica más cercana (distancia plana, longitud corregida por cos 12,5°)
            SELECT e.evento_id,
                   min_by(s.estacion_id, pow(e.latitud - s.latitud, 2) + pow((e.longitud - s.longitud) * 0.9763, 2)) AS estacion_id
            FROM p_eventos e CROSS JOIN p_estaciones s GROUP BY e.evento_id),
        pri AS (SELECT evento_id, eta_min, distancia_km FROM p_respuestas WHERE es_principal)
        SELECT e.evento_id, CAST(date_format(e.inicio_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(e.inicio_local) AS hora_sk,
               COALESCE(t.tipo_evento_sk, -1) AS tipo_evento_sk, COALESCE(sv.severidad_sk, -1) AS severidad_sk,
               CASE e.estado_via WHEN 'sin_via' THEN -1 WHEN 'inexistente' THEN -2 ELSE COALESCE(v.via_sk, -2) END AS via_sk,
               COALESCE(z.zona_sk, -1) AS zona_sk, COALESCE(de.estacion_sk, -1) AS estacion_sk,
               COALESCE(se.servicio_sk, -1) AS servicio_principal_sk,
               e.inicio_local, e.fin_local, e.latitud, e.longitud, e.radio_m, e.duracion_min,
               p.eta_min, p.distancia_km, e.estado_actual = 'resuelto' AS resuelto, e.estado_actual, e.en_tierra,
               e.inicio_redondeado, e.kafka_publicado, 1 AS n_eventos, e.anio
        FROM p_eventos e
        LEFT JOIN dim_tipo_evento t ON t.codigo = e.tipo
        LEFT JOIN dim_severidad sv ON sv.codigo = e.severidad
        LEFT JOIN dim_via v ON v.via_id = e.via_id
        LEFT JOIN cerca c ON c.evento_id = e.evento_id
        LEFT JOIN dim_estacion de ON de.estacion_id = c.estacion_id
                                 AND CAST(e.inicio_local AS DATE) BETWEEN de.valido_desde AND de.valido_hasta
        LEFT JOIN dim_zona z ON z.distrito = de.distrito
        LEFT JOIN dim_servicio se ON se.codigo = t.servicio_principal
        LEFT JOIN pri p ON p.evento_id = e.evento_id"""),
            ["plata.eventos", "plata.respuestas", "plata.estaciones"],
            "Un incidente por fila, con el tiempo estimado de llegada de su servicio principal (rol de dim_servicio).",
            particiones=["anio"])

    guardar("hecho_respuestas", spark.sql("""
        SELECT r.evento_id, f.fecha_sk, f.hora_sk, se.servicio_sk, COALESCE(b.base_sk, -1) AS base_sk, f.tipo_evento_sk,
               f.severidad_sk, f.zona_sk, r.eta_min, r.distancia_km, r.acceso_m, r.es_principal,
               CASE WHEN se.objetivo_min IS NULL OR r.eta_min IS NULL THEN NULL ELSE r.eta_min > se.objetivo_min END AS fuera_de_objetivo,
               CASE WHEN se.objetivo_min IS NULL OR r.eta_min IS NULL THEN NULL
                    ELSE greatest(r.eta_min - se.objetivo_min, 0) END AS minutos_de_exceso,
               1 AS n_respuestas
        FROM p_respuestas r JOIN hecho_eventos f ON f.evento_id = r.evento_id JOIN dim_servicio se ON se.codigo = r.servicio
        LEFT JOIN dim_base b ON b.servicio = r.servicio AND b.nombre = r.base"""),
            ["plata.respuestas", "oro.hecho_eventos", "oro.dim_base"], "Un servicio que acude a un incidente.")

    guardar("hecho_eventos_estado", spark.sql("""
        SELECT s.evento_id, s.version, s.estado, f.tipo_evento_sk,
               COALESCE(sv.severidad_sk, -1) AS severidad_sk,
               CAST(date_format(s.valido_desde_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(s.valido_desde_local) AS hora_sk,
               s.valido_desde_utc, s.valido_hasta_utc, s.fin_publicado_utc, s.es_actual, s.origen,
               CAST((unix_timestamp(s.valido_hasta_utc) - unix_timestamp(s.valido_desde_utc)) / 3600 AS DOUBLE) AS horas_en_estado,
               1 AS n_versiones
        FROM p_eventos_estados s JOIN hecho_eventos f ON f.evento_id = s.evento_id
        LEFT JOIN dim_severidad sv ON sv.codigo = s.severidad"""),
            ["plata.eventos_estados", "oro.hecho_eventos", "oro.dim_severidad"],
            "Ciclo de vida de los incidentes: cada versión de su estado según las extracciones (estado actual y evolución).")

    guardar("hecho_lecturas_horarias", spark.sql("""
        WITH l AS (SELECT *, CAST(date_trunc('HOUR', ts_local) AS TIMESTAMP_NTZ) AS hora_local FROM p_lecturas)
        SELECT CAST(date_format(l.hora_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(l.hora_local) AS hora_sk,
               COALESCE(d.estacion_sk, -1) AS estacion_sk, l.hora_local,
               avg(l.temperatura_c) AS temperatura_media, max(l.temperatura_c) AS temperatura_max,
               min(l.temperatura_c) AS temperatura_min, avg(l.humedad_pct) AS humedad_media,
               avg(l.viento_kmh) AS viento_medio, max(l.viento_kmh) AS viento_max, avg(l.presion_hpa) AS presion_media,
               sum(l.lluvia_mm) AS lluvia_mm, max(l.uv) AS uv_max, avg(l.uv) AS uv_medio,
               avg(l.visibilidad_km) AS visibilidad_media, count(*) AS n_lecturas,
               year(l.hora_local) AS anio, month(l.hora_local) AS mes
        FROM l LEFT JOIN dim_estacion d ON d.estacion_id = l.estacion_id
                                       AND CAST(l.hora_local AS DATE) BETWEEN d.valido_desde AND d.valido_hasta
        GROUP BY 1, 2, 3, 4, year(l.hora_local), month(l.hora_local)"""), ["plata.lecturas"],
            "Medias, máximos y sumas por estación y hora. Las medias no son aditivas: para agregar, ponderar por n_lecturas.",
            particiones=["anio", "mes"])

    guardar("hecho_vuelos", spark.sql("""
        SELECT CAST(date_format(v.momento_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(v.momento_local) AS hora_sk,
               COALESCE(a.aerolinea_sk, -1) AS aerolinea_sk, COALESCE(p.aeropuerto_sk, -1) AS aeropuerto_sk,
               v.movimiento, v.icao24, v.indicativo, v.momento_local,
               CAST((unix_timestamp(v.visto_hasta_utc) - unix_timestamp(v.visto_desde_utc)) / 60 AS DOUBLE) AS minutos_seguido,
               1 AS n_movimientos
        FROM p_vuelos v LEFT JOIN dim_aerolinea a ON a.codigo_icao = v.aerolinea_icao
        LEFT JOIN dim_aeropuerto p ON p.codigo_icao = v.aeropuerto_otro"""), ["plata.vuelos"],
            "Un aterrizaje o despegue en el aeropuerto Reina Beatrix (TNCA).")

    guardar("hecho_escalas_cruceros", spark.sql("""
        SELECT CAST(date_format(c.fecha, 'yyyyMMdd') AS INT) AS fecha_sk, COALESCE(hour(c.llegada_local), -1) AS hora_llegada_sk,
               COALESCE(b.buque_sk, -1) AS buque_sk, COALESCE(m.muelle_sk, -1) AS muelle_sk, c.llegada_local, c.salida_local,
               c.horas_en_puerto, c.dias_en_puerto, c.varios_dias, 1 AS n_escalas
        FROM p_cruceros c LEFT JOIN dim_buque b ON b.nombre = c.buque LEFT JOIN dim_muelle m ON m.codigo = c.muelle"""),
            ["plata.cruceros"], "Una escala de un crucero en Oranjestad (las de varios días, en una fila).")

    guardar("hecho_turismo_mensual", spark.sql("""
        SELECT CAST(anio * 100 + mes AS INT) AS mes_sk, turistas_estancia, fuente FROM p_turismo_mensual"""),
            ["plata.turismo_mensual"], "Turistas de estancia por mes (ATA).")

    guardar("hecho_clima_real_horario", spark.sql("""
        SELECT CAST(date_format(c.ts_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(c.ts_local) AS hora_sk,
               COALESCE(d.estacion_sk, -1) AS estacion_sk, c.ts_local, c.temperatura_c, c.humedad_pct, c.lluvia_mm,
               c.nubosidad_pct, c.viento_kmh, c.viento_dir_grados, c.rafagas_kmh, c.radiacion_wm2, c.uv, c.es_de_dia, c.fuente
        FROM p_clima_real_horario c
        LEFT JOIN dim_estacion d ON d.codigo = c.punto AND CAST(c.ts_local AS DATE) BETWEEN d.valido_desde AND d.valido_hasta"""),
            ["plata.clima_real_horario", "oro.dim_estacion"],
            "Clima real por hora (reanálisis) en la celda de 6 estaciones: se cruza con las lecturas simuladas por estacion_sk.")

    guardar("hecho_mar_horario", spark.sql("""
        SELECT CAST(date_format(m.ts_local, 'yyyyMMdd') AS INT) AS fecha_sk, hour(m.ts_local) AS hora_sk,
               COALESCE(p.punto_mar_sk, -1) AS punto_mar_sk, m.ts_local, m.altura_ola_m, m.periodo_ola_s,
               m.direccion_ola_grados, m.altura_mar_fondo_m, m.altura_mar_viento_m, m.temperatura_mar_c, m.corriente_kmh,
               m.nivel_mar_m
        FROM p_mar_horario m LEFT JOIN dim_punto_mar p ON p.codigo = m.punto"""), ["plata.mar_horario", "oro.dim_punto_mar"],
            "Valores horarios del mar (Open-Meteo Marine).")

    # ================= INTEGRIDAD REFERENCIAL Y CONCILIACIÓN =================
    errores = []
    for h, meta in MODELO.items():
        for fk, dim in meta.get("fk", {}).items():
            pk = MODELO[dim]["pk"][0]
            huerf = spark.sql(f"SELECT count(*) FROM {h} f LEFT ANTI JOIN {dim} d ON d.{pk} = f.{fk}").first()[0]
            nulas = spark.sql(f"SELECT count(*) FROM {h} WHERE {fk} IS NULL").first()[0]
            if huerf or nulas:
                errores.append(f"{h}.{fk} -> {dim}: {huerf} huérfanas, {nulas} nulas")
    for h, p in [("hecho_eventos", "p_eventos"), ("hecho_eventos_estado", "p_eventos_estados"), ("hecho_respuestas", "p_respuestas"), ("hecho_vuelos", "p_vuelos"),
                 ("hecho_escalas_cruceros", "p_cruceros"), ("hecho_clima_real_horario", "p_clima_real_horario"),
                 ("hecho_mar_horario", "p_mar_horario")]:
        a, b = vistas[h][1], spark.table(p).count()
        if a != b:
            errores.append(f"{h}: {a} filas frente a {b} en plata")
    n_lec = spark.sql("SELECT sum(n_lecturas) FROM hecho_lecturas_horarias").first()[0]
    if n_lec != spark.table("p_lecturas").count():
        errores.append(f"hecho_lecturas_horarias: {n_lec} lecturas frente a {spark.table('p_lecturas').count()}")
    for h, meta in MODELO.items():  # unicidad de la clave declarada
        pk = ", ".join(meta["pk"])
        rep = spark.sql(f"SELECT count(*) FROM (SELECT {pk} FROM {h} GROUP BY {pk} HAVING count(*) > 1)").first()[0]
        if rep:
            errores.append(f"{h}: {rep} claves ({pk}) repetidas")
    # tipo 2: las versiones de una misma estación no se solapan y una sola es la actual
    sol = spark.sql("""SELECT count(*) FROM dim_estacion a JOIN dim_estacion b ON a.estacion_id = b.estacion_id
                       AND a.estacion_sk < b.estacion_sk AND a.valido_desde <= b.valido_hasta AND b.valido_desde <= a.valido_hasta""").first()[0]
    if sol:
        errores.append(f"dim_estacion: {sol} pares de versiones solapadas")
    print("integridad:", "OK (0 claves huérfanas ni nulas, conteos conciliados con plata, claves únicas, versiones sin solapes)"
          if not errores else errores)

    # ================= METADATOS, DDL =================
    modelo = {"tablas": {}, "generado_por": SCRIPT}
    for nombre, meta in MODELO.items():
        v, n, part = vistas[nombre]
        modelo["tablas"][nombre] = {**meta, "tipo": tipo_tabla(nombre), "filas": n, "particiones": part,
                                    "columnas": [[c, t] for c, t in v.dtypes if c not in part]}
    (L.RAIZ_PROYECTO / "lago" / "_modelo.json").write_text(json.dumps(modelo, ensure_ascii=False, indent=1), encoding="utf-8")
    escribir_ddl(modelo)
    spark.stop()
    if errores:
        raise SystemExit("ERRORES DE INTEGRIDAD: " + "; ".join(errores))


def tipo_sql(t):
    return {"int": "INT", "bigint": "BIGINT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
            "timestamp": "DATETIME", "timestamp_ntz": "DATETIME"}.get(t, "VARCHAR(255)")


def escribir_ddl(modelo):
    SQL_DIR.mkdir(exist_ok=True)
    ddl = ["-- Proyecto Aruba: modelo estrella de la capa oro (generado por scripts/22_lago_oro.py; no editar a mano)",
           "-- Dialecto MySQL 8 (probado en MySQL 8.4 con los datos cargados: scripts/24_oro_a_mysql.py).",
           "-- Dimensiones primero, hechos después (por las claves foráneas).", ""]
    spark_ddl = ["-- Proyecto Aruba: tablas de la capa oro sobre los Parquet del lago, para Spark SQL (no es sintaxis de Hive).",
                 "-- Generado por scripts/22_lago_oro.py con la ubicación real del lago (local o HDFS).", "",
                 "CREATE DATABASE IF NOT EXISTS aruba_oro;", "USE aruba_oro;", ""]
    orden = [t for t in modelo["tablas"] if t.startswith("dim_")] + [t for t in modelo["tablas"] if t.startswith("hecho_")]
    for t in orden:
        meta = modelo["tablas"][t]
        obligatorias = set(meta["pk"]) | set(meta.get("fk", {}))  # las claves foráneas tampoco admiten nulos
        cols = []
        for c, ty in meta["columnas"]:
            nota = f"  -- medida {meta['medidas'][c]}" if c in meta.get("medidas", {}) else ""
            cols.append(f"  {c} {tipo_sql(ty)}{' NOT NULL' if c in obligatorias else ''},{nota}")
        cols.append(f"  PRIMARY KEY ({', '.join(meta['pk'])})" + ("," if meta.get("fk") else ""))
        fks = [f"  FOREIGN KEY ({fk}) REFERENCES {dim} ({MODELO[dim]['pk'][0]})" for fk, dim in meta.get("fk", {}).items()]
        cols += [f + ("," if k < len(fks) - 1 else "") for k, f in enumerate(fks)]
        ddl += [f"-- {meta['tipo']}; grano: {meta['grano']}; {meta['filas']:,} filas".replace(",", "."),
                f"CREATE TABLE {t} ("] + cols + [");", ""]
        loc = L.ruta("oro", t) if "://" in L.RAIZ_LAGO else f"lago/oro/{t}"
        spark_ddl.append(f"CREATE TABLE IF NOT EXISTS {t} USING PARQUET LOCATION '{loc}';")
        if meta.get("particiones"):  # sin esto, la tabla particionada aparece vacía en el catálogo
            spark_ddl.append(f"MSCK REPAIR TABLE {t};")
    (SQL_DIR / "oro_modelo_estrella.sql").write_text("\n".join(ddl), encoding="utf-8")
    (SQL_DIR / "oro_tablas_spark.sql").write_text("\n".join(spark_ddl) + "\n", encoding="utf-8")
    print(f"DDL: sql/oro_modelo_estrella.sql ({len(orden)} tablas) y sql/oro_tablas_spark.sql")


if __name__ == "__main__":
    main()
