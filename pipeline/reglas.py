"""Trazabilidad de la limpieza (Tarea 3): problemas de la Fase 1 -> regla implementada -> dónde se aplica.

PROBLEMAS: los 21 problemas de la tabla de calidad de la Fase 1 (informe/Calidad_de_datos.md), con las filas
afectadas que se midieron entonces. REGLAS: cada regla del pipeline, con el problema que resuelve, su acción
(cuarentena, bandera, corrección o solo documentación) y el módulo y la función donde vive. Con las dos tablas se
genera docs/Trazabilidad_calidad.md, la tabla ctl_regla_calidad de MySQL y la comparación del informe de calidad.

También están aquí las dos funciones que usan las reglas de cuarentena en la capa plata (Spark): las filas que no
pasan una validación no se borran en silencio, van a plata/cuarentena con la regla, el motivo y la fila original.
"""
from __future__ import annotations

# n.º: (dataset, dimensión, columnas, problema, filas afectadas en la Fase 1, tratamiento propuesto en la Fase 1)
PROBLEMAS = {
    1: ("lecturas", "Duplicados", "station_id + timestamp", "Un día entero repetido con valores distintos (31/10)", 3456,
        "Clave natural (estación, timestamp); conservar la última versión y registrar el conflicto"),
    2: ("lecturas", "Validez", "temperature_c, uv_index", "Ciclo diario desfasado unas 5 h (máximos a las 22 h y a las 8 h)",
        1264896, "No corregir sin confirmar con el cliente; validar contra NOAA/ERA5 y documentar"),
    3: ("lecturas", "Consistencia", "humidity_pct", "Salto brusco de humedad media el 2026-10-01 (75,4 % -> 82,7 %)", 3456,
        "Marcar el cambio de régimen"),
    4: ("lecturas", "Validez", "pressure_hpa", "Atípicos fuera de 3·IQR", 5030, "Conservar y marcar"),
    5: ("lecturas", "Validez", "precipitation_mm", "Lluvia > 10 mm en 5 minutos", 92, "Acotar con control de calidad por intensidad"),
    6: ("lecturas", "Validez", "wind_speed_kmh", "Atípicos fuera de 3·IQR", 4065, "Conservar y marcar"),
    7: ("eventos", "Consistencia", "road_id", "road_id que no existe en /roads", 1917, "road_id nulo + bandera"),
    8: ("eventos", "Completitud", "road_id", "road_id nulo (depende del tipo)", 41740, "Documentar por tipo; no imputar"),
    9: ("eventos", "Validez", "latitude, longitude", "Eventos ubicados en el mar", 210,
        "Proyectar a tierra o descartar si no es marítimo"),
    10: ("eventos", "Actualidad", "resolved_at", "resolved_at en el futuro: eventos en curso", 3,
         "Estado derivado abierto/cerrado según la hora de consulta"),
    11: ("eventos", "Consistencia", "started_at", "El 86 % empieza en :00 o :30", 62174, "Tratar el inicio como intervalo de 30 min"),
    12: ("vias", "Duplicados", "todos menos id", "Tramos repetidos con otro id", 278, "Deduplicar por atributos; mapear ids gemelos"),
    13: ("vias", "Validez", "speed_limit_kmh", "Velocidad máxima < 10 km/h", 1, "Imputar por tipo de vía"),
    14: ("vias", "Completitud", "name", "Nombre genérico 'Road <número>'", 962, "Tratar como nombre nulo"),
    15: ("vias", "Consistencia", "geometry", "Red vial fragmentada en 51 componentes", 1680, "Unir extremos; reportar al cliente"),
    16: ("pois", "Completitud", "capacity", "capacity nula", 611, "No usar; pedir al cliente"),
    17: ("pois", "Completitud", "address", "address vacía", 443, "Geocodificar si hace falta"),
    18: ("pois", "Validez", "type = shelter", "Los 'shelter' son gazebos de playa, no refugios", 81, "Reclasificar"),
    19: ("estaciones", "Validez", "elevation_m", "Altitud declarada distinta del relieve (> 25 m)", 2, "Recalcular con un modelo de elevación"),
    20: ("api", "Seguridad", "endpoints", "Los endpoints ocultos dan sin token lo que /export protege", None,
         "Pedir token en todos o documentar"),
    21: ("api", "Consistencia", "timestamp", "Zona horaria ambigua (Z, pero lotes cortados a medianoche de Madrid)", None,
         "UTC + hora de Aruba; confirmar con el cliente"),
}

P = "scripts/21_lago_plata.py"
# rango físico de cada variable de las lecturas (API, en inglés): fuera de él, el valor es imposible (R03)
RANGO_LECTURAS = {"temperature_c": (5, 50), "humidity_pct": (0, 100), "wind_speed_kmh": (0, 250), "pressure_hpa": (870, 1085),
                  "precipitation_mm": (0, 400), "visibility_km": (0, 100), "uv_index": (0, 20)}
# id: (problemas de la Fase 1, tabla, acción, descripción de la regla, dónde se aplica)
REGLAS = {
    "R01": ([1], "lecturas", "cuarentena", "Misma estación y mismo instante repetidos: se queda la última versión, "
            "la otra va a cuarentena", f"{P} · lecturas (pipeline.reglas.deduplicar)"),
    "R02": ([], "lecturas", "cuarentena", "Estación o instante nulos, o estación que no está en /stations", f"{P} · lecturas (pipeline.reglas.separar)"),
    "R03": ([], "lecturas", "cuarentena", "Valor físicamente imposible o nulo (temperatura 5-50 °C, humedad 0-100 %, viento "
            "0-250 km/h, presión 870-1085 hPa, lluvia 0-400 mm, visibilidad 0-100 km, UV 0-20)", f"{P} · lecturas (pipeline.reglas.separar)"),
    "R04": ([2, 21], "lecturas", "documentación", "Horas en UTC y hora local de Aruba (UTC-4, sin horario de verano); el "
            "desfase del ciclo diario no se corrige (decisión #2, informe/Desfase_horario.md)", f"{P} · lecturas (ts_utc, ts_local)"),
    "R05": ([3], "lecturas", "bandera", "regimen_humedad = 'desde_2026_10' a partir del 2026-10-01", f"{P} · lecturas"),
    "R06": ([4], "lecturas", "bandera", "atipico_presion: presión fuera de 3·IQR, se conserva", f"{P} · lecturas"),
    "R26": ([6], "lecturas", "bandera", "atipico_viento: viento fuera de 3·IQR, se conserva", f"{P} · lecturas"),
    "R07": ([5], "lecturas", "bandera", "lluvia_extrema: más de 10 mm en una lectura de 5 minutos", f"{P} · lecturas"),
    "R08": ([], "eventos", "cuarentena", "id de evento repetido: se queda la última versión", f"{P} · eventos (pipeline.reglas.deduplicar)"),
    "R09": ([9], "eventos", "cuarentena", "Coordenadas nulas o fuera del rectángulo de la isla (no se pueden ubicar)",
            f"{P} · eventos (pipeline.reglas.separar)"),
    "R10": ([9], "eventos", "bandera", "en_tierra = false: dentro del rectángulo pero en el mar según la costa de OSM",
            "pipeline/referencias.py · calcular + " + f"{P} · eventos"),
    "R11": ([], "eventos", "cuarentena", "Tipo o inicio nulos, o fin anterior al inicio", f"{P} · eventos (pipeline.reglas.separar)"),
    "R12": ([7], "eventos", "bandera", "estado_via = 'inexistente' (y via_sk = -2 en oro): road_id que no está en /roads",
            f"{P} · eventos; scripts/22_lago_oro.py · hecho_eventos"),
    "R13": ([8], "eventos", "documentación", "estado_via = 'sin_via' (via_sk = -1): no se imputa", f"{P} · eventos"),
    "R14": ([10], "eventos", "corrección", "estado (programado, en_curso, resuelto) según el momento de cada observación; "
            "versiones del estado en plata.eventos_estados y oro.hecho_eventos_estado", f"{P} · eventos_estados; pipeline/extraccion.py · abiertos"),
    "R15": ([11], "eventos", "bandera", "inicio_redondeado: empieza en el minuto 0 o 30", f"{P} · eventos"),
    "R16": ([12], "vias", "bandera", "via_gemela_id: tramos con los mismos atributos y geometría pero otro id (el id más bajo)",
            f"{P} · vias"),
    "R17": ([12], "vias", "cuarentena", "Tramo repetido (misma fila entera, también el id): se queda la última copia", f"{P} · vias (pipeline.reglas.deduplicar)"),
    "R18": ([13], "vias", "corrección", "limite_kmh < 10 se imputa con la mediana de su tipo de vía (limite_imputado, "
            "limite_kmh_original)", f"{P} · vias"),
    "R19": ([14], "vias", "corrección", "nombre_oficial nulo cuando el nombre es 'Road <número>' (nombre_generico)", f"{P} · vias"),
    "R20": ([15], "vias", "documentación", "Red fragmentada: afecta a los tiempos de llegada (scripts/09_servicios_y_eta.py), "
            "se reporta al cliente", "informe/Servicios_y_tiempos_de_llegada.md"),
    "R21": ([16], "pois", "documentación", "capacidad nula: no se usa ni se imputa", f"{P} · pois"),
    "R22": ([17], "pois", "corrección", "dirección vacía -> nulo", f"{P} · pois"),
    "R23": ([18], "pois", "corrección", "tipo_corregido = 'gazebo_playa' para los 'shelter' (es_refugio = false)", f"{P} · pois"),
    "R24": ([19], "estaciones", "bandera", "elevacion_dudosa: diferencia de más de 25 m con el relieve (elevacion_relieve_m)",
            "pipeline/referencias.py · calcular + " + f"{P} · estaciones"),
    "R25": ([20], "api", "documentación", "No se usan los endpoints /export (piden token); se informa al cliente",
            "pipeline/extraccion.py; informe/Descubrimiento_endpoints.md"),
    # fuentes externas
    "V01": ([], "vuelos", "corrección", "Indicativo sin prefijo de aerolínea -> aerolinea_icao nula", f"{P} · vuelos"),
    "V02": ([], "vuelos", "corrección", "Aeropuerto de origen o destino desconocido -> nulo", f"{P} · vuelos"),
    "C01": ([], "cruceros", "corrección", "Escala de varios días partida en dos filas -> una escala", f"{P} · cruceros"),
    "C02": ([], "cruceros", "corrección", "Fila de salida sin '- Dept.' -> se reconoce y se une", f"{P} · cruceros"),
    "C03": ([], "cruceros", "corrección", "Días seguidos sin hora -> una estadía", f"{P} · cruceros"),
    "C04": ([], "cruceros", "corrección", "Hora '24.00' -> 00:00 del día siguiente", f"{P} · cruceros"),
    "C05": ([], "cruceros", "corrección", "Nombre de buque con errata, prefijo MS o paréntesis -> normalizado", f"{P} · cruceros"),
    "C06": ([], "cruceros", "documentación", "Escala sin hora de llegada o de salida -> nulo", f"{P} · cruceros"),
}


def motivo(regla_id: str) -> str:
    return REGLAS[regla_id][3]


def _caso_motivo(col: str = "regla_id") -> str:
    partes = " ".join(f"WHEN '{k}' THEN '{v[3].replace(chr(39), chr(39) * 2)}'" for k, v in REGLAS.items())
    return f"CASE {col} {partes} END"


def _cuarentena(df, tabla: str, clave_sql: str, columnas: list[str]):
    from pyspark.sql import functions as F
    datos = [c for c in columnas if not c.startswith("_") or c in ("_origen", "_fila")]
    return (df.select(F.lit(tabla).alias("tabla"), F.expr(clave_sql).cast("string").alias("clave"),
                      F.col("_regla").alias("regla_id"), F.to_json(F.struct(*datos)).alias("registro"))
            .withColumn("motivo", F.expr(_caso_motivo())))


def separar(spark, vista: str, tabla: str, clave_sql: str, reglas: list[tuple[str, str]]):
    """Divide una vista en (válidas, cuarentena). `reglas`: [(regla_id, condición SQL que la incumple)]; manda la primera."""
    from pyspark.sql import functions as F
    caso = "CASE " + " ".join(f"WHEN {cond} THEN '{rid}'" for rid, cond in reglas) + " END"
    t = spark.sql(f"SELECT *, {caso} AS _regla FROM {vista}")
    cols = [c for c in t.columns if c != "_regla"]
    return t.where(F.col("_regla").isNull()).drop("_regla"), _cuarentena(t.where(F.col("_regla").isNotNull()), tabla, clave_sql, cols)


def deduplicar(spark, vista: str, tabla: str, particion: str, orden: str, clave_sql: str, regla_id: str):
    """Una fila por `particion` (la primera según `orden`); las demás van a cuarentena con `regla_id`."""
    from pyspark.sql import functions as F
    t = spark.sql(f"SELECT *, ROW_NUMBER() OVER (PARTITION BY {particion} ORDER BY {orden}) AS _rn FROM {vista}")
    cols = [c for c in t.columns if c != "_rn"]
    unicos = t.where("_rn = 1").drop("_rn")
    resto = t.where("_rn > 1").drop("_rn").withColumn("_regla", F.lit(regla_id))
    return unicos, _cuarentena(resto, tabla, clave_sql, cols)


def tabla_trazabilidad() -> list[dict]:
    """Una fila por problema de la Fase 1 con sus reglas (y las reglas sin problema asociado al final)."""
    filas = []
    for n, (ds, dim, cols, desc, filas_f1, trat) in PROBLEMAS.items():
        rs = [k for k, v in REGLAS.items() if n in v[0]]
        filas.append({"problema": n, "dataset": ds, "dimension": dim, "columnas": cols, "descripcion": desc,
                      "filas_fase1": filas_f1, "tratamiento_fase1": trat, "reglas": rs,
                      "acciones": sorted({REGLAS[r][2] for r in rs}), "donde": sorted({REGLAS[r][4] for r in rs})})
    return filas
