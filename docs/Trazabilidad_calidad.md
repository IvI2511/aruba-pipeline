# Trazabilidad de la limpieza: problema de la Fase 1 -> regla -> dónde se aplica

> Generado desde `pipeline/reglas.py` (`python -m pipeline trazabilidad`). No editar a mano: cambiar las reglas allí.

| # | Dataset | Dimensión | Problema (Fase 1) | Filas Fase 1 | Tratamiento propuesto | Reglas | Acción | Dónde |
|---:|---|---|---|---:|---|---|---|---|
| 1 | lecturas | Duplicados | Un día entero repetido con valores distintos (31/10) | 3.456 | Clave natural (estación, timestamp); conservar la última versión y registrar el conflicto | R01 | cuarentena | scripts/21_lago_plata.py · lecturas (pipeline.reglas.deduplicar) |
| 2 | lecturas | Validez | Ciclo diario desfasado unas 5 h (máximos a las 22 h y a las 8 h) | 1.264.896 | No corregir sin confirmar con el cliente; validar contra NOAA/ERA5 y documentar | R04 | documentación | scripts/21_lago_plata.py · lecturas (ts_utc, ts_local) |
| 3 | lecturas | Consistencia | Salto brusco de humedad media el 2026-10-01 (75,4 % -> 82,7 %) | 3.456 | Marcar el cambio de régimen | R05 | bandera | scripts/21_lago_plata.py · lecturas |
| 4 | lecturas | Validez | Atípicos fuera de 3·IQR | 5.030 | Conservar y marcar | R06 | bandera | scripts/21_lago_plata.py · lecturas |
| 5 | lecturas | Validez | Lluvia > 10 mm en 5 minutos | 92 | Acotar con control de calidad por intensidad | R07 | bandera | scripts/21_lago_plata.py · lecturas |
| 6 | lecturas | Validez | Atípicos fuera de 3·IQR | 4.065 | Conservar y marcar | R26 | bandera | scripts/21_lago_plata.py · lecturas |
| 7 | eventos | Consistencia | road_id que no existe en /roads | 1.917 | road_id nulo + bandera | R12 | bandera | scripts/21_lago_plata.py · eventos; scripts/22_lago_oro.py · hecho_eventos |
| 8 | eventos | Completitud | road_id nulo (depende del tipo) | 41.740 | Documentar por tipo; no imputar | R13 | documentación | scripts/21_lago_plata.py · eventos |
| 9 | eventos | Validez | Eventos ubicados en el mar | 210 | Proyectar a tierra o descartar si no es marítimo | R09, R10 | bandera, cuarentena | pipeline/referencias.py · calcular + scripts/21_lago_plata.py · eventos<br>scripts/21_lago_plata.py · eventos (pipeline.reglas.separar) |
| 10 | eventos | Actualidad | resolved_at en el futuro: eventos en curso | 3 | Estado derivado abierto/cerrado según la hora de consulta | R14 | corrección | scripts/21_lago_plata.py · eventos_estados; pipeline/extraccion.py · abiertos |
| 11 | eventos | Consistencia | El 86 % empieza en :00 o :30 | 62.174 | Tratar el inicio como intervalo de 30 min | R15 | bandera | scripts/21_lago_plata.py · eventos |
| 12 | vias | Duplicados | Tramos repetidos con otro id | 278 | Deduplicar por atributos; mapear ids gemelos | R16, R17 | bandera, cuarentena | scripts/21_lago_plata.py · vias<br>scripts/21_lago_plata.py · vias (pipeline.reglas.deduplicar) |
| 13 | vias | Validez | Velocidad máxima < 10 km/h | 1 | Imputar por tipo de vía | R18 | corrección | scripts/21_lago_plata.py · vias |
| 14 | vias | Completitud | Nombre genérico 'Road <número>' | 962 | Tratar como nombre nulo | R19 | corrección | scripts/21_lago_plata.py · vias |
| 15 | vias | Consistencia | Red vial fragmentada en 51 componentes | 1.680 | Unir extremos; reportar al cliente | R20 | documentación | informe/Servicios_y_tiempos_de_llegada.md |
| 16 | pois | Completitud | capacity nula | 611 | No usar; pedir al cliente | R21 | documentación | scripts/21_lago_plata.py · pois |
| 17 | pois | Completitud | address vacía | 443 | Geocodificar si hace falta | R22 | corrección | scripts/21_lago_plata.py · pois |
| 18 | pois | Validez | Los 'shelter' son gazebos de playa, no refugios | 81 | Reclasificar | R23 | corrección | scripts/21_lago_plata.py · pois |
| 19 | estaciones | Validez | Altitud declarada distinta del relieve (> 25 m) | 2 | Recalcular con un modelo de elevación | R24 | bandera | pipeline/referencias.py · calcular + scripts/21_lago_plata.py · estaciones |
| 20 | api | Seguridad | Los endpoints ocultos dan sin token lo que /export protege | - | Pedir token en todos o documentar | R25 | documentación | pipeline/extraccion.py; informe/Descubrimiento_endpoints.md |
| 21 | api | Consistencia | Zona horaria ambigua (Z, pero lotes cortados a medianoche de Madrid) | - | UTC + hora de Aruba; confirmar con el cliente | R04 | documentación | scripts/21_lago_plata.py · lecturas (ts_utc, ts_local) |

## Reglas

| Regla | Problemas | Tabla | Acción | Qué hace | Módulo y función |
|---|---|---|---|---|---|
| R01 | 1 | lecturas | cuarentena | Misma estación y mismo instante repetidos: se queda la última versión, la otra va a cuarentena | scripts/21_lago_plata.py · lecturas (pipeline.reglas.deduplicar) |
| R02 | - | lecturas | cuarentena | Estación o instante nulos, o estación que no está en /stations | scripts/21_lago_plata.py · lecturas (pipeline.reglas.separar) |
| R03 | - | lecturas | cuarentena | Valor físicamente imposible o nulo (temperatura 5-50 °C, humedad 0-100 %, viento 0-250 km/h, presión 870-1085 hPa, lluvia 0-400 mm, visibilidad 0-100 km, UV 0-20) | scripts/21_lago_plata.py · lecturas (pipeline.reglas.separar) |
| R04 | 2, 21 | lecturas | documentación | Horas en UTC y hora local de Aruba (UTC-4, sin horario de verano); el desfase del ciclo diario no se corrige (decisión #2, informe/Desfase_horario.md) | scripts/21_lago_plata.py · lecturas (ts_utc, ts_local) |
| R05 | 3 | lecturas | bandera | regimen_humedad = 'desde_2026_10' a partir del 2026-10-01 | scripts/21_lago_plata.py · lecturas |
| R06 | 4 | lecturas | bandera | atipico_presion: presión fuera de 3·IQR, se conserva | scripts/21_lago_plata.py · lecturas |
| R26 | 6 | lecturas | bandera | atipico_viento: viento fuera de 3·IQR, se conserva | scripts/21_lago_plata.py · lecturas |
| R07 | 5 | lecturas | bandera | lluvia_extrema: más de 10 mm en una lectura de 5 minutos | scripts/21_lago_plata.py · lecturas |
| R08 | - | eventos | cuarentena | id de evento repetido: se queda la última versión | scripts/21_lago_plata.py · eventos (pipeline.reglas.deduplicar) |
| R09 | 9 | eventos | cuarentena | Coordenadas nulas o fuera del rectángulo de la isla (no se pueden ubicar) | scripts/21_lago_plata.py · eventos (pipeline.reglas.separar) |
| R10 | 9 | eventos | bandera | en_tierra = false: dentro del rectángulo pero en el mar según la costa de OSM | pipeline/referencias.py · calcular + scripts/21_lago_plata.py · eventos |
| R11 | - | eventos | cuarentena | Tipo o inicio nulos, o fin anterior al inicio | scripts/21_lago_plata.py · eventos (pipeline.reglas.separar) |
| R12 | 7 | eventos | bandera | estado_via = 'inexistente' (y via_sk = -2 en oro): road_id que no está en /roads | scripts/21_lago_plata.py · eventos; scripts/22_lago_oro.py · hecho_eventos |
| R13 | 8 | eventos | documentación | estado_via = 'sin_via' (via_sk = -1): no se imputa | scripts/21_lago_plata.py · eventos |
| R14 | 10 | eventos | corrección | estado (programado, en_curso, resuelto) según el momento de cada observación; versiones del estado en plata.eventos_estados y oro.hecho_eventos_estado | scripts/21_lago_plata.py · eventos_estados; pipeline/extraccion.py · abiertos |
| R15 | 11 | eventos | bandera | inicio_redondeado: empieza en el minuto 0 o 30 | scripts/21_lago_plata.py · eventos |
| R16 | 12 | vias | bandera | via_gemela_id: tramos con los mismos atributos y geometría pero otro id (el id más bajo) | scripts/21_lago_plata.py · vias |
| R17 | 12 | vias | cuarentena | Tramo repetido (misma fila entera, también el id): se queda la última copia | scripts/21_lago_plata.py · vias (pipeline.reglas.deduplicar) |
| R18 | 13 | vias | corrección | limite_kmh < 10 se imputa con la mediana de su tipo de vía (limite_imputado, limite_kmh_original) | scripts/21_lago_plata.py · vias |
| R19 | 14 | vias | corrección | nombre_oficial nulo cuando el nombre es 'Road <número>' (nombre_generico) | scripts/21_lago_plata.py · vias |
| R20 | 15 | vias | documentación | Red fragmentada: afecta a los tiempos de llegada (scripts/09_servicios_y_eta.py), se reporta al cliente | informe/Servicios_y_tiempos_de_llegada.md |
| R21 | 16 | pois | documentación | capacidad nula: no se usa ni se imputa | scripts/21_lago_plata.py · pois |
| R22 | 17 | pois | corrección | dirección vacía -> nulo | scripts/21_lago_plata.py · pois |
| R23 | 18 | pois | corrección | tipo_corregido = 'gazebo_playa' para los 'shelter' (es_refugio = false) | scripts/21_lago_plata.py · pois |
| R24 | 19 | estaciones | bandera | elevacion_dudosa: diferencia de más de 25 m con el relieve (elevacion_relieve_m) | pipeline/referencias.py · calcular + scripts/21_lago_plata.py · estaciones |
| R25 | 20 | api | documentación | No se usan los endpoints /export (piden token); se informa al cliente | pipeline/extraccion.py; informe/Descubrimiento_endpoints.md |
| V01 | - | vuelos | corrección | Indicativo sin prefijo de aerolínea -> aerolinea_icao nula | scripts/21_lago_plata.py · vuelos |
| V02 | - | vuelos | corrección | Aeropuerto de origen o destino desconocido -> nulo | scripts/21_lago_plata.py · vuelos |
| C01 | - | cruceros | corrección | Escala de varios días partida en dos filas -> una escala | scripts/21_lago_plata.py · cruceros |
| C02 | - | cruceros | corrección | Fila de salida sin '- Dept.' -> se reconoce y se une | scripts/21_lago_plata.py · cruceros |
| C03 | - | cruceros | corrección | Días seguidos sin hora -> una estadía | scripts/21_lago_plata.py · cruceros |
| C04 | - | cruceros | corrección | Hora '24.00' -> 00:00 del día siguiente | scripts/21_lago_plata.py · cruceros |
| C05 | - | cruceros | corrección | Nombre de buque con errata, prefijo MS o paréntesis -> normalizado | scripts/21_lago_plata.py · cruceros |
| C06 | - | cruceros | documentación | Escala sin hora de llegada o de salida -> nulo | scripts/21_lago_plata.py · cruceros |
