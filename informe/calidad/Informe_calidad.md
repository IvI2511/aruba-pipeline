# Informe de calidad: ejecución 20261130T073859Z-incremental

> Generado por `pipeline/calidad.py` al final de cada carga. No editar a mano.

- Modo: **incremental** · inicio 2026-11-30T07:38:59+00:00 UTC
- Controles: **117 correctos**, **0 fallidos**, 0 avisos, 6 métricas de integración

## Filas por capa

| Tabla | Filas |
|---|---:|
| plata.eventos | 71.965 |
| plata.lecturas | 1.261.440 |
| plata.vias | 5.229 |
| plata.estaciones | 12 |
| oro.dim_fecha | 3.287 |
| oro.dim_mes | 108 |
| oro.dim_hora | 25 |
| oro.dim_estacion | 13 |
| oro.dim_zona | 7 |
| oro.dim_via | 5.231 |
| oro.dim_tipo_evento | 11 |
| oro.dim_severidad | 5 |
| oro.dim_servicio | 4 |
| oro.dim_base | 16 |
| oro.dim_aerolinea | 83 |
| oro.dim_aeropuerto | 166 |
| oro.dim_buque | 141 |
| oro.dim_muelle | 8 |
| oro.dim_punto_mar | 4 |
| oro.hecho_eventos | 71.965 |
| oro.hecho_respuestas | 87.282 |
| oro.hecho_eventos_estado | 71.965 |
| oro.hecho_lecturas_horarias | 105.132 |
| oro.hecho_vuelos | 9.895 |
| oro.hecho_escalas_cruceros | 959 |
| oro.hecho_turismo_mensual | 7 |
| oro.hecho_clima_real_horario | 52.788 |
| oro.hecho_mar_horario | 26.394 |

## Cuarentena por motivo

| Tabla | Regla | Motivo | Filas |
|---|---|---|---:|
| lecturas | R01 | Misma estación y mismo instante repetidos: se queda la última versión, la otra va a cuarentena | 3.456 |
| vias | R17 | Tramo repetido (misma fila entera, también el id): se queda la última copia | 278 |

## Antes y después: los problemas de la Fase 1

| # | Dataset | Problema | Filas en la Fase 1 | Reglas | Qué hizo esta carga |
|---:|---|---|---:|---|---|
| 1 | lecturas | Un día entero repetido con valores distintos (31/10) | 3.456 | R01 | R01: 3.456 (cuarentena) |
| 2 | lecturas | Ciclo diario desfasado unas 5 h (máximos a las 22 h y a las 8 h) | 1.264.896 | R04 | documentado (sin filas que tratar) |
| 3 | lecturas | Salto brusco de humedad media el 2026-10-01 (75,4 % -> 82,7 %) | 3.456 | R05 | R05: 126.264 (bandera regimen_humedad) |
| 4 | lecturas | Atípicos fuera de 3·IQR | 5.030 | R06 | R06: 5.027 (bandera atipico_presion) |
| 5 | lecturas | Lluvia > 10 mm en 5 minutos | 92 | R07 | R07: 91 (bandera lluvia_extrema) |
| 6 | lecturas | Atípicos fuera de 3·IQR | 4.065 | R26 | R26: 4.063 (bandera atipico_viento) |
| 7 | eventos | road_id que no existe en /roads | 1.917 | R12 | R12: 1.917 (estado_via = inexistente) |
| 8 | eventos | road_id nulo (depende del tipo) | 41.740 | R13 | R13: 41.740 (estado_via = sin_via) |
| 9 | eventos | Eventos ubicados en el mar | 210 | R09, R10 | R09: 0 (cuarentena); R10: 210 (bandera en_tierra) |
| 10 | eventos | resolved_at en el futuro: eventos en curso | 3 | R14 | R14: 4 (estado_actual) |
| 11 | eventos | El 86 % empieza en :00 o :30 | 62.174 | R15 | R15: 62.166 (bandera inicio_redondeado) |
| 12 | vias | Tramos repetidos con otro id | 278 | R16, R17 | R17: 278 (cuarentena (se queda la última fila)); R16: 0 (bandera via_gemela_id) |
| 13 | vias | Velocidad máxima < 10 km/h | 1 | R18 | R18: 1 (imputado con la mediana de su tipo) |
| 14 | vias | Nombre genérico 'Road <número>' | 962 | R19 | R19: 962 (nombre_oficial nulo) |
| 15 | vias | Red vial fragmentada en 51 componentes | 1.680 | R20 | documentado (sin filas que tratar) |
| 16 | pois | capacity nula | 611 | R21 | R21: 611 (documentado: no se usa) |
| 17 | pois | address vacía | 443 | R22 | R22: 443 (nulo) |
| 18 | pois | Los 'shelter' son gazebos de playa, no refugios | 81 | R23 | R23: 81 (tipo_corregido = gazebo_playa) |
| 19 | estaciones | Altitud declarada distinta del relieve (> 25 m) | 2 | R24 | R24: 2 (bandera elevacion_dudosa) |
| 20 | api | Los endpoints ocultos dan sin token lo que /export protege | - | R25 | documentado (sin filas que tratar) |
| 21 | api | Zona horaria ambigua (Z, pero lotes cortados a medianoche de Madrid) | - | R04 | documentado (sin filas que tratar) |

## Controles

| Tipo | Tabla | Control | Resultado | Valor | Esperado |
|---|---|---|---|---:|---:|
| completitud | plata.eventos | evento_id sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.eventos | tipo sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.eventos | severidad sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.eventos | inicio_utc sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.eventos | latitud sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.eventos | longitud sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | lectura_id sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | estacion_id sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | ts_utc sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | temperatura_c sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | humedad_pct sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | viento_kmh sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | presion_hpa sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | lluvia_mm sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | visibilidad_km sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.lecturas | uv sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.vias | via_id sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.vias | tipo_via sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.vias | limite_kmh sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.estaciones | estacion_id sin nulos | ✅ ok | 0 | 0 |
| completitud | plata.estaciones | codigo sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_eventos | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_respuestas | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_eventos_estado | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_lecturas_horarias | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_vuelos | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_escalas_cruceros | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_turismo_mensual | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_clima_real_horario | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| completitud | oro.hecho_mar_horario | claves foráneas sin nulos | ✅ ok | 0 | 0 |
| unicidad | plata.eventos | clave (evento_id) única | ✅ ok | 0 | 0 |
| unicidad | plata.lecturas | clave (estacion_id, ts_utc) única | ✅ ok | 0 | 0 |
| unicidad | plata.vias | clave (via_id) única | ✅ ok | 0 | 0 |
| unicidad | plata.estaciones | clave (estacion_id) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_fecha | clave (fecha_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_mes | clave (mes_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_hora | clave (hora_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_estacion | clave (estacion_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_zona | clave (zona_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_via | clave (via_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_tipo_evento | clave (tipo_evento_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_severidad | clave (severidad_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_servicio | clave (servicio_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_base | clave (base_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_aerolinea | clave (aerolinea_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_aeropuerto | clave (aeropuerto_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_buque | clave (buque_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_muelle | clave (muelle_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.dim_punto_mar | clave (punto_mar_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_eventos | clave (evento_id) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_respuestas | clave (evento_id, servicio_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_eventos_estado | clave (evento_id, version) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_lecturas_horarias | clave (estacion_sk, fecha_sk, hora_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_vuelos | clave (icao24, movimiento, momento_local) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_escalas_cruceros | clave (buque_sk, fecha_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_turismo_mensual | clave (mes_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_clima_real_horario | clave (estacion_sk, fecha_sk, hora_sk) única | ✅ ok | 0 | 0 |
| unicidad | oro.hecho_mar_horario | clave (punto_mar_sk, fecha_sk, hora_sk) única | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | temperatura_c entre 5 y 50 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | humedad_pct entre 0 y 100 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | viento_kmh entre 0 y 250 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | presion_hpa entre 870 y 1085 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | lluvia_mm entre 0 y 400 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | visibilidad_km entre 0 y 100 | ✅ ok | 0 | 0 |
| rangos | plata.lecturas | uv entre 0 y 20 | ✅ ok | 0 | 0 |
| rangos | plata.eventos | coordenadas dentro de la isla | ✅ ok | 0 | 0 |
| rangos | plata.eventos | duración ≥ 0 | ✅ ok | 0 | 0 |
| rangos | oro.hecho_respuestas | tiempo de llegada ≥ 0 | ✅ ok | 0 | 0 |
| rangos | oro.hecho_lecturas_horarias | entre 1 y 12 lecturas por hora (cada 5 min) | ✅ ok | 0 | 0 |
| rangos | plata.eventos | ningún evento empieza en el futuro | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | tipo_evento_sk -> dim_tipo_evento | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | severidad_sk -> dim_severidad | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | via_sk -> dim_via | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | zona_sk -> dim_zona | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | estacion_sk -> dim_estacion | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos | servicio_principal_sk -> dim_servicio | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | servicio_sk -> dim_servicio | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | base_sk -> dim_base | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | tipo_evento_sk -> dim_tipo_evento | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | severidad_sk -> dim_severidad | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_respuestas | zona_sk -> dim_zona | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos_estado | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos_estado | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos_estado | tipo_evento_sk -> dim_tipo_evento | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_eventos_estado | severidad_sk -> dim_severidad | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_lecturas_horarias | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_lecturas_horarias | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_lecturas_horarias | estacion_sk -> dim_estacion | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_vuelos | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_vuelos | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_vuelos | aerolinea_sk -> dim_aerolinea | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_vuelos | aeropuerto_sk -> dim_aeropuerto | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_escalas_cruceros | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_escalas_cruceros | hora_llegada_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_escalas_cruceros | buque_sk -> dim_buque | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_escalas_cruceros | muelle_sk -> dim_muelle | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_turismo_mensual | mes_sk -> dim_mes | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_clima_real_horario | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_clima_real_horario | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_clima_real_horario | estacion_sk -> dim_estacion | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_mar_horario | fecha_sk -> dim_fecha | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_mar_horario | hora_sk -> dim_hora | ✅ ok | 0 | 0 |
| integridad referencial | oro.hecho_mar_horario | punto_mar_sk -> dim_punto_mar | ✅ ok | 0 | 0 |
| recuentos | bronce.api.events | aterrizaje = bronce (última carga) | ✅ ok | 71.965 | 71.965 |
| recuentos | plata.eventos | bronce = plata + cuarentena | ✅ ok | 71.965 | 71.965 |
| recuentos | bronce.api.readings | aterrizaje = bronce (última carga) | ✅ ok | 1.264.896 | 1.264.896 |
| recuentos | plata.lecturas | bronce = plata + cuarentena | ✅ ok | 1.264.896 | 1.264.896 |
| recuentos | bronce.api.roads | aterrizaje = bronce (última carga) | ✅ ok | 5.507 | 5.507 |
| recuentos | plata.vias | bronce = plata + cuarentena | ✅ ok | 5.507 | 5.507 |
| recuentos | oro.hecho_eventos | plata.eventos = oro.hecho_eventos | ✅ ok | 71.965 | 71.965 |
| recuentos | oro.hecho_lecturas_horarias | suma de n_lecturas = plata.lecturas | ✅ ok | 1.261.440 | 1.261.440 |
| recuentos | oro.hecho_eventos_estado | plata.eventos_estados = oro.hecho_eventos_estado | ✅ ok | 71.965 | 71.965 |
| recuentos | plata.eventos_estados | cada evento tiene al menos un estado | ✅ ok | 0 | 0 |
| integración | oro.hecho_lecturas_horarias | horas de estación con clima real (Open-Meteo) de su celda | ℹ️ | 100,00 % |  |
| integración | oro.hecho_vuelos | vuelos con aerolínea identificada | ℹ️ | 92,95 % |  |
| integración | oro.hecho_vuelos | vuelos con aeropuerto de origen o destino | ℹ️ | 71,49 % |  |
| integración | oro.hecho_escalas_cruceros | escalas con muelle identificado | ℹ️ | 100,00 % |  |
| integración | oro.hecho_eventos | eventos con tiempo de llegada calculado (red vial OSM) | ℹ️ | 97,67 % |  |
| integración | oro.hecho_eventos | eventos con estación meteorológica asignada | ℹ️ | 100,00 % |  |
