# Calidad de los datos

> Generado por `scripts/12_diccionario_y_calidad.py` el 06/11/2026. Cifras sobre los datos descargados (eventos 2020-hoy, lecturas de 365 días). El tratamiento se propone, no se aplica (eso es el pipeline de carga).

## Resumen por dataset y dimensión

| Dataset | Completitud | Consistencia | Duplicados | Validez | Actualidad | Seguridad |
|---|---|---|---|---|---|---|
| lectura | ok | media | alta | alta | ok |  |
| evento | ok | media | ok | media | ok |  |
| tramo | media | media | media | baja |  |  |
| poi | media |  |  | alta |  |  |
| estacion |  |  |  | baja |  |  |
| api |  | media |  |  |  | alta |

## Problemas

| # | Dataset | Dimensión | Campo | Problema | Alcance | Causa probable | Impacto | Tratamiento propuesto |
|---|---|---|---|---|---|---|---|---|
| 1 | lectura | Duplicados | `station_id + timestamp` | Un día entero repetido con valores distintos (31/10, día de Madrid) | 3,456 (0.27 %) | Doble ingesta o doble ejecución del generador ese día | Medias diarias y acumulados de lluvia dobles ese día; contradicciones entre versiones | Clave natural (estación, timestamp) en la carga; conservar la última versión y registrar el conflicto |
| 2 | lectura | Validez | `temperature_c, uv_index` | Ciclo diario incompatible con Aruba: temperatura máx. a las 22 h y UV máx. a las 8 h (hora local); real: 13-14 h | 1,264,896 (100.0 %) | Fase del sol calculada en otra zona horaria en el simulador | Cualquier análisis por hora del día (demanda eléctrica, confort, UV en playas) sería falso | No corregir sin confirmar con el cliente; validar contra NOAA/ERA5 y documentar |
| 3 | lectura | Consistencia | `humidity_pct` | Salto brusco de humedad media el 2026-10-01: 75.4 % → 82.7 % en todas las estaciones a la vez | 3,456 (0.27 %) | Perfil estacional por escalones del simulador | Rompe las series temporales y cualquier modelo que use la humedad | Marcar el cambio de régimen; en series largas, desestacionalizar por mes |
| 4 | lectura | Validez | `pressure_hpa` | Valores atípicos (fuera de 3·IQR) en pressure_hpa | 5,030 (0.4 %) | Eventos extremos simulados (tormentas) | Pocos: no afectan a medias | Conservar y marcar; no son errores físicos |
| 5 | lectura | Validez | `precipitation_mm` | Lluvia > 10 mm en 5 minutos (posible pero extrema) | 92 (0.01 %) | Tormentas simuladas o picos sin control de calidad | Acumulados diarios inflados | Revisar contra ERA5/NOAA; acotar con control de calidad por intensidad |
| 6 | lectura | Validez | `wind_speed_kmh` | Valores atípicos (fuera de 3·IQR) en wind_speed_kmh | 4,065 (0.32 %) | Eventos extremos simulados (tormentas) | Pocos: no afectan a medias | Conservar y marcar; no son errores físicos |
| 7 | evento | Consistencia | `road_id` | road_id que no existe en /roads (integridad referencial) | 1,917 (6.34 %) | Inventario vial desfasado o tramos borrados | Los análisis por calle (cortes, lane rental) pierden esos eventos | Dejar road_id nulo + bandera; asignar el tramo más cercano por geometría |
| 8 | evento | Completitud | `road_id` | road_id nulo (no es error: depende del tipo) | 41,740 (58.0 %) | Eventos no viales (médicos, incendios, cortes de luz) | Ninguno si se entiende por tipo | Documentar por tipo; no imputar |
| 9 | evento | Validez | `latitude, longitude` | Eventos ubicados en el mar (fuera de la costa de OSM) | 210 (0.29 %) | Generador que sortea puntos en el rectángulo de la isla o costa simplificada | Distancias y tiempos de llegada erróneos en esos eventos | Proyectar al punto de tierra más cercano o descartar si no es marítimo |
| 10 | evento | Actualidad | `resolved_at` | resolved_at en el futuro: eventos todavía en curso | 3 (0.0 %) | Ciclo de vida: la API publica el fin previsto | Si se trata como cerrado, se subestima lo activo | Estado derivado abierto/cerrado según la hora de consulta |
| 11 | evento | Consistencia | `started_at` | Granularidad gruesa: el 86% empieza en :00 o :30 | 62,174 (86.39 %) | Marcas redondeadas por el generador | Tiempos de respuesta finos no medibles | Tratar el inicio como intervalo de 30 min |
| 12 | tramo | Duplicados | `todos menos id` | Tramos repetidos con otro id | 278 (5.05 %) | Importación repetida (origen OSM) | Longitudes de red infladas y eventos repartidos entre ids gemelos | Deduplicar por atributos y geometría; mapear ids gemelos |
| 13 | tramo | Validez | `speed_limit_kmh` | Velocidad máxima inverosímil (< 10 km/h) | 1 (0.02 %) | Error de carga | Tiempos de viaje del tramo absurdos | Imputar por tipo de vía |
| 14 | tramo | Completitud | `name` | Nombre genérico “Road <número>” (calle sin nombre real; el número es el id de OSM) | 962 (17.47 %) | Origen OSM: la vía no tiene nombre y la carga rellena con el id | Análisis y rótulos por calle ilegibles (incluye 128 autopistas) | Tratar como nombre nulo; nombrar por la calle más cercana con nombre o pedir el callejero oficial |
| 15 | tramo | Consistencia | `geometry` | Red vial fragmentada en 51 componentes; la mayor tiene el 98,4 % de los nodos | 1,680 (2.33 %) | Tramos sin conectar en origen | 1680 eventos (2,3 %) no tienen ruta desde ninguna base | Unir extremos a menos de 5 m; reportar al cliente |
| 16 | poi | Completitud | `capacity` | capacity nula | 611 (99.51 %) | OSM rara vez trae capacidad | No sirve para planes de evacuación | No usar; pedir al cliente |
| 17 | poi | Completitud | `address` | address vacía | 443 (72.15 %) | Origen OSM | Geocodificación inversa necesaria | Geocodificar si hace falta |
| 18 | poi | Validez | `type = shelter` | Los “shelter” no son refugios de emergencia: son gazebos de playa (nombres “3001”…) | 81 (13.19 %) | Etiqueta amenity=shelter de OSM mal interpretada | Un plan de emergencias contaría 81 refugios que no existen | Reclasificar; pedir el listado oficial de refugios |
| 19 | estacion | Validez | `elevation_m` | Altitud declarada distinta del relieve real (> 25 m de diferencia) | 2 (16.67 %) | Altitudes aproximadas en el inventario | Correcciones por altitud (temperatura, presión) erróneas | Recalcular con un modelo de elevación |
| 20 | api | Seguridad | `endpoints` | Los endpoints ocultos dan sin token los mismos datos que /export protege con token |  | Control de acceso solo en /export | Exposición de datos que el cliente cree protegidos | Pedir token en todos o documentar que son públicos |
| 21 | api | Consistencia | `timestamp` | Zona horaria ambigua: marca Z pero lotes diarios cortados a medianoche de Madrid |  | Simulador ejecutado en España | Agregados diarios desalineados un día | UTC + hora de Aruba (decisión #2); confirmar con el cliente |

## Lo que está bien

- **lectura · Completitud**: Sin nulos y sin huecos: 288 lecturas por estación y día.
- **lectura · Actualidad**: Último dato hace 182 min: se actualiza en tiempo real.
- **evento · Duplicados**: Sin eventos duplicados.
