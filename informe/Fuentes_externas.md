# Fuentes públicas externas y viabilidad de integración (Tarea 4)

> Ficha única que resume y ordena lo descargado y probado por `scripts/03_descargar_externos.py`, `09_servicios_y_eta.py` y `10_clima_mar_sargazo_agro.py` (datos en `data/externos/`, que no se versiona). Detalle por fuente: `informe/Clima_real_mar_sargazo_agro.md` y `informe/Servicios_y_tiempos_de_llegada.md`. Consultas del 4 al 6/11/2026. “Verificar” = licencia no comprobada en la página de la fuente: confirmar antes de entregar.

## 1. Resumen: las fuentes que se usan

| # | Fuente | Qué aporta | Licencia | Formato y acceso | Cobertura | Frecuencia | Clave de unión con la API |
|---|---|---|---|---|---|---|---|
| 1 | **Open-Meteo** (ECMWF IFS 9 km, ERA5, ERA5-Land, CAMS, Marine) | clima real horario por zona, UV, oleaje y temperatura del mar; clima en vivo | CC BY 4.0; API gratuita solo para uso no comercial (verificada) | JSON por HTTP, sin clave; CORS abierto | global; 1 año descargado (5/11/2025 → hoy) | horaria; IFS con 0-2 días de retraso, ERA5 ~6 días | coordenadas de la estación (celda más cercana) + hora UTC |
| 2 | **NOAA NCEI** (GHCNh y GSOD, aeropuerto Reina Beatrix, TNCA) | observación real horaria de un punto de la isla: la vara para validar el simulador | sin licencia explícita en la página del producto; NCEI pide citar la fuente y no da garantías (verificar) | CSV por HTTP | 2023 → hoy (horario); lluvia vacía en GHCNh | horaria | estación WS-APT-02 + hora UTC |
| 3 | **OpenStreetMap** (Overpass) | 61 801 edificios, 328 servicios públicos, costa, 3 semáforos, 57 rotondas, 374 pasos de peatones, hoteles | ODbL 1.0 (verificada): atribución y compartir igual | JSON (Overpass), sin clave | isla completa, actual | continua (editores) | espacial (coordenadas); los POI de la API son una copia de OSM |
| 4 | **ESA WorldCover 2021** (10 m) | uso del suelo: urbano 33,2 %, arbustal 42,5 %, cultivo 0,19 % | CC BY 4.0 (verificada) | GeoTIFF en bucket público S3 | isla completa, año 2021 | puntual (2020, 2021) | espacial (celda de 0,005°) |
| 5 | **Sargazo**: AFAI 7 días (USF/NOAA, ERDDAP) y SIR (NOAA AOML) | algas flotantes por zona desde 2019 y riesgo de arribazón por tramo de costa | uso y redistribución libres, sin garantía (verificada); SIR experimental | ERDDAP (CSV/NetCDF) y KMZ diario | Caribe; SIR solo desde el 2/7/2025 | semanal / diaria | zona costera + semana |
| 6 | **AWS Terrain Tiles** | relieve de la isla (máx. 182 m) para la maqueta 3D y la validación de altitudes | atribución por fuente (verificada): para Aruba, SRTM y GMTED de USGS, dominio público; USGS pide crédito (“SRTM data courtesy of the U.S. Geological Survey”) | PNG “terrarium” por HTTP | global, zoom 13 (~15 m) | estática | coordenadas |
| 7 | **PortWatch** (FMI) | escalas diarias en los dos puertos (Oranjestad-Barcadera, Sint Nicolaas) | términos especiales de datos del FMI (verificados): reutilización libre citando “Source: International Monetary Fund”; uso comercial con permiso | CSV por API | 2019 → oct. 2026 | diaria | fecha (agregado mensual) |
| 8 | **Aruba Tourism Authority** (notas de prensa en gobierno.aw) | turistas de estancia por mes | información pública sin licencia explícita | HTML, extracción manual | 7 meses (sep. 2025 → jul. 2026) | mensual | mes |
| 9 | **FAOSTAT** (descarga masiva) | uso y cobertura de la tierra; **no hay producción de cultivos ni ganado de Aruba** | CC BY 4.0 (verificada) | CSV masivo (la API pide token desde 2025) | 1961 → 2025 | anual | año |
| 10 | **Banco Mundial** (código ABW) | población, PIB, turismo, renovables | CC BY 4.0 | API JSON | 1960 → 2025 (con huecos) | anual | año |
| 12 | **EOxCloudless 2023** (Sentinel-2, EOX IT Services) | imagen satelital sin nubes de 10 m pegada al relieve en la web | CC BY-NC-SA 4.0 para uso no comercial y educativo (verificada); uso comercial con licencia de pago; atribución obligatoria visible: “EOxCloudless https://cloudless.eox.at by EOX IT Services GmbH (Contains modified Copernicus Sentinel data 2023)” | teselas WMTS JPEG, CORS abierto | global, mosaico 2023 | anual | coordenadas (malla del relieve) |
| 11 | **Parque automotor** (oficina de impuestos de vehículos, vía prensa) | 97 710 vehículos registrados (feb. 2026) para calibrar el tráfico simulado | dato público citado en prensa | nota de prensa | un dato | puntual | ninguna (escala) |
| 13 | **Aruba Ports Authority**: agenda de cruceros (PDF mensuales en arubaports.com) | 1 046 escalas (ene. 2025 → mar. 2027): buque, llegada, salida y muelle; 411 caen en la timeline de la web | información pública sin licencia explícita: citar la fuente | PDF, extracción con script | 2025 → 2027 | por escala (hora) | fecha y hora; muelle → posición aproximada en Oranjestad |
| 14 | **OpenStreetMap náutico** (seamark) | 201 marcas (boyas, balizas, faros, naufragios, puntos de práctico), 7 enfilaciones de entrada y los muelles | ODbL 1.0 (como la fila 3) | JSON (Overpass), sin clave | costa de la isla, actual | continua | espacial |
| 15 | **Open-Meteo Marine**: nivel del mar (`sea_level_height_msl`) | marea horaria modelada frente a Palm Beach (rango de unos ±35 cm), con oleaje y temperatura del mar | CC BY 4.0 (como la fila 1) | JSON por HTTP | 1 año, 3 puntos de costa | horaria | hora UTC + punto de costa |
| 16 | **OpenStreetMap: turismo, movilidad, energía, naturaleza y aeropuerto** (scripts 14 y 15) | hoteles con estrellas, playas, atracciones, restaurantes; 421 paradas de colectivo y el tranvía de Oranjestad; molinos, centrales y subestaciones; Arikok, cerros y cuevas; pista y terminal del aeropuerto. **No están**: recorridos de Arubus ni red eléctrica | ODbL 1.0 | JSON (Overpass y API de OSM) | isla, actual | continua | espacial |
| 17 | **OpenSky Network** (vuelos de TNCA/AUA) | llegadas y salidas reales para animarlas en la timeline (script 16) | uso no comercial con cuenta gratuita (OAuth2); 4000 créditos al día, cada ventana de 2 días cuesta 30. Sin cuenta: solo posiciones en vivo, y no desde Cloudflare (bloqueado) ni desde el navegador (CORS) | JSON por API | 6/11 descargado: 9895 vuelos del 6/11/2025 al 17/3/2026 (77 por día de media, pero hay días con muy pocos: cobertura ADS-B irregular); el resto, al renovarse el cupo | llegadas: hasta el día anterior | hora UTC del vuelo |
| 18 | **Mapillary** (fotos de calle de usuarios con detección automática de objetos; script 19) | verificar los semáforos: **0 detectados en toda Aruba**, frente a 114 con la misma consulta en 4 km² de Willemstad (control del método); 184 fotos en 1 km² de Oranjestad | CC BY-SA 4.0; API con token de cliente gratuito (solo lectura) | JSON por API (Graph API, `map_features`) | según las calles fotografiadas | continua | espacial |

Descartadas o sin acceso: OpenSky (el histórico de vuelos pide cuenta, HTTP 403), API de FAOSTAT (token), boletines SaWS de USF (imágenes sin cifras), Meteostat (CC BY-NC 4.0: no comercial; se usó solo para contrastar), Copernicus Marine y Google Earth Engine (piden registro).

## 2. Viabilidad del cruce con la API

| Fuente | Solapamiento temporal | Solapamiento geográfico | Problemas previsibles | Viabilidad |
|---|---|---|---|---|
| Open-Meteo IFS | total (mismo año, misma hora UTC) | 2 celdas de 9 km para 12 estaciones: no distingue microclimas | modelo, no observación; la celda de ERA5 es casi toda mar (ciclo diario plano) | **alta**: validación del simulador y clima real en la web |
| NOAA TNCA | total desde 2023 | un solo punto (aeropuerto) | sin lluvia en GHCNh; un punto no representa la isla | **alta** para validar; baja para mapas |
| OpenStreetMap | actual (sin histórico) | total | los edificios no traen altura (98 %); hay que deduplicar y reproyectar | **alta**: contexto 3D, servicios y tiempos de llegada |
| WorldCover | 2021 frente a eventos 2020-2026 | total, 10 m | se agrega a celdas de ~550 m: se pierde detalle | **media-alta**: contexto por zona (urbano frente a natural) |
| Sargazo | AFAI 2019-2026 total; SIR solo desde 2025 | zona costera, no por playa | resolución de 1 km del satélite; producto experimental | **alta** para la línea de turismo |
| PortWatch y ATA | parcial (mensual) | toda la isla | grano mensual frente a eventos por minuto; ATA incompleta | **media**: contexto de demanda |
| FAOSTAT y Banco Mundial | anual | país | grano anual: solo contexto | **baja** para cruces finos |

## 3. Lo que demuestran los cruces

- **El simulador no reproduce el clima real**: el ciclo diario de temperatura está corrido unas 8-9 horas (máxima a las 22 h de Aruba frente a las 14 h reales; correlación horaria −0,30 con IFS) y llueve unas 2,7 veces más días que la normal (169 días en Palm Beach frente a 61,7 de la normal 1991-2020 del aeropuerto).
- **Aruba está mucho más protegida del sargazo** que las Antillas orientales (unas 14 veces menos algas que Barbados; riesgo de costa medio o alto el 37 % de las semanas frente al 94 %), pero no libre: riesgo alto en 6 de 7 semanas entre el 25/3 y el 6/5/2026.
- **La API copia a OSM** en los puntos de interés de emergencia y le faltan 22 consultorios, 52 oficinas de gobierno y 8 guarderías; los 81 “refugios” son gazebos de playa.
- **Señalización**: 3 semáforos y 57 rotondas en OSM, coherente con la política de rotondas de la isla.
- **Tiempos de llegada** (red vial de la API + bases de OSM): ambulancia 4,9 min de media con el 9,6 % de los eventos a más de 8 min; Santa Cruz es la zona peor cubierta.

## 4. Ranking para los casos de uso

1. **Open-Meteo + NOAA**: validación del dato y clima real (todas las líneas).
2. **OpenStreetMap**: servicios, red vial y edificios (emergencias, seguros, tráfico).
3. **Sargazo (AFAI y SIR)**: propuesta hotelera y turística (“semáforo de playa”).
4. **WorldCover**: riesgo por tipo de suelo, agro y planificación.
5. **PortWatch + ATA + parque automotor**: demanda y presión sobre el tráfico.

## Por confirmar

- [x] ~~Licencias marcadas “verificar” (NOAA NCEI, AWS Terrain Tiles, PortWatch)~~ *(6/11: Terrain Tiles y PortWatch verificadas; NOAA GHCNh sin licencia explícita en su página: citar y sin garantía)*
- [ ] Uso comercial: la API gratuita de Open-Meteo, Meteostat y EOxCloudless son solo no comerciales; un producto real necesitaría la API de pago o el reanálisis original de Copernicus.
