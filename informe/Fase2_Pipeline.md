# Proyecto Aruba. Fase 2: pipeline de carga

**Proyecto Big Data I · UEM 2026-27 · GR1** · Cliente: Gobierno de Aruba · Fase CRISP-DM: *Data Preparation*

**Equipo:** Iván David Castaño, Abril Cortés Galán, Daniel Hernanz Sesma, Celestino Viejo Caballero y Martín José García Navarro

**Repositorio del equipo:** https://github.com/IvI2511/aruba-pipeline (código en `pipeline/` y `scripts/20-24`, DDL en `sql/`, pruebas en `tests/`, instrucciones en `README.md`). Los anexos B y C se generan desde el código y la última ejecución (`python scripts/27_informe_fase2_pdf.py`).

## 1. Resumen ejecutivo

Construimos un pipeline que, con **un solo comando** (`python -m pipeline completo` o `incremental`), extrae los datos de la API del cliente y de seis fuentes públicas, los guarda tal como llegan, aplica de forma trazable los tratamientos de calidad propuestos en la Fase 1 y deja un **modelo en estrella de 9 hechos y 15 dimensiones en MySQL**, listo para Power BI.

- **Extracción robusta e incremental.** Usa ventanas automáticas sin huecos ni solapamientos y paginación hacia atrás dentro de cada ventana. Reintenta con espera progresiva ante errores de red, 429 y 5xx, y guarda una marca de agua por recurso. Cada respuesta original se conserva en JSON con sus metadatos.
- **Limpieza trazable.** Cada uno de los 21 problemas de la Fase 1 tiene al menos una regla (R01 a R26), con su acción y el módulo y la función donde se aplica. Lo que no pasa una validación va a una **cuarentena** con el motivo y la fila original, en lugar de borrarse.
- **Ciclo de vida de los eventos.** Cada extracción vuelve a pedir `/events/{id}` de los eventos abiertos. El estado de cada evento (programado, en curso o resuelto) se versiona en `hecho_eventos_estado`, así que se puede analizar tanto el estado actual como su evolución.
- **Calidad automática.** En cada carga corren unos 120 controles: completitud, unicidad, rangos, integridad referencial, recuentos entre capas y porcentaje de cruce con las fuentes externas. Generan un informe que compara con la situación de la Fase 1.
- **Panel en vivo para seguir la carga.** `python -m pipeline panel` muestra cada ejecución paso a paso (extracción, capas del lago, MySQL y controles), permite lanzarla y detenerla, y reproduce las ejecuciones pasadas. Con la API simulada se puede hacer la demo sin VPN.
- **Reproducible e idempotente.** Las dependencias están declaradas, las credenciales solo viven en variables de entorno, hay Docker y **16 pruebas unitarias** (la API se simula, no hace falta VPN). Repetir una ejecución sin datos nuevos deja el resultado igual.

## 2. Arquitectura y decisiones tecnológicas

![Arquitectura del pipeline](fig_fase2/arquitectura.png)

*Figura 1. Fuentes, zona de aterrizaje, capas del lago, destino relacional y consumo.*

| Capa | Qué contiene | Por qué |
|---|---|---|
| **Aterrizaje** (`data/api`, `data/raw`, `data/externos`) | Parquet acumulado de cada recurso de la API, respuesta original en JSON comprimido con metadatos y observaciones de los eventos | Separa la descarga del procesamiento: se puede rehacer todo el lago sin volver a llamar a la API |
| **Bronce** (`lago/bronce`) | Copia sin transformar, con linaje (`_origen`, `_fila`, `_ingesta_utc`), una partición por carga | Auditoría y reproceso. La historia de cargas alimenta la dimensión de estaciones de tipo 2 |
| **Plata** (`lago/plata`) | Datos tipados, en UTC más la hora de Aruba, sin duplicados, con banderas, correcciones y **cuarentena** | Aquí vive toda la limpieza de la Fase 1, regla por regla |
| **Oro** (`lago/oro` y MySQL `aruba_oro`) | Modelo dimensional (Kimball) con claves sustitutas, miembros desconocidos y SCD2 | Lo que consume Power BI, con integridad referencial garantizada |

**Estrategia de carga: mixta.**

- **Inventarios** (estaciones, POI, vías): pocos datos, se piden enteros en cada ejecución. Su historia queda en bronce.
- **Eventos y lecturas**: incrementales, con marca de agua.
- **Plata y oro**: se reconstruyen enteros en cada corrida. Con 1,3 M de lecturas por año tardan minutos, y así se evita la complejidad de fusionar hechos ya cargados.
- **MySQL**: se recrea en cada carga, de modo que la carga es idempotente.

**Alternativas evaluadas**

| Decisión | Elegido | Alternativas | Por qué |
|---|---|---|---|
| Extracción | Python + `requests` | Pentaho (Kettle), Airbyte | La lógica de ventanas, paginación hacia atrás y ciclo de vida es código a medida: en Kettle sería un job difícil de probar; Airbyte no conoce esta API. Python permite pruebas unitarias con una API falsa |
| Transformación | PySpark 4 (Spark SQL) | pandas, DuckDB, Kettle | El volumen actual (≈ 3,5 M de filas en bronce) cabría en pandas, pero Spark es la tecnología de la asignatura y el mismo código corre en el clúster Hadoop del `docker-compose` (`infra/`) si el cliente amplía el histórico (≈ 9 M de lecturas desde 2020) o el número de estaciones. **Coste**: arranque de unos 10 s por paso y Java como dependencia |
| Formato del lago | Parquet particionado (Hive) | CSV, Delta Lake | Columnar, tipado y comprimido; lo leen Spark, pandas y Power BI. Delta añadiría transacciones que con un solo escritor no hacen falta |
| Destino | **MySQL 8.4** | PostgreSQL, SQL Server | El que se usa en clase y en el laboratorio; conector nativo en Power BI; claves foráneas y `LOAD DATA` rápido. PostgreSQL sería equivalente; SQL Server obliga a Windows o a una imagen pesada |
| Orquestación | `python -m pipeline` (un comando) + Docker | Airflow, cron | Para una carga diaria con 7 pasos lineales, Airflow es infraestructura de sobra; el orquestador propio registra pasos, duraciones y errores. Se programa con cron o el Programador de tareas |
| Seguridad | `.env` excluido de git + variables de entorno | credenciales en el código | Requisito del enunciado; `.env.ejemplo` documenta qué hace falta |

## 3. Extracción

**Endpoints.** El pipeline usa:

- los documentados `/stations`, `/pois`, `/roads`, `/pois/types` y `/roads/types`;
- los no documentados `/stations/{id}/readings`, `/events` y `/events/{id}`, bajo `/api/v1/`.

`/export/*` pide un token de sesión y no se usa (problema 20 de la Fase 1).

**Ventanas sin huecos ni solapamientos** (`pipeline/extraccion.py`, `ventanas` y `bajar_ventana`).

- El periodo `[desde, hasta)` se parte en intervalos semiabiertos contiguos `[a, b)`: 7 días para las lecturas (2 016 filas por estación) y 90 días para los eventos (unos 2 700).
- La API incluye el extremo `to`, así que se pide hasta `b − 1 s` y además se filtra `a ≤ t < b`.
- En la Fase 1 se vio que el límite real es de **filas**, no de ventana: como máximo 10 000, de la más reciente a la más antigua. Por eso, si una ventana llega al tope, se sigue hacia atrás dentro de ella, bajando `to` a la fila más vieja, y se descartan por id las repetidas.
- Las pruebas comprueban que las ventanas cubren el periodo exacto y que la paginación hacia atrás recupera todo sin repetir.

**Paginación de inventarios.** Se usa `limit`/`offset` hasta `has_more = false`, y se comprueba que lo recibido coincide con `total`.

**Errores, tiempos de espera y reintentos** (`pipeline/api.py`).

- Cada petición tiene un tiempo de espera de 60 s y entre peticiones hay una pausa de 0,3 s.
- Los errores de red, 429 y 5xx se reintentan hasta 5 veces con espera exponencial (1, 2, 4, 8, 16 s, con un 0-25 % de azar y un tope de 60 s). Si la API manda `Retry-After`, se respeta.
- Los demás 4xx no se reintentan: repetirlos daría el mismo error.
- Todo es configurable con variables de entorno.

**Carga incremental** (`pipeline/control.py`, `MarcasAgua`).

- Cada recurso (eventos y las lecturas de cada estación) guarda en `lago/_control/marcas_agua.json` hasta qué instante se cargó.
- La siguiente ejecución empieza exactamente ahí, así que tampoco hay huecos ni solapamientos entre ejecuciones.
- Las marcas **solo avanzan cuando los datos ya están escritos**: si una ejecución se corta, la siguiente vuelve a pedir desde la última marca confirmada.
- En la zona de aterrizaje se actualiza por clave (`id`), de modo que una fila repetida nunca se duplica.

**Ciclo de vida de los eventos.**

- En cada ejecución se vuelve a pedir `/events/{id}` de los eventos que seguían abiertos (sin fin o con fin posterior a la extracción).
- Cada respuesta se guarda como una **observación** (`eventos_observaciones`: evento, momento, origen, severidad, inicio y fin publicados).
- En plata, cada cambio de estado o de fin publicado abre una versión nueva (R14).

**Capa raw y registro de ejecuciones.**

- Cada respuesta, también las de error, se guarda en `data/raw/api/<recurso>/ejecucion=<id>/<n>.json.gz` con la ejecución, el endpoint, la URL, los parámetros, el código HTTP, la fecha de extracción, la duración y el número de registros.
- Cada ejecución deja su log en `logs/<id>.log` y una línea en `lago/_control/ejecuciones.jsonl`: inicio, fin, estado, cada paso con su duración y lo extraído por recurso (peticiones, filas recibidas, nuevas, actualizadas y errores).
- Ese registro también se carga en MySQL (`ctl_ejecucion`, `ctl_paso` y `ctl_extraccion`).

**Arranque sin VPN.** `--semilla-fase1` toma lo que se descargó en la Fase 1 (1 264 896 lecturas de un año y 71 965 eventos) como primera carga y deja las marcas de agua donde terminó. Con la VPN conectada, el siguiente `incremental` sigue desde ahí.

## 4. Transformación y limpieza

Todas las reglas están en `scripts/21_lago_plata.py` (Spark SQL). El catálogo vive en `pipeline/reglas.py`, del que se generan la tabla de trazabilidad (anexo A y `docs/Trazabilidad_calidad.md`) y las tablas `ctl_problema_fase1`, `ctl_regla_calidad` y `ctl_regla_problema` de MySQL. Hay cuatro tipos de acción:

- **Cuarentena** (`plata/cuarentena`): la fila sale de plata y queda con su tabla, clave, regla, motivo, la fila original en JSON y la ejecución. Se aplica a duplicados (R01, R08 y R17), nulos en la clave o estación inexistente (R02), valores físicamente imposibles (R03), coordenadas fuera de la isla (R09) y eventos con tipo o inicio nulos o con el fin antes del inicio (R11). La función `pipeline.reglas.separar` evalúa las reglas en orden y gana la primera que se incumple. `deduplicar` se queda con la última versión según el orden del archivo.
- **Banderas**, sin borrar filas:
  - eventos: en el mar según la costa de OSM (R10), inicio redondeado a :00 o :30 (R15) y `road_id` inexistente (R12);
  - lecturas: régimen de humedad desde el 1/10/2026 (R05), atípicos de presión y viento fuera de 3·IQR (R06) y lluvia extrema (R07);
  - vías: tramos gemelos (R16);
  - estaciones: altitud dudosa frente al relieve (R24).
- **Correcciones**:
  - límite de velocidad imposible, imputado con la mediana de su tipo de vía (R18);
  - nombres genéricos "Road N" pasados a nulo (R19);
  - direcciones vacías pasadas a nulo (R22);
  - los "shelter", reclasificados como gazebos de playa (R23);
  - estado de los eventos (R14).

  Se conserva el valor original en otra columna (`limite_kmh_original`, `tipo`).
- **Documentación**: lo que no se debe corregir sin el cliente. El desfase del ciclo diario (R04, decisión #2) no se corrige, la red vial fragmentada (R20) y la capacidad nula de los POI (R21) quedan documentadas.

**Mínimos del enunciado.**

- **Tipado**: fechas ISO 8601 y épocas Unix pasan a `TIMESTAMP`, y los números a `DOUBLE`/`BIGINT`.
- **Formatos y unidades**: las unidades van en el nombre de cada columna (`_c`, `_pct`, `_kmh`, `_hpa`, `_mm`, `_km`); en los cruceros, `6.00` pasa a 06:00 y `24.00` al día siguiente.
- **Zona horaria única: UTC**. La hora local de Aruba (UTC−4 todo el año, `America/Aruba`) va en columnas `_local`, con la conversión hecha por Spark.
- Nulos, duplicados, rangos y coordenadas: las reglas de arriba.

Los resultados de la última ejecución (filas por regla, cuarentena por motivo y el antes y después de cada problema) están en el anexo C.

## 5. Integración de fuentes externas

| Fuente | Licencia | Clave de unión con la API | Granularidad: cómo se resuelve | Cruce |
|---|---|---|---|---|
| **Open-Meteo**, clima real horario (ERA5-Land, IFS) | CC BY 4.0 | estación (`estacion_sk`) + fecha + hora | Celda de unos 9 km frente a la estación puntual: se asigna a cada estación la celda que la contiene (6 puntos para las 12 estaciones). Horario frente a cada 5 min: las lecturas se agregan a la hora | ver anexo C |
| **Open-Meteo Marine** | CC BY 4.0 | fecha + hora (punto del mar) | 3 puntos frente a la costa; hora local | hecho aparte (`hecho_mar_horario`) |
| **OpenStreetMap**: costa, red vial, servicios | ODbL 1.0 | coordenadas | Punto en polígono (evento en tierra o en el mar), base más cercana y ruta por la red (tiempos de llegada) | ver anexo C |
| **OpenSky Network**: vuelos de TNCA | uso no comercial con cuenta | fecha + hora | Cada movimiento a la hora local de aterrizaje o despegue | ver anexo C |
| **Aruba Ports Authority**: cruceros | información pública, se cita la fuente | fecha (y hora local) | Escalas de varios días unidas en una fila; hora local | ver anexo C |
| **Aruba Tourism Authority** | información pública, se cita la fuente | mes | Hecho mensual con su propia dimensión (`dim_mes`, resumen de `dim_fecha`) | 7 meses |

Las licencias se verificaron en la Fase 1 (`informe/Fuentes_externas.md`). Las condiciones se respetan así:

- se cita cada fuente en la web y en este documento;
- uso no comercial y educativo;
- las credenciales de OpenSky viven solo en `.env`.

El porcentaje que cruza lo calcula cada ejecución en los controles de integración (anexo C).

## 6. Modelo de datos

![Constelación del modelo](img/modelo_constelacion.png)

*Figura 2. Constelación de hechos: 9 procesos de negocio que comparten 7 dimensiones conformadas.*

- **Grano de cada hecho**:

  | Hecho | Grano |
  |---|---|
  | `hecho_eventos` | un incidente |
  | `hecho_eventos_estado` | una versión del estado de un incidente |
  | `hecho_respuestas` | un servicio que acude a un incidente |
  | `hecho_lecturas_horarias` | una estación en una hora |
  | `hecho_vuelos` | un aterrizaje o despegue |
  | `hecho_escalas_cruceros` | una escala |
  | `hecho_turismo_mensual` | un mes |
  | `hecho_clima_real_horario` | una estación en una hora |
  | `hecho_mar_horario` | un punto del mar en una hora |

  El detalle por tabla está en el anexo B.
- **Claves**:
  - las dimensiones tienen claves sustitutas enteras (`_sk`), asignadas con `ROW_NUMBER` en un orden determinista, así que repetir la carga da las mismas claves;
  - hay miembros especiales con clave negativa: −1 desconocido o no aplica, −2 vía que no existe en el catálogo;
  - `dim_estacion` es de **tipo 2**, y los hechos se enlazan con la versión vigente en su fecha;
  - las claves de los hechos se declaran en `lago/_modelo.json`.
- **Relaciones**: todas las claves foráneas de los hechos son `NOT NULL` y apuntan a la clave primaria de su dimensión. El DDL generado (`sql/oro_modelo_estrella.sql` y `sql/control_ddl.sql`) declara `PRIMARY KEY`, `FOREIGN KEY` y `NOT NULL`, y la carga en MySQL se hace **con las claves foráneas activas**.
- **Para Power BI**: medidas con su aditividad documentada, por ejemplo las temperaturas medias ponderadas por `n_lecturas` y la lluvia semiaditiva. `dim_fecha` lleva festivos de Aruba y temporada alta, y las descripciones van en español.

## 7. Calidad: controles implementados y resultados

`pipeline/calidad.py` corre al final de cada carga. Un fallo marca la ejecución como `con_fallos_de_calidad` y el comando termina con error. Los controles son:

| Tipo | Qué comprueba |
|---|---|
| Completitud | columnas obligatorias de plata sin nulos; claves foráneas de cada hecho sin nulos |
| Unicidad | clave natural de cada tabla de plata; clave declarada de cada tabla del oro |
| Rangos | 7 variables de las lecturas en su rango físico; coordenadas dentro de la isla; duraciones y tiempos de llegada ≥ 0; 1 a 12 lecturas por hora; ningún evento en el futuro |
| Integridad referencial | cada clave foránea de cada hecho existe en su dimensión (40 relaciones) |
| Recuentos entre capas | aterrizaje = bronce; bronce = plata + cuarentena; plata = oro (eventos, estados, suma de lecturas) |
| Integración | porcentaje de filas que cruzan con cada fuente externa |

Además, la capa oro (`scripts/22_lago_oro.py`) corta la carga si encuentra claves huérfanas, conteos que no concilian o versiones de tipo 2 solapadas, y la carga en MySQL compara las filas de cada tabla con las del lago.

El **informe de calidad** de cada ejecución (`informe/calidad/Informe_calidad.md`, anexo C) incluye las métricas de extracción, las filas por capa, la cuarentena por motivo, el resultado de cada control y la tabla **antes y después**: cada problema de la Fase 1, las filas que tenía entonces y lo que hizo esta carga.

## 8. Ejecución, limitaciones y trabajo futuro

**Ejecución**: ver `README.md`. En resumen:

1. `pip install -r requirements.txt`
2. copiar `.env.ejemplo` como `.env` y completar MySQL
3. conectar la VPN
4. `python -m pipeline completo` la primera vez y `python -m pipeline incremental` después
5. `python -m pytest -q tests` para las pruebas

Con Docker: `docker compose -f docker-compose.pipeline.yml run --rm pipeline completo`.

**Panel en vivo** (`python -m pipeline panel`, en http://127.0.0.1:8770). Es una página local, sin dependencias externas, para seguir una carga mientras ocurre y para la demo:

- un diagrama animado del flujo (API, aterrizaje, bronce, plata, oro y MySQL) que se ilumina con cada paso;
- las ventanas de la extracción llenándose, las peticiones a la API y los reintentos;
- las tablas de cada capa a medida que se escriben, los controles de calidad con su resultado y las reglas de limpieza aplicadas;
- una consola con el log, el historial de ejecuciones y las marcas de agua de cada recurso;
- botones para lanzar y detener una ejecución (completa o incremental, con las mismas opciones que la línea de comandos) y para **reproducir** cualquier ejecución pasada a 1×, 5× o 25×.

Solo escucha en 127.0.0.1, así que no expone nada fuera del equipo.

**Modo demo con API simulada** (`python -m pipeline incremental --demo`, o la opción "Demo: API simulada" del panel). La extracción usa `pipeline/api_simulada.py`, una API local que imita a la del cliente: mismas rutas, ventanas, límite de filas por petición y un error 503 cada 17 peticiones para que se vean los reintentos. Lo extraído va a `lago/_demo/` y no toca los datos reales; el resto del pipeline corre con lo que hay en `data/api`. La misma API simulada es la que usan las pruebas de la extracción.

**Limitaciones**

- **Datos simulados.** La API es un simulador. El desfase del ciclo diario (unas 5 h) se documenta y no se corrige hasta que el cliente lo confirme (decisión #2).
- **Llegadas tardías.** Un evento publicado con un inicio anterior a la última marca de agua no se recogería. En la Fase 1 no se vio ninguno, y la API no devuelve datos del futuro.
- **Ciclo de vida.** Solo se observa con la frecuencia de las ejecuciones: un evento que abre y cierra entre dos cargas aparece directamente resuelto.
- **Plata y oro se reconstruyen enteros** en cada carga. Es adecuado para unos millones de filas; con el histórico completo convendría un oro incremental (claves `max(sk) + 1` y `MERGE`).
- **Sin VPN no hay extracción real.** La extracción contra la API del cliente depende de la VPN de la universidad. Sin ella, la demo puede usar la API simulada (`--demo`) o `--sin-extraccion` sobre lo ya descargado.
- **Docker.** El `docker-compose.pipeline.yml` está escrito, pero no se probó en este equipo.

**Trabajo futuro**

- Cargar el histórico completo de lecturas (2020 a hoy, unos 9 M) en el clúster de `infra/`.
- Oro incremental.
- Programar la carga diaria (cron o Airflow si crecen los pasos).
- Refrescar en el mismo comando las fuentes externas con cupo diario (OpenSky).
- Conectar Power BI a `aruba_oro` en la fase siguiente.
