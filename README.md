# Proyecto Aruba: pipeline de carga

Proyecto Big Data I (Universidad Europea de Madrid, 2026-27, GR1). Fase 2: pipeline de carga del gemelo digital de Aruba.

## Fase 2: el pipeline de carga en un comando

```
API del cliente (VPN) ─┐                 ┌─ bronce ─┐   ┌─ plata ──────────────┐   ┌─ oro ──────────────┐
fuentes públicas ──────┴─> data/api  ──> │ tal cual │ ─>│ limpia + cuarentena  │ ─>│ modelo estrella    │ ─> MySQL ─> Power BI
(Open-Meteo, OSM,          (aterrizaje,  │ + linaje │   │ + banderas (R01...)  │   │ 9 hechos, 15 dim.  │    (aruba_oro + ctl_*)
 OpenSky, cruceros...)      raw JSON)    └──────────┘   └──────────────────────┘   └────────────────────┘
                                                         controles de calidad e informe en cada carga
```

### Instalar (una vez)

1. Python 3.12, **Java 17 o 21** (PySpark) y MySQL 8 (local o con Docker, abajo).
2. `pip install -r requirements.txt`
3. Copiar `.env.ejemplo` como `.env` y completar la conexión a MySQL (`MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PWD`). Ninguna credencial va en el código ni en el repositorio: `.env` está en `.gitignore`.
4. Para extraer de la API, **VPN de la universidad conectada**.

### Ejecutar

```bash
python -m pipeline completo          # carga completa: toda la API (eventos desde 2020, lecturas del último año) y todo el lago
python -m pipeline incremental       # solo lo nuevo desde la última marca de agua (lo normal cada día)
python -m pipeline estado            # marcas de agua y últimas ejecuciones
python -m pipeline panel             # panel web local para ver la carga en vivo: http://127.0.0.1:8770
python -m pytest -q tests            # pruebas (sin VPN: la API se simula)
```

- Primera vez **sin VPN**: `python -m pipeline incremental --semilla-fase1` arranca desde lo que bajó la Fase 1 (`data/api/readings_365d.parquet`, `events.parquet`) y deja las marcas de agua donde terminó; con la VPN, el siguiente `incremental` sigue desde ahí.
- `--sin-extraccion` rehace el lago y MySQL con lo que ya hay en `data/api`; `--sin-mysql` no carga MySQL.
- **Panel en vivo** (`python -m pipeline panel`): diagrama animado del flujo (API, aterrizaje, bronce, plata, oro, MySQL), ventanas de la extracción llenándose, peticiones y reintentos, tablas de cada capa al escribirse, los controles de calidad y las reglas de limpieza, consola, historial y marcas de agua. Desde ahí se lanzan y detienen ejecuciones y se **reproduce** cualquier ejecución pasada (1×, 5× o 25×). Solo escucha en 127.0.0.1.
- **Demo sin VPN**: `python -m pipeline incremental --demo` (o "Demo: API simulada" en el panel) extrae de una API simulada que se comporta como la real (ventanas, límite de filas, un 503 cada 17 peticiones para ver los reintentos), en `lago/_demo/`, sin tocar los datos reales; el resto del pipeline corre con lo que hay en `data/api`.
- Con Docker: `docker compose -f docker-compose.pipeline.yml up -d mysql` y después `docker compose -f docker-compose.pipeline.yml run --rm pipeline completo` (o `incremental`).

### Qué deja cada ejecución

| Dónde | Qué |
|---|---|
| `data/raw/api/<recurso>/ejecucion=<id>/*.json.gz` | cada respuesta original de la API con sus metadatos (ejecución, endpoint, parámetros, código HTTP, fecha) |
| `data/api/*.parquet` | zona de aterrizaje acumulada (lo que lee bronce) y `eventos_observaciones` (ciclo de vida) |
| `lago/bronce`, `lago/plata`, `lago/oro` | las tres capas; `plata/cuarentena` guarda lo rechazado con su motivo |
| `lago/_control/` | `ejecuciones.jsonl` (registro de ejecuciones), `marcas_agua.json`, `controles.jsonl`, resultados por ejecución |
| `logs/<id>.log` | log de texto de la ejecución |
| `informe/calidad/Informe_calidad.md` | informe de calidad de la última carga, comparado con la Fase 1 |
| `docs/Trazabilidad_calidad.md` | problema de la Fase 1 → regla → módulo y función |
| MySQL `aruba_oro` | el modelo estrella (DDL en `sql/oro_modelo_estrella.sql`) y las tablas `ctl_*` (DDL en `sql/control_ddl.sql`) |

### Código

```
pipeline/            el pipeline (python -m pipeline)
  __main__.py        orquestador: pasos, registro de ejecución, códigos de salida
  config.py          rutas y parámetros (variables de entorno y .env)
  api.py             cliente HTTP: tiempos de espera, reintentos con espera progresiva, capa raw
  extraccion.py      ventanas sin huecos ni solapamientos, paginación, carga incremental, ciclo de vida
  control.py         registro de ejecuciones y marcas de agua
  referencias.py     eventos en el mar (costa de OSM) y altitud del relieve de cada estación
  reglas.py          trazabilidad: los 21 problemas de la Fase 1 y las reglas que los tratan; cuarentena
  calidad.py         controles automáticos e informe de calidad
  panel.py, panel/   panel web local (servidor y página: HTML, CSS y JS sin dependencias)
  api_simulada.py    API que imita a la del cliente: pruebas y modo demo
  mysql.py           carga en MySQL (modelo estrella y tablas de control)
scripts/20-24        pasos de Spark: bronce, plata, oro, datos de la web, exportación a MySQL
tests/               pruebas: extracción contra una API simulada y reglas de limpieza con Spark
```

Documento técnico de la Fase 2: `informe/Fase2_Pipeline.md` (y su PDF).

## Equipo e historial del repositorio

El código se desarrolló por módulos, en gran parte trabajando juntos, y se integró en este repositorio el 9/12/2026. Cada commit lleva como autor a la persona que se encargó principalmente de esa parte:

| Rol | Responsable | Partes |
|---|---|---|
| Limpieza y calidad | Iván David Castaño | reglas R01 a R26 y cuarentena, capa plata, calidad automatizada |
| Modelo y base de datos | Abril Cortés Galán | diseño del modelo estrella, capa oro, carga en MySQL |
| Extracción | Martín José García Navarro | cliente de la API, extracción incremental, registro de ejecuciones y marcas de agua |
| Arquitectura, orquestación y documentación | Daniel Hernanz Sesma | base del proyecto, orquestación con Docker y panel, documento técnico |
| Ingesta y fuentes | Celestino Viejo Caballero | capa bronce, fuentes externas, API simulada y pruebas |

## Cronología real del trabajo

Fechas tomadas del registro del proyecto (bitácora del equipo y fechas de los archivos). El repositorio se creó al final, el 9/12/2026, así que los commits llevan esa fecha; esta tabla es la que cuenta cuándo se hizo cada cosa.

| Fecha | Qué se hizo | Rol |
|---|---|---|
| 6/11/2026 | Fase 1: fuentes externas (clima, mar, OSM, cruceros, turismo) con sus licencias | Ingesta y fuentes (Celestino) |
| 18/11/2026 | Lago de datos con Spark: capa bronce | Ingesta y fuentes (Celestino) |
| 18/11/2026 | Capa plata: limpieza y deduplicado sobre los problemas de la Fase 1 | Limpieza y calidad (Iván) |
| 18/11/2026 | Modelo estrella (8 hechos, 15 dimensiones), capa oro, tablas para tableros y exportación a MySQL con claves foráneas | Modelo y base de datos (Abril) |
| 19/11/2026 | Diagramas del modelo estrella (una estrella por hecho, constelación y matriz bus) | Modelo y base de datos (Abril) |
| 25/11/2026 | Enunciado de la Fase 2. Base del paquete `pipeline/` y configuración por variables de entorno | Arquitectura y orquestación (Dani) |
| 25/11/2026 | Cliente de la API con reintentos, extracción incremental por ventanas, marcas de agua y registro de ejecuciones | Extracción (Martín) |
| 25/11/2026 | API simulada y pruebas de la extracción; referencias geográficas (costa y relieve) | Ingesta y fuentes (Celestino) |
| 25/11/2026 | Trazabilidad de los 21 problemas de la Fase 1 en las reglas R01 a R26, cuarentena y controles de calidad automáticos | Limpieza y calidad (Iván) |
| 25/11/2026 | Hecho nuevo `hecho_eventos_estado` (9 hechos) y tablas de control `ctl_*` en MySQL | Modelo y base de datos (Abril) |
| 25/11/2026 | Orquestador `python -m pipeline`, Dockerfile y `docker-compose.pipeline.yml` | Arquitectura y orquestación (Dani) |
| 30/11/2026 | Segunda ejecución completa sin datos nuevos (comprobación de idempotencia) y documento técnico en PDF | Arquitectura y documentación (Dani) |
| 2/12/2026 | Panel en vivo para la demo y modo con API simulada; ajustes en la extracción | Dani y Martín |
| 9/12/2026 | Integración en este repositorio | Todo el equipo |
