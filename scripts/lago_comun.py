"""Proyecto Aruba: utilidades comunes del lago de datos (Spark local hoy, Hadoop y HDFS después).

- sesion_spark(): SparkSession local que funciona en este Windows. El nombre del equipo tiene un guion bajo
  y Spark no lo acepta en sus URL internas: se fija el host del driver en 127.0.0.1.
- escribir(df, ruta, particiones, modo): escribe un DataFrame de Spark en Parquet. En Linux, Docker o un clúster
  con Hadoop lo escribe Spark (df.write, también a hdfs://). En Windows sin winutils.exe (HADOOP_HOME) Spark no
  puede escribir archivos locales: entonces Spark calcula y pyarrow escribe el resultado, con el mismo
  particionado Hive (carpetas anio=AAAA/mes=M), para que después Spark, pandas o DuckDB lo lean igual.
  modo="overwrite" reemplaza la tabla entera; modo="dinamico" reemplaza solo las particiones que trae el
  DataFrame (lo que hace Spark con partitionOverwriteMode=dynamic), para cargas incrementales.
- registrar(...): anota cada tabla en lago/_catalogo.json (capa, filas, columnas, origen, linaje).
- RAIZ_LAGO: carpeta del lago (bronce, plata, oro). Se cambia con la variable de entorno LAGO, por ejemplo
  hdfs://namenode:8020/aruba en el docker-compose (infra/).
"""
import json
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
if str(RAIZ_PROYECTO) not in sys.path:  # para importar el paquete pipeline (reglas de calidad, trazabilidad)
    sys.path.insert(0, str(RAIZ_PROYECTO))
RAIZ_LAGO = os.environ.get("LAGO", str(RAIZ_PROYECTO / "lago"))
EJECUCION_ID = os.environ.get("PIPELINE_EJECUCION_ID", "manual")  # lo pone el orquestador (python -m pipeline)
CATALOGO = RAIZ_PROYECTO / "lago" / "_catalogo.json"  # siempre local (también cuando el lago está en HDFS)
EN_WINDOWS_SIN_HADOOP = os.name == "nt" and not os.environ.get("HADOOP_HOME")
TZ_ARUBA_HORAS = -4  # Aruba: UTC-4 todo el año (sin horario de verano); decisión #2 del proyecto


def sesion_spark(nombre="aruba-lago", memoria="3g"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    maestro = os.environ.get("SPARK_MASTER", "local[*]")
    b = (SparkSession.builder.master(maestro).appName(nombre)
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.driver.memory", memoria)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
         # sin esto Spark escribe los TIMESTAMP como INT96 (obsoleto, sin zona); así el lago escrito en Linux
         # se lee igual que el escrito con pyarrow en Windows
         .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS"))
    if maestro.startswith("local"):  # en una sola PC: driver en 127.0.0.1 (el nombre del equipo rompe las URL de Spark)
        os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"
        b = (b.config("spark.ui.enabled", "false")
             .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ruta(*partes):
    """Ruta dentro del lago (local o hdfs://)."""
    base = RAIZ_LAGO.rstrip("/\\")
    if "://" in base:
        return base + "/" + "/".join(partes)
    return str(Path(base, *partes))


def existe(r):
    """¿Hay una tabla en esa ruta del lago? (en HDFS se asume que sí: lo comprueba Spark al leer)."""
    r = str(r)
    return "://" in r or (Path(r).is_dir() and any(Path(r).rglob("*.parquet")))


def uri(r):
    """Ruta local a URI file:/// (Spark en Windows la necesita así); las hdfs:// quedan igual."""
    r = str(r)
    if "://" in r:
        return r
    return "file:///" + str(Path(r).resolve()).replace("\\", "/")


def leer(spark, r):
    """Lee una tabla del lago con Spark. En Windows sin Hadoop, Spark no puede LISTAR carpetas (le falta
    hadoop.dll: UnsatisfiedLinkError en NativeIO.access0), pero sí leer archivos: se le pasan los archivos uno
    por uno con basePath, y Spark descubre igual las particiones (anio=, mes=) a partir de las rutas."""
    r = str(r)
    if EN_WINDOWS_SIN_HADOOP and "://" not in r and Path(r).is_dir():
        archivos = sorted(str(f) for f in Path(r).rglob("*.parquet")
                          if not any(p.startswith(("_", ".")) for p in f.relative_to(r).parts))
        return spark.read.option("basePath", uri(r)).parquet(*[uri(f) for f in archivos])
    return spark.read.parquet(uri(r))


def nombre_columna_valido(c):
    """Parquet escrito por Spark no admite espacios ni ,;{}()= en los nombres de columna."""
    return re.sub(r"[ ,;{}()\n\t=]+", "_", c.strip())


def borrar(carpeta):
    """shutil.rmtree que aguanta OneDrive: las carpetas sincronizadas quedan con el atributo de solo lectura
    (y Windows no deja borrarlas así) y a veces bloqueadas un instante mientras se suben."""
    import stat
    import time

    def quitar_solo_lectura(func, p, exc):
        for intento in range(20):
            try:
                os.chmod(p, stat.S_IWRITE)
                func(p)
                return
            except FileNotFoundError:
                return
            except PermissionError:
                time.sleep(0.25 * (intento + 1))
        raise exc

    shutil.rmtree(carpeta, onexc=quitar_solo_lectura)


def escribir(df, r, particiones=None, modo="overwrite"):
    """Escribe un DataFrame de Spark en Parquet y devuelve el número de filas escritas."""
    r = str(r)
    if not EN_WINDOWS_SIN_HADOOP or r.startswith("hdfs://"):
        spark = df.sparkSession
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic" if modo == "dinamico" else "static")
        w = df.write.mode("overwrite")
        if particiones:
            w = w.partitionBy(*particiones)
        w.parquet(uri(r))
        return leer(spark, r).count() if modo == "overwrite" else df.count()
    import pyarrow.parquet as pq

    tabla = df.toArrow()
    destino = Path(r)
    if modo == "dinamico" and particiones and destino.exists():
        valores = tabla.select(list(particiones)).group_by(list(particiones)).aggregate([]).to_pylist()
        for v in valores:  # se borran solo las particiones que se van a reescribir
            carpeta = destino.joinpath(*[f"{k}={v[k]}" for k in particiones])
            if carpeta.exists():
                borrar(carpeta)
    elif destino.exists():
        borrar(destino)
    destino.mkdir(parents=True, exist_ok=True)
    if particiones:
        pq.write_to_dataset(tabla, root_path=str(destino), partition_cols=list(particiones),
                            basename_template="parte-{i}.parquet", existing_data_behavior="overwrite_or_ignore")
    else:
        pq.write_table(tabla, str(destino / "parte-0.parquet"))
    return tabla.num_rows


def registrar(capa, nombre, r, df, filas, origen, script, descripcion="", particiones=None, desde=None, grano=None):
    """Anota (o actualiza) una tabla en el catálogo del lago: metadatos técnicos y linaje."""
    cat = json.loads(CATALOGO.read_text(encoding="utf-8")) if CATALOGO.exists() else {"tablas": {}}
    rel = str(r)
    if "://" not in rel:  # relativa al proyecto si está dentro; absoluta si el lago está en otra carpeta (LAGO=...)
        p = Path(rel).resolve()
        rel = (p.relative_to(RAIZ_PROYECTO) if p.is_relative_to(RAIZ_PROYECTO) else p).as_posix()
    cat["tablas"][f"{capa}.{nombre}"] = {
        "capa": capa, "tabla": nombre, "ruta": rel, "filas": int(filas),
        "columnas": [[c, t] for c, t in df.dtypes], "particiones": list(particiones or []),
        "origen": origen, "script": script, "desde": list(desde or []), "grano": grano, "descripcion": descripcion,
        "actualizado_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    cat["tablas"] = dict(sorted(cat["tablas"].items(), key=lambda kv: (["bronce", "plata", "oro"].index(kv[1]["capa"])
                                                                       if kv[1]["capa"] in ("bronce", "plata", "oro") else 9, kv[0])))
    CATALOGO.parent.mkdir(parents=True, exist_ok=True)
    CATALOGO.write_text(json.dumps(cat, ensure_ascii=False, indent=1), encoding="utf-8")


def tamano_mb(r):
    r = Path(str(r))
    if not r.exists():
        return None
    return round(sum(f.stat().st_size for f in r.rglob("*") if f.is_file()) / 2**20, 2)
