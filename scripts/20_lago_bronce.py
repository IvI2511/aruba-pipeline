"""Lago de datos, capa BRONCE: todo lo que se bajó, tal cual llegó, en Parquet y con columnas de linaje.

Zona de aterrizaje (landing): data/api (lo que devuelve la API, scripts 01 y 02) y data/externos (fuentes públicas,
scripts 03, 10, 14, 16...). Este script copia cada archivo TABULAR a lago/bronce/<origen>/<tabla>/ sin cambiar
ningún valor ni tipo (los CSV entran con todas las columnas como texto, sin inferir tipos), y añade:
  _origen         archivo de donde salió (ruta relativa al proyecto)
  _fila           posición de la fila en el archivo (sirve para desempatar duplicados "quedarse con el último")
  _ingesta_utc    cuándo se ingirió
  fecha_ingesta   partición (carpeta fecha_ingesta=AAAA-MM-DD): cada carga diaria queda guardada aparte
Los archivos no tabulares (GeoJSON de OSM, NetCDF del sargazo, GeoTIFF, ZIP, PDF) se dejan en la zona de
aterrizaje y solo se anotan en el catálogo (lago/_catalogo.json).

Uso:  python scripts/20_lago_bronce.py        (Spark local; en Docker/HDFS: LAGO=hdfs://... spark-submit ...)
"""
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

import lago_comun as L

API = L.RAIZ_PROYECTO / "data" / "api"
EXT = L.RAIZ_PROYECTO / "data" / "externos"
HOY = datetime.now(timezone.utc).strftime("%Y-%m-%d")
SCRIPT = "scripts/20_lago_bronce.py"

# origen (proveedor) de los archivos de data/externos que alimentan el modelo estrella; el resto va a "externos"
ORIGEN = {
    "vuelos_tnca": "opensky", "vuelos_opensky_prueba": "opensky",
    "cruceros_apa": "aruba_ports", "turismo_ata_mensual": "ata", "portwatch": "imf_portwatch",
    "clima_real_6puntos_horario": "open_meteo", "clima_ifs9km_6puntos_horario": "open_meteo",
    "clima_era5land_6puntos_horario": "open_meteo", "mar_3puntos_horario": "open_meteo", "mar_3puntos_diario": "open_meteo",
    "open_meteo_era5": "open_meteo", "open_meteo_aire": "open_meteo", "open_meteo_marino": "open_meteo",
    "osm_servicios": "osm", "osm_hoteles": "osm", "osm_poi": "osm", "osm_vias": "osm", "osm_limites": "osm",
    "eta_eventos": "interno", "ref_eventos_tierra": "interno", "ref_estaciones_relieve": "interno", "eta_resumen": "interno", "eta_correlaciones": "interno", "desfase_horario": "interno",
    "tnca_obs_horario_anio_api": "noaa", "noaa_ghcnh": "noaa", "noaa_gsod": "noaa", "ibtracs": "noaa",
    "meteostat": "meteostat", "meteostat_ago_nov": "meteostat", "nasa_power": "nasa", "usgs_sismos": "usgs",
    "banco_mundial": "banco_mundial", "cams_uv_ago_nov": "copernicus", "era5_ago_nov": "copernicus",
    "sargazo_afai_mensual": "usf_noaa", "sargazo_afai_semanal": "usf_noaa", "sargazo_sir_semanal": "usf_noaa",
}
NO_TABULAR = {".json", ".nc", ".tif", ".zip", ".pdf", ".log", ".txt"}


def leer_crudo(spark, f: Path):
    if f.suffix == ".parquet":
        return spark.read.parquet(L.uri(f))
    # CSV: todo como texto (bronce no interpreta); comillas dobles escapadas como las escribe pandas
    return (spark.read.option("header", True).option("inferSchema", False).option("multiLine", True)
            .option("escape", '"').option("encoding", "UTF-8").csv(L.uri(f)))


def main():
    spark = L.sesion_spark("aruba-bronce")
    ahora = datetime.now(timezone.utc).replace(microsecond=0)
    archivos = [("api", f) for f in sorted(API.glob("*.parquet")) if not f.name.endswith(".tmp.parquet")]
    if (API / "readings.parquet").exists():  # el acumulado del pipeline reemplaza a las descargas de la Fase 1
        archivos = [(o, f) for o, f in archivos if not f.stem.startswith("readings_")]
    archivos += [(ORIGEN.get(f.stem, "externos"), f) for f in sorted(EXT.iterdir())
                 if f.is_file() and f.suffix in (".csv", ".parquet") and not f.name.startswith("_")]
    total = 0
    for origen, f in archivos:
        df = leer_crudo(spark, f)
        for c in df.columns:  # nombres válidos para Parquet (sin espacios ni paréntesis)
            if L.nombre_columna_valido(c) != c:
                df = df.withColumnRenamed(c, L.nombre_columna_valido(c))
        rel = str(f.relative_to(L.RAIZ_PROYECTO)).replace("\\", "/")
        df = (df.withColumn("_origen", F.lit(rel))
              .withColumn("_fila", F.monotonically_increasing_id())  # crece con el orden del archivo
              .withColumn("_ingesta_utc", F.lit(ahora).cast("timestamp"))
              .withColumn("fecha_ingesta", F.lit(HOY)))
        destino = L.ruta("bronce", origen, f.stem)
        n = L.escribir(df, destino, particiones=["fecha_ingesta"], modo="dinamico")
        L.registrar("bronce", f"{origen}.{f.stem}", destino, df, n, origen=rel, script=SCRIPT, particiones=["fecha_ingesta"],
                    descripcion="Copia sin transformar del archivo de origen, con columnas de linaje.")
        total += n
        print(f"bronce/{origen}/{f.stem}: {n:,} filas ({L.tamano_mb(destino)} MB)")
    # lo no tabular se anota en el catálogo (queda en la zona de aterrizaje)
    import json
    cat = json.loads(L.CATALOGO.read_text(encoding="utf-8"))
    cat["aterrizaje_no_tabular"] = [
        {"archivo": str(f.relative_to(L.RAIZ_PROYECTO)).replace("\\", "/"), "mb": round(f.stat().st_size / 2**20, 2)}
        for f in sorted(EXT.rglob("*")) if f.is_file() and f.suffix.lower() in NO_TABULAR and ".ruff_cache" not in f.parts]
    L.CATALOGO.write_text(json.dumps(cat, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"BRONCE: {len(archivos)} tablas, {total:,} filas; {len(cat['aterrizaje_no_tabular'])} archivos no tabulares anotados")
    spark.stop()


if __name__ == "__main__":
    main()
