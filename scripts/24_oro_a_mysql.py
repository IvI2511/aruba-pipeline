"""Copia la capa ORO del lago a MySQL (un data mart relacional, como el de clase) para consultarla con SQL clásico.

1. Exporta cada tabla del oro a CSV (lago/mysql/<tabla>.csv: booleanos como 1/0, nulos como la palabra NULL).
2. Genera sql/oro_carga_mysql.sql con un LOAD DATA LOCAL INFILE por tabla (dimensiones primero, por las claves
   foráneas) y una consulta de control al final.
3. Con --ejecutar, crea el esquema (sql/oro_modelo_estrella.sql) en la base indicada y carga los datos con el
   cliente mysql. La conexión sale de variables de entorno (MYSQL_HOST, MYSQL_PORT, MYSQL_USER y MYSQL_PWD, que
   el cliente mysql lee solo): nunca hay credenciales en el código. El servidor tiene que admitir local_infile.

Uso:  python scripts/24_oro_a_mysql.py                       (solo CSV y script de carga)
      python scripts/24_oro_a_mysql.py --ejecutar --base aruba_oro
"""
import argparse
import json
import os
import shutil
import subprocess
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
ORO = RAIZ / "lago" / "oro"
SALIDA = RAIZ / "lago" / "mysql"
SQL = RAIZ / "sql"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ejecutar", action="store_true", help="crear el esquema y cargar los datos con el cliente mysql")
    ap.add_argument("--base", default="aruba_oro")
    ap.add_argument("--mysql", default=shutil.which("mysql") or r"C:\Program Files\MySQL\MySQL Server 8.4\bin\mysql.exe")
    a = ap.parse_args()
    modelo = json.loads((RAIZ / "lago" / "_modelo.json").read_text(encoding="utf-8"))["tablas"]
    orden = [t for t in modelo if t.startswith("dim_")] + [t for t in modelo if t.startswith("hecho_")]
    SALIDA.mkdir(parents=True, exist_ok=True)
    cargas = ["-- Carga de la capa oro en MySQL (generado por scripts/24_oro_a_mysql.py; no editar a mano)",
              "-- Ejecutar DESDE LA CARPETA DEL PROYECTO: mysql --local-infile=1 <base> < sql/oro_carga_mysql.sql",
              "SET FOREIGN_KEY_CHECKS = 1;", ""]
    for t in orden:
        cols = [c for c, _ in modelo[t]["columnas"]]
        df = pd.read_parquet(ORO / t)  # incluye las columnas de partición (anio, mes) si las hay
        df = df[cols]
        tipos = dict(modelo[t]["columnas"])
        for c in df.columns:
            if tipos.get(c) == "boolean":  # también las que traen nulos (pandas las deja como object)
                df[c] = df[c].map({True: 1, False: 0}).astype("Int8")
            elif pd.api.types.is_datetime64_any_dtype(df[c]):
                df[c] = df[c].dt.strftime("%Y-%m-%d %H:%M:%S")
        destino = SALIDA / f"{t}.csv"
        df.to_csv(destino, index=False, na_rep="NULL", lineterminator="\n")  # sin carácter de escape, MySQL lee NULL como nulo
        ruta = f"lago/mysql/{t}.csv"  # relativa: el cliente mysql de Windows no abre rutas con ñ (03_3er Año)
        cargas.append(f"LOAD DATA LOCAL INFILE '{ruta}' INTO TABLE {t} CHARACTER SET utf8mb4\n"
                      f"  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '' LINES TERMINATED BY '\\n'\n"
                      f"  IGNORE 1 LINES ({', '.join(cols)});")
        print(f"lago/mysql/{t}.csv: {len(df):,} filas")
    cargas += ["", "-- control: filas por tabla",
               "SELECT table_name, table_rows FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name;"]
    (SQL / "oro_carga_mysql.sql").write_text("\n".join(cargas) + "\n", encoding="utf-8")
    print("sql/oro_carga_mysql.sql listo")
    if a.ejecutar:
        base = [a.mysql, "--local-infile=1", "-h", os.environ.get("MYSQL_HOST", "127.0.0.1"), "-P", os.environ.get("MYSQL_PORT", "3306"),
                "-u", os.environ.get("MYSQL_USER", "root")]
        subprocess.run(base + ["-e", f"DROP DATABASE IF EXISTS {a.base}; CREATE DATABASE {a.base} CHARACTER SET utf8mb4;"], check=True)
        for f in ["oro_modelo_estrella.sql", "oro_carga_mysql.sql"]:
            with open(SQL / f, encoding="utf-8") as entrada:
                subprocess.run(base + [a.base], stdin=entrada, check=True, cwd=RAIZ)
        print(f"base {a.base}: esquema creado y datos cargados con las claves foráneas activas")


if __name__ == "__main__":
    main()
