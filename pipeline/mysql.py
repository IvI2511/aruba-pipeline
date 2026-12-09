"""Carga en MySQL (Tarea 5): el modelo estrella del oro (scripts/24_oro_a_mysql.py) y las tablas de control.

Tablas de control (prefijo ctl_), para que Power BI pueda mostrar también la trazabilidad y la calidad:
  ctl_ejecucion, ctl_paso, ctl_extraccion       registro de ejecuciones (lago/_control/ejecuciones.jsonl)
  ctl_problema_fase1, ctl_regla_calidad         trazabilidad (pipeline/reglas.py)
  ctl_resultado_regla                           filas tocadas por cada regla en cada ejecución
  ctl_control_calidad                           resultado de cada control automático en cada ejecución
  ctl_cuarentena                                filas en cuarentena de la última carga, con motivo y fila original
La conexión sale de variables de entorno (MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PWD); la contraseña la lee el
cliente mysql de MYSQL_PWD, nunca aparece en el código ni en la línea de comandos.
Idempotente: la base se borra y se vuelve a crear en cada carga (el oro se reconstruye entero en cada corrida).
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys

import pandas as pd

from . import config as C
from . import reglas as R
from .control import leer_ejecuciones

SALIDA = C.RAIZ / "lago" / "mysql"
SQL = C.RAIZ / "sql"

DDL_CONTROL = """-- Tablas de control del pipeline (generado por pipeline/mysql.py; no editar a mano). Dialecto MySQL 8.
CREATE TABLE ctl_ejecucion (
  ejecucion_id VARCHAR(40) NOT NULL, modo VARCHAR(20), inicio_utc DATETIME, fin_utc DATETIME, estado VARCHAR(30),
  segundos INT, errores TEXT,
  PRIMARY KEY (ejecucion_id));
CREATE TABLE ctl_paso (
  ejecucion_id VARCHAR(40) NOT NULL, paso VARCHAR(40) NOT NULL, inicio_utc DATETIME, fin_utc DATETIME, segundos DOUBLE,
  estado VARCHAR(10),
  PRIMARY KEY (ejecucion_id, paso), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_extraccion (
  ejecucion_id VARCHAR(40) NOT NULL, recurso VARCHAR(40) NOT NULL, peticiones INT, filas_recibidas BIGINT,
  filas_nuevas BIGINT, errores INT,
  PRIMARY KEY (ejecucion_id, recurso), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_problema_fase1 (
  problema INT NOT NULL, dataset VARCHAR(20), dimension VARCHAR(20), columnas VARCHAR(80), descripcion VARCHAR(255),
  filas_fase1 BIGINT, tratamiento_fase1 VARCHAR(255),
  PRIMARY KEY (problema));
CREATE TABLE ctl_regla_calidad (
  regla_id VARCHAR(5) NOT NULL, problemas_fase1 VARCHAR(20), tabla VARCHAR(20), accion VARCHAR(20), descripcion TEXT,
  donde VARCHAR(255),
  PRIMARY KEY (regla_id));
CREATE TABLE ctl_regla_problema (
  regla_id VARCHAR(5) NOT NULL, problema INT NOT NULL,
  PRIMARY KEY (regla_id, problema), FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id),
  FOREIGN KEY (problema) REFERENCES ctl_problema_fase1 (problema));
CREATE TABLE ctl_resultado_regla (
  ejecucion_id VARCHAR(40) NOT NULL, n INT NOT NULL, regla_id VARCHAR(5) NOT NULL, tabla VARCHAR(20),
  regla VARCHAR(255), filas_afectadas BIGINT, accion VARCHAR(120),
  PRIMARY KEY (ejecucion_id, n), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id),
  FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id));
CREATE TABLE ctl_control_calidad (
  ejecucion_id VARCHAR(40) NOT NULL, n INT NOT NULL, tipo VARCHAR(30), tabla VARCHAR(60), control VARCHAR(120),
  resultado VARCHAR(10), valor DOUBLE, esperado VARCHAR(40),
  PRIMARY KEY (ejecucion_id, n), FOREIGN KEY (ejecucion_id) REFERENCES ctl_ejecucion (ejecucion_id));
CREATE TABLE ctl_cuarentena (
  cuarentena_id BIGINT NOT NULL, tabla VARCHAR(20), clave VARCHAR(120), regla_id VARCHAR(5) NOT NULL, motivo TEXT,
  registro TEXT, ejecucion_id VARCHAR(40), fecha_carga DATE,
  PRIMARY KEY (cuarentena_id), FOREIGN KEY (regla_id) REFERENCES ctl_regla_calidad (regla_id));
"""


def cliente() -> list[str]:
    exe = os.environ.get("MYSQL_CLIENTE") or shutil.which("mysql") or r"C:\Program Files\MySQL\MySQL Server 8.4\bin\mysql.exe"
    return [exe, "--local-infile=1", "-h", os.environ.get("MYSQL_HOST", "127.0.0.1"), "-P", os.environ.get("MYSQL_PORT", "3306"),
            "-u", os.environ.get("MYSQL_USER", "root"), "--default-character-set=utf8mb4"]


def configurada() -> bool:
    return bool(os.environ.get("MYSQL_USER") or os.environ.get("MYSQL_HOST"))


def tablas_control(ejecucion_actual: dict) -> dict[str, pd.DataFrame]:
    ejecs = [e for e in leer_ejecuciones() if e["ejecucion_id"] != ejecucion_actual["ejecucion_id"]] + [ejecucion_actual]
    t = {
        "ctl_ejecucion": pd.DataFrame([{"ejecucion_id": e["ejecucion_id"], "modo": e["modo"], "inicio_utc": e["inicio_utc"],
                                        "fin_utc": e.get("fin_utc"), "estado": e["estado"], "segundos": e.get("segundos"),
                                        "errores": " | ".join(e.get("errores", []))} for e in ejecs]),
        "ctl_paso": pd.DataFrame([{"ejecucion_id": e["ejecucion_id"], "paso": p["paso"], "inicio_utc": p["inicio_utc"],
                                   "fin_utc": p["fin_utc"], "segundos": p["segundos"], "estado": p["estado"]}
                                  for e in ejecs for p in e.get("pasos", [])]),
        "ctl_extraccion": pd.DataFrame([{"ejecucion_id": e["ejecucion_id"], "recurso": k, "peticiones": v.get("peticiones"),
                                         "filas_recibidas": v.get("filas_recibidas"), "filas_nuevas": v.get("filas_nuevas"),
                                         "errores": v.get("errores", 0)} for e in ejecs for k, v in e.get("extraccion", {}).items()]),
        "ctl_problema_fase1": pd.DataFrame([{"problema": n, "dataset": d, "dimension": dim, "columnas": col, "descripcion": desc,
                                             "filas_fase1": f, "tratamiento_fase1": tr}
                                            for n, (d, dim, col, desc, f, tr) in R.PROBLEMAS.items()]),
        "ctl_regla_calidad": pd.DataFrame([{"regla_id": k, "problemas_fase1": ",".join(map(str, v[0])), "tabla": v[1],
                                            "accion": v[2], "descripcion": v[3], "donde": v[4]} for k, v in R.REGLAS.items()]),
        "ctl_regla_problema": pd.DataFrame([{"regla_id": k, "problema": p} for k, v in R.REGLAS.items() for p in v[0]]),
    }
    res = C.CONTROL / "resultado_reglas.jsonl"
    filas = [json.loads(x) for x in res.read_text(encoding="utf-8").splitlines()] if res.exists() else []
    t["ctl_resultado_regla"] = pd.DataFrame(filas, columns=["ejecucion_id", "n", "regla_id", "tabla", "regla", "filas_afectadas", "accion"])
    ctl = C.CONTROL / "controles.jsonl"
    filas = [json.loads(x) for x in ctl.read_text(encoding="utf-8").splitlines()] if ctl.exists() else []
    df = pd.DataFrame(filas)
    if not df.empty:
        df["n"] = df.groupby("ejecucion_id").cumcount() + 1
        df["valor"] = pd.to_numeric(df["valor"], errors="coerce")
        df = df[["ejecucion_id", "n", "tipo", "tabla", "control", "resultado", "valor", "esperado"]]
    t["ctl_control_calidad"] = df
    q = pd.read_parquet(C.RAIZ / "lago" / "plata" / "cuarentena")
    q.insert(0, "cuarentena_id", range(1, len(q) + 1))
    t["ctl_cuarentena"] = q[["cuarentena_id", "tabla", "clave", "regla_id", "motivo", "registro", "ejecucion_id", "fecha_carga"]]
    ids = set(t["ctl_ejecucion"].ejecucion_id)  # solo filas de ejecuciones registradas (clave foránea)
    for k in ("ctl_paso", "ctl_extraccion", "ctl_resultado_regla", "ctl_control_calidad"):
        if not t[k].empty:
            t[k] = t[k][t[k].ejecucion_id.isin(ids)]
    return t


def cargar(ejecucion_actual: dict, base: str = "aruba_oro", log=print) -> dict:
    """Crea la base, el modelo estrella y las tablas de control, y carga todo con las claves foráneas activas."""
    r = subprocess.run([sys.executable, str(C.RAIZ / "scripts" / "24_oro_a_mysql.py")], cwd=C.RAIZ, capture_output=True,
                       text=True, encoding="utf-8", errors="replace")
    if r.returncode:
        raise RuntimeError("24_oro_a_mysql.py falló: " + r.stderr[-800:])
    SALIDA.mkdir(parents=True, exist_ok=True)
    (SQL / "control_ddl.sql").write_text(DDL_CONTROL, encoding="utf-8")
    cargas, filas = ["-- Carga de las tablas de control (generado por pipeline/mysql.py; no editar a mano)", "SET FOREIGN_KEY_CHECKS = 1;"], {}
    for nombre, df in tablas_control(ejecucion_actual).items():
        for c in df.columns:
            if c.endswith("_utc"):
                df[c] = pd.to_datetime(df[c], utc=True, errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
        df.to_csv(SALIDA / f"{nombre}.csv", index=False, na_rep="NULL", lineterminator="\n")
        cargas.append(f"LOAD DATA LOCAL INFILE 'lago/mysql/{nombre}.csv' INTO TABLE {nombre} CHARACTER SET utf8mb4\n"
                      f"  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '' LINES TERMINATED BY '\\n'\n"
                      f"  IGNORE 1 LINES ({', '.join(df.columns)});")
        filas[nombre] = len(df)
    (SQL / "control_carga.sql").write_text("\n".join(cargas) + "\n", encoding="utf-8")
    base_cmd = cliente()
    subprocess.run(base_cmd + ["-e", f"DROP DATABASE IF EXISTS {base}; CREATE DATABASE {base} CHARACTER SET utf8mb4;"],
                   check=True, capture_output=True, text=True)
    for f in ["oro_modelo_estrella.sql", "oro_carga_mysql.sql", "control_ddl.sql", "control_carga.sql"]:
        with open(SQL / f, encoding="utf-8") as entrada:
            r = subprocess.run(base_cmd + [base], stdin=entrada, cwd=C.RAIZ, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"mysql falló con {f}: {r.stderr.strip()[-600:]}")
        log(f"   mysql: {f} ok")
    # comprobación: filas en MySQL frente a las del lago
    r = subprocess.run(base_cmd + [base, "-N", "-e", "SELECT table_name, table_rows FROM information_schema.tables "
                                   "WHERE table_schema = DATABASE()"], capture_output=True, text=True, check=True)
    tablas = dict(line.split("\t") for line in r.stdout.strip().splitlines())
    conteo = {}
    for t in tablas:  # table_rows es aproximado en InnoDB: se cuenta de verdad
        r = subprocess.run(base_cmd + [base, "-N", "-e", f"SELECT count(*) FROM {t}"], capture_output=True, text=True, check=True)
        conteo[t] = int(r.stdout.strip())
    return {"base": base, "tablas": len(conteo), "filas": conteo, "control": filas}


def comprobar_contra_lago(conteo: dict[str, int]) -> list[str]:
    modelo = json.loads((C.RAIZ / "lago" / "_modelo.json").read_text(encoding="utf-8"))["tablas"]
    return [f"{t}: {conteo.get(t)} en MySQL frente a {m['filas']} en el lago" for t, m in modelo.items() if conteo.get(t) != m["filas"]]


if __name__ == "__main__":  # prueba suelta: python -m pipeline.mysql
    print(json.dumps(cargar({"ejecucion_id": "manual", "modo": "manual", "inicio_utc": C.ahora_utc().isoformat(),
                             "estado": "manual"}), indent=1))
