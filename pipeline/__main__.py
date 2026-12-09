"""Orquestador: el pipeline completo con un solo comando (Tarea 7).

    python -m pipeline completo                 todo desde cero: extrae todo de la API y reconstruye el lago y MySQL
    python -m pipeline incremental              solo lo nuevo desde la última marca de agua (lo normal cada día)
    python -m pipeline incremental --semilla-fase1   primera vez sin VPN: arranca desde lo que bajó la Fase 1
    python -m pipeline incremental --sin-extraccion  rehace el lago y MySQL con lo que ya está en data/api
    python -m pipeline trazabilidad             regenera docs/Trazabilidad_calidad.md desde pipeline/reglas.py
    python -m pipeline estado                   marcas de agua y últimas ejecuciones
    python -m pipeline panel                    panel web local para ver la carga en vivo (y reproducir ejecuciones)
    python -m pipeline incremental --demo       extracción contra la API simulada (sin VPN) y el resto con los datos reales

Opciones: --dias-lecturas N (carga completa: días de lecturas, 365 por defecto), --sin-mysql, --base aruba_oro,
--web (regenera también los datos de la web publicada, scripts/23).
Pasos: extracción -> referencias geográficas -> bronce -> plata (limpieza y cuarentena) -> oro (modelo estrella)
-> calidad (controles e informe) -> MySQL. Cada paso queda en el registro de ejecuciones con su duración; si uno
falla, la ejecución se corta ahí, queda como "error" y las marcas de agua no avanzan más allá de lo escrito.
Idempotente: repetir una ejecución sin datos nuevos deja el lago y MySQL igual (bronce reemplaza la partición del
día, plata y oro se reconstruyen enteros, la zona de aterrizaje se actualiza por clave, MySQL se recrea).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from datetime import timedelta

import pandas as pd

from . import calidad, config as C, mysql, referencias
from .api import ClienteAPI, ErrorAPI
from .control import Ejecucion, MarcasAgua, leer_ejecuciones
from .extraccion import extraer, semilla_fase1


TABLA = re.compile(r"^(bronce|plata|oro)/(.+?): ([\d.,]+) filas(?: \(([\d.]+) MB\))?")
REGLA = re.compile(r"^calidad · (\S+) (\S+): (.+): (\d+) \((.*)\)$")


def evento_de_linea(ej: Ejecucion, linea: str) -> None:
    """Las líneas que imprimen los pasos de Spark se convierten en eventos para el panel."""
    m = TABLA.match(linea)
    if m:
        ej.emitir("tabla", capa=m[1], tabla=m[2], filas=int(m[3].replace(",", "").replace(".", "")),
                  mb=float(m[4]) if m[4] else None)
        return
    m = REGLA.match(linea.strip())
    if m:
        ej.emitir("regla", regla_id=m[1], tabla=m[2], regla=m[3], filas=int(m[4]), accion=m[5])


def correr_script(ej: Ejecucion, script: str) -> int:
    """Ejecuta un paso de Spark (scripts/2x) con el id de la ejecución y vuelca su salida al log."""
    env = {**os.environ, "PIPELINE_EJECUCION_ID": ej.id, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}
    p = subprocess.Popen([sys.executable, str(C.RAIZ / "scripts" / script)], cwd=C.RAIZ, env=env, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
    lineas = []
    for linea in p.stdout:
        linea = linea.rstrip()
        ruido = ("WARN", "SLF4J", "log4j", "setLogLevel", "CORRECTO: el proceso", "ha sido terminado", "SUCCESS: The process")
        if linea and not any(r in linea for r in ruido):
            ej.log.info("   | %s", linea)
            evento_de_linea(ej, linea)
            lineas.append(linea)
    if p.wait():
        raise RuntimeError(f"{script} terminó con código {p.returncode}: {' / '.join(lineas[-3:])}")
    return len(lineas)


def filas_capa(capa: str) -> int:
    cat = json.loads((C.RAIZ / "lago" / "_catalogo.json").read_text(encoding="utf-8"))["tablas"]
    return sum(t["filas"] for t in cat.values() if t["capa"] == capa)


def comprobar_api(ej: Ejecucion) -> None:
    try:
        ClienteAPI(ej.id, reintentos=1, timeout=10, pausa=0, log=ej.log).get("/stations", "comprobacion", limit=1, offset=0)
    except ErrorAPI as e:
        raise SystemExit(f"Sin acceso a la API ({C.API_HOST}): ¿está conectada la VPN de la universidad? ({e})") from None


def extraer_demo(ej: Ejecucion) -> dict:
    """Extracción contra la API simulada (pipeline/api_simulada.py), en una carpeta aparte (lago/_demo): enseña las
    ventanas, la paginación, los reintentos (un 503 cada 17 peticiones) y las marcas de agua sin tocar los datos reales."""
    from .api_simulada import Estado, servidor
    demo = C.RAIZ / "lago" / "_demo"
    est = pd.read_parquet(C.DATA_API / "stations.parquet").to_dict("records") if (C.DATA_API / "stations.parquet").exists() else None
    estado = Estado(C.ahora_utc().replace(second=0), estaciones=est, fallar_cada=17)
    srv = servidor(estado)
    viejas = C.VENTANA_LECTURAS, C.VENTANA_EVENTOS, C.INICIO_EVENTOS
    # la API simulada tiene eventos desde el 1/1/2026: se empieza ahí para no pedir años vacíos
    C.VENTANA_LECTURAS, C.VENTANA_EVENTOS = timedelta(days=1), timedelta(days=30)
    C.INICIO_EVENTOS = C.INICIO_EVENTOS.replace(year=2026, month=1, day=1, hour=0)
    try:
        cli = ClienteAPI(ej.id, base=f"http://127.0.0.1:{srv.server_address[1]}/api/v1", raw=demo / "raw", pausa=0.12,
                         espera_base=0.5, log=ej.log, emitir=ej.emitir)
        r = extraer(ej, "completo", cli=cli, marcas=MarcasAgua(demo / "marcas_agua.json"), dias_lecturas=3,
                    aterrizaje=demo / "api")
    finally:
        C.VENTANA_LECTURAS, C.VENTANA_EVENTOS, C.INICIO_EVENTOS = viejas
        srv.shutdown()
    return {**r, "api": "simulada"}


def ejecutar(a) -> int:
    ej = Ejecucion(a.modo, {k: v for k, v in vars(a).items() if k != "accion"})
    estado = "error"
    try:
        if not a.sin_extraccion:
            with ej.paso("extraccion") as d:
                if a.demo:
                    d.update(extraer_demo(ej))
                elif a.semilla_fase1:
                    d.update(semilla_fase1(ej))
                else:
                    comprobar_api(ej)
                    d.update(extraer(ej, a.modo, dias_lecturas=a.dias_lecturas))
        with ej.paso("referencias") as d:
            d.update(referencias.calcular())
        for paso, script in [("bronce", "20_lago_bronce.py"), ("plata", "21_lago_plata.py"), ("oro", "22_lago_oro.py")]:
            with ej.paso(paso) as d:
                correr_script(ej, script)
                d["filas_capa"] = filas_capa(paso)
        with ej.paso("calidad") as d:
            controles, metricas = calidad.ejecutar_controles()
            calidad.guardar_resultados(ej.id, controles, metricas)
            reglas = pd.read_parquet(C.RAIZ / "lago" / "plata" / "calidad_reglas")
            with open(C.CONTROL / "resultado_reglas.jsonl", "a", encoding="utf-8") as f:
                for n, r in enumerate(reglas.itertuples(), 1):
                    f.write(json.dumps({"ejecucion_id": ej.id, "n": n, "regla_id": r.regla_id, "tabla": r.tabla,
                                        "regla": r.regla, "filas_afectadas": int(r.filas_afectadas), "accion": r.accion},
                                       ensure_ascii=False) + "\n")
            fallos = [x for x in controles if x["resultado"] == "fallo"]
            for i, x in enumerate(controles):
                ej.emitir("control", i=i, total=len(controles), clase=x["tipo"], **{k: v for k, v in x.items() if k != "tipo"})
            for q in metricas["cuarentena"]:
                ej.emitir("cuarentena", **q)
            d.update(controles=len(controles), fallos=len(fallos),
                     cuarentena=sum(int(q["filas"]) for q in metricas["cuarentena"]))
            for x in fallos:
                ej.log.error("   control fallido: %s %s: %s (valor %s, esperado %s)", x["tipo"], x["tabla"], x["control"],
                             x["valor"], x["esperado"])
            calidad.escribir_trazabilidad()
            archivo = calidad.informe(ej.resumen("en_curso"), controles, metricas)
            d["informe"] = str(archivo.relative_to(C.RAIZ))
        if a.web:
            with ej.paso("web"):
                correr_script(ej, "23_oro_dashboards.py")
        if not a.sin_mysql:
            with ej.paso("mysql") as d:
                if not mysql.configurada():
                    d["omitido"] = "sin MYSQL_HOST ni MYSQL_USER en el entorno o en .env"
                    ej.log.warning("   MySQL sin configurar: se omite la carga (ver .env.ejemplo)")
                else:
                    r = mysql.cargar(ej.resumen("en_curso"), base=a.base, log=ej.log.info)
                    distintas = mysql.comprobar_contra_lago(r["filas"])
                    if distintas:
                        raise RuntimeError("MySQL no coincide con el lago: " + "; ".join(distintas))
                    d.update(base=r["base"], tablas=r["tablas"], filas=sum(r["filas"].values()))
                    for t, n in sorted(r["filas"].items()):
                        ej.emitir("mysql_tabla", tabla=t, filas=n)
        estado = "con_fallos_de_calidad" if fallos else "ok"
    except SystemExit as e:
        ej.errores.append(str(e))
        ej.log.error(str(e))
    except Exception:  # ya anotado por el paso
        pass
    r = ej.cerrar(estado)
    print(f"\nEjecución {r['ejecucion_id']}: {estado} en {r['segundos']} s. Log: logs/{r['log']}")
    return 0 if estado == "ok" else 1


def estado() -> int:
    m = MarcasAgua()
    print("Marcas de agua (cargado hasta, exclusivo):")
    for k, v in sorted(m.datos.items()):
        print(f"  {k:48} {v['hasta_utc']}  ({v['ejecucion_id']})")
    print("\nÚltimas ejecuciones:")
    for e in leer_ejecuciones()[-10:]:
        print(f"  {e['ejecucion_id']:32} {e['estado']:24} {e['segundos']:>6} s  "
              + ", ".join(f"{p['paso']} {p['segundos']}s" for p in e["pasos"]))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m pipeline", description="Pipeline de carga del Proyecto Aruba (Fase 2)")
    ap.add_argument("accion", choices=["completo", "incremental", "trazabilidad", "estado", "panel"])
    ap.add_argument("--sin-extraccion", action="store_true", help="no llamar a la API: usar lo que hay en data/api")
    ap.add_argument("--semilla-fase1", action="store_true", help="arrancar la carga incremental desde las descargas de la Fase 1")
    ap.add_argument("--dias-lecturas", type=int, default=None, help="carga completa: días de lecturas (365 por defecto)")
    ap.add_argument("--sin-mysql", action="store_true", help="no cargar MySQL")
    ap.add_argument("--base", default=os.environ.get("MYSQL_BASE", "aruba_oro"), help="base de datos de MySQL")
    ap.add_argument("--web", action="store_true", help="regenerar también los datos de la web (scripts/23)")
    ap.add_argument("--demo", action="store_true", help="extraer de la API simulada (sin VPN), en lago/_demo")
    ap.add_argument("--puerto", type=int, default=8770, help="panel: puerto local")
    ap.add_argument("--sin-navegador", action="store_true", help="panel: no abrir el navegador")
    a = ap.parse_args(argv)
    if a.accion == "trazabilidad":
        print(calidad.escribir_trazabilidad())
        return 0
    if a.accion == "estado":
        return estado()
    if a.accion == "panel":
        from .panel import servir
        return servir(a.puerto, abrir=not a.sin_navegador)
    a.modo = a.accion
    return ejecutar(a)


if __name__ == "__main__":
    sys.exit(main())
