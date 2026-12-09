"""Extracción (Tarea 2): de la API a la zona de aterrizaje (data/api), completa o incremental.

Recursos y estrategia
- Inventarios (/stations, /pois, /roads y sus /types): pocos datos, se piden enteros en cada ejecución
  (paginación limit/offset hasta has_more = false, comprobando el total). La historia de sus cambios la guarda
  bronce, una foto por carga (de ahí sale la dimensión de estaciones de tipo 2).
- Eventos (/events, con fechas): ventanas de 90 días.
- Lecturas (/stations/{id}/readings, con fechas): una estación a la vez, ventanas de 7 días.
- Ciclo de vida (/events/{id}): en cada ejecución se vuelve a pedir el detalle de los eventos que seguían abiertos
  (sin resolved_at o con resolved_at posterior al momento de la extracción) y se guarda cada observación.

Ventanas sin huecos ni solapamientos: el periodo [desde, hasta) se parte en intervalos semiabiertos contiguos
[a, b). La API trata `to` como incluido (inferencia de la Fase 1: una lectura con la hora exacta de `to` vuelve en la
respuesta), así que se pide hasta b − 1 s y además se filtra a ≤ marca < b. Dentro de una ventana, si la respuesta
llega al tope de `limit` filas, se sigue hacia atrás bajando `to` a la fila más vieja recibida (los endpoints
devuelven de la más reciente a la más antigua) y se descartan por id las repetidas.

Carga incremental: la marca de agua de cada recurso es el `hasta` de su última ventana cargada (exclusivo). La
siguiente ejecución empieza exactamente ahí, así que entre ejecuciones tampoco hay huecos ni solapamientos. En modo
completo se ignoran las marcas, se vuelve a pedir todo y se reemplaza la zona de aterrizaje.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from . import config as C
from .api import ClienteAPI, ErrorAPI, sin_eventos
from .control import Ejecucion, MarcasAgua

FMT = "%Y-%m-%dT%H:%M:%S"
UN_SEG = timedelta(seconds=1)
INVENTARIOS = [("stations", 20), ("pois", 50), ("roads", 20)]  # tamaños de página que admite la API
TIPOS = ["pois/types", "roads/types"]


def instante(texto) -> datetime:
    """'2026-11-06T12:45:00Z' (o con +00:00) -> datetime con zona UTC."""
    return pd.Timestamp(texto).tz_convert("UTC").to_pydatetime() if pd.Timestamp(texto).tzinfo \
        else pd.Timestamp(texto).tz_localize("UTC").to_pydatetime()


def ventanas(desde: datetime, hasta: datetime, tamano: timedelta) -> list[tuple[datetime, datetime]]:
    """Parte [desde, hasta) en intervalos semiabiertos contiguos de `tamano` (el último, recortado)."""
    if tamano <= timedelta(0):
        raise ValueError("el tamaño de ventana tiene que ser positivo")
    salida, a = [], desde
    while a < hasta:
        b = min(a + tamano, hasta)
        salida.append((a, b))
        a = b
    return salida


def bajar_ventana(cli: ClienteAPI, ruta: str, recurso: str, campo: str, a: datetime, b: datetime,
                  limite: int = C.LIMITE_FILAS) -> list[dict]:
    """Todas las filas con a ≤ campo < b, aunque sean más que `limite` (sigue hacia atrás dentro de la ventana)."""
    filas, vistos, to = [], set(), b - UN_SEG
    while to >= a:
        bloque = cli.get(ruta, recurso, **{"from": a.strftime(FMT), "to": to.strftime(FMT), "limit": limite})
        if not isinstance(bloque, list):
            raise ErrorAPI(f"{ruta}: se esperaba una lista y llegó {type(bloque).__name__}")
        nuevos = [x for x in bloque if x["id"] not in vistos and a <= instante(x[campo]) < b]
        vistos.update(x["id"] for x in nuevos)
        filas += nuevos
        if len(bloque) < limite or not nuevos:
            return filas
        to = min(instante(x[campo]) for x in bloque)
    return filas


def paginado(cli: ClienteAPI, ruta: str, recurso: str, limite: int) -> list[dict]:
    filas, off = [], 0
    while True:
        p = cli.get(ruta, recurso, limit=limite, offset=off)
        filas += p["items"]
        off += limite
        if not p.get("has_more"):
            if p.get("total") is not None and p["total"] != len(filas):
                raise ErrorAPI(f"{ruta}: llegaron {len(filas)} filas y la API dice que hay {p['total']}")
            return filas


# ---------------- zona de aterrizaje ----------------
def escribir(df: pd.DataFrame, ruta: Path) -> None:
    ruta.parent.mkdir(parents=True, exist_ok=True)
    tmp = ruta.with_suffix(".tmp.parquet")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, ruta)


def acumular(ruta: Path, nuevas: pd.DataFrame, clave: list[str], reemplazar: bool) -> tuple[int, int, int]:
    """Upsert por clave (gana la versión más reciente). Devuelve (total, nuevas, actualizadas)."""
    if reemplazar or not ruta.exists():
        df = nuevas.drop_duplicates(subset=clave, keep="last")
        escribir(df, ruta)
        return len(df), len(df), 0
    viejo = pd.read_parquet(ruta)
    if nuevas.empty:
        return len(viejo), 0, 0
    claves_viejas = set(map(tuple, viejo[clave].astype(str).values))
    entrantes = nuevas.drop_duplicates(subset=clave, keep="last")
    ya = sum(tuple(k) in claves_viejas for k in entrantes[clave].astype(str).values)
    df = pd.concat([viejo, entrantes], ignore_index=True).drop_duplicates(subset=clave, keep="last")
    escribir(df, ruta)
    return len(df), len(entrantes) - ya, ya


def observaciones(eventos: list[dict] | pd.DataFrame, observado: datetime, ejecucion_id: str, origen: str) -> pd.DataFrame:
    df = pd.DataFrame(eventos)
    if df.empty:
        return pd.DataFrame(columns=["evento_id", "observado_utc", "ejecucion_id", "origen", "type", "severity",
                                     "started_at", "resolved_at"])
    return pd.DataFrame({"evento_id": df["id"], "observado_utc": observado.isoformat(), "ejecucion_id": ejecucion_id,
                         "origen": origen, "type": df["type"], "severity": df["severity"],
                         "started_at": df["started_at"], "resolved_at": df["resolved_at"]})


def abiertos(eventos: pd.DataFrame, momento: datetime) -> list[str]:
    fin = pd.to_datetime(eventos["resolved_at"], utc=True, errors="coerce")
    return eventos.loc[fin.isna() | (fin > pd.Timestamp(momento)), "id"].astype(str).tolist()


# ---------------- extracción ----------------
def extraer(ej: Ejecucion, modo: str, cli: ClienteAPI | None = None, marcas: MarcasAgua | None = None,
            hasta: datetime | None = None, dias_lecturas: int | None = None, aterrizaje: Path = C.DATA_API) -> dict:
    completo = modo == "completo"
    cli = cli or ClienteAPI(ej.id, log=ej.log, emitir=ej.emitir)
    if cli.emitir is sin_eventos:
        cli.emitir = ej.emitir
    marcas = marcas or MarcasAgua()
    hasta = (hasta or C.ahora_utc()).replace(second=0)
    dias = dias_lecturas or C.DIAS_LECTURAS_COMPLETA
    res = {}

    # 1) inventarios
    for ruta, lim in INVENTARIOS:
        p0 = cli.peticiones
        filas = paginado(cli, f"/{ruta}", ruta, lim)
        escribir(pd.DataFrame(filas), aterrizaje / f"{ruta}.parquet")
        ej.anotar_extraccion(ruta, cli.peticiones - p0, len(filas), len(filas), estrategia="completa siempre")
        res[ruta] = len(filas)
    for ruta in TIPOS:
        filas = cli.get(f"/{ruta}", ruta)
        escribir(pd.DataFrame(filas), aterrizaje / f"{ruta.replace('/', '_')}.parquet")
        res[ruta] = len(filas)
    estaciones = pd.read_parquet(aterrizaje / "stations.parquet")

    # 2) eventos por ventanas
    desde = C.INICIO_EVENTOS if completo or not marcas.get("events") else marcas.get("events")
    p0, filas = cli.peticiones, []
    vs = ventanas(desde, hasta, C.VENTANA_EVENTOS)
    ej.emitir("extraccion_plan", recurso="events", clave="events", ventanas=[[a.isoformat(), b.isoformat()] for a, b in vs])
    for i, (a, b) in enumerate(vs):
        q0 = cli.peticiones
        f = bajar_ventana(cli, "/events", "events", "started_at", a, b)
        filas += f
        ej.emitir("ventana", recurso="events", clave="events", i=i, desde=a.isoformat(), hasta=b.isoformat(), filas=len(f),
                  peticiones=cli.peticiones - q0)
    nuevos = pd.DataFrame(filas)
    total, n_nuevos, n_act = acumular(aterrizaje / "events.parquet", nuevos, ["id"], reemplazar=completo)
    obs = [observaciones(filas, hasta, ej.id, "lista")]
    ej.anotar_extraccion("events", cli.peticiones - p0, len(filas), n_nuevos, ventanas=len(vs), desde_utc=desde.isoformat(),
                         hasta_utc=hasta.isoformat(), actualizadas=n_act, total_aterrizaje=total)

    # 3) ciclo de vida: detalle de los eventos que seguían abiertos
    ev = pd.read_parquet(aterrizaje / "events.parquet")
    recien = set(nuevos.get("id", pd.Series(dtype=str)).astype(str))
    ids = [i for i in abiertos(ev, hasta) if i not in recien]
    ej.emitir("extraccion_plan", recurso="events/{id}", clave="ciclo de vida", ventanas=[[i, i] for i in ids])
    p0, detalle, errores = cli.peticiones, [], 0
    for i in ids:
        try:
            detalle.append(cli.get(f"/events/{i}", "events_id"))
        except ErrorAPI as e:
            errores += 1
            ej.log.warning("   /events/%s: %s", i, e)
    if detalle:
        acumular(aterrizaje / "events.parquet", pd.DataFrame(detalle), ["id"], reemplazar=False)
    obs.append(observaciones(detalle, hasta, ej.id, "detalle"))
    ej.anotar_extraccion("events/{id}", cli.peticiones - p0, len(detalle), 0, errores, abiertos_revisados=len(ids))
    o = pd.concat([x for x in obs if not x.empty], ignore_index=True) if any(not x.empty for x in obs) else obs[0]
    acumular(aterrizaje / "eventos_observaciones.parquet", o, ["evento_id", "observado_utc"], reemplazar=completo)

    # 4) lecturas: una estación a la vez
    p0, recibidas, lect = cli.peticiones, 0, []
    por_estacion = {}
    for _, s in estaciones.iterrows():
        clave = f"readings:{s['id']}"
        if completo or not marcas.get(clave):
            d = max(C.INICIO_LECTURAS_API, hasta - timedelta(days=dias))
        else:
            d = marcas.get(clave)
        f = []
        vs_s = ventanas(d, hasta, C.VENTANA_LECTURAS)
        ej.emitir("extraccion_plan", recurso="readings", clave=s["code"], ventanas=[[a.isoformat(), b.isoformat()] for a, b in vs_s])
        for i, (a, b) in enumerate(vs_s):
            q0 = cli.peticiones
            fv = bajar_ventana(cli, f"/stations/{s['id']}/readings", "readings", "timestamp", a, b)
            f += fv
            ej.emitir("ventana", recurso="readings", clave=s["code"], i=i, desde=a.isoformat(), hasta=b.isoformat(),
                      filas=len(fv), peticiones=cli.peticiones - q0)
        recibidas += len(f)
        lect += f
        por_estacion[s["code"]] = len(f)
    total, n_nuevas, _ = acumular(aterrizaje / "readings.parquet", pd.DataFrame(lect), ["id"], reemplazar=completo)
    ej.anotar_extraccion("readings", cli.peticiones - p0, recibidas, n_nuevas, por_estacion=por_estacion,
                         total_aterrizaje=total)

    # 5) las marcas solo avanzan con los datos ya escritos
    marcas.set("events", hasta, ej.id, len(filas))
    for _, s in estaciones.iterrows():
        marcas.set(f"readings:{s['id']}", hasta, ej.id, por_estacion.get(s["code"], 0))
    marcas.guardar()
    res.update(events=len(filas), readings=recibidas, events_detalle=len(detalle), peticiones=cli.peticiones,
               reintentos=cli.reintentos_hechos, errores=cli.errores, hasta=hasta.isoformat())
    return res


def semilla_fase1(ej: Ejecucion, marcas: MarcasAgua | None = None, aterrizaje: Path = C.DATA_API) -> dict:
    """Arranca la carga incremental desde lo que bajó la Fase 1 (sin VPN y sin volver a pedirlo a la API).

    readings_365d (+ readings_90d, que es un subconjunto) -> readings.parquet; eventos tal cual; cada evento cuenta como
    una observación en el momento en que se descargó; las marcas de agua quedan en el último instante bajado + 1 s."""
    marcas = marcas or MarcasAgua()
    fuentes = [aterrizaje / n for n in ("readings_365d.parquet", "readings_90d.parquet") if (aterrizaje / n).exists()]
    if not fuentes or not (aterrizaje / "events.parquet").exists():
        raise FileNotFoundError("no están los archivos de la Fase 1 en data/api (readings_365d, events)")
    lect = pd.concat([pd.read_parquet(f) for f in fuentes], ignore_index=True).drop_duplicates("id")
    escribir(lect, aterrizaje / "readings.parquet")
    ev = pd.read_parquet(aterrizaje / "events.parquet")
    bajado = datetime.fromtimestamp((aterrizaje / "events.parquet").stat().st_mtime, timezone.utc).replace(microsecond=0)
    escribir(observaciones(ev, bajado, ej.id, "semilla_fase1"), aterrizaje / "eventos_observaciones.parquet")
    est = pd.read_parquet(aterrizaje / "stations.parquet")
    ultimo = lect.assign(t=pd.to_datetime(lect["timestamp"], utc=True)).groupby("station_id")["t"].max()
    for _, s in est.iterrows():
        if s["id"] in ultimo:
            marcas.set(f"readings:{s['id']}", ultimo[s["id"]].to_pydatetime() + UN_SEG, ej.id, int((lect.station_id == s["id"]).sum()))
    marcas.set("events", pd.to_datetime(ev["started_at"], utc=True).max().to_pydatetime() + UN_SEG, ej.id, len(ev))
    marcas.guardar()
    ej.anotar_extraccion("semilla_fase1", 0, len(lect) + len(ev), len(lect) + len(ev), archivos=[f.name for f in fuentes],
                         lecturas=len(lect), eventos=len(ev), observado_utc=bajado.isoformat())
    return {"readings": len(lect), "events": len(ev)}
