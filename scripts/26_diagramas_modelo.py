# -*- coding: utf-8 -*-
"""Diagramas del modelo estrella de la capa oro del lago.

Lee lago/_modelo.json (claves, grano, medidas con su aditividad, degeneradas) y
lago/_catalogo.json (filas, linaje y fecha de cada tabla), los dos generados por
scripts/22_lago_oro.py, y dibuja con matplotlib:

  informe/img/modelo_estrella_<proceso>.png  una estrella por hecho: el hecho al centro con
                                             su grano y sus medidas, las dimensiones alrededor
                                             y, abajo, su linaje bronce, plata y oro
  informe/img/modelo_constelacion.png        los 9 hechos y las dimensiones que comparten
  informe/img/modelo_matriz_bus.png          la matriz bus (hechos por dimensiones)

Cada figura sale en tema claro (informe y vault) y en tema oscuro (sufijo _oscuro,
para la web y las diapositivas). No necesita Spark ni el lago: solo los dos JSON.

Uso:  python scripts/26_diagramas_modelo.py [--tema claro|oscuro|ambos] [--dpi 110]
"""
import argparse
import io
import time
import json
import math
import pathlib
from datetime import datetime

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import to_hex, to_rgb  # noqa: E402
from matplotlib.font_manager import FontProperties, findfont  # noqa: E402
from matplotlib.patches import Circle, FancyBboxPatch, Rectangle  # noqa: E402
from matplotlib.textpath import TextToPath  # noqa: E402

RAIZ = pathlib.Path(__file__).resolve().parent.parent
MODELO = RAIZ / "lago" / "_modelo.json"
CATALOGO = RAIZ / "lago" / "_catalogo.json"
SALIDA = RAIZ / "informe" / "img"


def fuente(*candidatas):
    """La primera fuente instalada de la lista (en Windows: Segoe UI, Consolas, Bahnschrift)."""
    for nombre in candidatas:
        try:
            findfont(FontProperties(family=nombre), fallback_to_default=False)
            return nombre
        except ValueError:
            continue
    return candidatas[-1]


SANS = fuente("Segoe UI", "Inter", "Helvetica Neue", "Arial", "DejaVu Sans")
MONO = fuente("Consolas", "Cascadia Mono", "Menlo", "DejaVu Sans Mono")
TITULO = fuente("Bahnschrift", "Segoe UI", "DejaVu Sans")

# Los mismos tonos que la web (variables de web/style.css), en claro y en oscuro
TEMAS = {
    "claro": dict(fondo="#f2f5f8", tarjeta="#ffffff", texto="#10233a", tenue="#5a6e82", linea="#d2dce6",
                  acento="#0b6fb3", ok="#138a55", ambar="#b56a00", mal="#c43a2b", violeta="#6a4fc4",
                  bronce="#a5602a", plata="#738191", oro="#a8820f", sufijo=""),
    "oscuro": dict(fondo="#060c13", tarjeta="#0b1622", texto="#d6e5f1", tenue="#7c92a7", linea="#1e3043",
                   acento="#55d6ff", ok="#5be0a0", ambar="#ffb547", mal="#ff6b5b", violeta="#a48bff",
                   bronce="#d8905a", plata="#b9c6d3", oro="#ebc74f", sufijo="_oscuro"),
}
# Un color por proceso de negocio, el mismo en todas las figuras
TONOS = {
    "claro": {"hecho_eventos": "#0b6fb3", "hecho_respuestas": "#c43a2b", "hecho_lecturas_horarias": "#0b7f86",
              "hecho_clima_real_horario": "#138a55", "hecho_mar_horario": "#3557c9",
              "hecho_escalas_cruceros": "#6a4fc4", "hecho_vuelos": "#b43d78", "hecho_turismo_mensual": "#b56a00",
              "hecho_eventos_estado": "#4a6b8a"},
    "oscuro": {"hecho_eventos": "#55d6ff", "hecho_respuestas": "#ff7a6b", "hecho_lecturas_horarias": "#49d3c8",
               "hecho_clima_real_horario": "#5be0a0", "hecho_mar_horario": "#7f9bff",
               "hecho_escalas_cruceros": "#b49bff", "hecho_vuelos": "#ff8cc6", "hecho_turismo_mensual": "#ffb547",
               "hecho_eventos_estado": "#9fc3e6"},
}
PROCESO = {
    "hecho_eventos": "Incidentes en la red vial",
    "hecho_respuestas": "Servicios de emergencia que acuden",
    "hecho_eventos_estado": "Ciclo de vida de los incidentes",
    "hecho_lecturas_horarias": "Lecturas de las estaciones (API)",
    "hecho_clima_real_horario": "Clima real por estación",
    "hecho_mar_horario": "Estado del mar",
    "hecho_escalas_cruceros": "Escalas de cruceros",
    "hecho_vuelos": "Vuelos del aeropuerto (TNCA)",
    "hecho_turismo_mensual": "Turismo de estancia (ATA)",
}
ADITIVIDAD = {"aditiva": ("aditiva", "ok"), "semi": ("semiaditiva", "ambar"),
              "no": ("no aditiva", "mal"), "bandera": ("bandera", "violeta")}
GENERICO = "promediar o recalcular desde los hechos"


# ---------------------------------------------------------------- utilidades

def fmt(n):
    """Entero con separador de miles español: 71965 -> 71.965."""
    return f"{int(n):,}".replace(",", ".")


def cuenta(n, singular, plural):
    """Número con su sustantivo concordado: 1 medida, 5 medidas, 1 dimensión, 71.965 filas."""
    return f"{fmt(n)} {singular if n == 1 else plural}"


def mezcla(c1, c2, t):
    """Color c1 mezclado sobre c2 (t = proporción de c1)."""
    a, b = to_rgb(c1), to_rgb(c2)
    return to_hex(tuple(t * x + (1 - t) * y for x, y in zip(a, b)))


def nombre_corto(tabla):
    return tabla.replace("hecho_", "").replace("dim_", "")


def aditividad(texto):
    """'no aditiva (máximo)' -> ('no', 'agregar con MAX')."""
    t = texto.strip()
    if t.startswith("semiaditiva"):
        clase = "semi"
    elif t.startswith("no aditiva"):
        clase = "no"
    elif t.startswith("bandera"):
        clase = "bandera"
    elif t.startswith("aditiva"):
        clase = "aditiva"
    else:
        clase = "no"
    detalle = ""
    if ":" in t:
        detalle = t.split(":", 1)[1].strip()
    elif "(" in t and ")" in t:
        detalle = t[t.index("(") + 1:t.rindex(")")].strip()
    detalle = {"máximo": "agregar con MAX", "mínimo": "agregar con MIN", GENERICO: ""}.get(detalle, detalle)
    return clase, detalle


_anchos = {}
_medidor = TextToPath()


def ancho(s, size, fam=None, weight="normal", style="normal"):
    """Ancho del texto en puntos (el lienzo trabaja en puntos: 1 unidad = 1 pt).
    Usa el avance de la fuente (rápido); Path.get_extents() calcula curvas y tarda minutos."""
    clave = (s, size, fam, weight, style)
    if clave not in _anchos:
        fp = FontProperties(family=fam or SANS, weight=weight, style=style, size=size)
        _anchos[clave] = _medidor.get_text_width_height_descent(s, fp, ismath=False)[0] if s.strip() else 0.0
    return _anchos[clave]


def partir(s, max_ancho, size, fam=None, weight="normal", style="normal", max_lineas=None):
    """Corta el texto en líneas que entran en max_ancho (medido, no por caracteres)."""
    lineas, actual = [], ""
    for p in s.split():
        prueba = (actual + " " + p).strip()
        if not actual or ancho(prueba, size, fam, weight, style) <= max_ancho:
            actual = prueba
        else:
            lineas.append(actual)
            actual = p
    if actual:
        lineas.append(actual)
    if max_lineas and len(lineas) > max_lineas:
        lineas = lineas[:max_lineas]
        ult = lineas[-1]
        while ult and ancho(ult + " …", size, fam, weight, style) > max_ancho:
            ult = ult.rsplit(" ", 1)[0] if " " in ult else ult[:-1]
        lineas[-1] = ult.rstrip(",") + " …"
    return lineas


def lienzo(W, H, tema, dpi):
    fig = plt.figure(figsize=(W / 72, H / 72), dpi=dpi)
    fig.patch.set_facecolor(tema["fondo"])
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, W)
    ax.set_ylim(0, H)
    ax.axis("off")
    return fig, ax


def txt(ax, x, y, s, size=11, color="#000", fam=None, weight="normal", ha="left", va="center",
        style="normal", z=6, **kw):
    return ax.text(x, y, s, fontsize=size, color=color, fontfamily=fam or SANS, fontweight=weight,
                   ha=ha, va=va, fontstyle=style, zorder=z, **kw)


def caja(ax, x0, y0, w, h, fc, ec, lw=1.0, r=10, z=3, ls="-"):
    p = FancyBboxPatch((x0, y0), w, h, boxstyle=f"round,pad=0,rounding_size={r}", fc=fc, ec=ec,
                       lw=lw, zorder=z, linestyle=ls)
    ax.add_patch(p)
    return p


def pastilla(ax, x, y, s, color, tema, size=8.4, ha="left", z=8):
    """Etiqueta redondeada (aditividad, conformada, tipo 2...). Devuelve su ancho."""
    w = ancho(s, size, SANS, "bold") + 12
    h = size * 1.8
    x0 = x if ha == "left" else x - w
    caja(ax, x0, y - h / 2, w, h, fc=mezcla(color, tema["tarjeta"], 0.14),
         ec=mezcla(color, tema["tarjeta"], 0.55), lw=0.8, r=h / 2, z=z)
    txt(ax, x0 + w / 2, y - 0.4, s, size, color, SANS, "bold", ha="center", z=z + 0.1)
    return w


def borde(cx, cy, w, h, ux, uy):
    """Punto donde el rayo que sale del centro en la dirección (ux, uy) cruza el borde de la caja."""
    tx = (w / 2) / abs(ux) if ux else math.inf
    ty = (h / 2) / abs(uy) if uy else math.inf
    t = min(tx, ty)
    return cx + ux * t, cy + uy * t


def enlace(ax, a, b, color, tema, lw=1.5, alpha=0.95, etiqueta=None, etq_color=None, ls="-",
           pata=True, z=2, etq_t=0.5, etq_size=8.4):
    """Línea del hecho a (a) a la dimensión (b): pata de gallo (muchos) en el hecho, dos barras
    (uno y solo uno) en la dimensión. a y b son (centro x, centro y, ancho, alto)."""
    (ax_, ay, aw, ah), (bx, by, bw, bh) = a, b
    d = math.hypot(bx - ax_, by - ay)
    ux, uy = (bx - ax_) / d, (by - ay) / d
    px, py = borde(ax_, ay, aw, ah, ux, uy)
    qx, qy = borde(bx, by, bw, bh, -ux, -uy)
    ax.plot([px, qx], [py, qy], color=color, lw=lw, alpha=alpha, ls=ls, zorder=z, solid_capstyle="round")
    nx, ny = -uy, ux
    if pata:
        cx, cy = px + ux * 14, py + uy * 14
        for s in (-1, 0, 1):
            ax.plot([cx, px + nx * 7 * s], [cy, py + ny * 7 * s], color=color, lw=lw, alpha=alpha, zorder=z)
        for k in (7, 12):
            ex, ey = qx - ux * k, qy - uy * k
            ax.plot([ex + nx * 6, ex - nx * 6], [ey + ny * 6, ey - ny * 6], color=color, lw=lw,
                    alpha=alpha, zorder=z)
    if etiqueta:
        mx, my = px + (qx - px) * etq_t, py + (qy - py) * etq_t
        ax.text(mx, my, etiqueta, fontsize=etq_size, fontfamily=MONO, color=etq_color or tema["tenue"],
                ha="center", va="center", zorder=z + 4,
                bbox=dict(boxstyle="round,pad=0.38,rounding_size=0.9", fc=tema["fondo"],
                          ec=mezcla(color, tema["fondo"], 0.5), lw=0.7))


def cabecera(ax, W, H, tema, antetitulo, titulo, subtitulo):
    txt(ax, 44, H - 34, antetitulo, 9.6, tema["acento"], SANS, "bold")
    txt(ax, 44, H - 66, titulo, 25, tema["texto"], TITULO, "bold")
    txt(ax, 44, H - 96, subtitulo, 11.2, tema["tenue"])


def pie(ax, W, tema, fecha):
    txt(ax, 44, 16, f"Fuente: lago/_modelo.json y lago/_catalogo.json (scripts/22_lago_oro.py, capa oro del "
                    f"{fecha}). Dibujo: scripts/26_diagramas_modelo.py.", 8.6, tema["tenue"])
    txt(ax, W - 44, 16, "Aruba Data Explorer · Proyecto de Big Data I", 8.6, tema["tenue"], ha="right")


def leyenda_medidas(ax, x_der, y, tema):
    """Fila de pastillas de aditividad, alineada a la derecha en x_der."""
    x = x_der
    for clase in ("bandera", "no", "semi", "aditiva"):
        etq, col = ADITIVIDAD[clase]
        x -= pastilla(ax, x, y, etq, tema[col], tema, ha="right") + 6
    txt(ax, x - 4, y, "Medidas", 9.2, tema["tenue"], SANS, "bold", ha="right")


def leyenda_notacion(ax, x_der, y, tema):
    """Muestras de dimensión conformada, propia, tipo 2 y la notación muchos a uno."""
    x = x_der
    # muchos a uno
    w_txt = ancho("muchos a uno", 9.2)
    txt(ax, x, y, "muchos a uno", 9.2, tema["tenue"], ha="right")
    x -= w_txt + 8
    x1, x0 = x, x - 46
    ax.plot([x0, x1], [y, y], color=tema["texto"], lw=1.3, zorder=6)
    for s in (-1, 0, 1):
        ax.plot([x0 + 12, x0], [y, y + 6 * s], color=tema["texto"], lw=1.3, zorder=6)
    for k in (6, 11):
        ax.plot([x1 - k, x1 - k], [y - 5, y + 5], color=tema["texto"], lw=1.3, zorder=6)
    x = x0 - 22
    for etq, col in (("tipo 2 (SCD)", tema["ambar"]), ("dimensión propia", tema["tenue"]),
                     ("dimensión conformada", tema["ok"])):
        w = ancho(etq, 9.2)
        txt(ax, x, y, etq, 9.2, tema["tenue"], ha="right")
        caja(ax, x - w - 22, y - 7, 14, 14, fc=mezcla(col, tema["tarjeta"], 0.25), ec=col, lw=1.1, r=3, z=6)
        x -= w + 40


# ---------------------------------------------------------------- tarjetas

def tarjeta_dimension(ax, cx, cy, w, nombre, d, usos, tema, compacta=False):
    """Dibuja una dimensión centrada en (cx, cy). Devuelve (cx, cy, w, h)."""
    conformada = "conformada" in d.get("tipo", "")
    scd = d.get("scd") == 2
    franja = tema["ok"] if conformada else tema["tenue"]
    pad = 13
    grano = partir(d["grano"], w - 2 * pad - 4, 9.8, SANS, style="italic", max_lineas=2)
    atributos = [c for c, _ in d["columnas"] if c not in d["pk"]]
    lineas_attr = [] if compacta else partir(", ".join(atributos), w - 2 * pad - 4, 8.3, MONO, max_lineas=2)
    # en la constelación la franja verde ya dice "conformada" (y la leyenda lo explica): solo se marca el tipo 2
    pastillas = ([("conformada", tema["ok"])] if conformada and not compacta else []) + (
        [("tipo 2", tema["ambar"])] if scd else [])
    ancho_pastillas = sum(ancho(p, 8.4, SANS, "bold") + 17 for p, _ in pastillas)
    aparte = bool(pastillas) and ancho(nombre, 12.2, MONO, "bold") + ancho_pastillas + 8 > w - 2 * pad
    h = pad + 17 + (18 if aparte else 0) + 14 * len(grano) + 15 + 12 * len(lineas_attr) + pad - 2
    x0, y0 = cx - w / 2, cy - h / 2
    tarjeta = caja(ax, x0, y0, w, h, fc=tema["tarjeta"], ec=mezcla(franja, tema["linea"], 0.35), lw=1.0, r=9, z=4)
    tira = Rectangle((x0, y0), 5, h, fc=franja, ec="none", zorder=4.2)
    ax.add_patch(tira)
    tira.set_clip_path(tarjeta)
    y = y0 + h - pad - 6
    txt(ax, x0 + pad, y, nombre, 12.2, tema["texto"], MONO, "bold", z=7)
    if aparte:  # no entran al lado del nombre: van en su propia fila
        y -= 18
        xl = x0 + pad
        for p, col in pastillas:
            xl += pastilla(ax, xl, y, p, col, tema) + 5
    else:
        xr = x0 + w - pad + 2
        for p, col in reversed(pastillas):
            xr -= pastilla(ax, xr, y, p, col, tema, ha="right") + 5
    y -= 17
    for linea in grano:
        txt(ax, x0 + pad, y, linea, 9.8, tema["texto"], style="italic", z=7)
        y -= 14
    uso = f" · {usos} hechos" if usos > 1 else ""
    txt(ax, x0 + pad, y - 1, f"{fmt(d['filas'])} filas · {len(d['columnas'])} columnas{uso}", 9.0,
        tema["tenue"], z=7)
    y -= 15
    for linea in lineas_attr:
        txt(ax, x0 + pad, y - 1, linea, 8.3, mezcla(tema["tenue"], tema["tarjeta"], 0.9), MONO, z=7)
        y -= 12
    return cx, cy, w, h


def tarjeta_hecho(ax, cx, cy, w, nombre, t, tema, tono):
    """Hecho al centro de su estrella: cabecera de color, grano, claves y medidas con su aditividad."""
    pad = 16
    hh = 40
    filas_info = [("Grano", t["grano"]), ("Tipo", t["tipo"]),
                  ("Filas", fmt(t["filas"]) + (f" · partición por {', '.join(t['particiones'])}"
                                               if t["particiones"] else "")),
                  ("Clave", ", ".join(t["pk"]))]
    if t["degeneradas"]:
        filas_info.append(("Degeneradas", ", ".join(t["degeneradas"])))
    col_val = pad + 84
    info = [(etq, partir(val, w - col_val - pad, 10.4, MONO if etq in ("Clave", "Degeneradas") else SANS))
            for etq, val in filas_info]
    medidas = []
    for m, txt_ad in t["medidas"].items():
        clase, detalle = aditividad(txt_ad)
        medidas.append((m, clase, partir(detalle, w - 2 * pad - 14, 8.8, SANS, style="italic") if detalle else []))
    h = (hh + 14 + 18 + sum(15 * len(v) + 4 for _, v in info) + 14 + 22
         + sum(20 + 12.5 * len(det) for _, _, det in medidas) + pad - 4)
    x0, y0 = cx - w / 2, cy - h / 2
    # sombra suave y tarjeta
    caja(ax, x0 + 3, y0 - 5, w, h, fc=mezcla(tono, tema["fondo"], 0.10), ec="none", r=14, z=3.6)
    tarjeta = caja(ax, x0, y0, w, h, fc=tema["tarjeta"], ec=tono, lw=1.6, r=14, z=4)
    banda = Rectangle((x0, y0 + h - hh), w, hh, fc=tono, ec="none", zorder=4.1)
    ax.add_patch(banda)
    banda.set_clip_path(tarjeta)
    caja(ax, x0, y0, w, h, fc="none", ec=tono, lw=1.6, r=14, z=4.3)
    txt(ax, x0 + pad, y0 + h - hh / 2, nombre, 14.5, tema["fondo"] if tema["sufijo"] else "#ffffff",
        MONO, "bold", z=7)
    txt(ax, x0 + w - pad, y0 + h - hh / 2, "HECHO", 8.6, tema["fondo"] if tema["sufijo"] else "#ffffff",
        SANS, "bold", ha="right", z=7, alpha=0.85)
    y = y0 + h - hh - 14 - 4
    txt(ax, x0 + pad, y, PROCESO[nombre], 13, tema["texto"], SANS, "bold", z=7)
    y -= 22
    for etq, lineas in info:
        txt(ax, x0 + pad, y, etq, 9.2, tema["tenue"], SANS, "bold", z=7)
        for linea in lineas:
            txt(ax, x0 + col_val, y, linea, 10.4, tema["texto"],
                MONO if etq in ("Clave", "Degeneradas") else SANS, z=7)
            y -= 15
        y -= 4
    y += 2
    ax.plot([x0 + pad, x0 + w - pad], [y, y], color=tema["linea"], lw=1, zorder=6)
    y -= 15
    txt(ax, x0 + pad, y, f"MEDIDAS ({len(medidas)})", 9.2, tema["tenue"], SANS, "bold", z=7)
    y -= 21
    for m, clase, det in medidas:
        etq, col = ADITIVIDAD[clase]
        txt(ax, x0 + pad, y, m, 11.2, tema["texto"], MONO, z=7)
        pastilla(ax, x0 + w - pad, y, etq, tema[col], tema, ha="right")
        y -= 13
        for linea in det:
            txt(ax, x0 + pad + 10, y, linea, 8.8, tema["tenue"], style="italic", z=7)
            y -= 12.5
        y -= 7
    return cx, cy, w, h


# ---------------------------------------------------------------- linaje

def linaje(tabla_oro, cat):
    """Tablas de bronce, plata y oro de las que sale una tabla del oro (recorre 'desde')."""
    capas = {"bronce": set(), "plata": set(), "oro": set(), "otras": set()}
    pila, vistos = ["oro." + tabla_oro], set()
    while pila:
        k = pila.pop()
        if k in vistos:
            continue
        vistos.add(k)
        if k in cat:
            capas[cat[k]["capa"]].add(k.split(".", 1)[1])
            pila.extend(cat[k].get("desde") or [])
        else:
            capas["otras"].add(k)
    return capas


def banda_linaje(ax, x0, y0, w, h, tabla, cat, tema):
    capas = linaje(tabla, cat)
    gap = 54
    bw = (w - 2 * gap) / 3
    bloques = [("bronce", "BRONCE", "copia sin transformar, con linaje"),
               ("plata", "PLATA", "limpia, tipada, reglas de calidad"),
               ("oro", "ORO", "modelo estrella")]
    for i, (clave, titulo, sub) in enumerate(bloques):
        bx = x0 + i * (bw + gap)
        col = tema[clave]
        caja(ax, bx, y0, bw, h, fc=tema["tarjeta"], ec=mezcla(col, tema["linea"], 0.45), lw=1.0, r=10, z=4)
        ax.add_patch(Circle((bx + 20, y0 + h - 19), 5.5, fc=col, ec="none", zorder=6))
        txt(ax, bx + 33, y0 + h - 19, titulo, 10.4, col, SANS, "bold", z=7)
        txt(ax, bx + 33 + ancho(titulo, 10.4, SANS, "bold") + 9, y0 + h - 19, sub, 9.2, tema["tenue"], z=7)
        items = sorted(capas[clave], key=lambda n: (n != tabla, -(cat.get(f"{clave}.{n}", {}).get("filas") or 0)))
        cabe = int((h - 44) // 16)
        mostrar = items if len(items) <= cabe else items[:cabe - 1]
        y = y0 + h - 42
        for n in mostrar:
            filas = cat.get(f"{clave}.{n}", {}).get("filas")
            negrita = "bold" if n == tabla else "normal"
            txt(ax, bx + 20, y, n, 9.4, tema["texto"], MONO, negrita, z=7)
            if filas is not None:
                txt(ax, bx + bw - 16, y, fmt(filas), 9.0, tema["tenue"], MONO, ha="right", z=7)
            y -= 16
        if len(mostrar) < len(items):
            txt(ax, bx + 20, y, f"y {len(items) - len(mostrar)} más", 9.0, tema["tenue"], style="italic", z=7)
        if i < 2:
            ax.annotate("", xy=(bx + bw + gap - 10, y0 + h / 2), xytext=(bx + bw + 10, y0 + h / 2),
                        arrowprops=dict(arrowstyle="-|>", color=tema["tenue"], lw=1.4, mutation_scale=15),
                        zorder=6)
    if capas["otras"]:
        txt(ax, x0 + w, y0 - 14, "Otras fuentes: " + ", ".join(sorted(capas["otras"])), 8.6, tema["tenue"],
            ha="right", z=7)


# ---------------------------------------------------------------- figuras

def posiciones(n, rx, ry, alto_centro):
    """Desplazamientos (dx, dy) de n dimensiones alrededor del hecho. Con pocas, a los lados;
    con cinco o más, repartidas a la misma distancia por el perímetro de un rectángulo
    (así las de las esquinas no quedan pegadas a la tarjeta del hecho, como en una elipse)."""
    lado = min(150, alto_centro / 2 - 20)
    if n == 1:
        return [(rx, 0)]
    if n == 2:
        return [(-rx, 0), (rx, 0)]
    if n == 3:
        return [(-rx, lado), (-rx, -lado), (rx, 0)]
    if n == 4:
        return [(-rx, lado), (-rx, -lado), (rx, lado), (rx, -lado)]
    tramos = [(rx, (1, 0)), (2 * ry, (0, -1)), (2 * rx, (-1, 0)), (2 * ry, (0, 1)), (rx, (1, 0))]
    perimetro = 4 * (rx + ry)
    salida = []
    for i in range(n):
        s, x, y = i * perimetro / n, 0.0, ry   # empieza arriba al centro y gira en el sentido del reloj
        for largo, (ux, uy) in tramos:
            paso = min(s, largo)
            x, y, s = x + ux * paso, y + uy * paso, s - paso
            if s <= 0:
                break
        salida.append((x, y))
    return salida


def usos_por_dimension(modelo):
    usos = {}
    for t in modelo.values():
        for dim in set(t.get("fk", {}).values()):
            usos[dim] = usos.get(dim, 0) + 1
    return usos


def figura_estrella(nombre, modelo, cat, tema, tonos, dpi, fecha):
    W, H = 1500, 1040
    fig, ax = lienzo(W, H, tema, dpi)
    t = modelo[nombre]
    tono = tonos[nombre]
    usos = usos_por_dimension(modelo)
    cabecera(ax, W, H, tema, "ARUBA DATA EXPLORER · CAPA ORO DEL LAGO · MODELO ESTRELLA",
             PROCESO[nombre],
             f"{nombre} · {t['tipo']} · grano: {t['grano']} · {cuenta(t['filas'], 'fila', 'filas')} · "
             f"{cuenta(len(t['fk']), 'dimensión', 'dimensiones')} · "
             f"{cuenta(len(t['medidas']), 'medida', 'medidas')}")
    leyenda_medidas(ax, W - 44, H - 40, tema)
    leyenda_notacion(ax, W - 44, H - 72, tema)

    zona_baja, zona_alta = 205, H - 128
    cx, cy = W / 2, (zona_baja + zona_alta) / 2
    centro = tarjeta_hecho(ax, cx, cy, 372, nombre, t, tema, tono)
    fks = list(t["fk"].items())
    rx, ry = 505, (zona_alta - zona_baja) / 2 - 58
    for (fk, dim), (ox, oy) in zip(fks, posiciones(len(fks), rx, ry, centro[3])):
        dx, dy = cx + ox, cy + oy
        d = modelo[dim]
        caja_dim = tarjeta_dimension(ax, dx, dy, 248, dim, d, usos.get(dim, 0), tema)
        rol = fk != d["pk"][0]
        etq = f"{fk} · rol" if rol else fk
        enlace(ax, centro, caja_dim, tono, tema, lw=1.6, etiqueta=etq,
               etq_color=tema["ambar"] if rol else tema["tenue"], ls=(0, (5, 3)) if rol else "-")
    banda_linaje(ax, 44, 46, W - 88, 132, nombre, cat, tema)
    pie(ax, W, tema, fecha)
    return fig


POS_HECHOS = {"hecho_eventos": (700, 795), "hecho_respuestas": (1000, 795), "hecho_turismo_mensual": (1222, 600),
              "hecho_vuelos": (1222, 462), "hecho_escalas_cruceros": (1000, 322), "hecho_mar_horario": (700, 322),
              "hecho_clima_real_horario": (478, 462), "hecho_lecturas_horarias": (478, 655),
              "hecho_eventos_estado": (1490, 770)}
POS_DIMS = {"dim_zona": (545, 990), "dim_tipo_evento": (750, 990), "dim_severidad": (955, 990),
            "dim_servicio": (1160, 990), "dim_via": (345, 900), "dim_base": (1355, 900),
            "dim_estacion": (200, 690), "dim_aerolinea": (1490, 560), "dim_aeropuerto": (1490, 395),
            "dim_buque": (912, 140), "dim_muelle": (1128, 140), "dim_punto_mar": (690, 140)}
CALENDARIO = ("dim_fecha", "dim_mes", "dim_hora")


def tarjeta_hecho_compacta(ax, cx, cy, w, nombre, t, tema, tono):
    pad, hh = 12, 26
    grano = partir("grano: " + t["grano"], w - 2 * pad, 9.2, SANS, max_lineas=2)
    tipo = ("transaccional" if "transaccional" in t["tipo"] else "historia de estados" if "estados" in t["tipo"]
            else "instantánea periódica")
    h = hh + 10 + 15 + 13 * len(grano) + 14 + pad - 2
    x0, y0 = cx - w / 2, cy - h / 2
    caja(ax, x0 + 2, y0 - 4, w, h, fc=mezcla(tono, tema["fondo"], 0.12), ec="none", r=11, z=3.6)
    tarjeta = caja(ax, x0, y0, w, h, fc=tema["tarjeta"], ec=tono, lw=1.5, r=11, z=4)
    banda = Rectangle((x0, y0 + h - hh), w, hh, fc=tono, ec="none", zorder=4.1)
    ax.add_patch(banda)
    banda.set_clip_path(tarjeta)
    caja(ax, x0, y0, w, h, fc="none", ec=tono, lw=1.5, r=11, z=4.3)
    claro = tema["fondo"] if tema["sufijo"] else "#ffffff"
    txt(ax, x0 + pad, y0 + h - hh / 2, nombre, 11.4, claro, MONO, "bold", z=7)
    y = y0 + h - hh - 10 - 4
    txt(ax, x0 + pad, y, PROCESO[nombre], 10.6, tema["texto"], SANS, "bold", z=7)
    y -= 15
    for linea in grano:
        txt(ax, x0 + pad, y, linea, 9.2, tema["texto"], z=7)
        y -= 13
    txt(ax, x0 + pad, y - 1, f"{cuenta(t['filas'], 'fila', 'filas')} · {tipo} · "
                             f"{cuenta(len(t['medidas']), 'medida', 'medidas')}", 8.8, tema["tenue"], z=7)
    return cx, cy, w, h


def tarjeta_calendario(ax, cx, cy, modelo, tema):
    """Las tres dimensiones de tiempo, juntas en el centro de la constelación."""
    w, pad = 270, 14
    filas = [(n, modelo[n]) for n in CALENDARIO]
    h = 30 + len(filas) * 40 + pad
    x0, y0 = cx - w / 2, cy - h / 2
    tarjeta = caja(ax, x0, y0, w, h, fc=tema["tarjeta"], ec=tema["ok"], lw=1.6, r=12, z=4)
    tira = Rectangle((x0, y0), 5, h, fc=tema["ok"], ec="none", zorder=4.2)
    ax.add_patch(tira)
    tira.set_clip_path(tarjeta)
    txt(ax, x0 + pad + 2, y0 + h - 17, "EJE DEL TIEMPO", 9.2, tema["ok"], SANS, "bold", z=7)
    txt(ax, x0 + w - pad, y0 + h - 17, "conformadas", 8.8, tema["tenue"], ha="right", style="italic", z=7)
    y = y0 + h - 30 - 13
    for n, d in filas:
        ax.plot([x0 + pad, x0 + w - pad], [y + 13, y + 13], color=tema["linea"], lw=0.8, zorder=6)
        txt(ax, x0 + pad + 2, y - 2, n, 11.6, tema["texto"], MONO, "bold", z=7)
        txt(ax, x0 + w - pad, y - 2, f"{fmt(d['filas'])} filas", 8.8, tema["tenue"], MONO, ha="right", z=7)
        grano = "resumen de dim_fecha" if n == "dim_mes" else d["grano"]
        txt(ax, x0 + pad + 2, y - 17, grano, 9.0, tema["tenue"], style="italic", z=7)
        y -= 40
    return cx, cy, w, h


def figura_constelacion(modelo, cat, tema, tonos, dpi, fecha):
    W, H = 1700, 1150
    fig, ax = lienzo(W, H, tema, dpi)
    hechos = [n for n in modelo if n.startswith("hecho_")]
    dims = [n for n in modelo if n.startswith("dim_")]
    usos = usos_por_dimension(modelo)
    conformadas = [d for d in dims if "conformada" in modelo[d]["tipo"]]
    cabecera(ax, W, H, tema, "ARUBA DATA EXPLORER · CAPA ORO DEL LAGO",
             "Constelación de hechos",
             f"{len(hechos)} procesos de negocio y {len(dims)} dimensiones; las {len(conformadas)} conformadas "
             f"permiten cruzar procesos (drill-across) con las mismas claves y etiquetas")
    leyenda_notacion(ax, W - 44, H - 40, tema)

    hub = tarjeta_calendario(ax, 850, 560, modelo, tema)
    cajas = {}
    for n in hechos:
        x, y = POS_HECHOS[n]
        cajas[n] = tarjeta_hecho_compacta(ax, x, y, 236, n, modelo[n], tema, tonos[n])
    for n, (x, y) in POS_DIMS.items():
        cajas[n] = tarjeta_dimension(ax, x, y, 188, n, modelo[n], usos.get(n, 0), tema, compacta=True)
    for n in hechos:
        t, tono = modelo[n], tonos[n]
        tiempo = [fk for fk, d in t["fk"].items() if d in CALENDARIO]
        if tiempo:
            rol = [fk for fk in tiempo if fk not in ("fecha_sk", "hora_sk", "mes_sk")]
            enlace(ax, cajas[n], hub, tono, tema, lw=1.5, alpha=0.75, etiqueta=" · ".join(tiempo),
                   etq_color=tema["ambar"] if rol else tema["tenue"], etq_size=8.0)
        for fk, d in t["fk"].items():
            if d in CALENDARIO:
                continue
            rol = fk != modelo[d]["pk"][0]
            # el rol se rotula con su clave: servicio_principal_sk -> "rol: servicio principal"
            enlace(ax, cajas[n], cajas[d], tono, tema, lw=1.5, alpha=0.85,
                   etiqueta="rol: " + fk.removesuffix("_sk").replace("_", " ") if rol else None,
                   etq_color=tema["ambar"],
                   ls=(0, (5, 3)) if rol else "-", etq_t=0.62, etq_size=8.0)

    # leyenda y resumen del lago
    caja(ax, 44, 40, 470, 262, fc=tema["tarjeta"], ec=tema["linea"], lw=1, r=12, z=4)
    txt(ax, 64, 280, "CÓMO SE LEE", 9.2, tema["acento"], SANS, "bold", z=7)
    notas = [
        "Cada color es un proceso de negocio (una tabla de hechos).",
        "Las líneas van del hecho a la dimensión: muchas filas del hecho",
        "apuntan a una fila de la dimensión (clave sustituta _sk).",
        "Franja verde: dimensión conformada (la usan dos o más hechos).",
        "Franja gris: dimensión propia de un solo proceso.",
        "Línea punteada ámbar: rol (la misma dimensión con otro papel).",
        "Todos los hechos salvo el turismo se cuelgan de fecha y hora;",
        "el turismo, de dim_mes, que resume a dim_fecha con sus etiquetas.",
        "Miembros especiales: -1 desconocido o no aplica, -2 vía inexistente.",
    ]
    y = 256
    for linea in notas:
        txt(ax, 64, y, linea, 9.6, tema["texto"], z=7)
        y -= 23
    capas = {}
    for k, v in cat.items():
        c = capas.setdefault(v["capa"], [0, 0])
        c[0] += 1
        c[1] += v.get("filas") or 0
    xl = 1252
    caja(ax, xl, 40, W - 44 - xl, 262, fc=tema["tarjeta"], ec=tema["linea"], lw=1, r=12, z=4)
    txt(ax, xl + 20, 280, "EL LAGO POR CAPAS", 9.2, tema["acento"], SANS, "bold", z=7)
    y = 244
    for capa, titulo, desc in (("bronce", "Bronce", "copia sin transformar"), ("plata", "Plata", "limpia y con calidad"),
                               ("oro", "Oro", "modelo estrella")):
        n_tab, n_fil = capas.get(capa, [0, 0])
        ax.add_patch(Circle((xl + 32, y), 6, fc=tema[capa], ec="none", zorder=6))
        txt(ax, xl + 48, y + 1, titulo, 12, tema[capa], SANS, "bold", z=7)
        txt(ax, xl + 48 + ancho(titulo, 12, SANS, "bold") + 8, y + 1, desc, 9.6, tema["tenue"], z=7)
        txt(ax, W - 64, y + 1, f"{n_tab} tablas", 10.4, tema["texto"], MONO, ha="right", z=7)
        txt(ax, xl + 48, y - 19, f"{fmt(n_fil)} filas", 9.4, tema["tenue"], MONO, z=7)
        if capa != "oro":
            ax.annotate("", xy=(xl + 32, y - 44), xytext=(xl + 32, y - 12),
                        arrowprops=dict(arrowstyle="-|>", color=tema["tenue"], lw=1.2, mutation_scale=12), zorder=6)
        y -= 66
    txt(ax, xl + 20, 60, f"Oro: {len(hechos)} hechos y {len(dims)} dimensiones", 9.6, tema["texto"], SANS, "bold",
        z=7)
    pie(ax, W, tema, fecha)
    return fig


def figura_matriz_bus(modelo, tema, tonos, dpi, fecha):
    hechos = [n for n in modelo if n.startswith("hecho_")]
    dims = [n for n in modelo if n.startswith("dim_")]
    usos = usos_por_dimension(modelo)
    conformadas = [d for d in dims if "conformada" in modelo[d]["tipo"]]
    orden = sorted(conformadas, key=lambda d: -usos.get(d, 0)) + sorted(
        [d for d in dims if d not in conformadas], key=lambda d: (-usos.get(d, 0), d))
    W = 1500
    fila_h, col_w = 56, 58
    x_grid = 500
    alto_cab = 150
    H = 130 + alto_cab + fila_h * len(hechos) + 70
    fig, ax = lienzo(W, H, tema, dpi)
    cabecera(ax, W, H, tema, "ARUBA DATA EXPLORER · CAPA ORO DEL LAGO",
             "Matriz bus del modelo estrella",
             "Filas: procesos de negocio (hechos) con su grano. Columnas: dimensiones. "
             "Un punto donde el hecho usa la dimensión.")
    y_top = H - 130 - alto_cab
    y_bot = y_top - fila_h * len(hechos)
    n_conf = len(conformadas)
    # banda de las conformadas
    caja(ax, x_grid, y_bot - 30, n_conf * col_w, y_top - y_bot + alto_cab - 6,
         fc=mezcla(tema["ok"], tema["fondo"], 0.08), ec=mezcla(tema["ok"], tema["fondo"], 0.35), lw=0.8, r=10, z=1)
    txt(ax, x_grid + 12, y_top + alto_cab - 22, "DIMENSIONES CONFORMADAS", 9.0, tema["ok"], SANS, "bold", z=7)
    txt(ax, x_grid + n_conf * col_w + 12, y_top + alto_cab - 22, "DIMENSIONES PROPIAS", 9.0, tema["tenue"],
        SANS, "bold", z=7)
    for j, d in enumerate(orden):
        x = x_grid + j * col_w + col_w / 2
        txt(ax, x - 4, y_top + 10, d, 10.4, tema["texto"], MONO, "bold" if d in conformadas else "normal",
            ha="left", va="bottom", rotation=48, rotation_mode="anchor", z=7)
        txt(ax, x, y_bot - 16, str(usos.get(d, 0)), 10, tema["ok"] if d in conformadas else tema["tenue"], MONO,
            "bold", ha="center", z=7)
        ax.plot([x, x], [y_bot + 6, y_top - 6], color=tema["linea"], lw=0.6, zorder=2, alpha=0.7)
    txt(ax, x_grid - 14, y_bot - 16, "hechos que la usan", 9.2, tema["tenue"], ha="right", style="italic", z=7)
    for i, n in enumerate(hechos):
        t, tono = modelo[n], tonos[n]
        yc = y_top - i * fila_h - fila_h / 2
        if i % 2 == 0:
            caja(ax, 36, yc - fila_h / 2 + 2, W - 72, fila_h - 4,
                 fc=mezcla(tema["texto"], tema["fondo"], 0.035), ec="none", r=8, z=1.5)
        ax.add_patch(Circle((56, yc), 6, fc=tono, ec="none", zorder=6))
        txt(ax, 72, yc + 9, PROCESO[n], 11.4, tema["texto"], SANS, "bold", z=7)
        txt(ax, 72, yc - 10, f"{n} · {t['grano']}", 9.0, tema["tenue"], z=7)
        usadas = {d: fk for fk, d in t["fk"].items()}
        for j, d in enumerate(orden):
            if d not in usadas:
                continue
            x = x_grid + j * col_w + col_w / 2
            rol = usadas[d] != modelo[d]["pk"][0]
            if rol:
                ax.add_patch(Circle((x, yc + 3), 9.5, fc=tema["fondo"], ec=tono, lw=2.2, zorder=6))
                txt(ax, x, yc - 15, "rol", 8.0, tema["ambar"], SANS, "bold", ha="center", z=7)
            else:
                ax.add_patch(Circle((x, yc), 10, fc=tono, ec="none", zorder=6))
        txt(ax, x_grid + len(orden) * col_w + 44, yc, f"{len(t['fk'])}", 11, tema["texto"], MONO, "bold",
            ha="center", z=7)
    txt(ax, x_grid + len(orden) * col_w + 44, y_top + 14, "dimensiones", 9.2, tema["tenue"], ha="center", z=7)
    pie(ax, W, tema, fecha)
    return fig


# ---------------------------------------------------------------- principal

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--tema", choices=["claro", "oscuro", "ambos"], default="ambos")
    ap.add_argument("--dpi", type=int, default=110)
    args = ap.parse_args()

    modelo = json.loads(MODELO.read_text(encoding="utf-8"))["tablas"]
    cat = json.loads(CATALOGO.read_text(encoding="utf-8"))["tablas"]
    fechas = [v.get("actualizado_utc") for v in cat.values() if v.get("capa") == "oro" and v.get("actualizado_utc")]
    fecha = datetime.strptime(max(fechas)[:10], "%Y-%m-%d").strftime("%d/%m/%Y") if fechas else "s/f"
    SALIDA.mkdir(parents=True, exist_ok=True)
    temas = ["claro", "oscuro"] if args.tema == "ambos" else [args.tema]
    hechos = [n for n in modelo if n.startswith("hecho_")]
    escritos = []
    for clave in temas:
        tema, tonos = TEMAS[clave], TONOS[clave]
        trabajos = [(f"modelo_estrella_{nombre_corto(n)}", lambda n=n: figura_estrella(n, modelo, cat, tema, tonos,
                                                                                        args.dpi, fecha))
                    for n in hechos]
        trabajos.append(("modelo_constelacion", lambda: figura_constelacion(modelo, cat, tema, tonos, args.dpi,
                                                                            fecha)))
        trabajos.append(("modelo_matriz_bus", lambda: figura_matriz_bus(modelo, tema, tonos, args.dpi, fecha)))
        for base, dibujar in trabajos:
            fig = dibujar()
            ruta = SALIDA / f"{base}{tema['sufijo']}.png"
            buf = io.BytesIO()  # se escribe aparte y con reintentos: OneDrive bloquea a veces el archivo mientras lo sube
            fig.savefig(buf, format="png", dpi=args.dpi, facecolor=fig.get_facecolor())
            for intento in range(20):
                try:
                    ruta.write_bytes(buf.getvalue())
                    break
                except OSError:
                    time.sleep(0.5 * (intento + 1))
            else:
                raise OSError(f"no se pudo escribir {ruta}")
            plt.close(fig)
            escritos.append(ruta)
    for ruta in escritos:
        print(f"{ruta.relative_to(RAIZ).as_posix()}  ({ruta.stat().st_size // 1024} KB)")
    print(f"{len(escritos)} figuras · fuentes: {SANS}, {MONO}, {TITULO}")


if __name__ == "__main__":
    main()
