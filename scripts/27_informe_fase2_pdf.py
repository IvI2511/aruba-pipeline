"""Documento técnico de la Fase 2: figuras, anexos generados y PDF (informe/Fase2_Pipeline.pdf).

- Figura de la arquitectura (informe/fig_fase2/arquitectura.png) y de la cuarentena por motivo, con matplotlib.
- Anexos generados desde el código, para que no se desactualicen: trazabilidad (pipeline/reglas.py), diccionario
  de las tablas finales (lago/_modelo.json) y resultados de la última ejecución (lago/_control).
- Markdown -> HTML -> PDF con Chrome o Edge en modo headless (igual que el informe de la Fase 1).
Uso:  python scripts/27_informe_fase2_pdf.py   (después de una ejecución del pipeline)
"""
import json
import shutil
import subprocess
import sys
from pathlib import Path

import markdown
import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8")
RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from pipeline import calidad, reglas as R  # noqa: E402

INF = RAIZ / "informe"
FIG = INF / "fig_fase2"
FIG.mkdir(exist_ok=True)
AZUL, VERDE, GRIS, NARANJA = "#0b6fb3", "#1d8a5a", "#5b6b7a", "#c46a12"


def caja(ax, x, y, w, h, titulo, texto, color):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.012,rounding_size=0.02", fc=color + "18", ec=color, lw=1.4))
    ax.text(x + w / 2, y + h - 0.035, titulo, ha="center", va="top", fontsize=9.5, weight="bold", color=color)
    ax.text(x + w / 2, y + h - 0.085, texto, ha="center", va="top", fontsize=7.2, color="#1b2733", linespacing=1.35)


def flecha(ax, a, b, color=GRIS):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=11, lw=1.2, color=color))


def arquitectura():
    fig, ax = plt.subplots(figsize=(11.5, 5.2), dpi=170)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    caja(ax, 0.00, 0.55, 0.15, 0.40, "API del cliente", "VPN de la UEM\n/stations, /pois, /roads\n/events (+ /{id})\n/stations/{id}/readings\nventanas + marca de agua\nreintentos, raw JSON", AZUL)
    caja(ax, 0.00, 0.06, 0.15, 0.40, "Fuentes públicas", "Open-Meteo (clima, mar)\nOpenStreetMap\nOpenSky (vuelos)\nAruba Ports (cruceros)\nATA (turismo)\ncosta y relieve", AZUL)
    caja(ax, 0.20, 0.06, 0.13, 0.89, "Aterrizaje", "data/api/*.parquet\n(acumulado por clave)\n\ndata/raw/api/\nrespuesta original\n+ metadatos\n\ndata/externos/\n\neventos_observaciones\n(ciclo de vida)", GRIS)
    caja(ax, 0.38, 0.06, 0.13, 0.89, "Bronce", "copia sin cambios\n+ linaje\n(_origen, _fila,\n_ingesta_utc)\n\nuna partición\npor carga\n(historia para\nSCD2 y estados)", NARANJA)
    caja(ax, 0.56, 0.06, 0.15, 0.89, "Plata", "tipado, UTC +\nhora de Aruba\nduplicados fuera\nrangos y coordenadas\n\nCUARENTENA\n(regla + motivo)\nbanderas R01...R26\n\nestados de\nlos eventos", VERDE)
    caja(ax, 0.76, 0.06, 0.13, 0.89, "Oro", "modelo estrella\n9 hechos\n15 dimensiones\nclaves sustitutas\nSCD2 estaciones\n\nintegridad y\nconciliación\ncon plata", "#7a3db8")
    caja(ax, 0.92, 0.55, 0.08, 0.40, "MySQL", "aruba_oro\nPK y FK\n+ ctl_*", AZUL)
    caja(ax, 0.92, 0.06, 0.08, 0.40, "Power BI", "consumo\n(fase 3)\n\nweb 3D\n(oro.js)", GRIS)
    for y in (0.75, 0.26):
        flecha(ax, (0.155, y), (0.195, y))
    for x0, x1 in [(0.335, 0.375), (0.515, 0.555), (0.715, 0.755)]:
        flecha(ax, (x0, 0.5), (x1, 0.5))
    flecha(ax, (0.895, 0.7), (0.915, 0.75))
    flecha(ax, (0.96, 0.545), (0.96, 0.465))
    ax.text(0.5, 0.005, "Orquestación: python -m pipeline completo | incremental  ·  calidad automática e informe en cada carga  ·  "
            "registro de ejecuciones y log", ha="center", fontsize=8, color=GRIS, style="italic")
    fig.savefig(FIG / "arquitectura.png", bbox_inches="tight")
    plt.close(fig)


def cuarentena():
    q = pd.read_parquet(RAIZ / "lago" / "plata" / "cuarentena", columns=["tabla", "regla_id"])
    if q.empty:
        return
    c = q.groupby(["tabla", "regla_id"]).size().sort_values()
    fig, ax = plt.subplots(figsize=(7, 0.5 + 0.38 * len(c)), dpi=170)
    ax.barh([f"{t} · {r}" for t, r in c.index], c.values, color=NARANJA)
    for i, v in enumerate(c.values):
        ax.text(v, i, f" {v:,}".replace(",", "."), va="center", fontsize=8)
    ax.set_xlabel("filas en cuarentena")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(FIG / "cuarentena.png")
    plt.close(fig)


def anexos() -> str:
    modelo = json.loads((RAIZ / "lago" / "_modelo.json").read_text(encoding="utf-8"))["tablas"]
    L = ["", "## Anexo A. Trazabilidad: problema de la Fase 1, regla y dónde se aplica", "",
         "| # | Problema (Fase 1) | Filas F1 | Reglas | Acción | Dónde |", "|---:|---|---:|---|---|---|"]
    for f in R.tabla_trazabilidad():
        L.append(f"| {f['problema']} | {f['dataset']}: {f['descripcion']} | {calidad._fmt(f['filas_fase1']) if f['filas_fase1'] else '-'} | "
                 f"{', '.join(f['reglas'])} | {', '.join(f['acciones'])} | {'<br>'.join(f['donde'])} |")
    L += ["", "| Regla | Tabla | Acción | Qué hace |", "|---|---|---|---|"]
    L += [f"| {k} | {v[1]} | {v[2]} | {v[3]} |" for k, v in R.REGLAS.items()]
    L += ["", "## Anexo B. Diccionario de las tablas finales (capa oro y MySQL)", "",
          "Tipos en Spark; en MySQL: int → INT, bigint → BIGINT, double → DOUBLE, boolean → BOOLEAN, date → DATE, "
          "timestamp → DATETIME, string → VARCHAR(255) (DDL completo en `sql/oro_modelo_estrella.sql`).", ""]
    for t, m in modelo.items():
        fk = m.get("fk", {})
        L += [f"### {t}", "", f"*{m['tipo']}* · grano: **{m['grano']}** · {calidad._fmt(m['filas'])} filas · "
              f"clave: `{', '.join(m['pk'])}`", "", "| Columna | Tipo | Papel |", "|---|---|---|"]
        for c, ty in m["columnas"]:
            papel = ("clave" if c in m["pk"] else "") + (f" → {fk[c]}" if c in fk else "")
            if c in m.get("medidas", {}):
                papel = f"medida ({m['medidas'][c]})"
            L.append(f"| {c} | {ty} | {papel.strip()} |")
        L.append("")
    return "\n".join(L)


def main():
    arquitectura()
    cuarentena()
    md = (INF / "Fase2_Pipeline.md").read_text(encoding="utf-8")
    res = INF / "calidad" / "Informe_calidad.md"
    if res.exists():  # anexo C: el informe de calidad de la última ejecución, tal cual
        cal = res.read_text(encoding="utf-8").split("\n", 1)[1]
        md += "\n\n## Anexo C. Informe de calidad de la última ejecución\n" + cal.replace("\n## ", "\n### ")
    md += "\n" + anexos()
    cuerpo = markdown.markdown(md, extensions=["tables", "fenced_code"])
    css = (RAIZ / "scripts" / "13_informe_pdf.py").read_text(encoding="utf-8").split('css = """', 1)[1].split('"""', 1)[0]
    css += "pre { background: #f1f4f7; padding: 6pt; font-size: 8pt; white-space: pre-wrap; } h2 { page-break-before: auto; }"
    html = f"<!doctype html><html lang='es'><head><meta charset='utf-8'><title>Fase 2 · Pipeline de carga · Aruba</title><style>{css}</style></head><body>{cuerpo}</body></html>"
    f_html = INF / "Fase2_Pipeline.html"
    f_html.write_text(html, encoding="utf-8")
    nav = next((p for p in [r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe", shutil.which("chrome")] if p and Path(p).exists()), None)
    if not nav:
        sys.exit("No hay Chrome ni Edge: abrir informe/Fase2_Pipeline.html e imprimir a PDF.")
    f_pdf = INF / "Fase2_Pipeline.pdf"
    subprocess.run([nav, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", f"--print-to-pdf={f_pdf}", f_html.as_uri()],
                   check=True, capture_output=True, timeout=180)
    print(f"PDF: {f_pdf.relative_to(RAIZ)} ({f_pdf.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
