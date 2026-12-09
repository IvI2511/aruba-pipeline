"""Configuración del pipeline: rutas, parámetros y variables de entorno.

Nada sensible vive en el código: la URL de la API, la conexión a MySQL y las credenciales de las fuentes externas
salen de variables de entorno o del archivo `.env` de la carpeta del proyecto (excluido de git; plantilla en
`.env.ejemplo`). Una variable ya definida en el entorno manda sobre la del `.env`.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]


def cargar_env(archivo: Path = RAIZ / ".env") -> None:
    """Lee KEY=VALOR del .env (sin dependencias) y lo pone en os.environ si no estaba ya."""
    if not archivo.exists():
        return
    for linea in archivo.read_text(encoding="utf-8").splitlines():
        linea = linea.strip()
        if not linea or linea.startswith("#") or "=" not in linea:
            continue
        clave, valor = linea.split("=", 1)
        os.environ.setdefault(clave.strip(), valor.strip().strip('"').strip("'"))


cargar_env()


def _num(nombre: str, defecto: float) -> float:
    return float(os.environ.get(nombre, defecto))


# --- fuente principal: la API del cliente (VPN de la universidad) ---
API_HOST = os.environ.get("ARUBA_API", "http://10.151.50.171:8080").rstrip("/")
API_BASE = API_HOST + "/api/v1"
TIMEOUT_S = _num("PIPELINE_TIMEOUT_S", 60)          # tiempo de espera por petición
REINTENTOS = int(_num("PIPELINE_REINTENTOS", 5))     # reintentos ante errores de red, 429 y 5xx
ESPERA_BASE_S = _num("PIPELINE_ESPERA_BASE_S", 1)    # espera progresiva: base * 2^intento (+ azar), con tope
ESPERA_MAX_S = _num("PIPELINE_ESPERA_MAX_S", 60)
PAUSA_S = _num("PIPELINE_PAUSA_S", 0.3)              # pausa entre peticiones, para no saturar la API
LIMITE_FILAS = 10_000                                # máximo de `limit` que admiten los endpoints con fechas

# Ventanas de los endpoints con fechas (time-gated). En la Fase 1 se vio que no rechazan ventanas largas: devuelven
# como mucho `limit` filas, de la más reciente a la más antigua. Las ventanas se eligen para que cada una quepa en
# una sola petición (lecturas: 12 por hora y estación, 7 días = 2 016 filas; eventos: unos 30 al día, 90 días ≈
# 2 700), y si una ventana llega al límite se sigue hacia atrás dentro de ella (ver extraccion.bajar_ventana).
VENTANA_LECTURAS = timedelta(days=_num("PIPELINE_VENTANA_LECTURAS_DIAS", 7))
VENTANA_EVENTOS = timedelta(days=_num("PIPELINE_VENTANA_EVENTOS_DIAS", 90))
INICIO_EVENTOS = datetime(2019, 12, 31, tzinfo=timezone.utc)   # primer evento: 2020-01-01T00:00Z (Fase 1)
INICIO_LECTURAS_API = datetime(2019, 12, 31, 23, tzinfo=timezone.utc)  # primera lectura que sirve la API
DIAS_LECTURAS_COMPLETA = int(_num("PIPELINE_DIAS_LECTURAS", 365))      # carga completa: último año, como la Fase 1

# --- rutas ---
DATA_API = RAIZ / "data" / "api"          # zona de aterrizaje de la API (Parquet acumulado, lo lee bronce)
RAW_API = RAIZ / "data" / "raw" / "api"   # respuestas originales (JSON comprimido) con metadatos de ingesta
CONTROL = RAIZ / "lago" / "_control"      # registro de ejecuciones, marcas de agua, cuarentena exportada
LOGS = RAIZ / "logs"                       # log de texto de cada ejecución
INFORME_CALIDAD = RAIZ / "informe" / "calidad"


def ahora_utc() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)
