"""Fase 5, tarea 4: avisos de fallos a Discord o Slack.

Se usa como on_failure_callback en default_args del DAG:

    from pipeline_alerts import notify_failure
    default_args={"on_failure_callback": notify_failure, ...}

Airflow agrega la carpeta plugins/ al sys.path del scheduler, del dag-processor
y de las tareas, por eso el DAG puede importar este módulo sin instalarlo.

La URL del webhook es un secreto: llega por la variable de entorno ALERT_WEBHOOK_URL
(definida en .env y pasada por docker-compose.yml). Nunca va en el código ni en los logs.
"""

import json
import logging
import os
import urllib.request
from urllib.parse import urlparse

log = logging.getLogger(__name__)

# Discord rechaza mensajes de más de 2000 caracteres; recortamos el error para no pasarnos.
MAX_ERROR_CHARS = 800


def send_message(text: str) -> None:
    """Manda un texto al webhook. Nunca lanza excepciones: un aviso que falla
    no debe tapar el error original de la tarea."""
    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        log.warning("ALERT_WEBHOOK_URL está vacío: no se envía el aviso.")
        return

    # Discord espera {"content": ...}; Slack espera {"text": ...}.
    host = urlparse(url).hostname or ""
    key = "content" if "discord" in host else "text"
    body = json.dumps({key: text}).encode("utf-8")

    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            # Discord (vía Cloudflare) bloquea el User-Agent por defecto de Python con un 403.
            "User-Agent": "orders-pipeline-alerts/1.0",
        },
    )
    try:
        # timeout: si el webhook no responde, la tarea no se queda colgada esperando.
        with urllib.request.urlopen(request, timeout=10) as response:
            log.info("Aviso enviado al webhook (HTTP %s).", response.status)
    except Exception as exc:  # noqa: BLE001 - a propósito: el callback nunca debe romper
        # Solo el tipo y el mensaje del error; la URL no se escribe en el log.
        log.error("No se pudo enviar el aviso: %s: %s", type(exc).__name__, exc)


def notify_failure(context) -> None:
    """on_failure_callback: corre cuando una tarea falla en su ÚLTIMO intento
    (con retries=1, después del reintento, no en el primer fallo)."""
    ti = context["ti"]
    exception = context.get("exception")
    error = f"{type(exception).__name__}: {exception}" if exception else "sin detalle"
    if len(error) > MAX_ERROR_CHARS:
        error = error[:MAX_ERROR_CHARS] + "…"

    send_message(
        f"🔴 Falló {ti.dag_id} › {ti.task_id} (intento {ti.try_number})\n"
        f"run_id: {ti.run_id}\n"
        f"error: {error}"
    )
