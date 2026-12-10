"""Productor de pedidos falsos para el topic `orders`.

Genera pedidos con Faker y los publica como JSON en Kafka.
A propósito mete un poco de datos malos (montos inválidos y pedidos duplicados)
para que la capa silver y los tests de dbt tengan algo que limpiar.

Tiene dos modos:
  continuo   (por defecto) manda EVENTS_PER_SECOND pedidos por segundo sin parar.
  por lotes  con COUNT=N o --count N manda N pedidos sin pausa, espera hasta
             FLUSH_TIMEOUT segundos las confirmaciones de Kafka y termina.
             Sale con código 1 si algún mensaje no se confirmó.

Variables de entorno:
  KAFKA_BOOTSTRAP     broker de Kafka (por defecto kafka:9092)
  TOPIC               topic destino (por defecto orders)
  EVENTS_PER_SECOND   pedidos por segundo en modo continuo (por defecto 2)
  BAD_DATA_RATE       fracción de pedidos con datos malos (por defecto 0.03)
  COUNT               pedidos a mandar en modo por lotes (vacío = modo continuo)
  FLUSH_TIMEOUT       segundos de espera de confirmaciones al final del lote (por defecto 120)
  KAFKA_AUTH          none (Kafka local, por defecto) o iam (MSK con autenticación IAM)
  AWS_REGION          región de MSK cuando KAFKA_AUTH=iam (por defecto us-east-1)

En AWS lo corre lambda_handler.py, que reutiliza kafka_config() y run_batch().
"""

import argparse
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from faker import Faker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "orders")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "2"))
BAD_DATA_RATE = float(os.getenv("BAD_DATA_RATE", "0.03"))
FLUSH_TIMEOUT = float(os.getenv("FLUSH_TIMEOUT", "120"))
KAFKA_AUTH = os.getenv("KAFKA_AUTH", "none")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

# Catálogo fijo: más adelante será la dimensión dim_products en gold.
PRODUCTS = [
    {"product_id": "P001", "product": "Audífonos inalámbricos", "price": 899.0},
    {"product_id": "P002", "product": "Teclado mecánico", "price": 1499.0},
    {"product_id": "P003", "product": "Mouse ergonómico", "price": 549.0},
    {"product_id": "P004", "product": "Monitor 27 pulgadas", "price": 4999.0},
    {"product_id": "P005", "product": "Cable USB-C", "price": 149.0},
    {"product_id": "P006", "product": "Base para laptop", "price": 699.0},
]

# Lista cerrada de ciudades: el test accepted_values de dbt la va a validar.
CITIES = ["CDMX", "Guadalajara", "Monterrey", "Puebla", "Querétaro", "Mérida"]

fake = Faker("es_MX")
CUSTOMERS = [f"C{n:04d}" for n in range(1, 501)]


def make_order() -> dict:
    """Arma un pedido válido."""
    product = random.choice(PRODUCTS)
    quantity = random.randint(1, 4)
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": random.choice(CUSTOMERS),
        "customer_name": fake.name(),
        "product_id": product["product_id"],
        "product": product["product"],
        "quantity": quantity,
        "amount": round(product["price"] * quantity, 2),
        "city": random.choice(CITIES),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def maybe_break(order: dict, last_order: dict | None) -> list[dict]:
    """Con probabilidad BAD_DATA_RATE devuelve datos malos; si no, el pedido tal cual."""
    if random.random() >= BAD_DATA_RATE:
        return [order]
    kind = random.choice(["negative_amount", "duplicate"])
    if kind == "negative_amount":
        order["amount"] = -abs(order["amount"])
        return [order]
    # Duplicado: el mismo pedido anterior se reenvía (mismo order_id).
    return [order, last_order] if last_order else [order]


failed_deliveries = 0


def on_delivery(err, msg) -> None:
    """Kafka llama esta función cuando confirma (o no) cada mensaje."""
    global failed_deliveries
    if err is not None:
        failed_deliveries += 1
        log.error("No se entregó el mensaje: %s", err)
    elif msg.offset() % 1000 == 0:
        log.info("Entregado en partición %s, offset %s", msg.partition(), msg.offset())


def send(producer: Producer, event: dict) -> None:
    """Publica un evento; si la cola interna está llena, espera y reintenta el mismo."""
    while True:
        try:
            # La llave es el cliente: todos sus pedidos caen en la misma partición.
            producer.produce(
                TOPIC,
                key=event["customer_id"],
                value=json.dumps(event, ensure_ascii=False),
                on_delivery=on_delivery,
            )
            return
        except BufferError:
            producer.poll(1)  # deja que Kafka confirme mensajes y libere espacio


def parse_count() -> int | None:
    """Lee --count o COUNT. None = modo continuo."""
    parser = argparse.ArgumentParser(description="Productor de pedidos falsos")
    parser.add_argument("--count", type=int, default=None,
                        help="pedidos a mandar en modo por lotes (sin esto: modo continuo)")
    args = parser.parse_args()
    if args.count is not None:
        count = args.count
    elif os.getenv("COUNT", "").strip():
        count = int(os.environ["COUNT"])
    else:
        return None
    if count <= 0:
        parser.error("--count / COUNT debe ser mayor que 0")
    return count


def connection_config() -> dict:
    """Conexión a Kafka: sin autenticación en local, o IAM por OAUTHBEARER en MSK."""
    conf = {"bootstrap.servers": BOOTSTRAP}
    if KAFKA_AUTH == "iam":
        # Solo se importa en AWS: firma un token con las credenciales del rol, sin llamar a la red.
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        def oauth_cb(_config):
            token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(AWS_REGION)
            return token, expiry_ms / 1000

        conf.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "OAUTHBEARER",
                "oauth_cb": oauth_cb,
            }
        )
    elif KAFKA_AUTH != "none":
        raise ValueError(f"KAFKA_AUTH debe ser none o iam, no {KAFKA_AUTH!r}")
    return conf


def kafka_config() -> dict:
    """Configuración completa del productor."""
    return {
        **connection_config(),
        "acks": "all",               # el broker confirma solo cuando el mensaje está guardado
        "enable.idempotence": True,  # evita duplicados si el productor reintenta
        "linger.ms": 50,             # junta mensajes en lotes pequeños
    }


def run_batch(producer: Producer, count: int, keep_running=lambda: True) -> dict:
    """Manda `count` pedidos sin pausa y espera las confirmaciones.

    Devuelve un resumen; `ok` es falso si faltaron pedidos o algún mensaje no se confirmó.
    `keep_running` permite cortar antes (una señal, o la Lambda a punto de agotar su tiempo).
    """
    global failed_deliveries
    failed_deliveries = 0
    last_order = None
    orders = 0
    sent = 0
    started = time.monotonic()
    while orders < count and keep_running():
        order = make_order()
        for event in maybe_break(order, last_order):
            send(producer, event)
            sent += 1
        last_order = order
        orders += 1
        producer.poll(0)  # atiende las confirmaciones pendientes
        if orders % 10000 == 0:
            log.info("%s de %s pedidos encolados", orders, count)

    remaining = producer.flush(FLUSH_TIMEOUT)
    result = {
        "orders": orders,
        "messages": sent,
        "unconfirmed": remaining,
        "failed": failed_deliveries,
        "seconds": round(time.monotonic() - started, 1),
    }
    result["ok"] = orders == count and remaining == 0 and failed_deliveries == 0
    return result


def run_continuous(producer: Producer, keep_running) -> None:
    """Manda EVENTS_PER_SECOND pedidos por segundo hasta que keep_running() sea falso."""
    last_order = None
    while keep_running():
        order = make_order()
        for event in maybe_break(order, last_order):
            send(producer, event)
        last_order = order
        producer.poll(0)
        time.sleep(1 / EVENTS_PER_SECOND)
    producer.flush(10)


def main() -> None:
    count = parse_count()
    producer = Producer(kafka_config())

    running = True

    def stop(signum, frame):
        nonlocal running
        log.info("Señal %s recibida, cerrando...", signum)
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    if count is None:
        log.info("Modo continuo: %.1f pedidos por segundo a %s en %s", EVENTS_PER_SECOND, TOPIC, BOOTSTRAP)
        run_continuous(producer, lambda: running)
        log.info("Listo: productor continuo detenido")
        return

    log.info("Modo por lotes: %s pedidos a %s en %s", count, TOPIC, BOOTSTRAP)
    result = run_batch(producer, count, lambda: running)
    log.info(
        "Listo: %s pedidos, %s mensajes enviados en %.1f s; %s sin confirmar, %s con error",
        result["orders"], result["messages"], result["seconds"], result["unconfirmed"], result["failed"],
    )
    if not result["ok"]:
        log.error("El lote no terminó completo")
        sys.exit(1)


if __name__ == "__main__":
    main()
