"""Productor de pedidos falsos para el topic `orders`.

Genera pedidos con Faker y los publica como JSON en Kafka.
A propósito mete un poco de datos malos (montos inválidos y pedidos duplicados)
para que la capa silver y los tests de dbt tengan algo que limpiar.

Variables de entorno:
  KAFKA_BOOTSTRAP     broker de Kafka (por defecto kafka:9092)
  TOPIC               topic destino (por defecto orders)
  EVENTS_PER_SECOND   pedidos por segundo (por defecto 2)
  BAD_DATA_RATE       fracción de pedidos con datos malos (por defecto 0.03)
"""

import json
import logging
import os
import random
import signal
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


def on_delivery(err, msg) -> None:
    """Kafka llama esta función cuando confirma (o no) cada mensaje."""
    if err is not None:
        log.error("No se entregó el mensaje: %s", err)
    elif msg.offset() % 50 == 0:
        log.info("Entregado en partición %s, offset %s", msg.partition(), msg.offset())


def main() -> None:
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",               # el broker confirma solo cuando el mensaje está guardado
            "enable.idempotence": True,  # evita duplicados si el productor reintenta
            "linger.ms": 50,             # junta mensajes en lotes pequeños
        }
    )

    running = True

    def stop(signum, frame):
        nonlocal running
        log.info("Señal %s recibida, cerrando...", signum)
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    log.info("Enviando %.1f pedidos por segundo a %s en %s", EVENTS_PER_SECOND, TOPIC, BOOTSTRAP)
    last_order = None
    sent = 0
    while running:
        order = make_order()
        for event in maybe_break(order, last_order):
            # La llave es el cliente: todos sus pedidos caen en la misma partición.
            producer.produce(
                TOPIC,
                key=event["customer_id"],
                value=json.dumps(event, ensure_ascii=False),
                on_delivery=on_delivery,
            )
            sent += 1
        last_order = order
        producer.poll(0)  # atiende las confirmaciones pendientes
        time.sleep(1 / EVENTS_PER_SECOND)

    remaining = producer.flush(10)
    log.info("Listo: %s pedidos enviados, %s sin confirmar al cerrar", sent, remaining)


if __name__ == "__main__":
    main()
