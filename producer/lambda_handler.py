"""Lambda del producer: publica un lote de pedidos en el topic `orders` de MSK Serverless.

La invoca el workflow de MWAA Serverless (o `aws lambda invoke` a mano) con un evento como:
    {"count": 50000}
Sin `count`, usa la variable COUNT (por defecto 50000). Con {"setup": true} solo crea el topic.

Usa la misma lógica que el modo por lotes local (producer.run_batch). En la Lambda:
  KAFKA_AUTH=iam        se autentica con el rol de la Lambda (OAUTHBEARER firmado con IAM)
  KAFKA_BOOTSTRAP       brokers de MSK Serverless para IAM (puerto 9098)
  TOPIC_PARTITIONS      particiones del topic si hay que crearlo (por defecto 3)

MSK Serverless no crea topics solos: si `orders` no existe, la Lambda lo crea antes de publicar.
Si el lote no termina completo, la Lambda falla, para que el workflow se detenga.
"""

import json
import logging
import os

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

import producer

log = logging.getLogger("producer")
log.setLevel(logging.INFO)

TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))
# Margen para que flush() termine antes de que AWS corte la Lambda.
SAFETY_MS = int((producer.FLUSH_TIMEOUT + 15) * 1000)


def ensure_topic() -> None:
    """Crea el topic si no existe. MSK Serverless fija la replicación; no se indica."""
    admin = AdminClient(producer.connection_config())
    admin.poll(1)  # dispara el oauth_cb para tener token antes de pedir metadatos
    topics = admin.list_topics(timeout=30).topics
    if producer.TOPIC in topics:
        return
    log.info("Creando el topic %s con %s particiones", producer.TOPIC, TOPIC_PARTITIONS)
    futures = admin.create_topics([NewTopic(producer.TOPIC, num_partitions=TOPIC_PARTITIONS)])
    try:
        futures[producer.TOPIC].result(timeout=60)
    except KafkaException as err:
        # Otra invocación pudo crearlo al mismo tiempo.
        if "TOPIC_ALREADY_EXISTS" not in str(err):
            raise


def handler(event, context):
    # {"setup": true}: solo crea el topic. Lo usa infra/session para que el topic exista
    # antes de crear Firehose, que lee de él.
    if (event or {}).get("setup"):
        ensure_topic()
        return {"topic": producer.TOPIC, "ok": True}

    count = int((event or {}).get("count") or os.getenv("COUNT", "50000"))
    if count <= 0:
        raise ValueError("count debe ser mayor que 0")

    ensure_topic()
    kafka = Producer(producer.kafka_config())
    kafka.poll(1)

    def keep_running() -> bool:
        return context is None or context.get_remaining_time_in_millis() > SAFETY_MS

    log.info("Modo por lotes: %s pedidos a %s", count, producer.TOPIC)
    result = producer.run_batch(kafka, count, keep_running)
    log.info("Resultado: %s", json.dumps(result))
    if not result["ok"]:
        raise RuntimeError(f"El lote no terminó completo: {json.dumps(result)}")
    return result
