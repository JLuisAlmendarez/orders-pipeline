"""Capa bronze: copia los pedidos crudos de Kafka a una tabla Delta en S3.

Lee el topic `orders` con Structured Streaming y trigger `availableNow`:
procesa todo lo que llegó desde la corrida anterior y termina.
El checkpoint guarda los offsets leídos, así que cada corrida retoma donde se quedó
la anterior y no duplica pedidos.

No transforma nada: guarda el JSON tal cual más los metadatos de Kafka.
Limpiar y tipar es trabajo de la capa silver (dbt).
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "orders")
BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://lake/bronze/orders_raw")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "s3a://lake/checkpoints/ingest_bronze")


def main() -> None:
    spark = SparkSession.builder.appName("ingest_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        # Primera corrida: desde el inicio del topic. Después manda el checkpoint.
        .option("startingOffsets", "earliest")
        # Si Kafka ya borró offsets que el checkpoint esperaba, sigue en vez de fallar.
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )

    query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start(BRONZE_PATH)
    )
    query.awaitTermination()

    total = spark.read.format("delta").load(BRONZE_PATH).count()
    print(f"Corrida terminada. Filas totales en bronze: {total}")
    spark.stop()


if __name__ == "__main__":
    main()
