"""Capa bronze en Databricks: copia los pedidos que Firehose deja en S3 a una tabla Delta.

Corre como tarea de un job de Databricks (cómputo serverless), disparada cuando
llegan archivos nuevos a landing/orders/.

Lee con Auto Loader (cloudFiles) y trigger `availableNow`: procesa todos los archivos
que llegaron desde la corrida anterior y termina. El checkpoint en S3 recuerda qué
archivos ya se leyeron, así que cada corrida retoma donde se quedó y no duplica pedidos.

Firehose escribe un pedido JSON por línea (con el delimitador de nueva línea activado).
Se leen como texto, sin abrir el JSON: una línea = una fila con el pedido tal cual en
`raw_json`. Así los pedidos malos también llegan a bronze, y limpiarlos es trabajo de
silver (dbt). Auto Loader crea la tabla en Unity Catalog si no existe.

Parámetros (argumentos del job):
  --landing     carpeta de S3 donde escribe Firehose, p. ej. s3://mi-bucket/landing/orders/
  --checkpoint  carpeta de S3 para el checkpoint, p. ej. s3://mi-bucket/checkpoints/ingest_bronze/
  --table       tabla destino en Unity Catalog (por defecto orders.bronze.orders_raw)
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Auto Loader: landing/orders/ -> bronze.orders_raw")
    parser.add_argument("--landing", required=True, help="carpeta de S3 con los archivos de Firehose")
    parser.add_argument("--checkpoint", required=True, help="carpeta de S3 para el checkpoint")
    parser.add_argument("--table", default="orders.bronze.orders_raw",
                        help="tabla destino como catalogo.esquema.tabla")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    catalog, schema, _ = args.table.split(".")

    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    raw = (
        spark.readStream.format("cloudFiles")
        # text: cada línea llega como una columna `value`, sin interpretar el JSON.
        .option("cloudFiles.format", "text")
        .load(args.landing)
    )

    bronze = (
        raw.where(F.length(F.trim(F.col("value"))) > 0)  # líneas vacías al final de un archivo
        .select(
            F.col("value").alias("raw_json"),
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )

    query = (
        bronze.writeStream
        .option("checkpointLocation", args.checkpoint)
        .trigger(availableNow=True)
        .toTable(args.table)
    )
    query.awaitTermination()

    total = spark.table(args.table).count()
    print(f"Corrida terminada. Filas totales en {args.table}: {total}")


if __name__ == "__main__":
    main()
