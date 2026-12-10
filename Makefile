.PHONY: up down reset logs ps stats load buckets ingest bronze-count register beeline dbt-install dbt-seed dbt-build dbt-freshness dbt-lint bi-up bi-down lake-maintenance

## Levanta todos los servicios en segundo plano
up:
	docker compose up -d

## Detiene los servicios sin borrar datos
down:
	docker compose --profile bi --profile ui down

## Detiene todo y BORRA los volúmenes (Kafka, Postgres, SeaweedFS): empiezas de cero
reset:
	docker compose down -v

## Sigue los logs de todos los servicios (Ctrl+C para salir)
logs:
	docker compose logs -f --tail=100

## Estado de cada servicio
ps:
	docker compose ps

## Memoria y CPU que usa cada contenedor
stats:
	docker stats --no-stream

## Manda N pedidos de golpe en un contenedor aparte; el producer continuo sigue corriendo.
## Ejemplo: make load N=50000
N ?= 50000
load:
	docker compose run --rm --no-deps --build -e COUNT=$(N) producer

## Lista los buckets del S3 local
buckets:
	docker compose exec seaweedfs sh -c 'echo "s3.bucket.list" | weed shell -master=localhost:9333'

## Fase 3: corre la ingesta de Kafka a bronze en el clúster de Spark
ingest:
	docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/ingest_bronze.py

## Fase 3: cuenta las filas de la tabla bronze
bronze-count:
	docker compose exec spark-master /opt/spark/bin/spark-sql -e "SELECT count(*) AS filas FROM delta.\`s3a://lake/bronze/orders_raw\`"

## Fase 3: registra bronze.orders_raw en el catálogo del Thrift Server
register:
	docker compose exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -f /opt/spark/sql/register_tables.sql

## Fase 3: abre una consola SQL conectada al Thrift Server (sal con !quit)
beeline:
	docker compose exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000

## Fase 4: crea el entorno de Python con dbt (una sola vez)
## Usa uv para fijar Python 3.13: dbt 1.11 todavía no funciona con Python 3.14.
dbt-install:
	rm -rf .venv
	uv venv --python 3.13 .venv
	uv pip install --python .venv -r dbt/requirements.txt

## Fase 4: carga el catálogo de productos (seeds/products.csv) como tabla
dbt-seed:
	cd dbt && DBT_PROFILES_DIR=. ../.venv/bin/dbt seed

## Fase 4: construye silver y gold y corre todos los tests
dbt-build:
	cd dbt && DBT_PROFILES_DIR=. ../.venv/bin/dbt build

## Fase 4: revisa qué tan reciente es bronze (freshness)
dbt-freshness:
	cd dbt && DBT_PROFILES_DIR=. ../.venv/bin/dbt source freshness

## Fase 4: revisa el estilo del SQL con sqlfluff (lo mismo que corre el CI)
dbt-lint:
	.venv/bin/sqlfluff lint dbt/models dbt/tests

## Fase 6: levanta Metabase (perfil bi) en http://127.0.0.1:3000
bi-up:
	docker compose --profile bi up -d

## Fase 6: detiene Metabase sin borrar sus dashboards (viven en Postgres)
bi-down:
	docker compose --profile bi rm -sf metabase metabase-db-init

## Mantenimiento del lake: OPTIMIZE + VACUUM (7 días) de todas las tablas Delta.
## Solo revisar sin cambiar nada: make lake-maintenance ARGS="--args '{dry_run: true}'"
lake-maintenance:
	cd dbt && DBT_PROFILES_DIR=. ../.venv/bin/dbt run-operation maintain_delta_tables $(ARGS)
