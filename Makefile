# Carga el .env (si existe) y pasa sus variables a todos los comandos: dbt (DATABRICKS_*),
# tofu (TF_VAR_*) y aws. Los secretos viven ahí; el .env nunca se sube al repo.
-include .env
export

.PHONY: up down reset logs ps stats load buckets beeline dbt-install dbt-seed dbt-build dbt-freshness dbt-lint bi-up bi-down lake-maintenance lambda-package base-plan base-up base-down dbx-plan dbx-up dbx-down aws-plan aws-up aws-load aws-run aws-stop-runs kafka-down aws-down aws-check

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

# ---------------------------------------------------------------------------
# AWS con OpenTofu
#
#   infra/base     se queda siempre (centavos al mes): bucket, KMS, VPC, IAM, Budgets
#   infra/session  se crea y se destruye en cada sesión: MSK Serverless, Firehose, Lambda
#
# Ningún comando usa -auto-approve: tofu muestra el plan y pide escribir "yes".
# Revisa siempre el plan antes de aprobar.
# Usa tus credenciales de AWS normales (aws configure / AWS_PROFILE).
# ---------------------------------------------------------------------------

TOFU       ?= tofu
AWS_REGION ?= us-east-1
BASE       := infra/base
SESSION    := infra/session
DATABRICKS := infra/databricks

## AWS: arma build/producer-lambda.zip (código + dependencias para Lambda python3.12 x86_64)
## Corre en un contenedor para bajar las ruedas de Linux correctas, sin instalar nada en tu máquina.
## manylinux_2_28: confluent-kafka solo publica esas ruedas; el runtime python3.12 (Amazon Linux 2023) las acepta.
LAMBDA_ZIP := build/producer-lambda.zip
lambda-package:
	rm -rf build/lambda $(LAMBDA_ZIP)
	mkdir -p build/lambda
	docker run --rm --user $$(id -u):$$(id -g) -e HOME=/tmp \
		-v $(CURDIR)/producer:/src:ro -v $(CURDIR)/build:/build python:3.12-slim sh -c '\
		pip install --quiet --no-cache-dir --disable-pip-version-check \
			--platform manylinux_2_28_x86_64 --platform manylinux2014_x86_64 \
			--implementation cp --python-version 3.12 --only-binary=:all: \
			--target /build/lambda -r /src/requirements-lambda.txt && \
		cp /src/producer.py /src/lambda_handler.py /build/lambda/ && \
		cd /build/lambda && python -m zipfile -c /build/producer-lambda.zip .'
	@ls -lh $(LAMBDA_ZIP)

## AWS: muestra qué cambiaría en infra/base, sin tocar nada
base-plan:
	$(TOFU) -chdir=$(BASE) init -input=false
	$(TOFU) -chdir=$(BASE) plan

## AWS: crea o actualiza infra/base (una sola vez, o cuando cambie)
base-up:
	$(TOFU) -chdir=$(BASE) init -input=false
	$(TOFU) -chdir=$(BASE) apply

## AWS: BORRA infra/base. El bucket debe estar vacío; normalmente nunca se usa
base-down:
	$(TOFU) -chdir=$(BASE) destroy

## Databricks: muestra qué cambiaría en infra/databricks (necesita DATABRICKS_HOST y DATABRICKS_TOKEN en .env)
dbx-plan:
	$(TOFU) -chdir=$(DATABRICKS) init -input=false
	$(TOFU) -chdir=$(DATABRICKS) plan

## Databricks: crea el acceso al bucket, el catálogo orders y el SQL warehouse de dbt
dbx-up:
	$(TOFU) -chdir=$(DATABRICKS) init -input=false
	$(TOFU) -chdir=$(DATABRICKS) apply
	@echo "Pon en .env: DATABRICKS_HTTP_PATH=$$($(TOFU) -chdir=$(DATABRICKS) output -raw warehouse_http_path)"

## Databricks: BORRA el catálogo orders (con sus tablas), el warehouse y el acceso al bucket
dbx-down:
	$(TOFU) -chdir=$(DATABRICKS) destroy

## AWS: muestra qué crearía infra/session, sin tocar nada (arma antes el zip de la Lambda)
aws-plan: lambda-package
	$(TOFU) -chdir=$(SESSION) init -input=false
	$(TOFU) -chdir=$(SESSION) plan

## AWS: empieza una sesión: crea MSK Serverless, la Lambda, el topic y Firehose (MSK tarda unos minutos)
aws-up: lambda-package
	$(TOFU) -chdir=$(SESSION) init -input=false
	$(TOFU) -chdir=$(SESSION) apply

## AWS: invoca la Lambda para mandar N pedidos a MSK. Ejemplo: make aws-load N=50000
## Firehose los deja en landing/orders/ en uno o dos minutos.
aws-load:
	@fn=$$($(TOFU) -chdir=$(SESSION) output -raw producer_function_name) && \
	aws lambda invoke --region $(AWS_REGION) --function-name $$fn \
		--cli-binary-format raw-in-base64-out --cli-read-timeout 900 \
		--payload '{"count": $(N)}' build/aws-load.json > build/aws-load-meta.json && \
	cat build/aws-load.json && echo && \
	if grep -q FunctionError build/aws-load-meta.json; then \
		echo "La Lambda falló. Revisa sus logs en CloudWatch: /aws/lambda/$$fn"; exit 1; fi

## AWS: arranca el workflow de MWAA Serverless (Lambda y espera de S3). Ejemplo: make aws-run N=50000
aws-run:
	@arn=$$($(TOFU) -chdir=$(SESSION) output -raw workflow_arn) && \
	aws mwaa-serverless start-workflow-run --region $(AWS_REGION) --workflow-arn $$arn \
		--override-parameters '{"count": "$(N)"}'

## AWS: detiene las corridas del workflow que sigan activas; AWS no deja borrar el workflow si hay alguna
aws-stop-runs:
	@arn=$$($(TOFU) -chdir=$(SESSION) output -raw workflow_arn 2>/dev/null) || exit 0; \
	for run in $$(aws mwaa-serverless list-workflow-runs --region $(AWS_REGION) --workflow-arn $$arn \
		--query 'WorkflowRuns[?contains(`["STARTING","QUEUED","RUNNING"]`, RunDetailSummary.Status)].RunId' --output text); do \
		echo "Deteniendo la corrida $$run del workflow"; \
		aws mwaa-serverless stop-workflow-run --region $(AWS_REGION) --workflow-arn $$arn --run-id $$run > /dev/null; \
	done

## AWS: apaga MSK y Firehose apenas los pedidos están en S3 (también borra la Lambda y el workflow, que dependen de MSK)
kafka-down: aws-stop-runs
	$(TOFU) -chdir=$(SESSION) destroy \
		-target=aws_kinesis_firehose_delivery_stream.orders \
		-target=aws_msk_serverless_cluster.main

## AWS: termina la sesión: destruye todo infra/session y revisa que no quede nada cobrando
aws-down: aws-stop-runs
	$(TOFU) -chdir=$(SESSION) destroy
	$(MAKE) aws-check

## AWS: falla si queda algún clúster de MSK o stream de Firehose en la región
aws-check:
	@clusters=$$(aws kafka list-clusters-v2 --region $(AWS_REGION) --query 'length(ClusterInfoList)' --output text) && \
	streams=$$(aws firehose list-delivery-streams --region $(AWS_REGION) --query 'length(DeliveryStreamNames)' --output text) || { \
		echo "No pude consultar AWS. Si usas SSO, corre: aws sso login"; exit 1; }; \
	echo "En $(AWS_REGION): $$clusters clústeres de MSK, $$streams streams de Firehose"; \
	if [ "$$clusters" != "0" ] || [ "$$streams" != "0" ]; then \
		echo "Todavía hay recursos que cobran por hora. Revisa la consola de AWS."; exit 1; \
	fi; \
	echo "Nada de MSK ni Firehose encendido."
