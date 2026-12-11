# orders-pipeline

[![ci](https://github.com/JLuisAlmendarez/orders-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/JLuisAlmendarez/orders-pipeline/actions/workflows/ci.yml)

Pipeline de datos de una tienda en línea, de punta a punta en la nube: una **Lambda** genera pedidos, **MSK Serverless** (Kafka) los recibe, **Firehose** los deja en **S3**, y **Databricks** los sube por capas (bronze, silver, gold) con Auto Loader y **dbt**. **MWAA Serverless** (Airflow) orquesta la carga, y toda la infraestructura se escribe con **OpenTofu**.

Es un proyecto de portafolio para aprender a administrar cada pieza. Empezó 100 % local con Docker Compose; esa versión sigue intacta en la rama [`local`](https://github.com/JLuisAlmendarez/orders-pipeline/tree/local). Esta rama, `aws`, es solo nube.

| Etapa | Estado |
|---|---|
| **Local** (Docker Compose: Kafka, Spark, Delta, Airflow, Metabase) | ✅ Terminada, rama `local` |
| **AWS + Databricks**, fase 0: infraestructura base y Databricks | ✅ Terminada |
| **AWS + Databricks**, día 1: primeros 50,000 pedidos | ✅ Terminada |
| **AWS + Databricks**, día 2: otra carga y comparación de días | ✅ Terminada |

![Dashboard de ventas en Databricks SQL con los dos días de carga](imgs/aws/dashboard.png)

## Arquitectura

```mermaid
flowchart LR
    W[MWAA Serverless<br/>workflow orders_aws] -->|invoca| L[Lambda producer<br/>Python 3.12 + Faker]
    L -->|IAM · puerto 9098| K[(MSK Serverless<br/>topic orders)]
    K --> F[Firehose<br/>conexión privada]
    F -->|JSON por hora UTC| S3[(S3 · landing/orders/<br/>cifrado con KMS)]
    W -.->|S3KeySensor| S3

    S3 -->|llegada de archivos| J

    subgraph DBX[Databricks serverless · catálogo orders]
        J[Job orders-pipeline-orders] --> B[bronze<br/>orders_raw<br/>Auto Loader]
        B --> SV[silver<br/>stg_orders]
        SV --> G[gold<br/>fct_sales_daily<br/>fct_sales_by_city<br/>dim_products]
        G --> D[Dashboard<br/>Databricks SQL]
    end
```

- **Lambda → MSK:** `producer/lambda_handler.py` crea el topic si no existe y publica N pedidos con autenticación IAM (OAUTHBEARER). Mete a propósito duplicados y montos negativos para que silver tenga qué limpiar.
- **MSK → S3:** Firehose lee el topic por una conexión privada (sin internet ni NAT) y escribe en `landing/orders/AAAA/MM/DD/HH/`, en hora UTC.
- **S3 → bronze:** el job de Databricks se dispara solo cuando llegan archivos. `spark/jobs/ingest_bronze.py` corre Auto Loader con `availableNow`: procesa lo nuevo y termina; el checkpoint evita leer dos veces el mismo archivo.
- **bronze → silver → gold:** `dbt build` en el SQL warehouse. `stg_orders` (incremental, `merge`) tipa columnas, descarta montos inválidos y deduplica por `order_id`. Gold corta el día en **hora de México**; todo lo anterior está en UTC.
- **Orquestación:** el workflow `orders_aws` invoca la Lambda y espera con un sensor a que Firehose deje archivos del día. Databricks no depende del workflow: su trigger es la llegada de archivos.

![MSK Serverless activo, con el stream de Firehose conectado y destino S3](imgs/aws/msk.png)

![Configuración de Firehose: bucket, prefijo landing/orders/ y búfer de 60 segundos](imgs/aws/firehose.png)

## Stack

| Pieza | Servicio | Para qué |
|---|---|---|
| Productor | AWS Lambda (python3.12, confluent-kafka) | Genera y publica los pedidos |
| Kafka | Amazon MSK Serverless | Topic `orders`, 3 particiones, autenticación IAM |
| Entrega a S3 | Amazon Data Firehose | De MSK a `landing/orders/`, sin código |
| Lake | Amazon S3 + KMS, Unity Catalog | Archivos crudos y tablas Delta del catálogo `orders` |
| Procesamiento | Databricks serverless (job + SQL warehouse 2X-Small) | Auto Loader a bronze y motor de dbt |
| Transformación | dbt-core 1.11 + dbt-databricks 1.13 | silver y gold, con tests |
| Orquestación | Amazon MWAA Serverless | Workflow `orders_aws` (DAG Factory en YAML) |
| Dashboard | Databricks SQL | Ventas por día y por ciudad sobre gold |
| Infraestructura | OpenTofu 1.13 (proveedores `aws`, `awscc`, `databricks`) | Tres stacks: `base`, `session`, `databricks` |
| Avisos | AWS Budgets y correo de Databricks | Gasto y fallos del job |

## Infraestructura: tres stacks

La infraestructura se divide para que **lo caro viva poco**:

| Stack | Qué tiene | Vida | Costo |
|---|---|---|---|
| `infra/base` | Bucket S3 cifrado con KMS y versionado, roles IAM, VPC sin internet ni NAT, alarma de Budgets | Siempre | Cerca de 1 USD al mes (la llave KMS) |
| `infra/databricks` | Storage credential, external location, catálogo `orders`, SQL warehouse y el job | Siempre | Solo DBUs mientras corre algo |
| `infra/session` | MSK Serverless, Firehose, la Lambda y el workflow de MWAA Serverless | **Solo durante una sesión** | MSK cobra por hora: se destruye apenas terminan los pedidos |

El workflow usa el proveedor `awscc` porque `hashicorp/aws` todavía no tiene el recurso de MWAA Serverless. El estado de OpenTofu es local y nunca se sube.

## Requisitos

- Una cuenta de AWS con un usuario IAM con permisos de administrador y la **AWS CLI 2** (con soporte de `mwaa-serverless`).
- Un workspace de **Databricks** en `us-east-1` con Unity Catalog (por ejemplo, la prueba de AWS Marketplace) y un token personal con alcance `all-apis`.
- **OpenTofu 1.13** y **Docker** (solo para armar el zip de la Lambda con las ruedas de Linux correctas).
- Opcional, para correr dbt desde tu máquina: [uv](https://docs.astral.sh/uv/).

## Configuración

**1. Clona el repo y crea tu `.env`.** El Makefile lo carga, así que `tofu`, `aws` y dbt ven sus variables. Nunca se sube.

```bash
git clone https://github.com/JLuisAlmendarez/orders-pipeline.git
cd orders-pipeline
git switch aws
cp .env.example .env
```

| Variable | Qué es |
|---|---|
| `AWS_PROFILE` | Perfil de la CLI, por ejemplo `orders-pipeline` |
| `TF_VAR_budget_email` | Correo que recibe los avisos de Budgets |
| `DATABRICKS_HOST` | Host del workspace, sin `https://` |
| `DATABRICKS_TOKEN` | Token personal; ponle fecha de vencimiento |
| `DATABRICKS_HTTP_PATH` | Se llena después de `make dbx-up`, que lo imprime |
| `DATABRICKS_CATALOG` | `orders` |

**2. Inicia sesión en AWS** (dura unas horas; repítelo en cada sesión):

```bash
aws login --profile orders-pipeline --region us-east-1
```

**3. Crea lo que vive siempre.** Cada `*-up` muestra el plan y pide escribir `yes`.

```bash
make base-up     # infra/base
make dbx-up      # infra/databricks; copia el DATABRICKS_HTTP_PATH que imprime a tu .env
```

## Una sesión de carga

Cada sesión enciende MSK, manda los pedidos y lo apaga todo. Dura de 30 a 60 minutos.

```bash
aws login --profile orders-pipeline --region us-east-1
make aws-up              # MSK tarda unos minutos en quedar ACTIVE
make aws-run N=50000     # arranca el workflow: Lambda y sensor de S3
make aws-down            # destruye infra/session y corre aws-check
```

Entre `aws-run` y `aws-down`:

1. La Lambda publica los pedidos en unos segundos.
2. Firehose deja los archivos en `landing/orders/` en uno o dos minutos.
3. El job de Databricks arranca solo unos 2 minutos después del último archivo y corre bronze y `dbt build`.
4. En cuanto los archivos están en S3, MSK ya no hace falta: `make aws-down` (o `make kafka-down` si quieres conservar algo más).

`aws-down` detiene primero las corridas del workflow que sigan activas, porque AWS no deja borrar un workflow con corridas en curso.

**Así se ve una sesión (día 2):**

`make aws-up` crea los 11 recursos de `infra/session`:

![Salida de make aws-up](imgs/aws/aws-up.png)

El workflow corre `produce_orders` y luego `wait_landing`, en la interfaz de Airflow de MWAA Serverless:

![Corrida del workflow en MWAA Serverless con las dos tareas en success](imgs/aws/workflow.png)

La Lambda publica 60,000 pedidos (60,904 mensajes con los duplicados) en 13 segundos, todos confirmados:

![Log de la Lambda en CloudWatch con el resultado de la carga](imgs/aws/lambda-log.png)

Firehose deja los archivos en la carpeta de la hora UTC:

![Archivos de Firehose en S3, landing/orders/2026/12/11/17/](imgs/aws/s3-landing.png)

El job de Databricks arranca solo por la llegada de archivos y corre bronze y dbt:

![Corridas del job de Databricks disparadas por llegada de archivos](imgs/aws/databricks-job.png)

![Catálogo orders en Unity Catalog con los esquemas bronze, silver, gold y ref](imgs/aws/catalogo.png)

Unity Catalog registra el linaje solo, de punta a punta: de los archivos en S3 a bronze (Auto Loader), a silver y a las tablas de gold (dbt):

![Linaje de fct_sales_daily: S3, orders_raw, stg_orders y las tablas de gold](imgs/aws/linaje.png)

## Comandos

| Comando | Qué hace |
|---|---|
| `make base-plan` / `make base-up` | Plan y `tofu apply` de `infra/base`. Solo la primera vez o si cambia |
| `make base-down` | **Borra** `infra/base`. El bucket debe estar vacío |
| `make dbx-plan` / `make dbx-up` | Plan y `tofu apply` de `infra/databricks`. También sube a Databricks `ingest_bronze.py` y el proyecto dbt |
| `make dbx-down` | **Borra** el catálogo `orders` con sus tablas, el warehouse, el job y el acceso al bucket |
| `make lambda-package` | Arma `build/producer-lambda.zip` en un contenedor (lo corren `aws-plan` y `aws-up`) |
| `make aws-plan` | Muestra qué crearía `infra/session`, sin tocar nada |
| `make aws-up` | Crea MSK, Firehose, la Lambda (y el topic) y el workflow |
| `make aws-run N=50000` | Arranca el workflow de MWAA Serverless |
| `make aws-load N=50000` | Solo invoca la Lambda, sin el workflow. Sirve para probar MSK y Firehose |
| `make aws-stop-runs` | Detiene las corridas activas del workflow |
| `make kafka-down` | Destruye MSK y Firehose (y lo que depende de ellos) |
| `make aws-down` | Destruye todo `infra/session` y corre `aws-check` |
| `make aws-check` | Falla si queda algún clúster de MSK o stream de Firehose en la región |
| `make dbt-install` / `make dbt-build` / `make dbt-lint` | dbt desde tu máquina contra el warehouse, y sqlfluff como en el CI |

## Seguridad y costo

- **Sin red pública:** la VPC no tiene internet gateway ni NAT. La Lambda llega a MSK por la red privada y Firehose usa conectividad privada.
- **Sin llaves de larga duración:** la Lambda y Firehose se autentican con roles IAM; la CLI usa `aws login` con sesiones temporales. Databricks entra al bucket con un rol IAM propio de Unity Catalog.
- **S3:** acceso público bloqueado, cifrado con KMS y versionado. Firehose solo escribe en `landing/` y el workflow solo lee `landing/orders/` y `workflows/`; el rol de Unity Catalog es el único con acceso a todo el bucket.
- **Costo:** MSK Serverless es lo único caro y solo existe durante una sesión; `make aws-check` confirma que no quedó encendido. Budgets avisa por correo con un tope de 10 USD al mes. El SQL warehouse se apaga solo a los 10 minutos.

## Calidad y CI

Tests de dbt: `not_null`, `unique`, `accepted_values`, `relationships`, `source freshness` sobre bronze, y dos propios: `assert_positive_amount` y `assert_gold_not_empty` (para que "todo verde sin filas" no pase por éxito).

GitHub Actions corre en cada push a `aws` y `local` y en cada pull request, con todas las actions fijadas por commit SHA:

| Job | Qué revisa |
|---|---|
| `trivy-repo` | Dependencias vulnerables, secretos filtrados y malas configuraciones, incluida la de `infra/` (falla con HIGH o CRITICAL) |
| `tofu-checks` | `tofu fmt -check` y `tofu validate` de los tres stacks, sin conectarse a AWS |
| `dbt-checks` | `dbt parse` y `sqlfluff lint` |
| `compose-check` / `trivy-images` | El `docker-compose.yml` y sus imágenes, que se heredan de la rama `local` |

La prueba de punta a punta es la propia sesión en AWS.

![Jobs del CI en verde](imgs/aws/ci.png)

## Resultados

| Sesión | Pedidos | Bronze | Silver y gold | Notas |
|---|---|---|---|---|
| Día 1 (10 dic 2026) | 50,000 | 50,739 | 49,231 | Duplicados y montos negativos descartados; job en verde por llegada de archivos; MSK encendido unos 40 minutos |
| Día 2 (11 dic 2026) | 60,000 | 60,904 | 59,076 | Workflow completo en verde (el sensor corregido detectó los archivos); MSK encendido unos 30 minutos |

En gold, `fct_sales_daily` corta el día en hora de México, así que cada carga queda en su propio día y el dashboard los compara.

**Costo en AWS de las dos sesiones: 0.50 USD**, el 5 % del presupuesto mensual de 10 USD. No incluye Databricks, que corrió en la prueba gratuita.

![Presupuesto de AWS Budgets: 0.50 USD usados de 10 USD](imgs/aws/budget.png)

## Estructura del repo

```text
orders-pipeline/
├── Makefile                    # Comandos; carga el .env
├── .env.example                # Variables de ejemplo; el .env real no se sube
├── producer/
│   ├── producer.py             # Pedidos falsos con Faker (Kafka local o MSK con IAM)
│   ├── lambda_handler.py       # Entrada de la Lambda: crea el topic y publica N pedidos
│   └── requirements-lambda.txt
├── spark/jobs/ingest_bronze.py # Auto Loader: landing/orders/ -> bronze.orders_raw
├── dbt/
│   ├── profiles.yml            # Perfil de Databricks (variables del .env)
│   ├── models/silver/          # stg_orders (incremental, merge)
│   ├── models/gold/            # fct_sales_daily, fct_sales_by_city, dim_products
│   ├── macros/ · seeds/ · tests/
├── infra/
│   ├── base/                   # S3, KMS, IAM, VPC, Budgets
│   ├── session/                # MSK Serverless, Firehose, Lambda, workflow
│   │   └── workflows/orders_aws.yaml.tftpl
│   └── databricks/             # Unity Catalog, warehouse y job
└── .github/workflows/ci.yml    # Trivy, OpenTofu, dbt y sqlfluff
```

Las capturas de esta rama están en `imgs/aws/`. `docker-compose.yml`, `airflow/`, `spark/Dockerfile` y el resto de `imgs/` vienen de la versión local y no se usan en esta rama; la versión completa y documentada está en `local`.
