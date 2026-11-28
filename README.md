# orders-pipeline

[![ci](https://github.com/JLuisAlmendarez/orders-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/JLuisAlmendarez/orders-pipeline/actions/workflows/ci.yml)

Pipeline de datos de una tienda en línea, de punta a punta: un productor genera pedidos, **Kafka** los recibe, **Spark** los escribe en un lake **Delta** por capas (bronze, silver, gold), **dbt** los limpia, modela y prueba, **Airflow** orquesta todo cada hora y **Metabase** muestra el resultado.

Es un proyecto de portafolio para **aprender a administrar cada herramienta**, por eso empieza 100 % local con Docker Compose, sin costos de nube, y crece en etapas hacia AWS.

| Etapa | Estado |
|---|---|
| **Parte 1 · Local** (Docker Compose) | ✅ Terminada |
| **Parte 1 · VM en AWS** (el mismo compose en un servidor) | 🔜 Siguiente |
| **Parte 2 · Servicios administrados de AWS** | 📝 Planeada |

---

# Parte 1 · Local y VM en AWS

## Arquitectura

```mermaid
flowchart LR
    P[producer<br/>Python + Faker] -->|JSON| K[(Kafka 4.1<br/>KRaft · topic orders)]
    K -->|ingest_bronze.py<br/>Structured Streaming| B

    subgraph LAKE[Lake Delta en SeaweedFS · s3a://lake]
        B[bronze<br/>orders_raw] --> S[silver<br/>stg_orders]
        S --> G[gold<br/>fct_sales_daily<br/>fct_sales_by_city<br/>dim_products]
    end

    T[Spark Thrift Server<br/>puerto 10000] --- LAKE
    D[dbt 1.11] -->|SQL vía Thrift| T
    M[Metabase] -->|SQL vía Thrift| T

    A[Airflow 3.4<br/>LocalExecutor] -->|spark-submit| B
    A -->|dbt build| D
    A -.->|si falla| W[Discord]
```

- **Kafka → bronze:** `ingest_bronze.py` lee el topic con `trigger(availableNow=True)`: procesa lo nuevo desde la última corrida y termina. El checkpoint evita duplicados entre corridas.
- **bronze → silver:** `stg_orders` (incremental con `merge`) abre el JSON, tipa columnas, descarta montos inválidos y deduplica por `order_id`.
- **silver → gold:** tablas de ventas por día y por ciudad, más la dimensión de productos (desde un seed).
- **Airflow** corre `ingest_bronze → dbt_source_freshness → dbt_build` cada hora, y avisa a Discord si una tarea falla.

![Topic orders en Kafka UI: los pedidos llegando a sus 3 particiones](imgs/kafka_ui.png)

## Stack

| Pieza | Versión | Para qué |
|---|---|---|
| Apache Kafka | 4.1.2 (KRaft, sin ZooKeeper) | Recibe los pedidos (topic `orders`, 3 particiones) |
| Apache Spark | 3.5.9 (standalone: master, 1 worker, Thrift Server) | Ingesta a bronze y motor SQL de dbt y Metabase |
| Delta Lake | 3.3.3 | Formato de tabla: transacciones, historial, *time travel* |
| SeaweedFS | 4.22 | Almacenamiento compatible con S3 (bucket `lake`) |
| dbt | dbt-core 1.11 + dbt-spark (PyHive) | silver y gold, con tests |
| Apache Airflow | 3.4.0 (LocalExecutor) | Orquestación |
| PostgreSQL | 16 | Metadatos de Airflow y de Metabase |
| Metabase | 0.64 (LTS), perfil `bi` | Dashboard sobre gold |

## Requisitos

- **Docker Engine con Compose v2**, en Linux o en WSL2.
- **Memoria:** el pico medido con todo encendido (incluido Metabase, durante una corrida de `orders_hourly`) es de **~10 GB**. Recomendado: **12 GB o más libres para Docker**. En WSL2, revisa el límite con `free -h` y ajústalo en `%UserProfile%\.wslconfig` (`[wsl2] memory=...`).
- **CPU:** 4 núcleos o más.
- **Opcional, para correr dbt fuera de Docker:** [uv](https://docs.astral.sh/uv/) (instala Python 3.13; dbt 1.11 todavía no funciona con 3.14).

## Levantarlo desde cero

**1. Clona el repo y crea tu `.env`.** El `.env` nunca se sube; el repo trae `.env.example` con valores de mentira.

```bash
git clone https://github.com/JLuisAlmendarez/orders-pipeline.git
cd orders-pipeline
cp .env.example .env
```

Cambia cada valor marcado. `.env.example` trae, junto a cada variable, el comando para generarla:

| Variable | Cómo generarla |
|---|---|
| `KAFKA_CLUSTER_ID` | `docker run --rm apache/kafka:4.1.2 /opt/kafka/bin/kafka-storage.sh random-uuid` |
| `AIRFLOW_FERNET_KEY` | `docker run --rm apache/airflow:3.4.0 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` |
| `AIRFLOW_JWT_SECRET`, `MB_DB_PASSWORD` | `openssl rand -hex 32` |
| `AIRFLOW_UID` | `id -u` |
| `ALERT_WEBHOOK_URL` | Opcional: webhook de un canal de Discord (vacío = sin avisos) |

**2. Levanta el stack.** La primera vez construye las imágenes propias (Spark con los jars de Delta, Kafka y S3; Airflow con Java, Spark y dbt): unos 10 minutos.

```bash
make up
make ps          # espera a que kafka, postgres y los servicios de airflow digan (healthy)
```

**3. Primera ingesta y registro de bronze.** Solo se hace una vez: crea la tabla Delta de bronze y la registra en el catálogo del Thrift Server para que dbt la vea. Espera un minuto a que el producer mande pedidos.

```bash
make ingest      # Kafka -> bronze
make register    # registra bronze.orders_raw en el metastore
```

**4. Enciende la orquestación.** Los DAGs nacen pausados a propósito (`DAGS_ARE_PAUSED_AT_CREATION`).

```bash
docker compose exec airflow-scheduler airflow dags unpause orders_hourly
docker compose exec airflow-scheduler airflow dags unpause lake_maintenance
docker compose exec airflow-scheduler airflow dags trigger orders_hourly   # la primera, sin esperar a la hora
```

Sigue la corrida en http://127.0.0.1:8080 (usuario y contraseña: los de tu `.env`).

**5. (Opcional) Metabase.**

```bash
make bi-up       # 1 a 3 minutos la primera vez
```

En http://127.0.0.1:3000 crea tu admin y agrega la base de datos **Spark SQL**:

| Campo | Valor |
|---|---|
| Host / Puerto | `spark-thrift` / `10000` |
| Nombre de la base | `gold` |
| Usuario / contraseña | vacíos |
| Opciones adicionales JDBC | `;transportMode=binary` (ver [Problemas conocidos](#problemas-conocidos)) |
| Sincronización y escaneo | Diarios, para no competir con `dbt build` por el core del Thrift Server |

**Apagar** (no borra datos): `make down`. **Empezar de cero** (borra todos los volúmenes, también los dashboards de Metabase): `make reset`.

## Interfaces

Todos los puertos se publican solo en `127.0.0.1`: nada queda expuesto a tu red.

| Interfaz | URL |
|---|---|
| Airflow | http://127.0.0.1:8080 |
| Metabase (perfil `bi`) | http://127.0.0.1:3000 |
| Spark master | http://127.0.0.1:9090 |
| Spark worker | http://127.0.0.1:9091 |
| Spark Thrift Server (UI de la app) | http://127.0.0.1:4041 |
| Spark Thrift Server (JDBC) | `jdbc:hive2://127.0.0.1:10000` |
| SeaweedFS: API S3 / filer / master | http://127.0.0.1:8333 · :8888 · :9333 |
| Kafka UI (perfil `ui`) | http://127.0.0.1:8082 |

![Spark master: el worker y las aplicaciones (Thrift Server e ingesta)](imgs/spark_master.png)

## Comandos

| Comando | Qué hace |
|---|---|
| `make up` / `make down` | Levanta / detiene todo (incluidos los perfiles `bi` y `ui`), sin borrar datos |
| `make reset` | Detiene todo y **borra los volúmenes** |
| `make ps` / `make stats` / `make logs` | Estado, consumo de memoria y CPU, logs |
| `make ingest` / `make register` | Ingesta manual a bronze / registro de bronze en el catálogo |
| `make beeline` | Consola SQL contra el Thrift Server |
| `make dbt-install` | Crea `.venv` con dbt (Python 3.13, vía uv) |
| `make dbt-seed` / `make dbt-build` / `make dbt-freshness` | dbt desde tu máquina |
| `make dbt-lint` | sqlfluff, igual que el CI |
| `make bi-up` / `make bi-down` | Enciende / elimina los contenedores de Metabase (sus dashboards viven en Postgres) |
| `make lake-maintenance` | `OPTIMIZE` + `VACUUM` de todas las tablas Delta (`ARGS="--args '{dry_run: true}'"` para solo revisar) |

## Orquestación

| DAG | Cuándo | Qué hace |
|---|---|---|
| `orders_hourly` | `@hourly` | `ingest_bronze` (SparkSubmitOperator) → `dbt_source_freshness` → `dbt_build` |
| `lake_maintenance` | `@weekly` | `OPTIMIZE` (junta archivos pequeños) + `VACUUM` con 7 días de retención |
| `dbt_build` | manual | Solo dbt, para depurar. Debe quedar pausado para no competir con `orders_hourly` |

![Corridas de orders_hourly en Airflow](imgs/orders_hourly.png)

![Corrida de lake_maintenance: OPTIMIZE y VACUUM de las tablas Delta](imgs/lake_maintenance.png)

- **Pool `lake` (1 lugar):** lo comparten las tareas que escriben en el lake (`ingest_bronze`, `dbt_build`, `optimize_vacuum`), para que dos escritores nunca choquen en la misma tabla Delta. Lo crea `airflow-init`.
- **Avisos:** `on_failure_callback` en `default_args` (`airflow/plugins/pipeline_alerts.py`) manda a Discord el DAG, la tarea, el intento y el error. Solo se dispara en el último intento (`retries=1`).
- **Reintentos:** 1, a los 5 minutos.

![Aviso de fallo en Discord](imgs/discord_alertas.png)

## Resultado: dashboard en Metabase

Metabase consulta gold en vivo a través del Thrift Server: ingresos, pedidos, ticket promedio y unidades, ventas por día y por ciudad. Cada tarjeta es una consulta SQL sobre `fct_sales_daily` o `fct_sales_by_city`.

![Dashboard de ventas en Metabase](imgs/metabase.png)

El último día de la gráfica siempre está **en curso**: el día de negocio se corta a medianoche en hora de México y gold se actualiza cada hora, así que ese día solo trae lo que va desde las 00:00. No es una caída de ventas.

## Calidad y CI

Tests de dbt: `not_null`, `unique`, `accepted_values`, `relationships`, `source freshness` sobre bronze, y dos tests propios: `assert_positive_amount` y `assert_gold_not_empty` (falla si gold quedó vacío, para que "todo verde sin filas" no pase por éxito).

GitHub Actions, en cada push a `main` y en cada pull request, con todas las actions fijadas por commit SHA:

| Job | Qué revisa |
|---|---|
| `trivy-repo` | Dependencias vulnerables, secretos filtrados y malas configuraciones (falla con HIGH o CRITICAL) |
| `trivy-images` | Vulnerabilidades de las imágenes de terceros (solo reporta) |
| `compose-check` | Que `docker-compose.yml` sea válido |
| `dbt-checks` | `dbt parse` + `sqlfluff lint` |
| `smoke-test` | **De punta a punta**: levanta Kafka, Spark y SeaweedFS en el runner, ingesta, `dbt build` y freshness. Corre solo si los jobs baratos pasaron |

## Decisiones técnicas

- **Delta Lake y no Iceberg:** es la pareja documentada para Spark 3.5 (Delta 4.1 dejó de soportarlo) y `dbt-spark` está más probado sobre Delta.
- **SeaweedFS y no MinIO:** MinIO dejó de publicar imágenes de Docker de su edición comunitaria en octubre de 2025.
- **Jars horneados en la imagen de Spark:** Delta, Kafka y `hadoop-aws` se descargan al construir, no en cada `spark-submit`. Arranques rápidos y versiones fijas.
- **UTC para guardar, hora de México para el negocio:** `created_at` se guarda en UTC en silver; gold corta el día con `to_date(from_utc_timestamp(created_at, 'America/Mexico_City'))`. La zona horaria es una regla de negocio y vive en el modelo, no en la configuración del servidor.
- **Reglas de negocio en gold, no en silver:** silver es incremental (reprocesarlo requiere `--full-refresh`); gold es `table` y se reconstruye completo en cada corrida, así que una corrección se aplica sola a todo el historial.
- **Métricas calculadas como totales entre totales** (`sum(revenue) / sum(orders)`), nunca promedios de promedios.
- **Perfiles de Compose:** Metabase (`bi`) y Kafka UI (`ui`) son opcionales; el pipeline no los necesita y así no gastan memoria siempre.
- **Contenedores desechables:** todo el estado vive en volúmenes o en Postgres; eliminar y recrear un contenedor siempre es seguro.
- **Mantenimiento del lake:** el almacenamiento nunca borra archivos por su cuenta (nada de TTL en SeaweedFS ni *lifecycle* en S3): solo Delta sabe qué archivos usa cada versión. Por eso la limpieza es `VACUUM`.
- **Seguridad:** secretos en `.env`, puertos solo en `127.0.0.1`, Airflow sin acceso al socket de Docker, imágenes sin usuario root (`USER` explícito), actions fijadas por SHA (ver CVE-2026-33634, el compromiso de `trivy-action`).

## Recursos medidos

Pico de memoria por servicio durante una corrida de `orders_hourly` con Metabase encendido (medido con `scripts/peak-mem.sh`, que dispara una corrida y registra el máximo de cada contenedor):

| Servicio | Pico (MiB) | Límite (MiB) |
|---|---|---|
| spark-worker (daemon + executors de la ingesta y del Thrift Server) | 2 879 | 4 096 |
| spark-thrift | 1 846 | 2 048 |
| airflow-scheduler (incluye el driver de Spark y dbt) | 1 602 | 2 560 |
| metabase | 1 585 | 1 792 |
| airflow-apiserver (2 workers) | 749 | 1 024 |
| kafka | 641 | 1 024 |
| airflow-dag-processor | 378 | 768 |
| seaweedfs | 302 | 512 |
| spark-master | 293 | 1 536 |
| postgres | 144 | 512 |
| producer | 30 | 256 |
| **Total simultáneo** | **~10 100** | |

Los servicios Java (Kafka, Spark, Metabase) ocupan su heap completo al arrancar, así que su uso refleja su configuración más que su necesidad: su límite es *heap + memoria fuera del heap + margen*.

## Problemas conocidos

| Síntoma | Causa | Solución |
|---|---|---|
| Metabase: `The schema goldnull cannot be found` | El conector Spark SQL concatena un `null` cuando las opciones JDBC están vacías | Opciones adicionales JDBC: `;transportMode=binary` |
| Metabase: `Timed out after 10.0 s` al conectar | El Thrift Server (1 core) está ocupado con `dbt build` | Reintentar fuera de la corrida, o subir `MB_DB_CONNECTION_TIMEOUT_MS` |
| `network ... not found` al levantar Metabase | Contenedores detenidos que apuntan a una red ya borrada | `docker compose --profile bi rm -sf metabase metabase-db-init` y `make bi-up` |
| Tareas de Airflow: `Could not reach the Execution API server` | El apiserver saturado (por ejemplo, la UI refrescándose con la máquina muy cargada) | `AIRFLOW__API__WORKERS: "2"` (ya configurado) y no saturar la máquina |
| En WSL2 todo se vuelve lento | Windows y la VM de WSL compitiendo por la RAM | Fijar `memory=` en `.wslconfig` y dejar margen para Windows |

## VM en AWS (siguiente etapa)

El mismo `docker-compose.yml`, sin cambios, en un servidor Linux. Sigues administrando cada herramienta tú mismo, pero en una máquina real.

- [ ] Instancia EC2 con **16 GB de RAM y 4 vCPU** (el pico medido es ~10 GB; una de 8 GB no alcanza) y disco EBS para los volúmenes.
- [ ] Acceso **solo por SSH con llave**; el security group sin puertos abiertos a internet más que el 22, y de preferencia solo para tu IP.
- [ ] Clonar el repo, copiar el `.env` por un canal seguro (nunca por git) y `make up`.
- [ ] Ver las interfaces con **túneles SSH** en lugar de abrir puertos: `ssh -L 8080:127.0.0.1:8080 -L 3000:127.0.0.1:3000 ubuntu@<ip>`.
- [ ] **Apagar la instancia cuando no se use**: se cobra por hora encendida (el disco EBS se cobra aunque esté apagada).
- [ ] Con el stack corriendo 24/7, vigilar el crecimiento del lake: el DAG `lake_maintenance` ya hace `OPTIMIZE` + `VACUUM` cada semana.

---

# Parte 2 · Servicios administrados de AWS (plan)

Cuando cada pieza esté dominada en la VM, se reemplaza una por una por su servicio administrado, para entender **qué problema resuelve cada uno** y cuánto cuesta. La lógica (el producer, `ingest_bronze.py`, los modelos de dbt y los DAGs) se mantiene; cambian la infraestructura y la configuración.

| Pieza local | Candidato administrado | Qué cambia |
|---|---|---|
| SeaweedFS | **Amazon S3** | `s3a://lake` pasa a un bucket real, con permisos por IAM en lugar de llaves en el `.env` |
| Metastore Derby del Thrift Server | **AWS Glue Data Catalog** | El catálogo de tablas deja de vivir en un volumen |
| Kafka | **Amazon MSK** (o MSK Serverless) | Sin administrar brokers ni KRaft |
| Spark standalone | **EMR Serverless** o **AWS Glue** | Sin clúster encendido todo el tiempo: se paga por job |
| Spark Thrift Server (motor SQL de dbt y Metabase) | Por definir: **Amazon Athena** o EMR | Implica revisar el adaptador de dbt y la conexión de Metabase |
| Airflow | **Amazon MWAA** | Sin administrar scheduler, apiserver ni Postgres de Airflow |
| PostgreSQL | **Amazon RDS** | Respaldos y parches administrados |
| Metabase | Metabase en **ECS/Fargate**, o **Amazon QuickSight** | |
| Secretos del `.env` | **AWS Secrets Manager** | |

Pendientes de la migración: el costo de cada servicio frente a la VM, la red (VPC, subredes privadas) y la infraestructura como código.

---

## Estructura del repo

```text
orders-pipeline/
├── docker-compose.yml        # Todos los servicios, con límites de memoria; perfiles bi y ui
├── .env.example              # Variables de ejemplo; el .env real no se sube
├── Makefile                  # Comandos de operación
├── producer/                 # Pedidos falsos con Faker hacia Kafka
├── spark/
│   ├── Dockerfile            # Spark 3.5.9 con los jars de Delta, Kafka y S3
│   ├── conf/spark-defaults.conf
│   ├── jobs/ingest_bronze.py # Kafka -> bronze (availableNow + checkpoint)
│   └── sql/register_tables.sql
├── dbt/
│   ├── models/silver/        # stg_orders (incremental, merge)
│   ├── models/gold/          # fct_sales_daily, fct_sales_by_city, dim_products
│   ├── macros/               # seeds Delta, nombres de esquema, mantenimiento del lake
│   ├── seeds/products.csv
│   └── tests/
├── airflow/
│   ├── Dockerfile            # Airflow 3.4 + Java 17 + Spark 3.5.9 + dbt en su propio venv
│   ├── dags/                 # orders_hourly, lake_maintenance, dbt_build
│   └── plugins/pipeline_alerts.py
├── scripts/peak-mem.sh       # Medición del pico de memoria
├── imgs/                     # Capturas del README
└── .github/workflows/ci.yml  # Trivy, compose, dbt, sqlfluff y prueba de humo
```
