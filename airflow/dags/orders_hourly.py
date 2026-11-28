"""Fase 5, paso 3: el pipeline completo, cada hora.

    ingest_bronze  ->  dbt_source_freshness  ->  dbt_build

1. ingest_bronze: spark-submit de ingest_bronze.py al clúster (Kafka -> bronze).
   El driver corre dentro de este contenedor; los executors, en el spark-worker.
2. dbt_source_freshness: confirma que bronze recibió datos recientes.
3. dbt_build: construye silver y gold y corre los tests.

Si una tarea falla, las siguientes no corren, el DAG queda en rojo y llega un aviso a Discord
(on_failure_callback, ver airflow/plugins/pipeline_alerts.py).

Las tareas que escriben en el lake (ingest_bronze, dbt_build) usan el pool "lake", que tiene
un solo lugar y lo comparte lake_maintenance: así OPTIMIZE/VACUUM nunca corren a la vez que ellas.
"""

from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from pipeline_alerts import notify_failure  # vive en airflow/plugins/, que está en el sys.path

DBT = "cd /opt/airflow/dbt && dbt"


@dag(
    dag_id="orders_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 11, 1),
    catchup=False,       # no intenta recuperar las horas en que todo estuvo apagado
    max_active_runs=1,   # nunca dos corridas a la vez (Delta: un solo escritor por tabla)
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        # En default_args se aplica a CADA tarea: el aviso dice cuál falló.
        # Solo se dispara en el último intento; el primer fallo cuenta como reintento.
        "on_failure_callback": notify_failure,
    },
    tags=["pipeline"],
)
def orders_hourly():
    ingest = SparkSubmitOperator(
        task_id="ingest_bronze",
        application="/opt/spark/jobs/ingest_bronze.py",
        conn_id="spark_default",  # spark://spark-master:7077, definida en docker-compose.yml
        name="ingest_bronze",
        conf={
            # Los executors se conectan de regreso al driver por el nombre de este contenedor.
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
        },
        verbose=False,
        pool="lake",
    )

    freshness = BashOperator(task_id="dbt_source_freshness", bash_command=f"{DBT} source freshness")
    build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build", pool="lake")

    ingest >> freshness >> build


orders_hourly()
