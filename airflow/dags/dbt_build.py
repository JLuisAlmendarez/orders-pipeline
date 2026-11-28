"""Fase 5, paso 2: dbt corriendo desde Airflow.

Revisa qué tan reciente es bronze y luego construye silver y gold con sus tests,
exactamente lo mismo que `make dbt-freshness` y `make dbt-build`, pero dentro de Airflow.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT = "cd /opt/airflow/dbt && dbt"


@dag(
    dag_id="dbt_build",
    schedule=None,  # por ahora solo a mano; en el paso 3 se une a la ingesta en un DAG cada hora
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["dbt"],
)
def dbt_build():
    # Avisa si bronze lleva más de 2 horas sin datos nuevos; falla si lleva más de 6.
    freshness = BashOperator(task_id="dbt_source_freshness", bash_command=f"{DBT} source freshness")

    # Seeds, modelos y tests, en el orden de dependencias. Si un test falla, la tarea falla.
    build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build")

    freshness >> build


dbt_build()
