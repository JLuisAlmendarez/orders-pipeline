"""Fase 6 (extra): mantenimiento semanal del lake.

    optimize_vacuum

Corre la macro de dbt maintain_delta_tables (dbt/macros/maintain_delta_tables.sql):
OPTIMIZE junta los archivos pequeños de cada tabla Delta y VACUUM borra los de versiones
con más de 7 días. Va por el mismo Thrift Server que dbt_build.

Comparte el pool "lake" (1 lugar) con las tareas de orders_hourly que escriben en el lake:
si coinciden, una espera a la otra en vez de chocar en la misma tabla Delta.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from pipeline_alerts import notify_failure


@dag(
    dag_id="lake_maintenance",
    schedule="@weekly",            # domingo 00:00 UTC (sábado 18:00 en México)
    start_date=datetime(2026, 11, 1),
    # catchup=False no salta la semana: si la máquina estaba apagada el domingo,
    # al encenderla corre UNA vez la semana pendiente (no todas las que faltaron).
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "on_failure_callback": notify_failure,
    },
    tags=["mantenimiento"],
)
def lake_maintenance():
    BashOperator(
        task_id="optimize_vacuum",
        bash_command="cd /opt/airflow/dbt && dbt run-operation maintain_delta_tables",
        pool="lake",
        execution_timeout=timedelta(hours=1),
    )


lake_maintenance()
