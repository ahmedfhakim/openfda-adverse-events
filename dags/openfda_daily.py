from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT = "/workspaces/openfda-adverse-events"

with DAG(
    dag_id="openfda_daily_ingest",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,             # don't auto-create ~700 past runs; we'll backfill on purpose
    max_active_runs=2,         # at most 2 days at once, to stay polite to the API
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["openfda"],
) as dag:
    ingest_day = BashOperator(
        task_id="ingest_day",
        bash_command=(
            "docker run --rm --user $(id -u):$(id -g) -e OPENFDA_API_KEY "
            f"-v {PROJECT}/lake:/app/lake -v {PROJECT}/landing:/app/landing "
            "openfda-ingest --start {{ ds }}"
        ),
    )
