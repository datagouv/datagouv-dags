import pathlib
import sys

sys.path.insert(
    0,
    str(
        next(
            p
            for p in pathlib.Path(__file__).resolve().parents
            if (p / "datagouv_dags").is_dir()
        )
    ),
)

from datetime import datetime, timedelta

from airflow.sdk import DAG

from datagouv_dags.meta.task_functions import monitor_dags, notification

with DAG(
    dag_id="meta_dag",
    schedule="0 12 * * *",
    start_date=datetime(2024, 8, 10),
    dagrun_timeout=timedelta(minutes=240),
    tags=["monitoring"],
    catchup=False,
):
    monitor_dags() >> notification()
