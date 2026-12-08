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

from datagouv_dags.data_processing.meteo.pnt_monitor.task_functions import (
    consolidate_logs,
    dump_and_send_tree,
    notification,
    scan_pnt_files,
)

default_args = {
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="data_processing_pnt_monitor",
    schedule="0 */3 * * *",
    start_date=datetime(2024, 10, 1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=180),
    tags=["data_processing", "meteo", "pnt"],
    default_args=default_args,
):
    scan_pnt_files() >> notification()
    dump_and_send_tree()
    consolidate_logs()
