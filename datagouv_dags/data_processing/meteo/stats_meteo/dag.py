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

from datagouv_dags.data_processing.meteo.stats_meteo.task_functions import (
    TMP_FOLDER,
    gather_meteo_stats,
    notification,
    send_to_s3,
)
from datagouv_dags.utils.tasks import clean_up_folder

default_args = {
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="data_processing_stats_meteo",
    schedule="0 4 1 * *",
    start_date=datetime(2024, 6, 1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=20),
    tags=["data_processing", "meteo"],
    default_args=default_args,
):
    (
        clean_up_folder(TMP_FOLDER, recreate=True)
        >> gather_meteo_stats()
        >> send_to_s3()
        >> notification()
        >> clean_up_folder(TMP_FOLDER)
    )
