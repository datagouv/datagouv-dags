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

from datagouv_dags.dgv.stats.task_functions import (
    TMP_FOLDER,
    create_year_if_missing,
    update_year,
)
from datagouv_dags.utils.tasks import clean_up_folder

default_args = {
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dgv_stats",
    schedule="55 5 * * *",
    start_date=datetime(2023, 10, 15),
    catchup=False,
    dagrun_timeout=timedelta(minutes=20),
    tags=["datagouv", "stats", "metrics"],
    default_args=default_args,
):
    (
        clean_up_folder(TMP_FOLDER, recreate=True)
        >> create_year_if_missing()
        >> update_year()
        >> clean_up_folder(TMP_FOLDER)
    )
