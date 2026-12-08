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

from datagouv_dags.dgv.edito.task_functions import (
    create_edito_post,
    notification,
)

default_args = {
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dgv_edito_post_and_tweet",
    schedule="0 8 1 * *",
    start_date=datetime(2024, 8, 10),
    dagrun_timeout=timedelta(minutes=60),
    tags=["edito", "post", "twitter"],
    default_args=default_args,
    catchup=False,
):
    create_edito_post() >> notification()
