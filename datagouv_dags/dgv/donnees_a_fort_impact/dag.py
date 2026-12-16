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

from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.tasks import (
    build_summary,
    get_candidate_dataset_ids,
    notification,
)

default_args = {
    "retries": 5,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id=DAG_ID,
    schedule="0 7 * * *",
    start_date=datetime(2026, 12, 15),
    catchup=False,
    dagrun_timeout=timedelta(minutes=30),
    tags=["datagouv", "grist", "donnees-a-fort-impact"],
    default_args=default_args,
):
    notification(build_summary(get_candidate_dataset_ids()))
