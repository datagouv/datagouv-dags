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

from datagouv_dags.data_processing.assemblee_nationale.petitions.task_functions import (
    TMP_FOLDER,
    gather_petitions,
    notification,
    publish_on_datagouv,
    send_petitions_to_s3,
)
from datagouv_dags.utils.tasks import clean_up_folder

with DAG(
    dag_id="data_processing_an_petitions",
    # every monday morning
    schedule="0 2 * * 1",
    start_date=datetime(2025, 7, 29),
    catchup=False,
    dagrun_timeout=timedelta(minutes=240),
    tags=["data_processing", "assemble_nationale", "petitions"],
):
    (
        clean_up_folder(TMP_FOLDER, recreate=True)
        >> gather_petitions()
        >> send_petitions_to_s3()
        >> publish_on_datagouv()
        >> clean_up_folder(TMP_FOLDER)
        >> notification()
    )
