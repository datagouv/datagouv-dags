import logging

from airflow.sdk import task

from datagouv_dags.utils.grist import GristTable

GRIST_DOC_ID = "dwpVhawQoWUKjZWkpueoUk"
GRIST_CANDIDATES_TABLE = "Datasets_candidats"
GRIST_ID_DATASET_COLUMN = "id_dataset"


@task()
def get_candidate_dataset_ids() -> list[str]:
    """Read the Grist candidates table, log the full list of dataset ids and its count."""
    df = GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE).to_dataframe(
        columns_labels=False,
    )
    if GRIST_ID_DATASET_COLUMN in df.columns:
        ids = [
            value
            for value in df[GRIST_ID_DATASET_COLUMN].dropna().astype(str).str.strip().tolist()
            if value
        ]
    else:
        ids = []
    logging.info(f"Found {len(ids)} datasets in Grist table {GRIST_CANDIDATES_TABLE}: {ids}")
    return ids
