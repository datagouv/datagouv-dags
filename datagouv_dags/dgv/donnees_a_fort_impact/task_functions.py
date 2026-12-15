"""Tasks for the "Jeux de données à fort impact" DAG.

Grist table schema (doc `dwpVhawQoWUKjZWkpueoUk`, table
`Datasets_candidats`) and who fills each column:

The ``q_*`` prefix marks a quality score of the criterium it names (0/1, or
0/.5/1 for ``q_api``); the stem without the prefix keeps the raw value,
e.g. ``download_count`` (figure) vs ``q_download_count`` (score).

DAG-written columns
- organization (Text): publishing organization name.
- license_type (Text): dataset license id (``fr-lo``, ``lov2``, ``odc-odbl``...).
- dataset_url_slug (Text): dataset page URL built from its slug.
- dataset_title (Text): dataset title.
- download_count (Numeric): downloads over the last 12 complete months (metric-api).
- reuse_count (Numeric): number of reuses linked to the dataset.
- tags (Text): dataset tags, comma-separated.
- q_has_tags (Numeric 0/1): 1 if the dataset has at least one tag.
- q_description (Numeric 0/1): 1 if the dataset has a description.
- q_update_frequency (Numeric 0/1): 1 if it declares a update frequency.
- q_update_on_time (Numeric 0/1): 1 if the last update matches the declared frequency.
- q_resources_docs (Numeric 0/1): 1 if resources are documented or a document resource exists.
- q_has_open_format (Numeric 0/1): 1 if at least one resource has an open format.
- q_spatial_coverage (Numeric 0/1): 1 if spatial coverage is documented.
- q_temporal_coverage (Numeric 0/1): 1 if temporal coverage is documented.
- q_api (Numeric 0/.5/1): API access: open / restricted / none.
- dag_run_date (Date): date of the DAG run.
- dag_log (Text): outcome log line for this run.

Grist formula columns (never written)
- dataset_url_id (Text), q_license, q_download_count, q_reuse_count,
  has_mandatory_criteria, criteria_to_improve, overall_score,
  label_recommended (Bool).

Editable-in-Grist columns (never written)
- dataset_id (Text, key), short_description, comment,
  ministere_validation_status, label_granted (Bool), ministere.
"""

import logging

from airflow.sdk import task

from datagouv_dags.utils.grist import GristTable

GRIST_DOC_ID = "dwpVhawQoWUKjZWkpueoUk"
GRIST_CANDIDATES_TABLE = "Datasets_candidats"
GRIST_DATASET_ID_COLUMN = "dataset_id"


@task()
def get_candidate_dataset_ids() -> list[str]:
    """Read the Grist candidates table, log the full list of dataset ids and its count."""
    df = GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE).to_dataframe(
        columns_labels=False,
    )
    if GRIST_DATASET_ID_COLUMN in df.columns:
        ids = [
            value
            for value in df[GRIST_DATASET_ID_COLUMN]
            .dropna()
            .astype(str)
            .str.strip()
            .tolist()
            if value
        ]
    else:
        ids = []
    logging.info(
        f"Found {len(ids)} datasets in Grist table {GRIST_CANDIDATES_TABLE}: {ids}"
    )
    return ids
