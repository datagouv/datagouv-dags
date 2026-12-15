"""Tasks for the "Jeux de données à fort impact" DAG.

Grist table schema (doc `dwpVhawQoWUKjZWkpueoUk`, table
`Datasets_candidats`) and who fills each column:

The ``q_*`` prefix marks a quality score of the criterium it names (0/1, or
0/.5/1 for ``q_api``); the stem without the prefix keeps the raw value,
e.g. ``download_count`` (figure) vs ``q_download_count`` (score).

DAG-written columns
- organization (Text): data.gouv organization name.
- license_type (Text): data.gouv ``license``.
- dataset_url_slug (Text): data.gouv ``slug``.
- dataset_title (Text): data.gouv ``title``.
- download_count (Numeric): sum of downloads over the last 12 complete
  months (metric-api).
- reuse_count (Numeric): data.gouv ``metrics.reuses``.
- q_has_tags (Numeric 0/1): dataset has at least one tag.
- tags (Text): list of dataset tags.
- q_description (Numeric 0/1): quality ``dataset_description_quality``.
- q_update_frequency (Numeric 0/1): quality ``update_frequency``.
- q_update_on_time (Numeric 0/1): quality ``update_fulfilled``.
- q_resources_docs (Numeric 0/1): quality ``resources_documentation``.
- q_has_open_format (Numeric 0/1): quality ``has_open_format``.
- q_spatial_coverage (Numeric 0/1): quality ``spatial``.
- q_temporal_coverage (Numeric 0/1): quality ``temporal_coverage``.
- q_api (Numeric 0/.5/1): open API / restricted API / no API.
- dag_run_date (Date): date of the DAG run.
- dag_log (Text): log line for this run.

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
