"""Tasks for the "Jeux de données à fort impact" DAG.

Grist table schema (doc `dwpVhawQoWUKjZWkpueoUk`, table
`Datasets_candidats`) and who fills each column:

DAG-written columns
- organisation (Text): data.gouv organization name.
- license_type (Text): data.gouv ``license``.
- URL_slug_ (Text): data.gouv ``slug``.
- jeu_de_donnees (Text): data.gouv ``title``.
- nb_telechargements (Numeric): sum of downloads over the last 12 complete
  months (metric-api).
- nb_reutilisations (Numeric): data.gouv ``metrics.reuses``.
- q_tags (Numeric 0/1): dataset has at least one tag.
- q_description (Numeric 0/1): quality ``dataset_description_quality``.
- q_update_frequency (Numeric 0/1): quality ``update_frequency``.
- q_update_fulfilled (Numeric 0/1): quality ``update_fulfilled``.
- q_resources_doc (Numeric 0/1): quality ``resources_documentation``.
- q_open_format (Numeric 0/1): quality ``has_open_format``.
- q_spatial (Numeric 0/1): quality ``spatial``.
- q_has_resources (Numeric 0/1): quality ``has_resources``.
- q_temporal_coverage (Numeric 0/1): quality ``temporal_coverage``.
- q_api (Numeric 0/.5/1): open API / restricted API / no API.
- date_mise_a_jour (Date): date of the DAG run.

Grist formula columns (never written)
- url_id (Text), q_license, q_telechargements, q_reutilisations,
  criteres_obligatoires_presents, criteres_a_ameliorer, score,
  label_recommande (Bool).

Editable-in-Grist columns (never written)
- id_dataset (Text, key), description_ia, validation_ministere_ou_producteur,
  label_attribue (Bool), ministere_tutelle.
"""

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
            for value in df[GRIST_ID_DATASET_COLUMN]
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
