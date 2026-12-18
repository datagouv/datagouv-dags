"""Grist identifiers and column schema for the candidates table.

Doc `dwpVhawQoWUKjZWkpueoUk`, table `Datasets_candidats`.

The ``q_*`` prefix marks a quality score of the criterium it names (0/1, or
0/.5/1 for ``q_api``); the stem without the prefix keeps the raw value,
e.g. ``download_count`` (figure) vs ``q_download_count`` (score).

DAG-written columns
- organization (Text): publishing organization name.
- license_type (Text): dataset license id (``fr-lo``, ``lov2``, ``odc-odbl``...).
- dataset_url_slug (Text): dataset page URL in slug form
  (``https://www.data.gouv.fr/datasets/<slug>``).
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
- dataset_url_id (Text): dataset page URL in id form
  (``https://www.data.gouv.fr/datasets/<id>``).
- q_license (Numeric 0/1): 1 if the license is open.
- q_download_count (Numeric 0-1): downloads normalized between 0 and 1.
- q_reuse_count (Numeric 0-1): reuses normalized between 0 and 1.
- has_mandatory_criteria (Bool): all mandatory criteria are met.
- criteria_to_improve (Text): criteria below their reference threshold.
- overall_score (Numeric): global quality score as a 0-1 float.
- label_recommended (Bool): the dataset deserves the label.

Editable-in-Grist columns (never written)
- dataset_id (Text, key): data.gouv.fr dataset id (a 24-char lowercase hex
  MongoDB ObjectId, e.g. ``5c4ae55a634f4117716d5656``).
- short_description (Text): one-line description.
- comment (Text): free-text note.
- ministere_validation_status (Text): validation workflow state.
- label_granted (Bool): the label has been granted to the dataset.
- ministere (Text): ministry in charge of the organization.
"""

# prod
# GRIST_DOC_ID = "dwpVhawQoWUKjZWkpueoUk"
# @sylvain.lesage
GRIST_DOC_ID = "mVXNhjCEiFop"

GRIST_CANDIDATES_TABLE = "Candidate_datasets"
GRIST_DATASET_ID_COLUMN = "dataset_id"
GRIST_DATASET_TITLE_COLUMN = "dataset_title"
GRIST_DAG_RUN_DATE_COLUMN = "dag_run_date"
GRIST_DAG_LOG_COLUMN = "dag_log"
DAG_ID = "dgv_donnees_a_fort_impact"
