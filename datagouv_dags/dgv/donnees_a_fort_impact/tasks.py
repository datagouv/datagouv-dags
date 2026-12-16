"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging

from airflow.sdk import task

from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateIds,
    extract_candidate_ids,
    read_candidates_table,
)


@task()
def get_candidate_dataset_ids() -> CandidateIds:
    """Read the Grist candidates table, filter ids and log the list and its count."""
    candidates = extract_candidate_ids(read_candidates_table())
    logging.info(
        f"Found {len(candidates.ids)} datasets in Grist table "
        f"{GRIST_CANDIDATES_TABLE}: {candidates.ids}"
    )
    return candidates
