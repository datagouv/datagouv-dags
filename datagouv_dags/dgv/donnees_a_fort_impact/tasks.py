"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging

from airflow.sdk import get_current_context, task

from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateExtract,
    extract_candidate_ids,
    read_candidates_table,
)
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    FAILURE_ALERT,
    send_summary_notification,
)


@task(on_failure_callback=[FAILURE_ALERT])
def extract_candidates() -> CandidateExtract:
    """Read the Grist candidates table, filter ids and log the list and its count."""
    extract = extract_candidate_ids(read_candidates_table())
    logging.info(
        f"Found {len(extract.ids)} datasets in Grist table "
        f"{GRIST_CANDIDATES_TABLE}: {extract.ids}"
    )
    return extract


@task(trigger_rule="all_done", on_failure_callback=[FAILURE_ALERT])
def notification(extract: CandidateExtract | None) -> None:
    """Send a Tchap alert when the run is abnormal; stay silent on success."""
    run_id = get_current_context()["run_id"]
    send_summary_notification(extract.summary if extract is not None else None, run_id)
