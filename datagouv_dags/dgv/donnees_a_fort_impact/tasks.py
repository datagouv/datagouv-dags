"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging

from airflow.sdk import get_current_context, task

from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateIds,
    extract_candidate_ids,
    read_candidates_table,
)
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    FAILURE_ALERT,
    RunSummary,
    send_summary_notification,
)


@task(on_failure_callback=[FAILURE_ALERT])
def get_candidate_dataset_ids() -> CandidateIds:
    """Read the Grist candidates table, filter ids and log the list and its count."""
    candidates = extract_candidate_ids(read_candidates_table())
    logging.info(
        f"Found {len(candidates.ids)} datasets in Grist table "
        f"{GRIST_CANDIDATES_TABLE}: {candidates.ids}"
    )
    return candidates


@task(on_failure_callback=[FAILURE_ALERT])
def build_summary(candidates: CandidateIds) -> RunSummary:
    """Initial run summary from the candidates table; later steps refine it."""
    return RunSummary(found=len(candidates.ids), unfilled=candidates.unfilled_rows)


@task(trigger_rule="all_done", on_failure_callback=[FAILURE_ALERT])
def notification(summary: RunSummary | None) -> None:
    """Send a Tchap alert when the run is abnormal; stay silent on success."""
    run_id = get_current_context()["run_id"]
    send_summary_notification(summary, run_id)
