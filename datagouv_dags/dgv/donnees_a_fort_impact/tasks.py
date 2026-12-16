"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging

from airflow.sdk import get_current_context, task

from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateIds,
    extract_candidate_ids,
    read_candidates_table,
)
from datagouv_dags.dgv.donnees_a_fort_impact.summary import (
    RunSummary,
    format_summary_message,
)
from datagouv_dags.utils.tchap import send_message


@task()
def get_candidate_dataset_ids() -> CandidateIds:
    """Read the Grist candidates table, filter ids and log the list and its count."""
    candidates = extract_candidate_ids(read_candidates_table())
    logging.info(
        f"Found {len(candidates.ids)} datasets in Grist table "
        f"{GRIST_CANDIDATES_TABLE}: {candidates.ids}"
    )
    return candidates


@task()
def build_summary(candidates: CandidateIds) -> RunSummary:
    """Initial run summary from the candidates table; later steps refine it."""
    return RunSummary(found=len(candidates.ids), unfilled=candidates.unfilled_rows)


@task(trigger_rule="all_done")
def notification(summary: RunSummary | None) -> None:
    """Send a Tchap alert when the run is abnormal; stay silent on success."""
    run_id = get_current_context()["run_id"]
    if summary is None or summary.needs_attention:
        send_message(format_summary_message(summary, run_id))
