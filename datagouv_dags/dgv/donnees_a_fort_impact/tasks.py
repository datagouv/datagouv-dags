"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging

from airflow.sdk import task

from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import get_alert_logger
from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.datagouv import get_dataset_metadata
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    extract_candidate_ids,
    read_candidates_table,
)
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    FAILURE_ALERT,
    send_summary_notification,
)

alert_logger = get_alert_logger()


@task(on_failure_callback=[FAILURE_ALERT])
def extract_candidates() -> tuple[str, ...]:
    """Read the Grist candidates table, filter ids and log the list and its count."""
    extract = extract_candidate_ids(read_candidates_table())
    logging.info(
        f"Found {len(extract.ids)} datasets in Grist table "
        f"{GRIST_CANDIDATES_TABLE}: {extract.ids}"
    )
    if extract.summary.found == 0:
        alert_logger.warning("Aucun ID de dataset détecté (table vide)")
    if extract.summary.unfilled_row_count > 0:
        alert_logger.warning(
            f"ID de dataset manquants : {extract.summary.unfilled_row_count}"
        )
    if extract.summary.redundant_row_count > 0:
        alert_logger.warning(
            f"ID de dataset en doublon : {extract.summary.redundant_row_count}"
        )
    if extract.summary.invalid_row_count > 0:
        alert_logger.warning(
            f"ID de dataset invalides : {extract.summary.invalid_row_count}"
        )
    return extract.ids


@task(on_failure_callback=[FAILURE_ALERT])
def log_candidate_titles(ids: tuple[str, ...]) -> None:
    """Fetch each candidate's title from data.gouv and log the unreachable ones."""
    unreachable = 0
    for dataset_id in ids:
        payload = get_dataset_metadata(dataset_id)
        if payload is None:
            logging.warning(f"Dataset {dataset_id} not found on data.gouv, skipping")
            unreachable += 1
            continue
        logging.info(f"Dataset {dataset_id}: {payload['title']}")
    if unreachable > 0:
        alert_logger.warning(f"Jeux de données injoignables : {unreachable}")


@task(trigger_rule="all_done", on_failure_callback=[FAILURE_ALERT])
def notification() -> None:
    """Send a Tchap alert when the run logged anomalies; stay silent on success."""
    send_summary_notification()
