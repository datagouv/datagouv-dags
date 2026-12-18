"""Typed TaskFlow tasks for the "Jeux de données à fort impact" DAG."""

import logging
from datetime import datetime, timezone

from airflow.sdk import task
from pendulum import DateTime

from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import get_alert_logger
from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    EnrichOutcome,
    enrich_candidate_row,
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
def enrich_candidate_datasets(
    ids: tuple[str, ...],
    data_interval_end: DateTime | None = None,
) -> tuple[int, int]:
    """Fetch each candidate's metadata and write its title, run date and log to Grist.

    One bad dataset never blocks its siblings: each row is enriched in its own
    ``try/except`` (via :func:`enrich_candidate_row`). Returns the
    ``(unreachable, failed)`` counts as a truthy value so the ``notification``
    collector picks this task's alert lines up.
    """
    run_date = (
        # data_interval_end should never be None if the DAG stays scheduled-based
        data_interval_end.date().isoformat()
        if data_interval_end is not None
        else datetime.now(timezone.utc).date().isoformat()
    )
    unreachable = 0
    failed = 0
    for dataset_id in ids:
        logging.info(f"Enriching dataset {dataset_id}")
        outcome = enrich_candidate_row(dataset_id, run_date)
        logging.info(f"Enriched dataset {dataset_id}: {outcome.value}")
        if outcome is EnrichOutcome.UNREACHABLE:
            unreachable += 1
        elif outcome is EnrichOutcome.ERROR:
            failed += 1
    if unreachable > 0:
        alert_logger.warning(f"Jeux de données injoignables : {unreachable}")
    if failed > 0:
        alert_logger.error(f"Jeux de données en échec d'enrichissement : {failed}")
    return unreachable, failed


@task(trigger_rule="all_done", on_failure_callback=[FAILURE_ALERT])
def notification() -> None:
    """Send a Tchap alert when the run logged anomalies; stay silent on success."""
    send_summary_notification()
