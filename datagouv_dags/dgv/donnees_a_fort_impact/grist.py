"""Grist reads and writes for the candidates table and candidate enrichment."""

from dataclasses import dataclass
from enum import Enum
from typing import Callable

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DAG_LOG_COLUMN,
    GRIST_DAG_RUN_DATE_COLUMN,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DATASET_TITLE_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.dgv.donnees_a_fort_impact.datagouv import get_dataset_metadata
from datagouv_dags.dgv.donnees_a_fort_impact.failures import short_reason
from datagouv_dags.utils.datagouv import is_valid_dataset_id
from datagouv_dags.utils.grist import GristTable


@dataclass(frozen=True)
class CandidateExtractSummary:
    """Run-level counts and anomalous ids from a candidate extraction.

    - ``duplicate_ids``: distinct ids appearing more than once (first occurrence order).
    - ``invalid_ids``: distinct invalid ids, kept to alert maintainers (first occurrence order).
    - ``found``: number of valid candidate ids found.
    - ``unfilled_row_count``: number of candidate rows whose dataset-id cell is
      blank (NaN/empty/whitespace).
    - ``redundant_row_count``: number of rows that duplicate an id already present
      earlier in the table (the rows a maintainer should delete).
    - ``invalid_row_count``: number of rows holding an invalid dataset id, including
      repeated ones.
    """

    duplicate_ids: tuple[str, ...] = ()
    invalid_ids: tuple[str, ...] = ()
    found: int = 0
    unfilled_row_count: int = 0
    redundant_row_count: int = 0
    invalid_row_count: int = 0


@dataclass(frozen=True)
class CandidateExtract:
    """Valid candidate ids for enrichment, plus the extraction diagnostics.

    - ``ids``: deduplicated valid dataset ids, in first occurrence order.
    - ``summary``: run-level counts and anomalous ids, logged by the tasks.
    """

    ids: tuple[str, ...]
    summary: CandidateExtractSummary


def read_candidates_table() -> pd.DataFrame:
    """Fetch the Grist candidates table."""
    return GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE).to_dataframe(
        columns_labels=False,
    )


def extract_candidate_ids(table: pd.DataFrame) -> CandidateExtract:
    """Filter blank (NaN/empty/whitespace), duplicate and invalid dataset ids.

    Returns the valid ids for enrichment plus a summary of the anomalies for
    the tasks to log. Grist has no unique constraint on the dataset-id column,
    so duplicate rows are deduplicated for processing (first occurrence, order
    preserved); the distinct duplicated and invalid ids are kept to alert
    maintainers until the table is cleaned.
    """
    if GRIST_DATASET_ID_COLUMN not in table.columns:
        raise ValueError(
            f"Column {GRIST_DATASET_ID_COLUMN!r} is missing from the candidates table"
        )
    # Postel's law: whitespace is stripped (liberal acceptance) but only exact
    # 24-hex ObjectIds are sent onward (conservative emission), so benign
    # formatting never triggers an alert.
    values = table[GRIST_DATASET_ID_COLUMN].fillna("").astype(str).str.strip()

    filled = values[values != ""].tolist()
    valid = [id_ for id_ in filled if is_valid_dataset_id(id_)]

    # empty values
    unfilled_row_count = len(values) - len(filled)

    # invalid values - kept for notifying
    invalid_ids = tuple(
        dict.fromkeys(id_ for id_ in filled if not is_valid_dataset_id(id_))
    )
    # (including duplicates)
    invalid_row_count = sum(1 for id_ in filled if not is_valid_dataset_id(id_))

    # duplicate values - kept for notifying
    counts = {id_: valid.count(id_) for id_ in dict.fromkeys(valid)}
    ids = tuple(counts)
    redundant_row_count = sum(count - 1 for count in counts.values())
    duplicate_ids = tuple(id_ for id_, count in counts.items() if count > 1)

    return CandidateExtract(
        ids=ids,
        summary=CandidateExtractSummary(
            found=len(ids),
            unfilled_row_count=unfilled_row_count,
            invalid_row_count=invalid_row_count,
            invalid_ids=invalid_ids,
            redundant_row_count=redundant_row_count,
            duplicate_ids=duplicate_ids,
        ),
    )


class EnrichOutcome(Enum):
    """Result of enriching one candidate row, mirrored in ``dag_log``.

    - ``ENRICHED``: metadata fetched and the row updated.
    - ``UNREACHABLE``: dataset deleted on data.gouv (404/410), row skipped.
    - ``ERROR``: unexpected fetch/write failure, short reason stored in ``dag_log``.
    """

    ENRICHED = "enriched"
    UNREACHABLE = "unreachable"
    ERROR = "error"


def update_candidate_row(
    dataset_id: str,
    values: dict,
    *,
    table: GristTable | None = None,
) -> None:
    """Idempotently write ``values`` into the candidates row keyed by ``dataset_id``."""
    (table or GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE)).update_records(
        conditions={GRIST_DATASET_ID_COLUMN: dataset_id},
        new_values=values,
    )


def enrich_candidate_row(
    dataset_id: str,
    run_date: str,
    *,
    metadata: Callable[[str], dict | None] | None = None,
    table: GristTable | None = None,
) -> EnrichOutcome:
    """Enrich one candidate row from its data.gouv metadata; never raises.

    Writes ``dataset_title`` and ``dag_run_date`` on success, ``dag_run_date``
    plus a ``dag_log`` verdict otherwise (``unreachable`` on a deleted dataset,
    a short ``error:`` reason on an unexpected failure). One bad dataset never
    blocks its siblings: ``metadata`` is resolved lazily so tests can monkeypatch
    the module-level ``get_dataset_metadata`` or inject one directly.
    """
    fetch = metadata or get_dataset_metadata
    try:
        payload = fetch(dataset_id)
    except Exception as exc:
        update_candidate_row(
            dataset_id,
            {
                GRIST_DAG_RUN_DATE_COLUMN: run_date,
                GRIST_DAG_LOG_COLUMN: f"error: {short_reason(exc)}",
            },
            table=table,
        )
        return EnrichOutcome.ERROR
    if payload is None:
        update_candidate_row(
            dataset_id,
            {
                GRIST_DAG_RUN_DATE_COLUMN: run_date,
                GRIST_DAG_LOG_COLUMN: EnrichOutcome.UNREACHABLE.value,
            },
            table=table,
        )
        return EnrichOutcome.UNREACHABLE
    update_candidate_row(
        dataset_id,
        {
            GRIST_DATASET_TITLE_COLUMN: payload["title"],
            GRIST_DAG_RUN_DATE_COLUMN: run_date,
            GRIST_DAG_LOG_COLUMN: EnrichOutcome.ENRICHED.value,
        },
        table=table,
    )
    return EnrichOutcome.ENRICHED
