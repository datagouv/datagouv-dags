"""Grist reads for the candidates table and candidate-id filtering."""

import re
from dataclasses import dataclass

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.utils.grist import GristTable

# data.gouv.fr dataset ids are MongoDB ObjectIds (24 lowercase hex). Not a
# contract: check against real ids (or the data.gouv API) if the format ever
# stops matching accepted values.
DATASET_ID_RE = re.compile(r"^[0-9a-f]{24}$")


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

    @property
    def needs_attention(self) -> bool:
        """True when the run is abnormal: unfilled rows, redundant rows, or invalid ids present."""
        return (
            self.unfilled_row_count > 0
            or self.redundant_row_count > 0
            or self.invalid_row_count > 0
        )


@dataclass(frozen=True)
class CandidateExtract:
    """Valid candidate ids for enrichment, plus the extraction summary.

    - ``ids``: deduplicated valid dataset ids, in first occurrence order.
    - ``summary``: run-level counts and anomalous ids, the notification payload.
    """

    ids: tuple[str, ...]
    summary: CandidateExtractSummary


def read_candidates_table() -> pd.DataFrame:
    """Fetch the Grist candidates table."""
    return GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE).to_dataframe(
        columns_labels=False,
    )


def _is_valid_id(id_: str) -> bool:
    """True when the id looks like a data.gouv.fr dataset id (MongoDB ObjectId).

    The id lands in data.gouv API paths/queries and in Tchap messages, so only
    the exact 24-hex format is accepted: slugs, UUIDs, and any value with
    URL/control characters (or an oversized string) are rejected outright.
    """
    return DATASET_ID_RE.fullmatch(id_) is not None


def extract_candidate_ids(table: pd.DataFrame) -> CandidateExtract:
    """Filter blank (NaN/empty/whitespace), duplicate and invalid dataset ids.

    Returns the valid ids for enrichment plus a summary of the anomalies for
    the final notification. Grist has no unique constraint on the dataset-id
    column, so duplicate rows are deduplicated for processing (first occurrence,
    order preserved); the distinct duplicated and invalid ids are kept to alert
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
    valid = [id_ for id_ in filled if _is_valid_id(id_)]

    # empty values
    unfilled_row_count = len(values) - len(filled)

    # invalid values - kept for notifying
    invalid_ids = tuple(dict.fromkeys(id_ for id_ in filled if not _is_valid_id(id_)))
    # (including duplicates)
    invalid_row_count = sum(1 for id_ in filled if not _is_valid_id(id_))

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
