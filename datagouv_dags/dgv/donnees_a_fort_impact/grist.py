"""Grist reads for the candidates table and candidate-id filtering."""

from dataclasses import dataclass

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.utils.grist import GristTable


@dataclass(frozen=True)
class CandidateIds:
    """Dataset ids to enrich, plus how many candidate rows were left unfilled."""

    ids: list[str]
    unfilled_rows: int


def read_candidates_table() -> pd.DataFrame:
    """Fetch the Grist candidates table."""
    return GristTable(GRIST_DOC_ID, GRIST_CANDIDATES_TABLE).to_dataframe(
        columns_labels=False,
    )


def extract_candidate_ids(table: pd.DataFrame) -> CandidateIds:
    """Filter out blank (NaN/empty/whitespace) dataset ids; count what remains."""
    if GRIST_DATASET_ID_COLUMN not in table.columns:
        raise ValueError(
            f"Column {GRIST_DATASET_ID_COLUMN!r} is missing from the candidates table"
        )
    values = table[GRIST_DATASET_ID_COLUMN].fillna("").astype(str).str.strip()
    ids = values[values != ""].tolist()
    return CandidateIds(ids=ids, unfilled_rows=len(values) - len(ids))
