import pandas as pd
import pytest

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    extract_candidate_ids,
    read_candidates_table,
)


class FakeGristTable:
    def __init__(self, df):
        self.df = df
        self.to_dataframe_calls = []

    def to_dataframe(self, columns_labels=True, usecols=None):
        self.to_dataframe_calls.append((columns_labels, usecols))
        return self.df


def test_read_candidates_table_uses_candidates_config(monkeypatch):
    table = FakeGristTable(pd.DataFrame({GRIST_DATASET_ID_COLUMN: ["abc"]}))

    def fake_grist_table(doc_id, table_id):
        table.doc_id = doc_id
        table.table_id = table_id
        return table

    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.grist.GristTable",
        fake_grist_table,
    )
    assert read_candidates_table().equals(table.df)
    assert table.doc_id == GRIST_DOC_ID
    assert table.table_id == GRIST_CANDIDATES_TABLE
    assert table.to_dataframe_calls == [(False, None)]


def test_extracts_only_filled_ids():
    ids = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: ["abc", None, "  ", "def", ""]})
    )
    assert ids.ids == ["abc", "def"]


def test_counts_empty_nan_and_blank_rows_as_unfilled():
    ids = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: ["abc", None, "  ", "def", ""]})
    )
    assert ids.unfilled_rows == 3


def test_missing_column_raises():
    with pytest.raises(ValueError, match="missing from the candidates table"):
        extract_candidate_ids(pd.DataFrame({"other": [1, 2]}))


def test_empty_table():
    ids = extract_candidate_ids(pd.DataFrame({GRIST_DATASET_ID_COLUMN: []}))
    assert ids.ids == []
    assert ids.unfilled_rows == 0
