import logging

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.task_functions import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DOC_ID,
    get_candidate_dataset_ids,
)


class FakeGristTable:
    def __init__(self, df):
        self.df = df
        self.to_dataframe_calls = []

    def to_dataframe(self, columns_labels=True, usecols=None):
        self.to_dataframe_calls.append((columns_labels, usecols))
        return self.df


def patch_grist_table(monkeypatch, df):
    table = FakeGristTable(df)

    def fake_grist_table(doc_id, table_id):
        table.doc_id = doc_id
        table.table_id = table_id
        return table

    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.task_functions.GristTable",
        fake_grist_table,
    )
    return table


def test_logs_full_list_and_count(monkeypatch, caplog):
    table = patch_grist_table(
        monkeypatch,
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: ["abc", "def"]}),
    )
    with caplog.at_level(logging.INFO):
        ids = get_candidate_dataset_ids()
    assert ids == ["abc", "def"]
    assert table.doc_id == GRIST_DOC_ID
    assert table.table_id == GRIST_CANDIDATES_TABLE
    assert table.to_dataframe_calls == [(False, None)]
    assert (
        "Found 2 datasets in Grist table Datasets_candidats: ['abc', 'def']"
        in caplog.text
    )


def test_drops_empty_and_nan_ids(monkeypatch, caplog):
    patch_grist_table(
        monkeypatch,
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: ["abc", None, "  ", "def"]}),
    )
    with caplog.at_level(logging.INFO):
        ids = get_candidate_dataset_ids()
    assert ids == ["abc", "def"]
    assert "Found 2 datasets" in caplog.text


def test_empty_table_logs_zero_and_returns_empty_list(monkeypatch, caplog):
    patch_grist_table(monkeypatch, pd.DataFrame())
    with caplog.at_level(logging.INFO):
        ids = get_candidate_dataset_ids()
    assert ids == []
    assert "Found 0 datasets" in caplog.text
