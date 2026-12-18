import pandas as pd
import pytest

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DAG_LOG_COLUMN,
    GRIST_DAG_RUN_DATE_COLUMN,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DATASET_TITLE_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    EnrichOutcome,
    enrich_candidate_row,
    extract_candidate_ids,
    read_candidates_table,
    update_candidate_row,
)

ID_A = "5c4ae55a634f4117716d5656"
ID_B = "534fff8ea3a7292c64a77f02"
RUN_DATE = "2026-12-17"


class FakeGristTable:
    def __init__(self, df=None):
        self.df = df
        self.to_dataframe_calls = []
        self.update_records_calls = []

    def to_dataframe(self, columns_labels=True, usecols=None):
        self.to_dataframe_calls.append((columns_labels, usecols))
        return self.df

    def update_records(self, conditions, new_values, query_params=None):
        self.update_records_calls.append((conditions, new_values, query_params))


def test_read_candidates_table_uses_candidates_config(monkeypatch):
    table = FakeGristTable(pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A]}))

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
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, None, "  ", ID_B, ""]})
    )
    assert extract.ids == (ID_A, ID_B)


def test_deduplicates_ids_keeping_first_occurrence():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, ID_B, ID_A, ID_A, ID_B]})
    )
    assert extract.ids == (ID_A, ID_B)
    assert extract.summary.redundant_row_count == 3
    assert extract.summary.duplicate_ids == (ID_A, ID_B)


def test_no_duplicates_counted_when_unique():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, ID_B]})
    )
    assert extract.ids == (ID_A, ID_B)
    assert extract.summary.redundant_row_count == 0
    assert extract.summary.duplicate_ids == ()


def test_drops_invalid_ids_and_reports_them():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, "../evil/path", "a\tb"]})
    )
    assert extract.ids == (ID_A,)
    assert extract.summary.invalid_row_count == 2
    assert set(extract.summary.invalid_ids) == {"../evil/path", "a\tb"}


def test_invalid_ids_not_counted_as_unfilled():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, None, "../x"]})
    )
    assert extract.ids == (ID_A,)
    assert extract.summary.invalid_row_count == 1
    assert extract.summary.unfilled_row_count == 1


def test_counts_empty_nan_and_blank_rows_as_unfilled():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, None, "  ", ID_B, ""]})
    )
    assert extract.summary.unfilled_row_count == 3


def test_missing_column_raises():
    with pytest.raises(ValueError, match="missing from the candidates table"):
        extract_candidate_ids(pd.DataFrame({"other": [1, 2]}))


def test_empty_table():
    extract = extract_candidate_ids(pd.DataFrame({GRIST_DATASET_ID_COLUMN: []}))
    assert extract.ids == ()
    assert extract.summary.unfilled_row_count == 0


def test_summary_counters_are_derived_from_ids():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, ID_B, ID_A, "  "]}),
    )
    assert extract.summary.found == 2
    assert extract.summary.redundant_row_count == 1
    assert extract.summary.duplicate_ids == (ID_A,)
    assert extract.summary.unfilled_row_count == 1
    assert extract.summary.invalid_row_count == 0


def test_update_candidate_row_writes_keyed_on_dataset_id():
    table = FakeGristTable()
    update_candidate_row(ID_A, {GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE}, table=table)
    assert table.update_records_calls == [
        ({GRIST_DATASET_ID_COLUMN: ID_A}, {GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE}, None)
    ]


def test_update_candidate_row_uses_candidates_config(monkeypatch):
    table = FakeGristTable()

    def fake_grist_table(doc_id, table_id):
        table.doc_id = doc_id
        table.table_id = table_id
        return table

    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.grist.GristTable",
        fake_grist_table,
    )
    update_candidate_row(ID_A, {})
    assert table.doc_id == GRIST_DOC_ID
    assert table.table_id == GRIST_CANDIDATES_TABLE


def test_enrich_candidate_row_writes_title_run_date_and_log():
    table = FakeGristTable()
    outcome = enrich_candidate_row(
        ID_A,
        RUN_DATE,
        metadata=lambda dataset_id: {"title": "Titre A"},
        table=table,
    )
    assert outcome is EnrichOutcome.ENRICHED
    assert table.update_records_calls == [
        (
            {GRIST_DATASET_ID_COLUMN: ID_A},
            {
                GRIST_DATASET_TITLE_COLUMN: "Titre A",
                GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
                GRIST_DAG_LOG_COLUMN: "enriched",
            },
            None,
        )
    ]


def test_enrich_candidate_row_skips_unreachable_without_title():
    table = FakeGristTable()
    outcome = enrich_candidate_row(
        ID_A, RUN_DATE, metadata=lambda dataset_id: None, table=table
    )
    assert outcome is EnrichOutcome.UNREACHABLE
    assert table.update_records_calls == [
        (
            {GRIST_DATASET_ID_COLUMN: ID_A},
            {
                GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
                GRIST_DAG_LOG_COLUMN: "unreachable",
            },
            None,
        )
    ]
    assert GRIST_DATASET_TITLE_COLUMN not in table.update_records_calls[0][1]


def test_enrich_candidate_row_logs_short_controlled_reason():
    def failing_metadata(dataset_id):
        raise ConnectionError(
            "clearly a very long failure reason\non multiple\nlines " + "x" * 500
        )

    table = FakeGristTable()
    outcome = enrich_candidate_row(
        ID_A, RUN_DATE, metadata=failing_metadata, table=table
    )
    assert outcome is EnrichOutcome.ERROR
    dag_log = table.update_records_calls[0][1][GRIST_DAG_LOG_COLUMN]
    assert dag_log.startswith("error: ")
    assert "\n" not in dag_log
    assert "very long failure reason" not in dag_log
    assert "x" not in dag_log


def test_enrich_candidate_row_resolves_default_metadata(monkeypatch):
    table = FakeGristTable()

    def fake_metadata(dataset_id):
        return {"title": "Titre"}

    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.grist.get_dataset_metadata",
        fake_metadata,
    )
    outcome = enrich_candidate_row(ID_A, RUN_DATE, table=table)
    assert outcome is EnrichOutcome.ENRICHED
    assert table.update_records_calls[0][1][GRIST_DATASET_TITLE_COLUMN] == "Titre"
