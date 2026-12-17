import pandas as pd
import pytest

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_CANDIDATES_TABLE,
    GRIST_DATASET_ID_COLUMN,
    GRIST_DOC_ID,
)
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateExtractSummary,
    extract_candidate_ids,
    read_candidates_table,
)

ID_A = "5c4ae55a634f4117716d5656"
ID_B = "534fff8ea3a7292c64a77f02"


class FakeGristTable:
    def __init__(self, df):
        self.df = df
        self.to_dataframe_calls = []

    def to_dataframe(self, columns_labels=True, usecols=None):
        self.to_dataframe_calls.append((columns_labels, usecols))
        return self.df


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


def test_drops_malformed_ids_and_reports_them():
    long_id = "k" * 25
    extract = extract_candidate_ids(
        pd.DataFrame(
            {
                GRIST_DATASET_ID_COLUMN: [
                    ID_A,
                    "../evil/path",
                    long_id,
                    "a\tb",
                    "new\nline",
                    "5C4AE55A634F4117716D5656",  # uppercase hex treated as invalid
                ]
            }
        )
    )
    assert extract.ids == (ID_A,)
    assert extract.summary.invalid_row_count == 5
    assert set(extract.summary.invalid_ids) == {
        "../evil/path",
        long_id,
        "a\tb",
        "new\nline",
        "5C4AE55A634F4117716D5656",
    }


def test_rejects_uuid_and_slug_formats():
    extract = extract_candidate_ids(
        pd.DataFrame(
            {
                GRIST_DATASET_ID_COLUMN: [
                    "64b7e4bbbf61fb586ac586e7df10666a6bcfd7e2",  # 40-hex uuid-ish
                    "demandes-de-valeurs-foncieres",  # slug, not an id
                    "5c4ae55a-634f-4117-716d-5656",  # hyphenated hex
                ]
            }
        )
    )
    assert extract.ids == ()
    assert extract.summary.invalid_row_count == 3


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


def test_needs_attention_when_abnormal():
    assert not CandidateExtractSummary().needs_attention
    assert CandidateExtractSummary(unfilled_row_count=2).needs_attention
    assert not CandidateExtractSummary(found=5).needs_attention
    assert CandidateExtractSummary(redundant_row_count=2).needs_attention
    assert CandidateExtractSummary(invalid_row_count=2).needs_attention


def test_summary_counters_are_derived_from_ids():
    extract = extract_candidate_ids(
        pd.DataFrame({GRIST_DATASET_ID_COLUMN: [ID_A, ID_B, ID_A, "  "]}),
    )
    assert extract.summary.found == 2
    assert extract.summary.redundant_row_count == 1
    assert extract.summary.duplicate_ids == (ID_A,)
    assert extract.summary.unfilled_row_count == 1
    assert extract.summary.invalid_row_count == 0
