import logging

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import GRIST_CANDIDATES_TABLE
from datagouv_dags.dgv.donnees_a_fort_impact.grist import CandidateIds
from datagouv_dags.dgv.donnees_a_fort_impact.tasks import get_candidate_dataset_ids


def test_logs_and_returns_candidates(monkeypatch, caplog):
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.read_candidates_table",
        lambda: pd.DataFrame({"dataset_id": ["abc", None, "def"]}),
    )
    with caplog.at_level(logging.INFO):
        candidates = get_candidate_dataset_ids()
    assert candidates == CandidateIds(ids=["abc", "def"], unfilled_rows=1)
    assert (
        f"Found 2 datasets in Grist table {GRIST_CANDIDATES_TABLE}: ['abc', 'def']"
        in caplog.text
    )
