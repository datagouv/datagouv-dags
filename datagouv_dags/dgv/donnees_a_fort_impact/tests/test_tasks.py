import logging

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    DAG_ID,
    GRIST_CANDIDATES_TABLE,
)
from datagouv_dags.dgv.donnees_a_fort_impact.grist import (
    CandidateExtract,
    CandidateExtractSummary,
)
from datagouv_dags.dgv.donnees_a_fort_impact.tasks import (
    extract_candidates,
    notification,
)

ID_A = "5c4ae55a634f4117716d5656"
ID_B = "534fff8ea3a7292c64a77f02"


def test_logs_and_returns_candidates(monkeypatch, caplog):
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.read_candidates_table",
        lambda: pd.DataFrame({"dataset_id": [ID_A, None, ID_B]}),
    )
    with caplog.at_level(logging.INFO):
        extract = extract_candidates()
    assert extract == CandidateExtract(
        ids=(ID_A, ID_B),
        summary=CandidateExtractSummary(found=2, unfilled_row_count=1),
    )
    assert (
        f"Found 2 datasets in Grist table {GRIST_CANDIDATES_TABLE}: {(ID_A, ID_B)}"
        in caplog.text
    )


RUN_ID = "scheduled__2026-12-16T00:00:00+00:00"


def _fake_context():
    return {"run_id": RUN_ID}


def test_notification_is_silent_on_success(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.get_current_context",
        _fake_context,
    )
    notification(CandidateExtract((ID_A,), CandidateExtractSummary(found=1)))
    assert sent == []


def test_notification_sends_on_anomaly(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.get_current_context",
        _fake_context,
    )
    notification(
        CandidateExtract(
            (ID_A,), CandidateExtractSummary(found=1, unfilled_row_count=1)
        )
    )
    assert sent and "Lignes non renseignées : 1" in sent[0]


def test_notification_sends_when_summary_missing(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.get_current_context",
        _fake_context,
    )
    notification(None)
    assert sent and "interrompu" in sent[0]


def test_notification_forwards_run_id(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.get_current_context",
        _fake_context,
    )
    notification(
        CandidateExtract(
            (ID_A,), CandidateExtractSummary(found=1, unfilled_row_count=1)
        )
    )
    assert sent
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in sent[0]
