import logging

import pandas as pd

from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    DAG_ID,
    GRIST_CANDIDATES_TABLE,
)
from datagouv_dags.dgv.donnees_a_fort_impact.grist import CandidateIds
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import RunSummary
from datagouv_dags.dgv.donnees_a_fort_impact.tasks import (
    build_summary,
    get_candidate_dataset_ids,
    notification,
)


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


def test_build_summary_maps_candidate_ids():
    summary = build_summary(CandidateIds(ids=["abc", "def"], unfilled_rows=1))
    assert summary == RunSummary(found=2, unfilled=1)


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
    notification(RunSummary(found=2))
    assert sent == []


def test_notification_sends_on_unfilled_rows(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.tasks.get_current_context",
        _fake_context,
    )
    notification(RunSummary(found=2, unfilled=1))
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
    notification(RunSummary(found=1, unfilled=1))
    assert sent
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in sent[0]
