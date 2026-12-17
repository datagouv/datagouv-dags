import pytest
from airflow.sdk.definitions.context import Context

from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.grist import CandidateExtractSummary
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    FAILURE_ALERT,
    FailureAlertNotifier,
    format_failure_message,
    format_summary_message,
    run_url,
)

RUN_ID = "scheduled__2026-12-16T00:00:00+00:00"


def test_run_url_builds_ui_link():
    assert run_url(RUN_ID) == f"http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID}"


def test_run_url_raises_without_airflow_url(monkeypatch):
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.AIRFLOW_URL", ""
    )
    with pytest.raises(RuntimeError, match="AIRFLOW_URL is not configured"):
        run_url(RUN_ID)


def test_format_summary_message_mentions_duplicates_when_present():
    message = format_summary_message(
        CandidateExtractSummary(
            found=3, redundant_row_count=2, duplicate_ids=("id1", "id2")
        ),
        RUN_ID,
    )
    assert "Lignes en doublon : 2" in message
    assert "IDs en doublon : id1, id2" in message


def test_format_summary_message_truncates_duplicate_ids():
    ids = tuple(f"id{i}" for i in range(1, 8))
    message = format_summary_message(
        CandidateExtractSummary(found=3, redundant_row_count=6, duplicate_ids=ids),
        RUN_ID,
    )
    assert "IDs en doublon : id1, id2, id3, id4, id5…" in message
    assert "id6" not in message


def test_format_summary_message_mentions_invalid_ids_when_present():
    message = format_summary_message(
        CandidateExtractSummary(
            found=3, invalid_row_count=2, invalid_ids=("../x", "y\nz")
        ),
        RUN_ID,
    )
    assert "Lignes invalides : 2" in message
    assert "IDs invalides : ../x, y" in message


def test_format_summary_message_truncates_long_invalid_id():
    long_id = "k" * 100
    message = format_summary_message(
        CandidateExtractSummary(found=3, invalid_row_count=1, invalid_ids=(long_id,)),
        RUN_ID,
    )
    assert "IDs invalides : " in message
    assert f"{'k' * 40}" in message
    assert f"{'k' * 41}" not in message


def test_format_summary_message_omits_anomalies_when_absent():
    message = format_summary_message(CandidateExtractSummary(found=3), RUN_ID)
    assert "Lignes non renseignées" not in message
    assert "Lignes en doublon" not in message
    assert "Lignes invalides" not in message


def test_format_summary_message_full_summary():
    message = format_summary_message(
        CandidateExtractSummary(found=5, unfilled_row_count=2), RUN_ID
    )
    assert DAG_ID in message
    assert "Candidats détectés : 5" in message
    assert "Lignes non renseignées : 2" in message


def test_format_summary_message_none_warns_of_failure():
    message = format_summary_message(None, RUN_ID)
    assert DAG_ID in message
    assert "indisponible" in message
    assert "interrompu" in message


def test_format_summary_message_includes_run_link():
    message = format_summary_message(
        CandidateExtractSummary(found=2, unfilled_row_count=1), RUN_ID
    )
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_summary_message_none_warns_with_run_link():
    message = format_summary_message(None, RUN_ID)
    assert "indisponible" in message
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_failure_message_includes_reason():
    message = format_failure_message(ValueError("boom"), RUN_ID)
    assert "boom" in message
    assert "échec" in message
    assert DAG_ID in message


def test_format_failure_message_includes_run_link():
    message = format_failure_message(ValueError("boom"), RUN_ID)
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_failure_message_truncates_long_reason():
    long_reason = "x" * 600
    message = format_failure_message(RuntimeError(long_reason), RUN_ID)
    assert long_reason not in message
    assert "…" in message
    assert "[Voir le run]" in message


def test_failure_alert_notifier_sends_reason(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    FailureAlertNotifier().notify(Context(run_id=RUN_ID, exception=ValueError("boom")))
    assert len(sent) == 1
    assert "boom" in sent[0]


def test_failure_alert_notifier_silent_without_exception(monkeypatch):
    sent = []
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.send_message",
        lambda message: sent.append(message),
    )
    FailureAlertNotifier().notify(Context(run_id=RUN_ID, exception=None))
    assert sent == []


def test_failure_alert_is_a_notifier():
    assert isinstance(FAILURE_ALERT, FailureAlertNotifier)
