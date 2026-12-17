import pytest

from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    RunSummary,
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


def test_needs_attention_when_abnormal():
    assert not RunSummary().needs_attention
    assert RunSummary(unfilled=2).needs_attention
    assert not RunSummary(found=5).needs_attention


def test_format_summary_message_full_summary():
    message = format_summary_message(RunSummary(found=5, unfilled=2), RUN_ID)
    assert DAG_ID in message
    assert "Candidats détectés : 5" in message
    assert "Lignes non renseignées : 2" in message


def test_format_summary_message_none_warns_of_failure():
    message = format_summary_message(None, RUN_ID)
    assert DAG_ID in message
    assert "indisponible" in message
    assert "interrompu" in message


def test_format_summary_message_includes_run_link():
    message = format_summary_message(RunSummary(found=2, unfilled=1), RUN_ID)
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_summary_message_none_warns_with_run_link():
    message = format_summary_message(None, RUN_ID)
    assert "indisponible" in message
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message
