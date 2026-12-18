import pytest
import requests
from airflow.sdk.definitions.context import Context

from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import (
    ALERT_XCOM_KEY,
    AlertEntry,
)
from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.notifications import (
    FAILURE_ALERT,
    FailureAlertNotifier,
    format_failure_message,
    format_summary_message,
    run_url,
    send_summary_notification,
)

RUN_ID = "scheduled__2026-12-16T00:00:00+00:00"


def _warning(message: str) -> AlertEntry:
    return {"severity": "warning", "message": message}


def _error(message: str) -> AlertEntry:
    return {"severity": "error", "message": message}


def test_run_url_builds_ui_link():
    assert run_url(RUN_ID) == f"http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID}"


def test_run_url_raises_without_airflow_url(monkeypatch):
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.notifications.AIRFLOW_URL", ""
    )
    with pytest.raises(RuntimeError, match="AIRFLOW_URL is not configured"):
        run_url(RUN_ID)


def test_format_summary_message_avertissement_subject_without_error():
    message = format_summary_message([_warning("Anomalie 1")], RUN_ID)
    assert f"⚠️ *[avertissement {DAG_ID}]*" in message
    assert f"🔥 *[échec {DAG_ID}]*" not in message


def test_format_summary_message_echoue_subject_with_error():
    message = format_summary_message([_error("Anomalie critique")], RUN_ID)
    assert f"🔥 *[échec {DAG_ID}]*" in message


def test_format_summary_message_renders_lines_verbatim():
    message = format_summary_message(
        [_warning("Anomalie 1"), _warning("Anomalie 2")],
        RUN_ID,
    )
    assert "Anomalie 1" in message
    assert "Anomalie 2" in message


def test_format_summary_message_strips_subject_from_lines():
    message = format_summary_message([_warning("Anomalie 1")], RUN_ID)
    assert "[avertissement" not in message.lstrip().split("\n", 1)[1]


def test_format_summary_message_truncates_and_adds_overflow_line():
    records = [_warning(f"Anomalie {i}") for i in range(12)]
    message = format_summary_message(records, RUN_ID)
    assert "Anomalie 0" in message
    assert "Anomalie 9" in message
    assert "Anomalie 10" not in message
    assert "Anomalie 11" not in message
    assert "… et 2 autres anomalies (voir le run)" in message


def test_format_summary_message_includes_run_link():
    message = format_summary_message([_warning("Anomalie 1")], RUN_ID)
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_failure_message_includes_reason():
    message = format_failure_message(ValueError("boom"), RUN_ID)
    assert "ValueError" in message
    assert "boom" not in message
    assert "échec" in message
    assert DAG_ID in message


def test_format_failure_message_includes_run_link():
    message = format_failure_message(ValueError("boom"), RUN_ID)
    assert f"[Voir le run](http://test-airflow/dags/{DAG_ID}/runs/{RUN_ID})" in message


def test_format_failure_message_uses_controlled_reason_for_known_failure():
    message = format_failure_message(
        requests.exceptions.ConnectionError("secret"), RUN_ID
    )
    assert "unreachable host" in message
    assert "secret" not in message


def test_failure_alert_notifier_sends_reason(sent_messages):
    FailureAlertNotifier().notify(Context(run_id=RUN_ID, exception=ValueError("boom")))
    assert len(sent_messages) == 1
    assert "ValueError" in sent_messages[0]
    assert "boom" not in sent_messages[0]


def test_failure_alert_notifier_silent_without_exception(sent_messages):
    FailureAlertNotifier().notify(Context(run_id=RUN_ID, exception=None))
    assert sent_messages == []


def test_failure_alert_is_a_notifier():
    assert isinstance(FAILURE_ALERT, FailureAlertNotifier)


def test_send_summary_notification_sends_merged_records(
    current_context, sent_messages, fake_ti, fake_dag
):
    ti = fake_ti("notification")
    ti._xcom[("producer_a", "return_value")] = object()
    ti._xcom[("producer_a", ALERT_XCOM_KEY)] = [_warning("Anomalie 1")]
    ti._xcom[("producer_b", "return_value")] = object()
    ti._xcom[("producer_b", ALERT_XCOM_KEY)] = [_warning("Anomalie 2")]
    current_context(ti, fake_dag(["producer_a", "producer_b", "notification"]))
    send_summary_notification()
    assert len(sent_messages) == 1
    assert "Anomalie 1" in sent_messages[0]
    assert "Anomalie 2" in sent_messages[0]


def test_send_summary_notification_skips_crashed_upstream(
    current_context, sent_messages, fake_ti, fake_dag
):
    ti = fake_ti("notification")
    ti._xcom[("producer_a", ALERT_XCOM_KEY)] = [_warning("Anomalie 1")]
    ti._xcom[("producer_b", "return_value")] = object()
    ti._xcom[("producer_b", ALERT_XCOM_KEY)] = [_warning("Anomalie 2")]
    current_context(ti, fake_dag(["producer_a", "producer_b", "notification"]))
    send_summary_notification()
    assert len(sent_messages) == 1
    assert "Anomalie 1" not in sent_messages[0]
    assert "Anomalie 2" in sent_messages[0]


def test_send_summary_notification_silent_when_no_records(
    current_context, sent_messages, fake_ti, fake_dag
):
    ti = fake_ti("notification")
    ti._xcom[("producer_a", "return_value")] = object()
    ti._xcom[("producer_b", "return_value")] = object()
    current_context(ti, fake_dag(["producer_a", "producer_b", "notification"]))
    sent_messages.append("sentinel")
    send_summary_notification()
    assert sent_messages == ["sentinel"]


def test_send_summary_notification_collects_falsy_return_value(
    current_context, sent_messages, fake_ti, fake_dag
):
    ti = fake_ti("notification")
    ti._xcom[("producer_a", "return_value")] = ()
    ti._xcom[("producer_a", ALERT_XCOM_KEY)] = [_warning("Anomalie 1")]
    current_context(ti, fake_dag(["producer_a", "notification"]))
    send_summary_notification()
    assert len(sent_messages) == 1
    assert "Anomalie 1" in sent_messages[0]


def test_send_summary_notification_dedupes_identical_records(
    current_context, sent_messages, fake_ti, fake_dag
):
    ti = fake_ti("notification")
    ti._xcom[("producer_a", "return_value")] = object()
    ti._xcom[("producer_a", ALERT_XCOM_KEY)] = [
        _warning("Anomalie 1"),
        _warning("Anomalie 1"),
    ]
    current_context(ti, fake_dag(["producer_a", "notification"]))
    send_summary_notification()
    assert len(sent_messages) == 1
    assert sent_messages[0].count("Anomalie 1") == 1
