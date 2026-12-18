import logging

from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import (
    ALERT_XCOM_KEY,
    AlertEntry,
    get_alert_logger,
)


def _warning(message: str) -> AlertEntry:
    return {"severity": "warning", "message": message}


def _error(message: str) -> AlertEntry:
    return {"severity": "error", "message": message}


def _recorded_entries(ti) -> list[AlertEntry]:
    return ti._xcom.get((ti.task_id, ALERT_XCOM_KEY), [])


def test_alert_logger_attaches_handler_once():
    logger = get_alert_logger()
    handler_count = len([h for h in logger.handlers if isinstance(h, logging.Handler)])
    get_alert_logger()
    assert (
        len([h for h in logger.handlers if isinstance(h, logging.Handler)])
        == handler_count
    )


def test_alert_logger_level_is_warning():
    logger = get_alert_logger()
    assert logger.level == logging.WARNING


def test_handler_stores_warning_records(current_context, fake_ti):
    ti = fake_ti("extract_candidates")
    current_context(ti, None)
    logger = get_alert_logger()
    logger.warning("Anomalie 1")
    assert _recorded_entries(ti) == [_warning("Anomalie 1")]


def test_handler_stores_error_records(current_context, fake_ti):
    ti = fake_ti("extract_candidates")
    current_context(ti, None)
    logger = get_alert_logger()
    logger.error("Anomalie critique")
    assert _recorded_entries(ti) == [_error("Anomalie critique")]


def test_handler_dedupes_identical_records(current_context, fake_ti):
    ti = fake_ti("extract_candidates")
    current_context(ti, None)
    logger = get_alert_logger()
    logger.warning("Anomalie 1")
    logger.warning("Anomalie 1")
    assert _recorded_entries(ti) == [_warning("Anomalie 1")]


def test_handler_ignores_info_records(current_context, fake_ti):
    ti = fake_ti("extract_candidates")
    current_context(ti, None)
    logger = get_alert_logger()
    logger.info("Routine line")
    assert _recorded_entries(ti) == []


def test_handler_dropped_outside_task_execution(monkeypatch, fake_ti):
    ti = fake_ti("extract_candidates")
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.alert_logger.get_current_context",
        lambda: (_ for _ in ()).throw(RuntimeError("no context")),
    )
    logger = get_alert_logger()
    logger.warning("Anomalie 1")
    assert _recorded_entries(ti) == []
