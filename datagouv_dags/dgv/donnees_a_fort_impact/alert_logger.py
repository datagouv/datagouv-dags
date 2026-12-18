"""Collector for run alerts: DAG logger that taps WARNING+ records into the task's XCom."""

import logging
from typing import Literal, TypedDict

from airflow.sdk import get_current_context

from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID

ALERT_LOGGER_NAME = f"alert.{DAG_ID}"
ALERT_XCOM_KEY = "alert_records"


class AlertEntry(TypedDict):
    """One deliberate anomaly, as exchanged through the handler and the renderer.

    - ``severity``: ``warning`` or ``error``, drives the message subject.
    - ``message``: verbatim line rendered in the alerting message.
    """

    severity: Literal["warning", "error"]
    message: str


def _severity(levelno: int) -> Literal["warning", "error"]:
    """Map a log level number to the alert severity."""
    return "error" if levelno >= logging.ERROR else "warning"


class AlertLogHandler(logging.Handler):
    """Collect WARNING+ records on the DAG's alert logger into the task's XCom.

    Emits are dropped silently outside a task execution context and a failure
    to push never raises, so logging can never break the DAG. Records survive a
    mid-task crash because they are stored in XCom as they are logged.
    """

    def emit(self, record: logging.LogRecord) -> None:
        """Push WARNING+ records to the current task's XCom, dropping the rest."""
        if record.levelno < logging.WARNING:
            return
        try:
            ti = get_current_context()["ti"]
        except RuntimeError:
            return
        try:
            records = ti.xcom_pull(key=ALERT_XCOM_KEY) or []
            if not isinstance(records, list):
                records = []
            entry: AlertEntry = {
                "severity": _severity(record.levelno),
                "message": record.getMessage(),
            }
            if entry not in records:
                ti.xcom_push(ALERT_XCOM_KEY, [*records, entry])
        except Exception:
            return


def get_alert_logger() -> logging.Logger:
    """Logger for deliberate run alerts, with the collector handler attached."""
    logger = logging.getLogger(ALERT_LOGGER_NAME)
    logger.setLevel(logging.WARNING)
    if not any(isinstance(handler, AlertLogHandler) for handler in logger.handlers):
        logger.addHandler(AlertLogHandler())
    return logger
