"""Tchap notifications for the run: message rendering and failure alerts."""

from airflow.sdk import get_current_context
from airflow.sdk.bases.notifier import BaseNotifier
from airflow.sdk.definitions.context import Context
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.types import RuntimeTaskInstanceProtocol

from datagouv_dags.config import AIRFLOW_URL
from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import (
    ALERT_XCOM_KEY,
    AlertEntry,
)
from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.failures import short_reason
from datagouv_dags.utils.tchap import send_message

MAX_RENDERED_RECORDS = 10


def run_url(run_id: str) -> str:
    """Airflow web UI link to this DAG's run."""
    if not AIRFLOW_URL:
        raise RuntimeError("AIRFLOW_URL is not configured; cannot build the run link")
    return f"{AIRFLOW_URL}/dags/{DAG_ID}/runs/{run_id}"


def _dedupe(records: list[AlertEntry]) -> list[AlertEntry]:
    """Drop records that are identical to an earlier one, preserving order."""
    merged: list[AlertEntry] = []
    for record in records:
        if record not in merged:
            merged.append(record)
    return merged


def _collect_records(ti: RuntimeTaskInstanceProtocol, dag: DAG) -> list[AlertEntry]:
    """Merge the tapped records of every succeeded upstream task.

    Args:
        ti: Current task instance of the ``notification`` task.
        dag: DAG whose upstream tasks are scanned.
    """
    records: list[AlertEntry] = []
    for task_id in dag.task_ids:
        # ``notification`` itself is also a task in ``dag.task_ids``; it is the
        # one consuming the records, so it must not be scanned as an upstream.
        if task_id == ti.task_id:
            continue
        # Crashed/skipped tasks have no return value: their own ``FAILURE_ALERT``
        # already reported the failure, so merge would double-notify.
        if ti.xcom_pull(task_ids=task_id) is None:
            continue
        records.extend(ti.xcom_pull(task_ids=task_id, key=ALERT_XCOM_KEY) or ())
    return _dedupe(records)


def format_summary_message(records: list[AlertEntry], run_id: str) -> str:
    """Tchap message from the collected anomaly lines.

    Subject reflects the worst severity: ``error`` → ``échec``, else
    ``avertissement``.
    Records past ``MAX_RENDERED_RECORDS`` are replaced by an overflow line.
    """
    subject = (
        f"🔥 *[échec {DAG_ID}]*"
        if any(record["severity"] == "error" for record in records)
        else f"⚠️ *[avertissement {DAG_ID}]*"
    )
    lines = [record["message"] for record in records]
    if len(lines) > MAX_RENDERED_RECORDS:
        overflow = len(lines) - MAX_RENDERED_RECORDS
        lines = lines[:MAX_RENDERED_RECORDS]
        lines.append(f"… et {overflow} autres anomalies (voir le run)")
    link = f"\n\n[Voir le run]({run_url(run_id)})"
    return "\n\n".join([subject, *lines]) + link


def send_summary_notification() -> int:
    """Send the consolidated Tchap alert for the run; silent when nothing abnormal was logged.

    Returns the number of anomalous records reported (0 when nothing was sent).
    """
    context = get_current_context()
    records = _collect_records(context["ti"], context["dag"])
    if not records:
        return 0
    send_message(format_summary_message(records, context["run_id"]))
    return len(records)


def format_failure_message(exception: BaseException | str, run_id: str) -> str:
    """Tchap message when a producing task crashes, with a safe failure label.

    ``short_reason`` only surfaces controlled text (mapped phrases or the
    exception class name): the raw exception message may embed sensitive text
    and stays in the Airflow logs.
    """
    reason = (
        short_reason(exception)
        if isinstance(exception, BaseException)
        else type(exception).__name__
    )
    link = f"\n\n[Voir le run]({run_url(run_id)})"
    return f"🔥 *{DAG_ID}* : échec du run ({reason}).{link}"


class FailureAlertNotifier(BaseNotifier):
    """Send a Tchap alert with the failure reason when a task crashes."""

    def notify(self, context: Context) -> None:
        """Send a Tchap alert unless the run already alerted the failure (``exception`` is ``None`` on retries)."""
        exception = context["exception"]
        if exception is not None:
            send_message(format_failure_message(exception, context["run_id"]))


FAILURE_ALERT = FailureAlertNotifier()
