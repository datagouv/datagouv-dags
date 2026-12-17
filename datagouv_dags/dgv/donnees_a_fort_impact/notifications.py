"""Tchap notifications for the run: summary alert, failure alerts, and the notifier."""

from dataclasses import dataclass

from airflow.sdk.bases.notifier import BaseNotifier
from airflow.sdk.definitions.context import Context

from datagouv_dags.config import AIRFLOW_URL
from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.utils.tchap import send_message

MAX_FAILURE_MESSAGE_LENGTH = 500


def run_url(run_id: str) -> str:
    """Airflow web UI link to this DAG's run."""
    if not AIRFLOW_URL:
        raise RuntimeError("AIRFLOW_URL is not configured; cannot build the run link")
    return f"{AIRFLOW_URL}/dags/{DAG_ID}/runs/{run_id}"


@dataclass(frozen=True)
class RunSummary:
    """Counts aggregated over a run; the typed payload passed to the notification."""

    found: int = 0
    unfilled: int = 0

    @property
    def needs_attention(self) -> bool:
        return self.unfilled > 0


def format_summary_message(summary: RunSummary | None, run_id: str) -> str:
    """Tchap message for the run summary; None when the producing task failed."""
    link = f"\n\n[Voir le run]({run_url(run_id)})"
    if summary is None:
        return (
            f"⚠️ *{DAG_ID}* : bilan du run indisponible "
            f"(enrichissement interrompu).{link}"
        )
    message = "\n\n".join(
        [
            f"*{DAG_ID}* : bilan du run",
            f"Candidats détectés : {summary.found}",
            f"Lignes non renseignées : {summary.unfilled}",
        ]
    )
    return message + link


def send_summary_notification(summary: RunSummary | None, run_id: str) -> None:
    """Send the run summary alert to Tchap; silent when the run is healthy."""
    if summary is not None and not summary.needs_attention:
        return
    send_message(format_summary_message(summary, run_id))


def format_failure_message(exception: BaseException | str, run_id: str) -> str:
    """Tchap message when a producing task crashes, with the failure reason."""
    reason = str(exception)
    if len(reason) > MAX_FAILURE_MESSAGE_LENGTH:
        reason = f"{reason[: MAX_FAILURE_MESSAGE_LENGTH - 1]}…"
    link = f"\n\n[Voir le run]({run_url(run_id)})"
    return f"🔥 *{DAG_ID}* : échec du run ({reason}).{link}"


class FailureAlertNotifier(BaseNotifier):
    """Send a Tchap alert with the failure reason when a task crashes."""

    def notify(self, context: Context) -> None:
        exception = context["exception"]
        if exception is not None:
            send_message(format_failure_message(exception, context["run_id"]))


FAILURE_ALERT = FailureAlertNotifier()
