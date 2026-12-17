"""Tchap notifications for the run: summary alert, failure alerts, and the notifier."""

from airflow.sdk.bases.notifier import BaseNotifier
from airflow.sdk.definitions.context import Context

from datagouv_dags.config import AIRFLOW_URL
from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID
from datagouv_dags.dgv.donnees_a_fort_impact.grist import CandidateExtractSummary
from datagouv_dags.utils.tchap import send_message

MAX_FAILURE_MESSAGE_LENGTH = 500
MAX_LISTED_DUPLICATE_IDS = 5
MAX_DISPLAYED_ID_LENGTH = 40


def run_url(run_id: str) -> str:
    """Airflow web UI link to this DAG's run."""
    if not AIRFLOW_URL:
        raise RuntimeError("AIRFLOW_URL is not configured; cannot build the run link")
    return f"{AIRFLOW_URL}/dags/{DAG_ID}/runs/{run_id}"


def _format_id_list(ids: tuple[str, ...]) -> str:
    """Comma-separated ids, capped in count and per-id length."""
    truncated = tuple(
        id_[:MAX_DISPLAYED_ID_LENGTH] if len(id_) > MAX_DISPLAYED_ID_LENGTH else id_
        for id_ in ids[:MAX_LISTED_DUPLICATE_IDS]
    )
    listed = ", ".join(truncated)
    if len(ids) > MAX_LISTED_DUPLICATE_IDS:
        listed += "…"
    return listed


def format_summary_message(summary: CandidateExtractSummary | None, run_id: str) -> str:
    """Tchap message for the run summary; None when the producing task failed."""
    link = f"\n\n[Voir le run]({run_url(run_id)})"
    if summary is None:
        return (
            f"⚠️ *{DAG_ID}* : bilan du run indisponible "
            f"(enrichissement interrompu).{link}"
        )
    message_parts = [
        f"*{DAG_ID}* : bilan du run",
        f"Candidats détectés : {summary.found}",
    ]
    if summary.unfilled_row_count > 0:
        message_parts.append(f"Lignes non renseignées : {summary.unfilled_row_count}")
    if summary.redundant_row_count > 0:
        message_parts.append(f"Lignes en doublon : {summary.redundant_row_count}")
        message_parts.append(
            f"IDs en doublon : {_format_id_list(summary.duplicate_ids)}"
        )
    if summary.invalid_row_count > 0:
        message_parts.append(f"Lignes invalides : {summary.invalid_row_count}")
        message_parts.append(f"IDs invalides : {_format_id_list(summary.invalid_ids)}")
    message_parts.append(link)
    return "\n\n".join(message_parts)


def send_summary_notification(
    summary: CandidateExtractSummary | None, run_id: str
) -> None:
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
        """Send a Tchap alert unless the run already alerted the failure (``exception`` is ``None`` on retries)."""
        exception = context["exception"]
        if exception is not None:
            send_message(format_failure_message(exception, context["run_id"]))


FAILURE_ALERT = FailureAlertNotifier()
