"""Run summary model and the Tchap message derived from it."""

from dataclasses import dataclass

from datagouv_dags.config import AIRFLOW_URL
from datagouv_dags.dgv.donnees_a_fort_impact.config import DAG_ID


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
