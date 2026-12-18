from pendulum import DateTime

from datagouv_dags.dgv.donnees_a_fort_impact.alert_logger import ALERT_XCOM_KEY
from datagouv_dags.dgv.donnees_a_fort_impact.config import (
    GRIST_DAG_LOG_COLUMN,
    GRIST_DAG_RUN_DATE_COLUMN,
    GRIST_DATASET_TITLE_COLUMN,
)
from datagouv_dags.dgv.donnees_a_fort_impact.tasks import enrich_candidate_datasets

ID_A = "5c4ae55a634f4117716d5656"
ID_B = "534fff8ea3a7292c64a77f02"
RUN_DATE = "2026-12-17"


def _metadata_for(payloads):
    return lambda dataset_id: payloads.get(dataset_id)


def _patch_grist(monkeypatch, capture, metadata):
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.grist.get_dataset_metadata",
        metadata,
    )
    monkeypatch.setattr(
        "datagouv_dags.dgv.donnees_a_fort_impact.grist.update_candidate_row",
        capture,
    )


def test_writes_title_run_date_and_log_for_each_id(monkeypatch):
    writes = []

    def capture(dataset_id, values, *, table=None):
        writes.append((dataset_id, values))

    _patch_grist(
        monkeypatch,
        capture,
        _metadata_for(
            {ID_A: {"title": "Titre A"}, ID_B: {"title": "Titre B"}},
        ),
    )
    result = enrich_candidate_datasets(
        (ID_A, ID_B),
        data_interval_end=DateTime(2026, 12, 17, 7, 0),
    )
    assert result == (0, 0)
    assert writes == [
        (
            ID_A,
            {
                GRIST_DATASET_TITLE_COLUMN: "Titre A",
                GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
                GRIST_DAG_LOG_COLUMN: "enriched",
            },
        ),
        (
            ID_B,
            {
                GRIST_DATASET_TITLE_COLUMN: "Titre B",
                GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
                GRIST_DAG_LOG_COLUMN: "enriched",
            },
        ),
    ]


def test_skips_unreachable_without_writing_title(monkeypatch):
    writes = []

    def capture(dataset_id, values, *, table=None):
        writes.append((dataset_id, values))

    _patch_grist(monkeypatch, capture, _metadata_for({ID_A: None}))
    result = enrich_candidate_datasets(
        (ID_A,),
        data_interval_end=DateTime(2026, 12, 17, 7, 0),
    )
    assert result == (1, 0)
    assert writes == [
        (
            ID_A,
            {
                GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
                GRIST_DAG_LOG_COLUMN: "unreachable",
            },
        )
    ]
    assert writes[0][1].get(GRIST_DATASET_TITLE_COLUMN) is None


def test_one_bad_id_does_not_block_siblings(monkeypatch):
    writes = []

    def capture(dataset_id, values, *, table=None):
        writes.append((dataset_id, values))

    def metadata(dataset_id):
        if dataset_id == ID_A:
            raise ConnectionError("data.gouv unreachable")
        return {"title": "Titre B"}

    _patch_grist(monkeypatch, capture, metadata)
    result = enrich_candidate_datasets(
        (ID_A, ID_B),
        data_interval_end=DateTime(2026, 12, 17, 7, 0),
    )
    assert result == (0, 1)
    assert [dataset_id for dataset_id, _ in writes] == [ID_A, ID_B]
    assert writes[0][1][GRIST_DAG_LOG_COLUMN].startswith("error: ")
    assert writes[1][1] == {
        GRIST_DATASET_TITLE_COLUMN: "Titre B",
        GRIST_DAG_RUN_DATE_COLUMN: RUN_DATE,
        GRIST_DAG_LOG_COLUMN: "enriched",
    }


def test_alert_lines_fire_and_are_reported(
    monkeypatch, current_context, sent_messages, fake_ti, fake_dag
):
    writes = []

    def capture(dataset_id, values, *, table=None):
        writes.append((dataset_id, values))

    def metadata(dataset_id):
        if dataset_id == ID_A:
            return None
        raise ConnectionError("data.gouv unreachable")

    _patch_grist(monkeypatch, capture, metadata)

    enrich_ti = fake_ti(task_id="enrich_candidate_datasets")
    current_context(
        enrich_ti, fake_dag(["extract_candidates", "enrich_candidate_datasets"])
    )
    result = enrich_candidate_datasets((ID_A, ID_B))

    records = enrich_ti._xcom.get(("enrich_candidate_datasets", ALERT_XCOM_KEY), [])
    assert [entry["message"] for entry in records] == [
        "Jeux de données injoignables : 1",
        "Jeux de données en échec d'enrichissement : 1",
    ]
    assert any(entry["severity"] == "error" for entry in records)

    notif_ti = fake_ti(task_id="notification")
    notif_ti._xcom = enrich_ti._xcom
    notif_ti._xcom[("enrich_candidate_datasets", "return_value")] = result
    dag = fake_dag(["extract_candidates", "enrich_candidate_datasets", "notification"])
    current_context(notif_ti, dag)

    from datagouv_dags.dgv.donnees_a_fort_impact.tasks import notification

    notification()
    assert len(sent_messages) == 1
    assert "Jeux de données injoignables : 1" in sent_messages[0]
    assert "Jeux de données en échec d'enrichissement : 1" in sent_messages[0]
