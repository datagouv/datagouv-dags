import pytest

RUN_ID = "scheduled__2026-12-16T00:00:00+00:00"

NOTIFICATIONS_MODULE = "datagouv_dags.dgv.donnees_a_fort_impact.notifications"
ALERT_LOGGER_MODULE = "datagouv_dags.dgv.donnees_a_fort_impact.alert_logger"


class FakeTi:
    """In-memory XCom store mimicking the runtime task instance surface used by the code."""

    def __init__(self, task_id="notification"):
        self.task_id = task_id
        self._xcom = {}

    def xcom_push(self, key, value):
        self._xcom[(self.task_id, key)] = value

    def xcom_pull(self, task_ids=None, *, key="return_value", default=None):
        task_id = task_ids if task_ids is not None else self.task_id
        return self._xcom.get((task_id, key), default)


class FakeDag:
    def __init__(self, task_ids):
        self.task_ids = task_ids


@pytest.fixture
def fake_ti():
    return FakeTi


@pytest.fixture
def fake_dag():
    return FakeDag


@pytest.fixture
def current_context(monkeypatch):
    """Point ``get_current_context`` at a fake task instance in both modules."""

    def _patch(ti, dag, run_id=RUN_ID):
        context = {"ti": ti, "dag": dag, "run_id": run_id}
        monkeypatch.setattr(
            f"{ALERT_LOGGER_MODULE}.get_current_context", lambda: context
        )
        monkeypatch.setattr(
            f"{NOTIFICATIONS_MODULE}.get_current_context", lambda: context
        )
        return context

    return _patch


@pytest.fixture
def sent_messages(monkeypatch):
    """Capture Tchap messages: notifications are asserted on, never really sent."""

    sent = []
    monkeypatch.setattr(f"{NOTIFICATIONS_MODULE}.send_message", sent.append)
    return sent
