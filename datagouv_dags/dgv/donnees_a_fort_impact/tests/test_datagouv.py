import pytest

from datagouv_dags.dgv.donnees_a_fort_impact.datagouv import (
    _build_datagouv_request,
    get_dataset_metadata,
)
from datagouv_dags.utils.pace import Pace


class FakeResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self.payload = payload or {}
        self.url = "https://www.data.gouv.fr/api/1/datasets/id/"
        self.text = ""

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def request(self, method, url, **kwargs):
        self.calls += 1
        return self.responses.pop(0)


def test_build_datagouv_request_retries_transient_once():
    session = FakeSession([FakeResponse(503), FakeResponse(200, {"title": "T"})])
    request = _build_datagouv_request(
        session, Pace(min_interval=0, max_jitter=0), wait=lambda state: 0
    )
    response = request("get", "https://www.data.gouv.fr/api/1/datasets/id/")
    assert session.calls == 2
    assert response.status_code == 200


def test_get_dataset_metadata_returns_none_on_404():
    assert (
        get_dataset_metadata("id", request=lambda *a, **kw: FakeResponse(404)) is None
    )


def test_get_dataset_metadata_returns_none_on_410():
    assert (
        get_dataset_metadata("id", request=lambda *a, **kw: FakeResponse(410)) is None
    )


def test_get_dataset_metadata_returns_payload():
    payload = get_dataset_metadata(
        "id", request=lambda *a, **kw: FakeResponse(200, {"title": "Titre"})
    )
    assert payload == {"title": "Titre"}


def test_get_dataset_metadata_loop_respects_pace():
    sleeps = []
    pace = Pace(min_interval=5, max_jitter=0, now=lambda: 0, sleep=sleeps.append)
    session = FakeSession(
        [FakeResponse(200, {"title": "A"}), FakeResponse(200, {"title": "B"})]
    )
    request = _build_datagouv_request(session, pace)
    for dataset_id in ("a", "b"):
        get_dataset_metadata(dataset_id, request=request)
    assert sleeps == [5]


def test_get_dataset_metadata_hard_fails_on_other_status():
    with pytest.raises(RuntimeError, match="HTTP 400"):
        get_dataset_metadata("id", request=lambda *a, **kw: FakeResponse(400))
