import requests

from datagouv_dags.schema.utils import consolidation


def _resource(url: str, resource_id: str) -> dict:
    return {
        "url": url,
        "extras": {"check:headers:content-type": "text/csv", "check:available": True},
        "id": resource_id,
        "title": f"resource-{resource_id}",
        "last_modified": "2024-01-01T00:00:00.000000+00:00",
        "created_at": "2024-01-01T00:00:00.000000+00:00",
    }


def _dataset(
    dataset_id: str,
    *,
    archived: bool,
    private: bool = False,
    with_orga: bool = True,
) -> dict:
    return {
        "id": dataset_id,
        "title": f"dataset-{dataset_id}",
        "slug": f"dataset-{dataset_id}",
        "page": f"https://www.data.gouv.fr/datasets/{dataset_id}/",
        "private": private,
        "archived": "2024-02-02T00:00:00.000000+00:00" if archived else None,
        "organization": {"slug": "an-organization"} if with_orga else None,
        "owner": None if with_orga else {"slug": "an-owner"},
        "resources": [
            _resource(
                f"https://www.data.gouv.fr/fr/datasets/r/{dataset_id}/resource.csv",
                f"resource-{dataset_id}",
            )
        ],
    }


class FakeClient:
    """Stub of the data.gouv client exposing the paginated query used by parse_api."""

    def __init__(self, datasets):
        self.datasets = list(datasets)

    def get_all_from_api_query(self, url, mask=None):
        return iter(self.datasets)


class FakeResponse:
    def __init__(self, status_code, json=None):
        self.status_code = status_code
        self._json = json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error")

    def json(self):
        return self._json


class FakeSearchSession:
    """Stub of requests.Session used on the api/2 path: serves datasets by id."""

    def __init__(self, datasets_by_id):
        self.headers = {}
        self.datasets_by_id = {d["id"]: d for d in datasets_by_id}
        self.closed = False

    def get(self, url):
        dataset_id = url.rstrip("/").split("/")[-1]
        dataset = self.datasets_by_id.get(dataset_id)
        if dataset is None:
            return FakeResponse(404)
        return FakeResponse(200, dataset)

    def close(self):
        self.closed = True


def test_parse_api_skips_archived_datasets(monkeypatch):
    active = _dataset("active-dataset", archived=False)
    archived = _dataset("archived-dataset", archived=True)

    monkeypatch.setattr(consolidation, "local_client", FakeClient([archived, active]))

    df = consolidation.parse_api("api/1/datasets/?schema=foo", "https://data.gouv.fr/api/1/")

    assert list(df["dataset_id"]) == ["active-dataset"]


def test_parse_api_skips_private_datasets(monkeypatch):
    active = _dataset("active-dataset", archived=False)
    private = _dataset("private-dataset", archived=False, private=True)

    monkeypatch.setattr(consolidation, "local_client", FakeClient([private, active]))

    df = consolidation.parse_api("api/1/datasets/?schema=foo", "https://data.gouv.fr/api/1/")

    assert list(df["dataset_id"]) == ["active-dataset"]


def test_parse_api_skips_deleted_datasets_on_api2(monkeypatch):
    active = _dataset("active-dataset", archived=False)
    deleted = _dataset("deleted-dataset", archived=False)

    monkeypatch.setattr(consolidation, "local_client", FakeClient([deleted, active]))
    fake_session = FakeSearchSession([active])
    monkeypatch.setattr(consolidation.requests, "Session", lambda: fake_session)

    df = consolidation.parse_api("api/2/datasets/search/?q=foo", "https://data.gouv.fr/api/1/")

    assert fake_session.closed
    assert list(df["dataset_id"]) == ["active-dataset"]
