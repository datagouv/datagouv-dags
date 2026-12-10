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


def _resource_ids(resources: list[dict]) -> list[str]:
    return [resource["resource_id"] for resource in resources]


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
    """Stub of requests.Session replacing the api/2 fetch of dataset details."""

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


def test_resources_from_datasets_skips_archived_datasets():
    active = _dataset("active-dataset", archived=False)
    archived = _dataset("archived-dataset", archived=True)

    resources = consolidation.resources_from_datasets([archived, active], [])

    assert _resource_ids(resources) == ["resource-active-dataset"]


def test_resources_from_datasets_skips_private_datasets():
    active = _dataset("active-dataset", archived=False)
    private = _dataset("private-dataset", archived=False, private=True)

    resources = consolidation.resources_from_datasets([private, active], [])

    assert _resource_ids(resources) == ["resource-active-dataset"]


def test_resources_from_datasets_skips_ignored_datasets():
    active = _dataset("active-dataset", archived=False)
    ignored = _dataset("ignored-dataset", archived=False)

    resources = consolidation.resources_from_datasets(
        [ignored, active], ignored_datasets=["ignored-dataset"]
    )

    assert _resource_ids(resources) == ["resource-active-dataset"]


def test_resources_from_datasets_builds_resource_rows():
    dataset = _dataset("active-dataset", archived=False, with_orga=True)

    resources = consolidation.resources_from_datasets([dataset], [])

    assert len(resources) == 1
    assert resources[0]["dataset_id"] == "active-dataset"
    assert resources[0]["resource_id"] == "resource-active-dataset"
    assert resources[0]["resource_extension"] == "csv"
    assert resources[0]["is_orga"] is True
    assert resources[0]["organization_or_owner"] == "an-organization"
    assert resources[0]["error_type"] is None


def test_fetch_dataset_details_skips_deleted_datasets():
    active = _dataset("active-dataset", archived=False)

    summaries = [{"id": "deleted-dataset"}, {"id": "active-dataset"}]
    datasets = consolidation.fetch_dataset_details(
        summaries, lambda dataset_id: active if dataset_id == "active-dataset" else None
    )

    assert [d["id"] for d in datasets] == ["active-dataset"]


def test_parse_api_fetches_details_then_builds_resources(monkeypatch):
    active = _dataset("active-dataset", archived=False)
    deleted = _dataset("deleted-dataset", archived=False)

    class FakeClient:
        def get_all_from_api_query(self, url, mask=None):
            return iter([{"id": d["id"]} for d in [deleted, active]])

    monkeypatch.setattr(consolidation, "local_client", FakeClient())
    fake_session = FakeSearchSession([active])
    monkeypatch.setattr(consolidation.requests, "Session", lambda: fake_session)

    df = consolidation.parse_api(
        "api/2/datasets/search/?q=foo", "https://data.gouv.fr/api/1/"
    )

    assert fake_session.closed
    assert list(df["dataset_id"]) == ["active-dataset"]
