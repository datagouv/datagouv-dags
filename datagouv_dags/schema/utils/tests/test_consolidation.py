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
    dataset_id: str, *, archived: bool, with_orga: bool = True
) -> dict:
    return {
        "id": dataset_id,
        "title": f"dataset-{dataset_id}",
        "slug": f"dataset-{dataset_id}",
        "page": f"https://www.data.gouv.fr/datasets/{dataset_id}/",
        "private": False,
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


def test_parse_api_skips_archived_datasets(monkeypatch):
    active = _dataset("active-dataset", archived=False)
    archived = _dataset("archived-dataset", archived=True)

    class FakeClient:
        def get_all_from_api_query(self, url, mask=None):
            return iter([archived, active])

    monkeypatch.setattr(consolidation, "local_client", FakeClient())

    df = consolidation.parse_api("api/1/datasets/?schema=foo", "https://data.gouv.fr/api/1/")

    assert list(df["dataset_id"]) == ["active-dataset"]
