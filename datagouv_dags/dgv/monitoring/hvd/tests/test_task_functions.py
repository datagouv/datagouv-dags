"""Unit tests for the resilient per-dataset quality fetch.

``update_dataset_quality`` and ``update_all_qualities`` must distinguish
transient outages from unavailable datasets and unexpected payloads.
A persistent outage must interrupt the pass before the Grist export.
"""

import logging
from unittest.mock import Mock

import pandas as pd
import pytest
import requests

from datagouv_dags.dgv.monitoring.hvd.task_functions import (
    API_TABULAIRE_ID,
    DatagouvApiUnreachable,
    dataservice_information,
    fetch_contact_point,
    fetch_removed_dataset_info,
    sort_dataservices_by_relevance,
    update_all_qualities,
    update_dataset_quality,
)


@pytest.fixture(autouse=True)
def waits(monkeypatch):
    delays = []
    monkeypatch.setattr("time.sleep", delays.append)
    return delays


class FakeResponse:
    def __init__(self, ok=True, status_code=200, payload=None):
        self.ok = ok
        self.status_code = status_code
        self.headers = {}
        self._payload = payload

    def json(self):
        if self._payload is None:
            raise requests.exceptions.JSONDecodeError("Expecting value", "", 0)
        return self._payload


class FakeTable:
    def __init__(self):
        self.calls = []

    def update_records(self, conditions, new_values):
        self.calls.append((conditions, new_values))


def fake_get(response=None, exc=None, calls=None):

    def get(url, headers=None, **kwargs):
        if exc is not None:
            raise exc
        if calls is not None:
            calls.append((url, headers))
        return response

    return get


def test_updates_quality_and_sets_unreachable_false():
    table = FakeTable()
    calls = []
    payload = {"quality": {"score": 0.7, "this_field": 1, "that_field": 2}}
    assert update_dataset_quality(
        "abc123",
        table,
        get=fake_get(response=FakeResponse(payload=payload), calls=calls),
    )
    assert table.calls == [
        ({"id2": "abc123"}, {"this_field": 1, "that_field": 2, "unreachable": False})
    ]
    assert calls == [
        ("https://www.data.gouv.fr/api/1/datasets/abc123/", {"X-fields": "quality"})
    ]


def test_404_marks_unreachable_without_retry(caplog):
    table = FakeTable()
    get = Mock(return_value=FakeResponse(ok=False, status_code=404))
    assert not update_dataset_quality("abc123", table, get=get)
    get.assert_called_once()
    assert table.calls == [({"id2": "abc123"}, {"unreachable": True})]
    assert "HTTP 404" in caplog.text


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504, 599])
def test_persistent_outage_aborts_without_marking_dataset(status, waits):
    table = FakeTable()
    get = Mock(return_value=FakeResponse(ok=False, status_code=status))
    with pytest.raises(DatagouvApiUnreachable, match=str(status)):
        update_dataset_quality("abc123", table, get=get)
    assert get.call_count == 5
    assert waits == [10, 20, 40, 60]
    assert table.calls == []


def test_transport_and_http_failures_share_one_retry_budget(monkeypatch, waits):
    table = FakeTable()
    limited = FakeResponse(ok=False, status_code=429)
    limited.headers["Retry-After"] = "15"
    request = Mock(
        side_effect=[
            limited,
            requests.ReadTimeout(),
            FakeResponse(ok=False, status_code=503),
            requests.ConnectionError(),
            FakeResponse(payload={"quality": {"metric": 1}}),
        ]
    )
    monkeypatch.setattr(requests.Session, "request", request)
    assert update_dataset_quality("abc123", table)
    assert request.call_count == 5
    assert all(call.kwargs["timeout"] == 30 for call in request.call_args_list)
    assert waits == [15, 20, 40, 60]
    assert table.calls == [({"id2": "abc123"}, {"metric": 1, "unreachable": False})]


def test_retry_after_beyond_wait_limit_aborts_without_retry(waits):
    table = FakeTable()
    limited = FakeResponse(ok=False, status_code=429)
    limited.headers["Retry-After"] = "120"
    get = Mock(return_value=limited)
    with pytest.raises(DatagouvApiUnreachable, match="Retry-After"):
        update_dataset_quality("abc123", table, get=get)
    get.assert_called_once()
    assert waits == []
    assert table.calls == []


@pytest.mark.parametrize("fetch", [fetch_removed_dataset_info, fetch_contact_point])
def test_outage_is_not_a_missing_record_or_contact(fetch):
    get = Mock(return_value=FakeResponse(ok=False, status_code=503))
    with pytest.raises(DatagouvApiUnreachable, match="abc123"):
        fetch("abc123", get=get)
    assert get.call_count == 5


def test_mid_batch_outage_keeps_prior_writes_but_skips_success_summary(caplog):
    caplog.set_level(logging.INFO)
    table = FakeTable()
    get = Mock(
        side_effect=[FakeResponse(payload={"quality": {"metric": 1}})]
        + [FakeResponse(ok=False, status_code=503)] * 5
    )
    with pytest.raises(DatagouvApiUnreachable, match="/b/"):
        update_all_qualities(pd.Series(["a", "b", "c"]), table, get=get)
    assert table.calls == [({"id2": "a"}, {"metric": 1, "unreachable": False})]
    assert "Quality metrics: updated" not in caplog.text


def test_connection_error_raises_after_retries():
    table = FakeTable()
    exc = requests.exceptions.ConnectionError(
        "Remote end closed connection without response"
    )
    with pytest.raises(DatagouvApiUnreachable) as excinfo:
        update_dataset_quality("abc123", table, get=fake_get(exc=exc))
    assert "abc123" in str(excinfo.value)
    assert "ConnectionError" in str(excinfo.value)
    assert table.calls == []


def test_unexpected_payload_raises():
    table = FakeTable()
    with pytest.raises(RuntimeError, match="abc123"):
        update_dataset_quality(
            "abc123",
            table,
            get=fake_get(response=FakeResponse(payload={})),
        )


def test_non_dict_quality_raises():
    table = FakeTable()
    with pytest.raises(RuntimeError, match="abc123"):
        update_dataset_quality(
            "abc123",
            table,
            get=fake_get(response=FakeResponse(payload={"quality": None})),
        )


def test_update_all_qualities_counts_results(caplog):
    caplog.set_level(logging.INFO)
    table = FakeTable()
    payload = {"quality": {"this_field": 1}}
    get = fake_get(response=FakeResponse(payload=payload))
    updated, unreachable = update_all_qualities(
        pd.Series(["a", "b", "c"]), table, get=get
    )
    assert (updated, unreachable) == (3, 0)
    assert len(table.calls) == 3
    assert "updated 3 datasets" in caplog.text


def test_update_all_qualities_mixed(caplog):
    caplog.set_level(logging.INFO)
    table = FakeTable()

    def get_with_mix(url, headers=None, **kwargs):
        if url.endswith("/bad/"):
            return FakeResponse(ok=False, status_code=404)
        return FakeResponse(payload={"quality": {"this_field": 1}})

    updated, unreachable = update_all_qualities(
        pd.Series(["ok1", "bad", "ok2"]), table, get=get_with_mix
    )
    assert (updated, unreachable) == (2, 1)
    assert "updated 2 datasets, marked 1 unreachable" in caplog.text


def test_update_all_qualities_aborts_on_api_down():
    table = FakeTable()
    exc = requests.exceptions.ConnectionError("boom")
    with pytest.raises(DatagouvApiUnreachable):
        update_all_qualities(
            pd.Series(["a", "b"]),
            table,
            get=fake_get(exc=exc),
        )


def test_fetch_removed_dataset_info_success():
    calls = []
    payload = {"title": "Toutes les données", "organization": {"name": "DINUM"}}
    assert fetch_removed_dataset_info(
        "abc123", get=fake_get(response=FakeResponse(payload=payload), calls=calls)
    ) == ("Toutes les données", "DINUM")
    assert calls == [
        (
            "https://www.data.gouv.fr/api/1/datasets/abc123/",
            {"X-fields": "title,organization{name}"},
        )
    ]


def test_fetch_removed_dataset_info_http_error_returns_none(caplog):
    assert (
        fetch_removed_dataset_info(
            "abc123", get=fake_get(response=FakeResponse(ok=False, status_code=404))
        )
        is None
    )
    assert "HTTP 404" in caplog.text


def test_fetch_removed_dataset_info_api_down_raises():
    exc = requests.exceptions.ConnectionError("boom")
    with pytest.raises(DatagouvApiUnreachable) as excinfo:
        fetch_removed_dataset_info("abc123", get=fake_get(exc=exc))
    assert "abc123" in str(excinfo.value)


def test_fetch_removed_dataset_info_unexpected_payload_raises():
    with pytest.raises(RuntimeError, match="abc123"):
        fetch_removed_dataset_info(
            "abc123",
            get=fake_get(response=FakeResponse(payload={"title": "no org"})),
        )


def test_fetch_contact_point_success():
    payload = {"contact_point": {"name": "Service SIG", "email": "sig@example.fr"}}
    assert fetch_contact_point(
        "https://www.data.gouv.fr/api/1/datasets/abc123/",
        get=fake_get(response=FakeResponse(payload=payload)),
    ) == {"name": "Service SIG", "email": "sig@example.fr"}


def test_fetch_contact_point_missing_or_null_returns_empty():
    for payload in ({}, {"contact_point": None}):
        assert (
            fetch_contact_point(
                "https://www.data.gouv.fr/api/1/datasets/abc123/",
                get=fake_get(response=FakeResponse(payload=payload)),
            )
            == {}
        )


def test_fetch_contact_point_http_error_returns_empty(caplog):
    assert (
        fetch_contact_point(
            "https://www.data.gouv.fr/api/1/datasets/abc123/",
            get=fake_get(response=FakeResponse(ok=False, status_code=404)),
        )
        == {}
    )
    assert "HTTP 404" in caplog.text


def test_fetch_contact_point_api_down_raises():
    exc = requests.exceptions.ConnectionError("boom")
    with pytest.raises(DatagouvApiUnreachable) as excinfo:
        fetch_contact_point(
            "https://www.data.gouv.fr/api/1/datasets/abc123/",
            get=fake_get(exc=exc),
        )
    assert "abc123" in str(excinfo.value)


def test_fetch_contact_point_unexpected_payload_raises():
    with pytest.raises(RuntimeError, match="abc123"):
        fetch_contact_point(
            "https://www.data.gouv.fr/api/1/datasets/abc123/",
            get=fake_get(response=FakeResponse(payload=["not", "a", "dict"])),
        )


def test_sort_dataservices_by_relevance_prefers_hvd_category():
    # Reproduces the real "Base Sirene" case: Melodi carries a *different* HVD
    # category tag ("statistiques") than the dataset, Sirene open data carries
    # the matching one ("entreprises-et-propriete-dentreprises").
    dataservices = pd.DataFrame(
        [
            {
                "id": "melodi_id",
                "title": "API Melodi",
                "tags": "hvd,statistiques",
                "organization_id": "insee_org",
            },
            {
                "id": "sirene_id",
                "title": "API Sirene open data",
                "tags": "entreprises-et-propriete-dentreprises,hvd",
                "organization_id": "insee_org",
            },
            {
                "id": "autre_id",
                "title": "API Recherche d'Entreprises",
                "tags": "entreprise,sirene",
                "organization_id": "dinum_org",
            },
        ]
    )
    ranked = sort_dataservices_by_relevance(
        dataservices,
        dataset_categories=["entreprises-et-propriete-dentreprises"],
        dataset_org_id="insee_org",
    )
    assert list(ranked["title"]) == [
        "API Sirene open data",
        "API Melodi",
        "API Recherche d'Entreprises",
    ]


def test_sort_dataservices_by_relevance_prefers_producer_without_category():
    dataservices = pd.DataFrame(
        [
            {
                "id": "tierce_id",
                "title": "API tierce",
                "tags": "hvd",
                "organization_id": "other_org",
            },
            {
                "id": "prod_id",
                "title": "API du producteur",
                "tags": "",
                "organization_id": "producer_org",
            },
        ]
    )
    ranked = sort_dataservices_by_relevance(
        dataservices,
        dataset_categories=[],
        dataset_org_id="producer_org",
    )
    assert list(ranked["title"]) == ["API du producteur", "API tierce"]


def test_sort_dataservices_by_relevance_prefers_producer_over_certified():
    # The dataset's producer (2nd key) ranks above a certified organization
    # (3rd key), even when the producer is not certified itself.
    dataservices = pd.DataFrame(
        [
            {
                "id": "certified_id",
                "title": "API tierce certifiée",
                "tags": "",
                "organization_id": "certified_org",
            },
            {
                "id": "prod_id",
                "title": "API du producteur non certifié",
                "tags": "hvd",
                "organization_id": "producer_org",
            },
        ]
    )
    ranked = sort_dataservices_by_relevance(
        dataservices,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids={"certified_org"},
    )
    assert list(ranked["title"]) == [
        "API du producteur non certifié",
        "API tierce certifiée",
    ]


def test_sort_dataservices_by_relevance_prefers_certified_over_hvd_tag():
    # A dataservice from a certified organization beats a non-certified one
    # that only carries the "hvd" tag.
    dataservices = pd.DataFrame(
        [
            {
                "id": "no_signal_hvd_id",
                "title": "API d'un particulier taguée hvd",
                "tags": "hvd",
                "organization_id": "no_signal_org",
            },
            {
                "id": "certified_id",
                "title": "API d'une organisation certifiée",
                "tags": "",
                "organization_id": "certified_org",
            },
        ]
    )
    ranked = sort_dataservices_by_relevance(
        dataservices,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids={"certified_org"},
    )
    assert list(ranked["title"]) == [
        "API d'une organisation certifiée",
        "API d'un particulier taguée hvd",
    ]


def test_dataservice_information_prefers_tabular_over_no_signal_service():
    # Only a no-signal dataservice is linked next to the generic tabular API:
    # the tabular API is preferred over it.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "no_signal_service_id",
                "title": "API d'un particulier",
                "datasets": "dataset_789",
                "tags": "foo",
                "organization_id": "no_signal_org",
                "base_api_url": "https://no-signal.fr/api",
                "machine_documentation_url": "https://no-signal.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/no-signal",
            },
            {
                "id": API_TABULAIRE_ID,
                "title": "API Table",
                "datasets": "dataset_789",
                "tags": "",
                "organization_id": "datagouv_org",
                "base_api_url": "https://www.data.gouv.fr/api/2/datasets/dataset_789",
                "machine_documentation_url": "",
                "url": "https://www.data.gouv.fr/dataservices/api-table",
            },
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_789",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids={"other_certified_org"},
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "data.gouv"}})
        ),
    )
    assert result == (
        "API Table",
        "https://www.data.gouv.fr/api/2/datasets/dataset_789",
        "",
        "https://www.data.gouv.fr/dataservices/api-table",
        "data.gouv",
    )


def test_dataservice_information_prefers_wms_wfs_resource_over_no_signal_service():
    # A no-signal dataservice loses against the dataset's own WMS/WFS
    # resource, even when the generic tabular API is not linked.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "no_signal_service_id",
                "title": "API d'un particulier",
                "datasets": "dataset_791",
                "tags": "foo",
                "organization_id": "no_signal_org",
                "base_api_url": "https://no-signal.fr/api",
                "machine_documentation_url": "https://no-signal.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/no-signal",
            }
        ]
    )
    df_resources = pd.DataFrame(
        [
            {
                "dataset.id": "dataset_791",
                "url": "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
                "format": "",
                "title": "WMS du dataset",
                "id": "res_1",
                "dataset.url": "https://www.data.gouv.fr/datasets/dataset_791",
            }
        ]
    )
    result = dataservice_information(
        "dataset_791",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Producteur"}})
        ),
    )
    assert result == (
        "WMS du dataset",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://www.data.gouv.fr/datasets/dataset_791#/resources/res_1",
        "Producteur",
    )


def test_dataservice_information_prefers_wms_wfs_resource_over_tabular():
    # A no-signal dataservice loses against the dataset's own WMS/WFS resource
    # even when the generic tabular API is also linked: the WMS/WFS branch is
    # checked before the tabular fallback.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "no_signal_service_id",
                "title": "API d'un particulier",
                "datasets": "dataset_792",
                "tags": "foo",
                "organization_id": "no_signal_org",
                "base_api_url": "https://no-signal.fr/api",
                "machine_documentation_url": "https://no-signal.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/no-signal",
            },
            {
                "id": API_TABULAIRE_ID,
                "title": "API Table",
                "datasets": "dataset_792",
                "tags": "",
                "organization_id": "datagouv_org",
                "base_api_url": "https://www.data.gouv.fr/api/2/datasets/dataset_792",
                "machine_documentation_url": "",
                "url": "https://www.data.gouv.fr/dataservices/api-table",
            },
        ]
    )
    df_resources = pd.DataFrame(
        [
            {
                "dataset.id": "dataset_792",
                "url": "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
                "format": "",
                "title": "WMS du dataset",
                "id": "res_1",
                "dataset.url": "https://www.data.gouv.fr/datasets/dataset_792",
            }
        ]
    )
    result = dataservice_information(
        "dataset_792",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids={"other_certified_org"},
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Producteur"}})
        ),
    )
    assert result == (
        "WMS du dataset",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://www.data.gouv.fr/datasets/dataset_792#/resources/res_1",
        "Producteur",
    )


def test_dataservice_information_prefers_relevant_service_over_wms_resource():
    # A dataservice with a ranking signal (here the producer with an ``hvd``
    # tag) wins over the dataset's own WMS/WFS resource.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "prod_service_id",
                "title": "API du producteur",
                "datasets": "dataset_793",
                "tags": "hvd",
                "organization_id": "producer_org",
                "base_api_url": "https://prod.fr/api",
                "machine_documentation_url": "https://prod.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/prod",
            }
        ]
    )
    df_resources = pd.DataFrame(
        [
            {
                "dataset.id": "dataset_793",
                "url": "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
                "format": "",
                "title": "WMS du dataset",
                "id": "res_1",
                "dataset.url": "https://www.data.gouv.fr/datasets/dataset_793",
            }
        ]
    )
    result = dataservice_information(
        "dataset_793",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=[],
        dataset_org_id="producer_org",
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Producteur"}})
        ),
    )
    assert result == (
        "API du producteur",
        "https://prod.fr/api",
        "https://prod.fr/doc",
        "https://www.data.gouv.fr/dataservices/prod",
        "Producteur",
    )


def test_dataservice_information_prefers_wms_wfs_over_hvd_tag_only_service():
    # The ``hvd`` tag alone is not a ranking signal: a third-party dataservice
    # carrying only the self-declared ``hvd`` tag loses against the dataset's
    # own WMS/WFS resource.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "hvd_only_id",
                "title": "API tierce taguée hvd",
                "datasets": "dataset_801",
                "tags": "hvd",
                "organization_id": "third_party_org",
                "base_api_url": "https://third-party.fr/api",
                "machine_documentation_url": "https://third-party.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/hvd-only",
            }
        ]
    )
    df_resources = pd.DataFrame(
        [
            {
                "dataset.id": "dataset_801",
                "url": "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
                "format": "",
                "title": "WMS du dataset",
                "id": "res_1",
                "dataset.url": "https://www.data.gouv.fr/datasets/dataset_801",
            }
        ]
    )
    result = dataservice_information(
        "dataset_801",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids=set(),
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Producteur"}})
        ),
    )
    assert result == (
        "WMS du dataset",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://geodata.fr/wms?service=WMS&request=GetCapabilities",
        "https://www.data.gouv.fr/datasets/dataset_801#/resources/res_1",
        "Producteur",
    )


def test_dataservice_information_prefers_tabular_over_hvd_tag_only_service():
    # A third-party dataservice carrying only the ``hvd`` tag is not
    # signal-carrying: the generic tabular API wins over it.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "hvd_only_id",
                "title": "API tierce taguée hvd",
                "datasets": "dataset_802",
                "tags": "hvd",
                "organization_id": "third_party_org",
                "base_api_url": "https://third-party.fr/api",
                "machine_documentation_url": "https://third-party.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/hvd-only",
            },
            {
                "id": API_TABULAIRE_ID,
                "title": "API Table",
                "datasets": "dataset_802",
                "tags": "",
                "organization_id": "datagouv_org",
                "base_api_url": "https://www.data.gouv.fr/api/2/datasets/dataset_802",
                "machine_documentation_url": "",
                "url": "https://www.data.gouv.fr/dataservices/api-table",
            },
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_802",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=[],
        dataset_org_id="producer_org",
        certified_organization_ids=set(),
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "data.gouv"}})
        ),
    )
    assert result == (
        "API Table",
        "https://www.data.gouv.fr/api/2/datasets/dataset_802",
        "",
        "https://www.data.gouv.fr/dataservices/api-table",
        "data.gouv",
    )


def test_dataservice_information_keeps_hvd_tag_only_service_as_last_resort():
    # Without any better fallback (no WMS/WFS resource, no tabular API), an
    # ``hvd``-tag-only dataservice is still returned rather than nothing.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "hvd_only_id",
                "title": "API tierce taguée hvd",
                "datasets": "dataset_803",
                "tags": "hvd",
                "organization_id": "third_party_org",
                "base_api_url": "https://third-party.fr/api",
                "machine_documentation_url": "https://third-party.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/hvd-only",
            }
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_803",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Inconnu"}})
        ),
    )
    assert result[0] == "API tierce taguée hvd"
    assert result[4] == "Inconnu"


def test_dataservice_information_keeps_no_signal_service_without_tabular():
    # When the generic tabular API is not linked, a no-signal dataservice is
    # still returned rather than nothing.
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "no_signal_service_id",
                "title": "API d'un particulier",
                "datasets": "dataset_790",
                "tags": "foo",
                "organization_id": "no_signal_org",
                "base_api_url": "https://no-signal.fr/api",
                "machine_documentation_url": "https://no-signal.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/no-signal",
            }
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_790",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Inconnu"}})
        ),
    )
    assert result[0] == "API d'un particulier"
    assert result[4] == "Inconnu"


def test_dataservice_information_prefers_sirene_over_melodi():
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "melodi_id",
                "title": "API Melodi",
                "datasets": "dataset_123",
                "tags": "hvd,statistiques",
                "organization_id": "insee_org",
                "base_api_url": "https://api.insee.fr/melodi/",
                "machine_documentation_url": "https://melodi/doc",
                "url": "https://www.data.gouv.fr/dataservices/api-melodi",
            },
            {
                "id": "sirene_id",
                "title": "API Sirene open data",
                "datasets": "dataset_123",
                "tags": "entreprises-et-propriete-dentreprises,hvd",
                "organization_id": "insee_org",
                "base_api_url": "https://api.insee.fr/api-sirene/3.11",
                "machine_documentation_url": "https://sirene/doc",
                "url": "https://www.data.gouv.fr/dataservices/api-sirene-open-data",
            },
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_123",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        dataset_categories=["entreprises-et-propriete-dentreprises"],
        dataset_org_id="insee_org",
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Insee"}})
        ),
    )
    assert result == (
        "API Sirene open data",
        "https://api.insee.fr/api-sirene/3.11",
        "https://sirene/doc",
        "https://www.data.gouv.fr/dataservices/api-sirene-open-data",
        "Insee",
    )


def test_dataservice_information_keeps_export_order_without_ranking_signals():
    df_dataservices = pd.DataFrame(
        [
            {
                "id": "first_id",
                "title": "Première API",
                "datasets": "dataset_456",
                "tags": "foo",
                "organization_id": "org_a",
                "base_api_url": "https://first.fr/api",
                "machine_documentation_url": "https://first.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/first",
            },
            {
                "id": "second_id",
                "title": "Deuxième API",
                "datasets": "dataset_456",
                "tags": "bar",
                "organization_id": "org_b",
                "base_api_url": "https://second.fr/api",
                "machine_documentation_url": "https://second.fr/doc",
                "url": "https://www.data.gouv.fr/dataservices/second",
            },
        ]
    )
    df_resources = pd.DataFrame(
        columns=["dataset.id", "url", "format", "title", "id", "dataset.url"]
    )
    result = dataservice_information(
        "dataset_456",
        df_dataservices=df_dataservices,
        df_resources=df_resources,
        get=fake_get(
            response=FakeResponse(payload={"contact_point": {"name": "Contact"}})
        ),
    )
    assert result[0] == "Première API"
    assert result[4] == "Contact"
