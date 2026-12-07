from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from datagouvfr_data_pipelines.utils import datagouv_pagination
from tenacity import stop_after_attempt, wait_none


class FakeClient:
    base_url = "https://www.data.gouv.fr"

    def __init__(self, get):
        self.session: Any = SimpleNamespace(get=get)


@pytest.fixture(autouse=True)
def _fast_retries(monkeypatch):
    monkeypatch.setattr(datagouv_pagination._get_api_page.retry, "wait", wait_none())
    monkeypatch.setattr(
        datagouv_pagination._get_api_page.retry, "stop", stop_after_attempt(3)
    )


def _response(request, status=200, *, json=None, headers=None):
    return httpx.Response(status, json=json, headers=headers or {}, request=request)


def test_get_all_from_api_query_paginates_and_sets_mask():
    first_url = f"{FakeClient.base_url}/api/1/objects/?page_size=100"
    second_url = f"{FakeClient.base_url}/api/1/objects/?page=2"
    pages = {
        first_url: {"data": [{"id": "1"}], "next_page": second_url},
        second_url: {"data": [{"id": "2"}], "next_page": None},
    }
    seen = []

    def get(url, headers=None):
        request = httpx.Request("GET", url, headers=headers)
        seen.append(request)
        return _response(request, json=pages[str(request.url)])

    items = list(
        datagouv_pagination.get_all_from_api_query(
            FakeClient(get), "api/1/objects/?page_size=100", mask="data{id}"
        )
    )

    assert items == [{"id": "1"}, {"id": "2"}]
    assert seen[0].headers["X-fields"] == "data{id},next_page"
    assert seen[1].headers["X-fields"] == "data{id},next_page"


def test_get_all_from_api_query_retries_redirect():
    calls = 0

    def get(url, headers=None):
        nonlocal calls
        calls += 1
        request = httpx.Request("GET", url, headers=headers)
        if calls == 1:
            return _response(
                request, 302, headers={"location": "http://sorry.data.gouv.fr"}
            )
        return _response(request, json={"data": [{"id": "1"}], "next_page": None})

    items = list(
        datagouv_pagination.get_all_from_api_query(
            FakeClient(get), "api/1/users/?page=1"
        )
    )

    assert items == [{"id": "1"}]
    assert calls == 2


def test_get_all_from_api_query_retries_connection_drops():
    calls = 0

    def get(url, headers=None):
        nonlocal calls
        calls += 1
        request = httpx.Request("GET", url, headers=headers)
        if calls == 1:
            raise httpx.RemoteProtocolError(
                "Server disconnected without sending a response.", request=request
            )
        return _response(request, json={"data": [{"id": "1"}], "next_page": None})

    items = list(
        datagouv_pagination.get_all_from_api_query(
            FakeClient(get), "api/1/users/?page=1"
        )
    )

    assert items == [{"id": "1"}]
    assert calls == 2


def test_get_all_from_api_query_does_not_retry_client_errors():
    calls = 0

    def get(url, headers=None):
        nonlocal calls
        calls += 1
        return _response(httpx.Request("GET", url, headers=headers), 404)

    with pytest.raises(httpx.HTTPStatusError):
        list(
            datagouv_pagination.get_all_from_api_query(
                FakeClient(get), "api/1/users/?page=1"
            )
        )

    assert calls == 1


def test_get_all_from_api_query_throttles_between_pages(monkeypatch):
    first_url = f"{FakeClient.base_url}/api/1/objects/?page_size=100"
    second_url = f"{FakeClient.base_url}/api/1/objects/?page=2"
    pages = {
        first_url: {"data": [{"id": "1"}], "next_page": second_url},
        second_url: {"data": [{"id": "2"}], "next_page": None},
    }

    def get(url, headers=None):
        request = httpx.Request("GET", url, headers=headers)
        return _response(request, json=pages[str(request.url)])

    slept = []
    fake_clock = {"now": 0.0}

    def fake_monotonic():
        return fake_clock["now"]

    def fake_sleep(seconds):
        slept.append(seconds)
        fake_clock["now"] += seconds

    monkeypatch.setattr(datagouv_pagination.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(datagouv_pagination.time, "sleep", fake_sleep)
    items = list(
        datagouv_pagination.get_all_from_api_query(
            FakeClient(get), "api/1/objects/?page_size=100", min_interval=0.5
        )
    )

    assert items == [{"id": "1"}, {"id": "2"}]
    assert slept == [0.5]
