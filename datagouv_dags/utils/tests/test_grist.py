import pytest

from datagouv_dags.utils.grist import (
    _build_request,
    _is_incapsula_waf_blocked,
    _is_retryable_status_or_waf,
    handle_grist_error,
)
from datagouv_dags.utils.pace import Pace

WAF_PAGE = (
    "<html><body>Request unsuccessful. Incapsula incident ID: "
    "1245000000000000000000000000000000000000000</body></html>"
)


def test_handle_grist_error_ok_response_does_nothing(response):
    handle_grist_error(response(200, "{}", "application/json"))


@pytest.mark.parametrize("status_code", [403, 429, 500])
def test_handle_grist_error_raises_with_status_code(response, status_code):
    with pytest.raises(Exception, match=str(status_code)):
        handle_grist_error(response(status_code, "denied", "text/html"))


def test_handle_grist_error_reports_the_api_error_field(response):
    with pytest.raises(Exception, match="Table missing"):
        handle_grist_error(
            response(404, '{"error": "Table missing"}', content_type="application/json")
        )


def test_handle_grist_error_reports_body_when_not_json(response):
    with pytest.raises(Exception, match="Forbidden"):
        handle_grist_error(response(403, "Forbidden", "text/plain"))


# --- Grist-specific retryable detection (wired into _build_request) ---


def test_incapsula_waf_403_is_detected_as_retryable(response):
    assert _is_incapsula_waf_blocked(response(403, WAF_PAGE, "text/html"))


def test_plain_403_is_not_retryable(response):
    assert not _is_incapsula_waf_blocked(response(403, "Forbidden", "text/plain"))


def test_waf_403_is_retryable(response):
    assert _is_retryable_status_or_waf(response(403, WAF_PAGE, "text/html"))


def test_transient_statuses_are_retryable(response):
    for status_code in (408, 429, 500, 502, 503, 504):
        assert _is_retryable_status_or_waf(
            response(status_code, "retry me", "text/plain")
        )


def test_plain_403_and_ok_are_not_retryable(response):
    assert not _is_retryable_status_or_waf(response(403, "Forbidden", "text/plain"))
    assert not _is_retryable_status_or_waf(response(200, "{}", "application/json"))


# --- Composition of pace + retry through _build_request ---


def test_grist_request_retries_waf_403_then_succeeds(response, fake_session):
    session = fake_session(
        [response(403, WAF_PAGE, "text/html"), response(200, "{}", "application/json")]
    )
    request = _build_request(session, Pace(0.0, 0.0), wait=lambda _state: 0)
    assert request("get", "http://test-grist/api/docs/1/rows").status_code == 200
    assert session.calls == 2


def test_grist_request_does_not_retry_plain_403(response, fake_session):
    session = fake_session([response(403, "Forbidden", "text/plain")])
    request = _build_request(session, Pace(0.0, 0.0), wait=lambda _state: 0)
    result = request("get", "http://test-grist/api/docs/1/rows")
    assert result.status_code == 403
    assert session.calls == 1
