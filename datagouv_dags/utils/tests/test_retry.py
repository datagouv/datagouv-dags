import pytest
import requests

from datagouv_dags.utils.retry import (
    TRANSIENT_STATUS_CODES,
    TransientHTTPError,
    is_retryable_transient,
    retry_on,
)


def test_transient_http_error_carries_response_and_status(response):
    error = TransientHTTPError(response(503, "boom"))
    assert error.status_code == 503
    assert error.response.status_code == 503


def test_transient_http_error_message_exposes_response_body(response):
    error = TransientHTTPError(response(503, "boom"))
    assert "boom" in str(error)


def test_is_retryable_transient_matches_transport_and_http_errors(response):
    assert is_retryable_transient(requests.ConnectionError("down"))
    assert is_retryable_transient(TransientHTTPError(response(429, "slow down")))
    assert not is_retryable_transient(ValueError("nope"))


def _build_request(
    fake_session,
    results,
    *,
    is_retryable=lambda response: False,
    attempts=5,
):
    """Compose :func:`retry_on` with a caller-provided retryability predicate."""
    session = fake_session(results)

    @retry_on(is_retryable_transient, attempts=attempts, wait=lambda _state: 0)
    def request(method: str, url: str, **kwargs):
        response = session.request(method, url, **kwargs)
        if is_retryable(response):
            raise TransientHTTPError(response)
        return response

    return request, session


def test_composition_retries_transient_status_then_succeeds(response, fake_session):
    request, session = _build_request(
        fake_session,
        [response(429, "slow down"), response(200, "{}")],
        is_retryable=lambda result: result.status_code in TRANSIENT_STATUS_CODES,
    )
    assert request("get", "https://api.test/x").status_code == 200
    assert session.calls == 2


def test_composition_retries_transport_error_then_succeeds(response, fake_session):
    request, session = _build_request(
        fake_session, [requests.ConnectionError("boom"), response(200, "{}")]
    )
    assert request("get", "https://api.test/x").status_code == 200
    assert session.calls == 2


def test_composition_retries_anti_bot_block_when_flagged(response, fake_session):
    request, session = _build_request(
        fake_session,
        [response(403, "<html>challenge</html>"), response(200, "{}")],
        is_retryable=lambda result: (
            result.status_code == 403 and "challenge" in result.text
        ),
    )
    assert request("get", "https://api.test/x").status_code == 200
    assert session.calls == 2


def test_composition_returns_non_retryable_response_as_is(response, fake_session):
    request, session = _build_request(fake_session, [response(403, "Forbidden")])
    result = request("get", "https://api.test/x")
    assert result.status_code == 403
    assert session.calls == 1


def test_composition_gives_up_after_exhausting_attempts(response, fake_session):
    request, session = _build_request(
        fake_session,
        [response(429, "slow down"), response(429, "slow down")],
        is_retryable=lambda result: True,
        attempts=2,
    )
    with pytest.raises(TransientHTTPError):
        request("get", "https://api.test/x")
    assert session.calls == 2
