import requests

from datagouv_dags.dgv.donnees_a_fort_impact.failures import short_reason


def test_short_reason_never_leaks_exception_message():
    assert (
        short_reason(
            requests.exceptions.ConnectionError(
                "private path /srv/airflow/secrets/token.txt"
            )
        )
        == "unreachable host"
    )
    assert short_reason(TimeoutError("secret")) == "TimeoutError"


def test_short_reason_maps_http_status_to_checked_code():
    response = requests.Response()
    response.status_code = 429
    assert (
        short_reason(requests.exceptions.HTTPError("full text", response=response))
        == "HTTP error 429"
    )


def test_short_reason_maps_request_timeout():
    assert short_reason(requests.exceptions.Timeout("secret")) == "request timed out"


def test_short_reason_maps_unexpected_json():
    assert (
        short_reason(requests.exceptions.JSONDecodeError("msg", "doc", 0))
        == "unexpected non-JSON response"
    )
