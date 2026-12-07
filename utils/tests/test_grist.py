import pytest
import requests
from datagouvfr_data_pipelines.utils.grist import handle_grist_error


def _response(status_code: int, text: str, content_type: str | None = None):
    response = requests.Response()
    response.status_code = status_code
    response._content = text.encode("utf-8")
    if content_type:
        response.headers["Content-Type"] = content_type
    return response


def test_handle_grist_error_ok_response_does_nothing():
    handle_grist_error(_response(200, "{}", "application/json"))


@pytest.mark.parametrize("status_code", [403, 429, 500])
def test_handle_grist_error_raises_with_status_code(status_code):
    with pytest.raises(Exception, match=str(status_code)):
        handle_grist_error(_response(status_code, "denied", "text/html"))


def test_handle_grist_error_reports_the_api_error_field():
    with pytest.raises(Exception, match="Table missing"):
        handle_grist_error(
            _response(
                404,
                '{"error": "Table missing"}',
                content_type="application/json",
            )
        )


def test_handle_grist_error_reports_body_when_not_json():
    with pytest.raises(Exception, match="Forbidden"):
        handle_grist_error(_response(403, "Forbidden", "text/plain"))
