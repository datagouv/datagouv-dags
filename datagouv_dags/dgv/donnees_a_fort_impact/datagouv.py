"""data.gouv.fr API helpers: paced, transient-retried requests and dataset metadata."""

from typing import Any, Callable

import requests

from datagouv_dags.utils.pace import Pace
from datagouv_dags.utils.retry import (
    TRANSIENT_STATUS_CODES,
    TransientHTTPError,
    is_retryable_transient,
    retry_on,
)

DATAGOUV_API_URL = "https://www.data.gouv.fr/api/1"
DATAGOUV_REQUEST_MIN_INTERVAL = 0.4  # seconds between two data.gouv API calls

headers = {
    "Accept": "application/json",
    "User-Agent": "datagouv-dags (data.gouv.fr pipelines)",
}


def _build_datagouv_request(
    session: requests.Session,
    pace: Pace,
    *,
    attempts: int | None = None,
    wait: Callable[..., float] | None = None,
) -> Callable[[str, str], requests.Response]:
    """Return a `(method, url) -> Response` callable: paced, then retried.

    Retries on requests transport errors and on data.gouv transient responses
    (408/429/5xx) via :func:`retry_on` — same pattern as ``grist._build_request``.
    """
    retry_kwargs: dict[str, Any] = {}
    if attempts is not None:
        retry_kwargs["attempts"] = attempts
    if wait is not None:
        retry_kwargs["wait"] = wait

    @retry_on(is_retryable_transient, **retry_kwargs)
    def retry_request(method: str, url: str) -> requests.Response:
        response = session.request(method, url)
        if response.status_code in TRANSIENT_STATUS_CODES:
            raise TransientHTTPError(response)
        return response

    def request(method: str, url: str) -> requests.Response:
        pace.wait()
        return retry_request(method, url)

    return request


_datagouv_session = requests.Session()
_datagouv_session.headers.update(headers)
_datagouv_request = _build_datagouv_request(
    _datagouv_session, Pace(min_interval=DATAGOUV_REQUEST_MIN_INTERVAL)
)


def get_dataset_metadata(
    dataset_id: str,
    *,
    request: Callable[[str, str], requests.Response] = _datagouv_request,
) -> dict | None:
    """Dataset payload from the data.gouv API; None when the dataset is deleted."""
    response = request("get", f"{DATAGOUV_API_URL}/datasets/{dataset_id}/")
    if response.status_code in (404, 410):
        return None
    response.raise_for_status()
    return response.json()
