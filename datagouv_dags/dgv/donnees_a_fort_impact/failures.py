"""Controlled failure labels for exceptions, shared by ``dag_log`` and the alerts."""

import requests

from datagouv_dags.utils.retry import TransientHTTPError


def short_reason(exc: BaseException) -> str:
    """Controlled, one-line failure label for alerts and ``dag_log``.

    ``str(exc)`` is never returned: an exception message may embed local paths,
    URLs or other sensitive text, the full message stays in the Airflow logs.
    HTTP status codes are checked data, never user text; anything else keeps
    its exception class name. The phrases are host-neutral because the same
    exceptions are raised by the data.gouv and the Grist HTTP calls — we can
    label the failure type, not the failing service. Order matters:
    ``ConnectTimeout`` inherits from both ``ConnectionError`` and ``Timeout``.
    """
    if isinstance(exc, TransientHTTPError):
        return f"transient HTTP error {exc.status_code}"
    if isinstance(exc, requests.exceptions.HTTPError):
        status = exc.response.status_code if exc.response is not None else None
        return f"HTTP error {status}" if status is not None else "HTTP error"
    if isinstance(exc, requests.exceptions.Timeout):
        return "request timed out"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return "unreachable host"
    if isinstance(exc, requests.exceptions.JSONDecodeError):
        return "unexpected non-JSON response"
    return type(exc).__name__
