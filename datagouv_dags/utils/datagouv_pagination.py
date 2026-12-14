from typing import Any, Iterator, Protocol

import httpx

from datagouv_dags.utils.pace import Pace
from datagouv_dags.utils.retry import TRANSIENT_STATUS_CODES, retry_on


class DataGouvPaginatedClient(Protocol):
    """Client interface needed to paginate through the data.gouv.fr API.

    This targets the data.gouv.fr pagination scheme: the next page URL is
    returned in the JSON body itself (default key ``next_page``), and the
    current page is fetched with ``httpx.Client.get``. Other pagination
    schemes (e.g. link in a response header or cursor) are out of scope.

    ``session`` is the ``httpx.Client`` owned by ``datagouv.Client``, which
    matches this interface.
    """

    base_url: str
    session: httpx.Client


class RetryableAPIResponseError(Exception):
    """Error worth retrying even though the HTTP status is not an error."""


def _is_retryable_api_error(exc: BaseException) -> bool:
    if isinstance(exc, (httpx.TransportError, RetryableAPIResponseError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return (
            exc.response.is_redirect
            or exc.response.status_code in TRANSIENT_STATUS_CODES
        )
    return False


@retry_on(_is_retryable_api_error)
def _get_api_page(
    client: DataGouvPaginatedClient, url: str, headers: dict[str, str]
) -> httpx.Response:
    response = client.session.get(url, headers=headers)
    response.raise_for_status()
    if "application/json" not in response.headers.get("content-type", ""):
        raise RetryableAPIResponseError(
            f"Non-JSON response from {url}: {response.text[:200]}"
        )
    return response


def get_all_from_api_query(
    client: DataGouvPaginatedClient,
    base_query: str,
    next_page: str = "next_page",
    mask: str | None = None,
    _ignore_base_url: bool = False,
    min_interval: float = 0.0,
    pace: Pace | None = None,
) -> Iterator[dict]:
    """Iterate over all items of a paginated JSON API query.

    Same contract as ``datagouv.Client.get_all_from_api_query`` but each page
    request is retried with an exponential backoff. The upstream client does a
    single un-retried request per page, so a transient connection drop, a 429/5xx
    or a 302 redirect to sorry.data.gouv.fr (overload or rate limiting)
    otherwise aborts the whole iteration.

    Args:
        client: client exposing ``base_url`` and an ``httpx`` ``session``.
        base_query: endpoint path (or absolute URL with ``_ignore_base_url``).
        next_page: dotted key holding the next page URL in the JSON response.
        mask: optional ``X-fields`` mask applied to the response.
        _ignore_base_url: do not prefix ``base_query`` with the client base URL.
        min_interval: minimum number of seconds between two page requests, to
            throttle crawling of a large collection. ``0`` disables it. Ignored
            when ``pace`` is provided.
        pace: optional throttler to use instead of building one from
            ``min_interval`` (injectable for tests).

    Yields:
        Each item of the ``data`` field, page after page.
    """
    headers: dict[str, str] = {}
    if mask is not None:
        headers["X-fields"] = f"{mask},{next_page}"

    url: str | None = (
        base_query if _ignore_base_url else f"{client.base_url}/{base_query}"
    )
    pace = pace or Pace(min_interval=min_interval, max_jitter=0.0)
    while url:
        pace.wait()
        payload = _get_api_page(client, url, headers).json()
        yield from payload["data"]
        next_url: Any = payload
        for key in next_page.split("."):
            next_url = next_url.get(key) if isinstance(next_url, dict) else None
            if next_url is None:
                break
        url = next_url if isinstance(next_url, str) else None
