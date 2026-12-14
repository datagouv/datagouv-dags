import logging
from typing import Callable

import requests
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential


def log_retry_attempt(state):
    exception = state.outcome.exception()
    exception_name = type(exception).__name__
    exception_message = str(exception)
    logging.warning(
        f"Retrying {state.fn.__name__} due to {exception_name}: {exception_message}"
    )


def _simple_connection_retry(
    attempts: int = 5,
    func: Callable = log_retry_attempt,
    wait=wait_exponential(multiplier=10, max=60),
    reraise: bool = True,
    **kwargs,
):
    return retry(
        stop=stop_after_attempt(attempts),  # Stop after 5 attempts
        wait=wait,  # Exponential backoff
        before_sleep=func,  # Call this function before each retry
        reraise=reraise,  # Reraise the exception after all retries are exhausted,
        **kwargs,
    )


simple_connection_retry = _simple_connection_retry()


def retry_on(predicate: Callable[[BaseException], bool]):
    """Build a retry decorator that retries when ``predicate`` says so.

    The predicate is called with each exception raised by the wrapped function;
    returning ``True`` triggers a retry. Thin wrapper around
    :func:`_simple_connection_retry` so callers do not need tenacity-specific
    knowledge.

    Args:
        predicate: callable taking an exception and returning whether to retry.

    Returns:
        A tenacity retry decorator with the shared connection-retry settings.
    """
    return _simple_connection_retry(retry=retry_if_exception(predicate))


# Status codes that generally deserve a retry (transient / server-side).
TRANSIENT_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class RequestRetry:
    """requests methods re-implemented with a retry."""

    @classmethod
    @simple_connection_retry
    def get(cls, url: str, **kwargs) -> requests.Response:
        return requests.get(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def post(cls, url: str, **kwargs) -> requests.Response:
        return requests.post(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def put(cls, url: str, **kwargs) -> requests.Response:
        return requests.put(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def patch(cls, url: str, **kwargs) -> requests.Response:
        return requests.patch(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def head(cls, url: str, **kwargs) -> requests.Response:
        return requests.head(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def delete(cls, url: str, **kwargs) -> requests.Response:
        return requests.delete(url, **kwargs)

    @classmethod
    @simple_connection_retry
    def options(cls, url: str, **kwargs) -> requests.Response:
        return requests.options(url, **kwargs)
