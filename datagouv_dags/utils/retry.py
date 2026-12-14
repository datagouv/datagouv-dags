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


def retry_on(
    predicate: Callable[[BaseException], bool],
    *,
    attempts: int = 5,
    wait=wait_exponential(multiplier=10, max=60),
):
    """Build a retry decorator that retries when ``predicate`` says so.

    The predicate is called with each exception raised by the wrapped function;
    returning ``True`` triggers a retry. Thin wrapper around
    :func:`_simple_connection_retry` so callers do not need tenacity-specific
    knowledge.

    Args:
        predicate: callable taking an exception and returning whether to retry.
        attempts: max number of attempts before giving up (defaults to 5).
        wait: callable returning the seconds to sleep between attempts
            (defaults to exponential backoff).

    Returns:
        A tenacity retry decorator with the shared connection-retry settings.
    """
    return _simple_connection_retry(
        attempts=attempts, retry=retry_if_exception(predicate), wait=wait
    )


# Status codes that generally deserve a retry (transient / server-side).
TRANSIENT_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class TransientHTTPError(Exception):
    """A response that deserves a retry (transient status or anti-bot block)."""

    def __init__(self, response: requests.Response, message: str | None = None):
        self.response = response
        self.status_code = response.status_code
        super().__init__(
            message
            or f"Transient HTTP error {response.status_code} for {response.url}: "
            f"{response.text[:200]}"
        )


def is_retryable_transient(exc: BaseException) -> bool:
    """Whether ``exc`` is worth retrying (transport error or transient HTTP response)."""
    # ? this syntax checks if exc is an instance of any the classes listed in the tuple
    return isinstance(exc, (requests.RequestException, TransientHTTPError))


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
