"""Space out a sequence of calls that would otherwise hit a service as a burst.

Pacing is the sibling, separate concern of retrying (see ``utils.retry``) and is
agnostic of what is being paced; callers combine the two.
"""

import random
import time


class Pace:
    """Space out a sequence of calls (HTTP requests, DB writes, ...).

    Args:
        min_interval: minimum seconds between two calls (default 1.0).
        max_jitter: upper bound of the extra seconds drawn by ``jitter`` and
            added on top of the interval, to de-synchronize concurrent callers
            (default 0.5). ``0`` disables jitter.
        now: callable returning the current time in seconds, monotonic (never
            decreasing), default ``time.monotonic``; injectable for tests.
        sleep: callable sleeping for the given seconds (default
            ``time.sleep``), injectable for tests.
        jitter: callable ``(low, high) -> seconds`` drawing the added-on
            seconds in ``[low, high[`` (default ``random.uniform``),
            injectable for tests.
    """

    def __init__(
        self,
        min_interval: float = 1.0,
        max_jitter: float = 0.5,
        *,
        now=time.monotonic,
        sleep=time.sleep,
        jitter=random.uniform,
    ):
        self.min_interval = min_interval
        self.max_jitter = max_jitter
        self._now = now
        self._sleep = sleep
        self._jitter = jitter
        self._last_request_at: float | None = None

    def wait(self) -> None:
        now = self._now()
        if self._last_request_at is None:
            self._last_request_at = now
            return
        elapsed = now - self._last_request_at
        if elapsed < self.min_interval:
            self._sleep(self.min_interval - elapsed + self._jitter(0, self.max_jitter))
        self._last_request_at = self._now()
