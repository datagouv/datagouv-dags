from datagouv_dags.utils.pace import Pace


def _throttled_pace(min_interval, max_jitter, slept):
    """A Pace driven by an explicit, fake clock instead of ``time``/``random``.

    ``clock`` advances only when ``sleep`` elapses; tests then move the wall
    clock by writing ``clock["value"]`` between calls.
    """
    clock = {"value": 0.0}

    def now():
        return clock["value"]

    def sleep(seconds):
        slept.append(seconds)
        clock["value"] += seconds

    return Pace(
        min_interval,
        max_jitter,
        now=now,
        sleep=sleep,
        jitter=lambda _low, _high: 0.0,
    ), clock


def test_pace_does_not_sleep_on_first_call():
    slept = []
    clock = {"now": 1000.0}
    pace = Pace(
        1.0,
        0.0,
        now=lambda: clock["now"],
        sleep=slept.append,
        jitter=lambda _low, _high: 0.0,
    )
    pace.wait()
    assert slept == []


def test_pace_throttles_back_to_back_calls():
    slept = []
    pace, clock = _throttled_pace(1.0, 0.0, slept)
    pace.wait()  # first call records the time only
    clock["value"] = 0.3
    pace.wait()  # 0.3 < 1.0 -> sleep the remaining 0.7 (clock now 1.0)
    clock["value"] = 2.0
    pace.wait()  # 1.0 since last call -> no sleep
    assert slept == [0.7]


def test_pace_adds_jitter_on_top_of_min_interval():
    slept = []
    clock = {"value": 0.0}

    def sleep(seconds):
        slept.append(seconds)
        clock["value"] += seconds

    pace = Pace(
        1.0,
        0.5,
        now=lambda: clock["value"],
        sleep=sleep,
        jitter=lambda _low, _high: 0.25,
    )
    pace.wait()
    clock["value"] = 0.2
    pace.wait()
    assert slept == [1.0 - 0.2 + 0.25]


def test_pace_with_zero_interval_never_sleeps():
    slept = []
    pace = Pace(
        0.0,
        0.0,
        sleep=slept.append,
        jitter=lambda _low, _high: 0.0,
    )
    for _ in range(3):
        pace.wait()
    assert slept == []
