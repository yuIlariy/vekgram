import pytest

import pyrogram.methods.rate_limiter as rate_limiter
from pyrogram.methods.rate_limiter import AdaptiveBucket


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make(monkeypatch, **kwargs):
    clock = Clock()
    monkeypatch.setattr(rate_limiter.time, "monotonic", clock)
    return AdaptiveBucket(rate=16, ceiling=100, burst=8, **kwargs), clock


def test_the_first_flood_cuts_hard_and_a_herd_shaves_every_one(monkeypatch):
    bucket, clock = make(monkeypatch)

    bucket.on_flood()
    assert bucket.rate == 16 * 0.70  # hard cut on the first flood of an episode

    for _ in range(7):  # a herd inside the same second: small cut each, no 1/s wait
        bucket.on_flood()
    assert bucket.rate == pytest.approx(16 * 0.70 * 0.97 ** 7)

    clock.now += 1.0  # a new second: a new episode, so the hard cut applies again
    bucket.on_flood()
    assert bucket.rate == pytest.approx(16 * 0.70 ** 2 * 0.97 ** 7)


def test_a_herd_of_floods_converges_fast_not_one_cut_per_second(monkeypatch):
    # fail-before: with the old 1/s gate, 30 floods in one second applied a
    # single 0.85 cut; the herd must converge the rate much further
    bucket, clock = make(monkeypatch)

    for _ in range(30):
        bucket.on_flood()

    assert bucket.rate < 16 * 0.85
    assert bucket.rate == pytest.approx(16 * 0.70 * 0.97 ** 29)


def test_a_flood_drains_the_burst_so_the_refire_is_paced(monkeypatch):
    bucket, clock = make(monkeypatch)  # burst=8 tokens parked at start
    assert bucket.available == 8

    bucket.on_flood()

    assert bucket.available <= bucket.rate


def test_the_rate_never_drops_below_the_floor(monkeypatch):
    bucket, clock = make(monkeypatch, floor=2.0)

    for _ in range(100):
        clock.now += 1.0
        bucket.on_flood()

    assert bucket.rate == 2.0


def test_clean_seconds_raise_the_rate_up_to_the_ceiling(monkeypatch):
    bucket, clock = make(monkeypatch, step=0.5)

    for _ in range(8):
        bucket.on_success()

    assert bucket.rate == 16

    clock.now += 1.0
    bucket.on_success()

    assert bucket.rate == 16.5

    for _ in range(1000):
        clock.now += 1.0
        bucket.on_success()

    assert bucket.rate == 100


def test_no_raise_right_after_a_flood(monkeypatch):
    bucket, clock = make(monkeypatch)

    clock.now += 1.0
    bucket.on_flood()
    clock.now += 1.5
    bucket.on_success()

    assert bucket.rate == 16 * 0.70

    clock.now += 0.5
    bucket.on_success()

    assert bucket.rate == 16 * 0.70 + 0.5
