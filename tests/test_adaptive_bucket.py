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


def test_the_default_flood_backoff_is_a_gentle_085(monkeypatch):
    # wzgram's convergence: a hard cut parks every flooded worker for the full
    # FLOOD_WAIT and collapses throughput; x0.85 gated at 1/s settles instead
    monkeypatch.delenv("VEKGRAM_FLOOD_BACKOFF", raising=False)
    bucket, _ = make(monkeypatch)
    assert bucket._backoff == 0.85


def test_a_flood_lowers_the_rate_once_per_second(monkeypatch):
    bucket, clock = make(monkeypatch)

    bucket.on_flood()
    assert bucket.rate == 16 * 0.85  # one gentle cut, gated at 1/s

    clock.now += 1.0  # a new second: the gate opens, another gentle cut applies
    bucket.on_flood()
    assert bucket.rate == pytest.approx(16 * 0.85 ** 2)


def test_a_herd_of_floods_in_one_second_applies_a_single_gentle_cut(monkeypatch):
    # the 1/s gate is deliberate (the wzgram shape): a herd of FLOOD_WAITs inside
    # one second must NOT stack cuts - one gentle x0.85 per second lets the rate
    # settle just under the server's limit and hold there (start small, climb,
    # maintain) instead of burst-then-drop
    bucket, clock = make(monkeypatch)

    for _ in range(30):
        bucket.on_flood()

    assert bucket.rate == pytest.approx(16 * 0.85)
    assert bucket.rate > 16 * 0.70  # a hard x0.70 episode cut would land lower


def test_a_flood_does_not_drain_the_burst_tokens(monkeypatch):
    # the burst is intentionally left alone: the re-fire is paced by the lower
    # rate itself; draining the tokens parked a synchronized herd after floods
    bucket, clock = make(monkeypatch)  # burst=8 tokens parked at start
    assert bucket.available == 8

    bucket.on_flood()

    assert bucket.available == 8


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

    assert bucket.rate == 16 * 0.85

    clock.now += 0.5
    bucket.on_success()

    assert bucket.rate == 16 * 0.85 + 0.5


def test_pace_jitter_only_delays_never_accelerates():
    # stealth jitter must never shorten a paced wait: a shorter sleep would
    # exceed the configured rate and invite floods
    for _ in range(500):
        d = rate_limiter.pace_jitter(2.0)
        assert 2.0 <= d <= 2.0 * 1.15 + 1e-9, d


async def test_acquire_never_beats_the_rate_despite_jitter():
    # rate 100/s, burst 1: the first token is free, the next 9 need >= 0.09 s
    # of waiting; with the +0..15% jitter the total lands in [0.09, ~0.104]
    # plus scheduling slack
    import time

    bucket = rate_limiter.TokenBucket(rate=100, burst=1)
    started = time.monotonic()
    for _ in range(10):
        await bucket.acquire()
    elapsed = time.monotonic() - started

    assert elapsed >= 9 / 100 - 0.02, (
        f"acquired 10 tokens at 100/s in {elapsed:.3f}s - jitter must never "
        "make the bucket faster than its rate"
    )
    assert elapsed < 9 / 100 * 1.15 + 0.25, (
        f"{elapsed:.3f}s is far beyond the +15% jitter bound for a 0.09s wait"
    )
