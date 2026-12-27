#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

import asyncio
import os
import random
import time
from typing import Dict, Optional

from pyrogram.env import env_flag, env_float


def pace_jitter(delay: float) -> float:
    """Randomize a paced wait by up to +15% — never less.

    A bucket that fires at exact intervals looks like a bot; a human (or a
    well-behaved client) has noise in its timing. Jittering only ever *adds*
    delay, so the rate ceiling is preserved and flooding is never made worse —
    it just stops looking metronomic.
    """

    return delay * random.uniform(1.0, 1.15)


class TokenBucket:
    def __init__(self, rate: float, burst: Optional[float] = None):
        self._rate = rate
        self._burst = burst if burst is not None else rate
        self._tokens = float(self._burst)
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._total_taken = 0

    @property
    def rate(self) -> float:
        return self._rate

    @rate.setter
    def rate(self, value: float):
        self._refill()
        self._rate = value

    @property
    def available(self) -> float:
        self._refill()
        return self._tokens

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self._burst, self._tokens + elapsed * self._rate)
        self._last_refill = now

    def _try_consume(self, tokens: float = 1.0) -> bool:
        self._refill()
        if self._tokens >= tokens:
            self._tokens -= tokens
            self._total_taken += tokens
            return True
        return False

    def _wait_time(self, tokens: float = 1.0) -> float:
        self._refill()
        if self._tokens >= tokens:
            return 0.0
        return (tokens - self._tokens) / max(self._rate, 0.0001)

    async def acquire(self, tokens: float = 1.0):
        # The wait is served holding the lock. Sleeping outside it woke every
        # waiter at once for one token, and a deficit of a fraction of a token
        # makes that wait microseconds long - a spin, under exactly the load the
        # limiter exists for. asyncio.Lock hands the lock over in order, so this
        # is also what makes admission first-come-first-served.
        async with self._loop_lock():
            while True:
                self._refill()

                if self._tokens >= tokens:
                    self._tokens -= tokens
                    self._total_taken += tokens
                    return

                await asyncio.sleep(pace_jitter((tokens - self._tokens) / max(self._rate, 0.0001)))

    def _loop_lock(self) -> asyncio.Lock:
        """The lock, made anew when the bucket is first used on another loop.

        A lock binds to the first loop that waits on it, and a client keeps its
        limiter across ``asyncio.run`` calls; the tokens carry over, the lock
        cannot.
        """
        loop = asyncio.get_running_loop()

        if loop is not self._lock_loop:
            self._lock_loop = loop
            self._lock = asyncio.Lock()

        return self._lock

    def congestion(self) -> float:
        if self._burst <= 0:
            return 0.0
        return 1.0 - (self.available / self._burst)


class AdaptiveBucket(TokenBucket):
    def __init__(
        self,
        rate: float,
        ceiling: float,
        burst: Optional[float] = None,
        floor: float = 1.0,
        step: float = 0.5,
        backoff: Optional[float] = None,
    ):
        super().__init__(rate, burst)
        self._ceiling = ceiling
        self._floor = floor
        self._step = step
        # wzgram's gentle convergence: start small, ramp to the ceiling, and on
        # a FLOOD_WAIT cut x0.85 at most once per second - a herd of floods then
        # converges the rate smoothly under the server's limit instead of
        # collapsing (a hard cut parks every flooded worker for the full wait)
        self._backoff = (
            backoff if backoff is not None
            else float(os.environ.get("VEKGRAM_FLOOD_BACKOFF", 0.85))
        )
        self._last_up = time.monotonic()
        self._last_down = 0.0

    def on_success(self):
        now = time.monotonic()
        if now - self._last_up >= 1.0 and now - self._last_down >= 2.0:
            self._last_up = now
            self.rate = min(self.rate + self._step, self._ceiling)

    def on_flood(self):
        now = time.monotonic()
        if now - self._last_down >= 1.0:
            self._last_down = now
            self._last_up = now
            self.rate = max(self.rate * self._backoff, self._floor)


class FloodWaitGate:
    """Share the latest server flood deadline and stagger retries after it."""

    def __init__(self, clock=None, sleep=None):
        self._until = 0.0
        self._lock = asyncio.Lock()
        self._warned = False
        self._clock = clock or time.monotonic
        self._sleep = sleep or asyncio.sleep

    async def arm(self, amount: float) -> bool:
        async with self._lock:
            now = self._clock()
            if self._until <= now:
                self._warned = False
            self._until = max(self._until, now + max(0.0, amount))
            warn = not self._warned
            self._warned = True
            return warn

    async def wait(self, amount: float) -> None:
        while True:
            async with self._lock:
                remaining = self._until - self._clock()

            if remaining > 0:
                await self._sleep(remaining)
                continue

            await self._sleep(random.uniform(0.0, min(1.0, amount * 0.2 + 0.1)))

            async with self._lock:
                if self._until <= self._clock():
                    return


class RateLimiter:
    CATEGORY_MESSAGE = "message"
    CATEGORY_MEDIA = "media"
    CATEGORY_QUERY = "query"
    CATEGORY_ADMIN = "admin"
    CATEGORY_BULK = "bulk"
    CATEGORY_ACCOUNT = "account"

    DEFAULT_LIMITS = {
        CATEGORY_MESSAGE: {"rate": 20.0, "burst": 30.0},
        CATEGORY_MEDIA: {"rate": 5.0, "burst": 10.0},
        CATEGORY_QUERY: {"rate": 30.0, "burst": 50.0},
        CATEGORY_ADMIN: {"rate": 15.0, "burst": 20.0},
        CATEGORY_BULK: {"rate": 3.0, "burst": 5.0},
        CATEGORY_ACCOUNT: {"rate": 10.0, "burst": 15.0},
    }

    def __init__(self, limits: Optional[Dict[str, Dict[str, float]]] = None):
        resolved = {k: dict(v) for k, v in self.DEFAULT_LIMITS.items()}
        if limits:
            for cat, cfg in limits.items():
                if cat in resolved:
                    resolved[cat].update(cfg)
                else:
                    resolved[cat] = cfg

        self._buckets: Dict[str, TokenBucket] = {}
        self._global = TokenBucket(
            rate=resolved.get("global", {}).get("rate", 30.0),
            burst=resolved.get("global", {}).get("burst", 40.0),
        )
        for cat, cfg in resolved.items():
            if cat == "global":
                continue
            self._buckets[cat] = TokenBucket(rate=cfg.get("rate", 30.0), burst=cfg.get("burst", cfg.get("rate", 30.0)))

        self._closed = False

    async def acquire(self, category: str, tokens: float = 1.0):
        if self._closed:
            return
        bucket = self._buckets.get(category)
        if bucket:
            await bucket.acquire(tokens)
        await self._global.acquire(tokens)

    def acquire_nowait(self, category: str, tokens: float = 1.0) -> bool:
        if self._closed:
            return True
        bucket = self._buckets.get(category)
        if bucket:
            saved = (bucket._last_refill, bucket._tokens)
            if not bucket._try_consume(tokens):
                return False
            if not self._global._try_consume(tokens):
                bucket._last_refill, bucket._tokens = saved
                bucket._total_taken -= tokens
                return False
        else:
            if not self._global._try_consume(tokens):
                return False
        return True

    def congestion(self) -> float:
        scores = [b.congestion() for b in self._buckets.values()]
        scores.append(self._global.congestion())
        return max(scores) if scores else 0.0

    @property
    def available(self) -> Dict[str, float]:
        result = {k: b.available for k, b in self._buckets.items()}
        result["global"] = self._global.available
        return result

    async def close(self):
        self._closed = True

    def reopen(self):
        self._closed = False

    @property
    def is_closed(self) -> bool:
        return self._closed

    def update_limits(self, category: str, rate: float, burst: float):
        if category == "global":
            old = self._global
            self._global = TokenBucket(rate=rate, burst=burst)
            self._global._tokens = min(old._tokens, burst)
            self._global._total_taken = old._total_taken
        else:
            old = self._buckets.get(category)
            self._buckets[category] = TokenBucket(rate=rate, burst=burst)
            if old:
                self._buckets[category]._tokens = min(old._tokens, burst)
                self._buckets[category]._total_taken = old._total_taken


def think_time() -> float:
    """A small human-like delay before a transfer starts.

    A person reads the incoming message before acting; a bot reacts in the same
    tick. One-sided (only ever adds delay), uniform in [0.2, 1.0] s.
    VEKGRAM_THINK_TIME=0 disables it.
    """
    if not env_flag("VEKGRAM_THINK_TIME", True):
        return 0.0

    return random.uniform(0.2, 1.0)


def workload_pause() -> float:
    """An occasional longer pause between files - heavy-tailed, not uniform.

    3% of transfers pause for an exponential(mean 3 s, capped 30 s) stretch, the
    way a human hesitates or switches task. VEKGRAM_WORKLOAD_JITTER=0 disables it.
    """
    if not env_flag("VEKGRAM_WORKLOAD_JITTER", True):
        return 0.0

    if random.random() < 0.03:
        return min(random.expovariate(1 / 3.0), 30.0)

    return 0.0


def pool_size_jitter(n: int) -> int:
    """Vary the per-file pool size by ±1 so connection counts drift like a human's.

    VEKGRAM_POOL_JITTER=0 keeps the exact tier value.
    """
    if not env_flag("VEKGRAM_POOL_JITTER", True):
        return n

    return max(1, n + random.randint(-1, 1))


def part_slow_s() -> float:
    """How long a single file part may take before it is re-issued on another
    session (speculative re-request). 0 disables speculation.

    VEKGRAM_PART_SLOW_S (default 10 s): a stalled tail chunk is what makes a
    99%-done file hang - official clients re-queue slow parts instead of
    blocking the file on them (teleproto requestDeadlineMs, gotd #2051).
    """
    if not env_flag("VEKGRAM_PART_SPECULATE", True):
        return 0.0

    return max(0.0, env_float("VEKGRAM_PART_SLOW_S", 10.0))


def tail_timeout_s() -> float:
    """Per-part deadline for the last chunks of a known-size file.

    VEKGRAM_TAIL_TIMEOUT (default 10 s, vs VEKGRAM_MEDIA_TIMEOUT 60 s mid-file):
    the finish must not wait a full media timeout on one straggler.
    """
    return max(1.0, env_float("VEKGRAM_TAIL_TIMEOUT", 10.0))


def stall_s() -> float:
    """Whole-transfer watchdog: fail only when *no* part completed for this long.

    A part may overrun its own deadline as long as the transfer keeps making
    progress; a dead link shows zero progress. VEKGRAM_STALL_S (default 15 s,
    0 disables) - the chigwell/telegram-mcp "time out only on stalls" rule.
    """
    return max(0.0, env_float("VEKGRAM_STALL_S", 15.0))


class AdaptiveWindow:
    """A per-DC in-flight window that grows on success and halves on floods.

    Like Telegram Desktop's download_manager_mtproto (4→16 waited parts per
    session, 1→8 sessions, grow on success / shrink on flood or slow responses,
    per gotd #1878) and TDLib's ResourceManager: a shared budget in part units
    that adapts, so a high-RTT link gets a bigger window while a flooded DC
    shrinks - no burst-then-drop.
    """

    def __init__(self, base: int, maximum: int):
        self.base = max(1, base)
        self.maximum = max(self.base, maximum)
        self._value = self.base
        self._held = 0
        self._last_grow = 0.0
        self._cond = asyncio.Condition()

    @property
    def value(self) -> int:
        return self._value

    async def acquire(self) -> None:
        async with self._cond:
            await self._cond.wait_for(lambda: self._held < self._value)
            self._held += 1

    async def release(self) -> None:
        async with self._cond:
            self._held = max(0, self._held - 1)
            self._cond.notify_all()

    async def on_success(self) -> None:
        # grow at most once per second so the window climbs gently
        now = time.monotonic()

        async with self._cond:
            if self._value < self.maximum and now - self._last_grow >= 1.0:
                self._value += 1
                self._last_grow = now
                self._cond.notify_all()

    async def on_flood(self) -> None:
        async with self._cond:
            self._value = max(self.base, self._value // 2)
            self._cond.notify_all()


class WireProfile:
    """Per-account wire-shape profile: proves the camouflage, or flags drift.

    Enabled with VEKGRAM_WIRE_PROFILE=1. Records outbound packet-size buckets,
    inter-packet gap buckets, keepalive times and per-DC file fan-out, so a
    renamer bot can diff its traffic against a human client's shape.
    """

    SIZE_BUCKETS = (64, 256, 1024, 4096, 16384, 65536, 262144, 1048576)
    GAP_BUCKETS = (0.001, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0)

    def __init__(self):
        import collections

        self.packets = collections.Counter()
        self.gaps = collections.Counter()
        self.pings = []
        self.dc_files = {}
        self.started = time.monotonic()

    @staticmethod
    def _bucket(value, bounds):
        for bound in bounds:
            if value <= bound:
                return bound

        return float("inf")

    def record_packet(self, size: int) -> None:
        self.packets[self._bucket(size, self.SIZE_BUCKETS)] += 1

    def record_gap(self, dt: float) -> None:
        self.gaps[self._bucket(dt, self.GAP_BUCKETS)] += 1

    def record_ping(self) -> None:
        self.pings.append(time.monotonic())

    def record_dc_file(self, dc_id: int, kind: str, delta: int) -> None:
        entry = self.dc_files.setdefault((dc_id, kind), {"current": 0, "peak": 0})
        entry["current"] += delta
        entry["peak"] = max(entry["peak"], entry["current"])

    def summary(self) -> dict:
        now = time.monotonic()
        pings = self.pings
        intervals = [b - a for a, b in zip(pings, pings[1:])]

        return {
            "uptime_s": round(now - self.started, 1),
            "packets_by_size": {str(k): v for k, v in sorted(self.packets.items(), key=lambda kv: (kv[0] is float("inf"), kv[0]))},
            "gaps_by_s": {str(k): v for k, v in sorted(self.gaps.items(), key=lambda kv: (kv[0] is float("inf"), kv[0]))},
            "ping_count": len(pings),
            "ping_interval_min_s": round(min(intervals), 3) if intervals else None,
            "ping_interval_max_s": round(max(intervals), 3) if intervals else None,
            "dc_file_fanout": {f"dc{dc}/{kind}": v for (dc, kind), v in sorted(self.dc_files.items())},
        }
