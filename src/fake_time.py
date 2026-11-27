"""Injectable clock and sleep for S5-GW-017 tests.

Production code uses the real monotonic clock and asyncio.sleep.
Tests inject FakeClock + a recording sleep so no test really waits:
every wait is recorded (milliseconds) and the fake clock advances.
"""
from __future__ import annotations

import asyncio
import time


def real_clock_ms():
    return time.monotonic() * 1000.0


class FakeClock:
    """Deterministic clock: now_ms() + advance(ms). Starts at 0."""

    def __init__(self, start_ms=0.0):
        self._now = float(start_ms)

    def now_ms(self):
        return self._now

    def advance(self, ms):
        self._now += float(ms)


def make_recording_sleep(clock, record):
    """Return an async sleep(seconds) that advances the fake clock.

    record: list that receives each waited duration in milliseconds.
    """

    async def _sleep(seconds):
        ms = float(seconds) * 1000.0
        record.append(ms)
        clock.advance(ms)

    return _sleep


async def real_sleep(seconds):
    await asyncio.sleep(seconds)
