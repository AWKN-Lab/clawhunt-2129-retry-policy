"""RetryPolicy for S5-GW-017: retryable-error classification, exponential
backoff with full jitter, and a total time budget.

Parameters come from the feature route (defaults per the task):
max_retries 2, base interval 500 ms, exponential backoff with full
jitter, per-attempt interval cap 4 s. The total budget uses the route's
timeout_ms across all attempts: when remaining time is under 1 s, no
further retry is started and 504 UPSTREAM_TIMEOUT is returned.

Every attempt reuses the same request_id and writes a call log with an
incrementing attempt_no. Waits use asyncio.sleep (injectable for tests)
and never block the event loop. Time logic goes through an injectable
clock, so tests never really wait.
"""
from __future__ import annotations

import random

from src.error_table import RETRY_AFTER_MAX_SECONDS, classify
from src.fake_time import real_clock_ms, real_sleep

MIN_REMAINING_MS = 1000
UPSTREAM_TIMEOUT_STATUS = 504
UPSTREAM_TIMEOUT_BODY = "UPSTREAM_TIMEOUT"


class RetryPolicy:
    def __init__(self, max_retries=2, base_delay_ms=500, max_delay_ms=4000,
                 total_timeout_ms=30000, clock=None, sleep=None, rng=None):
        self.max_retries = int(max_retries)
        self.base_delay_ms = float(base_delay_ms)
        self.max_delay_ms = float(max_delay_ms)
        self.total_timeout_ms = float(total_timeout_ms)
        self._clock = clock if clock is not None else real_clock_ms
        self._sleep = sleep if sleep is not None else real_sleep
        self._rng = rng if rng is not None else random.Random()

    def _now_ms(self):
        return float(self._clock())

    def _delay_ms(self, retry_index, retry_after_s=None):
        """Wait before retry number retry_index (1-based).

        Exponential envelope: min(cap, base * 2 ** (retry_index - 1)),
        full jitter: uniform(0, envelope). A 429 Retry-After raises the
        wait to at least the advertised seconds.
        """
        envelope = min(self.max_delay_ms,
                       self.base_delay_ms * (2 ** (retry_index - 1)))
        wait = self._rng.uniform(0, envelope)
        if retry_after_s is not None:
            wait = max(wait, float(retry_after_s) * 1000.0)
        return wait

    async def execute(self, call, request_id):
        """Run call(attempt_no, request_id) with retries.

        call is an async callable returning an outcome dict:
        {"status": int} (optionally {"retry_after": seconds} for 429)
        or {"error": str}. Returns a result dict with keys:
        ok, status, body (on timeout), attempts, log, waited_ms,
        fallback (True when Retry-After exceeded 10 s and the caller
        should switch to the fallback vendor).
        """
        deadline = self._now_ms() + self.total_timeout_ms
        log = []
        waited = []
        attempts = 0
        while True:
            attempts += 1
            outcome = await call(attempts, request_id)
            entry = {"request_id": request_id, "attempt_no": attempts}
            entry.update(outcome)
            log.append(entry)
            status = outcome.get("status")
            if isinstance(status, int) and 200 <= status < 300:
                return {"ok": True, "status": status, "attempts": attempts,
                        "log": log, "waited_ms": waited, "fallback": False}
            retryable, _reason = classify(outcome)
            if not retryable:
                return {"ok": False, "status": status,
                        "error": outcome.get("error"),
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False}
            if attempts > self.max_retries:
                return {"ok": False, "status": status,
                        "error": outcome.get("error"),
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "max_retries exhausted"}
            retry_after = outcome.get("retry_after")
            if status == 429 and retry_after is not None \
                    and float(retry_after) > RETRY_AFTER_MAX_SECONDS:
                return {"ok": False, "status": status,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": True,
                        "reason": "Retry-After %.1fs exceeds 10s, switch to fallback vendor"
                                  % float(retry_after)}
            remaining = deadline - self._now_ms()
            if remaining < MIN_REMAINING_MS:
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "remaining %.0fms < 1000ms, stop retrying" % remaining}
            wait_ms = self._delay_ms(attempts, retry_after)
            waited.append(wait_ms)
            await self._sleep(wait_ms / 1000.0)
            remaining = deadline - self._now_ms()
            if remaining < MIN_REMAINING_MS:
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "remaining %.0fms < 1000ms after wait, stop retrying"
                                  % remaining}
