"""RetryPolicy for S5-GW-017: retryable-error classification, exponential
backoff with full jitter, and a total time budget.

Parameters come from the feature route (defaults per the task):
max_retries 2, base interval 500 ms, exponential backoff with full
jitter, per-attempt interval cap 4 s. The total budget uses the route's
timeout_ms across all attempts: when remaining time is under 1 s, no
further retry is started and 504 UPSTREAM_TIMEOUT is returned.

Hard deadline (M1): every upstream call is bounded by the remaining
budget. _call_with_budget() waits for the call only up to the remaining
time (real time via asyncio.wait) and then checks the injected clock:
if the call consumed the whole budget, its outcome is discarded, so a
200 that arrives after the deadline is NOT counted as success; the
policy returns 504 UPSTREAM_TIMEOUT instead.

Hard deadline, uncooperative cancel (M10/M13): cancelling is not a
wait. After task.cancel(), _call_with_budget() does NOT wait at all
-- not even the 0.5 s grace period the M10 rework used. A grace wait
sits on the request/response critical path: with a 1 s total budget
the gateway could return at 1.5 s, contradicting the promise that the
total budget bounds every attempt. So the task is parked in
_pending_cleanup at once (held so it is not garbage-collected, with a
done-callback that consumes the task's exception/result and drops the
reference when it finally finishes) and 504 UPSTREAM_TIMEOUT is
returned immediately at the deadline. The result carries
"cleanup_pending": True in that case, so the caller can see a
background task is still being cleaned up.

Pre-wait budget check (M2): before waiting, the policy checks whether
the planned wait exceeds the remaining budget. If it does, it does not
wait at all and returns 504 UPSTREAM_TIMEOUT directly.

Fallback signal (M3): when a 429 Retry-After exceeds 10 s, execute()
returns fallback=True. That is ONLY a signal meaning "the caller should
switch to the fallback vendor"; the fallback vendor call itself is NOT
implemented in this sample and is out of scope for this order. Ordinary
backoff is capped at 4 s per wait; a 429 Retry-After is the exception
and may extend a single wait up to 10 s.

Every attempt reuses the same request_id and writes a call log with an
incrementing attempt_no. Waits use asyncio.sleep (injectable for tests)
and never block the event loop. Time logic goes through an injectable
clock, so tests never really wait.
"""
from __future__ import annotations

import asyncio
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
        # M10/M13: tasks cancelled at the deadline that did not stop.
        # Held here so they are not garbage-collected mid-flight; each
        # is dropped by _drop_pending_cleanup when it finishes.
        self._pending_cleanup: set = set()

    def _drop_pending_cleanup(self, task):
        """Done-callback for a parked cancelled task (M13).

        Consumes the task's result/exception (so a CancelledError or
        any other exception is never left unretrieved) and removes the
        task reference from _pending_cleanup.
        """
        try:
            task.result()
        except (asyncio.CancelledError, Exception):
            pass
        self._pending_cleanup.discard(task)

    def _now_ms(self):
        return float(self._clock())

    def _delay_ms(self, retry_index, retry_after_s=None):
        """Wait before retry number retry_index (1-based).

        Exponential envelope: min(cap, base * 2 ** (retry_index - 1)),
        full jitter: uniform(0, envelope). Ordinary backoff is capped
        at max_delay_ms (4 s). A 429 Retry-After is the exception to
        that cap: the wait rises to at least the advertised seconds,
        up to RETRY_AFTER_MAX_SECONDS (10 s). Above 10 s execute()
        returns fallback=True instead of waiting at all.
        """
        envelope = min(self.max_delay_ms,
                       self.base_delay_ms * (2 ** (retry_index - 1)))
        wait = self._rng.uniform(0, envelope)
        if retry_after_s is not None:
            wait = max(wait, float(retry_after_s) * 1000.0)
            wait = min(wait, RETRY_AFTER_MAX_SECONDS * 1000.0)
        return wait

    def _wait_fits_budget(self, wait_ms, remaining_ms):
        """True when a planned wait fits inside the remaining budget."""
        return float(wait_ms) <= float(remaining_ms)

    async def _call_with_budget(self, call, attempt_no, request_id, deadline):
        """Call the upstream bounded by the remaining budget.

        Returns (outcome, timed_out, cleanup_pending). timed_out is True
        when the call ran past the deadline: either the real wait
        (asyncio.wait) fired, or the injected clock shows the call
        consumed the whole budget (a slow upstream advances fake time
        past the deadline and then returns 200 -- that 200 must not
        count as success). cleanup_pending is True only when the task
        was cancelled at the deadline (M13): it is parked in
        _pending_cleanup and the 504 is returned at once instead of
        waiting for the uncooperative task -- no grace period is spent
        on the response path, so a 1000 ms budget returns at ~1000 ms.

        The call adapter must return outcome dicts; a library timeout
        raised by the call itself is converted to a retryable
        {"error": "read_timeout"} outcome, not mistaken for the
        deadline firing (asyncio.wait tells the two cases apart).
        """
        remaining_ms = deadline - self._now_ms()
        if remaining_ms <= 0:
            return None, True, False
        task = asyncio.ensure_future(call(attempt_no, request_id))
        done, _pending = await asyncio.wait(
            {task}, timeout=remaining_ms / 1000.0)
        if task not in done:
            # M13: cancel and return at once -- no grace-period wait.
            # The 0.5 s grace the M10 rework waited sits on the
            # request/response critical path: with a 1000 ms total
            # budget the gateway could return at 1.5 s, contradicting
            # the hard-deadline promise. Cancel cleanup is async: park
            # the task in _pending_cleanup (held so it is not
            # garbage-collected) with a done-callback that consumes
            # its exception/result and drops the reference, and return
            # 504 UPSTREAM_TIMEOUT immediately.
            task.cancel()
            self._pending_cleanup.add(task)
            task.add_done_callback(self._drop_pending_cleanup)
            return None, True, True
        try:
            outcome = task.result()
        except (asyncio.TimeoutError, TimeoutError):
            return {"error": "read_timeout"}, False, False
        if self._now_ms() >= deadline:
            return None, True, False
        return outcome, False, False

    async def execute(self, call, request_id):
        """Run call(attempt_no, request_id) with retries.

        call is an async callable returning an outcome dict:
        {"status": int} (optionally {"retry_after": seconds} for 429)
        or {"error": str}. Returns a result dict with keys:
        ok, status, body (on timeout), attempts, log, waited_ms,
        fallback (True means "the caller should switch to the fallback
        vendor" -- a signal only; the fallback vendor call itself is
        NOT implemented in this sample).
        """
        deadline = self._now_ms() + self.total_timeout_ms
        log = []
        waited = []
        attempts = 0
        while True:
            remaining = deadline - self._now_ms()
            if remaining <= 0:
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "deadline already passed before attempt %d"
                                  % (attempts + 1)}
            attempts += 1
            outcome, timed_out, cleanup_pending = await self._call_with_budget(
                call, attempts, request_id, deadline)
            if timed_out:
                entry = {"request_id": request_id, "attempt_no": attempts,
                         "error": "upstream_timeout"}
                log.append(entry)
                reason = ("upstream call exceeded remaining %.0fms "
                          "budget, late outcome discarded" % remaining)
                if cleanup_pending:
                    reason += ("; cancelled task still running, "
                               "parked for background cleanup")
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "cleanup_pending": cleanup_pending,
                        "reason": reason}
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
                        "reason": "Retry-After %.1fs exceeds 10s, caller "
                                  "should switch to fallback vendor "
                                  "(signal only, fallback call not "
                                  "implemented in this sample)"
                                  % float(retry_after)}
            remaining = deadline - self._now_ms()
            if remaining < MIN_REMAINING_MS:
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "remaining %.0fms < 1000ms, stop retrying" % remaining}
            wait_ms = self._delay_ms(attempts, retry_after)
            if not self._wait_fits_budget(wait_ms, remaining):
                return {"ok": False, "status": UPSTREAM_TIMEOUT_STATUS,
                        "body": UPSTREAM_TIMEOUT_BODY,
                        "attempts": attempts, "log": log,
                        "waited_ms": waited, "fallback": False,
                        "reason": "wait %.0fms exceeds remaining %.0fms, "
                                  "skip wait and stop retrying"
                                  % (wait_ms, remaining)}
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
