"""Mutation self-proof for S5-GW-017: each mutation must be caught by a check.

Each mutation subclasses RetryPolicy to simulate one bug, then runs the
acceptance scenario the bug would break. A mutation is CAUGHT when the
scenario assertion fails (the check notices the wrong behaviour) and
MISSED when the buggy policy still passes the scenario.

M1: 400 classified retryable -> AC2 (400 calls exactly once) must fail.
M2: Retry-After ignored -> AC3 (wait >= 3000 ms) must fail.
M3: total-budget check disabled -> AC4 (504 when < 1 s remains) must fail.
M4: attempt_no stuck at 1 -> AC1 log (attempt_no 1, 2, 3) must fail.
M5: per-attempt cap ignored -> delay may exceed 4000 ms, must fail.
M6: 503 classified non-retryable -> AC1 (503, 503, 200 succeeds) must fail.
M7: request_id regenerated per attempt -> same-id check must fail.
M8: hard deadline removed (direct await, late 200 counts) -> M1 test
    (200 after the deadline must be 504) must fail.
M9: pre-wait budget check removed (wait even when it exceeds the
    remaining budget) -> M2 test (no wait, 504 at once) must fail.
M10: cancel awaited unbounded (task.cancel() then `await task`) ->
    M10 test (non-cooperative upstream must return 504 promptly)
    must fail: the buggy policy waits out the upstream's extra sleep.
M11: cancel grace-period wait (task.cancel() then wait 0.5 s) ->
    M13 test (non-cooperative upstream must return 504 at the 1000 ms
    deadline, elapsed < 1.3 s) must fail: the buggy policy returns at
    ~1.5 s, past the tightened bound.
Run: python3 scripts/mutation_check.py [python]
Exit 0 only if all 11 mutations are caught.
"""
from __future__ import annotations

import asyncio
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.fake_time import FakeClock, make_recording_sleep  # noqa: E402
from src.mock_upstream import ScriptedUpstream  # noqa: E402
from src.retry_policy import RetryPolicy  # noqa: E402


def run_policy(policy, upstream, request_id="req-fict-001"):
    return asyncio.run(policy.execute(upstream.call, request_id))


def scenario(policy, script, total_timeout_ms=30000, latency_ms=0.0,
             request_id="req-fict-001"):
    clock = FakeClock()
    record = []
    policy._clock = clock.now_ms
    policy._sleep = make_recording_sleep(clock, record)
    policy.total_timeout_ms = float(total_timeout_ms)
    upstream = ScriptedUpstream(script, latency_ms=latency_ms, clock=clock)
    result = run_policy(policy, upstream, request_id)
    return result, upstream, record


def base_policy(seed=42, **kw):
    return RetryPolicy(rng=random.Random(seed), **kw)


def check(name, violated):
    ok = bool(violated)
    print("%s: %s" % (name, "CAUGHT" if ok else "MISSED"))
    return ok


def m1_retry_400():
    # RetryPolicy.execute calls module-level classify(); patch it so 400
    # looks retryable, then run the AC2 scenario.
    import src.retry_policy as rp
    orig = rp.classify
    rp.classify = lambda o: (True, "bug") if o.get("status") == 400 else orig(o)
    try:
        result, upstream, _ = scenario(base_policy(),
                                       [{"status": 400}, {"status": 200}])
        return upstream.call_count != 1
    finally:
        rp.classify = orig


def m2_ignore_retry_after():
    class Buggy(RetryPolicy):
        def _delay_ms(self, retry_index, retry_after_s=None):
            return super()._delay_ms(retry_index, None)

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 429, "retry_after": 3}, {"status": 200}])
    return not record or record[0] < 3000.0


def m3_no_budget_check():
    class Buggy(RetryPolicy):
        async def execute(self, call, request_id):
            # Same as base but the remaining-time checks are skipped.
            log, waited, attempts = [], [], 0
            import src.error_table as et
            while True:
                attempts += 1
                outcome = await call(attempts, request_id)
                entry = {"request_id": request_id, "attempt_no": attempts}
                entry.update(outcome)
                log.append(entry)
                status = outcome.get("status")
                if isinstance(status, int) and 200 <= status < 300:
                    return {"ok": True, "status": status,
                            "attempts": attempts, "log": log,
                            "waited_ms": waited, "fallback": False}
                retryable, _ = et.classify(outcome)
                if not retryable or attempts > self.max_retries:
                    return {"ok": False, "status": status,
                            "attempts": attempts, "log": log,
                            "waited_ms": waited, "fallback": False}
                wait_ms = self._delay_ms(attempts, outcome.get("retry_after"))
                waited.append(wait_ms)
                await self._sleep(wait_ms / 1000.0)

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 503}, {"status": 503}, {"status": 200}],
        total_timeout_ms=2500, latency_ms=700)
    # Correct policy returns 504 with 2 calls; buggy one retries to 200.
    return not (result["status"] == 504 and upstream.call_count == 2)


def m4_attempt_no_stuck():
    class Buggy(RetryPolicy):
        async def execute(self, call, request_id):
            outcome = await call(1, request_id)
            log = [{"request_id": request_id, "attempt_no": 1, **outcome}]
            outcome = await call(1, request_id)
            log.append({"request_id": request_id, "attempt_no": 1, **outcome})
            outcome = await call(1, request_id)
            log.append({"request_id": request_id, "attempt_no": 1, **outcome})
            return {"ok": True, "status": 200, "attempts": 3,
                    "log": log, "waited_ms": [], "fallback": False}

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 503}, {"status": 503}, {"status": 200}])
    return [e["attempt_no"] for e in result["log"]] != [1, 2, 3]


def m5_cap_ignored():
    class Buggy(RetryPolicy):
        def _delay_ms(self, retry_index, retry_after_s=None):
            envelope = self.base_delay_ms * (2 ** (retry_index - 1))
            return self._rng.uniform(0, envelope)

    policy = Buggy(rng=random.Random(0))
    policy._rng = _TopRng()
    # Retry 4: correct envelope caps at 4000 ms; buggy one allows 8000 ms.
    return policy._delay_ms(5) > 4000.0


class _TopRng:
    def uniform(self, low, high):
        return high


def m6_503_not_retryable():
    import src.retry_policy as rp
    orig = rp.classify
    rp.classify = lambda o: (False, "bug") if o.get("status") == 503 else orig(o)
    try:
        result, upstream, _ = scenario(
            base_policy(),
            [{"status": 503}, {"status": 503}, {"status": 200}])
        return not (result["ok"] is True and upstream.call_count == 3)
    finally:
        rp.classify = orig


def m7_request_id_regenerated():
    class Buggy(RetryPolicy):
        async def execute(self, call, request_id):
            import itertools
            ids = itertools.count(1)
            results = []
            for attempt in (1, 2, 3):
                rid = "req-fict-%03d" % next(ids)
                outcome = await call(attempt, rid)
                results.append(rid)
                if outcome.get("status") == 200:
                    break
            return {"ok": True, "status": 200, "attempts": len(results),
                    "log": [{"request_id": r, "attempt_no": i + 1}
                            for i, r in enumerate(results)],
                    "waited_ms": [], "fallback": False,
                    "request_ids": results}

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 503}, {"status": 503}, {"status": 200}],
        request_id="req-fict-777")
    return len(set(result["request_ids"])) != 1


def m8_no_hard_deadline():
    class Buggy(RetryPolicy):
        async def _call_with_budget(self, call, attempt_no, request_id,
                                    deadline):
            # Direct await, no remaining-budget bound, no post-call
            # deadline check: a 200 that arrives after the deadline
            # is wrongly counted as success.
            return await call(attempt_no, request_id), False, False

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 200}], total_timeout_ms=2500, latency_ms=3000)
    # Correct policy returns 504 (late 200 discarded); buggy one
    # returns ok True with status 200.
    return not (result["status"] == 504 and result["ok"] is False)


def m9_wait_exceeding_budget_still_waits():
    class Buggy(RetryPolicy):
        def _wait_fits_budget(self, wait_ms, remaining_ms):
            return True

    result, upstream, record = scenario(
        Buggy(rng=random.Random(42)),
        [{"status": 429, "retry_after": 3}, {"status": 200}],
        total_timeout_ms=2500)
    # Correct policy returns 504 without waiting (record empty);
    # buggy one waits 3000 ms (recorded) before the after-wait check
    # stops it.
    return record != []


def m10_cancel_awaited_unbounded():
    """Old behaviour: task.cancel() then an unbounded `await task`.

    Against a non-cooperative upstream (swallows CancelledError, sleeps
    3 s more), the buggy policy only returns after ~4 s, so the M10
    prompt-return assertion (elapsed < 1.3 s) must fail.
    """
    import time

    class Buggy(RetryPolicy):
        async def _call_with_budget(self, call, attempt_no, request_id,
                                    deadline):
            remaining_ms = deadline - self._now_ms()
            if remaining_ms <= 0:
                return None, True, False
            task = asyncio.ensure_future(call(attempt_no, request_id))
            done, _pending = await asyncio.wait(
                {task}, timeout=remaining_ms / 1000.0)
            if task not in done:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
                return None, True, False
            return task.result(), False, False

    class NonCooperative:
        def __init__(self):
            self.call_count = 0

        async def call(self, attempt_no, request_id):
            self.call_count += 1
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                await asyncio.sleep(3.0)
                return {"status": 200}
            return {"status": 200}

    clock = FakeClock()
    record = []
    policy = Buggy(total_timeout_ms=1000, clock=clock.now_ms,
                   sleep=make_recording_sleep(clock, record),
                   rng=random.Random(42))
    upstream = NonCooperative()
    start = time.monotonic()
    result = asyncio.run(policy.execute(upstream.call, "req-fict-001"))
    elapsed = time.monotonic() - start
    # Correct policy returns 504 in < 1.3 s; buggy one takes ~4 s.
    return not (result["status"] == 504 and elapsed < 1.3)


def m11_cancel_grace_period_wait():
    """Round-2 behaviour: task.cancel() then wait a 0.5 s grace period.

    Against a non-cooperative upstream (swallows CancelledError, sleeps
    1 s more), the buggy policy returns at ~1.5 s (1 s budget + 0.5 s
    grace), so the M13 tightened assertion (elapsed < 1.3 s) must fail.
    """
    import time

    class Buggy(RetryPolicy):
        async def _call_with_budget(self, call, attempt_no, request_id,
                                    deadline):
            remaining_ms = deadline - self._now_ms()
            if remaining_ms <= 0:
                return None, True, False
            task = asyncio.ensure_future(call(attempt_no, request_id))
            done, _pending = await asyncio.wait(
                {task}, timeout=remaining_ms / 1000.0)
            if task not in done:
                task.cancel()
                done_after_cancel, _ = await asyncio.wait(
                    {task}, timeout=0.5)
                if task in done_after_cancel:
                    try:
                        task.result()
                    except (asyncio.CancelledError, Exception):
                        pass
                    return None, True, False
                self._pending_cleanup.add(task)
                task.add_done_callback(self._pending_cleanup.discard)
                return None, True, True
            return task.result(), False, False

    class NonCooperative:
        def __init__(self):
            self.call_count = 0

        async def call(self, attempt_no, request_id):
            self.call_count += 1
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                await asyncio.sleep(1.0)
                return {"status": 200}
            return {"status": 200}

    clock = FakeClock()
    record = []
    policy = Buggy(total_timeout_ms=1000, clock=clock.now_ms,
                   sleep=make_recording_sleep(clock, record),
                   rng=random.Random(42))
    upstream = NonCooperative()
    start = time.monotonic()
    result = asyncio.run(policy.execute(upstream.call, "req-fict-001"))
    elapsed = time.monotonic() - start
    # Correct policy returns 504 in < 1.3 s; grace-wait one takes ~1.5 s.
    return not (result["status"] == 504 and elapsed < 1.3)


def main():
    results = [
        check("M1 retry-400", m1_retry_400()),
        check("M2 ignore-retry-after", m2_ignore_retry_after()),
        check("M3 no-budget-check", m3_no_budget_check()),
        check("M4 attempt-no-stuck", m4_attempt_no_stuck()),
        check("M5 cap-ignored", m5_cap_ignored()),
        check("M6 503-not-retryable", m6_503_not_retryable()),
        check("M7 request-id-regenerated", m7_request_id_regenerated()),
        check("M8 no-hard-deadline", m8_no_hard_deadline()),
        check("M9 wait-exceeding-budget", m9_wait_exceeding_budget_still_waits()),
        check("M10 cancel-awaited-unbounded", m10_cancel_awaited_unbounded()),
        check("M11 cancel-grace-period-wait", m11_cancel_grace_period_wait()),
    ]
    caught = sum(results)
    print("MUTATION CHECK: %s (%d/%d caught)"
          % ("PASS" if caught == len(results) else "FAIL",
             caught, len(results)))
    return 0 if caught == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
