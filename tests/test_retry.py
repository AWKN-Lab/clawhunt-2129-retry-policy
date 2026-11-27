"""Tests for S5-GW-017 RetryPolicy.

All four platform acceptance criteria are covered first (test_ac1 ..
test_ac4), then classification, backoff bounds, total budget,
request_id reuse and logging. Time is a FakeClock plus a recording
sleep: no test really waits.
"""
import asyncio
import random
import time

import pytest

from src.error_table import classify
from src.fake_time import FakeClock, make_recording_sleep
from src.mock_upstream import ScriptedUpstream
from src.retry_policy import RetryPolicy


def make_policy(script, total_timeout_ms=30000, seed=42, latency_ms=0.0, **kw):
    clock = FakeClock()
    record = []
    upstream = ScriptedUpstream(script, latency_ms=latency_ms, clock=clock)
    policy = RetryPolicy(total_timeout_ms=total_timeout_ms,
                         clock=clock.now_ms,
                         sleep=make_recording_sleep(clock, record),
                         rng=random.Random(seed), **kw)
    return policy, upstream, clock, record


def run(policy, upstream, request_id="req-fict-001"):
    return asyncio.run(policy.execute(upstream.call, request_id))


# ---- Platform acceptance criteria ----

def test_ac1_503_503_200_succeeds_with_attempt_no_1_2_3():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 503}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert result["status"] == 200
    assert result["attempts"] == 3
    assert upstream.call_count == 3
    assert [e["attempt_no"] for e in result["log"]] == [1, 2, 3]
    assert [c["attempt_no"] for c in upstream.calls] == [1, 2, 3]


def test_ac2_400_calls_once():
    policy, upstream, clock, record = make_policy([{"status": 400}])
    result = run(policy, upstream)
    assert result["ok"] is False
    assert upstream.call_count == 1
    assert result["attempts"] == 1
    assert record == []


def test_ac3_429_retry_after_3s_waits_at_least_3s():
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 3}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert len(record) == 1
    assert record[0] >= 3000.0
    assert upstream.call_count == 2


def test_ac4_remaining_under_1s_returns_504_upstream_timeout():
    # Budget 2500 ms, each upstream call costs 700 ms of fake time.
    # Attempt 1 ends at t=700 (remaining 1800 ms), wait ~320 ms ends at
    # t=1020 (remaining 1480 ms), attempt 2 ends at t=1720, remaining
    # 780 ms < 1000 ms, so the policy stops with 504 and never calls
    # a third time.
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 503}, {"status": 200}],
        total_timeout_ms=2500, latency_ms=700)
    result = run(policy, upstream)
    assert result["ok"] is False
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert upstream.call_count == 2
    assert result["attempts"] == 2


def test_ac4_remaining_under_1s_before_first_retry():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 200}], total_timeout_ms=900)
    result = run(policy, upstream)
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert upstream.call_count == 1


# ---- Classification ----

@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_server_errors_are_retryable(status):
    policy, upstream, clock, record = make_policy(
        [{"status": status}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert upstream.call_count == 2


@pytest.mark.parametrize("status", [400, 401, 403])
def test_client_errors_are_not_retried(status):
    policy, upstream, clock, record = make_policy([{"status": status}])
    result = run(policy, upstream)
    assert result["ok"] is False
    assert upstream.call_count == 1
    assert record == []


@pytest.mark.parametrize("error", ["connect_timeout", "read_timeout"])
def test_timeout_errors_are_retryable(error):
    policy, upstream, clock, record = make_policy(
        [{"error": error}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert upstream.call_count == 2


@pytest.mark.parametrize("error", ["CONTENT_FILTERED", "CONTEXT_TOO_LONG"])
def test_content_errors_are_not_retried(error):
    policy, upstream, clock, record = make_policy([{"error": error}])
    result = run(policy, upstream)
    assert result["ok"] is False
    assert upstream.call_count == 1


def test_unknown_status_is_not_retried():
    assert classify({"status": 418})[0] is False
    assert classify({"status": 999})[0] is False
    assert classify({"error": "SOME_NEW_ERROR"})[0] is False


def test_classify_success_is_not_retryable():
    assert classify({"status": 200})[0] is False
    assert classify({"status": 201})[0] is False


# ---- Backoff ----

def test_backoff_never_exceeds_4s_cap():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}] * 3 + [{"status": 200}],
        max_retries=3, seed=7)
    result = run(policy, upstream)
    assert result["ok"] is True
    assert record, "expected waits to be recorded"
    assert all(0 <= w <= 4000.0 for w in record)


def test_backoff_envelope_grows_then_caps():
    policy = RetryPolicy(rng=random.Random(0))
    # With rng fixed at the top of the range, delay equals the envelope.
    policy._rng = _TopRng()
    assert policy._delay_ms(1) == pytest.approx(500.0)
    assert policy._delay_ms(2) == pytest.approx(1000.0)
    assert policy._delay_ms(3) == pytest.approx(2000.0)
    assert policy._delay_ms(4) == pytest.approx(4000.0)
    assert policy._delay_ms(5) == pytest.approx(4000.0)
    assert policy._delay_ms(6) == pytest.approx(4000.0)


class _TopRng:
    def uniform(self, low, high):
        return high


def test_max_retries_default_2_allows_three_attempts():
    policy, upstream, clock, record = make_policy([{"status": 503}] * 10)
    result = run(policy, upstream)
    assert result["ok"] is False
    assert upstream.call_count == 3
    assert result["attempts"] == 3


def test_max_retries_zero_calls_once():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 200}], max_retries=0)
    result = run(policy, upstream)
    assert upstream.call_count == 1


def test_retry_after_above_10s_switches_to_fallback():
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 15}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is False
    assert result["fallback"] is True
    assert upstream.call_count == 1
    assert record == []


def test_retry_after_exactly_10s_still_retries():
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 10}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert record[0] >= 10000.0
    assert upstream.call_count == 2


def test_429_without_retry_after_uses_backoff():
    policy, upstream, clock, record = make_policy(
        [{"status": 429}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is True
    assert len(record) == 1
    assert 0 <= record[0] <= 500.0


# ---- Identity and logging ----

def test_request_id_reused_across_attempts():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 503}, {"status": 200}])
    result = run(policy, upstream, request_id="req-fict-777")
    assert upstream.request_ids == ["req-fict-777"] * 3
    assert all(e["request_id"] == "req-fict-777" for e in result["log"])


def test_attempt_log_records_each_outcome():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 200}])
    result = run(policy, upstream)
    assert result["log"][0]["status"] == 503
    assert result["log"][0]["attempt_no"] == 1
    assert result["log"][1]["status"] == 200
    assert result["log"][1]["attempt_no"] == 2


def test_waited_ms_reported_in_result():
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 200}])
    result = run(policy, upstream)
    assert result["waited_ms"] == record
    assert len(result["waited_ms"]) == 1


def test_total_budget_checked_after_wait():
    # Budget 1100 ms: the pre-wait check passes (1100 >= 1000), the
    # first wait (~320 ms, seed 42) leaves ~780 ms, so the after-wait
    # check must stop the run with 504 and no second call.
    policy, upstream, clock, record = make_policy(
        [{"status": 503}, {"status": 200}],
        total_timeout_ms=1100)
    result = run(policy, upstream)
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert upstream.call_count == 1


def test_defaults_match_task_spec():
    policy = RetryPolicy()
    assert policy.max_retries == 2
    assert policy.base_delay_ms == 500
    assert policy.max_delay_ms == 4000


# ---- Rework for the 25th-batch verdict (M1-M3) ----

def test_m1_late_200_after_deadline_is_not_success():
    # Fake clock: the single upstream call consumes 3000 ms of fake
    # time against a 2500 ms budget, then returns 200. The 200 arrives
    # after the deadline, so it must not count as success.
    policy, upstream, clock, record = make_policy(
        [{"status": 200}], total_timeout_ms=2500, latency_ms=3000)
    result = run(policy, upstream)
    assert result["ok"] is False
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert result["attempts"] == 1
    assert upstream.call_count == 1
    assert result["log"][0].get("status") != 200
    assert result["log"][0]["error"] == "upstream_timeout"


class _SlowUpstream:
    """Upstream that really sleeps, then returns 200."""

    def __init__(self, sleep_s=5.0):
        self.sleep_s = sleep_s
        self.call_count = 0

    async def call(self, attempt_no, request_id):
        self.call_count += 1
        await asyncio.sleep(self.sleep_s)
        return {"status": 200}


def test_m1_slow_upstream_real_time_is_cut_off_at_deadline():
    # Real time: the upstream needs 5 s but only 1000 ms remain, so
    # execute() must stop at the deadline and return 504 instead of
    # waiting for the late 200.
    clock = FakeClock()
    record = []
    policy = RetryPolicy(total_timeout_ms=1000, clock=clock.now_ms,
                         sleep=make_recording_sleep(clock, record),
                         rng=random.Random(42))
    upstream = _SlowUpstream(sleep_s=5.0)
    result = asyncio.run(policy.execute(upstream.call, "req-fict-001"))
    assert result["ok"] is False
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert upstream.call_count == 1


class _SlowSecondUpstream:
    """First call returns 503 at once; the second call sleeps, then 200."""

    def __init__(self, sleep_s=5.0):
        self.sleep_s = sleep_s
        self.call_count = 0

    async def call(self, attempt_no, request_id):
        self.call_count += 1
        if attempt_no == 1:
            return {"status": 503}
        await asyncio.sleep(self.sleep_s)
        return {"status": 200}


def test_m1_slow_second_attempt_is_cut_off():
    # The hard deadline applies to every attempt, not just the first:
    # attempt 1 fails fast with 503, the backoff wait fits, but
    # attempt 2 is slow (5 s real) against ~2180 ms remaining, so it
    # must be cut off with 504 and the late 200 discarded.
    clock = FakeClock()
    record = []
    policy = RetryPolicy(total_timeout_ms=2500, clock=clock.now_ms,
                         sleep=make_recording_sleep(clock, record),
                         rng=random.Random(42))
    upstream = _SlowSecondUpstream(sleep_s=5.0)
    result = asyncio.run(policy.execute(upstream.call, "req-fict-001"))
    assert result["ok"] is False
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert result["attempts"] == 2
    assert upstream.call_count == 2
    assert len(record) == 1


def test_m2_wait_exceeding_remaining_budget_is_skipped():
    # 429 Retry-After 3 s needs a 3000 ms wait, but only 2500 ms
    # remain: the policy must NOT wait and must return 504 at once.
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 3}, {"status": 200}],
        total_timeout_ms=2500)
    result = run(policy, upstream)
    assert result["ok"] is False
    assert result["status"] == 504
    assert result["body"] == "UPSTREAM_TIMEOUT"
    assert result["attempts"] == 1
    assert upstream.call_count == 1
    assert record == []
    assert result["waited_ms"] == []


def test_m2_wait_within_budget_still_waits_and_retries():
    # Control: the same 3000 ms wait fits in a 10000 ms budget, so
    # the policy waits and retries normally.
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 3}, {"status": 200}],
        total_timeout_ms=10000)
    result = run(policy, upstream)
    assert result["ok"] is True
    assert result["status"] == 200
    assert len(record) == 1
    assert record[0] >= 3000.0
    assert upstream.call_count == 2


def test_m3_retry_after_exception_up_to_10s_above_4s_cap():
    # Ordinary backoff caps at 4 s; Retry-After is the exception and
    # may extend one wait up to 10 s (never above).
    policy = RetryPolicy(rng=random.Random(0))
    policy._rng = _TopRng()
    assert policy._delay_ms(1) == pytest.approx(500.0)
    assert policy._delay_ms(1, retry_after_s=3) == pytest.approx(3000.0)
    assert policy._delay_ms(1, retry_after_s=10) == pytest.approx(10000.0)
    assert policy._delay_ms(1, retry_after_s=15) == pytest.approx(10000.0)


def test_m3_fallback_is_signal_only_no_fallback_call_made():
    # Retry-After 15 s returns fallback=True: a signal that the caller
    # should switch vendors. The sample itself makes no fallback call.
    policy, upstream, clock, record = make_policy(
        [{"status": 429, "retry_after": 15}, {"status": 200}])
    result = run(policy, upstream)
    assert result["ok"] is False
    assert result["fallback"] is True
    assert upstream.call_count == 1
    assert record == []
    assert "fallback_call" not in result
    assert "signal only" in result["reason"]


# ---- Rework for the 25th-batch second-round verdict (M10) ----

class _NonCooperativeUpstream:
    """Upstream that swallows CancelledError and keeps sleeping.

    On cancel it sleeps another 3 s and then returns 200: the old code
    (`task.cancel()` followed by an unbounded `await task`) would wait
    the full 3 s, so the gateway would miss its hard deadline.
    """

    def __init__(self, sleep_s=5.0, after_cancel_s=3.0):
        self.sleep_s = sleep_s
        self.after_cancel_s = after_cancel_s
        self.call_count = 0

    async def call(self, attempt_no, request_id):
        self.call_count += 1
        try:
            await asyncio.sleep(self.sleep_s)
        except asyncio.CancelledError:
            await asyncio.sleep(self.after_cancel_s)
            return {"status": 200}
        return {"status": 200}


def test_m10_noncooperative_cancel_returns_promptly():
    # Total budget 1000 ms; the upstream needs 5 s and, when cancelled,
    # swallows the cancellation and sleeps 3 s more. execute() must
    # return 504 at the deadline (M13: no grace-period wait on the
    # response path -- the old 0.5 s grace would return at ~1.5 s).
    # The bound 1.3 s is the 1000 ms budget plus a 300 ms scheduling
    # tolerance: tight enough that the old grace code (~1.5 s) and the
    # old unbounded await (~4 s) both fail it, loose enough for real
    # event-loop scheduling jitter. It proves the hard deadline holds.
    async def _run():
        clock = FakeClock()
        record = []
        policy = RetryPolicy(total_timeout_ms=1000, clock=clock.now_ms,
                             sleep=make_recording_sleep(clock, record),
                             rng=random.Random(42))
        upstream = _NonCooperativeUpstream(sleep_s=5.0, after_cancel_s=3.0)
        start = time.monotonic()
        result = await policy.execute(upstream.call, "req-fict-001")
        elapsed = time.monotonic() - start
        assert elapsed < 1.3, "gateway missed the 1000 ms hard deadline (elapsed %.3fs)" % elapsed
        assert result["ok"] is False
        assert result["status"] == 504
        assert result["body"] == "UPSTREAM_TIMEOUT"
        assert result["cleanup_pending"] is True
        assert upstream.call_count == 1
        assert len(policy._pending_cleanup) == 1
        # The parked task finishes in its own time (3 s after the
        # cancel); the done-callback then consumes its result and
        # drops it from the set.
        await asyncio.sleep(3.5)
        assert len(policy._pending_cleanup) == 0
        return result

    asyncio.run(_run())


# ---- Rework for the 25th-batch third-round verdict (M13) ----

def test_m13_cancel_cleanup_is_async_no_grace_wait():
    # Second, independent proof of the M13 fix, with a shorter
    # after-cancel sleep so the parked task clears faster: the
    # upstream needs 5 s and, when cancelled, swallows the
    # cancellation and sleeps 1 s more. A grace-period implementation
    # would return at ~1.5 s (1 s budget + 0.5 s grace); the fixed
    # policy returns at the 1000 ms deadline. Same 300 ms scheduling
    # tolerance as the tightened M10 test above.
    async def _run():
        clock = FakeClock()
        record = []
        policy = RetryPolicy(total_timeout_ms=1000, clock=clock.now_ms,
                             sleep=make_recording_sleep(clock, record),
                             rng=random.Random(42))
        upstream = _NonCooperativeUpstream(sleep_s=5.0, after_cancel_s=1.0)
        start = time.monotonic()
        result = await policy.execute(upstream.call, "req-fict-001")
        elapsed = time.monotonic() - start
        assert elapsed < 1.3, "grace wait leaked onto the response path (elapsed %.3fs)" % elapsed
        assert result["ok"] is False
        assert result["status"] == 504
        assert result["body"] == "UPSTREAM_TIMEOUT"
        assert result["cleanup_pending"] is True
        assert upstream.call_count == 1
        assert len(policy._pending_cleanup) == 1
        # The parked task finishes 1 s after the cancel; the
        # done-callback consumes its result and drops the reference.
        await asyncio.sleep(1.5)
        assert len(policy._pending_cleanup) == 0
        return result

    asyncio.run(_run())
