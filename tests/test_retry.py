"""Tests for S5-GW-017 RetryPolicy.

All four platform acceptance criteria are covered first (test_ac1 ..
test_ac4), then classification, backoff bounds, total budget,
request_id reuse and logging. Time is a FakeClock plus a recording
sleep: no test really waits.
"""
import asyncio
import random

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
