"""Error classification table for S5-GW-017 (upstream timeout & retry).

Single source of truth for which upstream failures may be retried.
Retryable: connect timeout, non-streaming read timeout, HTTP 429
(obey Retry-After, at most 10 s, beyond that only return fallback=True
as a signal that the caller should switch to the fallback vendor --
the fallback vendor call itself is NOT implemented in this sample),
500 / 502 / 503 / 504.
Non-retryable: 400, 401, 403, CONTENT_FILTERED, context too long.
"""
from __future__ import annotations

RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
NON_RETRYABLE_STATUSES = frozenset({400, 401, 403})
RETRYABLE_ERRORS = frozenset({"connect_timeout", "read_timeout"})
NON_RETRYABLE_ERRORS = frozenset({"CONTENT_FILTERED", "CONTEXT_TOO_LONG"})

# Retry-After above this many seconds: do not wait, switch to fallback vendor.
RETRY_AFTER_MAX_SECONDS = 10


def classify(outcome):
    """Classify one upstream outcome.

    outcome is a dict: {"status": int} or {"error": str}, optionally
    {"status": 429, "retry_after": seconds}.
    Returns (retryable: bool, reason: str).
    Unknown statuses and unknown error kinds are non-retryable
    (fail closed: never retry something the table does not allow).
    """
    if not isinstance(outcome, dict):
        return False, "malformed outcome"
    if "error" in outcome:
        err = outcome["error"]
        if err in RETRYABLE_ERRORS:
            return True, "retryable error: %s" % err
        if err in NON_RETRYABLE_ERRORS:
            return False, "non-retryable error: %s" % err
        return False, "unknown error kind: %s" % err
    status = outcome.get("status")
    if status in RETRYABLE_STATUSES:
        if status == 429:
            return True, "retryable status 429 (obey Retry-After)"
        return True, "retryable status %s" % status
    if status in NON_RETRYABLE_STATUSES:
        return False, "non-retryable status %s" % status
    if isinstance(status, int) and 200 <= status < 300:
        return False, "success status %s" % status
    return False, "unknown status %r" % (status,)


def classification_table():
    """Return the classification table as (kind, value, retryable, note) rows."""
    rows = []
    for err in sorted(RETRYABLE_ERRORS):
        rows.append(("error", err, True, "可重试：上游超时类错误"))
    for err in sorted(NON_RETRYABLE_ERRORS):
        rows.append(("error", err, False, "不可重试：内容或上下文问题"))
    for st in sorted(RETRYABLE_STATUSES):
        note = "可重试：遵守 Retry-After，最多等 10 秒，超过只返回转备用信号（备用调用未实现）" if st == 429 else "可重试：服务端错误"
        rows.append(("status", str(st), True, note))
    for st in sorted(NON_RETRYABLE_STATUSES):
        rows.append(("status", str(st), False, "不可重试：客户端错误"))
    return rows


if __name__ == "__main__":
    for kind, value, retryable, note in classification_table():
        print("%-6s %-18s retryable=%-5s %s" % (kind, value, retryable, note))
