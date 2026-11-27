"""Scripted mock upstream for S5-GW-017 tests.

ScriptedUpstream returns a fixed sequence of outcomes (one per call)
and records every call: attempt_no, request_id and outcome. All data
is fictional; no real personal or customer information is involved.
"""
from __future__ import annotations


class ScriptedUpstream:
    def __init__(self, script, latency_ms=0.0, clock=None):
        self.script = list(script)
        self.calls = []
        self.latency_ms = float(latency_ms)
        self._clock = clock

    async def call(self, attempt_no, request_id):
        if self._clock is not None and self.latency_ms:
            self._clock.advance(self.latency_ms)
        if self.script:
            outcome = self.script.pop(0)
        else:
            outcome = {"status": 200}
        outcome = dict(outcome)
        self.calls.append({"attempt_no": attempt_no,
                           "request_id": request_id,
                           "outcome": outcome})
        return outcome

    @property
    def call_count(self):
        return len(self.calls)

    @property
    def request_ids(self):
        return [c["request_id"] for c in self.calls]
