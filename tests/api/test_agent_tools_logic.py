"""The agent tools that shape or wait on API answers, tested with the API call replaced (no server, no scheduler)."""
import asyncio

import pytest

from gcon.agent_access import tools as tools_module
from gcon.agent_access.tools import AgentTools


class _Response:
    def __init__(self, body, status=200):
        self._body, self.status_code = body, status

    def json(self):
        return self._body


class _Service:
    def __init__(self):
        self.used = []

    def note_use(self, grant, what, detail):
        self.used.append((what, detail))


def _tools(monkeypatch, responses):
    """`responses`: {path: [Response, ...]}; each call to a path takes the next one (the last repeats)."""
    t = AgentTools(_Service(), None)
    calls = []
    monkeypatch.setattr(t, "_grant", lambda: "grant-1")

    async def fake_api(grant, method, path, **kwargs):
        calls.append(path)
        queue = responses[path]
        return queue.pop(0) if len(queue) > 1 else queue[0]

    monkeypatch.setattr(t, "_api", fake_api)
    return t, calls


class TestWaitForJob:
    def test_returns_as_soon_as_the_job_is_finished(self, monkeypatch):
        monkeypatch.setattr(tools_module, "_POLL_SECONDS", 0.01)
        t, calls = _tools(monkeypatch, {"/jobs/j1": [
            _Response({"job_id": "j1", "status": "running"}),
            _Response({"job_id": "j1", "status": "completed", "receipt_id": "r1", "output": "hi",
                       "verification": {"outcome": "agreed"}}),
        ]})
        out = asyncio.run(t.wait_for_job("j1", max_seconds=10))
        assert out["done"] is True and out["receipt_id"] == "r1" and out["output"] == "hi"
        assert out["verification"] == {"outcome": "agreed"}
        assert len(calls) == 2

    def test_gives_up_at_the_limit_and_says_the_job_is_still_going(self, monkeypatch):
        monkeypatch.setattr(tools_module, "_POLL_SECONDS", 0.2)
        t, calls = _tools(monkeypatch, {"/jobs/j1": [_Response({"job_id": "j1", "status": "running"})]})
        out = asyncio.run(t.wait_for_job("j1", max_seconds=1))
        assert out["done"] is False and out["status"] == "running"
        assert 2 <= len(calls) <= 7

    def test_the_wait_is_capped_whatever_is_asked(self, monkeypatch):
        clock = {"now": 0.0}

        def monotonic():
            clock["now"] += 1.0                      # every look at the clock is one second later
            return clock["now"]

        async def no_sleep(seconds):
            clock["now"] += seconds

        monkeypatch.setattr(tools_module.time, "monotonic", monotonic)
        monkeypatch.setattr(tools_module.asyncio, "sleep", no_sleep)
        t, _ = _tools(monkeypatch, {"/jobs/j1": [_Response({"job_id": "j1", "status": "running"})]})
        out = asyncio.run(t.wait_for_job("j1", max_seconds=100000))
        assert out["done"] is False
        assert clock["now"] <= tools_module.MAX_WAIT_SECONDS + 15      # stopped near the cap, not after 100000 s

    def test_a_missing_job_is_a_tool_error(self, monkeypatch):
        from mcp.server.mcpserver.exceptions import ToolError
        t, _ = _tools(monkeypatch, {"/jobs/nope": [_Response({"detail": "x"}, 404)]})
        with pytest.raises(ToolError, match="Job not found"):
            asyncio.run(t.wait_for_job("nope"))


class TestGetReceipt:
    DETAIL = {
        "receipt_id": "r1", "job_id": "j1", "agent_id": "n1", "status": "success", "issued_at": "2026-12-07T00:00:00Z",
        "input_hash": "i", "output_hash": "o", "verified": True, "verification_message": "ok",
        "execution_proof": {"agree": True}, "replicas": [{"receipt_id": "r1"}], "policy": {"trusted": True},
        "cost_estimate": {"total": 1}, "output": "SECRET-BIG-OUTPUT",
        "proof": {"algorithm": "HMAC-SHA256", "gpu": "A100", "runtime_seconds": 3, "timestamp": "t",
                  "signature": "SIG", "code_bundle_hash": "b" * 64, "output_files": [{"path": "x", "sha256": "1" * 64}]},
        "worker_attestation": {"verified": True, "node_id": "n1", "image": "python:3.12-slim", "image_id": "sha256:" + "a" * 64},
    }

    def test_returns_the_evidence_and_not_the_rest(self, monkeypatch):
        t, _ = _tools(monkeypatch, {"/receipts/r1": [_Response(dict(self.DETAIL))]})
        out = asyncio.run(t.get_receipt("r1"))
        assert out["receipt_id"] == "r1" and out["verified"] is True and out["output_hash"] == "o"
        assert out["proof"]["code_bundle_hash"] == "b" * 64 and out["proof"]["output_files"][0]["path"] == "x"
        assert out["worker_attestation"]["image"] == "python:3.12-slim"
        assert out["execution_proof"] == {"agree": True} and out["replicas"] == [{"receipt_id": "r1"}]
        assert "SECRET-BIG-OUTPUT" not in str(out) and "SIG" not in str(out) and "cost_estimate" not in out

    def test_always_says_what_verified_does_and_does_not_mean(self, monkeypatch):
        t, _ = _tools(monkeypatch, {"/receipts/r1": [_Response(dict(self.DETAIL))]})
        note = asyncio.run(t.get_receipt("r1"))["note"]
        assert "signature is intact" in note and "does not prove" in note

    def test_a_missing_receipt_is_a_tool_error(self, monkeypatch):
        from mcp.server.mcpserver.exceptions import ToolError
        t, _ = _tools(monkeypatch, {"/receipts/zz": [_Response({"detail": "x"}, 404)]})
        with pytest.raises(ToolError, match="Receipt not found"):
            asyncio.run(t.get_receipt("zz"))


class TestGetCapacity:
    NODES = [
        {"node_id": "a", "status": "idle", "gpu_name": "A100", "gpu_memory_total": 40000, "gpu_memory_used": 0,
         "running_jobs": 0, "draining": False, "quarantined": False, "blockers": [], "address": "10.0.0.1"},
        {"node_id": "b", "status": "busy", "gpu_name": "A100", "running_jobs": 1, "draining": False, "quarantined": False},
        {"node_id": "c", "status": "idle", "gpu_name": None, "running_jobs": 0, "draining": True, "quarantined": False},
        {"node_id": "d", "status": "idle", "gpu_name": "T4", "running_jobs": 0, "draining": False, "quarantined": True},
        {"node_id": "e", "status": "idle", "gpu_name": None, "running_jobs": 0, "draining": False, "quarantined": False},
    ]

    def test_counts_only_workers_that_can_take_a_job_now(self, monkeypatch):
        t, _ = _tools(monkeypatch, {"/nodes": [_Response(self.NODES)], "/account/plan": [_Response(
            {"plan": "team", "max_concurrent_jobs": 5, "jobs_in_flight": 1, "allowed_programs": None,
             "max_runtime_seconds": 3600, "verification": True, "monthly_fee_cents": 9900})]})
        out = asyncio.run(t.get_capacity())
        assert out["summary"] == {"workers": 5, "idle_and_usable": 2, "idle_with_gpu": 1}   # a and e; only a has a GPU
        assert out["plan"]["verification"] is True and "monthly_fee_cents" not in out["plan"]
        assert "address" not in out["workers"][0]
        assert "your own organization" in out["note"]

    def test_still_answers_when_the_plan_cannot_be_read(self, monkeypatch):
        t, _ = _tools(monkeypatch, {"/nodes": [_Response([])], "/account/plan": [_Response({}, 500)]})
        out = asyncio.run(t.get_capacity())
        assert out["workers"] == [] and "plan" not in out


class TestServerInstructions:
    def test_the_safety_rules_sit_in_the_first_512_characters(self):
        from gcon.agent_access.server import INSTRUCTIONS
        head = INSTRUCTIONS[:512]
        for needle in ("secrets", "untrusted", "verify_replicas", "wait_for_job", "quick commands"):
            assert needle in head, needle
