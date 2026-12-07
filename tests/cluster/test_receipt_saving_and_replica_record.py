"""
Two small guarantees about evidence and verification that did not exist as tests:

1. A receipt that cannot be saved to the database is retried, and if it still cannot be saved the failure is an
   event (receipt_persist_failed) instead of a line in a log. A receipt that cannot be created is an event too
   (receipt_generation_failed). Neither changes the job's outcome.
2. A replicated job's verification record says how many replicas were asked for, and whether fewer than that
   completed ("agreed" by 2 of 3 is weaker than 3 of 3).
"""
import time

import pytest

from gcon.cluster.coordinator import GCONCoordinator
from gcon.execution.agent import GCONAgent
from gcon.persistence.control_plane import ControlPlane


def _wait_for(predicate, timeout=20.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


@pytest.fixture
def cp(tmp_path):
    plane = ControlPlane(path=str(tmp_path / "cp.db"))
    yield plane
    plane.close()


@pytest.fixture
def coordinator(cp):
    coord = GCONCoordinator(control_plane=cp)
    coord.register_agent(GCONAgent("n1"))
    yield coord
    coord.shutdown()


def _events(coord, event_type):
    return [e for e in coord.telemetry.recent(limit=1000) if e.get("event_type") == event_type]


def _complete(coord, job_id, command="echo hi", **kwargs):
    coord.submit_job(job_id, command, **kwargs)
    assert _wait_for(lambda: coord.jobs[job_id]["status"] in ("completed", "failed"))


class TestSavingAReceipt:
    def test_a_save_that_fails_briefly_is_retried_and_succeeds(self, coordinator, cp, monkeypatch):
        real, calls = cp.receipts.upload, {"n": 0}

        def flaky(**kwargs):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("database is locked")
            return real(**kwargs)

        monkeypatch.setattr(cp.receipts, "upload", flaky)
        _complete(coordinator, "R1")
        assert coordinator.jobs["R1"]["status"] == "completed"
        assert calls["n"] == 3
        assert cp.receipts.list_for_job("R1")
        assert _events(coordinator, "receipt_persist_failed") == []

    def test_a_save_that_never_works_is_an_event_and_the_job_still_completes(self, coordinator, cp, monkeypatch):
        def broken(**kwargs):
            raise RuntimeError("disk full")

        monkeypatch.setattr(cp.receipts, "upload", broken)
        _complete(coordinator, "R2")
        assert coordinator.jobs["R2"]["status"] == "completed"
        assert "R2" in coordinator.receipts                      # still held in memory
        events = _events(coordinator, "receipt_persist_failed")
        assert [e["job_id"] for e in events] == ["R2"]
        assert "disk full" in events[0]["payload"]["error"]

    def test_a_receipt_that_cannot_be_created_is_an_event_and_the_job_still_completes(self, coordinator, monkeypatch):
        def broken(*a, **k):
            raise RuntimeError("signing key unavailable")

        monkeypatch.setattr(coordinator.verifier, "create_receipt", broken)
        _complete(coordinator, "R3")
        assert coordinator.jobs["R3"]["status"] == "completed"
        assert "R3" not in coordinator.receipts
        events = _events(coordinator, "receipt_generation_failed")
        assert [e["job_id"] for e in events] == ["R3"]
        assert "signing key unavailable" in events[0]["payload"]["error"]


class TestReplicaRecord:
    def test_a_complete_replicated_job_records_what_was_asked(self, coordinator):
        coordinator.register_agent(GCONAgent("n2"))
        _complete(coordinator, "V1", verify={"replicas": 2})
        v = coordinator._job_verification(coordinator.jobs["V1"])
        assert v["outcome"] == "agreed"
        assert v["requested"] == 2 and v["replicas"] == 2 and v["incomplete"] is False

    def test_fewer_replicas_than_asked_is_recorded_as_incomplete(self, coordinator):
        coordinator.register_agent(GCONAgent("n2"))
        failing = GCONAgent("n3")
        failing.execute_job = lambda *a, **k: {
            "job_id": "V2", "status": "error", "error": "worker failed", "stdout": "",
            "runtime_seconds": 0.0, "timestamp": "2026-01-01T00:00:00+00:00",
        }
        coordinator.register_agent(failing)
        _complete(coordinator, "V2", verify={"replicas": 3})
        v = coordinator._job_verification(coordinator.jobs["V2"])
        assert v["requested"] == 3 and v["replicas"] == 2
        assert v["incomplete"] is True
        assert v["outcome"] == "agreed"          # the two that finished do agree; the record says it is not 3 of 3
