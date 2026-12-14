"""
The Assure counts (how many receipts met the policy, how many did not) are stored, one row per receipt, so a restart of
the coordinator no longer resets them to zero.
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


def _coordinator(cp):
    coord = GCONCoordinator(control_plane=cp)
    coord.register_agent(GCONAgent("n1"))
    return coord


def _run(coord, job_id):
    coord.submit_job(job_id, f"echo {job_id}")
    assert _wait_for(lambda: coord.jobs[job_id]["status"] == "completed")


def _violate(coord, job_ids):
    real = coord.policy_engine.evaluate

    def evaluate(receipt):
        if receipt["job_id"] in job_ids:
            return {"trusted": False, "checks": [{"name": "runtime", "passed": False, "message": "ran too long"}]}
        return real(receipt)

    coord.policy_engine.evaluate = evaluate


class TestPolicyResultsAreStored:
    def test_the_counts_survive_a_restart(self, cp):
        first = _coordinator(cp)
        _violate(first, {"P2"})
        _run(first, "P1")
        _run(first, "P2")
        assert first.get_policy_evaluation_counts() == {"compliant": 1, "exceptions": 1, "evaluated": 2}
        first.shutdown()

        second = _coordinator(cp)                       # a restart: new process state, same database
        try:
            assert second.get_policy_evaluation_counts() == {"compliant": 1, "exceptions": 1, "evaluated": 2}
            _run(second, "P3")
            assert second.get_policy_evaluation_counts() == {"compliant": 2, "exceptions": 1, "evaluated": 3}
        finally:
            second.shutdown()

    def test_the_failed_checks_are_kept(self, cp):
        coord = _coordinator(cp)
        try:
            _violate(coord, {"P4"})
            _run(coord, "P4")
            receipt_id = coord.receipts["P4"]["receipt_id"]
            stored = cp.policy_evaluations.get(receipt_id)
            assert stored["trusted"] is False and stored["failed_checks"] == ["ran too long"]
        finally:
            coord.shutdown()

    def test_a_replicated_job_stores_one_result_per_replica(self, cp):
        coord = _coordinator(cp)
        coord.register_agent(GCONAgent("n2"))
        try:
            coord.submit_job("P5", "echo hi", verify={"replicas": 2})
            assert _wait_for(lambda: coord.jobs["P5"]["status"] == "completed")
            assert coord.get_policy_evaluation_counts()["evaluated"] == 2
        finally:
            coord.shutdown()

    def test_a_result_that_cannot_be_saved_is_an_event_and_the_job_still_completes(self, cp, monkeypatch):
        coord = _coordinator(cp)
        try:
            def broken(*a, **k):
                raise RuntimeError("disk full")

            monkeypatch.setattr(cp.policy_evaluations, "record", broken)
            _run(coord, "P6")
            events = [e for e in coord.telemetry.recent(limit=500) if e.get("event_type") == "policy_result_persist_failed"]
            assert [e["job_id"] for e in events] == ["P6"]
            assert "disk full" in events[0]["payload"]["error"]
        finally:
            coord.shutdown()

    def test_a_coordinator_without_a_database_keeps_counting_in_memory(self):
        coord = GCONCoordinator()
        coord.register_agent(GCONAgent("n1"))
        try:
            _run(coord, "P7")
            assert coord.get_policy_evaluation_counts() == {"compliant": 1, "exceptions": 0, "evaluated": 1}
        finally:
            coord.shutdown()


class TestRepository:
    def test_the_same_receipt_is_counted_once(self, cp):
        repo = cp.policy_evaluations
        assert repo.record("r1", "j1", True, None, "2026-12-08T00:00:00+00:00") is True
        assert repo.record("r1", "j1", False, ["x"], "2026-12-08T00:00:01+00:00") is False
        assert repo.counts() == {"compliant": 1, "exceptions": 0, "evaluated": 1}

    def test_an_empty_table_counts_zero(self, cp):
        assert cp.policy_evaluations.counts() == {"compliant": 0, "exceptions": 0, "evaluated": 0}
