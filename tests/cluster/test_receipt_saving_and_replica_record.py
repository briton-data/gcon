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


# ------------------------------------------------------------------ a lost replica is replaced
def _lose_worker_once(coord, lost_node_id):
    """Make the transport fail the FIRST dispatch to `lost_node_id`, as a worker dropping mid-run does."""
    real, seen = coord.communication.send_job, {"n": 0}

    def send_job(node_id, *args, **kwargs):
        if node_id == lost_node_id:
            seen["n"] += 1
            if seen["n"] == 1:
                raise ConnectionError(f"worker {node_id} dropped")
        return real(node_id, *args, **kwargs)

    coord.communication.send_job = send_job


class TestReplacingALostReplica:
    def test_a_lost_replica_is_re_run_on_another_worker(self, coordinator):
        for name in ("n2", "n3", "n4"):
            coordinator.register_agent(GCONAgent(name))
        _lose_worker_once(coordinator, "n3")
        _complete(coordinator, "L1", verify={"replicas": 3})
        job = coordinator.jobs["L1"]
        v = coordinator._job_verification(job)
        assert v["outcome"] == "agreed" and v["requested"] == 3 and v["replicas"] == 3
        assert v["incomplete"] is False and v["replaced"] == 1
        assert len(set(v["witnesses"])) == 3                       # three different workers
        assert "n3" not in v["witnesses"]
        assert job["replica_replacements"][0]["replaces"] == "n3"
        assert [e["job_id"] for e in _events(coordinator, "replica_replaced")] == ["L1"]

    def test_without_a_spare_worker_it_is_recorded_as_incomplete(self, coordinator):
        for name in ("n2", "n3"):
            coordinator.register_agent(GCONAgent(name))
        _lose_worker_once(coordinator, "n3")
        _complete(coordinator, "L2", verify={"replicas": 3})
        v = coordinator._job_verification(coordinator.jobs["L2"])
        assert v["requested"] == 3 and v["replicas"] == 2 and v["incomplete"] is True and v["replaced"] == 0
        assert [e["job_id"] for e in _events(coordinator, "replica_replacement_unavailable")] == ["L2"]

    def test_a_job_that_fails_on_its_own_is_not_re_run(self, coordinator):
        for name in ("n2", "n3", "n4"):
            coordinator.register_agent(GCONAgent(name))
        failing = coordinator.registry.get_node_info("n3")["node"]
        failing.execute_job = lambda *a, **k: {
            "job_id": "L3", "status": "error", "error": "script failed", "stdout": "",
            "runtime_seconds": 0.0, "timestamp": "2026-01-01T00:00:00+00:00",
        }
        _complete(coordinator, "L3", verify={"replicas": 3})
        v = coordinator._job_verification(coordinator.jobs["L3"])
        assert v["replaced"] == 0 and v["replicas"] == 2 and v["incomplete"] is True
        assert _events(coordinator, "replica_replaced") == []

    def test_the_replacement_never_runs_on_a_worker_that_already_ran_the_job(self, coordinator):
        for name in ("n2", "n3"):
            coordinator.register_agent(GCONAgent(name))
        _lose_worker_once(coordinator, "n3")          # n1, n2 succeed; n3 is lost; there is nobody else
        _complete(coordinator, "L4", verify={"replicas": 3})
        v = coordinator._job_verification(coordinator.jobs["L4"])
        assert sorted(v["witnesses"]) == ["n1", "n2"]


# ------------------------------------------------------------------ written files are compared
class TestComparingWrittenFiles:
    def test_replicas_that_wrote_different_files_are_disputed(self, coordinator, monkeypatch):
        coordinator.register_agent(GCONAgent("n2"))
        per_node = {"n1": "files-A", "n2": "files-B"}
        monkeypatch.setattr(coordinator, "_output_files_hash", lambda job_id, job, node_id: per_node[node_id])
        _complete(coordinator, "F1", verify={"replicas": 2})
        v = coordinator._job_verification(coordinator.jobs["F1"])
        assert v["outcome"] == "disputed"
        assert [m["field"] for m in v["mismatches"]] == ["output_files_hash"]   # the printed output was identical

    def test_replicas_that_wrote_the_same_files_agree(self, coordinator, monkeypatch):
        coordinator.register_agent(GCONAgent("n2"))
        monkeypatch.setattr(coordinator, "_output_files_hash", lambda job_id, job, node_id: "same")
        _complete(coordinator, "F2", verify={"replicas": 2})
        v = coordinator._job_verification(coordinator.jobs["F2"])
        assert v["outcome"] == "agreed" and "output_files_hash" in v["compared_fields"]

    def test_a_job_with_no_code_bundle_is_judged_on_its_output_alone(self, coordinator):
        coordinator.register_agent(GCONAgent("n2"))
        _complete(coordinator, "F3", verify={"replicas": 2})
        v = coordinator._job_verification(coordinator.jobs["F3"])
        assert v["outcome"] == "agreed" and v["compared_fields"] == ["output_hash"]

    def test_the_files_hash_is_by_path_and_content_and_none_without_a_bundle(self, coordinator, monkeypatch):
        job_without = {}
        assert coordinator._output_files_hash("j", job_without, "n1") is None
        job = {"code_bundle": "b" * 64}
        manifests = {
            "a": [{"path": "x.txt", "sha256": "1" * 64, "size": 1}, {"path": "y.txt", "sha256": "2" * 64, "size": 2}],
            "reordered": [{"path": "y.txt", "sha256": "2" * 64, "size": 2}, {"path": "x.txt", "sha256": "1" * 64, "size": 1}],
            "other_content": [{"path": "x.txt", "sha256": "9" * 64, "size": 1}, {"path": "y.txt", "sha256": "2" * 64, "size": 2}],
            "nothing": [],
        }
        monkeypatch.setattr(coordinator.output_store, "manifest", lambda job_id, node_id: manifests[node_id])
        h = {k: coordinator._output_files_hash("j", job, k) for k in manifests}
        assert h["a"] == h["reordered"]                       # order does not matter
        assert len({h["a"], h["other_content"], h["nothing"]}) == 3


class TestCompareResultsWithFiles:
    def test_the_files_hash_decides_agreement_when_every_replica_has_one(self):
        from gcon.execution.replication import compare_results
        same = compare_results([{"output_hash": "o", "output_files_hash": "f"}, {"output_hash": "o", "output_files_hash": "f"}])
        assert same["agree"] is True and same["compared_fields"] == ["output_hash", "output_files_hash"]
        differ = compare_results([{"output_hash": "o", "output_files_hash": "f1"}, {"output_hash": "o", "output_files_hash": "f2"}])
        assert differ["agree"] is False and [m["field"] for m in differ["mismatches"]] == ["output_files_hash"]

    def test_replicas_without_a_files_hash_are_judged_on_the_output_hash_as_before(self):
        from gcon.execution.replication import compare_results
        result = compare_results([{"output_hash": "o", "output_files_hash": None}, {"output_hash": "o"}])
        assert result["agree"] is True and result["compared_fields"] == ["output_hash"]
