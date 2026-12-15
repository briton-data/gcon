"""Old uploaded code bundles and old job outputs can be deleted from disk (GCON_FILE_RETENTION_DAYS); anything a
queued or running job still needs is kept; unset, nothing is ever deleted."""
import os
import time

import pytest

from gcon.cluster.code_store import CodeBundleStore, OutputStore, _key
from gcon.cluster.coordinator import GCONCoordinator
from gcon.workflow.workflow import Workflow, WorkflowJob
import io
import zipfile

DAY = 86400


def _zip(text="x"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("main.py", text)
    return buf.getvalue()


def _age(path, days):
    t = time.time() - days * DAY
    os.utime(path, (t, t))


def _put_output(store, job_id, node_id, name="out.txt", data=b"hi"):
    up = store.begin(job_id, node_id)
    up.add_chunk(name, data, True)
    up.commit()


class TestCodeBundleStore:
    def test_deletes_only_old_bundles_and_the_folder_left_empty(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        old = store.put("org-a", _zip("old"))["hash"]
        new = store.put("org-a", _zip("new"))["hash"]
        only_old = store.put("org-b", _zip("lonely"))["hash"]
        for org, h in (("org-a", old), ("org-b", only_old)):
            _age(store.path(org, h), 10)
        assert store.purge_older_than(time.time() - 5 * DAY) == 2
        assert store.path("org-a", old) is None and store.path("org-b", only_old) is None
        assert store.path("org-a", new) is not None
        assert not os.path.isdir(os.path.dirname(store._path("org-b", only_old)))      # org-b's empty folder went too

    def test_a_bundle_in_use_is_kept_whatever_its_age(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        h = store.put("org-a", _zip("busy"))["hash"]
        _age(store.path("org-a", h), 400)
        assert store.purge_older_than(time.time() - DAY, keep_hashes={h}) == 0
        assert store.path("org-a", h) is not None

    def test_uploading_the_same_bytes_again_makes_it_new(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        h = store.put("org-a", _zip("again"))["hash"]
        _age(store.path("org-a", h), 10)
        store.put("org-a", _zip("again"))
        assert store.purge_older_than(time.time() - 5 * DAY) == 0

    def test_an_empty_or_missing_store_is_not_an_error(self, tmp_path):
        assert CodeBundleStore(str(tmp_path / "nothing")).purge_older_than(time.time()) == 0


class TestOutputStore:
    def test_deletes_a_jobs_outputs_when_its_newest_file_is_old(self, tmp_path):
        store = OutputStore(str(tmp_path))
        _put_output(store, "job-old", "n1")
        _put_output(store, "job-new", "n1")
        for root, _d, files in os.walk(os.path.join(store.root, _key("job-old"))):
            for f in files:
                _age(os.path.join(root, f), 10)
        assert store.purge_older_than(time.time() - 5 * DAY) == 1
        assert store.manifest("job-old", "n1") == []
        assert [e["path"] for e in store.manifest("job-new", "n1")] == ["out.txt"]

    def test_one_recent_file_keeps_the_whole_job(self, tmp_path):
        store = OutputStore(str(tmp_path))
        _put_output(store, "job-mixed", "n1", "a.txt")
        _put_output(store, "job-mixed", "n2", "b.txt")
        for root, _d, files in os.walk(os.path.join(store.root, _key("job-mixed"), _key("n1"))):
            for f in files:
                _age(os.path.join(root, f), 10)
        assert store.purge_older_than(time.time() - 5 * DAY) == 0

    def test_a_job_still_running_is_kept(self, tmp_path):
        store = OutputStore(str(tmp_path))
        _put_output(store, "job-live", "n1")
        for root, _d, files in os.walk(store.root):
            for f in files:
                _age(os.path.join(root, f), 400)
        assert store.purge_older_than(time.time() - DAY, keep_job_ids={"job-live"}) == 0


@pytest.fixture
def coordinator(tmp_path, monkeypatch):
    monkeypatch.setenv("GCON_CODE_STORE_DIR", str(tmp_path))
    monkeypatch.setenv("GCON_RETENTION_SWEEP_INTERVAL_SECONDS", "0")
    coord = GCONCoordinator()
    yield coord
    coord.shutdown()


def _old_bundle(coord, org, text):
    h = coord.code_store.put(org, _zip(text))["hash"]
    _age(coord.code_store.path(org, h), 30)
    return h


class TestTheSweep:
    def test_unset_nothing_is_ever_deleted(self, coordinator, monkeypatch):
        monkeypatch.delenv("GCON_FILE_RETENTION_DAYS", raising=False)
        h = _old_bundle(coordinator, "acme", "a")
        coordinator._maybe_sweep_stored_files()
        assert coordinator.code_store.path("acme", h) is not None

    def test_set_old_files_go_and_recent_ones_stay(self, coordinator, monkeypatch):
        monkeypatch.setenv("GCON_FILE_RETENTION_DAYS", "7")
        old = _old_bundle(coordinator, "acme", "old")
        recent = coordinator.code_store.put("acme", _zip("recent"))["hash"]
        coordinator._maybe_sweep_stored_files()
        assert coordinator.code_store.path("acme", old) is None
        assert coordinator.code_store.path("acme", recent) is not None

    def test_a_bundle_a_queued_job_needs_is_kept(self, coordinator, monkeypatch):
        monkeypatch.setenv("GCON_FILE_RETENTION_DAYS", "7")
        coordinator.pause_scheduler()
        h = _old_bundle(coordinator, "acme", "queued")
        coordinator.submit_job("J1", "python main.py", org_id="acme", code_bundle=h)
        coordinator._maybe_sweep_stored_files()
        assert coordinator.code_store.path("acme", h) is not None

    def test_a_bundle_a_not_yet_submitted_workflow_job_needs_is_kept(self, coordinator, monkeypatch):
        monkeypatch.setenv("GCON_FILE_RETENTION_DAYS", "7")
        h = _old_bundle(coordinator, "acme", "wf")
        wf = Workflow(workflow_id="wf-1", name="w", org_id="acme")
        wf.add_job(WorkflowJob(job_id="step-2", command="python main.py", metadata={"code_bundle": h}))
        coordinator.workflow_engine.workflows["wf-1"] = wf
        coordinator._maybe_sweep_stored_files()
        assert coordinator.code_store.path("acme", h) is not None

    @pytest.mark.parametrize("bad", ["soon", "0", "-3"])
    def test_a_value_that_is_not_a_positive_number_deletes_nothing(self, coordinator, monkeypatch, bad):
        monkeypatch.setenv("GCON_FILE_RETENTION_DAYS", bad)
        h = _old_bundle(coordinator, "acme", "x")
        coordinator._maybe_sweep_stored_files()
        assert coordinator.code_store.path("acme", h) is not None
