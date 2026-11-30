"""
A worker running a job that has a code bundle, through AgentDaemon._run_job (the join between the pieces tested in
test_code_bundle_transfer.py and test_code_bundle_run.py): pull and check the bundle, run the command inside it,
upload the output files, and only then report the result.
"""
import io
import json
import os
import sys
import types
import zipfile

import pytest

from gcon.execution import code_bundle as cb
from gcon.execution import docker_executor
from gcon.execution.agent import GCONAgent
from gcon.transport.agent_daemon import AgentDaemon
from gcon.transport.proto import gcon_transport_pb2 as pb


def zip_bytes(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in entries.items():
            z.writestr(name, content)
    return buf.getvalue()


class Stub:
    def __init__(self, bundle, events):
        self.bundle, self.events, self.uploaded = bundle, events, []

    def PullCodeBundle(self, request, timeout=None):
        self.events.append("pull")
        yield pb.CodeBundleChunk(data=self.bundle)

    def UploadOutputs(self, iterator, timeout=None):
        self.events.append("upload")
        self.uploaded = list(iterator)
        return pb.OutputAck(accepted=True)


@pytest.fixture
def worker(monkeypatch, tmp_path):
    monkeypatch.setenv("GCON_EXECUTION_BACKEND", "docker")
    monkeypatch.setenv("GCON_JOB_IO_ROOT", str(tmp_path / "io"))
    monkeypatch.delenv("GCON_JOB_RUN_AS_USER", raising=False)
    events, ran = [], []

    def fake_builder(job_id, job_script, image, host_temp_dir, code_dir=None, **_kw):
        ran.append(job_script)
        events.append("run")
        code = (
            "import os, subprocess, sys\n"
            f"os.chdir({code_dir!r})\n"
            f"os.environ['GCON_OUTPUT_DIR'] = {os.path.join(host_temp_dir, 'outputs')!r}\n"
            f"sys.exit(subprocess.call({job_script!r}, shell=True))\n"
        )
        return [sys.executable, "-c", code]

    monkeypatch.setattr(docker_executor, "build_docker_run_command", fake_builder)
    daemon = AgentDaemon.__new__(AgentDaemon)
    daemon.node_id = "node-a"
    daemon.agent = GCONAgent("pool-node")
    daemon._active_jobs = {}
    reports = []
    daemon._report_result = lambda job, result, outbound, token: (events.append("report"), reports.append(result))
    daemon._stream_logs = lambda *a, **k: None
    return daemon, events, reports, ran


def assign(command, bundle_hash=None):
    metadata = json.dumps({"code_bundle": bundle_hash}) if bundle_hash else ""
    return types.SimpleNamespace(job_id="job-1", command=command, timeout_seconds=30, metadata_json=metadata, attempt_id="att-1")


def test_pull_run_upload_then_report_in_that_order(worker):
    daemon, events, reports, _ = worker
    data = zip_bytes({"train.py": "import os\nopen(os.path.join(os.environ['GCON_OUTPUT_DIR'], 'r.txt'), 'w').write('42')\nprint('ok')\n"})
    stub = Stub(data, events)
    daemon._run_job(assign(f"{sys.executable} train.py", cb.sha256_hex(data)), None, "tok", stub)
    assert events == ["pull", "run", "upload", "report"]
    assert reports[0]["status"] == "success" and "ok" in reports[0]["stdout"]
    assert [(c.path, c.data) for c in stub.uploaded] == [("r.txt", b"42")]


def test_a_bundle_with_the_wrong_hash_is_never_run_and_the_job_is_reported_as_an_error(worker):
    daemon, events, reports, ran = worker
    data = zip_bytes({"train.py": "print(1)"})
    daemon._run_job(assign("python train.py", "0" * 64), None, "tok", Stub(data, events))
    assert ran == [] and events == ["pull", "report"]
    assert reports[0]["status"] == "error" and "hash" in reports[0]["error"]


def test_an_unsafe_bundle_is_never_run(worker):
    daemon, events, reports, ran = worker
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(zipfile.ZipInfo("../../x"), "x")
    data = buf.getvalue()
    daemon._run_job(assign("echo hi", cb.sha256_hex(data)), None, "tok", Stub(data, events))
    assert ran == [] and reports[0]["status"] == "error"


def test_the_downloaded_bundle_file_is_removed_afterwards(worker, monkeypatch, tmp_path):
    import tempfile
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "tmp"))
    os.makedirs(tmp_path / "tmp")
    daemon, events, reports, _ = worker
    data = zip_bytes({"a.py": "print(1)"})
    daemon._run_job(assign(f"{sys.executable} a.py", cb.sha256_hex(data)), None, "tok", Stub(data, events))
    assert os.listdir(tmp_path / "tmp") == []


def test_a_job_with_no_bundle_pulls_and_uploads_nothing(worker):
    daemon, events, reports, ran = worker
    daemon.agent.execution_backend = "subprocess"
    daemon._run_job(assign("echo hello"), None, "tok", Stub(b"", events))
    assert events == ["report"] and reports[0]["status"] == "success"


def test_files_that_could_not_be_uploaded_are_noted_in_the_jobs_stderr(worker):
    daemon, events, reports, _ = worker
    data = zip_bytes({"a.py": "import os\nos.symlink('/etc/hostname', os.path.join(os.environ['GCON_OUTPUT_DIR'], 'link'))\n"})
    daemon._run_job(assign(f"{sys.executable} a.py", cb.sha256_hex(data)), None, "tok", Stub(data, events))
    assert "'link' is not a plain file" in reports[0]["stderr"]
