"""
Code bundles and output files over the worker connection:

  * a worker may pull only the bundle its own assigned job was submitted with;
  * a worker may upload outputs only for a job dispatched to it;
  * the worker checks the bundle's hash itself, and never uploads through a symbolic link.
"""
import hashlib
import io
import os
import types
import zipfile

import grpc
import pytest

from gcon.cluster.code_store import CodeBundleStore, OutputStore
from gcon.execution import code_bundle as cb
from gcon.transport.agent_daemon import AgentDaemon
from gcon.transport.grpc_transport import AgentControlServicer, NodeSession
from gcon.transport.proto import gcon_transport_pb2 as pb
from tests.transport.conftest import control_plane  # noqa: F401  (fixture)


class Ctx:
    def abort(self, code, details):
        raise PermissionError((code, details))


def zip_bytes(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in entries.items():
            z.writestr(name, content)
    return buf.getvalue()


@pytest.fixture
def world(control_plane, tmp_path):
    svc = AgentControlServicer(control_plane, config=None)
    svc.code_store = CodeBundleStore(str(tmp_path / "store"))
    svc.output_store = OutputStore(str(tmp_path / "store"))
    for n in ("node-a", "node-b"):
        control_plane.nodes.upsert(node_id=n, hostname=n, status="idle")
        svc._sessions[n] = NodeSession(n, "tok")
    data = zip_bytes({"train.py": "print('hi')"})
    digest = svc.code_store.put("org-1", data)["hash"]
    control_plane.jobs.ensure_exists("job-1", "python train.py", org_id="org-1")
    control_plane.jobs.set_spec("job-1", {"code_bundle": digest})
    control_plane.job_attempts.record_attempt("job-1", "node-a", "req-1")
    return svc, control_plane, data, digest


def pull(svc, node, job, digest, token="tok"):
    request = pb.CodeBundleRequest(node_id=node, session_token=token, job_id=job, bundle_hash=digest)
    return b"".join(c.data for c in svc.PullCodeBundle(request, Ctx()))


class TestPullCodeBundle:
    def test_the_assigned_worker_gets_exactly_the_bundle(self, world):
        svc, _, data, digest = world
        assert pull(svc, "node-a", "job-1", digest) == data

    def test_a_large_bundle_arrives_in_pieces_that_add_up(self, world, monkeypatch):
        svc, cp, _, _ = world
        monkeypatch.setattr(AgentControlServicer, "_BUNDLE_CHUNK_BYTES", 7)
        data = zip_bytes({"a.py": "x" * 500})
        digest = svc.code_store.put("org-1", data)["hash"]
        cp.jobs.set_spec("job-1", {"code_bundle": digest})
        assert pull(svc, "node-a", "job-1", digest) == data

    def test_a_wrong_session_is_refused(self, world):
        svc, _, _, digest = world
        with pytest.raises(PermissionError) as err:
            pull(svc, "node-a", "job-1", digest, token="wrong")
        assert err.value.args[0][0] == grpc.StatusCode.UNAUTHENTICATED

    def test_a_node_that_was_not_given_the_job_is_refused(self, world):
        svc, _, _, digest = world
        with pytest.raises(PermissionError) as err:
            pull(svc, "node-b", "job-1", digest)
        assert err.value.args[0][0] == grpc.StatusCode.PERMISSION_DENIED

    def test_the_bundle_of_a_different_job_is_refused(self, world):
        svc, cp, _, _ = world
        other = svc.code_store.put("org-1", zip_bytes({"other.py": "1"}))["hash"]
        with pytest.raises(PermissionError) as err:
            pull(svc, "node-a", "job-1", other)
        assert err.value.args[0][0] == grpc.StatusCode.PERMISSION_DENIED

    def test_another_organizations_bundle_is_never_served(self, world):
        svc, cp, _, _ = world
        theirs = svc.code_store.put("org-2", zip_bytes({"secret.py": "s"}))["hash"]
        cp.jobs.set_spec("job-1", {"code_bundle": theirs})   # even if a spec pointed at it
        with pytest.raises(PermissionError) as err:
            pull(svc, "node-a", "job-1", theirs)
        assert err.value.args[0][0] == grpc.StatusCode.NOT_FOUND

    def test_a_job_with_no_bundle_has_nothing_to_pull(self, world):
        svc, cp, _, digest = world
        cp.jobs.ensure_exists("job-2", "echo hi", org_id="org-1")
        cp.job_attempts.record_attempt("job-2", "node-a", "req-2")
        with pytest.raises(PermissionError):
            pull(svc, "node-a", "job-2", digest)


def chunks(node, job, files, token="tok"):
    for path, data in files.items():
        yield pb.OutputChunk(node_id=node, session_token=token, job_id=job, path=path, data=data, end_of_file=True)


class TestUploadOutputs:
    def test_the_assigned_worker_can_upload(self, world):
        svc, _, _, _ = world
        ack = svc.UploadOutputs(chunks("node-a", "job-1", {"out/r.txt": b"42"}), Ctx())
        assert ack.accepted and ack.file_count == 1 and ack.total_bytes == 2
        manifest = svc.output_store.manifest("job-1", "node-a")
        assert manifest == [{"path": "out/r.txt", "sha256": hashlib.sha256(b"42").hexdigest(), "size": 2}]

    def test_a_node_that_was_not_given_the_job_is_refused(self, world):
        svc, _, _, _ = world
        with pytest.raises(PermissionError) as err:
            svc.UploadOutputs(chunks("node-b", "job-1", {"x": b"1"}), Ctx())
        assert err.value.args[0][0] == grpc.StatusCode.PERMISSION_DENIED
        assert svc.output_store.manifest("job-1", "node-b") == []

    def test_a_wrong_session_is_refused(self, world):
        svc, _, _, _ = world
        with pytest.raises(PermissionError) as err:
            svc.UploadOutputs(chunks("node-a", "job-1", {"x": b"1"}, token="nope"), Ctx())
        assert err.value.args[0][0] == grpc.StatusCode.UNAUTHENTICATED

    def test_a_rule_break_is_answered_not_raised_and_stores_nothing(self, world):
        svc, _, _, _ = world
        ack = svc.UploadOutputs(chunks("node-a", "job-1", {"../escape": b"1"}), Ctx())
        assert not ack.accepted and "outside" in ack.reason
        assert svc.output_store.manifest("job-1", "node-a") == []

    def test_over_the_size_limit_is_refused(self, world, monkeypatch):
        monkeypatch.setenv("GCON_JOB_OUTPUT_MAX_BYTES", "5")
        svc, _, _, _ = world
        ack = svc.UploadOutputs(chunks("node-a", "job-1", {"big": b"123456"}), Ctx())
        assert not ack.accepted and "limit" in ack.reason

    def test_an_empty_upload_is_accepted_and_stores_nothing(self, world):
        svc, _, _, _ = world
        ack = svc.UploadOutputs(iter([]), Ctx())
        assert ack.accepted and ack.file_count == 0

    def test_a_coordinator_without_stores_says_so(self, world):
        svc, _, _, _ = world
        svc.output_store = None
        with pytest.raises(PermissionError) as err:
            svc.UploadOutputs(chunks("node-a", "job-1", {"x": b"1"}), Ctx())
        assert err.value.args[0][0] == grpc.StatusCode.UNIMPLEMENTED


# ---------------------------------------------------------------- the worker's side

class FakeStub:
    def __init__(self, bundle=b"", outputs_ack=None):
        self.bundle, self.uploaded, self.ack = bundle, None, outputs_ack

    def PullCodeBundle(self, request, timeout=None):
        for i in range(0, len(self.bundle), 5):
            yield pb.CodeBundleChunk(data=self.bundle[i:i + 5])

    def UploadOutputs(self, iterator, timeout=None):
        self.uploaded = list(iterator)
        return self.ack or pb.OutputAck(accepted=True)


def fake_daemon():
    return types.SimpleNamespace(node_id="node-a", _TRANSFER_CHUNK_BYTES=AgentDaemon._TRANSFER_CHUNK_BYTES)


JOB = types.SimpleNamespace(job_id="job-1", attempt_id="att-1")


class TestWorkerPullsAndChecks:
    def test_matching_hash_gives_a_file_with_the_bytes(self):
        data = zip_bytes({"a.py": "1"})
        path = AgentDaemon._pull_code_bundle(fake_daemon(), JOB, "tok", FakeStub(data), cb.sha256_hex(data))
        try:
            assert open(path, "rb").read() == data
        finally:
            os.unlink(path)

    def test_a_hash_mismatch_is_refused_and_the_file_deleted(self, tmp_path, monkeypatch):
        import tempfile
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        data = zip_bytes({"a.py": "1"})
        with pytest.raises(cb.BundleError, match="hash"):
            AgentDaemon._pull_code_bundle(fake_daemon(), JOB, "tok", FakeStub(data), "0" * 64)
        assert os.listdir(tmp_path) == []

    def test_a_bundle_over_the_limit_is_refused_while_streaming(self, tmp_path, monkeypatch):
        import tempfile
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_BYTES", "10")
        data = b"x" * 40
        with pytest.raises(cb.BundleError, match="limit"):
            AgentDaemon._pull_code_bundle(fake_daemon(), JOB, "tok", FakeStub(data), cb.sha256_hex(data))
        assert os.listdir(tmp_path) == []


class TestWorkerUploadsOutputs:
    def test_files_go_up_with_relative_paths_and_a_final_chunk(self, tmp_path):
        (tmp_path / "sub").mkdir()
        (tmp_path / "a.txt").write_bytes(b"A")
        (tmp_path / "sub" / "b.txt").write_bytes(b"B" * 5)
        stub = FakeStub()
        notes = AgentDaemon._upload_outputs(fake_daemon(), JOB, "tok", stub, str(tmp_path))
        assert notes == []
        assert [(c.path, c.data, c.end_of_file) for c in stub.uploaded] == [
            ("a.txt", b"A", True), ("sub/b.txt", b"BBBBB", True),
        ]
        assert all(c.job_id == "job-1" and c.attempt_id == "att-1" and c.session_token == "tok" for c in stub.uploaded)

    def test_a_large_file_is_split_and_marked_finished_once(self, tmp_path, monkeypatch):
        (tmp_path / "big.bin").write_bytes(b"z" * 25)
        daemon = fake_daemon()
        daemon._TRANSFER_CHUNK_BYTES = 10
        stub = FakeStub()
        AgentDaemon._upload_outputs(daemon, JOB, "tok", stub, str(tmp_path))
        assert [len(c.data) for c in stub.uploaded] == [10, 10, 5]
        assert [c.end_of_file for c in stub.uploaded] == [False, False, True]

    def test_a_symbolic_link_is_not_followed_and_is_reported(self, tmp_path):
        if not hasattr(os, "symlink"):
            pytest.skip("no symlinks on this platform")
        secret = tmp_path / "host_secret.txt"
        secret.write_text("TOP SECRET")
        out = tmp_path / "outputs"
        out.mkdir()
        (out / "ok.txt").write_text("fine")
        os.symlink(secret, out / "stolen.txt")
        os.symlink(tmp_path, out / "linkdir")
        stub = FakeStub()
        notes = AgentDaemon._upload_outputs(fake_daemon(), JOB, "tok", stub, str(out))
        assert [c.path for c in stub.uploaded] == ["ok.txt"]
        assert b"TOP SECRET" not in b"".join(c.data for c in stub.uploaded)
        assert any("stolen.txt" in n for n in notes)

    def test_files_over_the_limit_are_left_out_and_reported(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_JOB_OUTPUT_MAX_BYTES", "6")
        (tmp_path / "a.txt").write_bytes(b"1234")
        (tmp_path / "b.txt").write_bytes(b"1234")
        stub = FakeStub()
        notes = AgentDaemon._upload_outputs(fake_daemon(), JOB, "tok", stub, str(tmp_path))
        assert [c.path for c in stub.uploaded] == ["a.txt"]
        assert any("b.txt" in n and "limit" in n for n in notes)

    def test_nothing_to_send_makes_no_call(self, tmp_path):
        stub = FakeStub()
        assert AgentDaemon._upload_outputs(fake_daemon(), JOB, "tok", stub, str(tmp_path)) == []
        assert stub.uploaded is None

    def test_a_refusal_from_the_coordinator_is_reported_not_raised(self, tmp_path):
        (tmp_path / "a.txt").write_bytes(b"1")
        stub = FakeStub(outputs_ack=pb.OutputAck(accepted=False, reason="too big"))
        notes = AgentDaemon._upload_outputs(fake_daemon(), JOB, "tok", stub, str(tmp_path))
        assert any("too big" in n for n in notes)
