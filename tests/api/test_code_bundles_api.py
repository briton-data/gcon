"""
POST /code-bundles, and the rule that a job is a command run inside uploaded code:

  * a command with no code_bundle is refused (400), and so is a hash that is not the caller's own bundle;
  * uploads are checked (zip-slip, symbolic links, size) and stored for the caller's organization only;
  * the receipt of a job records the bundle's hash and the output files, inside the signed proof;
  * output files are listed and downloaded through the receipt, for the owning organization only.
"""
import io
import zipfile

import pytest
from tests.support.label_client import LabelClient as TestClient

from gcon.api.api_v1 import create_api_v1_app
from gcon.cluster.coordinator import GCONCoordinator
from gcon.dashboard.presentation import PresentationLayer
from gcon.execution import code_bundle as cb
from gcon.management.management_layer import ManagementLayer
from gcon.persistence.control_plane import ControlPlane


@pytest.fixture
def env(tmp_path):
    coordinator = GCONCoordinator(control_plane=ControlPlane(path=str(tmp_path / "cp.db")))
    management = ManagementLayer(coordinator=coordinator, db_path=str(tmp_path / "mgmt.db"))
    coordinator.org_worker_gate_resolver = None
    coordinator.pause_scheduler()
    client = TestClient(create_api_v1_app(management, PresentationLayer(coordinator)))
    client.attach_code_bundle = False          # these tests are about the code itself
    yield client, coordinator
    coordinator.shutdown()


def signup(client, org, email):
    r = client.post("/auth/signup", json={"org_name": org, "name": "Ann", "email": email, "password": "correct-horse-1"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['api_key']['secret']}"}


def make_zip(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in entries.items():
            z.writestr(name, content)
    return buf.getvalue()


def upload(client, headers, data):
    return client.post("/code-bundles", content=data, headers={**headers, "Content-Type": "application/octet-stream"})


class TestUpload:
    def test_returns_the_hash_size_and_file_count(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        data = make_zip({"train.py": "print(1)", "lib/util.py": "x = 1"})
        r = upload(client, h, data)
        assert r.status_code == 200, r.text
        assert r.json() == {"code_bundle": cb.sha256_hex(data), "size": len(data), "files": 2}

    def test_the_same_bytes_again_is_the_same_bundle(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        data = make_zip({"a.py": "1"})
        assert upload(client, h, data).json() == upload(client, h, data).json()

    def test_needs_a_key(self, env):
        client, _ = env
        assert upload(client, {}, make_zip({"a.py": "1"})).status_code == 401

    @pytest.mark.parametrize("what,data", [
        ("not a zip", b"hello"),
        ("empty body", b""),
        ("path escape", None),
        ("symbolic link", None),
    ])
    def test_bad_uploads_are_refused_with_400(self, env, what, data):
        import stat
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        if what == "path escape":
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as z:
                z.writestr(zipfile.ZipInfo("../../evil.py"), "x")
            data = buf.getvalue()
        if what == "symbolic link":
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w") as z:
                info = zipfile.ZipInfo("link")
                info.external_attr = (stat.S_IFLNK | 0o777) << 16
                z.writestr(info, "/etc/passwd")
                z.writestr("ok.py", "1")
            data = buf.getvalue()
        r = upload(client, h, data)
        assert r.status_code == 400, (what, r.text)
        assert isinstance(r.json()["detail"], str)

    def test_too_large_is_413_by_declared_length_and_by_actual_bytes(self, env, monkeypatch):
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_BYTES", "100")
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        data = make_zip({"a.py": "x" * 2000})
        assert len(data) > 100
        assert upload(client, h, data).status_code == 413
        # a client that lies about (or leaves out) the length is still stopped while reading
        r = client.post("/code-bundles", content=iter([data[:60], data[60:]]), headers=h)
        assert r.status_code == 413

    def test_a_bundle_is_only_visible_to_the_organization_that_uploaded_it(self, env):
        client, coordinator = env
        a = signup(client, "Acme", "a@acme.example")
        b = signup(client, "Beta", "b@beta.example")
        digest = upload(client, a, make_zip({"secret.py": "s"})).json()["code_bundle"]
        r = client.post("/jobs", json={"command": "python secret.py", "code_bundle": digest}, headers=b)
        assert r.status_code == 400 and "not one of your" in r.json()["detail"]
        assert client.post("/jobs", json={"command": "python secret.py", "code_bundle": digest}, headers=a).status_code == 200


class TestSubmit:
    def test_a_command_with_no_code_is_refused(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = client.post("/jobs", json={"command": "echo hello"}, headers=h)
        assert r.status_code == 400
        assert "POST /code-bundles" in r.json()["detail"]

    def test_an_unknown_or_malformed_hash_is_refused(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        for bad in ("0" * 64, "../../etc/passwd", "abc", ""):
            r = client.post("/jobs", json={"command": "echo hi", "code_bundle": bad}, headers=h)
            assert r.status_code == 400, bad

    def test_the_job_carries_its_bundle_and_dispatch_metadata_has_the_hash(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        digest = upload(client, h, make_zip({"train.py": "1"})).json()["code_bundle"]
        r = client.post("/jobs", json={"command": "python train.py", "code_bundle": digest}, headers=h)
        assert r.status_code == 200, r.text
        job_id = r.json()["job_id"]
        job = coordinator.jobs[job_id]
        assert job["code_bundle"] == digest
        assert coordinator._dispatch_metadata(job) == {"code_bundle": digest}
        # persisted with the job, so a restart or a worker pull can find it
        assert coordinator.control_plane.jobs.get_spec(job_id)["code_bundle"] == digest

    def test_staged_jobs_keep_their_stages_next_to_the_hash(self, env):
        _, coordinator = env
        job = {"kind": "staged", "stages": {"expected": 3}, "code_bundle": "a" * 64}
        assert coordinator._dispatch_metadata(job) == {"kind": "staged", "stages": {"expected": 3}, "code_bundle": "a" * 64}
        assert coordinator._dispatch_metadata({"kind": "command"}) is None
        assert coordinator._dispatch_metadata({"kind": "staged", "stages": {"expected": 1}}) == {
            "kind": "staged", "stages": {"expected": 1}}

    def test_the_same_command_over_different_code_is_not_a_duplicate(self, env):
        client, _ = env
        client.guard_duplicates = True
        h = signup(client, "Acme", "a@acme.example")
        one = upload(client, h, make_zip({"train.py": "print(1)"})).json()["code_bundle"]
        two = upload(client, h, make_zip({"train.py": "print(2)"})).json()["code_bundle"]
        assert client.post("/jobs", json={"command": "python train.py", "code_bundle": one}, headers=h).status_code == 200
        assert client.post("/jobs", json={"command": "python train.py", "code_bundle": two}, headers=h).status_code == 200
        again = client.post("/jobs", json={"command": "python train.py", "code_bundle": one}, headers=h)
        assert again.status_code == 409 and again.json()["code"] == "duplicate_job"

    def test_idempotency_treats_a_different_bundle_as_a_different_request(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        one = upload(client, h, make_zip({"a.py": "1"})).json()["code_bundle"]
        two = upload(client, h, make_zip({"a.py": "2"})).json()["code_bundle"]
        key = {**h, "Idempotency-Key": "k-1"}
        assert client.post("/jobs", json={"command": "python a.py", "code_bundle": one}, headers=key).status_code == 200
        assert client.post("/jobs", json={"command": "python a.py", "code_bundle": two}, headers=key).status_code == 422


class TestReceiptAndOutputs:
    """A real, finished job: the coordinator makes the receipt from what the worker reported."""

    def finish(self, client, coordinator, headers, files):
        digest = upload(client, headers, make_zip({"train.py": "1"})).json()["code_bundle"]
        job_id = client.post("/jobs", json={"command": "python train.py", "code_bundle": digest}, headers=headers).json()["job_id"]
        node_id = "node-1"
        up = coordinator.output_store.begin(job_id, node_id)
        for path, data in files.items():
            up.add_chunk(path, data, True)
        up.commit()
        job = coordinator.jobs[job_id]
        receipt = coordinator.verifier.create_receipt(
            job_id, node_id, {"status": "success", "runtime_seconds": 1.0, "stdout": "ok", "metrics": {}},
            coordinator.verifier.hash_data("python train.py"), coordinator.verifier.hash_data("ok"),
            **coordinator._bundle_receipt_fields(job_id, job, node_id),
        )
        coordinator.receive_receipt(job_id, receipt)
        with coordinator.jobs_lock:
            job["receipt_id"] = receipt["receipt_id"]
            job["status"] = "completed"
        return job_id, digest, receipt

    def test_the_signed_proof_records_the_bundle_and_the_output_files(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        job_id, digest, receipt = self.finish(client, coordinator, h, {"out/r.txt": b"42"})
        proof = receipt["proof"]
        assert proof["code_bundle_hash"] == digest
        assert [(f["path"], f["size"]) for f in proof["output_files"]] == [("out/r.txt", 2)]
        # and they are covered by the signature: changing one breaks it
        assert coordinator.verifier.validate_proof(proof)[0]
        tampered = dict(proof, output_files=[{"path": "out/r.txt", "sha256": "0" * 64, "size": 2}])
        assert not coordinator.verifier.validate_proof(tampered)[0]
        tampered = dict(proof, code_bundle_hash="1" * 64)
        assert not coordinator.verifier.validate_proof(tampered)[0]

    def test_a_job_without_a_bundle_has_the_receipt_it_always_had(self, env):
        _, coordinator = env
        receipt = coordinator.verifier.create_receipt(
            "j", "n", {"status": "success", "runtime_seconds": 1.0, "stdout": "", "metrics": {}}, "i", "o",
        )
        assert "code_bundle_hash" not in receipt["proof"] and "output_files" not in receipt["proof"]
        assert coordinator._bundle_receipt_fields("j", {}, "n") == {}

    def test_outputs_are_listed_and_downloaded_by_the_owner(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        job_id, _, _ = self.finish(client, coordinator, h, {"out/r.txt": b"42", "model.bin": b"\x00\x01\x02"})
        listing = client.get(f"/jobs/{job_id}/outputs", headers=h)
        assert listing.status_code == 200, listing.text
        detail = client.get(f"/receipts/{coordinator.jobs[job_id]['receipt_id']}", headers=h).json()
        assert detail["proof"]["code_bundle_hash"] and len(detail["proof"]["output_files"]) == 2
        assert [f["path"] for f in listing.json()] == ["model.bin", "out/r.txt"]
        got = client.get(f"/jobs/{job_id}/outputs/out/r.txt", headers=h)
        assert got.status_code == 200 and got.content == b"42"
        assert got.headers["x-content-type-options"] == "nosniff"
        assert "r.txt" in got.headers["content-disposition"]

    def test_another_organization_gets_404_for_both(self, env):
        client, coordinator = env
        a = signup(client, "Acme", "a@acme.example")
        b = signup(client, "Beta", "b@beta.example")
        job_id, _, _ = self.finish(client, coordinator, a, {"r.txt": b"secret"})
        assert client.get(f"/jobs/{job_id}/outputs", headers=b).status_code == 404
        assert client.get(f"/jobs/{job_id}/outputs/r.txt", headers=b).status_code == 404

    def test_a_file_the_receipt_does_not_list_is_not_served(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        job_id, _, _ = self.finish(client, coordinator, h, {"r.txt": b"1"})
        for name in ("other.txt", "../r.txt", "r.txt/../../x"):
            assert client.get(f"/jobs/{job_id}/outputs/{name}", headers=h).status_code == 404

    def test_a_job_with_no_outputs_is_404(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        digest = upload(client, h, make_zip({"a.py": "1"})).json()["code_bundle"]
        job_id = client.post("/jobs", json={"command": "python a.py", "code_bundle": digest}, headers=h).json()["job_id"]
        assert client.get(f"/jobs/{job_id}/outputs", headers=h).status_code == 404
