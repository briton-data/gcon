"""
Jobs that run code from GitHub, through the public API:

  * PUT/GET/DELETE /github-token: write-only (set, check, delete), stored sealed, never returned or logged;
  * POST /jobs with `github`: the coordinator resolves and fetches the commit into the same hash-addressed bundle an
    upload makes; the job records the exact commit; the worker is sent only the bundle hash;
  * the token reaches only the fetch, and only for the caller's own organization.
The fetch itself is replaced by a stand-in here (tests/cluster/test_github_fetch.py covers it).
"""
import json
import zipfile

import pytest
from tests.support.label_client import LabelClient as TestClient

from gcon.api.api_v1 import create_api_v1_app
from gcon.cluster import github_source
from gcon.cluster.coordinator import GCONCoordinator
from gcon.dashboard.presentation import PresentationLayer
from gcon.management.management_layer import ManagementLayer
from gcon.persistence.control_plane import ControlPlane

TOKEN = "ghp_SECRETSECRETSECRETSECRET123456"
COMMIT = "0123456789abcdef0123456789abcdef01234567"


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("GCON_SECRETS_KEY", "k" * 43 + "=")
    coordinator = GCONCoordinator(control_plane=ControlPlane(path=str(tmp_path / "cp.db")))
    management = ManagementLayer(coordinator=coordinator, db_path=str(tmp_path / "mgmt.db"))
    coordinator.org_worker_gate_resolver = None
    coordinator.pause_scheduler()
    client = TestClient(create_api_v1_app(management, PresentationLayer(coordinator)))
    client.attach_code_bundle = False
    yield client, coordinator
    coordinator.shutdown()


@pytest.fixture
def fetches(monkeypatch):
    """Replace the fetch: records each call, stores a one-file bundle like the real one does."""
    calls = []

    def fake_fetch(code_store, org_id, source, token):
        calls.append({"org": org_id, "source": source, "token": token})
        owner, repo, ref = github_source.parse(source)
        import io
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("train.py", f"print({ref!r})")
        stored = code_store.put(org_id, buf.getvalue())
        return {"code_bundle": stored["hash"], "repo": f"{owner}/{repo}", "ref": ref, "commit": COMMIT,
                "size": stored["size"], "files": stored["files"], "skipped": []}

    monkeypatch.setattr(github_source, "fetch_bundle", fake_fetch)
    return calls


def signup(client, org, email):
    r = client.post("/auth/signup", json={"org_name": org, "name": "Ann", "email": email, "password": "correct-horse-1"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['api_key']['secret']}"}


def submit(client, h, **body):
    return client.post("/jobs", json={"command": "python train.py", **body}, headers=h)


class TestTokenRoutes:
    def test_set_check_delete(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        assert client.get("/github-token", headers=h).json() == {"configured": False, "updated_at": None}
        r = client.put("/github-token", json={"token": TOKEN}, headers=h)
        assert r.status_code == 200 and r.json()["configured"] is True and r.json()["updated_at"]
        assert client.get("/github-token", headers=h).json()["configured"] is True
        assert client.delete("/github-token", headers=h).json() == {"configured": False, "updated_at": None}
        assert client.get("/github-token", headers=h).json()["configured"] is False

    def test_no_route_ever_returns_the_token(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        bodies = [client.put("/github-token", json={"token": TOKEN}, headers=h).text,
                  client.get("/github-token", headers=h).text,
                  client.delete("/github-token", headers=h).text]
        client.put("/github-token", json={"token": TOKEN}, headers=h)
        assert all(TOKEN not in b for b in bodies)
        assert TOKEN not in client.get("/openapi.json").text
        assert client.get("/github-token", headers=h).json().keys() == {"configured", "updated_at"}

    def test_it_is_stored_encrypted(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        client.put("/github-token", json={"token": TOKEN}, headers=h)
        rows = coordinator.control_plane.db.query("SELECT key, value FROM settings WHERE key LIKE 'github_token:%'")
        assert len(rows) == 1
        assert TOKEN not in rows[0]["value"] and "SECRETSECRET" not in rows[0]["value"]
        from gcon.transport import github_tokens
        org_id = rows[0]["key"].split(":", 1)[1]
        assert github_tokens.get(coordinator.control_plane, org_id) == TOKEN

    def test_without_the_key_it_cannot_be_read_back(self, env, monkeypatch, tmp_path):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        client.put("/github-token", json={"token": TOKEN}, headers=h)
        org_id = coordinator.control_plane.db.query("SELECT key FROM settings WHERE key LIKE 'github_token:%'")[0]["key"].split(":", 1)[1]
        monkeypatch.setenv("GCON_SECRETS_KEY", "z" * 43 + "=")
        from gcon.persistence import secret_box
        if hasattr(secret_box, "reset_cache"):
            secret_box.reset_cache()
        from gcon.transport import github_tokens
        assert github_tokens.get(coordinator.control_plane, org_id) is None

    @pytest.mark.parametrize("bad", ["", "short", "has a space in it 1234567890", "x" * 300, "tökén" * 6, "1234567890123456789012345", "not-a-github-token-at-all-1234", "abcdefghijklmnopqrstuvwxyz"])
    def test_a_badly_shaped_token_is_refused_and_not_echoed(self, env, bad):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = client.put("/github-token", json={"token": bad}, headers=h)
        assert r.status_code == 400 and (bad not in r.text or bad == "")
        assert client.get("/github-token", headers=h).json()["configured"] is False

    @pytest.mark.parametrize("good", ["github_pat_11ABCDEFG0abcdefghij_klmnopqrstuvwxyz0123456789", "ghp_" + "a" * 36, "gho_" + "b" * 36, "a1" * 20])
    def test_the_shapes_github_really_issues_are_accepted(self, env, good):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        assert client.put("/github-token", json={"token": good}, headers=h).status_code == 200

    def test_each_organization_has_its_own(self, env):
        client, _ = env
        a, b = signup(client, "Acme", "a@acme.example"), signup(client, "Beta", "b@beta.example")
        client.put("/github-token", json={"token": TOKEN}, headers=a)
        assert client.get("/github-token", headers=b).json()["configured"] is False
        client.delete("/github-token", headers=b)
        assert client.get("/github-token", headers=a).json()["configured"] is True

    def test_needs_a_key(self, env):
        client, _ = env
        for call in (client.get("/github-token"), client.put("/github-token", json={"token": TOKEN}), client.delete("/github-token")):
            assert call.status_code == 401


class TestSubmitWithGithub:
    def test_the_job_runs_the_fetched_bundle_and_records_the_commit(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        r = submit(client, h, github="acme/tools@main")
        assert r.status_code == 200, r.text
        assert r.json()["source"] == {"type": "github", "repo": "acme/tools", "ref": "main", "commit": COMMIT}
        job = coordinator.jobs[r.json()["job_id"]]
        assert len(job["code_bundle"]) == 64 and job["source"]["commit"] == COMMIT
        shown = client.get(f"/jobs/{r.json()['job_id']}", headers=h).json()
        assert shown["source"]["commit"] == COMMIT and shown["source"]["repo"] == "acme/tools"

    def test_the_worker_is_sent_the_bundle_hash_and_nothing_about_github(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        client.put("/github-token", json={"token": TOKEN}, headers=h)
        jid = submit(client, h, github="acme/tools@main").json()["job_id"]
        sent = json.dumps(coordinator._dispatch_metadata(coordinator.jobs[jid]))
        assert coordinator.jobs[jid]["code_bundle"] in sent
        assert "github" not in sent.lower() and "acme/tools" not in sent and TOKEN not in sent

    def test_the_source_survives_a_restart(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        jid = submit(client, h, github="acme/tools@main").json()["job_id"]
        spec = coordinator.control_plane.jobs.get_spec(jid)
        assert spec["source"]["commit"] == COMMIT and spec["code_bundle"] == coordinator.jobs[jid]["code_bundle"]

    def test_the_organizations_token_is_used_and_another_organizations_is_not(self, env, fetches):
        client, _ = env
        a, b = signup(client, "Acme", "a@acme.example"), signup(client, "Beta", "b@beta.example")
        client.put("/github-token", json={"token": TOKEN}, headers=a)
        submit(client, a, github="acme/tools@main")
        submit(client, b, github="beta/tools@main")
        assert [c["token"] for c in fetches] == [TOKEN, None]

    def test_no_token_means_an_anonymous_fetch(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        submit(client, h, github="octocat/Hello-World@master")
        assert fetches[0]["token"] is None

    def test_the_same_commit_twice_is_the_same_bundle(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        first = submit(client, h, github="acme/tools@main", client_reference="one").json()["job_id"]
        second = submit(client, h, github="acme/tools@main", client_reference="two", command="python train.py --x").json()["job_id"]
        assert coordinator.jobs[first]["code_bundle"] == coordinator.jobs[second]["code_bundle"]

    def test_a_replayed_idempotency_key_does_not_fetch_again(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        first = submit(client, {**h, "Idempotency-Key": "k1"}, github="acme/tools@main")
        again = submit(client, {**h, "Idempotency-Key": "k1"}, github="acme/tools@main")
        assert first.json()["job_id"] == again.json()["job_id"] and len(fetches) == 1
        assert again.json()["source"]["commit"] == COMMIT

    def test_a_different_ref_is_a_different_request_for_idempotency(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        assert submit(client, {**h, "Idempotency-Key": "k2"}, github="acme/tools@main").status_code == 200
        assert submit(client, {**h, "Idempotency-Key": "k2"}, github="acme/tools@dev").status_code == 422

    def test_both_sources_are_refused(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = submit(client, h, github="acme/tools@main", code_bundle="a" * 64)
        assert r.status_code == 400 and "not both" in r.json()["detail"] and not fetches

    def test_neither_source_is_refused_and_the_message_names_both_ways(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = submit(client, h)
        assert r.status_code == 400 and "github" in r.json()["detail"] and "code_bundle" in r.json()["detail"]

    @pytest.mark.parametrize("bad", ["acme/tools", "acme@main", "https://github.com/acme/tools@main", "acme/tools@-x", "a/b/c@d"])
    def test_a_badly_formed_source_is_refused_before_any_fetch(self, env, fetches, bad):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        r = submit(client, h, github=bad)
        assert r.status_code == 400 and not fetches and not coordinator.jobs

    @pytest.mark.parametrize("code,status", [("not_found", 400), ("unavailable", 502), ("timeout", 504), ("busy", 503)])
    def test_a_failed_fetch_creates_no_job_and_says_why(self, env, monkeypatch, code, status):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")

        def fail(*a, **k):
            raise github_source.SourceError(code, "A fixed, safe message.", status)
        monkeypatch.setattr(github_source, "fetch_bundle", fail)
        r = submit(client, h, github="acme/tools@main")
        assert r.status_code == status and r.json()["detail"] == "A fixed, safe message." and not coordinator.jobs

    def test_a_job_with_an_uploaded_bundle_has_no_source(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        import io
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("a.py", "1")
        up = client.post("/code-bundles", content=buf.getvalue(), headers={**h, "Content-Type": "application/octet-stream"}).json()
        r = submit(client, h, code_bundle=up["code_bundle"])
        assert r.status_code == 200 and r.json()["source"] is None and not fetches
        assert coordinator.jobs[r.json()["job_id"]]["source"] is None


class TestTokenNeverLeaks:
    def test_not_in_logs_events_job_records_or_webhook_payloads(self, env, fetches, caplog):
        client, coordinator = env
        caplog.set_level("DEBUG")
        h = signup(client, "Acme", "a@acme.example")
        client.put("/github-token", json={"token": TOKEN}, headers=h)
        r = submit(client, h, github="acme/tools@main", callback_url="https://example.com/hook")
        jid = r.json()["job_id"]
        everything = " ".join([
            caplog.text, json.dumps(coordinator.jobs[jid], default=str), r.text,
            client.get(f"/jobs/{jid}", headers=h).text, json.dumps(coordinator.control_plane.jobs.get_spec(jid), default=str),
            json.dumps([e if isinstance(e, dict) else str(e) for e in coordinator.event_bus.get_events()] if hasattr(coordinator.event_bus, "get_events") else [], default=str),
        ])
        assert TOKEN not in everything


class TestSignedReceiptProvenance:
    """source_commit (and, only if the customer chose, source_repo) in the signed proof, on top of code_bundle_hash."""

    def finish(self, client, coordinator, headers, **body):
        job_id = submit(client, headers, **body).json()["job_id"]
        job = coordinator.jobs[job_id]
        node_id = "node-1"
        coordinator.output_store.begin(job_id, node_id).commit()
        receipt = coordinator.verifier.create_receipt(
            job_id, node_id, {"status": "success", "runtime_seconds": 1.0, "stdout": "ok", "metrics": {}},
            coordinator.verifier.hash_data("python train.py"), coordinator.verifier.hash_data("ok"),
            **coordinator._bundle_receipt_fields(job_id, job, node_id),
        )
        coordinator.receive_receipt(job_id, receipt)
        with coordinator.jobs_lock:
            job["receipt_id"] = receipt["receipt_id"]
            job["status"] = "completed"
        return job_id, receipt

    def test_the_commit_is_signed_in_and_the_repository_name_is_not_by_default(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        job_id, receipt = self.finish(client, coordinator, h, github="acme/tools@main")
        proof = receipt["proof"]
        assert proof["source_commit"] == COMMIT and len(proof["source_commit"]) == 40
        assert "source_repo" not in proof and len(proof["code_bundle_hash"]) == 64   # the bundle stays the binding
        assert coordinator.verifier.validate_proof(proof)[0]
        assert not coordinator.verifier.validate_proof(dict(proof, source_commit="1" * 40))[0]
        shown = client.get(f"/receipts/{receipt['receipt_id']}", headers=h).json()["proof"]
        assert shown["source_commit"] == COMMIT and "source_repo" not in shown

    def test_the_repository_name_is_signed_in_only_when_the_customer_asks(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        _, receipt = self.finish(client, coordinator, h, github="acme/tools@main", include_repo_in_receipt=True)
        proof = receipt["proof"]
        assert proof["source_repo"] == "acme/tools" and proof["source_commit"] == COMMIT
        assert coordinator.verifier.validate_proof(proof)[0]
        assert not coordinator.verifier.validate_proof(dict(proof, source_repo="acme/other"))[0]
        shown = client.get(f"/receipts/{receipt['receipt_id']}", headers=h).json()["proof"]
        assert shown["source_repo"] == "acme/tools"

    def test_what_the_submitter_typed_never_reaches_the_proof(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        _, receipt = self.finish(client, coordinator, h, github="acme/tools@a-branch-name")
        assert "a-branch-name" not in json.dumps(receipt["proof"])

    @pytest.mark.parametrize("claimed", ["main", "abc123", "A" * 40, "g" * 40, "a" * 41, "", None, 5])
    def test_only_a_full_sha_is_ever_signed(self, env, claimed):
        _, coordinator = env
        job = {"code_bundle": "b" * 64, "source": {"type": "github", "repo": "acme/tools", "ref": "x", "commit": claimed,
                                                   "repo_in_receipt": True}}
        fields = coordinator._bundle_receipt_fields("j", job, "n")
        assert "source_commit" not in fields and "source_repo" not in fields
        if claimed is not None and isinstance(claimed, str):
            with pytest.raises(ValueError):
                coordinator.verifier.generate_execution_proof("j", "gpu", 1.0, "i", "o", source_commit=claimed)

    def test_a_source_that_is_not_github_adds_nothing(self, env):
        _, coordinator = env
        job = {"code_bundle": "b" * 64, "source": {"type": "somewhere", "repo": "x/y", "commit": COMMIT}}
        assert "source_commit" not in coordinator._bundle_receipt_fields("j", job, "n")

    def test_an_uploaded_bundle_gets_the_receipt_it_always_had_with_no_null_fields(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        buf = io_zip()
        digest = client.post("/code-bundles", content=buf, headers={**h, "Content-Type": "application/octet-stream"}).json()["code_bundle"]
        _, receipt = self.finish(client, coordinator, h, code_bundle=digest)
        proof = receipt["proof"]
        assert "source_commit" not in proof and "source_repo" not in proof and None not in proof.values()
        assert coordinator.verifier.validate_proof(proof)[0]

    def test_old_receipts_still_verify_and_removing_the_fields_from_a_new_one_is_caught(self, env, fetches):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        old = coordinator.verifier.create_receipt(
            "j", "n", {"status": "success", "runtime_seconds": 1.0, "stdout": "", "metrics": {}}, "i", "o",
            code_bundle_hash="c" * 64,
        )["proof"]                                                    # exactly the shape stage 1 made
        assert coordinator.verifier.validate_proof(old)[0]
        _, receipt = self.finish(client, coordinator, h, github="acme/tools@main")
        stripped = {k: v for k, v in receipt["proof"].items() if k != "source_commit"}
        assert not coordinator.verifier.validate_proof(stripped)[0]

    def test_include_repo_in_receipt_needs_github(self, env, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = submit(client, h, code_bundle="a" * 64, include_repo_in_receipt=True)
        assert r.status_code == 400 and "github" in r.json()["detail"]

    def test_the_choice_is_part_of_the_idempotency_fingerprint(self, env, fetches):
        client, _ = env
        h = {**signup(client, "Acme", "a@acme.example"), "Idempotency-Key": "k9"}
        assert submit(client, h, github="acme/tools@main").status_code == 200
        assert submit(client, h, github="acme/tools@main", include_repo_in_receipt=True).status_code == 422


def io_zip():
    import io
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("a.py", "1")
    return buf.getvalue()
