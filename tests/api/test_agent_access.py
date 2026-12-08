"""
AI-agent access (the hosted MCP server), end to end through the real coordinator app:

  * discovery, dynamic registration (only claude.ai/claude.com and loopback redirects), PKCE authorize, consent by a
    signed-in GCON user, code -> tokens, refresh rotation;
  * the five tools (and only those) work through /mcp as that user, and see nothing of any other organization;
  * revoking a connection ends the agent at once and leaves the person's own API keys alone;
  * the output cap, cancel idempotency, and what an agent can never do.
"""
import base64
import hashlib
import io
import json
import secrets
import zipfile
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from gcon.cluster import github_source
from gcon.cluster.coordinator import GCONCoordinator
from gcon.dashboard.presentation import PresentationLayer
from gcon.dashboard.web_server import WebServer
from gcon.persistence.control_plane import ControlPlane

REDIRECT = "https://claude.ai/api/mcp/auth_callback"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
MCP_HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def stack(tmp_path, monkeypatch):
    monkeypatch.setenv("GCON_DB_PATH", str(tmp_path / "gcon.db"))
    monkeypatch.setenv("GCON_OWNER_PASSWORD", "owner-pw-123")
    monkeypatch.setenv("GCON_SECRETS_KEY", "k" * 43 + "=")
    monkeypatch.setenv("GCON_PUBLIC_URL", "https://gcon.test")
    monkeypatch.setenv("GCON_AGENT_CONSENT_URL", "https://site.test/connect-agent")
    coordinator = GCONCoordinator(control_plane=ControlPlane(path=str(tmp_path / "cp.db")))
    server = WebServer(PresentationLayer(coordinator))
    coordinator.org_worker_gate_resolver = None
    coordinator.pause_scheduler()

    def fake_fetch(code_store, org_id, source, token):
        owner, repo, ref = github_source.parse(source)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("train.py", "print(1)")
        stored = code_store.put(org_id, buf.getvalue())
        return {"code_bundle": stored["hash"], "repo": f"{owner}/{repo}", "ref": ref, "commit": COMMIT,
                "size": stored["size"], "files": stored["files"], "skipped": []}

    monkeypatch.setattr(github_source, "fetch_bundle", fake_fetch)
    with TestClient(server.app, base_url="https://gcon.test", follow_redirects=False) as client:
        yield client, coordinator, server
    coordinator.shutdown()


def signup(client, org, email):
    r = client.post("/api/v1/auth/signup", json={"org_name": org, "name": "Ann", "email": email, "password": "correct-horse-1"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['api_key']['secret']}"}


def pkce():
    verifier = secrets.token_urlsafe(48)
    return verifier, base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()


def register(client, redirect=REDIRECT):
    return client.post("/register", json={
        "client_name": "Claude", "redirect_uris": [redirect], "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"], "scope": "gcon.jobs",
    })


def connect(client, user_headers, approve=True, redirect=REDIRECT):
    """The whole sign-in: returns (token response json, client_id, request_id)."""
    client_id = register(client, redirect).json()["client_id"]
    verifier, challenge = pkce()
    r = client.get("/authorize", params={
        "client_id": client_id, "redirect_uri": redirect, "response_type": "code", "code_challenge": challenge,
        "code_challenge_method": "S256", "state": "st-1", "scope": "gcon.jobs", "resource": "https://gcon.test/mcp",
    })
    assert r.status_code == 302, r.text
    where = urlsplit(r.headers["location"])
    assert f"{where.scheme}://{where.netloc}{where.path}" == "https://site.test/connect-agent"
    request_id = parse_qs(where.query)["request"][0]
    answer = client.post(f"/api/v1/agent/consent/{request_id}", json={"approve": approve}, headers=user_headers)
    assert answer.status_code == 200, answer.text
    back = urlsplit(answer.json()["redirect_url"])
    query = parse_qs(back.query)
    assert f"{back.scheme}://{back.netloc}{back.path}" == redirect and query["state"] == ["st-1"]
    if not approve:
        assert query["error"] == ["access_denied"]
        return None, client_id, request_id
    token = client.post("/token", data={
        "grant_type": "authorization_code", "code": query["code"][0], "redirect_uri": redirect, "client_id": client_id,
        "code_verifier": verifier, "resource": "https://gcon.test/mcp",
    })
    assert token.status_code == 200, token.text
    return token.json(), client_id, request_id


def rpc(client, token, method, params=None, id_=1):
    headers = dict(MCP_HEADERS)
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return client.post("/mcp", headers=headers, json={"jsonrpc": "2.0", "id": id_, "method": method, "params": params or {}})


def call(client, token, name, **arguments):
    r = rpc(client, token, "tools/call", {"name": name, "arguments": arguments})
    assert r.status_code == 200, r.text
    result = r.json()["result"]
    text = "".join(c.get("text", "") for c in result.get("content", []))
    if result.get("isError"):
        return {"error": text}
    return json.loads(text) if text.startswith(("{", "[")) else {"text": text}


class TestDiscoveryAndRegistration:
    def test_off_when_not_configured(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_DB_PATH", str(tmp_path / "gcon.db"))
        monkeypatch.setenv("GCON_OWNER_PASSWORD", "owner-pw-123")
        monkeypatch.delenv("GCON_PUBLIC_URL", raising=False)
        monkeypatch.delenv("RAILWAY_PUBLIC_DOMAIN", raising=False)
        monkeypatch.delenv("GCON_AGENT_CONSENT_URL", raising=False)
        coordinator = GCONCoordinator(control_plane=ControlPlane(path=str(tmp_path / "cp.db")))
        server = WebServer(PresentationLayer(coordinator))
        with TestClient(server.app, base_url="https://gcon.test") as client:
            assert client.post("/mcp", json={}).status_code == 404
            assert client.get("/.well-known/oauth-authorization-server").status_code == 404
        coordinator.shutdown()

    def test_unknown_paths_are_still_answered_as_before(self, stack):
        client, _, _ = stack
        r = client.get("/definitely-not-a-route")
        assert r.status_code == 404 and r.json() == {"detail": "Not Found"}

    def test_metadata(self, stack):
        client, _, _ = stack
        meta = client.get("/.well-known/oauth-authorization-server").json()
        assert meta["issuer"].rstrip("/") == "https://gcon.test"
        assert meta["authorization_endpoint"] == "https://gcon.test/authorize"
        assert "S256" in meta["code_challenge_methods_supported"]
        resource = client.get("/.well-known/oauth-protected-resource/mcp").json()
        assert resource["resource"].rstrip("/") == "https://gcon.test/mcp"

    def test_mcp_without_a_token_points_at_the_metadata(self, stack):
        client, _, _ = stack
        r = rpc(client, None, "tools/list")
        assert r.status_code == 401
        assert "resource_metadata" in r.headers.get("www-authenticate", "")

    def test_registration_accepts_claude_and_loopback_only(self, stack):
        client, _, _ = stack
        assert register(client).status_code == 201
        assert register(client, "http://localhost:6274/callback").status_code == 201
        assert register(client, "https://evil.example/callback").status_code == 400
        assert register(client, "http://evil.example/callback").status_code == 400

    def test_chatgpt_addresses_are_accepted_and_lookalikes_are_not(self, stack):
        client, _, _ = stack
        assert register(client, "https://chatgpt.com/connector_platform_oauth_redirect").status_code == 201
        assert register(client, "https://chatgpt.com/connector/oauth/abc123_DEF-9").status_code == 201
        for bad in ("https://chatgpt.com.evil.example/connector/oauth/abc", "https://evilchatgpt.com/connector/oauth/abc",
                    "https://chatgpt.com/connector/oauth/a/b", "https://chatgpt.com/connector/oauth/",
                    "https://chatgpt.com/connector/oauth/a?x=1", "https://chatgpt.com/other", "http://chatgpt.com/connector/oauth/abc"):
            assert register(client, bad).status_code == 400, bad

    def test_more_assistants_can_be_added_with_the_setting(self, stack, monkeypatch):
        client, _, _ = stack
        assert register(client, "https://assistant.example/oauth/cb").status_code == 400
        monkeypatch.setenv("GCON_MCP_REDIRECT_URIS", "https://assistant.example/oauth/cb, https://other.example/connect/*")
        assert register(client, "https://assistant.example/oauth/cb").status_code == 201
        assert register(client, "https://other.example/connect/abc").status_code == 201
        assert register(client, "https://other.example/connect/abc/def").status_code == 400


class TestConsent:
    def test_describe_then_approve(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        client_id = register(client).json()["client_id"]
        _, challenge = pkce()
        r = client.get("/authorize", params={"client_id": client_id, "redirect_uri": REDIRECT, "response_type": "code",
                                              "code_challenge": challenge, "code_challenge_method": "S256", "state": "s"})
        rid = parse_qs(urlsplit(r.headers["location"]).query)["request"][0]
        info = client.get(f"/api/v1/agent/consent/{rid}", headers=h).json()
        assert info["client_name"] == "Claude" and info["redirect_host"] == "claude.ai"
        assert any("API keys" in c for c in info["cannot"])
        assert any("receipts" in c and "workers" in c for c in info["can"])        # what get_receipt and get_capacity show

    def test_consent_needs_a_signed_in_user(self, stack):
        client, _, _ = stack
        assert client.get("/api/v1/agent/consent/x").status_code == 401
        assert client.post("/api/v1/agent/consent/x", json={"approve": True}).status_code == 401

    def test_denied(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token, _, _ = connect(client, h, approve=False)
        assert token is None
        assert client.get("/api/v1/agent/grants", headers=h).json() == []

    def test_a_request_is_answered_once(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        _, _, request_id = connect(client, h)
        again = client.post(f"/api/v1/agent/consent/{request_id}", json={"approve": True}, headers=h)
        assert again.status_code == 404
        assert len(client.get("/api/v1/agent/grants", headers=h).json()) == 1

    def test_code_is_single_use_and_bound_to_the_verifier(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        client_id = register(client).json()["client_id"]
        verifier, challenge = pkce()
        r = client.get("/authorize", params={"client_id": client_id, "redirect_uri": REDIRECT, "response_type": "code",
                                              "code_challenge": challenge, "code_challenge_method": "S256", "state": "s"})
        rid = parse_qs(urlsplit(r.headers["location"]).query)["request"][0]
        code = parse_qs(urlsplit(client.post(f"/api/v1/agent/consent/{rid}", json={"approve": True}, headers=h)
                                 .json()["redirect_url"]).query)["code"][0]
        data = {"grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT, "client_id": client_id}
        assert client.post("/token", data={**data, "code_verifier": "x" * 50}).status_code == 400
        assert client.post("/token", data={**data, "code_verifier": verifier}).status_code == 200
        assert client.post("/token", data={**data, "code_verifier": verifier}).status_code == 400


class TestTools:
    def test_exactly_these_tools(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        names = {t["name"] for t in rpc(client, token, "tools/list").json()["result"]["tools"]}
        assert names == {"submit_job", "job_status", "wait_for_job", "list_jobs", "read_job_output", "cancel_job",
                         "get_receipt", "get_capacity"}

    def test_reads_are_marked_read_only_and_starting_or_stopping_work_is_not(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        tools = {t["name"]: t.get("annotations") or {} for t in rpc(client, token, "tools/list").json()["result"]["tools"]}
        for name in ("job_status", "wait_for_job", "list_jobs", "read_job_output", "get_receipt", "get_capacity"):
            assert tools[name].get("readOnlyHint") is True, name
        assert tools["submit_job"].get("readOnlyHint") is False
        assert tools["cancel_job"].get("readOnlyHint") is False and tools["cancel_job"].get("destructiveHint") is True

    def test_get_capacity_and_wait_for_job_work_through_the_real_server(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        capacity = call(client, token, "get_capacity")
        assert capacity["workers"] == [] and capacity["summary"]["idle_and_usable"] == 0
        assert "plan" in capacity
        job = call(client, token, "submit_job", command="python train.py", github="acme/tools@main")
        waited = call(client, token, "wait_for_job", job_id=job["job_id"], max_seconds=1)
        assert waited["job_id"] == job["job_id"] and waited["done"] is False        # the scheduler is paused here
        assert "error" in call(client, token, "get_receipt", receipt_id="no-such-receipt")

    def test_verify_replicas_must_be_a_number_of_two_or_more(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        out = call(client, token, "submit_job", command="python train.py", github="acme/tools@main", verify_replicas=1)
        assert "error" in out and "2 or more" in out["error"]

    def test_submit_status_list_cancel_as_the_user(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        job = call(client, token, "submit_job", command="python train.py", github="acme/tools@main", idempotency_key="k-1")
        assert job.get("job_id"), job
        again = call(client, token, "submit_job", command="python train.py", github="acme/tools@main", idempotency_key="k-1")
        assert again["job_id"] == job["job_id"]                        # the same key makes the same job
        status = call(client, token, "job_status", job_id=job["job_id"])
        assert status["job_id"] == job["job_id"] and "org_id" not in status and "created_by" not in status
        assert [j["job_id"] for j in call(client, token, "list_jobs")["jobs"]] == [job["job_id"]]
        # the same job is the person's own: visible with their normal key too
        assert client.get(f"/api/v1/jobs/{job['job_id']}", headers=h).status_code == 200
        first = call(client, token, "cancel_job", job_id=job["job_id"])
        second = call(client, token, "cancel_job", job_id=job["job_id"])
        assert first["cancelled"] is True and second["cancelled"] is True and "already" in second["note"]

    def test_a_bad_submit_is_a_tool_error_not_a_crash(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        out = call(client, token, "submit_job", command="python train.py")      # no code at all
        assert "error" in out and "code" in out["error"].lower()
        out = call(client, token, "submit_job", command="python train.py", github="not a repo")
        assert "error" in out

    def test_other_organizations_jobs_are_invisible(self, stack):
        client, _, _ = stack
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        t1 = connect(client, h1)[0]["access_token"]
        t2 = connect(client, h2)[0]["access_token"]
        job = call(client, t1, "submit_job", command="python train.py", github="acme/tools@main")
        assert "error" in call(client, t2, "job_status", job_id=job["job_id"])
        assert "error" in call(client, t2, "cancel_job", job_id=job["job_id"])
        assert "error" in call(client, t2, "read_job_output", job_id=job["job_id"])
        assert call(client, t2, "list_jobs")["jobs"] == []
        assert call(client, t1, "job_status", job_id=job["job_id"])["status"] != "cancelled"

    def test_unknown_tools_such_as_key_management_do_not_exist(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        for name in ("create_api_key", "put_github_token", "delete_account", "get_billing"):
            r = rpc(client, token, "tools/call", {"name": name, "arguments": {}}).json()
            assert "error" in r or r["result"].get("isError")

    def test_the_agent_token_is_not_an_api_key(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        for path in ("/api/v1/jobs", "/api/v1/github-token", "/api/v1/agent/grants"):
            assert client.get(path, headers={"Authorization": f"Bearer {token}"}).status_code == 401


class TestRevocationAndRefresh:
    def test_revoking_ends_the_agent_and_only_the_agent(self, stack):
        client, coordinator, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        tokens, client_id, _ = connect(client, h)
        grants = client.get("/api/v1/agent/grants", headers=h).json()
        assert len(grants) == 1 and grants[0]["client_name"] == "Claude" and grants[0]["active"] is True
        assert "error" not in call(client, tokens["access_token"], "list_jobs")
        r = client.delete(f"/api/v1/agent/grants/{grants[0]['grant_id']}", headers=h)
        assert r.status_code == 200
        assert rpc(client, tokens["access_token"], "tools/list").status_code == 401
        refreshed = client.post("/token", data={"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"],
                                                 "client_id": client_id})
        assert refreshed.status_code == 400
        assert client.get("/api/v1/jobs", headers=h).status_code == 200          # the person's own key still works
        assert client.get("/api/v1/agent/grants", headers=h).json()[0]["active"] is False

    def test_someone_elses_grant_cannot_be_revoked(self, stack):
        client, _, _ = stack
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        t1 = connect(client, h1)[0]["access_token"]
        grant = client.get("/api/v1/agent/grants", headers=h1).json()[0]["grant_id"]
        assert client.delete(f"/api/v1/agent/grants/{grant}", headers=h2).status_code == 404
        assert "error" not in call(client, t1, "list_jobs")
        assert client.get("/api/v1/agent/grants", headers=h2).json() == []

    def test_revoking_the_backing_key_in_the_api_key_list_also_ends_it(self, stack):
        client, coordinator, server = stack
        h = signup(client, "Acme", "a@acme.test")
        token = connect(client, h)[0]["access_token"]
        keys = client.get("/api/v1/auth/api-keys", headers=h).json()
        agent_key = next(k for k in keys if k["name"].startswith("Agent: "))
        assert client.delete(f"/api/v1/auth/api-keys/{agent_key['key_id']}", headers=h).status_code in (200, 204)
        assert "error" in call(client, token, "list_jobs")

    def test_refresh_rotates(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        tokens, client_id, _ = connect(client, h)
        r = client.post("/token", data={"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id})
        assert r.status_code == 200, r.text
        fresh = r.json()
        assert fresh["refresh_token"] != tokens["refresh_token"]
        assert "error" not in call(client, fresh["access_token"], "list_jobs")
        old = client.post("/token", data={"grant_type": "refresh_token", "refresh_token": tokens["refresh_token"], "client_id": client_id})
        assert old.status_code == 400

    def test_every_step_is_audited_and_no_secret_is_stored(self, stack):
        client, coordinator, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        tokens = connect(client, h)[0]
        call(client, tokens["access_token"], "list_jobs")
        org = next(iter({g["org_id"] for g in [coordinator.control_plane.agent_access.get_grant(
            client.get("/api/v1/agent/grants", headers=h).json()[0]["grant_id"])]}))
        events = {e["event"] for e in coordinator.control_plane.agent_access.list_audit(org)}
        assert {"grant_created", "tool:list_jobs"} <= events
        db = coordinator.control_plane.db
        dump = json.dumps([dict(r) for t in ("agent_secrets", "agent_grants", "agent_audit", "agent_clients")
                           for r in db.query(f"SELECT * FROM {t}")])
        assert tokens["access_token"] not in dump and tokens["refresh_token"] not in dump
        assert h["Authorization"].split()[1] not in dump


class TestOutputCap:
    """The cap and the continuation, with the API replaced by a stand-in that serves one file."""

    class Fake:
        def __init__(self, data):
            self.data = data
            self.status_code = 200

    def _tools(self, data: bytes):
        import httpx2
        from gcon.agent_access import tools as t

        class Service:
            def backing_secret(self, grant): return "secret"
            def note_use(self, *a, **k): pass

        tools = t.AgentTools(Service(), None)
        tools._grant = lambda: "grant"

        async def api(grant, method, path, **kwargs):
            rng = kwargs.get("headers", {}).get("Range")
            if rng:
                lo, hi = (int(x) for x in rng.split("=")[1].split("-"))
                if lo >= len(data):
                    return httpx2.Response(416)
                piece = data[lo:hi + 1]
                return httpx2.Response(206, content=piece, headers={"content-range": f"bytes {lo}-{lo + len(piece) - 1}/{len(data)}"})
            return httpx2.Response(200, json=[{"path": "out.txt", "size": len(data)}])

        tools._api = api
        return tools

    @pytest.mark.anyio
    async def test_a_large_file_comes_in_capped_pieces(self):
        from gcon.agent_access import tools as t
        data = (b"0123456789" * 20000)[:150_000]
        tools = self._tools(data)
        first = await tools.read_job_output("job_1", file="out.txt")
        assert first["returned_bytes"] == t.HARD_MAX_OUTPUT_BYTES == 65536
        assert first["total_bytes"] == 150_000 and first["next_offset"] == 65536
        second = await tools.read_job_output("job_1", file="out.txt", offset=first["next_offset"])
        third = await tools.read_job_output("job_1", file="out.txt", offset=second["next_offset"])
        assert third["next_offset"] is None and third["returned_bytes"] == 150_000 - 2 * 65536
        assert (first["content"] + second["content"] + third["content"]).encode() == data
        assert (await tools.read_job_output("job_1", file="out.txt", offset=999_999))["content"] == ""

    @pytest.mark.anyio
    async def test_the_cap_cannot_be_raised_by_configuration(self, monkeypatch):
        from gcon.agent_access import tools as t
        monkeypatch.setenv("GCON_MCP_MAX_OUTPUT_BYTES", "10000000")
        assert t.max_output_bytes() == 65536
        monkeypatch.setenv("GCON_MCP_MAX_OUTPUT_BYTES", "5")
        assert t.max_output_bytes() == 1024

    @pytest.mark.anyio
    async def test_binary_files_are_not_dumped(self):
        tools = self._tools(b"\x00\x01\x02" * 100)
        out = await tools.read_job_output("job_1", file="out.txt")
        assert out["binary"] is True and "content" not in out

    def test_long_job_output_text_is_cut(self):
        from gcon.agent_access import tools as t
        view = t._job_view({"job_id": "j", "status": "completed", "output": "x" * 200_000, "org_id": "o"}, t.max_output_bytes(), True)
        assert len(view["output"]) == 65536 and view["output_truncated"] is True and "org_id" not in view


class TestIssuerInTheRedirect:
    """RFC 9207: the redirect back to the assistant names the issuer, written exactly as the metadata writes it. Gemini
    CLI rejects a response without it; a client that does not know the parameter ignores it."""

    def _redirect(self, client, user_headers, approve):
        client_id = register(client).json()["client_id"]
        verifier, challenge = pkce()
        r = client.get("/authorize", params={
            "client_id": client_id, "redirect_uri": REDIRECT, "response_type": "code", "code_challenge": challenge,
            "code_challenge_method": "S256", "state": "st-1", "scope": "gcon.jobs", "resource": "https://gcon.test/mcp",
        })
        request_id = parse_qs(urlsplit(r.headers["location"]).query)["request"][0]
        answer = client.post(f"/api/v1/agent/consent/{request_id}", json={"approve": approve}, headers=user_headers)
        assert answer.status_code == 200, answer.text
        return parse_qs(urlsplit(answer.json()["redirect_url"]).query)

    def test_an_approval_and_a_refusal_both_carry_the_metadata_issuer(self, stack):
        client, _, _ = stack
        h = signup(client, "Acme", "a@acme.test")
        issuer = client.get("/.well-known/oauth-authorization-server").json()["issuer"]
        approved = self._redirect(client, h, True)
        refused = self._redirect(client, h, False)
        assert approved["iss"] == [issuer] and refused["iss"] == [issuer]
        assert "code" in approved and refused["error"] == ["access_denied"]
