"""
The GCON GitHub App, through the public API:

  * /github-app, /github-app/start, /github-app/complete, DELETE /github-app;
  * a connection is accepted only from the user who started it, once, and only when the GitHub user who authorized
    really has the installation (and it belongs to this App, is not suspended, and is not another organization's);
  * a job naming `github` fetches with a short-lived token for that one repository when the App covers it, and
    otherwise exactly as before (saved personal token, or none).
GitHub itself is replaced by a stand-in (github_app._request).
"""
import base64
import json
import zipfile

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from tests.support.label_client import LabelClient as TestClient
from gcon.api.api_v1 import create_api_v1_app
from gcon.cluster import github_source
from gcon.cluster.coordinator import GCONCoordinator
from gcon.dashboard.presentation import PresentationLayer
from gcon.management.management_layer import ManagementLayer
from gcon.persistence.control_plane import ControlPlane
from gcon.transport import github_app

COMMIT = "0123456789abcdef0123456789abcdef01234567"
INSTALLATION = 4242
MINTED = "ghs_MINTEDMINTEDMINTEDMINTED123456"
PAT = "ghp_SECRETSECRETSECRETSECRET123456"


@pytest.fixture(scope="module")
def private_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture
def env(tmp_path, monkeypatch, private_key):
    pem = private_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    monkeypatch.setenv("GCON_SECRETS_KEY", "k" * 43 + "=")
    monkeypatch.setenv("GITHUB_APP_ID", "777")
    monkeypatch.setenv("GITHUB_APP_SLUG", "gcon-test")
    monkeypatch.setenv("GITHUB_APP_CLIENT_ID", "Iv1.client")
    monkeypatch.setenv("GITHUB_APP_CLIENT_SECRET", "client-secret")
    monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", pem.replace("\n", "\\n"))   # how a one-line env value carries a PEM
    coordinator = GCONCoordinator(control_plane=ControlPlane(path=str(tmp_path / "cp.db")))
    management = ManagementLayer(coordinator=coordinator, db_path=str(tmp_path / "mgmt.db"))
    coordinator.org_worker_gate_resolver = None
    coordinator.pause_scheduler()
    client = TestClient(create_api_v1_app(management, PresentationLayer(coordinator)))
    client.attach_code_bundle = False
    yield client, coordinator
    coordinator.shutdown()


class FakeGitHub:
    """Answers the few GitHub calls the App makes, and remembers them."""

    def __init__(self):
        self.calls = []
        self.user_installations = [{"id": INSTALLATION, "app_id": 777}]
        self.installation = {"id": INSTALLATION, "account": {"login": "acme"}, "repository_selection": "selected", "suspended_at": None}
        self.mint_status = 201
        self.code_ok = True
        self.slug = "gcon-test"
        self.app_ok = True

    def __call__(self, method, url, headers=None, json_body=None, form=None, timeout=15):
        self.calls.append((method, url, headers or {}, json_body, form))
        if url.endswith("/app") and method == "GET":
            return (200, {"id": 777, "slug": self.slug}) if self.app_ok else (401, {"message": "bad credentials"})
        if url.endswith("/login/oauth/access_token"):
            return (200, {"access_token": "ghu_USERTOKEN"}) if self.code_ok else (200, {"error": "bad_verification_code"})
        if url.endswith("/user"):
            return 200, {"login": "ann-gh"}
        if "/user/installations" in url:
            return 200, {"installations": self.user_installations}
        if "/applications/" in url and method == "DELETE":
            return 204, {}
        if url.endswith(f"/app/installations/{INSTALLATION}"):
            return 200, self.installation
        if url.endswith(f"/app/installations/{INSTALLATION}/access_tokens"):
            return (self.mint_status, {"token": MINTED}) if self.mint_status == 201 else (self.mint_status, {"message": "x"})
        return 404, {}

    def called(self, needle, method=None):
        return [c for c in self.calls if needle in c[1] and (method is None or c[0] == method)]


@pytest.fixture
def gh(monkeypatch):
    fake = FakeGitHub()
    monkeypatch.setattr(github_app, "_request", fake)
    return fake


@pytest.fixture
def fetches(monkeypatch):
    calls = []

    def fake_fetch(code_store, org_id, source, token):
        calls.append({"org": org_id, "source": source, "token": token})
        owner, repo, ref = github_source.parse(source)
        import io
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("train.py", "print(1)")
        stored = code_store.put(org_id, buf.getvalue())
        return {"code_bundle": stored["hash"], "repo": f"{owner}/{repo}", "ref": ref, "commit": COMMIT,
                "size": stored["size"], "files": stored["files"], "skipped": []}

    monkeypatch.setattr(github_source, "fetch_bundle", fake_fetch)
    return calls


def signup(client, org, email):
    r = client.post("/auth/signup", json={"org_name": org, "name": "Ann", "email": email, "password": "correct-horse-1"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['api_key']['secret']}"}


def connect(client, h, **over):
    assert client.post("/github-app/start", headers=h).status_code == 200
    body = {"code": "abc", "installation_id": INSTALLATION}
    body.update(over)
    return client.post("/github-app/complete", json=body, headers=h)


class TestAvailability:
    def test_not_configured_deployment(self, env, monkeypatch):
        client, _ = env
        monkeypatch.delenv("GITHUB_APP_ID")
        h = signup(client, "Acme", "a@acme.test")
        status = client.get("/github-app", headers=h).json()
        assert status["available"] is False and status["connected"] is False
        assert client.post("/github-app/start", headers=h).status_code == 503

    def test_status_before_connecting(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        assert client.get("/github-app", headers=h).json() == {
            "available": True, "connected": False, "account": None, "repository_selection": None, "connected_at": None}

    def test_needs_a_key(self, env, gh):
        client, _ = env
        assert client.get("/github-app").status_code == 401
        assert client.post("/github-app/start").status_code == 401


class TestConnecting:
    def test_start_returns_the_install_url(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        url = client.post("/github-app/start", headers=h).json()["install_url"]
        assert url.startswith("https://github.com/apps/gcon-test/installations/new?state=")

    @pytest.mark.parametrize("bad", ["https://github.com/apps/gcon.git", "github.com/apps/gcon", "gcon.git", "my app", ""])
    def test_a_slug_that_is_not_just_the_apps_name_is_refused_clearly(self, env, gh, monkeypatch, bad):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        monkeypatch.setenv("GITHUB_APP_SLUG", bad or " ")
        r = client.post("/github-app/start", headers=h)
        assert r.status_code in (502, 503)
        assert "github.com" not in r.text
        assert not bad.strip() or bad.strip() not in r.text

    def test_a_configured_slug_that_is_someone_elses_app_is_corrected(self, env, gh, monkeypatch, caplog):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        monkeypatch.setenv("GITHUB_APP_SLUG", "someone-elses-app")
        url = client.post("/github-app/start", headers=h).json()["install_url"]
        assert url.startswith("https://github.com/apps/gcon-test/installations/new?")
        assert "someone-elses-app" not in url
        assert "GITHUB_APP_SLUG" in caplog.text

    def test_credentials_github_rejects_stop_the_connection_before_anyone_is_sent_to_github(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        gh.app_ok = False
        r = client.post("/github-app/start", headers=h)
        assert r.status_code == 502 and "install" not in r.text

    def test_connect(self, env, gh):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.test")
        r = connect(client, h)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["connected"] is True and body["account"] == "acme" and body["repository_selection"] == "selected"
        assert client.get("/github-app", headers=h).json()["connected"] is True
        # the GitHub user's token was used and then discarded; nothing secret is in the stored record or the answers
        assert gh.called("/applications/", "DELETE")
        assert "ghu_USERTOKEN" not in json.dumps(body)
        for k, v in coordinator.control_plane.settings.__dict__.items():
            assert "ghu_USERTOKEN" not in repr(v)

    def test_complete_without_start_is_refused(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        r = client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION}, headers=h)
        assert r.status_code == 400
        assert not gh.called("/login/oauth/access_token")        # GitHub is not even asked

    def test_one_attempt_per_start(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        assert connect(client, h).status_code == 200
        again = client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION}, headers=h)
        assert again.status_code == 400

    def test_expired_start(self, env, gh, monkeypatch):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        client.post("/github-app/start", headers=h)
        real = github_app.time.time
        monkeypatch.setattr(github_app.time, "time", lambda: real() + github_app.PENDING_SECONDS + 5)
        r = client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION}, headers=h)
        assert r.status_code == 400

    def test_a_state_that_comes_back_must_match(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        r = connect(client, h, state="x.1.deadbeef")
        assert r.status_code == 400
        assert client.get("/github-app", headers=h).json()["connected"] is False

    def test_the_state_from_the_install_url_is_accepted(self, env, gh):
        from urllib.parse import urlparse, parse_qs
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        url = client.post("/github-app/start", headers=h).json()["install_url"]
        state = parse_qs(urlparse(url).query)["state"][0]
        r = client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION, "state": state}, headers=h)
        assert r.status_code == 200, r.text

    def test_another_users_state_is_refused(self, env, gh):
        from urllib.parse import urlparse, parse_qs
        client, _ = env
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        state = parse_qs(urlparse(client.post("/github-app/start", headers=h1).json()["install_url"]).query)["state"][0]
        client.post("/github-app/start", headers=h2)
        r = client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION, "state": state}, headers=h2)
        assert r.status_code == 400
        assert client.get("/github-app", headers=h2).json()["connected"] is False

    def test_github_user_without_that_installation(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        gh.user_installations = [{"id": 1, "app_id": 777}]
        r = connect(client, h)
        assert r.status_code == 403
        assert client.get("/github-app", headers=h).json()["connected"] is False

    def test_installation_of_another_app_is_refused(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        gh.user_installations = [{"id": INSTALLATION, "app_id": 999}]
        assert connect(client, h).status_code == 403

    def test_bad_code(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        gh.code_ok = False
        assert connect(client, h).status_code == 400

    def test_suspended_installation(self, env, gh):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        gh.installation["suspended_at"] = "2026-12-01T00:00:00Z"
        assert connect(client, h).status_code == 400

    def test_an_installation_belongs_to_one_organization(self, env, gh):
        client, _ = env
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        assert connect(client, h1).status_code == 200
        r = connect(client, h2)
        assert r.status_code == 409
        assert client.get("/github-app", headers=h2).json()["connected"] is False
        assert client.get("/github-app", headers=h1).json()["connected"] is True

    def test_disconnect_frees_the_installation(self, env, gh):
        client, _ = env
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        connect(client, h1)
        assert client.delete("/github-app", headers=h1).json()["connected"] is False
        assert connect(client, h2).status_code == 200


class TestJobsUseTheApp:
    def _submit(self, client, h, source):
        return client.post("/jobs", json={"command": "python train.py", "github": source}, headers=h)

    def test_connected_repo_gets_a_repo_scoped_token(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        connect(client, h)
        r = self._submit(client, h, "acme/tools@main")
        assert r.status_code in (200, 201, 202), r.text
        assert fetches[-1]["token"] == MINTED
        mint = gh.called("/access_tokens", "POST")[-1]
        assert mint[3] == {"repositories": ["tools"], "permissions": {"contents": "read"}}
        assert "ghs_" not in r.text

    def test_the_app_token_wins_over_a_saved_personal_token(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        client.put("/github-token", json={"token": PAT}, headers=h)
        connect(client, h)
        self._submit(client, h, "acme/tools@main")
        assert fetches[-1]["token"] == MINTED

    def test_another_owner_falls_back_to_the_personal_token(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        client.put("/github-token", json={"token": PAT}, headers=h)
        connect(client, h)
        self._submit(client, h, "someone-else/lib@main")
        assert fetches[-1]["token"] == PAT
        assert not gh.called("/access_tokens", "POST")

    def test_repo_not_given_to_the_app_falls_back(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        client.put("/github-token", json={"token": PAT}, headers=h)
        connect(client, h)
        gh.mint_status = 422
        self._submit(client, h, "acme/other@main")
        assert fetches[-1]["token"] == PAT

    def test_not_connected_behaves_exactly_as_before(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        self._submit(client, h, "acme/tools@main")
        assert fetches[-1]["token"] is None
        assert not gh.calls

    def test_github_broken_is_a_clear_error_not_a_silent_fallback(self, env, gh, fetches):
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        connect(client, h)
        gh.mint_status = 500
        r = self._submit(client, h, "acme/tools@main")
        assert r.status_code == 502
        assert not fetches

    def test_other_organizations_connection_is_not_used(self, env, gh, fetches):
        client, _ = env
        h1 = signup(client, "Acme", "a@acme.test")
        h2 = signup(client, "Beta", "b@beta.test")
        connect(client, h1)
        self._submit(client, h2, "acme/tools@main")
        assert fetches[-1]["token"] is None


class TestVisibility:
    def test_an_unreachable_github_is_logged_with_where_and_why_but_no_secrets(self, env, monkeypatch, caplog):
        import urllib.error
        def refuse(request, timeout=None):
            raise urllib.error.URLError("timed out")
        monkeypatch.setattr(github_app.urllib.request, "urlopen", refuse)
        with pytest.raises(github_app.GitHubAppError) as e:
            github_app._request("GET", "https://api.github.com/app?x=secretquery", headers={"Authorization": "Bearer SECRETJWT"})
        assert e.value.code == "unreachable"
        assert "api.github.com/app" in caplog.text and "URLError" in caplog.text
        assert "SECRETJWT" not in caplog.text and "secretquery" not in caplog.text

    def test_the_steps_of_a_connection_are_logged(self, env, gh, caplog):
        import logging
        caplog.set_level(logging.INFO)
        client, _ = env
        h = signup(client, "Acme", "a@acme.test")
        connect(client, h)
        assert "connection started" in caplog.text
        assert "GitHub App: start succeeded" in caplog.text and "GitHub App: complete succeeded" in caplog.text
        client.post("/github-app/complete", json={"code": "abc", "installation_id": INSTALLATION}, headers=h)
        assert "was refused (start_required)" in caplog.text
        assert "ghu_USERTOKEN" not in caplog.text and "client-secret" not in caplog.text


class TestJwt:
    def test_it_is_a_valid_rs256_token_for_the_app(self, env, private_key):
        import time
        token = github_app.app_jwt(now=1_000_000)
        header, claims, signature = token.split(".")
        pad = lambda s: s + "=" * (-len(s) % 4)
        assert json.loads(base64.urlsafe_b64decode(pad(header))) == {"alg": "RS256", "typ": "JWT"}
        c = json.loads(base64.urlsafe_b64decode(pad(claims)))
        assert c["iss"] == "777" and c["exp"] - c["iat"] == 600 and c["exp"] > 1_000_000
        private_key.public_key().verify(
            base64.urlsafe_b64decode(pad(signature)), f"{header}.{claims}".encode(), padding.PKCS1v15(), hashes.SHA256())

    def test_the_key_works_with_its_line_breaks_lost_or_escaped(self, env, private_key, monkeypatch):
        pem = private_key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
        for form in (pem, pem.replace("\n", " ").strip(), pem.replace("\n", "\\n"), "  " + pem.replace("\n", "\r\n") + "  "):
            monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", form)
            token = github_app.app_jwt(now=1_000_000)
            header, claims, signature = token.split(".")
            pad = lambda x: x + "=" * (-len(x) % 4)
            private_key.public_key().verify(base64.urlsafe_b64decode(pad(signature)), f"{header}.{claims}".encode(),
                                            padding.PKCS1v15(), hashes.SHA256())

    def test_pasting_the_fingerprint_instead_of_the_key_is_explained_in_the_log(self, env, monkeypatch, caplog):
        monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", "SHA256:8ACMsJwCIxgQLMJUSqhF610GH01ZFRLsBuSXKF1JBjc=")
        with pytest.raises(github_app.GitHubAppError) as e:
            github_app.app_jwt()
        assert e.value.status == 502
        assert "fingerprint" in caplog.text and "8ACMsJw" not in caplog.text and "8ACMsJw" not in e.value.message

    def test_a_broken_key_is_a_clean_error(self, env, monkeypatch):
        monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", "not a key")
        with pytest.raises(github_app.GitHubAppError) as e:
            github_app.app_jwt()
        assert e.value.status == 502 and "not a key" not in e.value.message
