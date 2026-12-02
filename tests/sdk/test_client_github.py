"""SDK: submit_job(github=...) and the write-only GitHub token methods, against a real uvicorn server."""
import io
import zipfile

import pytest

from gcon.cluster import github_source
from gcon_sdk import GconAPIError

from tests.sdk.test_client_new_methods import (  # noqa: F401  (live_server is a fixture)
    _signup_and_client,
    live_server,
)

TOKEN = "ghp_SECRETSECRETSECRETSECRET123456"
COMMIT = "0123456789abcdef0123456789abcdef01234567"


@pytest.fixture
def fake_fetch(monkeypatch):
    calls = []

    def fetch(code_store, org_id, source, token):
        calls.append((source, token))
        owner, repo, ref = github_source.parse(source)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("main.py", "print(1)")
        stored = code_store.put(org_id, buf.getvalue())
        return {"code_bundle": stored["hash"], "repo": f"{owner}/{repo}", "ref": ref, "commit": COMMIT,
                "size": stored["size"], "files": stored["files"], "skipped": []}

    monkeypatch.setattr(github_source, "fetch_bundle", fetch)
    return calls


def test_submit_job_github_runs_the_repository_and_reports_the_commit(live_server, fake_fetch):
    client, _ = _signup_and_client(live_server)
    res = client.submit_job("gh-1", "python main.py", github="acme/tools@main")
    assert res["source"] == {"type": "github", "repo": "acme/tools", "ref": "main", "commit": COMMIT}
    assert client.get_job(res["job_id"])["source"]["commit"] == COMMIT
    assert fake_fetch == [("acme/tools@main", None)]


def test_a_job_with_both_sources_or_neither_is_a_400(live_server, fake_fetch):
    client, _ = _signup_and_client(live_server)
    for kwargs in ({"github": "acme/tools@main", "code_bundle": "a" * 64}, {}):
        with pytest.raises(GconAPIError) as e:
            client.submit_job("gh-2", "python main.py", **kwargs)
        assert e.value.status_code == 400


def test_the_token_can_be_set_checked_and_deleted_but_never_read(live_server, fake_fetch):
    client, _ = _signup_and_client(live_server)
    assert client.github_token_status() == {"configured": False, "updated_at": None}
    saved = client.set_github_token(TOKEN)
    assert saved["configured"] is True and TOKEN not in str(saved)
    assert TOKEN not in str(client.github_token_status())
    client.submit_job("gh-3", "python main.py", github="acme/tools@main")
    assert fake_fetch[-1][1] == TOKEN                       # the coordinator used it for the fetch ...
    assert client.delete_github_token()["configured"] is False
    assert client.github_token_status()["configured"] is False


def test_a_badly_shaped_token_is_a_400_that_does_not_echo_it(live_server):
    client, _ = _signup_and_client(live_server)
    with pytest.raises(GconAPIError) as e:
        client.set_github_token("nope")
    assert e.value.status_code == 400 and "nope" not in str(e.value)


def test_include_repo_in_receipt_is_a_400_without_github(live_server, fake_fetch):
    client, _ = _signup_and_client(live_server)
    with pytest.raises(GconAPIError) as e:
        client.submit_job("gh-4", "python main.py", code_bundle="a" * 64, include_repo_in_receipt=True)
    assert e.value.status_code == 400


def test_include_repo_in_receipt_is_accepted_with_github(live_server, fake_fetch):
    client, _ = _signup_and_client(live_server)
    res = client.submit_job("gh-5", "python main.py", github="acme/tools@main", include_repo_in_receipt=True)
    assert res["source"]["commit"] == COMMIT
