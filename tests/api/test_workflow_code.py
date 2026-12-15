"""A workflow job is a command run inside uploaded code, exactly like POST /jobs: no code, or a bundle that is not the
caller's own, is refused; the code reaches the job the engine creates."""
import time

import pytest

from tests.api.test_code_bundles_api import env, make_zip, signup, upload  # noqa: F401  (env is a fixture)


def _bundle(client, headers, name="train.py"):
    r = upload(client, headers, make_zip({name: "print(1)"}))
    assert r.status_code == 200, r.text
    return r.json()["code_bundle"]


def _wf(jobs):
    return {"workflow_id": "wf-1", "name": "w", "jobs": jobs}


class TestWorkflowNeedsCode:
    def test_a_job_with_no_code_is_refused_and_named(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        r = client.post("/workflows", json=_wf([{"job_id": "fetch", "command": "python fetch.py"}]), headers=h)
        assert r.status_code == 400 and "fetch" in r.json()["detail"] and "code_bundle" in r.json()["detail"]
        assert not coordinator.jobs                          # nothing was created

    def test_one_job_without_code_refuses_the_whole_workflow(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        b = _bundle(client, h)
        r = client.post("/workflows", json=_wf([
            {"job_id": "a", "command": "python train.py", "code_bundle": b},
            {"job_id": "b", "command": "python train.py", "depends_on": ["a"]},
        ]), headers=h)
        assert r.status_code == 400 and "'b'" in r.json()["detail"]
        assert not coordinator.jobs

    def test_a_hash_that_is_not_in_the_store_is_refused(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        r = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python x.py", "code_bundle": "f" * 64}]), headers=h)
        assert r.status_code == 400 and "not one of your uploaded bundles" in r.json()["detail"]

    def test_another_organizations_bundle_is_refused_the_same_way(self, env):
        client, _ = env
        mine = signup(client, "Acme", "a@acme.example")
        theirs = signup(client, "Other", "o@other.example")
        their_bundle = _bundle(client, theirs, "secret.py")
        r = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python secret.py", "code_bundle": their_bundle}]), headers=mine)
        assert r.status_code == 400 and "not one of your uploaded bundles" in r.json()["detail"]

    def test_the_code_reaches_the_job_the_workflow_creates(self, env):
        client, coordinator = env
        h = signup(client, "Acme", "a@acme.example")
        b = _bundle(client, h)
        r = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python train.py", "code_bundle": b}]), headers=h)
        assert r.status_code == 200, r.text
        job_id = r.json()["jobs"]["a"]
        deadline = time.time() + 10
        while job_id not in coordinator.jobs and time.time() < deadline:
            time.sleep(0.05)
        assert coordinator.jobs[job_id]["code_bundle"] == b

    def test_a_retry_with_different_code_is_a_different_request(self, env):
        client, _ = env
        h = signup(client, "Acme", "a@acme.example")
        b1, b2 = _bundle(client, h, "a.py"), _bundle(client, h, "b.py")
        key = {**h, "Idempotency-Key": "wf-key-1"}
        first = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python a.py", "code_bundle": b1}]), headers=key)
        assert first.status_code == 200, first.text
        again = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python a.py", "code_bundle": b2}]), headers=key)
        assert again.status_code == 422
        same = client.post("/workflows", json=_wf([{"job_id": "a", "command": "python a.py", "code_bundle": b1}]), headers=key)
        assert same.status_code == 200 and same.headers.get("Idempotent-Replayed") == "true"
