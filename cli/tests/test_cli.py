import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gcon_cli import cli  # noqa: E402
from gcon_cli.client import ApiError, NetworkError  # noqa: E402
from gcon_cli.spec import SpecError, build_payload, spec_sha256  # noqa: E402


class SpecTests(unittest.TestCase):
    def test_minimal(self):
        b = build_payload({"name": "a1", "command": "echo hi"})
        self.assertEqual(b, {"client_reference": "a1", "command": "echo hi", "kind": "command"})

    def test_resources_and_verify(self):
        b = build_payload({"name": "j", "command": "x", "resources": {"gpu": True, "min_vram_gb": 24},
                           "verify": {"replicas": 2, "tolerance": 0.02}})
        self.assertEqual(b["kind"], "resourced")
        self.assertEqual(b["requires"], {"gpu": True, "min_vram_gb": 24})
        self.assertEqual(b["verify"], {"replicas": 2, "tolerance": 0.02})

    def test_stages_win_like_the_web_form(self):
        b = build_payload({"name": "j", "command": "x", "resources": {"gpu": True}, "stages": {"expected": 3}})
        self.assertEqual(b["kind"], "staged")
        self.assertNotIn("requires", b)

    def test_unsupported_fields_are_refused_not_ignored(self):
        for key in ("image", "code", "inputs", "outputs", "env", "secrets", "network"):
            with self.assertRaises(SpecError, msg=key):
                build_payload({"name": "j", "command": "x", key: {}})
        with self.assertRaises(SpecError):
            build_payload({"name": "j", "command": "x", "resources": {"max_runtime": "2h"}})

    def test_bad_values(self):
        for spec in ({"command": "x"}, {"name": "bad name", "command": "x"}, {"name": "j"},
                     {"name": "j", "command": "x", "verify": {"replicas": 1}},
                     {"name": "j", "command": "x", "verify": {"replicas": 2, "tolerance": 5}},
                     {"name": "j", "command": "x", "callback_url": "http://insecure"},
                     {"name": "j", "command": "x", "surprise": 1}):
            with self.assertRaises(SpecError, msg=str(spec)):
                build_payload(spec)

    def test_hash_is_stable_and_sensitive(self):
        a = build_payload({"name": "j", "command": "x"})
        b = build_payload({"command": "x", "name": "j"})
        c = build_payload({"name": "j", "command": "y"})
        self.assertEqual(spec_sha256(a), spec_sha256(b))
        self.assertNotEqual(spec_sha256(a), spec_sha256(c))


CODE_DIR = tempfile.mkdtemp(prefix="gcon-cli-code-")
with open(os.path.join(CODE_DIR, "main.py"), "w") as _fh:
    _fh.write("print('hi')\n")


class FakeClient:
    job_status, level, verified, submit_exc, wait_exc = "completed", "verified", True, None, None
    upload_exc, output_files, output_data = None, [], {}

    def __init__(self, *a, **k):
        pass

    def submit(self, body, key):
        FakeClient.last_body, FakeClient.last_key = body, key
        if FakeClient.submit_exc:
            raise FakeClient.submit_exc
        return {"job_id": "job_abc", "submitted": True}

    def upload_code(self, data):
        FakeClient.last_upload = data
        if FakeClient.upload_exc:
            raise FakeClient.upload_exc
        return {"code_bundle": hashlib.sha256(data).hexdigest(), "size": len(data), "files": 1}

    def output_bytes(self, job_id, path):
        return FakeClient.output_data[path]

    def job(self, job_id):
        if FakeClient.wait_exc:
            raise FakeClient.wait_exc
        return {"job_id": job_id, "status": FakeClient.job_status, "node_id": "w1", "receipt_id": "r1"}

    def receipt(self, rid):
        return {"receipt_id": rid, "job_id": "job_abc", "verified": FakeClient.verified, "input_hash": "i", "output_hash": "o",
                "assurance": {"level": FakeClient.level}, "proof": {"output_files": FakeClient.output_files}}


def run(argv, **state):
    settings = dict(job_status="completed", level="verified", verified=True, submit_exc=None, wait_exc=None,
                    upload_exc=None, output_files=[], output_data={})
    code = state.pop("code", True)           # the folder to upload; a job needs code
    settings.update(state)
    if code and argv[0] == "run":
        argv = [argv[0], "--code", CODE_DIR] + list(argv[1:])
    for k, v in settings.items():
        setattr(FakeClient, k, v)
    out, er = io.StringIO(), io.StringIO()
    with mock.patch.object(cli, "Client", FakeClient), redirect_stdout(out), redirect_stderr(er):
        code = cli.main(argv)
    return code, out.getvalue(), er.getvalue()


class CodeAndOutputTests(unittest.TestCase):
    def test_a_job_without_code_is_refused_before_anything_is_sent(self):
        FakeClient.last_body = None
        code, _, er = run(["run", "--name", "t", "--", "echo", "hi"], code=False)
        self.assertEqual(code, 3)
        self.assertIn("--code", er)
        self.assertIsNone(FakeClient.last_body)

    def test_the_uploaded_hash_is_what_is_submitted(self):
        code, _, er = run(["run", "--name", "t", "--", "python", "main.py"])
        self.assertEqual(code, 0)
        self.assertEqual(FakeClient.last_body["code_bundle"], hashlib.sha256(FakeClient.last_upload).hexdigest())
        self.assertIn("uploaded code", er)

    def test_the_same_folder_uploads_the_same_bytes(self):
        run(["run", "--name", "t", "--", "x"])
        first = FakeClient.last_upload
        run(["run", "--name", "t", "--", "x"])
        self.assertEqual(first, FakeClient.last_upload)

    def test_wheels_need_code(self):
        code, _, er = run(["run", "--name", "t", "--wheels", "req.txt", "--", "x"], code=False)
        self.assertEqual(code, 3)
        self.assertIn("--wheels needs --code", er)

    def test_dry_run_shows_the_code_and_sends_nothing(self):
        FakeClient.last_upload = None
        code, out, _ = run(["run", "--dry-run", "--name", "t", "--", "x"])
        self.assertEqual(code, 0)
        shown = json.loads(out)
        self.assertEqual(shown["code"]["files"], 1)
        self.assertEqual(len(shown["code"]["sha256"]), 64)
        self.assertIsNone(FakeClient.last_upload)

    def test_dry_run_works_without_code(self):
        self.assertEqual(run(["run", "--dry-run", "--name", "t", "--", "x"], code=False)[0], 0)

    def test_an_unacceptable_or_oversized_upload_is_a_spec_problem(self):
        for status in (400, 413):
            code, _, er = run(["run", "--name", "t", "--", "x"], upload_exc=ApiError(status, "too big"))
            self.assertEqual(code, 3)
            self.assertIn("did not accept the code", er)

    def test_a_bad_key_on_upload_is_an_access_problem(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], upload_exc=ApiError(401, "bad key"))[0], 4)

    def test_a_missing_folder_is_refused(self):
        code, _, er = run(["run", "--code", "/no/such/folder", "--name", "t", "--", "x"], code=False)
        self.assertEqual(code, 3)
        self.assertIn("not a folder", er)

    def test_outputs_are_downloaded_and_checked_against_the_receipt(self):
        data = b"result=42"
        files = [{"path": "out/r.txt", "sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}]
        with tempfile.TemporaryDirectory() as dest:
            code, _, er = run(["run", "--out", dest, "--name", "t", "--", "x"], output_files=files, output_data={"out/r.txt": data})
            self.assertEqual(code, 0, er)
            with open(os.path.join(dest, "job_abc", "out", "r.txt"), "rb") as fh:
                self.assertEqual(fh.read(), data)

    def test_a_file_that_does_not_match_its_receipt_hash_is_not_saved(self):
        files = [{"path": "r.txt", "sha256": "0" * 64, "size": 3}]
        with tempfile.TemporaryDirectory() as dest:
            code, _, er = run(["run", "--out", dest, "--name", "t", "--", "x"], output_files=files, output_data={"r.txt": b"abc"})
            self.assertEqual(code, 5)
            self.assertIn("does not match", er)
            self.assertFalse(os.path.exists(os.path.join(dest, "job_abc", "r.txt")))

    def test_an_output_name_that_would_escape_the_folder_is_not_written(self):
        data = b"x"
        for evil in ("../escape.txt", "/etc/escape.txt", "a/../../escape.txt", "a\\b.txt", "C:/x.txt"):
            files = [{"path": evil, "sha256": hashlib.sha256(data).hexdigest(), "size": 1}]
            with tempfile.TemporaryDirectory() as dest:
                code, _, er = run(["run", "--out", dest, "--name", "t", "--", "x"], output_files=files, output_data={evil: data})
                self.assertEqual(code, 5, evil)
                self.assertIn("unsafe name", er)
                written = [f for _, _, fs in os.walk(dest) for f in fs]
                self.assertEqual(written, [], evil)
                self.assertFalse(os.path.exists(os.path.join(os.path.dirname(dest), "escape.txt")))

    def test_without_out_the_user_is_told_how_to_get_the_files(self):
        files = [{"path": "r.txt", "sha256": "0" * 64, "size": 3}]
        code, _, er = run(["run", "--name", "t", "--", "x"], output_files=files)
        self.assertEqual(code, 0)
        self.assertIn("--out DIR", er)


class RunTests(unittest.TestCase):
    def test_verified_is_zero(self):
        code, out, _ = run(["run", "--name", "t1", "--", "echo", "hi"])
        self.assertEqual(code, 0)
        self.assertIn("Verified", out)
        self.assertEqual(FakeClient.last_body["command"], "echo hi")
        self.assertIn("single-worker", out)

    def test_disputed_blocks(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], level="disputed")[0], 2)

    def test_require_verified(self):
        self.assertEqual(run(["run", "--name", "t", "--require-verified", "--", "x"], level="policy_violation")[0], 2)
        self.assertEqual(run(["run", "--name", "t", "--fail-on", "", "--", "x"], level="disputed")[0], 0)

    def test_failed_job_is_one(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], job_status="failed")[0], 1)

    def test_duplicate_needs_rerun(self):
        exc = ApiError(409, "already exists", {"code": "duplicate_job"})
        code, _, er = run(["run", "--name", "t", "--", "x"], submit_exc=exc)
        self.assertEqual(code, 3)
        self.assertIn("--rerun", er)

    def test_no_workers_is_four(self):
        exc = ApiError(409, "no workers", {"code": "no_workers", "workers_needed": 1})
        self.assertEqual(run(["run", "--name", "t", "--", "x"], submit_exc=exc)[0], 4)

    def test_auth_and_rate_limit_are_four(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], submit_exc=ApiError(401, "bad key"))[0], 4)
        self.assertEqual(run(["run", "--name", "t", "--", "x"], submit_exc=ApiError(429, "slow down", retry_after="5"))[0], 4)

    def test_rejected_job_is_three(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], submit_exc=ApiError(400, "over ceiling"))[0], 3)

    def test_network_is_five(self):
        self.assertEqual(run(["run", "--name", "t", "--", "x"], wait_exc=NetworkError("down"))[0], 5)

    def test_dry_run_never_touches_the_network(self):
        with mock.patch.object(cli, "Client", side_effect=AssertionError("network used")):
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(cli.main(["run", "--dry-run", "--name", "t", "--", "echo", "hi"]), 0)
        self.assertIn("spec_sha256", out.getvalue())

    def test_spec_file_with_unsupported_field_exits_three(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
            json.dump({"name": "j", "command": "x", "image": "a@sha256:1"}, fh)
        try:
            self.assertEqual(run(["run", "-f", fh.name])[0], 3)
        finally:
            os.unlink(fh.name)

    def test_same_key_is_stable_in_ci(self):
        b = {"client_reference": "j", "command": "x", "kind": "command"}
        with mock.patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}):
            self.assertEqual(cli.idem_key(b), cli.idem_key(b))
        with mock.patch.dict(os.environ, {"GITHUB_RUN_ID": "43", "GITHUB_RUN_ATTEMPT": "1"}):
            self.assertNotEqual(cli.idem_key(b), cli.idem_key({**b, "command": "y"}))


if __name__ == "__main__":
    unittest.main()
