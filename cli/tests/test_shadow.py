import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gcon_cli import cli, shadow  # noqa: E402
from gcon_cli.client import ApiError  # noqa: E402


def sha(b):
    return hashlib.sha256(b).hexdigest()


class Fake:
    def __init__(self, status="completed", output=b"hi\n", submit_exc=None):
        self.status, self.output, self.submit_exc, self.polled, self.body = status, output, submit_exc, 0, None

    def submit(self, body, key):
        self.body = body
        if self.submit_exc:
            raise self.submit_exc
        return {"job_id": "job_s1"}

    def job(self, jid):
        self.polled += 1
        return {"job_id": jid, "status": self.status, "receipt_id": "r1" if self.status == "completed" else None}

    def receipt(self, rid):
        return {"receipt_id": rid, "output_hash": sha(self.output), "assurance": {"level": "verified"}}


def go(args, fake, **kw):
    err, out = io.StringIO(), io.TextIOWrapper(io.BytesIO())
    with mock.patch.object(sys, "stdout", out):
        code = shadow.run_shadow(args, lambda: fake, err=err, **kw)
        out.flush()
        out.buffer.seek(0)
        streamed = out.buffer.read()
    return code, streamed, err.getvalue()


PY = sys.executable


class ShadowTests(unittest.TestCase):
    def test_match_streams_output_and_keeps_exit_code(self):
        code, streamed, err = go([PY, "-c", "print('hi')"], Fake())
        self.assertEqual(code, 0)
        self.assertEqual(streamed, b"hi\n")
        self.assertIn("matched", err)

    def test_command_sent_to_gcon_and_rerun_confirmed(self):
        f = Fake()
        go([PY, "-c", "print('hi there')"], f)
        self.assertIn("confirm_rerun", f.body)
        self.assertIn("print", f.body["command"])

    def test_differs(self):
        code, _, err = go([PY, "-c", "print('hi')"], Fake(output=b"other\n"))
        self.assertEqual(code, 0)
        self.assertIn("differs", err)

    def test_local_exit_code_is_never_changed_by_gcon_problems(self):
        code, _, err = go([PY, "-c", "import sys; sys.exit(7)"], Fake(submit_exc=ApiError(401, "bad key")))
        self.assertEqual(code, 7)
        self.assertIn("not_comparable", err)

    def test_gcon_job_failure_is_not_comparable_not_a_mismatch(self):
        code, _, err = go([PY, "-c", "print('hi')"], Fake(status="failed"))
        self.assertEqual(code, 0)
        self.assertIn("not_comparable", err)

    def test_wait_zero_does_not_poll(self):
        f = Fake()
        _, _, err = go([PY, "-c", "print('hi')"], f, wait=0)
        self.assertEqual(f.polled, 0)
        self.assertIn("not_comparable", err)

    def test_missing_program_is_127(self):
        code, _, _ = go(["definitely-not-a-real-program-xyz"], Fake())
        self.assertEqual(code, 127)

    def test_client_factory_failure_is_survivable(self):
        err = io.StringIO()
        out = io.TextIOWrapper(io.BytesIO())
        def boom():
            raise ApiError(401, "No API key")
        with mock.patch.object(sys, "stdout", out):
            code = shadow.run_shadow([PY, "-c", "print(1)"], boom, err=err)
        self.assertEqual(code, 0)
        self.assertIn("not_comparable", err.getvalue())

    def test_report_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "r.json")
            go([PY, "-c", "print('hi')"], Fake(), report_path=path)
            data = json.load(open(path))
        self.assertEqual(data["result"], "matched")
        self.assertEqual(data["gcon_verdict"], "verified")

    def test_compare_rules(self):
        job = {"status": "completed"}
        rc = {"output_hash": sha(b"x")}
        self.assertEqual(shadow.compare(b"x", job, rc)[0], "matched")
        self.assertEqual(shadow.compare(b"\xff\xfe", job, rc)[0], "not_comparable")
        self.assertEqual(shadow.compare(b"x" * (shadow.GCON_STDOUT_CAP + 1), job, rc)[0], "not_comparable")
        self.assertEqual(shadow.compare(b"x", None, None)[0], "not_comparable")


class CiOutputTests(unittest.TestCase):
    def test_github_outputs_written(self):
        with tempfile.TemporaryDirectory() as d:
            o, s = os.path.join(d, "out"), os.path.join(d, "sum")
            with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": o, "GITHUB_STEP_SUMMARY": s}):
                cli.write_ci_outputs({"job_id": "job_1"}, {"receipt_id": "r9", "assurance": {"level": "verified"}, "verified": True}, "text")
            self.assertIn("verdict=verified", open(o).read())
            self.assertIn("job_id=job_1", open(o).read())
            self.assertIn("GCON receipt", open(s).read())

    def test_noop_outside_actions(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith("GITHUB_")}
        with mock.patch.dict(os.environ, env, clear=True):
            cli.write_ci_outputs({"job_id": "j"}, None, "t")  # must not raise


if __name__ == "__main__":
    unittest.main()


class ShadowCodeTests(unittest.TestCase):
    """GCON refuses bare commands, so a shadow copy has to carry the code the local command runs in."""

    def test_the_folder_is_uploaded_and_attached_to_gcon_copy(self):
        class WithUpload(Fake):
            uploaded = None

            def upload_code(self, data):
                self.uploaded = data
                return {"code_bundle": "b" * 64, "size": len(data), "files": 1}

        folder = tempfile.mkdtemp()
        with open(os.path.join(folder, "a.py"), "w") as fh:
            fh.write("print('hi')\n")
        f = WithUpload()
        code, _streamed, err = go([PY, "-c", "print('hi')"], f, code=folder)
        self.assertEqual(code, 0)
        self.assertEqual(f.body["code_bundle"], "b" * 64)
        self.assertTrue(f.uploaded and f.uploaded[:2] == b"PK")           # a zip
        self.assertIn("matched", err)

    def test_without_code_nothing_is_uploaded_and_the_body_is_as_before(self):
        f = Fake()
        go([PY, "-c", "print('hi')"], f)
        self.assertNotIn("code_bundle", f.body)

    def test_a_code_folder_that_cannot_be_bundled_never_stops_the_real_run(self):
        f = Fake()
        code, streamed, err = go([PY, "-c", "print('hi')"], f, code="/no/such/folder")
        self.assertEqual(code, 0)
        self.assertEqual(streamed, b"hi\n")
        self.assertIn("not_comparable", err)


class UserAgentTests(unittest.TestCase):
    def test_the_user_agent_carries_the_real_version(self):
        from gcon_cli import __version__
        from gcon_cli.client import Client
        c = Client(api_key="k", base_url="http://x")
        self.assertEqual(c.s.headers["User-Agent"], "gcon-cli/" + __version__)
