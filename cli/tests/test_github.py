"""`gcon run --github owner/repo@ref` and `gcon github-token set|status|delete`."""
import io
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gcon_cli import cli  # noqa: E402
from gcon_cli.client import ApiError, Client  # noqa: E402

TOKEN = "ghp_SECRETSECRETSECRETSECRET123456"
COMMIT = "0123456789abcdef0123456789abcdef01234567"


class Fake:
    submit_exc = token_exc = None
    last_body = last_token = None
    calls = []
    configured = False

    def __init__(self, *a, **k):
        pass

    def submit(self, body, key):
        Fake.last_body = body
        if Fake.submit_exc:
            raise Fake.submit_exc
        return {"job_id": "job_abc", "source": {"type": "github", "repo": "acme/tools", "ref": "main", "commit": COMMIT}}

    def upload_code(self, data):
        raise AssertionError("a GitHub job uploads nothing")

    def job(self, job_id):
        return {"job_id": job_id, "status": "completed", "node_id": "w1", "receipt_id": "r1",
                "source": {"type": "github", "repo": "acme/tools", "ref": "main", "commit": COMMIT}}

    def receipt(self, rid):
        return {"receipt_id": rid, "job_id": "job_abc", "verified": True, "input_hash": "i", "output_hash": "o",
                "assurance": {"level": "verified"}, "proof": {}}

    def set_github_token(self, token):
        Fake.last_token = token
        if Fake.token_exc:
            raise Fake.token_exc
        return {"configured": True, "updated_at": "2026-12-02T10:00:00+00:00"}

    def delete_github_token(self):
        Fake.calls.append("delete")
        return {"configured": False, "updated_at": None}

    def github_token_status(self):
        return {"configured": Fake.configured, "updated_at": "2026-12-02T10:00:00+00:00" if Fake.configured else None}


def run(argv, env=None, stdin=None, tty=False):
    Fake.last_body = Fake.last_token = None
    out, er = io.StringIO(), io.StringIO()
    fake_in = io.StringIO(stdin or "")
    fake_in.isatty = lambda: tty
    environ = {k: v for k, v in os.environ.items() if k != cli.GITHUB_TOKEN_ENV}
    environ.update(env or {})
    with mock.patch.object(cli, "Client", Fake), mock.patch.dict(os.environ, environ, clear=True), \
            mock.patch.object(sys, "stdin", fake_in), redirect_stdout(out), redirect_stderr(er):
        code = cli.main(argv)
    return code, out.getvalue(), er.getvalue()


class RunGithub(unittest.TestCase):
    def test_submits_the_source_and_uploads_nothing(self):
        code, out, err = run(["run", "--github", "acme/tools@main", "--name", "j1", "--", "python", "train.py"])
        self.assertEqual(code, 0, err)
        self.assertEqual(Fake.last_body["github"], "acme/tools@main")
        self.assertNotIn("code_bundle", Fake.last_body)

    def test_the_resolved_commit_is_shown_when_submitted_and_in_the_summary(self):
        _, out, err = run(["run", "--github", "acme/tools@main", "--name", "j1", "--", "python", "train.py"])
        self.assertIn("resolved to commit " + COMMIT, err)
        self.assertIn("commit " + COMMIT, out)

    def test_dry_run_shows_the_request_without_the_network(self):
        code, out, _ = run(["run", "--github", "acme/tools@v1.2", "--dry-run", "--name", "j1", "--", "python", "t.py"])
        self.assertEqual(code, 0)
        self.assertIn('"github": "acme/tools@v1.2"', out)
        self.assertIsNone(Fake.last_body)

    def test_the_repository_name_is_left_out_of_receipts_unless_asked(self):
        run(["run", "--github", "acme/tools@main", "--name", "j1", "--", "python", "t.py"])
        self.assertNotIn("include_repo_in_receipt", Fake.last_body)
        code, _, _ = run(["run", "--github", "acme/tools@main", "--include-repo-in-receipt", "--name", "j1", "--", "python", "t.py"])
        self.assertEqual(code, 0)
        self.assertTrue(Fake.last_body["include_repo_in_receipt"])

    def test_include_repo_in_receipt_needs_github(self):
        code, _, err = run(["run", "--code", ".", "--include-repo-in-receipt", "--name", "j1", "--", "python", "t.py"])
        self.assertEqual(code, cli.SPEC)
        self.assertIn("Nothing was queued", err)

    def test_not_with_code_or_wheels(self):
        for extra in (["--code", "."], ["--wheels", "requirements.txt"]):
            code, _, err = run(["run", "--github", "acme/tools@main", "--name", "j1", *extra, "--", "python", "t.py"])
            self.assertEqual(code, cli.SPEC)
            self.assertIn("Nothing was queued", err)
            self.assertIsNone(Fake.last_body)

    def test_a_badly_formed_source_is_refused_before_anything_is_sent(self):
        for bad in ("acme/tools", "acme@main", "acme/tools@", "a b/c@d", "https://github.com/acme/tools@main/x"):
            code, _, err = run(["run", "--github", bad, "--name", "j1", "--", "python", "t.py"])
            self.assertEqual(code, cli.SPEC, bad)
            self.assertIsNone(Fake.last_body)

    def test_a_job_with_neither_code_nor_github_names_both_options(self):
        code, _, err = run(["run", "--name", "j1", "--", "python", "t.py"])
        self.assertEqual(code, cli.SPEC)
        self.assertIn("--github", err)
        self.assertIn("--code", err)

    def test_the_servers_reason_is_shown_when_github_cannot_be_fetched(self):
        Fake.submit_exc = ApiError(400, "GitHub does not have this repository, or it is private and ...")
        try:
            code, _, err = run(["run", "--github", "acme/tools@main", "--name", "j1", "--", "python", "t.py"])
        finally:
            Fake.submit_exc = None
        self.assertEqual(code, cli.SPEC)
        self.assertIn("GitHub does not have this repository", err)
        self.assertIn("Nothing was queued", err)


class TokenCommand(unittest.TestCase):
    def test_set_reads_the_environment_variable(self):
        code, out, err = run(["github-token", "set"], env={cli.GITHUB_TOKEN_ENV: TOKEN})
        self.assertEqual(code, 0)
        self.assertEqual(Fake.last_token, TOKEN)

    def test_set_reads_stdin_when_there_is_no_variable(self):
        code, _, _ = run(["github-token", "set"], stdin=TOKEN + "\n")
        self.assertEqual(code, 0)
        self.assertEqual(Fake.last_token, TOKEN)

    def test_set_on_a_terminal_prompts_without_echo(self):
        with mock.patch.object(cli.getpass, "getpass", return_value=TOKEN) as prompt:
            code, _, _ = run(["github-token", "set"], tty=True)
        self.assertEqual(code, 0)
        prompt.assert_called_once()
        self.assertEqual(Fake.last_token, TOKEN)

    def test_there_is_no_way_to_put_the_token_on_the_command_line(self):
        with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
            cli.parser().parse_args(["github-token", "set", TOKEN])
        with self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
            cli.parser().parse_args(["github-token", "set", "--token", TOKEN])

    def test_an_empty_token_saves_nothing(self):
        code, _, err = run(["github-token", "set"], stdin="\n")
        self.assertEqual(code, cli.SPEC)
        self.assertIsNone(Fake.last_token)

    def test_the_token_is_never_printed(self):
        for argv, kw in ((["github-token", "set"], dict(env={cli.GITHUB_TOKEN_ENV: TOKEN})),
                         (["github-token", "status"], {}), (["github-token", "delete"], {})):
            _, out, err = run(argv, **kw)
            self.assertNotIn(TOKEN, out + err)

    def test_a_refused_token_is_reported_without_echoing_it(self):
        Fake.token_exc = ApiError(400, "That does not look like a GitHub token (20-255 printable characters, no spaces).")
        try:
            code, out, err = run(["github-token", "set"], env={cli.GITHUB_TOKEN_ENV: TOKEN})
        finally:
            Fake.token_exc = None
        self.assertEqual(code, cli.SPEC)
        self.assertNotIn(TOKEN, out + err)

    def test_status_and_delete(self):
        Fake.configured = True
        _, out, _ = run(["github-token", "status"])
        self.assertIn("saved", out)
        Fake.configured = False
        _, out, _ = run(["github-token", "status"])
        self.assertIn("not saved", out)
        self.assertEqual(run(["github-token", "delete"])[0], 0)
        self.assertIn("delete", Fake.calls)


class ClientCalls(unittest.TestCase):
    def test_the_routes_and_that_a_token_upload_is_never_retried(self):
        c = Client(api_key="k", base_url="https://x.example")
        with mock.patch.object(c, "_req", return_value={}) as req:
            c.github_token_status()
            c.set_github_token(TOKEN)
            c.delete_github_token()
        self.assertEqual(req.call_args_list[0], mock.call("GET", "/github-token"))
        self.assertEqual(req.call_args_list[1], mock.call("PUT", "/github-token", retries=0, json={"token": TOKEN}))
        self.assertEqual(req.call_args_list[2], mock.call("DELETE", "/github-token"))


if __name__ == "__main__":
    unittest.main()
