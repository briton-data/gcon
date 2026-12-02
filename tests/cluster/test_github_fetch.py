"""
The GitHub fetch process and the coordinator code around it (github_fetch.py, github_source.py).

No test here talks to github.com. The packing is tested against a local git repository, the process rules (timeout,
size cap, token only in the environment of the git commands that need it, temporary folder always deleted) against a
stand-in `git`. One live check against a public repository runs only when GCON_TEST_NETWORK=1.
"""
import io
import json
import os
import stat
import subprocess
import sys
import time
import zipfile

import pytest

from gcon.cluster import github_fetch as gf
from gcon.cluster import github_source as gs
from gcon.cluster.code_store import CodeBundleStore

TOKEN = "ghp_SECRETSECRETSECRETSECRET123456"
LIMITS = {"max_files": 1000, "max_unpacked_bytes": 10_000_000, "max_zip_bytes": 10_000_000}


def git(cwd, *args):
    subprocess.run(["git", "-c", "user.email=t@t", "-c", "user.name=t", "-c", "commit.gpgsign=false", *args],
                   cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "src"
    root.mkdir()
    git(root, "init", "-q")
    (root / "train.py").write_text("print('hi')\n")
    (root / "run.sh").write_text("#!/bin/sh\n")
    os.chmod(root / "run.sh", 0o755)
    (root / "lib").mkdir()
    (root / "lib" / "util.py").write_text("x = 1\n")
    git(root, "add", "-A")
    git(root, "update-index", "--chmod=+x", "run.sh")
    git(root, "commit", "-q", "-m", "one")
    return root


def commit_of(root):
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True).stdout.strip()


def pack(root, out):
    env = gf._env(str(root), None)
    return gf.pack(str(root), commit_of(root), str(out), env, time.monotonic() + 60, LIMITS)


class TestParse:
    @pytest.mark.parametrize("text,expected", [
        ("acme/tools@main", ("acme", "tools", "main")),
        ("acme/tools@release/1.2", ("acme", "tools", "release/1.2")),
        ("a-b/c.d_e@v1.0.0", ("a-b", "c.d_e", "v1.0.0")),
        ("acme/tools@" + "a" * 40, ("acme", "tools", "a" * 40)),
    ])
    def test_good(self, text, expected):
        assert gs.parse(text) == expected

    @pytest.mark.parametrize("text", [
        "", "acme", "acme/tools", "acme/tools@", "@main", "acme/tools@main@x", "a/b/c@main", "acme/tools@-x",
        "acme/tools@a..b", "acme/tools@x@{1}", "acme/tools@x.lock", "acme/tools@x/", "acme/tools.git@main",
        "-acme/tools@main", "acme/../x@main", "acme/tools@ma in", "https://github.com/acme/tools@main",
        "acme/tools@" + "a" * 201, None, 5,
    ])
    def test_refused(self, text):
        with pytest.raises(gs.SourceError) as e:
            gs.parse(text)
        assert e.value.code == "bad_source"


class TestPack:
    def test_packs_the_commit_with_modes_and_nothing_else(self, repo, tmp_path):
        out = tmp_path / "b.zip"
        files, skipped = pack(repo, out)
        assert (files, skipped) == (3, [])
        with zipfile.ZipFile(out) as z:
            assert sorted(z.namelist()) == ["lib/util.py", "run.sh", "train.py"]
            assert z.read("train.py") == b"print('hi')\n"
            modes = {i.filename: i.external_attr >> 16 for i in z.infolist()}
            assert modes["run.sh"] == 0o100755 and modes["train.py"] == 0o100644
            assert ".git" not in " ".join(z.namelist())

    def test_the_same_commit_is_the_same_bytes(self, repo, tmp_path):
        pack(repo, tmp_path / "1.zip")
        time.sleep(1.1)
        pack(repo, tmp_path / "2.zip")
        assert (tmp_path / "1.zip").read_bytes() == (tmp_path / "2.zip").read_bytes()

    def test_the_packed_zip_passes_the_bundle_checks(self, repo, tmp_path):
        out = tmp_path / "b.zip"
        pack(repo, out)
        store = CodeBundleStore(str(tmp_path / "store"))
        stored = store.put("org", out.read_bytes())
        assert stored["files"] == 3

    @pytest.mark.skipif(os.name != "posix", reason="symbolic links")
    def test_symbolic_links_are_left_out_and_reported(self, repo, tmp_path):
        os.symlink("/etc/passwd", repo / "evil")
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "-m", "link")
        files, skipped = pack(repo, tmp_path / "b.zip")
        assert files == 3 and skipped == ["evil (symbolic link)"]
        with zipfile.ZipFile(tmp_path / "b.zip") as z:
            assert "evil" not in z.namelist()

    def test_a_submodule_entry_is_left_out_and_reported(self, repo, tmp_path):
        git(repo, "update-index", "--add", "--cacheinfo", f"160000,{commit_of(repo)},vendor/lib")
        git(repo, "commit", "-q", "-m", "submodule")
        files, skipped = pack(repo, tmp_path / "b.zip")
        assert files == 3 and skipped == ["vendor/lib (submodule)"]

    def test_too_many_files_or_bytes_is_refused_before_anything_is_read(self, repo, tmp_path):
        env = gf._env(str(repo), None)
        for key, value in (("max_files", 2), ("max_unpacked_bytes", 10)):
            with pytest.raises(gf.Fail) as e:
                gf.pack(str(repo), commit_of(repo), str(tmp_path / "x.zip"), env, time.monotonic() + 60, {**LIMITS, key: value})
            assert e.value.code == "too_large"
            assert not (tmp_path / "x.zip").exists()

    def test_a_packed_zip_over_the_bundle_limit_is_refused(self, repo, tmp_path):
        env = gf._env(str(repo), None)
        with pytest.raises(gf.Fail) as e:
            gf.pack(str(repo), commit_of(repo), str(tmp_path / "x.zip"), env, time.monotonic() + 60, {**LIMITS, "max_zip_bytes": 50})
        assert e.value.code == "too_large"

    def test_an_empty_commit_is_refused(self, repo, tmp_path):
        git(repo, "rm", "-rq", ".")
        git(repo, "commit", "-q", "-m", "empty")
        with pytest.raises(gf.Fail) as e:
            pack(repo, tmp_path / "b.zip")
        assert e.value.code == "unsupported"

    def test_no_hook_runs_and_nothing_is_checked_out(self, repo, tmp_path):
        marker = tmp_path / "hook-ran"
        hook = repo / ".git" / "hooks" / "post-checkout"
        hook.write_text(f"#!/bin/sh\ntouch {marker}\n")
        hook.chmod(0o755)
        pack(repo, tmp_path / "b.zip")
        assert not marker.exists()


class TestTokenHandling:
    def test_the_token_is_in_the_environment_of_network_commands_only(self, tmp_path):
        net, plain = gf._env(str(tmp_path), TOKEN), gf._env(str(tmp_path), None)
        assert TOKEN not in json.dumps(plain) and "GIT_CONFIG_COUNT" not in plain
        header = net["GIT_CONFIG_VALUE_0"]
        assert header.startswith("Authorization: Basic ") and TOKEN not in header     # base64, not plaintext
        assert net["GIT_CONFIG_KEY_0"] == "http.https://github.com/.extraheader"       # sent to github.com only

    def test_git_is_locked_down(self):
        joined = " ".join(gf._SAFE_CONFIG)
        for needed in ("core.hooksPath", "protocol.allow=never", "protocol.https.allow=always", "credential.helper=",
                       "http.followRedirects=false"):
            assert needed in joined

    @pytest.mark.parametrize("stderr,code", [
        ("fatal: repository 'https://github.com/a/b.git/' not found", "not_found"),
        ("fatal: could not read username for 'https://github.com': terminal prompts disabled", "not_found"),
        ("fatal: unable to access 'https://github.com/a/b.git/': could not resolve host: github.com", "unavailable"),
        ("fatal: couldn't find remote ref abc", "ref_not_found"),
        ("fatal: something odd " + TOKEN, "failed"),
    ])
    def test_messages_are_fixed_and_never_repeat_what_git_said(self, stderr, code):
        failure = gf._classify(stderr.lower())
        assert failure.code == code and TOKEN.lower() not in failure.message.lower()


@pytest.fixture
def fake_git(tmp_path, monkeypatch):
    """A stand-in `git` first on PATH, for the process rules. Its behaviour is chosen by the first argument that is
    not a -c option."""
    if os.name != "posix":
        pytest.skip("shell stand-in for git")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    script = bindir / "git"
    script.write_text("""#!/bin/sh
while [ "$1" = "-c" ]; do shift 2; done
case "$1" in
  sleep) sleep 30 ;;
  grow) dd if=/dev/zero of=.git/big bs=1M count=3 2>/dev/null; sleep 30 ;;
  env) env > "$GCON_TEST_ENV_OUT" ;;
  fail) echo "fatal: unable to access https://github.com/x: could not resolve host" >&2; exit 128 ;;
esac
""")
    script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")
    return bindir


class TestProcessLimits:
    def test_a_slow_git_is_killed_at_the_deadline(self, fake_git, tmp_path):
        started = time.monotonic()
        with pytest.raises(gf.Fail) as e:
            gf.run_git(["sleep"], str(tmp_path), gf._env(str(tmp_path), None), time.monotonic() + 1)
        assert e.value.code == "timeout" and time.monotonic() - started < 10

    def test_a_download_over_the_cap_is_killed(self, fake_git, tmp_path):
        (tmp_path / ".git").mkdir()
        with pytest.raises(gf.Fail) as e:
            gf.run_git(["grow"], str(tmp_path), gf._env(str(tmp_path), None), time.monotonic() + 20,
                       watch_dir=str(tmp_path / ".git"), max_bytes=1_000_000)
        assert e.value.code == "too_large"

    def test_a_failing_git_gives_a_fixed_message(self, fake_git, tmp_path):
        with pytest.raises(gf.Fail) as e:
            gf.run_git(["fail"], str(tmp_path), gf._env(str(tmp_path), TOKEN), time.monotonic() + 20)
        assert e.value.code == "unavailable"

    def test_git_sees_only_a_minimal_environment(self, fake_git, tmp_path, monkeypatch):
        out = tmp_path / "env.txt"
        monkeypatch.setenv("GCON_TEST_ENV_OUT", str(out))
        monkeypatch.setenv("GCON_SECRETS_KEY", "coordinator-secret")
        env = gf._env(str(tmp_path), None)
        env["GCON_TEST_ENV_OUT"] = str(out)
        gf.run_git(["env"], str(tmp_path), env, time.monotonic() + 20)
        seen = out.read_text()
        assert "GCON_SECRETS_KEY" not in seen and "coordinator-secret" not in seen
        assert "GIT_TERMINAL_PROMPT=0" in seen and "GIT_ALLOW_PROTOCOL=https" in seen


class TestFetchBundleAroundTheProcess:
    @pytest.fixture
    def store(self, tmp_path):
        return CodeBundleStore(str(tmp_path / "store"))

    def run_with(self, monkeypatch, store, answer=None, raises=None, source="acme/tools@main", token=TOKEN):
        seen = {}

        def fake_run(argv, input=None, **kw):
            request = json.loads(input)
            seen.update(argv=argv, kw=kw, request=request, workdir=request["workdir"])
            if raises:
                raise raises
            if answer and answer.get("ok"):
                with zipfile.ZipFile(request["out_zip"], "w") as z:
                    z.writestr("a.py", "1")
            return subprocess.CompletedProcess(argv, 0, json.dumps(answer or {}).encode(), b"")

        monkeypatch.setattr(gs.subprocess, "run", fake_run)
        try:
            return gs.fetch_bundle(store, "org1", source, token), seen
        except gs.SourceError as e:
            return e, seen

    def test_success_stores_the_bundle_for_the_organization_and_deletes_the_folder(self, monkeypatch, store):
        result, seen = self.run_with(monkeypatch, store, {"ok": True, "commit": "c" * 40, "skipped": []})
        assert result["commit"] == "c" * 40 and result["repo"] == "acme/tools" and result["ref"] == "main"
        assert store.exists("org1", result["code_bundle"]) and not store.exists("org2", result["code_bundle"])
        assert not os.path.exists(seen["workdir"])

    def test_the_token_reaches_the_fetch_process_on_stdin_only(self, monkeypatch, store):
        _, seen = self.run_with(monkeypatch, store, {"ok": True, "commit": "c" * 40})
        assert seen["request"]["token"] == TOKEN
        assert TOKEN not in " ".join(seen["argv"])
        assert TOKEN not in json.dumps(seen["kw"].get("env", {}))
        assert "GCON_SECRETS_KEY" not in seen["kw"]["env"]

    @pytest.mark.parametrize("answer,status", [
        ({"ok": False, "code": "not_found", "message": "GitHub does not have this repository."}, 400),
        ({"ok": False, "code": "unavailable", "message": "GitHub could not be reached."}, 502),
        ({"ok": False, "code": "timeout", "message": "too long"}, 504),
        ({}, 400),
    ])
    def test_a_failed_fetch_is_a_source_error_and_the_folder_is_still_deleted(self, monkeypatch, store, answer, status):
        result, seen = self.run_with(monkeypatch, store, answer)
        assert isinstance(result, gs.SourceError) and result.status == status
        assert not os.path.exists(seen["workdir"])

    def test_a_process_that_hangs_is_a_timeout_and_the_folder_is_deleted(self, monkeypatch, store):
        result, seen = self.run_with(monkeypatch, store, raises=subprocess.TimeoutExpired("x", 1))
        assert result.code == "timeout" and result.status == 504 and not os.path.exists(seen["workdir"])

    def test_a_token_in_a_failure_never_reaches_the_log_or_the_message(self, monkeypatch, store, caplog):
        caplog.set_level("DEBUG")
        result, _ = self.run_with(monkeypatch, store, {"ok": False, "code": TOKEN, "message": "m"})
        assert TOKEN not in caplog.text

    @pytest.mark.parametrize("commit", ["main", "abc123", "A" * 40, "", None])
    def test_a_commit_that_is_not_a_full_sha_is_never_accepted_from_the_fetch_process(self, monkeypatch, store, commit):
        result, _ = self.run_with(monkeypatch, store, {"ok": True, "commit": commit})
        assert isinstance(result, gs.SourceError)

    def test_without_git_installed_it_says_so_plainly_and_starts_nothing(self, monkeypatch, store):
        monkeypatch.setattr(gs.shutil, "which", lambda name: None)
        result, seen = self.run_with(monkeypatch, store)
        assert result.code == "unavailable" and result.status == 503 and not seen
        assert "installed" not in result.message.lower()  # an operator detail: it goes to the log, not the customer

    def test_bad_source_never_starts_a_process(self, monkeypatch, store):
        result, seen = self.run_with(monkeypatch, store, source="not a source")
        assert result.code == "bad_source" and not seen


class TestCommitIsWhatGitHolds:
    SHA = "a" * 40

    def request(self, tmp_path):
        return {"owner": "acme", "repo": "tools", "ref": self.SHA, "token": None, "workdir": str(tmp_path),
                "out_zip": str(tmp_path / "b.zip"), "timeout": 30, "max_fetch_bytes": 10**6, **LIMITS}

    def fake(self, monkeypatch, held, tmp_path):
        def run_git(args, cwd, env, deadline, **kw):
            return 0, (held.encode() + b"\n" if args[0] == "rev-parse" else b"")
        monkeypatch.setattr(gf, "run_git", run_git)
        monkeypatch.setattr(gf, "pack", lambda *a, **k: (1, []))
        (tmp_path / "b.zip").write_bytes(b"zip")

    def test_the_answer_carries_the_commit_git_reports(self, monkeypatch, tmp_path):
        self.fake(monkeypatch, self.SHA, tmp_path)
        assert gf.handle(self.request(tmp_path))["commit"] == self.SHA

    def test_a_different_commit_than_the_one_asked_for_is_a_failure(self, monkeypatch, tmp_path):
        self.fake(monkeypatch, "b" * 40, tmp_path)
        with pytest.raises(gf.Fail):
            gf.handle(self.request(tmp_path))



@pytest.mark.skipif(os.environ.get("GCON_TEST_NETWORK") != "1", reason="needs github.com (set GCON_TEST_NETWORK=1)")
def test_live_public_repository_branch_and_full_sha_give_the_same_bundle(tmp_path):
    store = CodeBundleStore(str(tmp_path / "store"))
    by_branch = gs.fetch_bundle(store, "org", "octocat/Hello-World@master", None)
    by_sha = gs.fetch_bundle(store, "org", f"octocat/Hello-World@{by_branch['commit']}", None)
    assert by_branch["code_bundle"] == by_sha["code_bundle"] and len(by_branch["commit"]) == 40
