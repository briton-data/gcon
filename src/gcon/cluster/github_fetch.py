"""
The part of "run a job from GitHub" that touches the network and git. It runs as its OWN PROCESS, started by
github_source.py, so that a hostile repository (or a bug in git) can only hurt a throw-away process in a throw-away
folder, never the coordinator.

    python github_fetch.py        (one JSON request on stdin, one JSON answer on stdout)

Request: {"owner", "repo", "ref", "token" (or null), "workdir", "out_zip", "timeout", "max_fetch_bytes",
          "max_files", "max_unpacked_bytes", "max_zip_bytes"}
Answer:  {"ok": true, "commit", "size", "files", "skipped": [...]}  or  {"ok": false, "code", "message"}

Rules this file enforces:
  * only https://github.com/<owner>/<repo>.git is ever contacted (owner, repo and ref are re-validated here);
  * nothing is checked out. The commit is fetched (depth 1, no tags, no submodules) and the zip is built from git's
    object store, so no hook, filter, LFS smudge or .gitattributes rule can run;
  * the token goes only to the two git commands that talk to GitHub, in the environment (never on a command line,
    never written to .git/config), and it is never printed. Messages in the answer are fixed strings;
  * a wall-clock timeout and a size cap on what is downloaded; symbolic links and submodule entries are left out of
    the zip and reported in "skipped";
  * the zip is deterministic: the same commit always gives the same bytes, so the same hash.
This file uses only the standard library on purpose: it is run by path, outside the gcon package.
"""
import base64
import json
import os
import re
import subprocess
import sys
import time
import zipfile

OWNER_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$")
REPO_RE = re.compile(r"^(?!\.{1,2}$)[A-Za-z0-9._-]{1,100}$")
REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/+-]{0,199}$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
HEX_RE = re.compile(r"^[0-9a-f]{7,39}$")
ZIP_DATE = (1980, 1, 1, 0, 0, 0)
MAX_SKIPPED_LISTED = 20


class Fail(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code, self.message = code, message


def valid_ref(ref):
    return bool(REF_RE.match(ref)) and ".." not in ref and "@{" not in ref and not ref.endswith((".lock", "/", "."))


def _env(workdir, token):
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": workdir,
        "USERPROFILE": workdir,
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ALLOW_PROTOCOL": "https",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_NO_REPLACE_OBJECTS": "1",
        "LC_ALL": "C",
    }
    for name in ("SYSTEMROOT", "SystemRoot", "TEMP", "TMP", "SSL_CERT_FILE", "SSL_CERT_DIR", "GIT_SSL_CAINFO"):
        if os.environ.get(name):
            env[name] = os.environ[name]
    if token:
        basic = base64.b64encode(f"x-access-token:{token}".encode("utf-8")).decode("ascii")
        env["GIT_CONFIG_COUNT"] = "1"
        env["GIT_CONFIG_KEY_0"] = "http.https://github.com/.extraheader"
        env["GIT_CONFIG_VALUE_0"] = f"Authorization: Basic {basic}"
    return env


_SAFE_CONFIG = [
    "-c", "core.hooksPath=" + os.devnull, "-c", "protocol.allow=never", "-c", "protocol.https.allow=always",
    "-c", "credential.helper=", "-c", "core.fsmonitor=false", "-c", "core.askPass=",
    "-c", "http.followRedirects=false", "-c", "submodule.recurse=false", "-c", "fetch.recurseSubmodules=false",
]


def _dir_size(path):
    total = 0
    for base, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(base, name))
            except OSError:
                pass
    return total


def run_git(args, cwd, env, deadline, watch_dir=None, max_bytes=None, stdin_data=None):
    """Run git, return (returncode, stdout bytes). Kills it at the deadline or when `watch_dir` outgrows `max_bytes`."""
    out_path = os.path.join(cwd, ".stdout.tmp")
    err_path = os.path.join(cwd, ".stderr.tmp")
    with open(out_path, "wb") as out, open(err_path, "wb") as err:
        proc = subprocess.Popen(
            ["git"] + _SAFE_CONFIG + args, cwd=cwd, env=env, stdin=subprocess.PIPE if stdin_data is not None else subprocess.DEVNULL,
            stdout=out, stderr=err, start_new_session=(os.name == "posix"),
        )
        if stdin_data is not None:
            proc.stdin.write(stdin_data)
            proc.stdin.close()
        while True:
            try:
                rc = proc.wait(timeout=0.25)
                break
            except subprocess.TimeoutExpired:
                pass
            problem = None
            if time.monotonic() > deadline:
                problem = Fail("timeout", "Fetching the repository took too long.")
            elif watch_dir and max_bytes and _dir_size(watch_dir) > max_bytes:
                problem = Fail("too_large", "The repository is larger than the size limit for a GitHub job.")
            if problem:
                _kill(proc)
                raise problem
    with open(out_path, "rb") as fh:
        stdout = fh.read()
    with open(err_path, "rb") as fh:
        stderr = fh.read().decode("utf-8", "replace").lower()
    if rc != 0:
        raise _classify(stderr)
    return rc, stdout


def _kill(proc):
    try:
        if os.name == "posix":
            import signal
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
    except (OSError, ProcessLookupError):
        pass
    try:
        proc.wait(timeout=5)
    except Exception:
        pass


def _classify(stderr):
    """A fixed message chosen from what git said. git's own text is never passed on."""
    if any(s in stderr for s in ("could not resolve host", "unable to access", "timed out", "connection", "ssl")) \
            and "not found" not in stderr:
        return Fail("unavailable", "GitHub could not be reached. Try again in a moment.")
    if any(s in stderr for s in ("not found", "authentication failed", "could not read username", "invalid username",
                                 "terminal prompts disabled", "403", "401", "repository access blocked")):
        return Fail("not_found", "GitHub does not have this repository, or it is private and your organization's "
                                 "GitHub token cannot read it.")
    if "couldn't find remote ref" in stderr or "not our ref" in stderr or "no such remote ref" in stderr:
        return Fail("ref_not_found", "That commit could not be fetched from the repository.")
    return Fail("failed", "git could not fetch the repository.")


def resolve(owner, repo, ref, cwd, env, deadline):
    """Full 40-character commit SHA for `ref`. Accepts a full SHA, a branch, a tag, or a short SHA that is the tip of
    a branch or tag."""
    if SHA_RE.match(ref):
        return ref
    url = f"https://github.com/{owner}/{repo}.git"
    _, out = run_git(["ls-remote", "--refs", "--heads", "--tags", "--", url], cwd, env, deadline)
    # Annotated tags need their peeled commit: ask for it separately.
    _, peeled_out = run_git(["ls-remote", "--tags", "--", url], cwd, env, deadline)
    heads, tags, peeled = {}, {}, {}
    for line in out.decode("utf-8", "replace").splitlines():
        parts = line.split("\t")
        if len(parts) == 2 and SHA_RE.match(parts[0]):
            name = parts[1]
            if name.startswith("refs/heads/"):
                heads[name[len("refs/heads/"):]] = parts[0]
            elif name.startswith("refs/tags/"):
                tags[name[len("refs/tags/"):]] = parts[0]
    for line in peeled_out.decode("utf-8", "replace").splitlines():
        parts = line.split("\t")
        if len(parts) == 2 and parts[1].endswith("^{}") and SHA_RE.match(parts[0]):
            peeled[parts[1][len("refs/tags/"):-3]] = parts[0]
    if ref.startswith("refs/heads/"):
        if ref[len("refs/heads/"):] in heads:
            return heads[ref[len("refs/heads/"):]]
    else:
        tag = ref[len("refs/tags/"):] if ref.startswith("refs/tags/") else ref
        if tag in tags:  # like git, a tag wins over a branch of the same name
            return peeled.get(tag, tags[tag])
        if ref in heads:
            return heads[ref]
    if HEX_RE.match(ref):
        tips = {sha for sha in list(heads.values()) + [peeled.get(n, s) for n, s in tags.items()] if sha.startswith(ref)}
        if len(tips) == 1:
            return tips.pop()
        if len(tips) > 1:
            raise Fail("ref_not_found", "That short commit id matches more than one commit. Use the full 40-character SHA.")
    raise Fail("ref_not_found", "No branch or tag with that name was found. Use a branch, a tag, or the full "
                                "40-character commit SHA.")


def pack(workdir, commit, out_zip, env, deadline, limits):
    _, listing = run_git(["ls-tree", "-r", "-z", "-l", commit], workdir, env, deadline)
    entries, skipped, total = [], [], 0
    for record in listing.split(b"\x00"):
        if not record:
            continue
        meta, _, raw_path = record.partition(b"\t")
        mode, kind, sha, size = meta.decode("ascii", "replace").split(None, 3)
        try:
            path = raw_path.decode("utf-8")
        except UnicodeDecodeError:
            raise Fail("unsupported", "The repository has a file name that is not valid UTF-8.")
        if mode == "120000":
            skipped.append(f"{path} (symbolic link)")
            continue
        if kind != "blob":
            skipped.append(f"{path} (submodule)")
            continue
        size = int(size.strip())
        total += size
        entries.append((mode, sha, path, size))
        if len(entries) > limits["max_files"]:
            raise Fail("too_large", f"The repository has more than {limits['max_files']} files.")
        if total > limits["max_unpacked_bytes"]:
            raise Fail("too_large", "The repository's files add up to more than the size limit for a GitHub job.")
    if not entries:
        raise Fail("unsupported", "The commit has no files to run.")
    proc = subprocess.Popen(
        ["git"] + _SAFE_CONFIG + ["cat-file", "--batch"], cwd=workdir, env=env, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=(os.name == "posix"),
    )
    try:
        with zipfile.ZipFile(out_zip, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
            for mode, sha, path, size in sorted(entries, key=lambda e: e[2]):
                if time.monotonic() > deadline:
                    raise Fail("timeout", "Packing the repository took too long.")
                proc.stdin.write(sha.encode("ascii") + b"\n")
                proc.stdin.flush()
                header = proc.stdout.readline().split()
                if len(header) != 3 or header[1] != b"blob":
                    raise Fail("failed", "git could not read a file of the repository.")
                data = proc.stdout.read(int(header[2]))
                proc.stdout.read(1)
                info = zipfile.ZipInfo(path, ZIP_DATE)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.create_system = 3
                info.external_attr = ((0o100755 if mode == "100755" else 0o100644) << 16)
                archive.writestr(info, data, compresslevel=6)
    finally:
        _kill(proc)
    if os.path.getsize(out_zip) > limits["max_zip_bytes"]:
        raise Fail("too_large", "The packed repository is larger than the bundle size limit.")
    return len(entries), skipped


def handle(req):
    owner, repo, ref = req.get("owner", ""), req.get("repo", ""), req.get("ref", "")
    if not (OWNER_RE.match(owner) and REPO_RE.match(repo) and not repo.endswith(".git") and valid_ref(ref)):
        raise Fail("bad_source", "The repository or the ref is not valid.")
    workdir = req["workdir"]
    deadline = time.monotonic() + float(req["timeout"])
    token = req.get("token") or None
    limits = {k: int(req[k]) for k in ("max_files", "max_unpacked_bytes", "max_zip_bytes")}
    net_env, plain_env = _env(workdir, token), _env(workdir, None)
    url = f"https://github.com/{owner}/{repo}.git"
    commit = resolve(owner, repo, ref, workdir, net_env, deadline)
    run_git(["init", "-q"], workdir, plain_env, deadline)
    run_git(["fetch", "-q", "--depth=1", "--no-tags", "--no-recurse-submodules", "--", url, commit],
            workdir, net_env, deadline, watch_dir=os.path.join(workdir, ".git"), max_bytes=int(req["max_fetch_bytes"]))
    # The commit reported back is what git says it now holds, not what was asked for or typed.
    _, held = run_git(["rev-parse", "--verify", "FETCH_HEAD^{commit}"], workdir, plain_env, deadline)
    held = held.decode("ascii", "replace").strip()
    if not SHA_RE.match(held) or held != commit:
        raise Fail("failed", "git did not return the commit that was asked for.")
    files, skipped = pack(workdir, commit, req["out_zip"], plain_env, deadline, limits)
    return {"ok": True, "commit": held, "size": os.path.getsize(req["out_zip"]), "files": files,
            "skipped": skipped[:MAX_SKIPPED_LISTED], "skipped_total": len(skipped)}


def main():
    try:
        answer = handle(json.loads(sys.stdin.read()))
    except Fail as exc:
        answer = {"ok": False, "code": exc.code, "message": exc.message}
    except Exception:  # never let a traceback (which could hold request text) out
        answer = {"ok": False, "code": "failed", "message": "Fetching the repository failed."}
    sys.stdout.write(json.dumps(answer))


if __name__ == "__main__":
    main()
