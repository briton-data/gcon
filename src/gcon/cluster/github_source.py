"""
Jobs that run code from GitHub: the coordinator side.

A job may name `github: "owner/repo@ref"` instead of an uploaded bundle. fetch_bundle() resolves the ref to a full
commit SHA, has github_fetch.py (a separate process, in a temporary folder that is always deleted) fetch exactly that
commit and pack it into a zip, and stores the zip in the SAME hash-addressed code store an upload goes to. From there
the job is an ordinary bundle job: the worker pulls the bundle by hash and never learns that GitHub was involved, and
the organization's GitHub token never leaves the coordinator.
"""
import json
import logging
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
from typing import Dict, Optional, Tuple

from gcon.execution import code_bundle as cb

logger = logging.getLogger(__name__)

_FETCHER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "github_fetch.py")
DEFAULT_TIMEOUT_SECONDS = 120
DEFAULT_MAX_FETCH_BYTES = 200 * 1024 * 1024
DEFAULT_MAX_CONCURRENT = 3
_slots = None
_slots_lock = threading.Lock()


class SourceError(Exception):
    """A GitHub source could not be used. `code` is machine-readable; `status` is the HTTP status; the message is
    safe to show to the customer (it never contains a token or git's own output)."""

    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def parse(text) -> Tuple[str, str, str]:
    """'owner/repo@ref' -> (owner, repo, ref). Raises SourceError. Nothing but github.com is ever reachable: there is
    no field for a host or a URL."""
    from gcon.cluster import github_fetch as gf  # the same rules the fetch process applies again
    if not isinstance(text, str) or text.count("@") != 1 or text.count("/") < 1:
        raise SourceError("bad_source", "github must look like owner/repo@ref, for example acme/tools@main.")
    repo_part, ref = text.strip().split("@", 1)
    if repo_part.count("/") != 1:
        raise SourceError("bad_source", "github must look like owner/repo@ref, for example acme/tools@main.")
    owner, repo = repo_part.split("/")
    if not (gf.OWNER_RE.match(owner) and gf.REPO_RE.match(repo) and not repo.endswith(".git") and gf.valid_ref(ref)):
        raise SourceError("bad_source", "github must look like owner/repo@ref, for example acme/tools@main.")
    return owner, repo, ref


def _int_env(name: str, default: int) -> int:
    return cb._int_env(name, default)


def _semaphore() -> threading.BoundedSemaphore:
    global _slots
    with _slots_lock:
        if _slots is None:
            _slots = threading.BoundedSemaphore(_int_env("GCON_GITHUB_MAX_CONCURRENT_CLONES", DEFAULT_MAX_CONCURRENT))
        return _slots


def _rmtree(path: str) -> None:
    def _writable(func, p, _exc):
        try:
            os.chmod(p, stat.S_IWRITE)
            func(p)
        except OSError:
            pass
    shutil.rmtree(path, onerror=_writable)


def _scrub(text: str, token: Optional[str]) -> str:
    return text.replace(token, "***") if token and text else text


def fetch_bundle(code_store, org_id, source: str, token: Optional[str]) -> Dict[str, object]:
    """Fetch `source` ('owner/repo@ref') and store it as a code bundle of `org_id`. Returns
    {"code_bundle", "repo", "ref", "commit", "size", "files", "skipped"}. Raises SourceError."""
    owner, repo, ref = parse(source)
    if shutil.which("git") is None:
        logger.error("GitHub jobs need the `git` program on the coordinator, and it is not installed.")
        raise SourceError("unavailable", "Running code from GitHub is not available on this deployment.", 503)
    timeout = _int_env("GCON_GITHUB_CLONE_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS)
    slot = _semaphore()
    if not slot.acquire(timeout=30):
        raise SourceError("busy", "Too many GitHub fetches are running. Try again in a moment.", 503)
    workdir = tempfile.mkdtemp(prefix="gcon-github-")
    try:
        out_zip = os.path.join(workdir, "bundle.zip")
        request = {
            "owner": owner, "repo": repo, "ref": ref, "token": token, "workdir": workdir, "out_zip": out_zip,
            "timeout": timeout,
            "max_fetch_bytes": _int_env("GCON_GITHUB_MAX_FETCH_BYTES", DEFAULT_MAX_FETCH_BYTES),
            "max_files": cb.max_files(), "max_unpacked_bytes": cb.max_unpacked_bytes(), "max_zip_bytes": cb.max_bundle_bytes(),
        }
        try:
            done = subprocess.run(
                [sys.executable, _FETCHER], input=json.dumps(request).encode("utf-8"), capture_output=True,
                timeout=timeout + 20, cwd=workdir,
                env={k: v for k, v in os.environ.items() if k in ("PATH", "SYSTEMROOT", "SystemRoot", "TEMP", "TMP", "TMPDIR",
                                                                 "SSL_CERT_FILE", "SSL_CERT_DIR", "GIT_SSL_CAINFO")},
            )
        except subprocess.TimeoutExpired:
            raise SourceError("timeout", "Fetching the repository took too long.", 504)
        try:
            answer = json.loads(done.stdout.decode("utf-8") or "{}")
        except ValueError:
            answer = {}
        if not answer.get("ok"):
            logger.warning("GitHub fetch for org %s failed: %s", org_id, _scrub(str(answer.get("code")), token))
            code = answer.get("code") or "failed"
            status = {"unavailable": 502, "timeout": 504}.get(code, 400)
            raise SourceError(code, str(answer.get("message") or "Fetching the repository failed."), status)
        commit = answer.get("commit")
        if not (isinstance(commit, str) and len(commit) == 40 and all(c in "0123456789abcdef" for c in commit)):
            raise SourceError("failed", "Fetching the repository failed.", 502)
        with open(out_zip, "rb") as fh:
            data = fh.read()
        try:
            stored = code_store.put(org_id, data)
        except cb.BundleError as exc:
            raise SourceError("unsupported", f"The repository cannot be used as a bundle: {exc}")
        return {
            "code_bundle": stored["hash"], "repo": f"{owner}/{repo}", "ref": ref, "commit": answer["commit"],
            "size": stored["size"], "files": stored["files"], "skipped": answer.get("skipped") or [],
        }
    finally:
        slot.release()
        _rmtree(workdir)
