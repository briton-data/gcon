"""
Where the coordinator keeps the files that travel with a job: code bundles going out to workers, and output
files coming back.

Nothing a customer or a worker names ever becomes a path on this machine. Directory names are hashes of the
organization / job / node ids, and files are stored under the sha256 of their bytes; the names a customer sees
(`train.py`, `results/metrics.json`) live only in a small manifest.

CodeBundleStore   <root>/code_bundles/<hash of org id>/<bundle sha256>.zip
OutputStore       <root>/job_outputs/<hash of job id>/<hash of node id>/{manifest.json, blobs/<sha256>}

<root> is GCON_CODE_STORE_DIR, else the coordinator's data directory (so it follows the Railway volume).
Both directories are created on first write, not at start-up.
"""
import hashlib
import json
import os
import shutil
import tempfile
import threading
from typing import Dict, List, Optional

from gcon.execution import code_bundle as cb

DEFAULT_MAX_OUTPUT_BYTES = 20 * 1024 * 1024   # all output files of one job on one worker; placeholder to confirm
DEFAULT_MAX_OUTPUT_FILES = 100


def max_output_bytes() -> int:
    return cb._int_env("GCON_JOB_OUTPUT_MAX_BYTES", DEFAULT_MAX_OUTPUT_BYTES)


def max_output_files() -> int:
    return cb._int_env("GCON_JOB_OUTPUT_MAX_FILES", DEFAULT_MAX_OUTPUT_FILES)


def _key(value) -> str:
    return hashlib.sha256(str(value if value is not None else "").encode("utf-8")).hexdigest()[:32]


def default_root() -> str:
    explicit = os.environ.get("GCON_CODE_STORE_DIR")
    if explicit:
        return explicit
    from gcon.config import resolve_data_dir  # imported here: config reads the environment when called
    return os.path.join(resolve_data_dir(), "files")


def _atomic_write(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class CodeBundleStore:
    def __init__(self, root: Optional[str] = None):
        self._root = root

    @property
    def root(self) -> str:
        return os.path.join(self._root or default_root(), "code_bundles")

    def _path(self, org_id, bundle_hash: str) -> str:
        return os.path.join(self.root, _key(org_id), f"{bundle_hash}.zip")

    def put(self, org_id, data: bytes) -> Dict[str, object]:
        """Check and keep one uploaded bundle for an organization. Returns {"hash", "size", "files"}.
        Raises BundleError. Uploading the same bytes again is harmless and returns the same hash."""
        cb.check_zip_bytes_header(data)
        digest = cb.sha256_hex(data)
        path = self._path(org_id, digest)
        # The bytes are checked from a private temporary file first, so a bad upload leaves nothing behind.
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".upload-")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            files = cb.inspect_zip(tmp)
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        return {"hash": digest, "size": len(data), "files": len(files)}

    def path(self, org_id, bundle_hash) -> Optional[str]:
        """The stored file for this organization's bundle, or None. Another organization's bundle is None."""
        if not cb.is_sha256(bundle_hash):
            return None
        path = self._path(org_id, bundle_hash)
        return path if os.path.isfile(path) else None

    def exists(self, org_id, bundle_hash) -> bool:
        return self.path(org_id, bundle_hash) is not None

    def purge_older_than(self, cutoff_epoch: float, keep_hashes=()) -> int:
        """Delete stored bundles last written before `cutoff_epoch` (seconds since 1970), except those whose hash is in
        `keep_hashes` (a bundle a queued or running job still needs). Uploading the same bytes again rewrites the file,
        so a bundle in use today is not old. Returns how many were deleted; an organization's folder left empty goes too."""
        keep = set(keep_hashes)
        removed = 0
        try:
            org_dirs = [e.path for e in os.scandir(self.root) if e.is_dir()]
        except OSError:
            return 0
        for org_dir in org_dirs:
            try:
                names = os.listdir(org_dir)
            except OSError:
                continue
            for name in names:
                if not name.endswith(".zip") or name[:-4] in keep:
                    continue
                path = os.path.join(org_dir, name)
                try:
                    if os.path.getmtime(path) < cutoff_epoch:
                        os.unlink(path)
                        removed += 1
                except OSError:
                    pass
            try:
                os.rmdir(org_dir)            # only succeeds when empty
            except OSError:
                pass
        return removed


class OutputRejected(Exception):
    """An upload from a worker broke a rule; the message goes back to the worker."""


class OutputUpload:
    """One worker's upload of the output files of one job. Nothing becomes visible until commit()."""

    def __init__(self, store: "OutputStore", job_id: str, node_id: str):
        self._store = store
        self.job_id, self.node_id = job_id, node_id
        self._dir = store._node_dir(job_id, node_id)
        self._files: Dict[str, Dict[str, object]] = {}
        self._current: Optional[Dict[str, object]] = None
        self.total_bytes = 0

    def add_chunk(self, path: str, data: bytes, end_of_file: bool) -> None:
        if self._current is None or self._current["path"] != path:
            if self._current is not None:
                raise OutputRejected(f"'{self._current['path']}' was not finished before '{path}' started.")
            try:
                cb.check_member_name(path)
            except cb.BundleError as exc:
                raise OutputRejected(str(exc))
            if path.endswith("/") or len(path) > 300:
                raise OutputRejected(f"'{path}' is not an acceptable output file name.")
            if path in self._files:
                raise OutputRejected(f"'{path}' was sent twice.")
            if len(self._files) >= max_output_files():
                raise OutputRejected(f"More than {max_output_files()} output files.")
            os.makedirs(os.path.join(self._dir, "blobs"), exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=os.path.join(self._dir, "blobs"), prefix=".incoming-")
            self._current = {"path": path, "fd": fd, "tmp": tmp, "hash": hashlib.sha256(), "size": 0}
        cur = self._current
        self.total_bytes += len(data)
        if self.total_bytes > max_output_bytes():
            self.abort()
            raise OutputRejected(f"The output files are larger than the limit of {max_output_bytes()} bytes.")
        os.write(cur["fd"], data)
        cur["hash"].update(data)
        cur["size"] += len(data)
        if end_of_file:
            os.close(cur["fd"])
            digest = cur["hash"].hexdigest()
            os.replace(cur["tmp"], os.path.join(self._dir, "blobs", digest))
            self._files[path] = {"path": path, "sha256": digest, "size": cur["size"]}
            self._current = None

    def abort(self) -> None:
        cur, self._current = self._current, None
        if cur is not None:
            try:
                os.close(cur["fd"])
            except OSError:
                pass
            try:
                os.unlink(cur["tmp"])
            except OSError:
                pass

    def commit(self) -> List[Dict[str, object]]:
        if self._current is not None:
            unfinished = self._current["path"]
            self.abort()
            raise OutputRejected(f"'{unfinished}' was not finished.")
        manifest = sorted(self._files.values(), key=lambda f: f["path"])
        _atomic_write(os.path.join(self._dir, "manifest.json"), json.dumps(manifest).encode("utf-8"))
        return manifest


class OutputStore:
    def __init__(self, root: Optional[str] = None):
        self._root = root
        self._lock = threading.Lock()

    @property
    def root(self) -> str:
        return os.path.join(self._root or default_root(), "job_outputs")

    def _node_dir(self, job_id, node_id) -> str:
        return os.path.join(self.root, _key(job_id), _key(node_id))

    def begin(self, job_id: str, node_id: str) -> OutputUpload:
        return OutputUpload(self, job_id, node_id)

    def manifest(self, job_id: str, node_id: str) -> List[Dict[str, object]]:
        """What this node uploaded for this job: [{"path", "sha256", "size"}], sorted by path; [] if nothing."""
        try:
            with open(os.path.join(self._node_dir(job_id, node_id), "manifest.json"), "rb") as fh:
                return json.loads(fh.read().decode("utf-8"))
        except (OSError, ValueError):
            return []

    def blob_path(self, job_id: str, node_id: str, sha256: str) -> Optional[str]:
        if not cb.is_sha256(sha256):
            return None
        path = os.path.join(self._node_dir(job_id, node_id), "blobs", sha256)
        return path if os.path.isfile(path) else None

    def purge_older_than(self, cutoff_epoch: float, keep_job_ids=()) -> int:
        """Delete the output folders of jobs whose newest file is older than `cutoff_epoch`, except jobs in
        `keep_job_ids` (still queued or running). Returns how many job folders were deleted. The receipt keeps the
        file names and hashes; the files themselves are gone, so downloading them reports "not found"."""
        keep = {_key(j) for j in keep_job_ids}
        removed = 0
        try:
            job_dirs = [e for e in os.scandir(self.root) if e.is_dir()]
        except OSError:
            return 0
        for entry in job_dirs:
            if entry.name in keep:
                continue
            newest = 0.0
            for root_dir, _dirs, files in os.walk(entry.path):
                for name in files:
                    try:
                        newest = max(newest, os.path.getmtime(os.path.join(root_dir, name)))
                    except OSError:
                        pass
            if newest == 0.0:
                try:
                    newest = entry.stat().st_mtime       # an empty folder is as old as the folder
                except OSError:
                    continue
            if newest < cutoff_epoch:
                with self._lock:
                    shutil.rmtree(entry.path, ignore_errors=True)
                removed += 1
        return removed

