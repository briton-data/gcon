"""Builds the code bundle `gcon run --code` uploads: your folder as one zip, and optionally the wheels your
requirements need, so the worker can install them without a network.

The same folder always gives the same zip (sorted names, fixed timestamps), so the same code has the same hash.
Nothing here talks to GCON. Anything the server would refuse is refused here first, with the file's name.
"""
import fnmatch
import io
import os
import stat
import subprocess
import sys
import tempfile
import zipfile

# Never uploaded: version-control data, caches and local environments.
SKIP_DIRS = {".git", "__pycache__", ".venv", "venv"}
SKIP_SUFFIXES = (".pyc",)
# Also left out: whatever .gitignore ignores (read through git, so only inside a git repository) and whatever the
# folder's own .gconignore lists. Secrets such as .env belong in one of them.
IGNORE_FILE = ".gconignore"
RESERVED = ".gcon"          # the worker looks for the offline wheels under .gcon/
FIXED_TIME = (1980, 1, 1, 0, 0, 0)

# The worker image is python:3.12-slim on Linux unless the operator changed GCON_JOB_DOCKER_IMAGE: wheels must be
# for that, not for the machine this CLI runs on.
DEFAULT_PYTHON = "3.12"
DEFAULT_PLATFORM = "manylinux2014_x86_64"


class BundleError(Exception):
    pass


def _ignore_rules(code_dir):
    """The patterns in the folder's .gconignore: one per line, blank lines and # comments skipped. A pattern is matched
    like a .gitignore line without negation: `name` (any file or folder of that name, at any depth), `dir/` (a folder),
    `/path` or `a/b` (from the top of the folder), `*` and `?` as wildcards. `!` (un-ignore) is refused, not guessed."""
    path = os.path.join(code_dir, IGNORE_FILE)
    if not os.path.isfile(path):
        return []
    rules = []
    with open(path, encoding="utf-8") as fh:
        for number, line in enumerate(fh.read().splitlines(), 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("!"):
                raise BundleError("%s line %d: '!' (un-ignore) is not supported; remove the line or list what to skip."
                                  % (IGNORE_FILE, number))
            rules.append(line)
    return rules


def _ignored(rel, rules, is_dir=False):
    """Does a rule in .gconignore skip this path (relative to the folder, with / separators)? `is_dir` says the path
    is itself a folder, which a `dir/` rule may then match."""
    parts = rel.split("/")
    for rule in rules:
        anchored = rule.startswith("/")
        pattern = rule.lstrip("/")
        dir_only = pattern.endswith("/")
        pattern = pattern.rstrip("/")
        if not pattern:
            continue
        # the folders on the way to the path, and the path itself unless a `dir/` rule needs it to be a folder
        upto = len(parts) if (is_dir or not dir_only) else len(parts) - 1
        if "/" not in pattern and not anchored:
            if any(fnmatch.fnmatchcase(name, pattern) for name in parts[:upto]):
                return True
        elif any(fnmatch.fnmatchcase("/".join(parts[:i]), pattern) for i in range(1, upto + 1)):
            return True
    return False


def _git_listed(code_dir):
    """Paths (relative to code_dir) git would track or add: tracked files plus untracked ones that .gitignore does not
    ignore. None when code_dir is not inside a git repository or git is not installed: then only .gconignore applies."""
    try:
        out = subprocess.run(["git", "-C", code_dir, "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                             capture_output=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if out.returncode != 0:
        return None
    names = [n.decode("utf-8", "surrogateescape") for n in out.stdout.split(b"\0") if n]
    return sorted(n for n in set(names) if os.path.lexists(os.path.join(code_dir, n)))   # a tracked file may be deleted


def _entries(code_dir):
    """[(archive name, path on disk)] for every file under code_dir, sorted. Refuses links and reserved names."""
    rules = _ignore_rules(code_dir)
    listed = _git_listed(code_dir)
    found = []
    if listed is not None:
        walk = [(os.path.join(code_dir, rel.replace("/", os.sep)), rel) for rel in listed]
        candidates = [(path, rel) for path, rel in walk
                      if not (set(rel.split("/")[:-1]) & SKIP_DIRS) and not rel.endswith(SKIP_SUFFIXES)
                      and not _ignored(rel, rules)]
        for path, rel in candidates:
            if os.path.islink(path):
                raise BundleError("%s is a symbolic link; links are not allowed in a bundle." % rel)
            if not stat.S_ISREG(os.lstat(path).st_mode):
                raise BundleError("%s is not a plain file." % rel)
            if rel == RESERVED or rel.startswith(RESERVED + "/"):
                raise BundleError("%s: the %s folder is reserved by GCON; rename it." % (rel, RESERVED))
            found.append((rel, path))
        return found
    for root, dirs, files in os.walk(code_dir, followlinks=False):
        dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS and not _ignored(
            os.path.relpath(os.path.join(root, d), code_dir).replace(os.sep, "/"), rules, is_dir=True))
        for d in dirs:
            if os.path.islink(os.path.join(root, d)):
                raise BundleError("%s is a symbolic link; links are not allowed in a bundle." % os.path.join(root, d))
        for name in sorted(files):
            if name.endswith(SKIP_SUFFIXES):
                continue
            path = os.path.join(root, name)
            rel = os.path.relpath(path, code_dir).replace(os.sep, "/")
            if _ignored(rel, rules):
                continue
            if os.path.islink(path):
                raise BundleError("%s is a symbolic link; links are not allowed in a bundle." % rel)
            if not stat.S_ISREG(os.lstat(path).st_mode):
                raise BundleError("%s is not a plain file." % rel)
            if rel == RESERVED or rel.startswith(RESERVED + "/"):
                raise BundleError("%s: the %s folder is reserved by GCON; rename it." % (rel, RESERVED))
            found.append((rel, path))
    return found


def download_wheels(requirements, dest, python_version=DEFAULT_PYTHON, platform=DEFAULT_PLATFORM, run=subprocess.run):
    """pip download everything `requirements` names, for the worker's Python and platform, into `dest`."""
    cmd = [sys.executable, "-m", "pip", "download", "-r", requirements, "-d", dest, "--only-binary=:all:",
           "--python-version", python_version, "--platform", platform, "--implementation", "cp",
           "--disable-pip-version-check", "--no-input"]
    proc = run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        raise BundleError("pip could not download the wheels for %s on %s (every package needs a prebuilt wheel):\n%s"
                          % (python_version, platform, (proc.stderr or proc.stdout or "").strip()[-1500:]))


def build(code_dir, requirements=None, python_version=DEFAULT_PYTHON, platform=DEFAULT_PLATFORM, run=subprocess.run):
    """Return (zip bytes, number of files). Raises BundleError."""
    if not os.path.isdir(code_dir):
        raise BundleError("%s is not a folder." % code_dir)
    entries = _entries(code_dir)
    if requirements and not os.path.isfile(requirements):
        raise BundleError("%s is not a file." % requirements)
    extra = []
    tmp = tempfile.TemporaryDirectory(prefix="gcon-wheels-") if requirements else None
    try:
        if requirements:
            download_wheels(requirements, tmp.name, python_version, platform, run=run)
            extra.append((RESERVED + "/requirements.txt", requirements))
            for name in sorted(os.listdir(tmp.name)):
                extra.append(("%s/wheels/%s" % (RESERVED, name), os.path.join(tmp.name, name)))
        if not entries and not extra:
            raise BundleError("%s has no files to upload." % code_dir)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for name, path in entries + extra:
                info = zipfile.ZipInfo(name, FIXED_TIME)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = (stat.S_IFREG | (0o755 if os.access(path, os.X_OK) else 0o644)) << 16
                with open(path, "rb") as fh:
                    z.writestr(info, fh.read())
        return buf.getvalue(), len(entries) + len(extra)
    finally:
        if tmp is not None:
            tmp.cleanup()
