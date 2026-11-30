"""
Code bundles: the customer's own code, uploaded to the coordinator as one zip file and run by a worker.

A bundle is addressed by the sha256 of its bytes. The same checks run twice, because neither side may trust the
other: the coordinator checks a bundle when it is uploaded, and the worker checks it again (against the hash it was
told to expect) before it unpacks a single file.

What is refused, and why:
  * a file name that is absolute, has a drive letter, contains "..", a backslash or an empty part ("zip-slip":
    a name that would write outside the unpack directory);
  * a symbolic link, or any entry that is not a plain file or directory (a link inside a bundle could later be
    followed to a file on the worker);
  * an encrypted entry (it cannot be inspected);
  * more files, or more unpacked bytes, than the limits below (a small zip can unpack to something enormous).
"""
import hashlib
import os
import stat
import zipfile
from typing import List

# Placeholders to confirm. Each can be changed by environment variable on the coordinator and on the worker.
DEFAULT_MAX_BUNDLE_BYTES = 50 * 1024 * 1024          # the uploaded zip
DEFAULT_MAX_UNPACKED_BYTES = 200 * 1024 * 1024       # everything it unpacks to
DEFAULT_MAX_FILES = 10_000


class BundleError(ValueError):
    """The bundle is not acceptable. The message says why and is safe to show to the customer."""


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def max_bundle_bytes() -> int:
    return _int_env("GCON_CODE_BUNDLE_MAX_BYTES", DEFAULT_MAX_BUNDLE_BYTES)


def max_unpacked_bytes() -> int:
    return _int_env("GCON_CODE_BUNDLE_MAX_UNPACKED_BYTES", DEFAULT_MAX_UNPACKED_BYTES)


def max_files() -> int:
    return _int_env("GCON_CODE_BUNDLE_MAX_FILES", DEFAULT_MAX_FILES)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def is_sha256(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def check_member_name(name: str) -> None:
    """Refuse a name that could write outside the unpack directory. Raises BundleError."""
    if not name or "\x00" in name:
        raise BundleError("The zip contains an entry with an empty or invalid name.")
    if "\\" in name:
        raise BundleError(f"The zip entry '{name}' uses a backslash; use forward slashes in paths.")
    if name.startswith("/") or (len(name) > 1 and name[1] == ":"):
        raise BundleError(f"The zip entry '{name}' has an absolute path.")
    parts = name.rstrip("/").split("/")
    if any(part in ("", "..") for part in parts):
        raise BundleError(f"The zip entry '{name}' would write outside the code directory.")


def _check_entry(info: zipfile.ZipInfo) -> None:
    check_member_name(info.filename)
    if info.flag_bits & 0x1:
        raise BundleError(f"The zip entry '{info.filename}' is encrypted.")
    mode = info.external_attr >> 16
    kind = stat.S_IFMT(mode)
    if kind not in (0, stat.S_IFREG, stat.S_IFDIR):
        what = "a symbolic link" if kind == stat.S_IFLNK else "not a plain file"
        raise BundleError(f"The zip entry '{info.filename}' is {what}. Symbolic links are not allowed in a bundle.")


def inspect_zip(path: str) -> List[zipfile.ZipInfo]:
    """Open `path` as a zip and check every entry and the totals. Returns the file entries. Raises BundleError."""
    try:
        archive = zipfile.ZipFile(path)
    except (zipfile.BadZipFile, OSError) as exc:
        raise BundleError(f"The upload is not a valid zip file ({exc}).")
    with archive:
        infos = archive.infolist()
        if len(infos) > max_files():
            raise BundleError(f"The zip has {len(infos)} entries; the limit is {max_files()}.")
        total = 0
        files = []
        seen = set()
        for info in infos:
            _check_entry(info)
            key = info.filename.rstrip("/")
            if key in seen:
                raise BundleError(f"The zip lists '{info.filename}' more than once.")
            seen.add(key)
            if not info.is_dir():
                total += info.file_size
                files.append(info)
        if total > max_unpacked_bytes():
            raise BundleError(
                f"The zip unpacks to {total} bytes; the limit is {max_unpacked_bytes()}."
            )
        if not files:
            raise BundleError("The zip contains no files.")
    return files


def check_zip_bytes_header(data: bytes) -> None:
    if len(data) > max_bundle_bytes():
        raise BundleError(f"The bundle is {len(data)} bytes; the limit is {max_bundle_bytes()}.")


def safe_extract(zip_path: str, dest: str) -> int:
    """Unpack `zip_path` into the existing directory `dest` and return the number of files written.

    Inspects first, then writes each file itself (never zipfile.extract), counting the bytes really written so a
    zip that lies about its sizes still cannot exceed the limit. Raises BundleError."""
    files = inspect_zip(zip_path)
    dest_real = os.path.realpath(dest)
    budget = max_unpacked_bytes()
    written_total = 0
    with zipfile.ZipFile(zip_path) as archive:
        for info in archive.infolist():
            target = os.path.realpath(os.path.join(dest_real, *info.filename.rstrip("/").split("/")))
            if target != dest_real and not target.startswith(dest_real + os.sep):
                raise BundleError(f"The zip entry '{info.filename}' would write outside the code directory.")
            if info.is_dir():
                os.makedirs(target, exist_ok=True)
                continue
            os.makedirs(os.path.dirname(target), exist_ok=True)
            # O_EXCL: never write through something that already exists at the target (a link, a file).
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            with os.fdopen(fd, "wb") as out, archive.open(info) as src:
                for block in iter(lambda: src.read(1024 * 1024), b""):
                    written_total += len(block)
                    if written_total > budget:
                        raise BundleError(f"The zip unpacks to more than the limit of {budget} bytes.")
                    out.write(block)
            if (info.external_attr >> 16) & 0o100:  # keep "executable" for a script that had it
                os.chmod(target, 0o755)
    return len(files)
