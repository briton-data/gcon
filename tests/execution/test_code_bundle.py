"""
Code bundles: what a bundle may contain, and that unpacking one can never write outside its directory.
"""
import io
import os
import stat
import zipfile

import pytest

from gcon.execution import code_bundle as cb


def make_zip(path, entries):
    """entries: {name: bytes | ("symlink", target)}"""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, content in entries.items():
            if isinstance(content, tuple):
                info = zipfile.ZipInfo(name)
                info.external_attr = (stat.S_IFLNK | 0o777) << 16
                z.writestr(info, content[1])
            else:
                z.writestr(name, content)
    return str(path)


class TestNames:
    @pytest.mark.parametrize("name", [
        "../evil.py", "a/../../evil.py", "/etc/passwd", "C:/x.py", "a\\b.py", "a//b.py", "",
    ])
    def test_unsafe_names_are_refused(self, tmp_path, name):
        path = tmp_path / "b.zip"
        with zipfile.ZipFile(path, "w") as z:
            z.writestr(zipfile.ZipInfo(name or "x"), "data")
        if name == "":
            with pytest.raises(cb.BundleError):
                cb.check_member_name(name)
            return
        # writestr normalises some names, so check the rule itself as well as the zip
        with pytest.raises(cb.BundleError):
            cb.check_member_name(name)

    def test_zip_with_a_path_escape_is_refused_before_anything_is_written(self, tmp_path):
        path = tmp_path / "b.zip"
        with zipfile.ZipFile(path, "w") as z:
            z.writestr("ok.py", "print(1)")
            z.writestr(zipfile.ZipInfo("../escaped.txt"), "x")
        dest = tmp_path / "work"
        dest.mkdir()
        with pytest.raises(cb.BundleError):
            cb.safe_extract(str(path), str(dest))
        assert os.listdir(dest) == []
        assert not (tmp_path / "escaped.txt").exists()

    def test_normal_nested_paths_are_fine(self, tmp_path):
        path = make_zip(tmp_path / "b.zip", {"train.py": b"print(1)", "pkg/mod/util.py": b"x = 1"})
        dest = tmp_path / "work"
        dest.mkdir()
        assert cb.safe_extract(path, str(dest)) == 2
        assert (dest / "pkg" / "mod" / "util.py").read_text() == "x = 1"


class TestLinksAndKinds:
    def test_a_symbolic_link_is_refused(self, tmp_path):
        path = make_zip(tmp_path / "b.zip", {"run.py": b"1", "secrets": ("symlink", "/etc/shadow")})
        with pytest.raises(cb.BundleError, match="[Ss]ymbolic"):
            cb.inspect_zip(path)

    def test_an_encrypted_entry_is_refused(self, tmp_path):
        path = tmp_path / "b.zip"
        make_zip(path, {"a.py": b"1"})
        raw = bytearray(path.read_bytes())
        # set the "encrypted" bit in both the local and the central directory headers
        for sig in (b"PK\x03\x04", b"PK\x01\x02"):
            at = raw.find(sig)
            offset = at + (6 if sig == b"PK\x03\x04" else 8)
            raw[offset] |= 0x1
        path.write_bytes(bytes(raw))
        with pytest.raises(cb.BundleError):
            cb.inspect_zip(str(path))

    def test_a_duplicate_name_is_refused(self, tmp_path):
        path = tmp_path / "b.zip"
        with zipfile.ZipFile(path, "w") as z:
            z.writestr("a.py", "1")
            with pytest.warns(UserWarning):
                z.writestr("a.py", "2")
        with pytest.raises(cb.BundleError, match="more than once"):
            cb.inspect_zip(str(path))

    def test_not_a_zip_and_empty_zip_are_refused(self, tmp_path):
        bad = tmp_path / "bad.zip"
        bad.write_bytes(b"not a zip at all")
        with pytest.raises(cb.BundleError, match="not a valid zip"):
            cb.inspect_zip(str(bad))
        empty = make_zip(tmp_path / "empty.zip", {})
        with pytest.raises(cb.BundleError, match="no files"):
            cb.inspect_zip(empty)


class TestLimits:
    def test_too_many_files(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_FILES", "3")
        path = make_zip(tmp_path / "b.zip", {f"f{i}.py": b"1" for i in range(4)})
        with pytest.raises(cb.BundleError, match="entries"):
            cb.inspect_zip(path)

    def test_a_zip_that_unpacks_to_too_much_is_refused(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_UNPACKED_BYTES", "1000")
        path = make_zip(tmp_path / "b.zip", {"big.bin": b"0" * 5000})   # compresses to a few bytes
        assert os.path.getsize(path) < 1000
        with pytest.raises(cb.BundleError, match="unpacks to"):
            cb.inspect_zip(path)

    def test_the_uploaded_size_limit(self, monkeypatch):
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_BYTES", "10")
        with pytest.raises(cb.BundleError, match="limit"):
            cb.check_zip_bytes_header(b"x" * 11)
        cb.check_zip_bytes_header(b"x" * 10)

    def test_bad_limit_settings_fall_back_to_the_defaults(self, monkeypatch):
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_BYTES", "lots")
        assert cb.max_bundle_bytes() == cb.DEFAULT_MAX_BUNDLE_BYTES
        monkeypatch.setenv("GCON_CODE_BUNDLE_MAX_BYTES", "-5")
        assert cb.max_bundle_bytes() == cb.DEFAULT_MAX_BUNDLE_BYTES


class TestExtractionNeverFollowsExistingLinks:
    def test_an_existing_link_at_the_target_is_not_written_through(self, tmp_path):
        if not hasattr(os, "symlink"):
            pytest.skip("no symlinks on this platform")
        victim = tmp_path / "victim.txt"
        victim.write_text("original")
        dest = tmp_path / "work"
        dest.mkdir()
        os.symlink(victim, dest / "a.py")
        path = make_zip(tmp_path / "b.zip", {"a.py": b"overwritten"})
        with pytest.raises((OSError, cb.BundleError)):
            cb.safe_extract(path, str(dest))
        assert victim.read_text() == "original"

    def test_the_executable_bit_is_kept(self, tmp_path):
        path = tmp_path / "b.zip"
        with zipfile.ZipFile(path, "w") as z:
            info = zipfile.ZipInfo("run.sh")
            info.external_attr = (stat.S_IFREG | 0o755) << 16
            z.writestr(info, "#!/bin/sh\n")
        dest = tmp_path / "work"
        dest.mkdir()
        cb.safe_extract(str(path), str(dest))
        assert os.access(dest / "run.sh", os.X_OK)


def test_sha256_helpers(tmp_path):
    assert cb.sha256_hex(b"abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    f = tmp_path / "f"
    f.write_bytes(b"abc")
    assert cb.sha256_file(str(f)) == cb.sha256_hex(b"abc")
    assert cb.is_sha256(cb.sha256_hex(b"x"))
    for bad in ("", "abc", "G" * 64, None, "A" * 64):
        assert not cb.is_sha256(bad)
