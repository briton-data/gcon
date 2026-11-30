import io
import os
import stat
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from gcon_cli import bundle  # noqa: E402


def tree(files, mode=None):
    root = tempfile.mkdtemp(prefix="gcon-bundle-test-")
    for name, content in files.items():
        path = os.path.join(root, *name.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(content)
    return root


def names(data):
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        return sorted(z.namelist())


class BuildTests(unittest.TestCase):
    def test_files_are_zipped_with_forward_slash_names(self):
        root = tree({"train.py": b"1", "pkg/util.py": b"2"})
        data, n = bundle.build(root)
        self.assertEqual(n, 2)
        self.assertEqual(names(data), ["pkg/util.py", "train.py"])

    def test_same_folder_same_bytes_and_a_change_changes_them(self):
        root = tree({"a.py": b"1", "b/c.py": b"2"})
        first = bundle.build(root)[0]
        self.assertEqual(first, bundle.build(root)[0])
        with open(os.path.join(root, "a.py"), "wb") as fh:
            fh.write(b"changed")
        self.assertNotEqual(first, bundle.build(root)[0])

    def test_git_caches_and_environments_are_left_out(self):
        root = tree({"a.py": b"1", ".git/config": b"x", "__pycache__/a.pyc": b"x", "m.pyc": b"x", ".venv/bin/p": b"x",
                     "venv/bin/p": b"x", "sub/__pycache__/b.pyc": b"x"})
        self.assertEqual(names(bundle.build(root)[0]), ["a.py"])

    def test_a_symbolic_link_is_refused_with_its_name(self):
        if not hasattr(os, "symlink"):
            self.skipTest("no symlinks here")
        root = tree({"a.py": b"1"})
        os.symlink("/etc/passwd", os.path.join(root, "pw"))
        with self.assertRaises(bundle.BundleError) as cm:
            bundle.build(root)
        self.assertIn("pw", str(cm.exception))

    def test_a_linked_folder_is_refused(self):
        if not hasattr(os, "symlink"):
            self.skipTest("no symlinks here")
        root = tree({"a.py": b"1"})
        os.symlink(tempfile.gettempdir(), os.path.join(root, "tmp"))
        with self.assertRaises(bundle.BundleError):
            bundle.build(root)

    def test_the_reserved_folder_is_refused(self):
        with self.assertRaises(bundle.BundleError) as cm:
            bundle.build(tree({".gcon/x": b"1", "a.py": b"1"}))
        self.assertIn("reserved", str(cm.exception))

    def test_a_missing_or_empty_folder_is_refused(self):
        with self.assertRaises(bundle.BundleError):
            bundle.build("/no/such/folder")
        with self.assertRaises(bundle.BundleError):
            bundle.build(tempfile.mkdtemp())

    def test_an_executable_script_stays_executable(self):
        if os.name == "nt":
            self.skipTest("no exec bit on Windows")
        root = tree({"run.sh": b"#!/bin/sh\n", "a.py": b"1"})
        os.chmod(os.path.join(root, "run.sh"), 0o755)
        with zipfile.ZipFile(io.BytesIO(bundle.build(root)[0])) as z:
            self.assertTrue((z.getinfo("run.sh").external_attr >> 16) & stat.S_IXUSR)
            self.assertFalse((z.getinfo("a.py").external_attr >> 16) & stat.S_IXUSR)


class WheelsTests(unittest.TestCase):
    def fake_pip(self, calls, fail=False):
        def run(cmd, capture_output=True, text=True):
            calls.append(cmd)
            if fail:
                return type("P", (), {"returncode": 1, "stdout": "", "stderr": "no matching distribution"})()
            dest = cmd[cmd.index("-d") + 1]
            with open(os.path.join(dest, "left_pad-1.0-py3-none-any.whl"), "wb") as fh:
                fh.write(b"wheel")
            return type("P", (), {"returncode": 0, "stdout": "", "stderr": ""})()
        return run

    def test_wheels_and_requirements_go_under_the_reserved_folder(self):
        root = tree({"a.py": b"1"})
        req = os.path.join(tempfile.mkdtemp(), "requirements.txt")
        with open(req, "w") as fh:
            fh.write("left-pad==1.0\n")
        calls = []
        data, n = bundle.build(root, req, run=self.fake_pip(calls))
        self.assertEqual(names(data), [".gcon/requirements.txt", ".gcon/wheels/left_pad-1.0-py3-none-any.whl", "a.py"])
        self.assertEqual(n, 3)

    def test_pip_is_asked_for_the_workers_python_and_platform_not_this_machines(self):
        req = os.path.join(tempfile.mkdtemp(), "r.txt")
        open(req, "w").write("x\n")
        calls = []
        bundle.build(tree({"a.py": b"1"}), req, python_version="3.11", platform="manylinux2014_aarch64", run=self.fake_pip(calls))
        cmd = calls[0]
        self.assertEqual(cmd[cmd.index("--python-version") + 1], "3.11")
        self.assertEqual(cmd[cmd.index("--platform") + 1], "manylinux2014_aarch64")
        self.assertIn("--only-binary=:all:", cmd)

    def test_default_is_the_worker_image(self):
        req = os.path.join(tempfile.mkdtemp(), "r.txt")
        open(req, "w").write("x\n")
        calls = []
        bundle.build(tree({"a.py": b"1"}), req, run=self.fake_pip(calls))
        cmd = calls[0]
        self.assertEqual((cmd[cmd.index("--python-version") + 1], cmd[cmd.index("--platform") + 1]), ("3.12", "manylinux2014_x86_64"))

    def test_a_failed_download_is_reported_with_pips_message(self):
        req = os.path.join(tempfile.mkdtemp(), "r.txt")
        open(req, "w").write("x\n")
        with self.assertRaises(bundle.BundleError) as cm:
            bundle.build(tree({"a.py": b"1"}), req, run=self.fake_pip([], fail=True))
        self.assertIn("no matching distribution", str(cm.exception))

    def test_a_missing_requirements_file_is_refused(self):
        with self.assertRaises(bundle.BundleError):
            bundle.build(tree({"a.py": b"1"}), "/no/requirements.txt")


if __name__ == "__main__":
    unittest.main()
