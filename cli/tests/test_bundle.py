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


class IgnoreTests(unittest.TestCase):
    """.gconignore everywhere; .gitignore too inside a git repository (read through git itself)."""

    def test_gconignore_names_folders_and_wildcards(self):
        root = tree({"a.py": b"1", ".gconignore": b"# secrets\n.env\ndata/\n*.log\n/notes.txt\n",
                     ".env": b"SECRET=1", "sub/.env": b"SECRET=2", "data/big.bin": b"x", "sub/data/x.bin": b"x",
                     "run.log": b"x", "sub/run.log": b"x", "notes.txt": b"x", "sub/notes.txt": b"keep"})
        self.assertEqual(names(bundle.build(root)[0]), [".gconignore", "a.py", "sub/notes.txt"])

    def test_a_folder_rule_does_not_hide_a_file_of_that_name(self):
        root = tree({".gconignore": b"data/\n", "data": b"i am a file", "a.py": b"1"})
        self.assertEqual(names(bundle.build(root)[0]), [".gconignore", "a.py", "data"])

    def test_a_pattern_called_x_does_not_hide_other_folders(self):
        root = tree({".gconignore": b"x\n", "pkg/a.py": b"1", "x": b"1", "pkg/x": b"1"})
        self.assertEqual(names(bundle.build(root)[0]), [".gconignore", "pkg/a.py"])

    def test_an_ignored_folder_is_not_even_looked_into(self):
        if not hasattr(os, "symlink"):
            self.skipTest("no symlinks here")
        root = tree({".gconignore": b"node_modules/\n", "a.py": b"1", "node_modules/p/x.js": b"1"})
        os.symlink("/etc", os.path.join(root, "node_modules", "link"))
        self.assertEqual(names(bundle.build(root)[0]), [".gconignore", "a.py"])

    def test_un_ignore_lines_are_refused_not_guessed(self):
        root = tree({".gconignore": b"*.log\n!keep.log\n", "a.py": b"1"})
        with self.assertRaises(bundle.BundleError) as cm:
            bundle.build(root)
        self.assertIn("line 2", str(cm.exception))

    def test_no_ignore_file_means_nothing_extra_is_skipped(self):
        root = tree({".env": b"x", "a.py": b"1"})
        self.assertEqual(names(bundle.build(root)[0]), [".env", "a.py"])      # outside git, with no .gconignore


@unittest.skipIf(__import__("shutil").which("git") is None, "git is not installed")
class GitignoreTests(unittest.TestCase):
    def repo(self, files, commit=()):
        import subprocess
        root = tree(files)
        run = lambda *a: subprocess.run(["git", "-C", root] + list(a), check=True, capture_output=True)
        run("init", "-q")
        run("config", "user.email", "t@t")
        run("config", "user.name", "t")
        if commit:
            run("add", *commit)
            run("commit", "-q", "-m", "x")
        return root

    def test_files_that_gitignore_ignores_are_left_out_and_new_files_are_kept(self):
        root = self.repo({".gitignore": b".env\nbuild/\n", "a.py": b"1", ".env": b"SECRET", "build/o.bin": b"x",
                          "new.py": b"2"}, commit=(".gitignore", "a.py"))
        self.assertEqual(names(bundle.build(root)[0]), [".gitignore", "a.py", "new.py"])

    def test_a_deleted_tracked_file_is_not_a_problem(self):
        root = self.repo({"a.py": b"1", "gone.py": b"2"}, commit=("a.py", "gone.py"))
        os.remove(os.path.join(root, "gone.py"))
        self.assertEqual(names(bundle.build(root)[0]), ["a.py"])

    def test_gconignore_applies_on_top_of_git(self):
        root = self.repo({".gitignore": b".env\n", ".gconignore": b"*.csv\n", "a.py": b"1", "d.csv": b"x", ".env": b"s"},
                         commit=(".gitignore",))
        self.assertEqual(names(bundle.build(root)[0]), [".gconignore", ".gitignore", "a.py"])

    def test_a_subfolder_of_a_repository_is_bundled_on_its_own(self):
        root = self.repo({".gitignore": b"*.tmp\n", "top.py": b"1", "app/m.py": b"2", "app/x.tmp": b"x"})
        self.assertEqual(names(bundle.build(os.path.join(root, "app"))[0]), ["m.py"])

    def test_the_same_folder_still_gives_the_same_bytes(self):
        root = self.repo({".gitignore": b".env\n", "a.py": b"1", ".env": b"s"}, commit=(".gitignore", "a.py"))
        self.assertEqual(bundle.build(root)[0], bundle.build(root)[0])
