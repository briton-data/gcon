"""
The coordinator's stores for code bundles and job output files.
"""
import io
import json
import os
import zipfile

import pytest

from gcon.cluster.code_store import CodeBundleStore, OutputRejected, OutputStore
from gcon.execution import code_bundle as cb


def zip_bytes(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in entries.items():
            z.writestr(name, content)
    return buf.getvalue()


class TestCodeBundleStore:
    def test_put_returns_the_hash_of_the_bytes_and_path_finds_it(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        data = zip_bytes({"train.py": "print(1)"})
        stored = store.put("org-a", data)
        assert stored == {"hash": cb.sha256_hex(data), "size": len(data), "files": 1}
        assert open(store.path("org-a", stored["hash"]), "rb").read() == data

    def test_the_same_bytes_again_give_the_same_hash(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        data = zip_bytes({"a.py": "1"})
        assert store.put("org-a", data)["hash"] == store.put("org-a", data)["hash"]

    def test_another_organization_cannot_see_a_bundle(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        digest = store.put("org-a", zip_bytes({"a.py": "1"}))["hash"]
        assert store.exists("org-a", digest)
        assert not store.exists("org-b", digest)
        assert not store.exists(None, digest)

    def test_organization_ids_that_look_alike_do_not_collide(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        digest = store.put("a/b", zip_bytes({"a.py": "1"}))["hash"]
        assert not store.exists("a_b", digest)
        assert not store.exists("a/b/", digest)

    def test_a_bad_upload_leaves_nothing_behind(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        with pytest.raises(cb.BundleError):
            store.put("org-a", b"this is not a zip")
        leftovers = [f for _, _, files in os.walk(tmp_path) for f in files]
        assert leftovers == []

    def test_a_hash_that_is_not_a_hash_never_reaches_the_disk(self, tmp_path):
        store = CodeBundleStore(str(tmp_path))
        assert store.path("org-a", "../../etc/passwd") is None
        assert store.path("org-a", None) is None

    def test_nothing_is_created_until_the_first_upload(self, tmp_path):
        root = tmp_path / "never"
        store = CodeBundleStore(str(root))
        assert not store.exists("org-a", "0" * 64)
        assert not root.exists()


class TestOutputStore:
    def upload(self, store, files, job="job-1", node="node-1"):
        up = store.begin(job, node)
        for path, data in files.items():
            up.add_chunk(path, data, True)
        return up.commit()

    def test_files_are_stored_by_hash_and_listed_by_name(self, tmp_path):
        store = OutputStore(str(tmp_path))
        manifest = self.upload(store, {"results/metrics.json": b'{"a": 1}', "model.bin": b"\x00\x01"})
        assert [f["path"] for f in manifest] == ["model.bin", "results/metrics.json"]
        assert manifest[1]["size"] == 8
        assert store.manifest("job-1", "node-1") == manifest
        blob = store.blob_path("job-1", "node-1", manifest[1]["sha256"])
        assert open(blob, "rb").read() == b'{"a": 1}'

    def test_a_file_sent_in_several_chunks(self, tmp_path):
        store = OutputStore(str(tmp_path))
        up = store.begin("j", "n")
        up.add_chunk("big.bin", b"aaaa", False)
        up.add_chunk("big.bin", b"bbbb", True)
        manifest = up.commit()
        assert manifest[0]["size"] == 8
        import hashlib
        assert manifest[0]["sha256"] == hashlib.sha256(b"aaaabbbb").hexdigest()

    def test_an_empty_file_is_fine(self, tmp_path):
        store = OutputStore(str(tmp_path))
        assert self.upload(store, {"empty.txt": b""})[0]["size"] == 0

    @pytest.mark.parametrize("name", ["../x", "/abs", "a/../../x", "a\\b", "dir/"])
    def test_unsafe_names_are_refused(self, tmp_path, name):
        store = OutputStore(str(tmp_path))
        with pytest.raises(OutputRejected):
            store.begin("j", "n").add_chunk(name, b"x", True)

    def test_total_size_limit_leaves_no_manifest(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_JOB_OUTPUT_MAX_BYTES", "10")
        store = OutputStore(str(tmp_path))
        up = store.begin("j", "n")
        up.add_chunk("a", b"123456", True)
        with pytest.raises(OutputRejected, match="limit"):
            up.add_chunk("b", b"1234567", True)
        assert store.manifest("j", "n") == []

    def test_file_count_limit(self, tmp_path, monkeypatch):
        monkeypatch.setenv("GCON_JOB_OUTPUT_MAX_FILES", "2")
        store = OutputStore(str(tmp_path))
        up = store.begin("j", "n")
        up.add_chunk("a", b"1", True)
        up.add_chunk("b", b"1", True)
        with pytest.raises(OutputRejected, match="files"):
            up.add_chunk("c", b"1", True)

    def test_an_unfinished_file_cannot_be_committed(self, tmp_path):
        store = OutputStore(str(tmp_path))
        up = store.begin("j", "n")
        up.add_chunk("a", b"1", False)
        with pytest.raises(OutputRejected, match="not finished"):
            up.commit()
        assert store.manifest("j", "n") == []

    def test_a_file_sent_twice_is_refused(self, tmp_path):
        store = OutputStore(str(tmp_path))
        up = store.begin("j", "n")
        up.add_chunk("a", b"1", True)
        with pytest.raises(OutputRejected, match="twice"):
            up.add_chunk("a", b"2", True)

    def test_each_node_has_its_own_files_for_the_same_job(self, tmp_path):
        store = OutputStore(str(tmp_path))
        self.upload(store, {"r.txt": b"from-1"}, node="node-1")
        self.upload(store, {"r.txt": b"from-2"}, node="node-2")
        a = store.manifest("job-1", "node-1")[0]["sha256"]
        b = store.manifest("job-1", "node-2")[0]["sha256"]
        assert a != b
        assert store.blob_path("job-1", "node-1", b) is None   # node-2's file is not node-1's

    def test_nothing_a_node_names_becomes_a_path(self, tmp_path):
        store = OutputStore(str(tmp_path))
        self.upload(store, {"..hidden/odd name.txt".replace("..", "x"): b"1"}, job="../../job", node="../n")
        for root, dirs, files in os.walk(tmp_path):
            assert ".." not in os.path.relpath(root, tmp_path).split(os.sep)
        assert os.path.realpath(store.root).startswith(os.path.realpath(tmp_path))

    def test_a_second_upload_replaces_the_first(self, tmp_path):
        store = OutputStore(str(tmp_path))
        self.upload(store, {"old.txt": b"1"})
        self.upload(store, {"new.txt": b"2"})
        assert [f["path"] for f in store.manifest("job-1", "node-1")] == ["new.txt"]
