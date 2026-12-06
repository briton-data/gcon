"""
Which image a job ran in (image_identity, the signed attestation payload), removing a stale container before a retry,
and the startup sweep of leftover job containers. Docker itself is replaced by a stand-in: this sandbox has no daemon.
tests/execution/test_docker_real_smoke.py is the same ground against a real Docker, opt-in.
"""
import subprocess
from unittest.mock import MagicMock, patch

from gcon.execution import docker_executor, sanitize
from gcon.execution.worker_identity import build_attestation_payload

GOOD_ID = "sha256:" + "ab12" * 16


def _done(returncode=0, stdout=""):
    return MagicMock(returncode=returncode, stdout=stdout, stderr="")


class TestImageIdentity:
    def test_reference_and_content_id(self):
        with patch("subprocess.run", return_value=_done(0, GOOD_ID + "\n")) as run:
            assert docker_executor.image_identity("python:3.12-slim") == {"image": "python:3.12-slim", "image_id": GOOD_ID}
        assert run.call_args[0][0] == ["docker", "image", "inspect", "--format", "{{.Id}}", "python:3.12-slim"]

    def test_unknown_image_has_a_reference_and_no_id(self):
        with patch("subprocess.run", return_value=_done(1, "")):
            assert docker_executor.image_identity("nope:1") == {"image": "nope:1", "image_id": None}

    def test_output_that_is_not_an_image_id_is_not_trusted(self):
        for garbage in ("", "sha256:short", "not-an-id", GOOD_ID + " extra", "sha256:" + "G" * 64):
            with patch("subprocess.run", return_value=_done(0, garbage)):
                assert docker_executor.image_identity("x:1")["image_id"] is None

    def test_no_docker_or_a_hang_never_raises(self):
        with patch("subprocess.run", side_effect=OSError("no docker")):
            assert docker_executor.image_identity("x:1") == {"image": "x:1", "image_id": None}
        with patch("subprocess.run", side_effect=subprocess.TimeoutExpired("docker", 1)):
            assert docker_executor.image_identity("x:1") == {"image": "x:1", "image_id": None}


class TestStaleContainer:
    def test_removes_the_container_named_for_the_job(self):
        with patch("subprocess.run", return_value=_done()) as run:
            assert docker_executor.remove_stale_container("job-7") is True
        assert run.call_args[0][0] == ["docker", "rm", "-f", docker_executor.container_name_for_job("job-7")]

    def test_never_raises(self):
        with patch("subprocess.run", side_effect=OSError("no docker")):
            assert docker_executor.remove_stale_container("job-7") is False
        with patch("subprocess.run", side_effect=subprocess.TimeoutExpired("docker", 1)):
            assert docker_executor.remove_stale_container("job-7") is False


class TestAttestationPayload:
    BASE = dict(job_id="j", attempt_id="a", node_id="n", job_spec_hash="h", output_hash="o", status="completed", timestamp="t")

    def test_without_an_image_the_payload_is_what_it_always_was(self):
        payload = build_attestation_payload(**self.BASE, execution_backend="docker")
        assert "image" not in payload and "image_id" not in payload

    def test_with_an_image_both_fields_are_signed_content(self):
        payload = build_attestation_payload(**self.BASE, execution_backend="docker", image="python:3.12-slim", image_id=GOOD_ID)
        assert payload["image"] == "python:3.12-slim" and payload["image_id"] == GOOD_ID

    def test_a_reference_without_an_id_is_kept_alone(self):
        payload = build_attestation_payload(**self.BASE, image="python:3.12-slim")
        assert payload["image"] == "python:3.12-slim" and "image_id" not in payload


class TestStartupSweep:
    def test_removes_every_leftover_job_container(self):
        with patch.object(sanitize, "list_job_containers", return_value=["gcon-job-a", "gcon-job-b"]), \
             patch.object(sanitize, "_docker", return_value=_done()) as docker:
            assert sanitize.remove_leftover_containers() == (["gcon-job-a", "gcon-job-b"], None)
        assert [c.args[0] for c in docker.call_args_list] == [["rm", "-f", "gcon-job-a"], ["rm", "-f", "gcon-job-b"]]

    def test_nothing_left_over_is_not_a_problem(self):
        with patch.object(sanitize, "list_job_containers", return_value=[]):
            assert sanitize.remove_leftover_containers() == ([], None)

    def test_a_container_that_cannot_be_removed_is_reported(self):
        with patch.object(sanitize, "list_job_containers", return_value=["gcon-job-a", "gcon-job-b"]), \
             patch.object(sanitize, "_docker", side_effect=[_done(0), _done(1)]):
            removed, problem = sanitize.remove_leftover_containers()
        assert removed == ["gcon-job-a"] and "1 job container" in problem

    def test_docker_that_cannot_be_asked_is_reported_not_raised(self):
        with patch.object(sanitize, "list_job_containers", side_effect=RuntimeError("daemon down")):
            assert sanitize.remove_leftover_containers() == ([], "daemon down")
