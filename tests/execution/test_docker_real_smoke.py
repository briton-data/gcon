"""
The Docker sandbox against a REAL Docker daemon. Opt-in: it only runs with GCON_TEST_DOCKER=1 and a reachable daemon, so
the normal suite (and any machine without Docker) skips it.

    GCON_TEST_DOCKER=1 python -m pytest tests/execution/test_docker_real_smoke.py -v --no-cov
    GCON_TEST_DOCKER_IMAGE=python:3.12-slim   # optional; this is the default. The image must have python3 and sh.

It checks what docs/WORKER_SANDBOX.md says the sandbox does, by running hostile jobs through the same
build_docker_run_command every real job uses: no network, no capabilities, a capped number of processes, a memory cap
that kills a hog, the worker's credential directory refused, output files that come back, a job that can be stopped by
name, and the clean-up of stale containers. It has NOT been run by the people who wrote it (no Docker was available):
the first run on a Docker machine is the first evidence, and any failure there is a finding, not a flaky test.
It pulls the image if it is not already present, so the first run needs the network.
"""
import os
import shutil
import subprocess
import sys
import time

import pytest

from gcon.execution import docker_executor as dx
from gcon.execution import sanitize

IMAGE = os.environ.get("GCON_TEST_DOCKER_IMAGE", "python:3.12-slim")


def _daemon_available():
    if os.environ.get("GCON_TEST_DOCKER") != "1" or shutil.which("docker") is None:
        return False
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


pytestmark = pytest.mark.skipif(
    not _daemon_available(), reason="opt-in: needs GCON_TEST_DOCKER=1 and a reachable Docker daemon")


@pytest.fixture(scope="module", autouse=True)
def _image_present():
    if subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True).returncode != 0:
        subprocess.run(["docker", "pull", IMAGE], check=True, timeout=600)


@pytest.fixture
def run_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("GCON_JOB_IO_ROOT", str(tmp_path))
    path = dx.new_run_dir()
    yield path
    dx.remove_run_dir(path)


def _run(job_id, script, run_dir, timeout=120, **kwargs):
    cmd = dx.build_docker_run_command(job_id=job_id, job_script=script, image=IMAGE, host_temp_dir=run_dir, **kwargs)
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def _py(code):
    return "python3 -c " + subprocess.list2cmdline([code]) if os.name == "nt" else "python3 -c '" + code.replace("'", "'\\''") + "'"


def test_the_sandbox_probe_passes():
    verdict = dx.verify_sandbox(image=IMAGE)
    assert verdict["ok"], verdict["failures"]


def test_a_plain_job_runs_and_its_output_comes_back(run_dir):
    done = _run("smoke-echo", "echo hello-from-container", run_dir)
    assert done.returncode == 0 and "hello-from-container" in done.stdout


def test_a_job_has_no_network(run_dir):
    done = _run("smoke-net", _py("import socket; socket.create_connection(('1.1.1.1', 53), timeout=3)"), run_dir)
    assert done.returncode != 0


def test_a_job_has_no_capabilities(run_dir):
    done = _run("smoke-caps", "touch /tmp/x && chown 12345 /tmp/x", run_dir)
    assert done.returncode != 0


def test_a_fork_bomb_is_capped(run_dir):
    code = ("import subprocess\nn=0\nps=[]\n"
            "try:\n    while n < 1000:\n        ps.append(subprocess.Popen(['sleep','20'])); n += 1\n"
            "except OSError:\n    print('CAPPED', n)\n"
            "for p in ps: p.kill()\n")
    done = _run("smoke-pids", _py(code), run_dir, pids_limit="64")
    assert "CAPPED" in done.stdout, (done.stdout, done.stderr)


def test_a_memory_hog_is_killed(run_dir):
    done = _run("smoke-mem", _py("x = b'x' * (600 * 1024 * 1024); print('ALLOCATED')"), run_dir, memory_limit="64m")
    assert "ALLOCATED" not in done.stdout and done.returncode != 0


def test_the_workers_credential_directory_is_refused(tmp_path, monkeypatch):
    creds = tmp_path / "certs"
    creds.mkdir()
    dx.register_credential_dir(str(creds))
    with pytest.raises(PermissionError):
        dx.build_docker_run_command(job_id="smoke-cred", job_script="true", image=IMAGE, host_temp_dir=str(creds))


def test_output_files_reach_the_host(run_dir):
    code_dir = os.path.join(run_dir, "work")
    outputs = os.path.join(run_dir, dx.OUTPUTS_DIR_NAME)
    os.makedirs(code_dir)
    os.makedirs(outputs)
    os.chmod(outputs, 0o777)
    done = _run("smoke-out", 'echo result > "$GCON_OUTPUT_DIR/r.txt"', run_dir, code_dir=code_dir)
    assert done.returncode == 0, done.stderr
    assert open(os.path.join(outputs, "r.txt")).read().strip() == "result"


def _container_exists(job_id):
    names = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}"], capture_output=True, text=True).stdout.split()
    return dx.container_name_for_job(job_id) in names


def _wait_for_container(job_id, seconds=30):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if _container_exists(job_id):
            return True
        time.sleep(0.5)
    return False


def test_a_running_job_can_be_killed_by_name(run_dir):
    cmd = dx.build_docker_run_command(job_id="smoke-kill", job_script="sleep 120", image=IMAGE, host_temp_dir=run_dir)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert _wait_for_container("smoke-kill")
        assert dx.kill_container("smoke-kill") is True
        proc.wait(timeout=30)
        assert not _container_exists("smoke-kill")
    finally:
        if proc.poll() is None:
            proc.kill()
        dx.remove_stale_container("smoke-kill")


def test_the_image_id_is_a_content_hash():
    identity = dx.image_identity(IMAGE)
    assert identity["image"] == IMAGE and identity["image_id"].startswith("sha256:") and len(identity["image_id"]) == 71


def _start_detached(job_id):
    subprocess.run(["docker", "run", "-d", "--name", dx.container_name_for_job(job_id), IMAGE, "sleep", "120"],
                   check=True, capture_output=True)


def test_a_stale_container_of_the_same_job_is_removed():
    _start_detached("smoke-stale")
    assert _container_exists("smoke-stale")
    assert dx.remove_stale_container("smoke-stale") is True
    assert not _container_exists("smoke-stale")


def test_the_startup_sweep_removes_leftover_job_containers():
    _start_detached("smoke-left-1")
    _start_detached("smoke-left-2")
    removed, problem = sanitize.remove_leftover_containers()
    assert problem is None
    assert {dx.container_name_for_job("smoke-left-1"), dx.container_name_for_job("smoke-left-2")} <= set(removed)
    assert not _container_exists("smoke-left-1") and not _container_exists("smoke-left-2")
