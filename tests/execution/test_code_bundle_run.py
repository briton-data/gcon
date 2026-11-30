"""
Running a job inside its code bundle (docker backend).

There is no Docker daemon here, so the command builder is replaced with a local command that acts on the
directories that WOULD have been mounted; the unpacking, the output hand-over and the clean-up are the real agent
path. The real `docker run` argument list is checked separately in TestDockerCommand.
"""
import io
import os
import sys
import zipfile

import pytest

from gcon.execution import docker_executor
from gcon.execution.agent import GCONAgent


def bundle(tmp_path, entries):
    path = tmp_path / "bundle.zip"
    with zipfile.ZipFile(path, "w") as z:
        for name, content in entries.items():
            z.writestr(name, content)
    return str(path)


@pytest.fixture
def docker_agent(monkeypatch, tmp_path):
    monkeypatch.setenv("GCON_EXECUTION_BACKEND", "docker")
    monkeypatch.setenv("GCON_JOB_IO_ROOT", str(tmp_path / "io"))
    monkeypatch.delenv("GCON_JOB_RUN_AS_USER", raising=False)
    calls = []

    def fake_builder(job_id, job_script, image, host_temp_dir, code_dir=None, install_wheels=False, **_kw):
        calls.append({"run_dir": host_temp_dir, "code_dir": code_dir, "install_wheels": install_wheels})
        # Acts like the container: cwd is the code, outputs are under the run directory.
        code = (
            "import os, subprocess, sys\n"
            f"os.chdir({code_dir!r})\n"
            f"os.environ['GCON_OUTPUT_DIR'] = {os.path.join(host_temp_dir, 'outputs')!r}\n"
            f"sys.exit(subprocess.call({job_script!r}, shell=True))\n"
        )
        return [sys.executable, "-c", code]

    monkeypatch.setattr(docker_executor, "build_docker_run_command", fake_builder)
    agent = GCONAgent("pool-node")
    agent._calls = calls
    return agent


def test_the_command_runs_inside_the_unpacked_code_and_outputs_are_handed_over(docker_agent, tmp_path):
    zip_path = bundle(tmp_path, {
        "train.py": "import os\nopen(os.path.join(os.environ['GCON_OUTPUT_DIR'], 'result.txt'), 'w').write('42')\nprint('trained')\n",
    })
    seen = {}

    def on_outputs(outputs_dir):
        seen["files"] = sorted(os.listdir(outputs_dir))
        seen["content"] = open(os.path.join(outputs_dir, "result.txt")).read()
        seen["dir"] = outputs_dir

    result = docker_agent.execute_job(
        "job-1", f"{sys.executable} train.py", timeout=30, code_bundle_path=zip_path, on_outputs=on_outputs,
    )
    assert result["status"] == "success" and "trained" in result["stdout"]
    assert seen["files"] == ["result.txt"] and seen["content"] == "42"
    # the run directory (code and outputs) is gone once the job is over
    assert not os.path.exists(seen["dir"])
    assert not os.path.exists(docker_agent._calls[0]["code_dir"])


def test_a_bundle_with_wheels_asks_for_an_offline_install(docker_agent, tmp_path):
    zip_path = bundle(tmp_path, {
        "run.py": "print(1)", ".gcon/requirements.txt": "left-pad==1.0\n", ".gcon/wheels/left_pad-1.0-py3-none-any.whl": "x",
    })
    docker_agent.execute_job("job-w", f"{sys.executable} run.py", timeout=30, code_bundle_path=zip_path)
    assert docker_agent._calls[0]["install_wheels"] is True


def test_requirements_without_wheels_is_not_installed(docker_agent, tmp_path):
    zip_path = bundle(tmp_path, {"run.py": "print(1)", ".gcon/requirements.txt": "x\n"})
    docker_agent.execute_job("job-w", f"{sys.executable} run.py", timeout=30, code_bundle_path=zip_path)
    assert docker_agent._calls[0]["install_wheels"] is False


def test_an_unsafe_bundle_stops_the_job_before_anything_runs(docker_agent, tmp_path):
    path = tmp_path / "evil.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("ok.py", "1")
        z.writestr(zipfile.ZipInfo("../../escape.txt"), "x")
    with pytest.raises(Exception, match="outside"):
        docker_agent.execute_job("job-e", "echo hi", timeout=30, code_bundle_path=str(path))
    assert docker_agent._calls == []
    assert not (tmp_path / "escape.txt").exists()
    assert os.listdir(docker_executor.job_io_dir()) == []


def test_a_failed_job_still_hands_over_what_it_wrote(docker_agent, tmp_path):
    zip_path = bundle(tmp_path, {
        "run.py": "import os, sys\nopen(os.path.join(os.environ['GCON_OUTPUT_DIR'], 'partial.txt'), 'w').write('half')\nsys.exit(3)\n",
    })
    seen = []
    result = docker_agent.execute_job(
        "job-f", f"{sys.executable} run.py", timeout=30, code_bundle_path=zip_path,
        on_outputs=lambda d: seen.extend(os.listdir(d)),
    )
    assert result["status"] != "success"
    assert seen == ["partial.txt"]


def test_a_job_without_a_bundle_is_unchanged(docker_agent):
    called = []
    docker_agent.execute_job("job-n", "echo hi", timeout=30, on_outputs=lambda d: called.append(d))
    assert called == []
    assert docker_agent._calls[0]["code_dir"] is None


def test_the_subprocess_backend_refuses_a_bundle(monkeypatch, tmp_path):
    monkeypatch.delenv("GCON_EXECUTION_BACKEND", raising=False)
    agent = GCONAgent("plain")
    with pytest.raises(RuntimeError, match="docker backend"):
        agent.execute_job("j", "echo hi", timeout=10, code_bundle_path=bundle(tmp_path, {"a.py": "1"}))


class TestDockerCommand:
    def build(self, **kw):
        return docker_executor.build_docker_run_command(
            job_id="job-1", job_script="python train.py", image="python:3.12-slim",
            host_temp_dir="/tmp/gcon/run-1", **kw,
        )

    def test_no_bundle_no_code_mount(self):
        cmd = self.build()
        assert "-w" not in cmd and "/work" not in " ".join(cmd)

    def test_the_code_is_mounted_as_the_working_directory(self):
        cmd = self.build(code_dir="/tmp/gcon/run-1/work")
        assert "/tmp/gcon/run-1/work:/work" in cmd
        assert cmd[cmd.index("-w") + 1] == "/work"
        assert "GCON_OUTPUT_DIR=/gcon_io/outputs" in cmd
        assert "--network" in cmd and cmd[cmd.index("--network") + 1] == "none"   # still no network
        assert cmd[-3:] == ["sh", "-c", "python train.py"]

    def test_wheels_are_installed_offline_before_the_command(self):
        cmd = self.build(code_dir="/tmp/gcon/run-1/work", install_wheels=True)
        script = cmd[-1]
        assert script.startswith("pip install --no-index")
        assert "--find-links /work/.gcon/wheels" in script and "-r /work/.gcon/requirements.txt" in script
        assert script.endswith("&& python train.py")

    def test_the_code_mount_may_not_be_a_credential_directory(self, monkeypatch, tmp_path):
        monkeypatch.setenv("GCON_TLS_CERT_DIR", str(tmp_path / "certs"))
        with pytest.raises(PermissionError):
            self.build(code_dir=str(tmp_path / "certs" / "work"))
