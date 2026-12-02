"""
GCON_SECRETS_KEY is mandatory in a managed deployment (Railway, Kubernetes): the coordinator refuses to start without
it, and secret_box never creates a key file there. The key file stays for local development and tests.
"""
import os
import subprocess
import sys
from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from gcon.persistence import durability, secret_box

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def key_path(tmp_path, monkeypatch):
    monkeypatch.delenv("GCON_SECRETS_KEY", raising=False)
    path = tmp_path / "keys" / "secrets.key"
    monkeypatch.setenv("GCON_SECRETS_KEY_PATH", str(path))
    return path


@pytest.mark.parametrize("marker", ["RAILWAY_ENVIRONMENT", "RAILWAY_PROJECT_ID", "KUBERNETES_SERVICE_HOST", "GCON_REQUIRE_SECRETS_KEY"])
class TestManaged:
    def test_without_the_key_nothing_can_be_sealed_and_no_key_file_is_made(self, marker, key_path, monkeypatch):
        monkeypatch.setenv(marker, "1")
        with pytest.raises(secret_box.SecretsKeyRequired):
            secret_box.seal("x")
        assert not key_path.exists() and not key_path.parent.exists()

    def test_the_boot_check_names_the_variable_and_how_to_keep_existing_secrets_readable(self, marker, key_path, monkeypatch):
        monkeypatch.setenv(marker, "1")
        with pytest.raises(secret_box.SecretsKeyRequired) as e:
            secret_box.require_key_in_managed_environment()
        text = str(e.value)
        assert "GCON_SECRETS_KEY" in text and "Fernet.generate_key" in text
        assert "CONTENTS" in text and "Refusing to start" in text

    def test_with_the_key_it_works_and_still_never_touches_a_key_file(self, marker, key_path, monkeypatch):
        monkeypatch.setenv(marker, "1")
        monkeypatch.setenv("GCON_SECRETS_KEY", Fernet.generate_key().decode())
        secret_box.require_key_in_managed_environment()
        assert secret_box.open_(secret_box.seal("hello")) == "hello"
        assert not key_path.exists()


class TestLocalAndTests:
    def test_without_markers_the_key_file_fallback_still_works(self, key_path):
        assert not durability.managed_environment()
        secret_box.require_key_in_managed_environment()
        assert secret_box.open_(secret_box.seal("hello")) == "hello"
        assert key_path.exists()

    def test_a_plain_docker_container_is_not_a_managed_deployment(self, key_path, monkeypatch):
        real = os.path.exists
        monkeypatch.setattr(durability.os.path, "exists", lambda p: True if p == "/.dockerenv" else real(p))
        assert durability.running_in_container() and not durability.managed_environment()

    @pytest.mark.parametrize("value,managed", [("1", True), ("true", True), ("YES", True), ("0", False), ("", False)])
    def test_the_explicit_switch(self, value, managed, monkeypatch):
        monkeypatch.setenv("GCON_REQUIRE_SECRETS_KEY", value)
        assert durability.managed_environment() is managed


def test_the_coordinator_refuses_to_start_without_the_key_in_a_managed_deployment(tmp_path):
    env = {k: v for k, v in os.environ.items() if k not in ("GCON_SECRETS_KEY",)}
    env.update(RAILWAY_ENVIRONMENT="production", GCON_DATA_DIR=str(tmp_path / "data"),
               GCON_SECRETS_KEY_PATH=str(tmp_path / "keys" / "secrets.key"))
    done = subprocess.run([sys.executable, str(REPO / "scripts" / "run_coordinator.py")], env=env, cwd=str(tmp_path),
                          capture_output=True, text=True, timeout=60)
    assert done.returncode == 2
    assert "GCON_SECRETS_KEY is not set" in done.stderr + done.stdout
    assert not (tmp_path / "data").exists() and not (tmp_path / "keys").exists()    # it stopped before creating anything
