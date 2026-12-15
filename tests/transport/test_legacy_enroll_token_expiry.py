"""The single shared GCON_ENROLL_TOKEN can be given an end (GCON_ENROLL_TOKEN_EXPIRES_AT). Real gRPC servers."""
from datetime import UTC, datetime, timedelta

import pytest

from tests.transport.test_enroll_tls import _ca, _enroll, _start

SHARED = "legacy-token"          # what _start sets GCON_ENROLL_TOKEN to


@pytest.fixture
def server(tmp_path, monkeypatch):
    control_plane, transport, cert_dir, address = _start(tmp_path, monkeypatch)
    yield control_plane, cert_dir, address
    transport.shutdown(grace_period=3)
    control_plane.close()


def _go(address, cert_dir, token, node_id):
    return _enroll(address, token, node_id, root_cert=_ca(cert_dir))


def test_with_no_expiry_the_shared_token_works_as_before(server):
    _, cert_dir, address = server
    assert _go(address, cert_dir, SHARED, "n1").accepted


def test_before_its_end_the_shared_token_enrolls(server, monkeypatch):
    _, cert_dir, address = server
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) + timedelta(hours=1)).isoformat())
    assert _go(address, cert_dir, SHARED, "n1").accepted


def test_after_its_end_the_shared_token_enrolls_nothing_and_says_why(server, monkeypatch):
    cp, cert_dir, address = server
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) - timedelta(minutes=1)).isoformat())
    reply = _go(address, cert_dir, SHARED, "n1")
    assert not reply.accepted and "expired" in reply.reason and "per-organization" in reply.reason
    audit = cp.node_enrollment_audit.list_for_node("n1")
    assert audit and audit[0]["accepted"] == 0 and "expired" in audit[0]["reason"]


def test_a_per_organization_token_still_works_after_the_shared_one_ends(server, monkeypatch):
    cp, cert_dir, address = server
    token = cp.enroll_tokens.create_token("acme", "still-good")
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) - timedelta(days=1)).isoformat())
    assert _go(address, cert_dir, token, "n1").accepted


def test_a_stranger_is_not_told_that_the_shared_token_has_expired(server, monkeypatch):
    _, cert_dir, address = server
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) - timedelta(days=1)).isoformat())
    reply = _go(address, cert_dir, "guess", "n1")
    assert not reply.accepted and reply.reason == "invalid or missing enroll token"


def test_a_date_without_a_time_zone_is_read_as_utc(server, monkeypatch):
    _, cert_dir, address = server
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) - timedelta(hours=2)).replace(tzinfo=None).isoformat())
    assert not _go(address, cert_dir, SHARED, "n1").accepted
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", (datetime.now(UTC) + timedelta(hours=2)).replace(tzinfo=None).isoformat())
    assert _go(address, cert_dir, SHARED, "n2").accepted


def test_an_unreadable_setting_switches_the_shared_token_off(server, monkeypatch):
    _, cert_dir, address = server
    monkeypatch.setenv("GCON_ENROLL_TOKEN_EXPIRES_AT", "next tuesday")
    reply = _go(address, cert_dir, SHARED, "n1")
    assert not reply.accepted and "unreadable" in reply.reason
