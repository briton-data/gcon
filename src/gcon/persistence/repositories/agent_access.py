"""
AgentAccessRepository -- storage for AI-agent access (the hosted MCP server, see gcon.agent_access).

What is kept: the OAuth clients that registered themselves, authorization requests waiting for a person's consent,
the grants people approved (one per approval: who, which organization, which client, and the dedicated API key that
backs it), and the hashed one-time codes, access tokens and refresh tokens of each grant. Tokens and codes are stored
as SHA-256 hashes only; the key behind a grant is stored sealed (secret_box) because the coordinator must present it
to its own API on the agent's behalf. Every row that lets someone act is tied to a grant, and revoking a grant removes
its tokens.
"""
from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, UTC
from typing import Any, Dict, List, Optional

from gcon.persistence.db import ControlPlaneDatabase


def _now() -> str:
    return datetime.now(UTC).isoformat()


def hash_secret(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class AgentAccessRepository:
    def __init__(self, db: ControlPlaneDatabase):
        self.db = db

    # ---- clients ----
    def save_client(self, client_id: str, info: Dict[str, Any]) -> None:
        self.db.execute(
            "INSERT INTO agent_clients (client_id, info_json, created_at) VALUES (?, ?, ?)",
            (client_id, json.dumps(info), _now()),
        )

    def get_client(self, client_id: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one("SELECT info_json FROM agent_clients WHERE client_id = ?", (client_id,))
        return json.loads(row["info_json"]) if row else None

    # ---- authorization requests (waiting for consent) ----
    def save_request(self, client_id: str, params: Dict[str, Any], expires_at: str) -> str:
        request_id = uuid.uuid4().hex + uuid.uuid4().hex[:16]
        self.db.execute(
            "INSERT INTO agent_auth_requests (request_id, client_id, params_json, expires_at) VALUES (?, ?, ?, ?)",
            (request_id, client_id, json.dumps(params), expires_at),
        )
        return request_id

    def get_request(self, request_id: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one("SELECT * FROM agent_auth_requests WHERE request_id = ?", (request_id,))
        if not row or row["expires_at"] <= _now():
            return None
        return {"request_id": row["request_id"], "client_id": row["client_id"], "params": json.loads(row["params_json"])}

    def take_request(self, request_id: str) -> Optional[Dict[str, Any]]:
        """Read and delete in one step: a request is answered once."""
        found = self.get_request(request_id)
        if found is None:
            return None
        cur = self.db.execute("DELETE FROM agent_auth_requests WHERE request_id = ?", (request_id,))
        return found if cur.rowcount == 1 else None

    # ---- grants ----
    def create_grant(self, org_id: str, user_id: str, client_id: str, client_name: str, backing_key_id: str,
                     backing_secret_sealed: str, scopes: List[str]) -> str:
        grant_id = "grant_" + uuid.uuid4().hex[:16]
        self.db.execute(
            """INSERT INTO agent_grants (grant_id, org_id, user_id, client_id, client_name, backing_key_id,
               backing_secret_sealed, scopes_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (grant_id, org_id, user_id, client_id, client_name, backing_key_id, backing_secret_sealed,
             json.dumps(scopes), _now()),
        )
        return grant_id

    def get_grant(self, grant_id: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one("SELECT * FROM agent_grants WHERE grant_id = ?", (grant_id,))
        return dict(row) if row else None

    def list_grants(self, org_id: str, user_id: str) -> List[Dict[str, Any]]:
        rows = self.db.query(
            """SELECT grant_id, client_id, client_name, created_at, last_used_at, revoked_at FROM agent_grants
               WHERE org_id = ? AND user_id = ? ORDER BY created_at DESC""", (org_id, user_id))
        return [dict(r) for r in rows]

    def touch_grant(self, grant_id: str) -> None:
        self.db.execute("UPDATE agent_grants SET last_used_at = ? WHERE grant_id = ?", (_now(), grant_id))

    def revoke_grant(self, grant_id: str) -> bool:
        cur = self.db.execute(
            "UPDATE agent_grants SET revoked_at = ? WHERE grant_id = ? AND revoked_at IS NULL", (_now(), grant_id))
        self.db.execute("DELETE FROM agent_secrets WHERE grant_id = ?", (grant_id,))
        return cur.rowcount == 1

    # ---- one-time codes, access tokens, refresh tokens (hashes only) ----
    def put_secret(self, value: str, kind: str, grant_id: str, expires_at: str, params: Optional[Dict[str, Any]] = None) -> None:
        self.db.execute(
            "INSERT INTO agent_secrets (token_hash, kind, grant_id, params_json, expires_at) VALUES (?, ?, ?, ?, ?)",
            (hash_secret(value), kind, grant_id, json.dumps(params) if params is not None else None, expires_at),
        )

    def get_secret(self, value: str, kind: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one(
            "SELECT * FROM agent_secrets WHERE token_hash = ? AND kind = ?", (hash_secret(value), kind))
        if not row or row["expires_at"] <= _now():
            return None
        out = dict(row)
        out["params"] = json.loads(row["params_json"]) if row["params_json"] else None
        return out

    def take_secret(self, value: str, kind: str) -> Optional[Dict[str, Any]]:
        """Read and delete in one step (codes and refresh tokens are single use)."""
        found = self.get_secret(value, kind)
        if found is None:
            return None
        cur = self.db.execute("DELETE FROM agent_secrets WHERE token_hash = ?", (hash_secret(value),))
        return found if cur.rowcount == 1 else None

    def delete_secret(self, value: str) -> None:
        self.db.execute("DELETE FROM agent_secrets WHERE token_hash = ?", (hash_secret(value),))

    def purge_expired(self) -> None:
        now = _now()
        self.db.execute("DELETE FROM agent_secrets WHERE expires_at <= ?", (now,))
        self.db.execute("DELETE FROM agent_auth_requests WHERE expires_at <= ?", (now,))

    # ---- audit ----
    def audit(self, event: str, org_id: Optional[str] = None, user_id: Optional[str] = None,
              grant_id: Optional[str] = None, client_id: Optional[str] = None, detail: Optional[str] = None) -> None:
        self.db.execute(
            """INSERT INTO agent_audit (audit_id, at, org_id, user_id, grant_id, client_id, event, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (uuid.uuid4().hex, _now(), org_id, user_id, grant_id, client_id, event, (detail or "")[:500] or None),
        )

    def list_audit(self, org_id: str, limit: int = 100) -> List[Dict[str, Any]]:
        rows = self.db.query("SELECT * FROM agent_audit WHERE org_id = ? ORDER BY at DESC LIMIT ?", (org_id, limit))
        return [dict(r) for r in rows]
