"""
Grants, consent and tokens for AI-agent access.

The flow (OAuth 2.1 with PKCE and dynamic client registration, which is what claude.ai connectors speak):
  1. The assistant registers itself (register_client) and sends the person to /authorize.
  2. authorize() stores the request and sends the browser to the GCON website's consent page with ?request=<id>.
  3. The person, signed in to GCON there, approves or denies (complete_consent, reached through the public API with the
     person's own key). Approval creates a GRANT: a dedicated API key with only "Submit workflows" and "View monitoring",
     owned by that person, kept sealed here. The assistant never receives that key.
  4. The assistant exchanges the one-time code for an access token (one hour) and a refresh token (30 days, rotated on use).
     Both work only on /mcp. Revoking the grant (or the key behind it) ends all of them and does not touch the person's
     other API keys.
Every step is written to agent_audit.
"""
import logging
import os
import re
import secrets
import time
from datetime import datetime, timedelta, UTC
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

from mcp.server.auth.provider import (
    AccessToken, AuthorizationCode, AuthorizationParams, AuthorizeError, IdentityAssertionParams, RefreshToken,
    RegistrationError, TokenError, construct_redirect_uri,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

from gcon.persistence import secret_box

logger = logging.getLogger(__name__)

SCOPE = "gcon.jobs"
BACKING_SCOPES = ["Submit workflows", "View monitoring"]
ACCESS_SECONDS = 3600
REFRESH_SECONDS = 30 * 86400
CODE_SECONDS = 300
REQUEST_SECONDS = 600
GRANT_KEY_DAYS = 90
# Where an assistant may send the person back after they approve. An entry ending in "/*" matches that address followed by
# exactly one more path part made of letters, digits, "-" and "_" (ChatGPT gives each connector its own callback id).
DEFAULT_REDIRECTS = (
    "https://claude.ai/api/mcp/auth_callback",
    "https://claude.com/api/mcp/auth_callback",
    "https://chatgpt.com/connector_platform_oauth_redirect",      # ChatGPT, original fixed address
    "https://chatgpt.com/connector/oauth/*",                      # ChatGPT, one address per connector
)
_PART = re.compile(r"[A-Za-z0-9_-]{1,200}\Z")
_LOOPBACK = ("localhost", "127.0.0.1", "[::1]", "::1")


class ConsentError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.message, self.status = message, status


def _iso(seconds_from_now: int) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds_from_now)).isoformat()


def public_url() -> Optional[str]:
    """The address the world reaches this coordinator at (GCON_PUBLIC_URL, else Railway's public domain)."""
    explicit = (os.environ.get("GCON_PUBLIC_URL") or "").strip().rstrip("/")
    if explicit:
        return explicit
    domain = (os.environ.get("RAILWAY_PUBLIC_DOMAIN") or "").strip()
    return f"https://{domain}" if domain else None


def issuer() -> Optional[str]:
    """This authorization server's issuer, written exactly as /.well-known/oauth-authorization-server gives it (the
    public address, no trailing slash). Returned in the redirect as `iss` (RFC 9207): a client that learned the issuer
    from the metadata, as Gemini CLI does, refuses a response without it. A test pins it to the metadata's own value."""
    return public_url()


def consent_url() -> Optional[str]:
    """The website page that asks the person to approve (GCON_AGENT_CONSENT_URL)."""
    return (os.environ.get("GCON_AGENT_CONSENT_URL") or "").strip() or None


def enabled() -> bool:
    return bool(public_url() and consent_url())


def _matches(uri: str, entry: str) -> bool:
    if entry.endswith("/*"):
        prefix = entry[:-1]                                 # keeps the "/", so a longer host name can never match
        return uri.startswith(prefix) and bool(_PART.match(uri[len(prefix):]))
    return uri == entry


def _allowed_redirect(uri: str) -> bool:
    extra = [u.strip() for u in (os.environ.get("GCON_MCP_REDIRECT_URIS") or "").split(",") if u.strip()]
    if any(_matches(uri, entry) for entry in (*DEFAULT_REDIRECTS, *extra)):
        return True
    parts = urlsplit(uri)
    return parts.scheme == "http" and (parts.hostname or "") in ("localhost", "127.0.0.1", "::1") and not parts.fragment


class AgentAccess:
    """The OAuth authorization-server provider the `mcp` package calls, plus the pieces the API needs (consent, grants)."""

    def __init__(self, control_plane, management):
        self.repo = control_plane.agent_access
        self.management = management

    # ---- registration and authorization ----
    async def get_client(self, client_id: str) -> Optional[OAuthClientInformationFull]:
        info = self.repo.get_client(client_id)
        return OAuthClientInformationFull.model_validate(info) if info else None

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        uris = [str(u) for u in (client_info.redirect_uris or [])]
        if not uris or not all(_allowed_redirect(u) for u in uris):
            raise RegistrationError("invalid_redirect_uri", "That redirect address is not allowed.")
        self.repo.save_client(client_info.client_id, client_info.model_dump(mode="json", exclude_none=True))
        self.repo.audit("client_registered", client_id=client_info.client_id, detail=(client_info.client_name or "")[:100])

    async def authorize(self, client: OAuthClientInformationFull, params: AuthorizationParams) -> str:
        page = consent_url()
        if not page:
            raise AuthorizeError("server_error", "Agent access is not set up on this deployment.")
        scopes = [s for s in (params.scopes or [SCOPE]) if s == SCOPE] or [SCOPE]
        self.repo.purge_expired()
        request_id = self.repo.save_request(client.client_id, {
            "code_challenge": params.code_challenge, "redirect_uri": str(params.redirect_uri),
            "redirect_uri_provided_explicitly": params.redirect_uri_provided_explicitly,
            "state": params.state, "scopes": scopes, "resource": params.resource,
        }, _iso(REQUEST_SECONDS))
        return f"{page}{'&' if '?' in page else '?'}request={request_id}"

    # ---- consent (called through the public API by the signed-in person) ----
    def describe_request(self, request_id: str) -> Dict[str, Any]:
        req = self.repo.get_request(request_id)
        client = self.repo.get_client(req["client_id"]) if req else None
        if not req or not client:
            raise ConsentError("This request has expired. Start again from the assistant.", 404)
        return {
            "client_name": client.get("client_name") or "An AI assistant",
            "redirect_host": urlsplit(req["params"]["redirect_uri"]).hostname,
            "can": ["Submit jobs to your GCON cluster", "Read the status and output of your jobs", "Cancel your jobs",
                    "See your workers and your plan's limits, and read the receipts of your jobs"],
            "cannot": ["Manage API keys", "See or change GitHub tokens or callback secrets", "See billing", "Delete your account"],
        }

    def complete_consent(self, request_id: str, org_id: str, user_id: str, approve: bool) -> str:
        """Answer a waiting request. Returns the address to send the browser to (the assistant's redirect)."""
        req = self.repo.take_request(request_id)
        client = self.repo.get_client(req["client_id"]) if req else None
        if not req or not client:
            raise ConsentError("This request has expired. Start again from the assistant.", 404)
        params = req["params"]
        redirect, state = params["redirect_uri"], params.get("state")
        if not approve:
            self.repo.audit("consent_denied", org_id, user_id, client_id=req["client_id"])
            return construct_redirect_uri(redirect, error="access_denied", state=state, iss=issuer())
        name = (client.get("client_name") or "AI assistant")[:60]
        try:
            key = self.management.create_api_key(f"Agent: {name}", user_id, scopes=list(BACKING_SCOPES), expires_in_days=GRANT_KEY_DAYS)
        except ValueError as exc:
            raise ConsentError(str(exc), 400)
        grant_id = self.repo.create_grant(org_id, user_id, req["client_id"], name, key["key_id"],
                                          secret_box.seal(key["secret"]), params["scopes"])
        code = "gcc_" + secrets.token_urlsafe(32)
        self.repo.put_secret(code, "code", grant_id, _iso(CODE_SECONDS), params=params)
        self.repo.audit("grant_created", org_id, user_id, grant_id, req["client_id"], name)
        return construct_redirect_uri(redirect, code=code, state=state, iss=issuer())

    # ---- grants the person can see and end ----
    def list_grants(self, org_id: str, user_id: str) -> List[Dict[str, Any]]:
        return [{"grant_id": g["grant_id"], "client_name": g["client_name"], "created_at": g["created_at"],
                 "last_used_at": g["last_used_at"], "active": g["revoked_at"] is None}
                for g in self.repo.list_grants(org_id, user_id)]

    def revoke_grant(self, org_id: str, user_id: str, grant_id: str) -> bool:
        grant = self.repo.get_grant(grant_id)
        if not grant or grant["org_id"] != org_id or grant["user_id"] != user_id:
            return False                                   # someone else's grant is simply not found
        if self.repo.revoke_grant(grant_id):
            try:
                self.management.revoke_api_key(grant["backing_key_id"])
            except ValueError:
                pass                                       # the key was already revoked or deleted
            self.repo.audit("grant_revoked", org_id, user_id, grant_id, grant["client_id"])
        return True

    # ---- tokens ----
    def _issue(self, grant_id: str, scopes: List[str], resource: Optional[str]) -> OAuthToken:
        access, refresh = "gcm_" + secrets.token_urlsafe(32), "gcr_" + secrets.token_urlsafe(32)
        self.repo.put_secret(access, "access", grant_id, _iso(ACCESS_SECONDS), params={"scopes": scopes, "resource": resource})
        self.repo.put_secret(refresh, "refresh", grant_id, _iso(REFRESH_SECONDS), params={"scopes": scopes, "resource": resource})
        return OAuthToken(access_token=access, token_type="Bearer", expires_in=ACCESS_SECONDS,
                          refresh_token=refresh, scope=" ".join(scopes))

    def _live_grant(self, grant_id: str, client_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        grant = self.repo.get_grant(grant_id)
        if not grant or grant["revoked_at"] or (client_id and grant["client_id"] != client_id):
            return None
        return grant

    async def load_authorization_code(self, client, authorization_code: str) -> Optional[AuthorizationCode]:
        found = self.repo.get_secret(authorization_code, "code")
        if not found or not self._live_grant(found["grant_id"], client.client_id):
            return None
        p = found["params"]
        return AuthorizationCode(
            code=authorization_code, scopes=p["scopes"], expires_at=time.time() + 60, client_id=client.client_id,
            code_challenge=p["code_challenge"], redirect_uri=p["redirect_uri"],
            redirect_uri_provided_explicitly=p["redirect_uri_provided_explicitly"], resource=p.get("resource"),
            subject=found["grant_id"],
        )

    async def exchange_authorization_code(self, client, authorization_code: AuthorizationCode) -> OAuthToken:
        found = self.repo.take_secret(authorization_code.code, "code")       # single use
        if not found or not self._live_grant(found["grant_id"], client.client_id):
            raise TokenError("invalid_grant", "The authorization code is no longer valid.")
        self.repo.audit("token_issued", None, None, found["grant_id"], client.client_id, "authorization_code")
        return self._issue(found["grant_id"], authorization_code.scopes, authorization_code.resource)

    async def load_refresh_token(self, client, refresh_token: str) -> Optional[RefreshToken]:
        found = self.repo.get_secret(refresh_token, "refresh")
        if not found or not self._live_grant(found["grant_id"], client.client_id):
            return None
        return RefreshToken(token=refresh_token, client_id=client.client_id, scopes=found["params"]["scopes"],
                            expires_at=int(datetime.fromisoformat(found["expires_at"]).timestamp()),
                            resource=found["params"].get("resource"), subject=found["grant_id"])

    async def exchange_refresh_token(self, client, refresh_token: RefreshToken, scopes: List[str]) -> OAuthToken:
        if not set(scopes) <= set(refresh_token.scopes):
            raise TokenError("invalid_scope", "That scope was not granted.")
        found = self.repo.take_secret(refresh_token.token, "refresh")        # rotated: the old one stops working
        if not found or not self._live_grant(found["grant_id"], client.client_id):
            raise TokenError("invalid_grant", "The refresh token is no longer valid.")
        self.repo.audit("token_refreshed", None, None, found["grant_id"], client.client_id)
        return self._issue(found["grant_id"], scopes or refresh_token.scopes, refresh_token.resource)

    async def load_access_token(self, token: str) -> Optional[AccessToken]:
        found = self.repo.get_secret(token, "access")
        grant = self._live_grant(found["grant_id"]) if found else None
        if not grant:
            return None
        return AccessToken(token=token, client_id=grant["client_id"], scopes=found["params"]["scopes"],
                           expires_at=int(datetime.fromisoformat(found["expires_at"]).timestamp()),
                           resource=found["params"].get("resource"), subject=grant["grant_id"])

    async def revoke_token(self, token) -> None:
        """The assistant disconnecting itself ends the whole grant, including the key behind it."""
        grant = self.repo.get_grant(getattr(token, "subject", None) or "")
        if grant:
            self.revoke_grant(grant["org_id"], grant["user_id"], grant["grant_id"])

    async def exchange_identity_assertion(self, client, params: IdentityAssertionParams) -> OAuthToken:
        raise TokenError("unsupported_grant_type", "Not supported.")

    # ---- used by the tools ----
    def backing_secret(self, grant_id: str) -> Optional[str]:
        grant = self._live_grant(grant_id)
        return secret_box.open_(grant["backing_secret_sealed"]) if grant else None

    def note_use(self, grant_id: str, event: str, detail: str = "") -> None:
        grant = self.repo.get_grant(grant_id)
        if grant:
            self.repo.touch_grant(grant_id)
            self.repo.audit(event, grant["org_id"], grant["user_id"], grant_id, grant["client_id"], detail)
