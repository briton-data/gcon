"""
The GCON GitHub App: how an organization lets the coordinator read its private repositories without handing GCON a
long-lived personal token.

The organization installs the App on GitHub (read-only "Contents", only the repositories it picks). GCON keeps only
the installation id. When a job names `github: "owner/repo@ref"`, the coordinator mints a short-lived token for THAT
repository alone and gives it to the fetch process, exactly where a saved personal token would go (github_source.py).
Nothing here is ever sent to a worker, a receipt or a log.

Connecting is proved, not trusted:
  1. POST /github-app/start (a logged-in GCON user) records a pending connection for that user and returns the GitHub
     install URL.
  2. GitHub sends the browser to the App's callback URL with `code` and `installation_id` ("Request user authorization
     during installation" is on). GitHub does NOT send our `state` back in that mode, so the protection against a
     forged callback is the pending record: POST /github-app/complete is accepted only from the same logged-in GCON
     user who started it, once, within ten minutes. A `state` that does come back is checked too.
  3. The code is exchanged for the GitHub user's token, and that token must list this installation (the signed-in
     GitHub user really has it), and the installation must belong to this App and not be suspended. The user token
     is then discarded; it is never stored.
  4. An installation can be connected to one GCON organization only.
"""
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, UTC
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

API = "https://api.github.com"
GITHUB = "https://github.com"
PENDING_SECONDS = 600
_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}\Z")
_RECORD = "github_app:"
_INDEX = "github_app_installation:"
_PENDING = "github_app_pending:"


class GitHubAppError(Exception):
    """`code` is machine-readable, `status` an HTTP status, `message` is safe to show the customer."""

    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def _private_key_pem() -> str:
    """The App's private key as PEM, from the environment. Accepts it with real line breaks, with `\\n` for them, or with the
    line breaks lost (a one-line paste turns them into spaces); the PEM is rebuilt from its header, body and footer."""
    raw = _env("GITHUB_APP_PRIVATE_KEY").replace("\\n", "\n")
    found = re.search(r"(-----BEGIN [A-Z ]*PRIVATE KEY-----)(.*?)(-----END [A-Z ]*PRIVATE KEY-----)", raw, re.S)
    if not found:
        return raw
    body = re.sub(r"\s+", "", found.group(2))
    return found.group(1) + "\n" + "\n".join(body[i:i + 64] for i in range(0, len(body), 64)) + "\n" + found.group(3) + "\n"


def available() -> bool:
    """True when every credential the App needs is set on this deployment."""
    return all(_env(n) for n in ("GITHUB_APP_ID", "GITHUB_APP_SLUG", "GITHUB_APP_CLIENT_ID", "GITHUB_APP_CLIENT_SECRET")) \
        and bool(_private_key_pem())


def _require_available() -> None:
    if not available():
        raise GitHubAppError("unavailable", "The GitHub App is not configured on this deployment.", 503)


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def app_jwt(now: Optional[float] = None) -> str:
    """The short-lived RS256 token that proves we are the App (GitHub allows at most ten minutes)."""
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    now = int(now if now is not None else time.time())
    header = _b64url(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode())
    claims = _b64url(json.dumps({"iat": now - 60, "exp": now + 540, "iss": _env("GITHUB_APP_ID")}, separators=(",", ":")).encode())
    try:
        key = serialization.load_pem_private_key(_private_key_pem().encode("utf-8"), password=None)
        signature = key.sign(f"{header}.{claims}".encode("ascii"), padding.PKCS1v15(), hashes.SHA256())
    except Exception as exc:
        hint = "" if "PRIVATE KEY-----" in _private_key_pem() else (
            ": GITHUB_APP_PRIVATE_KEY does not contain a PEM key. Put the whole contents of the .pem file GitHub downloaded "
            "(from -----BEGIN to -----END). The SHA256: value shown on GitHub is only the key's fingerprint, not the key")
        logger.error("The GitHub App private key cannot be used (%s)%s", type(exc).__name__, hint)
        raise GitHubAppError("misconfigured", "The GitHub App is not set up correctly on this deployment.", 502)
    return f"{header}.{claims}.{_b64url(signature)}"


def _request(method: str, url: str, headers: Optional[Dict[str, str]] = None, json_body: Any = None,
             form: Optional[Dict[str, str]] = None, timeout: int = 8):
    """One HTTPS call to GitHub -> (status, parsed JSON or {}). The only function that touches the network."""
    hdrs = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "gcon-coordinator"}
    hdrs.update(headers or {})
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    elif form is not None:
        data = urllib.parse.urlencode(form).encode("utf-8")
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
    request = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as exc:
        status, raw = exc.code, exc.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        where = urllib.parse.urlsplit(url)
        logger.warning("GitHub could not be reached: %s %s%s (%s: %s)", method, where.netloc, where.path, type(exc).__name__,
                       getattr(exc, "reason", None) or exc)
        raise GitHubAppError("unreachable", "GitHub could not be reached. Try again in a moment.", 502)
    try:
        body = json.loads(raw.decode("utf-8")) if raw else {}
    except ValueError:
        body = {}
    return status, body if isinstance(body, (dict, list)) else {}


# ---- stored records (control-plane settings; none of it is secret) ----------------------------------------------

def _load(control_plane, key: str) -> Optional[Dict[str, Any]]:
    if control_plane is None:
        return None
    raw = control_plane.settings.get(key)
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _save(control_plane, key: str, value: Dict[str, Any], by: Optional[str] = None) -> None:
    control_plane.settings.set(key, json.dumps(value), updated_by=by)


def status(control_plane, org_id: str) -> Dict[str, Any]:
    record = _load(control_plane, _RECORD + org_id) if org_id else None
    out = {"available": available(), "connected": bool(record), "account": None, "repository_selection": None, "connected_at": None}
    if record:
        out.update(account=record.get("account"), repository_selection=record.get("repository_selection"),
                   connected_at=record.get("connected_at"))
    return out


# ---- connecting -------------------------------------------------------------------------------------------------

def _state_key() -> bytes:
    return hashlib.sha256(b"gcon-github-app-state|" + _env("GCON_SECRETS_KEY").encode("utf-8")).digest()


def _sign(org_id: str, user_id: str, nonce: str, exp: int) -> str:
    return hmac.new(_state_key(), f"{org_id}|{user_id}|{nonce}|{exp}".encode("utf-8"), hashlib.sha256).hexdigest()


def start(control_plane, org_id: str, user_id: str) -> Dict[str, str]:
    """Record a pending connection for this GCON user and return where to send the browser."""
    _require_available()
    if not _SLUG.match(_env("GITHUB_APP_SLUG")):
        # Usually a whole address was pasted. Sending people to GitHub with it only ends on a GitHub 404 page.
        logger.error("GITHUB_APP_SLUG must be only the App's name from its link (for example gcon), not a web address")
        raise GitHubAppError("misconfigured", "The GitHub App is not set up correctly on this deployment.", 502)
    # Ask GitHub which App our credentials belong to, and send people to THAT App. A configured slug that is someone
    # else's App (App names are shared by everyone on GitHub) would otherwise have customers install a stranger's App.
    status_code, mine = _request("GET", f"{API}/app", headers=_bearer(app_jwt()))
    real = mine.get("slug") if status_code == 200 and isinstance(mine, dict) else None
    if not isinstance(real, str) or not _SLUG.match(real):
        logger.error("GitHub did not accept this App's credentials (HTTP %s): check GITHUB_APP_ID and GITHUB_APP_PRIVATE_KEY", status_code)
        raise GitHubAppError("misconfigured", "The GitHub App is not set up correctly on this deployment.", 502)
    if real.lower() != _env("GITHUB_APP_SLUG").lower():
        logger.error("GITHUB_APP_SLUG is %r but this App's own slug is %r: using %r. Set GITHUB_APP_SLUG=%s",
                     _env("GITHUB_APP_SLUG"), real, real, real)
    logger.info("GitHub App: connection started for org %s (App slug %s)", org_id, real)
    nonce, exp = secrets.token_urlsafe(18), int(time.time()) + PENDING_SECONDS
    _save(control_plane, _PENDING + f"{org_id}:{user_id}", {"nonce": nonce, "exp": exp}, by=user_id)
    state = f"{nonce}.{exp}.{_sign(org_id, user_id, nonce, exp)}"
    slug = urllib.parse.quote(real, safe="")
    return {"install_url": f"{GITHUB}/apps/{slug}/installations/new?state={urllib.parse.quote(state, safe='')}"}


def _bearer(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _discard_user_token(user_token: str) -> None:
    """Best effort: we only needed the GitHub user's token once, so GitHub is told to forget it."""
    try:
        basic = base64.b64encode(f"{_env('GITHUB_APP_CLIENT_ID')}:{_env('GITHUB_APP_CLIENT_SECRET')}".encode()).decode()
        _request("DELETE", f"{API}/applications/{_env('GITHUB_APP_CLIENT_ID')}/token",
                 headers={"Authorization": f"Basic {basic}"}, json_body={"access_token": user_token})
    except Exception:
        pass


def complete(control_plane, org_id: str, user_id: str, code: str, installation_id, state: Optional[str] = None) -> Dict[str, Any]:
    """Finish a connection started by the same GCON user. Raises GitHubAppError."""
    _require_available()
    try:
        installation_id = int(installation_id)
    except (TypeError, ValueError):
        raise GitHubAppError("bad_request", "installation_id must be a number.")
    if not isinstance(code, str) or not code.strip() or len(code) > 200:
        raise GitHubAppError("bad_request", "GitHub did not send a usable authorization code.")

    pending_key = _PENDING + f"{org_id}:{user_id}"
    pending = _load(control_plane, pending_key)
    if pending is not None:
        control_plane.settings.delete(pending_key)          # one attempt per start, whatever happens next
    if not pending or int(pending.get("exp", 0)) < time.time():
        raise GitHubAppError("start_required", "This connection was not started here, or it took too long. "
                             "Choose Connect GitHub again.", 400)
    if state:
        parts = str(state).split(".")
        ok = len(parts) == 3 and parts[0] == pending.get("nonce") and parts[1] == str(pending.get("exp")) \
            and hmac.compare_digest(parts[2], _sign(org_id, user_id, parts[0], int(pending["exp"])))
        if not ok:
            raise GitHubAppError("bad_state", "The connection could not be verified. Choose Connect GitHub again.", 400)

    status_code, body = _request("POST", f"{GITHUB}/login/oauth/access_token", headers={"Accept": "application/json"}, form={
        "client_id": _env("GITHUB_APP_CLIENT_ID"), "client_secret": _env("GITHUB_APP_CLIENT_SECRET"), "code": code.strip(),
    })
    user_token = body.get("access_token") if isinstance(body, dict) else None
    if status_code != 200 or not user_token:
        raise GitHubAppError("bad_code", "GitHub did not accept the authorization. Choose Connect GitHub again.", 400)
    try:
        status_code, me = _request("GET", f"{API}/user", headers=_bearer(user_token))
        if status_code != 200 or not isinstance(me, dict) or not me.get("login"):
            raise GitHubAppError("bad_code", "GitHub did not confirm who you are. Choose Connect GitHub again.", 400)
        # The signed-in GitHub user must really have this installation.
        found, page = False, 1
        while not found and page <= 10:
            status_code, listing = _request("GET", f"{API}/user/installations?per_page=100&page={page}", headers=_bearer(user_token))
            if status_code != 200 or not isinstance(listing, dict):
                raise GitHubAppError("unreachable", "GitHub could not confirm the installation. Try again in a moment.", 502)
            items = listing.get("installations") or []
            found = any(i.get("id") == installation_id and str(i.get("app_id")) == _env("GITHUB_APP_ID") for i in items)
            if len(items) < 100:
                break
            page += 1
        if not found:
            raise GitHubAppError("not_owner", "The GitHub account you signed in with does not have that installation.", 403)
    finally:
        _discard_user_token(user_token)

    status_code, inst = _request("GET", f"{API}/app/installations/{installation_id}", headers=_bearer(app_jwt()))
    if status_code != 200 or not isinstance(inst, dict):
        raise GitHubAppError("not_found", "That installation could not be found.", 404)
    if inst.get("suspended_at"):
        raise GitHubAppError("suspended", "That installation is suspended on GitHub.", 400)
    account = (inst.get("account") or {}).get("login")
    if not account:
        raise GitHubAppError("not_found", "That installation could not be found.", 404)

    holder = _load(control_plane, _INDEX + str(installation_id))
    if holder and holder.get("org_id") != org_id:
        raise GitHubAppError("already_connected", "That GitHub installation is already connected to another GCON organization.", 409)
    previous = _load(control_plane, _RECORD + org_id)
    if previous and previous.get("installation_id") != installation_id:
        control_plane.settings.delete(_INDEX + str(previous["installation_id"]))
    record = {
        "installation_id": installation_id, "account": account, "repository_selection": inst.get("repository_selection"),
        "github_user": me.get("login"), "connected_by": user_id, "connected_at": datetime.now(UTC).isoformat(),
    }
    _save(control_plane, _RECORD + org_id, record, by=user_id)
    _save(control_plane, _INDEX + str(installation_id), {"org_id": org_id}, by=user_id)
    return status(control_plane, org_id)


def disconnect(control_plane, org_id: str) -> Dict[str, Any]:
    """Forget the installation here. (Uninstalling the App is done on GitHub.)"""
    record = _load(control_plane, _RECORD + org_id)
    if record:
        control_plane.settings.delete(_INDEX + str(record.get("installation_id")))
        control_plane.settings.delete(_RECORD + org_id)
    return status(control_plane, org_id)


# ---- using it ---------------------------------------------------------------------------------------------------

def installation_token(control_plane, org_id: str, owner: str, repo: str) -> Optional[str]:
    """A token that can read `owner/repo` and nothing else, valid for about an hour; or None when the App does not
    apply (not connected, another owner's repository, repository not given to the App, installation gone or
    suspended) so the caller carries on as it did before. Raises GitHubAppError only when the App itself is
    broken (bad private key, GitHub unreachable)."""
    if not org_id or not available():
        return None
    record = _load(control_plane, _RECORD + org_id)
    if not record or str(record.get("account", "")).lower() != owner.lower():
        return None
    status_code, body = _request(
        "POST", f"{API}/app/installations/{int(record['installation_id'])}/access_tokens", headers=_bearer(app_jwt()),
        json_body={"repositories": [repo], "permissions": {"contents": "read"}},
    )
    if status_code == 201 and isinstance(body, dict) and body.get("token"):
        return body["token"]
    if status_code in (403, 404, 422):
        logger.info("GitHub App cannot read %s/%s for org %s (HTTP %s)", owner, repo, org_id, status_code)
        return None
    logger.error("Minting a GitHub App token failed for org %s (HTTP %s)", org_id, status_code)
    raise GitHubAppError("unavailable", "Running code from GitHub is not available right now.", 502)
