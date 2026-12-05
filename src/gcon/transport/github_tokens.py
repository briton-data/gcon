"""
An organization's GitHub token, used by the coordinator to read the organization's repositories when a job names one
(`github: "owner/repo@ref"`).

Write-only, like the callback secret: it can be set, checked (is one saved, and since when) and deleted, but no route,
log line, error, receipt, webhook or worker message ever returns it. It is stored sealed (secret_box, Fernet; the key
comes from GCON_SECRETS_KEY) in the control-plane settings, one row per organization, and is decrypted only inside
github_source.fetch_bundle, which hands it to the fetch process for the clone and nowhere else.
"""
import json
import logging
import re
from datetime import datetime, UTC
from typing import Any, Dict, Optional

from gcon.persistence import secret_box

logger = logging.getLogger(__name__)

_KEY_PREFIX = "github_token:"
MIN_LENGTH, MAX_LENGTH = 20, 255
# The shapes GitHub issues: github_pat_ (fine-grained), ghp_ (classic), gho_ / ghu_ (OAuth and user tokens), and the 40
# hex characters classic tokens had before they were given a prefix. Anything else (a number, a word) cannot work.
_GITHUB_TOKEN = re.compile(r"(?:(?:github_pat_|ghp_|gho_|ghu_)[A-Za-z0-9_]+|[0-9a-fA-F]{40})\Z")


class InvalidToken(ValueError):
    """The text is not shaped like a GitHub token. The message never contains the text."""


def _key(org_id: str) -> str:
    return f"{_KEY_PREFIX}{org_id}"


def check_shape(token) -> str:
    if not isinstance(token, str):
        raise InvalidToken("The token must be text.")
    token = token.strip()
    if not (MIN_LENGTH <= len(token) <= MAX_LENGTH) or not token.isascii() or not token.isprintable() or " " in token:
        raise InvalidToken(f"That does not look like a GitHub token ({MIN_LENGTH}-{MAX_LENGTH} printable characters, no spaces).")
    if not _GITHUB_TOKEN.match(token):
        raise InvalidToken("That does not look like a GitHub token. Personal access tokens start with github_pat_ (fine-grained) or ghp_ (classic).")
    return token


def _load(control_plane, org_id: str) -> Optional[Dict[str, Any]]:
    if control_plane is None or not org_id:
        return None
    raw = control_plane.settings.get(_key(org_id))
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        logger.error("Ignoring unreadable GitHub token record for org %s", org_id)
        return None


def put(control_plane, org_id: str, token: str, updated_by: Optional[str] = None) -> Dict[str, Any]:
    """Save (or replace) the organization's token. Returns the status; the token itself is never returned."""
    token = check_shape(token)
    updated_at = datetime.now(UTC).isoformat()
    control_plane.settings.set(
        _key(org_id), json.dumps({"sealed": secret_box.seal(token), "updated_at": updated_at}), updated_by=updated_by,
    )
    return {"configured": True, "updated_at": updated_at}


def get(control_plane, org_id: str) -> Optional[str]:
    """The plaintext token, for the coordinator's own clone and nothing else. None if none is saved or it cannot be
    decrypted (never raises, never logs the token)."""
    record = _load(control_plane, org_id)
    if not record:
        return None
    try:
        return secret_box.open_(record["sealed"])
    except Exception as exc:
        logger.error("The GitHub token of org %s cannot be decrypted (%s)", org_id, type(exc).__name__)
        return None


def status(control_plane, org_id: str) -> Dict[str, Any]:
    record = _load(control_plane, org_id)
    if not record:
        return {"configured": False, "updated_at": None}
    return {"configured": True, "updated_at": record.get("updated_at")}


def delete(control_plane, org_id: str) -> Dict[str, Any]:
    control_plane.settings.delete(_key(org_id))
    return {"configured": False, "updated_at": None}
