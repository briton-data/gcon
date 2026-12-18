"""
GCON Public API v1 — versioned, API-key-authenticated REST API.

This is a separate FastAPI application mounted at /api/v1 by
web_server.py. It is intentionally independent from the dashboard's
cookie-session routes: every request here is authenticated with a
real API key (created from the Management > API Keys panel or the
`/management/api-keys` endpoint), never a browser session cookie.

Every endpoint is backed by the real coordinator/presentation layer
— there is no mock or placeholder data. Interactive docs are
available at /api/v1/docs (Swagger UI) and /api/v1/redoc, with the
raw schema at /api/v1/openapi.json.
"""

import hashlib
import json
import logging
import math
import os
import re
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, UTC
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, Header, HTTPException, Depends, Query, Request, Response, Security
from fastapi.security import APIKeyHeader, HTTPBearer
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, model_validator

from gcon.cluster.coordinator import (
    ConcurrentJobLimitError, NotLeaderError, PolicyRejectionError, WorkersRequiredError,
)
from gcon.cluster.worker_leases import LeaseError
from gcon.execution import code_bundle as code_bundle_mod
from gcon.management.rate_limit import LoginRateLimiter
from gcon.management import plans as plans_mod
from gcon.management.request_limiter import RequestRateLimiter, env_override
from gcon.management.auth import RESET_TOKEN_TTL_MINUTES
from gcon.management.mailer import SmtpMailer, password_reset_message
from gcon.cluster import github_source
from gcon.agent_access.service import AgentAccess, ConsentError
from gcon.transport import callback_secrets, github_app, github_tokens

log = logging.getLogger(__name__)


# ---------------------------------------------------------------
# Response / request schemas (also drive the OpenAPI docs)
# ---------------------------------------------------------------

class WorkersRequiredOut(BaseModel):
    """409 on submission: nothing could run this job, or a verified job lacks enough distinct workers."""
    detail: str = Field(description="What is missing and what to do about it.")
    code: str = Field(description="no_workers, or not_enough_workers_to_verify")
    workers_have: int = Field(description="Workers you can use now: your own, plus hosted workers under an active lease.")
    workers_needed: int = Field(description="1 for a job; the replica count for a verified job.")
    max_leased_workers: int = Field(description="GCON-hosted workers your plan lets you hold (0 = none).")
    leased_workers_held: int = Field(description="Hosted workers you hold now, including ones being released.")
    request_workers: Optional[str] = Field(
        default=None, description="The call that requests more, when your plan has room; otherwise null.")


class LeaseRequestIn(BaseModel):
    count: int = Field(description="How many GCON-hosted workers to lease (all or none).", ge=1, le=50)


class LeaseOut(BaseModel):
    lease_id: str
    node_id: str
    state: str = Field(description="active, ending (finishing its running job), sanitizing (being cleaned) or ended")
    started_at: str
    ending_at: Optional[str] = None
    ended_at: Optional[str] = None
    end_reason: Optional[str] = Field(
        default=None, description="customer_release, idle, worker_lost or staff_release once the lease has ended")


class NodeOut(BaseModel):
    node_id: str
    status: str
    address: Optional[str] = None
    cpu: object = Field(description="CPU utilization percentage, or 'N/A'")
    memory: object = Field(description="Memory utilization percentage, or 'N/A'")
    running_jobs: int
    last_seen: object
    draining: bool
    quarantined: bool = False
    quarantine_reason: Optional[str] = None
    org_id: Optional[str] = None
    gpu_name: Optional[str] = Field(
        default=None,
        description=(
            "Live GPU reading, self-reported by the node's own software "
            "(same trust level cpu/memory always had -- not a "
            "cryptographically attested measurement). None until the "
            "node's first resource report; distinct from the static "
            "'gpu' capability flag used for requires={'gpu': true} "
            "scheduling."
        ),
    )
    gpu_memory_total: int = 0
    gpu_memory_used: int = 0
    gpu_utilization_percent: float = 0.0


class JobOut(BaseModel):
    job_id: str
    client_reference: Optional[str] = None
    status: str
    node_id: Optional[str] = None
    created_at: object = None
    completed_at: object = None
    receipt_id: Optional[str] = None
    artifacts: int = 0
    created_by: Optional[str] = None
    workflow_id: Optional[str] = None
    org_id: Optional[str] = None
    runtime_seconds: object = None
    usage: object = None
    output: Optional[str] = None
    kind: Optional[str] = Field(
        default=None,
        description="'command', 'resourced' or 'staged' -- how the job was submitted.",
    )
    requires: Optional[Dict[str, Any]] = Field(
        default=None, description="Capability requirements the job was submitted with, if any.",
    )
    verify: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Replicated-execution request the job was submitted with, if any.",
    )
    execution_pool: Optional[str] = Field(
        default=None,
        description=(
            "'shared' if this job ran on GCON's shared worker pool, 'dedicated' if it ran "
            "on one of your organization's own workers; absent until the job is placed."
        ),
    )
    verification: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "For a replicated (verify) job, whether the replicas agreed: outcome is "
            "'agreed', 'disputed' (the replicas printed different output or, for a job that ran uploaded "
            "code, wrote different files) or 'unavailable' (they could not be compared). requested, "
            "replicas, incomplete and replaced say how many workers were asked for, how many finished, "
            "whether fewer finished, and how many lost ones were re-run. A disputed job still has "
            "status 'completed' and still carries the first replica's output -- check "
            "this before acting on it. None for a job that was not replicated."
        ),
    )
    error: Optional[str] = Field(
        default=None,
        description="Why a failed/cancelled job ended, when the result carries one.",
    )
    waiting_reason: Optional[str] = Field(
        default=None,
        description="Why a queued (pending) job has not started yet, for example that no worker is available. None once it has started.",
    )
    return_code: Optional[int] = None
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description="For a job submitted with `github`: {type, repo, ref, commit}, the exact commit that ran. None otherwise.",
    )


class ClearJobsIn(BaseModel):
    job_ids: List[str] = Field(
        description="Jobs to clear. Named explicitly -- there is no 'clear everything' form.",
    )


class ClearSkippedOut(BaseModel):
    job_id: str
    reason: str = Field(description="'not_found', 'not_clearable' or 'has_receipt'")
    message: str


class ClearJobsOut(BaseModel):
    cleared: List[str]
    skipped: List[ClearSkippedOut]


MAX_CLEAR_JOBS = 200
_CLEAR_MESSAGES = {
    "not_found": "This job was not found.",
    "not_clearable": "Only failed or cancelled jobs can be cleared.",
    "has_receipt": "This job has a receipt, and receipts are never deleted.",
}


# Fields that decide HOW or WHERE a job runs (privilege, backend, image, node,
# tenant). They belong to the platform, never to the submitter: a request that
# names one is refused outright rather than silently ignored, so nobody can
# believe they asked for, say, an unsandboxed run and got it (or didn't).
_PLATFORM_ONLY_FIELDS = frozenset({
    "sandbox", "sandbox_policy", "sandboxed", "sandbox_required", "require_sandbox",
    "trusted", "privileged", "execution_backend", "backend", "image",
    "docker_image", "docker", "network", "user", "run_as", "node_id", "node",
    "org_id", "created_by",
})


class JobSubmitRequest(BaseModel):
    job_id: Optional[str] = Field(
        default=None,
        description=(
            "DEPRECATED and NOT a job identifier: GCON generates the canonical "
            "job_id and returns it. If sent (and `client_reference` is not), "
            "this value is stored as `client_reference`."
        ),
    )
    client_reference: Optional[str] = Field(
        default=None,
        description=(
            "Your own label for this job (up to 128 printable characters), "
            "returned on the job so you can correlate it with your systems. "
            "Not unique and never used to look a job up or authorise anything."
        ),
    )
    command: str = Field(
        ...,
        description=(
            "The command the job runs. If your plan lists `allowed_programs` (see GET /plan), "
            "the command must be ONE simple command: one of those programs followed by arguments. "
            "Shell operators (; && || | & > <, $( ), backticks), environment prefixes, path-qualified "
            "programs and extra lines are refused with a 400. The arguments themselves are unchecked: "
            "this filter is a convenience that gives a clear error early, not a security boundary -- "
            "jobs run in a sandbox. A plan with no program list accepts any command line."
        ),
    )
    confirm_rerun: bool = Field(
        default=False,
        description=(
            "A job whose command is the same as one of your pending, running or completed jobs is refused with "
            "409 (code duplicate_job) so the same work is not run twice by accident. Send true to run it again on purpose."
        ),
    )
    code_bundle: Optional[str] = Field(
        default=None,
        description=(
            "The sha256 returned by POST /code-bundles for your code. Required: a job without code is refused with a "
            "400. The command runs inside that code, in /work; files the job writes to /gcon_io/outputs (the path is "
            "also in $GCON_OUTPUT_DIR) are sent back and listed in the receipt."
        ),
    )
    github: Optional[str] = Field(
        default=None,
        description=(
            "Run code from GitHub instead of an uploaded bundle: `owner/repo@ref`, where ref is a branch, a tag or a "
            "full commit SHA (a short SHA works only if it is the tip of a branch or tag). Send either this or "
            "code_bundle, not both. GCON resolves the ref to one commit, fetches exactly that commit from "
            "https://github.com (no submodules, symbolic links left out) and runs the command in it like an uploaded "
            "bundle. A private repository needs your organization's token (PUT /github-token). The response and the job "
            "record give the exact commit."
        ),
    )
    include_repo_in_receipt: bool = Field(
        default=False,
        description=(
            "Only with `github`. The signed receipt always records the exact commit GCON fetched (`source_commit`, a "
            "full 40-character SHA) and keeps `code_bundle_hash` as the binding to the bytes that ran. Set this to true "
            "to also put the repository's name (`source_repo`) in the receipt. Receipts are shared with third "
            "parties, so the name stays out unless you ask."
        ),
    )
    artifacts: Optional[List[str]] = Field(
        default=None, description="Not supported through the API: a non-empty list is refused (400). Use dataset_artifacts."
    )
    kind: str = Field(
        default="command",
        description=(
            "'command' (default -- plain, unstructured), 'resourced' "
            "(adds `requires`, matched against node capabilities at "
            "scheduling time), or 'staged' (adds `stages`, a "
            "per-checkpoint progress-reporting contract)."
        ),
    )
    requires: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "'resourced' jobs only: capability requirements matched "
            "against each candidate node before dispatch, e.g. "
            '{"gpu": true, "min_vram_gb": 12, "min_cpu_cores": 4}.'
        ),
    )
    stages: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "'staged' jobs only, e.g. {\"expected\": 15}. GCON does not "
            "run the stages itself -- the job's own code reports each "
            "one via GCON_STAGE_REPORT_PATH; see docs."
        ),
    )
    dataset_artifacts: Optional[List[str]] = Field(
        default=None,
        description=(
            "IDs of artifacts already registered with this coordinator "
            "(not filepaths) that this job declares as input data. "
            "Folded into the receipt's input_hash at completion."
        ),
    )
    callback_url: Optional[str] = Field(
        default=None,
        description=(
            "If set, GCON POSTs a signed JSON payload here when this "
            "job reaches a terminal state (completed/failed/cancelled), "
            "instead of requiring the submitter to poll. Signed with your "
            "organization's callback signing secret (create it with "
            "POST /callback-secret): X-GCON-Timestamp plus "
            "X-GCON-Signature-V2, an HMAC-SHA256 over \"<timestamp>.<body>\". "
            "Reject a delivery whose timestamp is more than a few minutes old."
        ),
    )
    verify: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Dispatches this job to N independently-selected idle nodes "
            "instead of one, and compares their results for agreement -- "
            "e.g. {\"replicas\": 2}. Printed output must be identical unless you set a tolerance for "
            "hardware float differences: {\"replicas\": 2, \"atol\": 1e-4} or {\"replicas\": 2, "
            "\"mode\": \"cosine_similarity\", \"threshold\": 0.999}. Orthogonal to "
            "`kind`/`requires`/`stages`: a 'resourced' or 'staged' job "
            "can also ask for replication. Each replica still gets its "
            "own independently-signed receipt; this only adds a derived "
            "agreement annotation on top, it does not replace or weaken "
            "per-node signing. Previously Python-API only -- see "
            "GCONCoordinator.submit_job's `verify` docstring for full "
            "detail."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_platform_only_fields(cls, data):
        if isinstance(data, dict):
            named = sorted(k for k in data if isinstance(k, str) and k.lower() in _PLATFORM_ONLY_FIELDS)
            if named:
                raise ValueError(
                    "Not accepted on job submission: " + ", ".join(named)
                    + ". How and where a job runs (sandbox, privilege, image, "
                    "node, organization) is decided by GCON, not by the request."
                )
        return data


class JobSubmitResponse(BaseModel):
    job_id: str
    submitted: bool = True
    client_reference: Optional[str] = None
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description="For a job submitted with `github`: {type, repo, ref, commit}, the commit the ref resolved to.",
    )


class JobCancelResponse(BaseModel):
    job_id: str
    cancelled: bool
    process_killed: bool


class WorkflowOut(BaseModel):
    workflow_id: str
    status: str

    class Config:
        extra = "allow"


class ReceiptOut(BaseModel):
    receipt_id: str
    job_id: Optional[str] = None
    status: str
    created_at: object = None


class ArtifactOut(BaseModel):
    artifact_id: str
    filename: str
    sha256: str
    size: int
    uploaded_at: object = None


class ClusterStateOut(BaseModel):
    total_nodes: int
    idle_nodes: int
    registered_node_count: int
    running_jobs: int
    completed_jobs: int
    failed_jobs: int

    class Config:
        extra = "allow"


class HealthOut(BaseModel):
    state: str

    class Config:
        extra = "allow"


class ErrorOut(BaseModel):
    detail: str


class WhoamiOut(BaseModel):
    key_id: str
    key_name: Optional[str] = None
    scopes: List[Any] = Field(default_factory=list)
    owner_user_id: Optional[str] = None
    owner_name: Optional[str] = None


class SharedPoolOut(BaseModel):
    mode: str
    enabled: bool
    description: str
    modes: Dict[str, str]


class EnrollCaOut(BaseModel):
    ca_cert_pem: str
    ca_cert_b64: str
    sha256_fingerprint: str


class ApiKeyOut(BaseModel):
    key_id: str
    name: Optional[str] = None
    status: Optional[str] = None
    scopes: Optional[List[Any]] = None
    secret: Optional[str] = Field(default=None, description="Shown once, when the key is created.")

    model_config = {"extra": "allow"}


class MetricsOut(BaseModel):
    """Organization keys get the first six fields; staff keys also get platform-wide extras."""
    avg_cpu: float
    avg_memory: float
    queued_jobs: int
    running_jobs: int
    completed_jobs: int
    failed_jobs: int

    model_config = {"extra": "allow"}


class EnrollmentAttemptOut(BaseModel):
    model_config = {"extra": "allow"}


class JobAttemptOut(BaseModel):
    model_config = {"extra": "allow"}


class JobRetryOut(BaseModel):
    retried_job_id: Optional[str] = None


class ReceiptDetailOut(BaseModel):
    receipt_id: Optional[str] = None
    job_id: Optional[str] = None

    model_config = {"extra": "allow"}


class TelemetryEventOut(BaseModel):
    model_config = {"extra": "allow"}


class ChangePasswordOut(BaseModel):
    changed: bool


class ResetPasswordOut(BaseModel):
    reset: bool


class DeleteAccountOut(BaseModel):
    deleted: bool


class PricingOut(BaseModel):
    currency: str
    gpu_second_cents: float
    llm_input_token_cents: float
    llm_output_token_cents: float
    flat_fee_per_job_cents: float
    verification_check_cents: float
    assurance_decision_cents: float
    receipt_cents: float
    own_worker_gpu_second_cents: Optional[float] = None


class InvoiceLineItemOut(BaseModel):
    description: str
    quantity: float
    unit: str
    unit_price_cents: float
    amount_cents: int


class InvoiceOut(BaseModel):
    invoice_id: str
    period_start: str
    period_end: str
    currency: str
    amount_cents: int
    status: str = Field(description="open, paid, failed or void. Draft invoices are not shown.")
    created_at: Optional[str] = None
    finalized_at: Optional[str] = None
    paid_at: Optional[str] = None
    hosted_invoice_url: Optional[str] = Field(
        default=None, description="Where to pay this invoice, when a payment provider hosts it. null for invoices paid by hand.")
    line_items: List[InvoiceLineItemOut]


class UsageTotalsOut(BaseModel):
    job_count: int
    compute_seconds: float
    llm_input_tokens: int
    llm_output_tokens: int
    receipt_count: int
    verification_count: int
    assurance_decision_count: int


class PlanOut(BaseModel):
    plan: str
    requests_per_minute: Optional[int] = Field(
        description="Requests allowed per rolling minute; null = no limit.")
    max_concurrent_jobs: Optional[int] = Field(
        description="Jobs allowed pending or running at once; null = no limit.")
    allowed_programs: Optional[List[str]] = Field(
        description="Programs a job's command may start with (one simple command, no shell "
                    "operators); null = any program.")
    max_runtime_seconds: Optional[int] = Field(
        description="Seconds a job may run before it is stopped; null = no limit.")
    jobs_in_flight: int = Field(description="Your jobs pending or running right now.")
    max_workers: Optional[int] = Field(
        description="Workers you host and enroll yourself that your plan allows at once. 0 means your plan "
                    "includes none (it does NOT mean unlimited).")
    max_leased_workers: int = Field(
        description="GCON-hosted workers your plan lets you hold at once. 0 means your plan includes none "
                    "(it does NOT mean unlimited).")
    leased_workers_held: int = Field(
        description="GCON-hosted workers you hold now, including ones being released or cleaned (they still count).")
    verification: bool = Field(
        description="Whether your plan lets you run a job on several workers and compare the results.")
    included_usage_cents: int = Field(
        description="Usage your plan includes each month, in cents. It shows as a credit line on your invoice and usage preview. 0 means none.")
    monthly_fee_cents: int = Field(
        description="What your plan costs each month, in cents, charged on the monthly invoice (not for the month you join). 0 means no fee.")


class UsagePreviewOut(BaseModel):
    period_start: str
    period_end: str = Field(description="Exclusive.")
    currency: str
    usage: UsageTotalsOut
    line_items: List[InvoiceLineItemOut]
    amount_cents: int = Field(description="Total of the line items. A preview, not an invoice.")


class CustomerSignupIn(BaseModel):
    org_name: str
    name: str
    email: str
    password: str


class CustomerLoginIn(BaseModel):
    email: str
    password: str


class CustomerAuthOut(BaseModel):
    """
    Response for /auth/signup and /auth/login. Both return a freshly
    created API key in `api_key` (the secret is revealed exactly once,
    same convention as ManagementLayer.create_api_key() everywhere
    else -- it cannot be retrieved again after this response). A
    separate frontend stores `api_key.secret` and sends it as a Bearer
    token on every subsequent /api/v1 request -- the same
    authentication every other endpoint in this file already uses --
    and revokes it on logout. No session cookie is involved anywhere
    in this file.
    """
    organization: Optional[dict] = None
    customer_user: Optional[dict] = None
    api_key: Optional[dict] = None

    class Config:
        extra = "allow"


class ForgotPasswordIn(BaseModel):
    email: str


class ForgotPasswordOut(BaseModel):
    """
    Password reset responses are deliberately identical for known and
    unknown email addresses. When SMTP is configured, a single-use,
    time-limited reset token is emailed to the account's address and is
    never returned in the API response. In local development,
    GCON_EXPOSE_RESET_TOKEN can be enabled to return the token directly.
    If SMTP is not configured, no token is issued.
    """
    token: Optional[str] = None
    delivery: str = Field(
        default="unavailable",
        description=(
            "'email': a reset link was emailed if the account exists (the same "
            "answer is given for every address). 'unavailable': email isn't set up, "
            "so nothing was sent and no token was issued. 'dev_token': "
            "GCON_EXPOSE_RESET_TOKEN is set, so the token is returned in this "
            "response -- local development only."
        ),
    )


class ResetPasswordIn(BaseModel):
    token: str
    new_password: str


class ApiKeyCreateIn(BaseModel):
    name: str


class ChangePasswordIn(BaseModel):
    current_password: str
    new_password: str


class DeleteAccountIn(BaseModel):
    password: str
    org_name: str = Field(description="The workspace name, typed to confirm.")


MIN_PASSWORD_LENGTH = 8
MAX_PASSWORD_LENGTH = 256
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _validate_password(password):
    """Server-side password rule (the frontend's own check is only a
    convenience -- it is not the security boundary). Raises ValueError
    with a message safe to show to the customer."""
    if not isinstance(password, str) or len(password) < MIN_PASSWORD_LENGTH:
        raise ValueError(f"Password must be at least {MIN_PASSWORD_LENGTH} characters.")
    if len(password) > MAX_PASSWORD_LENGTH:
        raise ValueError(f"Password must be at most {MAX_PASSWORD_LENGTH} characters.")


def _validate_signup(payload):
    if not (payload.org_name or "").strip():
        raise ValueError("Organization name is required.")
    if not (payload.name or "").strip():
        raise ValueError("Your name is required.")
    if not _EMAIL_RE.match((payload.email or "").strip()):
        raise ValueError("Enter a valid email address.")
    _validate_password(payload.password)


SIGNUPS_PER_HOUR_PER_IP = 10
MAX_SESSION_KEYS_PER_CUSTOMER = 5
_CLIENT_REFERENCE_MAX = 128
_IDEMPOTENCY_KEY_MAX = 255
# Serialises "look up key -> submit -> record key" per (org, key). Only the
# leader accepts submissions, so one process-local lock set is enough. Each
# (org, key) has its own lock, created on demand and dropped when nobody holds
# or waits for it, so a request never waits on a different key.
_IDEMPOTENCY_GUARD = threading.Lock()
_IDEMPOTENCY_LOCKS: Dict[str, list] = {}  # "org\0key" -> [lock, holders and waiters]


def _new_job_id() -> str:
    """Canonical, server-minted job id: unguessable and globally unique, so
    no submitter can pick, collide with, or probe for another tenant's id."""
    return "job_" + uuid.uuid4().hex


def _new_workflow_id() -> str:
    return "wf_" + uuid.uuid4().hex


def _clean_client_reference(value):
    """Validate the submitter's own label: a correlation tag, nothing more."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise HTTPException(status_code=400, detail="client_reference must be a string.")
    value = value.strip()
    if not value:
        return None
    if len(value) > _CLIENT_REFERENCE_MAX or not value.isprintable():
        raise HTTPException(
            status_code=400,
            detail=f"client_reference must be at most {_CLIENT_REFERENCE_MAX} printable characters.",
        )
    return value


def _request_fingerprint(payload) -> str:
    """Hash of what a submission asks GCON to DO. `client_reference` is only a
    label, so changing it does not make a retry a different request."""
    material = {
        name: getattr(payload, name)
        for name in ("command", "artifacts", "kind", "requires", "stages",
                     "dataset_artifacts", "callback_url", "verify", "code_bundle", "github", "include_repo_in_receipt")
    }
    blob = json.dumps(material, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _workflow_fingerprint(payload) -> str:
    """Hash of what a workflow submission asks GCON to DO: its jobs, their commands, the code they run in and their dependencies. The
    name and the workflow_id label are only labels, so changing them does not make a retry a different request."""
    material = [
        {"job_id": j.job_id, "command": j.command, "depends_on": list(j.depends_on), "code_bundle": j.code_bundle}
        for j in payload.jobs
    ]
    blob = json.dumps(material, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


@contextmanager
def _idempotency_lock(org_id, key):
    name = f"{org_id or ''}\0{key}"
    with _IDEMPOTENCY_GUARD:
        entry = _IDEMPOTENCY_LOCKS.setdefault(name, [threading.Lock(), 0])
        entry[1] += 1
    try:
        with entry[0]:
            yield
    finally:
        with _IDEMPOTENCY_GUARD:
            entry[1] -= 1
            if entry[1] == 0:
                del _IDEMPOTENCY_LOCKS[name]


def create_api_v1_app(management, presentation, rate_limiter=None, client_ip=None, mailer=None):
    """
    Build the /api/v1 sub-application. `management` is the shared
    ManagementLayer instance (for API key auth) and `presentation`
    is the shared PresentationLayer (for real cluster data) — the
    same instances the dashboard itself uses, so the public API and
    the dashboard are always looking at the same live state.

    `rate_limiter` / `client_ip` are optional: WebServer passes its own
    LoginRateLimiter and trusted-proxy-aware IP resolver so /auth/login
    is throttled with the same configuration as the staff login. When
    omitted (tests, standalone use) a private in-process limiter and the
    plain TCP peer address are used. `mailer` sends password-reset emails
    (default: SmtpMailer, configured through GCON_SMTP_* environment variables).
    """
    if mailer is None:
        mailer = SmtpMailer()
    if rate_limiter is None:
        rate_limiter = LoginRateLimiter(db=getattr(management, "db", None))
    if client_ip is None:
        def client_ip(request):
            return request.client.host if request.client else None

    # Signup creates an organization, a user and a working API key with no
    # human check. Without a limit one client can mint them without bound
    # (16 parallel signups, 0 errors). Every signup attempt counts, per client
    # IP: SIGNUPS_PER_HOUR_PER_IP of them, then 429 until the window ages out.
    signup_limiter = LoginRateLimiter(
        max_attempts=SIGNUPS_PER_HOUR_PER_IP, window_minutes=60, lockout_minutes=60,
        db=getattr(management, "db", None),
    )

    # General request limit, applied in require_scope after the key has
    # authenticated: each organization gets its plan's requests_per_minute (see
    # gcon.management.plans), unless GCON_API_RATE_LIMIT_PER_MINUTE overrides it
    # for everyone (0 = off). See gcon.management.request_limiter.
    request_limiter = RequestRateLimiter(plans_mod.DEFAULT_PLAN_LIMITS[plans_mod.DEFAULT_PLAN]["requests_per_minute"])
    _rate_env = env_override()
    if _rate_env is None:
        log.info("Public API request limit: per organization, from its plan")
    elif _rate_env == 0:
        log.warning("Public API request limit is OFF for everyone (GCON_API_RATE_LIMIT_PER_MINUTE=0)")
    else:
        log.info("Public API request limit: %d per organization per minute for every plan (GCON_API_RATE_LIMIT_PER_MINUTE)", _rate_env)

    app = FastAPI(
        title="GCON Public API",
        version="1.0.0",
        description=(
            "Versioned public API for the GCON distributed compute "
            "cluster. Authenticate with an API key created in the "
            "dashboard's Management > API Keys panel, sent either as "
            "`Authorization: Bearer <key>` or `X-API-Key: <key>`."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        responses={429: {"model": ErrorOut, "description": "Too many requests -- see the Retry-After header."}},
    )

    _PUBLIC_ROUTES = (
        ("post", "/auth/signup"), ("post", "/auth/login"), ("post", "/auth/forgot-password"),
        ("post", "/auth/reset-password"), ("get", "/enroll/ca"),
    )
    _default_openapi = app.openapi

    def _openapi_with_security():
        if app.openapi_schema:
            return app.openapi_schema
        schema = _default_openapi()
        # Either header works: two alternatives, not one requirement needing both.
        schema["security"] = [{"BearerAuth": []}, {"ApiKeyAuth": []}]
        for method, path in _PUBLIC_ROUTES:
            op = schema["paths"].get(path, {}).get(method)
            if op is not None:
                op["security"] = []
        return schema

    app.openapi = _openapi_with_security

    # ------------------------------------------------------------
    # Auth dependency factory
    # ------------------------------------------------------------

    bearer_scheme = HTTPBearer(
        scheme_name="BearerAuth", auto_error=False,
        description="An API key sent as `Authorization: Bearer <key>`.",
    )
    api_key_scheme = APIKeyHeader(
        name="X-API-Key", scheme_name="ApiKeyAuth", auto_error=False,
        description="An API key sent as `X-API-Key: <key>`. Use either this or BearerAuth.",
    )

    def require_scope(scope: Optional[str] = None, tenant: bool = True):
        # `tenant=True` (the default) marks a route that serves a customer's
        # own data: the key must belong to an organization. An org-less or
        # ownerless key resolves to org_id=None, which every query below reads
        # as "no filter" -- i.e. EVERY tenant's jobs, receipts and workflows --
        # so it is refused here, once, before any route body runs. Cluster-wide
        # routes that never filter by organization opt out with tenant=False.
        def dependency(
            request: Request,
            _bearer=Security(bearer_scheme),
            _api_key=Security(api_key_scheme),
        ):
            # The two Security() parameters only declare the schemes in the OpenAPI
            # spec; the headers are read here so the existing parsing is unchanged.
            authorization = request.headers.get("authorization")
            x_api_key = request.headers.get("x-api-key")
            secret = x_api_key
            if not secret and authorization:
                parts = authorization.split(" ", 1)
                if len(parts) == 2 and parts[0].lower() == "bearer":
                    secret = parts[1]
                else:
                    secret = authorization

            if not secret:
                raise HTTPException(
                    status_code=401,
                    detail="Missing API key. Send it as 'Authorization: Bearer <key>' "
                           "or 'X-API-Key: <key>'.",
                )

            try:
                key, owner = management.authenticate_api_key(secret, required_scope=scope)
            except ValueError as e:
                raise HTTPException(status_code=401, detail=str(e))

            if tenant and (owner is None or getattr(owner, "organization_id", None) is None):
                raise HTTPException(
                    status_code=403,
                    detail="This API key is not attached to an organization, so it "
                           "cannot be used to read or change customer data.",
                )

            # Count per organization so extra API keys do not buy extra
            # allowance; org-less (staff) keys are counted per key. The number
            # is the organization's plan, looked up on every request so a staff
            # change applies immediately. 0 = no limit.
            org = getattr(owner, "organization_id", None) if owner is not None else None
            allowance = management.get_org_limits(org)["requests_per_minute"]
            if allowance > 0:
                allowed, retry_after = request_limiter.hit(
                    f"org:{org}" if org else f"key:{key.key_id}", allowance
                )
                if not allowed:
                    wait = max(1, math.ceil(retry_after))
                    raise HTTPException(
                        status_code=429,
                        detail=(
                            f"Rate limit exceeded: at most {allowance} requests per "
                            f"minute on your plan. Retry in {wait} second(s)."
                        ),
                        headers={"Retry-After": str(wait)},
                    )

            return {"key": key, "owner": owner}

        return dependency

    # ------------------------------------------------------------
    # Auth
    #
    # /auth/signup, /auth/login, /auth/forgot-password and
    # /auth/reset-password are deliberately the only routes in this
    # file that do NOT require an API key -- they are how a customer
    # gets one in the first place. A separate frontend (its own
    # repo/deploy, not part of gcon-rebuild) calls them directly:
    # signup and login each return a usable API key immediately (same
    # one-time-reveal convention as every other key creation in this
    # codebase), which the frontend sends as a Bearer token on every
    # other call and revokes on logout. No session cookie, no
    # server-rendered page -- pure JSON in, JSON out.
    # ------------------------------------------------------------

    @app.post("/webhooks/stripe", include_in_schema=False)
    async def stripe_webhook(request: Request):
        """Called by Stripe, not by customers: payment events for invoices GCON issued. Public on purpose; the Stripe
        signature (checked against GCON_STRIPE_WEBHOOK_SECRET) is what proves a request is genuine."""
        from gcon.billing.stripe_webhooks import WebhookNotConfigured, WebhookSignatureError
        payload = await request.body()
        try:
            result = management.process_stripe_webhook(payload, request.headers.get("stripe-signature", ""))
        except WebhookNotConfigured:
            # 503, not 4xx: Stripe retries a failing delivery for days, so it still arrives once the secret is set.
            raise HTTPException(status_code=503, detail="Stripe webhooks are not configured on this server.")
        except WebhookSignatureError:
            raise HTTPException(status_code=400, detail="Invalid signature.")
        return {"received": True, "outcome": result["outcome"]}

    @app.post(
        "/auth/signup",
        response_model=CustomerAuthOut,
        tags=["Auth"],
        summary="Create a new organization and customer account",
        responses={400: {"model": ErrorOut}},
    )
    def auth_signup(payload: CustomerSignupIn, request: Request):
        ip = client_ip(request)
        try:
            signup_limiter.check("signup", ip)
        except ValueError:
            raise HTTPException(status_code=429, detail="Too many signups from this address. Try again later.")
        signup_limiter.record_failure("signup", ip)      # counts the attempt, success or not
        try:
            _validate_signup(payload)
            result = management.signup_customer(
                payload.org_name, payload.name, payload.email, payload.password,
            )
        except ValueError as e:
            # signup_customer's own duplicate-email check (see its
            # docstring) -- surfaced as-is, a signup form is expected
            # to show this directly to the customer.
            raise HTTPException(status_code=400, detail=str(e))
        return result

    @app.post(
        "/auth/login",
        response_model=CustomerAuthOut,
        tags=["Auth"],
        summary="Log in: verify credentials and receive a session API key",
        responses={401: {"model": ErrorOut}, 429: {"model": ErrorOut}},
    )
    def auth_login(payload: CustomerLoginIn, request: Request):
        # Rate-limited exactly like the staff login (check -> 429,
        # record_failure on a bad password, record_success clears the
        # counter), but under its own "customer-login:" key namespace
        # so a customer's failed attempts can never lock out a staff
        # account that happens to share an email address.
        limiter_key = f"customer-login:{payload.email}"
        ip = client_ip(request)
        try:
            rate_limiter.check(limiter_key, ip)
        except ValueError as e:
            raise HTTPException(status_code=429, detail=str(e))

        # Deliberately calls customer_registry.authenticate() directly
        # rather than management.customer_login() -- the latter also
        # creates a cookie-session row this API never reads.
        customer = management.customer_registry.authenticate(payload.email, payload.password)
        if customer is None:
            rate_limiter.record_failure(limiter_key, ip)
            raise HTTPException(status_code=401, detail="Invalid email or password.")
        rate_limiter.record_success(limiter_key, ip)

        try:
            organization = management.org_registry.get_organization(customer.org_id).to_dict()
        except ValueError:
            organization = None

        # A successful password login is what grants the frontend a
        # credential: a fresh, named API key (same scopes, same 90-day
        # expiry as every customer key) revealed exactly once in this
        # response. The frontend sends it as a Bearer token and revokes
        # it on logout (DELETE /auth/api-keys/{key_id}, key_id from
        # /whoami). Without this a customer who logged out could never
        # get back in, since no other route hands out a first key.
        stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
        session_key = management.create_customer_api_key(
            customer.org_id, customer.customer_user_id, f"Web session {stamp} UTC",
        )
        # Every login mints a key; without a bound they pile up forever
        # (and each stays valid 90 days). Keep the newest few per customer.
        management.limit_session_api_keys(customer.customer_user_id, keep=MAX_SESSION_KEYS_PER_CUSTOMER)
        return {
            "organization": organization,
            "customer_user": customer.to_dict(),
            "api_key": session_key,
        }

    def _deliver_reset_email(to, subject, body):
        # Runs in a background thread: the response must not wait for (or
        # reveal, by its timing) whether an email was actually sent. Nothing
        # sensitive is logged -- the token only ever appears in `body`.
        try:
            mailer.send(to, subject, body)
        except Exception as e:
            log.error("Password reset email could not be sent (%s: %s)", type(e).__name__, str(e)[:200])

    @app.post(
        "/auth/forgot-password",
        response_model=ForgotPasswordOut,
        tags=["Auth"],
        summary="Request a password reset",
    )
    def auth_forgot_password(payload: ForgotPasswordIn, request: Request):
        # Three modes, decided fresh on every call (environment is read live):
        #
        # 1. GCON_EXPOSE_RESET_TOKEN=1 -- local development ONLY: the token is
        #    returned in the response so the flow can be tried without a mail
        #    server. Never enable this in production: it lets anyone who knows
        #    an email address take over that account.
        # 2. Email configured (GCON_SMTP_HOST / _FROM, GCON_WEB_BASE_URL) -- the
        #    real thing: create a single-use, time-limited token and EMAIL it to
        #    the account's own address. The caller is never given the token.
        # 3. Otherwise -- no way to deliver a token to its rightful owner, so none
        #    is created; the response says so.
        #
        # In every mode the answer is identical for known and unknown emails, so
        # this can't be used to discover which addresses have accounts.
        expose = os.environ.get("GCON_EXPOSE_RESET_TOKEN", "").strip().lower() in ("1", "true", "yes")
        if expose:
            customer = management.customer_registry.get_user_by_email(payload.email)
            if customer is None:
                return {"token": None, "delivery": "dev_token"}
            token = management.customer_reset_token_manager.create_token(customer.customer_user_id)
            return {"token": token, "delivery": "dev_token"}

        if not mailer.configured():
            return {"token": None, "delivery": "unavailable"}

        # Every request counts against a per-address limit (whether or not the
        # account exists), so this can't be used to flood someone's inbox.
        limiter_key = f"customer-reset:{payload.email.strip().lower()}"
        ip = client_ip(request)
        try:
            rate_limiter.check(limiter_key, ip)
        except ValueError:
            raise HTTPException(status_code=429, detail="Too many reset requests. Please wait a few minutes and try again.")
        rate_limiter.record_failure(limiter_key, ip)

        customer = management.customer_registry.get_user_by_email(payload.email)
        if customer is not None:
            token = management.customer_reset_token_manager.create_token(customer.customer_user_id)
            subject, body = password_reset_message(getattr(customer, "name", ""), token, RESET_TOKEN_TTL_MINUTES)
            threading.Thread(target=_deliver_reset_email, args=(customer.email, subject, body), daemon=True).start()
        return {"token": None, "delivery": "email"}

    @app.post(
        "/auth/reset-password",
        response_model=ResetPasswordOut,
        tags=["Auth"],
        summary="Set a new password using a reset token",
        responses={400: {"model": ErrorOut}},
    )
    def auth_reset_password(payload: ResetPasswordIn):
        try:
            _validate_password(payload.new_password)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        customer_user_id = management.customer_reset_token_manager.get_customer_user_id(payload.token)
        if customer_user_id is None:
            raise HTTPException(status_code=400, detail="This reset link is invalid or has expired.")
        management.customer_registry.set_password(customer_user_id, payload.new_password)
        management.customer_reset_token_manager.consume_token(payload.token)
        # Invalidate every other outstanding token for this user too,
        # not just the one just used -- otherwise an old, still-valid
        # reset link sitting in an inbox could reset the password
        # again later, silently, after the customer thinks this is
        # done and forgotten.
        management.customer_reset_token_manager.invalidate_all_for_user(customer_user_id)
        return {"reset": True}

    # ------------------------------------------------------------
    # Account: change password, delete account (signed-in customer)
    # ------------------------------------------------------------

    def _customer_id_of(auth):
        owner = auth["owner"]
        customer_id = getattr(owner, "user_id", None) if owner else None
        try:
            management.customer_registry.get_user(customer_id)
        except ValueError:
            raise HTTPException(status_code=403, detail="Only a customer account can do this.")
        return customer_id

    @app.post(
        "/auth/change-password",
        response_model=ChangePasswordOut,
        tags=["Auth"],
        summary="Change your password",
        description=(
            "Needs your current password. Other browser sessions are signed out; "
            "the key making this request and keys you created for your own code stay valid."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 429: {"model": ErrorOut}},
    )
    def auth_change_password(payload: ChangePasswordIn, request: Request, auth=Depends(require_scope())):
        customer_id = _customer_id_of(auth)
        limiter_key = f"customer-password:{customer_id}"
        ip = client_ip(request)
        try:
            rate_limiter.check(limiter_key, ip)
        except ValueError as e:
            raise HTTPException(status_code=429, detail=str(e))
        try:
            _validate_password(payload.new_password)
            management.change_customer_password(
                customer_id, payload.current_password, payload.new_password,
                keep_key_id=auth["key"].key_id,
            )
        except ValueError as e:
            if str(e) == "Current password is incorrect.":
                rate_limiter.record_failure(limiter_key, ip)
            raise HTTPException(status_code=400, detail=str(e))
        rate_limiter.record_success(limiter_key, ip)
        return {"changed": True}

    @app.post(
        "/auth/delete-account",
        response_model=DeleteAccountOut,
        tags=["Auth"],
        summary="Delete your account and workspace",
        description=(
            "Permanently removes every account, API key and worker enroll token of your "
            "organization, and the organization. Needs your password and the workspace name. "
            "Refused while a job is queued or running or one of your workers is online. "
            "Job records, receipts and invoices are kept by GCON but can no longer be reached."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 429: {"model": ErrorOut}},
    )
    def auth_delete_account(payload: DeleteAccountIn, request: Request, auth=Depends(require_scope())):
        customer_id = _customer_id_of(auth)
        limiter_key = f"customer-delete:{customer_id}"
        ip = client_ip(request)
        try:
            rate_limiter.check(limiter_key, ip)
        except ValueError as e:
            raise HTTPException(status_code=429, detail=str(e))
        try:
            management.delete_customer_account(customer_id, payload.password, payload.org_name)
        except ValueError as e:
            if str(e) == "Password is incorrect.":
                rate_limiter.record_failure(limiter_key, ip)
            raise HTTPException(status_code=400, detail=str(e))
        rate_limiter.record_success(limiter_key, ip)
        return {"deleted": True}

    # ------------------------------------------------------------
    # API keys (customer self-service)
    #
    # Uses require_scope() with no scope argument -- valid
    # authentication only, no specific scope required. Neither
    # existing scope ("Submit workflows" / "View monitoring") is
    # semantically about key management, so requiring either one
    # would arbitrarily lock out a key that only has the other.
    # ------------------------------------------------------------

    _POOL_MODE_HELP = {
        "off": "Your jobs never run on GCON's shared workers.",
        "basic": "Jobs that bring no artifacts or datasets of your own may run on shared workers "
                 "when none of your own workers is available. (default)",
        "full": "Jobs may run on shared workers including their artifacts and datasets.",
    }

    @app.get(
        "/org/shared-pool",
        response_model=SharedPoolOut,
        tags=["Organization"],
        summary="Whether this organization's jobs may run on GCON's shared worker pool "
                "(read-only: GCON changes it on request, an API key cannot)",
        responses={401: {"model": ErrorOut}},
    )
    def get_shared_pool(auth=Depends(require_scope())):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is None or presentation.coordinator.control_plane is None:
            raise HTTPException(status_code=400, detail="This key has no organization.")
        mode = presentation.coordinator.control_plane.org_pool_settings.get_mode(org_id)
        enabled = bool(getattr(presentation.coordinator, "shared_pool_enabled", False))
        description = _POOL_MODE_HELP[mode] if enabled else (
            "GCON's shared worker pool is switched off. Request GCON-hosted workers with POST /workers/leases, "
            "or enroll your own.")
        return {"mode": mode, "enabled": enabled, "description": description, "modes": _POOL_MODE_HELP}

    # ---- GCON-hosted workers, leased to this organization ------------------------------------------------
    class DuplicateJobError(Exception):
        def __init__(self, existing_job_id, existing_status):
            self.existing_job_id, self.existing_status = existing_job_id, existing_status

    @app.exception_handler(DuplicateJobError)
    async def _duplicate_job(request, exc):
        return JSONResponse(status_code=409, content={
            "code": "duplicate_job",
            "detail": (f"You already have a {exc.existing_status} job with this command ({exc.existing_job_id}). "
                       "To run it again, confirm the rerun."),
            "existing_job_id": exc.existing_job_id,
            "existing_status": exc.existing_status,
        })

    @app.exception_handler(WorkersRequiredError)
    async def _workers_required(request, exc):
        # 409: the request is fine; the organization has not claimed (or does not have) workers to run it.
        return JSONResponse(status_code=409, content=exc.body)

    def _check_workers_for_workflow(org_id):
        # The same resolver submit_job uses, so there is one rule (and one switch for tests that are not about it).
        resolver = presentation.coordinator.org_worker_gate_resolver
        refusal = resolver(org_id, 1) if (org_id and resolver is not None) else None
        if refusal:
            raise WorkersRequiredError(refusal)

    def _lease_manager():
        manager = getattr(presentation.coordinator, "worker_leases", None)
        if manager is None:
            raise HTTPException(status_code=503, detail="Hosted workers are not available on this coordinator.")
        return manager

    def _org_of(auth):
        owner = auth["owner"]
        return getattr(owner, "organization_id", None) if owner else None

    def _lease_out(lease):
        return {k: lease.get(k) for k in
                ("lease_id", "node_id", "state", "started_at", "ending_at", "ended_at", "end_reason")}

    def _lease_http_error(exc):
        status = {"bad_request": 400, "plan_limit": 403, "not_enough_workers": 409, "not_found": 404}.get(exc.code, 400)
        body = {"detail": str(exc), "code": exc.code}
        if exc.code == "not_enough_workers":
            body["available"] = exc.available
        return JSONResponse(status_code=status, content=body)

    @app.post(
        "/workers/leases",
        response_model=List[LeaseOut],
        tags=["Workers"],
        summary="Lease GCON-hosted workers: they run this organization's jobs, and only its jobs, until released",
        responses={401: {"model": ErrorOut}, 403: {"model": ErrorOut}, 409: {"model": ErrorOut}},
    )
    def request_worker_leases(payload: LeaseRequestIn, auth=Depends(require_scope("Submit workflows"))):
        """All or none: either `count` workers are leased or nothing changes. 403 when the plan does not include
        hosted workers (or `count` would pass its limit); 409 when fewer than `count` are free right now."""
        try:
            leases = _lease_manager().request(_org_of(auth), payload.count, auth["owner"].name)
        except LeaseError as exc:
            return _lease_http_error(exc)
        return jsonable_encoder([_lease_out(l) for l in leases])

    @app.get(
        "/workers/leases",
        response_model=List[LeaseOut],
        tags=["Workers"],
        summary="This organization's hosted-worker leases (open ones, and recently ended)",
        responses={401: {"model": ErrorOut}},
    )
    def list_worker_leases(auth=Depends(require_scope("View monitoring"))):
        manager = _lease_manager()
        return jsonable_encoder(
            [_lease_out(l) for l in presentation.coordinator.control_plane.worker_leases.list_for_org(_org_of(auth))])

    @app.delete(
        "/workers/leases/{lease_id}",
        response_model=LeaseOut,
        tags=["Workers"],
        summary="Release a leased worker. It finishes the job it is running, is cleaned, and returns to GCON's pool",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def release_worker_lease(lease_id: str, auth=Depends(require_scope("Submit workflows"))):
        try:
            lease = _lease_manager().release(lease_id, org_id=_org_of(auth), by=auth["owner"].name)
        except LeaseError as exc:
            # Same 404 whether the lease does not exist or belongs to another organization.
            return _lease_http_error(exc)
        return jsonable_encoder(_lease_out(lease))

    @app.get(
        "/enroll/ca",
        response_model=EnrollCaOut,
        tags=["Workers"],
        summary="The coordinator's CA certificate and its fingerprint (public)",
        responses={503: {"model": ErrorOut}},
    )
    def get_enroll_ca():
        """
        Public on purpose: a CA certificate is not a secret, and a website
        building a worker's join command needs it so the customer never has to
        handle a CA file. Workers verify enrollment against it.
        """
        from gcon.transport import tls
        from gcon.transport.config import TransportConfig

        plane = presentation.coordinator.control_plane
        try:
            cert_dir = TransportConfig.load(plane).tls_cert_dir
            return tls.read_ca(cert_dir)
        except (OSError, ValueError):
            raise HTTPException(
                status_code=503,
                detail="The coordinator has not created its certificate authority yet.",
            )

    @app.get(
        "/auth/api-keys",
        response_model=List[ApiKeyOut],
        tags=["Auth"],
        summary="List this organization's API keys",
        responses={401: {"model": ErrorOut}},
    )
    def list_api_keys(auth=Depends(require_scope())):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is None:
            return []
        return jsonable_encoder(management.list_customer_api_keys(org_id))

    @app.post(
        "/auth/api-keys",
        response_model=ApiKeyOut,
        tags=["Auth"],
        summary="Create a new API key for this organization",
        responses={401: {"model": ErrorOut}},
    )
    def create_api_key(payload: ApiKeyCreateIn, auth=Depends(require_scope())):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is None:
            raise HTTPException(status_code=400, detail="This key has no organization to create a key for.")
        # created_by is the CALLER (owner.user_id), not necessarily
        # whoever's key this ends up looking like it belongs to -- any
        # teammate's key can create a new key for the org, matching
        # list_customer_api_keys' own "org-level, not per-user
        # resource" principle.
        return jsonable_encoder(
            management.create_customer_api_key(org_id, owner.user_id, payload.name)
        )

    @app.delete(
        "/auth/api-keys/{key_id}",
        response_model=ApiKeyOut,
        tags=["Auth"],
        summary="Revoke an API key",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def revoke_api_key(key_id: str, auth=Depends(require_scope())):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        try:
            return jsonable_encoder(management.revoke_customer_api_key(org_id, key_id))
        except ValueError as e:
            # revoke_customer_api_key already gives the same message
            # for "doesn't exist" and "belongs to a different org" --
            # see its own docstring - so this can't be used to probe
            # for other orgs' key ids either.
            raise HTTPException(status_code=404, detail=str(e))

    # ------------------------------------------------------------
    # Cluster
    # ------------------------------------------------------------

    @app.get(
        "/cluster",
        response_model=ClusterStateOut,
        tags=["Cluster"],
        summary="Get current cluster state",
        responses={401: {"model": ErrorOut}},
    )
    def get_cluster(auth=Depends(require_scope("View monitoring", tenant=False))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is not None:
            # A customer sees only its own workers and jobs: platform-wide
            # counts (and worker ids) describe other customers' and GCON's own
            # infrastructure and work. Keys with no organization are staff.
            return jsonable_encoder(presentation.get_org_cluster_state(org_id))
        return jsonable_encoder(presentation.get_cluster_state())

    @app.get(
        "/health",
        response_model=HealthOut,
        tags=["Cluster"],
        summary="Get overall cluster health",
        responses={401: {"model": ErrorOut}},
    )
    def get_health(auth=Depends(require_scope("View monitoring", tenant=False))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is not None:
            # Own workers and jobs only (see get_cluster above): the platform-wide health carries
            # every customer's counts and GCON's internal detail.
            return jsonable_encoder(presentation.get_org_health(org_id))
        return jsonable_encoder(presentation.get_cluster_health())

    @app.get(
        "/metrics",
        response_model=MetricsOut,
        tags=["Cluster"],
        summary="Get aggregate node and job metrics",
        responses={401: {"model": ErrorOut}},
    )
    def get_metrics(auth=Depends(require_scope("View monitoring", tenant=False))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if org_id is not None:
            # Own workers and jobs only (see get_cluster above).
            return jsonable_encoder(presentation.get_org_metrics(org_id))
        return jsonable_encoder(presentation.get_system_metrics())

    # ------------------------------------------------------------
    # Nodes
    # ------------------------------------------------------------

    @app.get(
        "/nodes",
        response_model=List[NodeOut],
        tags=["Nodes"],
        summary="List all registered nodes",
        responses={401: {"model": ErrorOut}},
    )
    def list_nodes(auth=Depends(require_scope("View monitoring"))):
        # Org-scoped keys (a user with organization_id set) only ever
        # see their own company's nodes -- previously this endpoint
        # returned every node in the cluster to any key with "View
        # monitoring", regardless of which company it belonged to.
        # A key with no organization_id (system/internal) still sees
        # everything, matching the same convention submit_job already
        # uses for attribution.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        return jsonable_encoder(presentation.get_nodes(org_id=org_id))

    @app.get(
        "/nodes/{node_id}",
        response_model=NodeOut,
        tags=["Nodes"],
        summary="Get a single node by id",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_node(node_id: str, auth=Depends(require_scope("View monitoring"))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        for node in presentation.get_nodes(org_id=org_id):
            if node["node_id"] == node_id:
                return jsonable_encoder(node)
        # Deliberately the same 404 whether the node doesn't exist at
        # all or exists but belongs to a different company -- an
        # org-scoped 403/differentiated error would leak that a node
        # with this id exists somewhere in the cluster.
        raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found.")

    @app.get(
        "/nodes/{node_id}/enrollment-history",
        response_model=List[EnrollmentAttemptOut],
        tags=["Nodes"],
        summary="Durable audit trail of Enroll RPC attempts for this node_id",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_node_enrollment_history(node_id: str, auth=Depends(require_scope("View monitoring"))):
        # Same org-scoping + same-404-either-way pattern as get_node()
        # above -- an org-scoped key can only pull enrollment history
        # (source IPs, which enroll_token_id was used) for nodes that
        # are actually theirs, and gets the same 404 for "doesn't
        # exist" vs "belongs to a different company" so this can't be
        # used to probe which node_ids exist elsewhere in the cluster.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if not any(n["node_id"] == node_id for n in presentation.get_nodes(org_id=org_id)):
            raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found.")
        return jsonable_encoder(presentation.get_node_enrollment_history(node_id))

    # ------------------------------------------------------------
    # Jobs
    # ------------------------------------------------------------

    @app.get(
        "/jobs",
        response_model=List[JobOut],
        tags=["Jobs"],
        summary="List all jobs",
        responses={401: {"model": ErrorOut}},
    )
    def list_jobs(
        status: Optional[str] = None,
        limit: Optional[int] = Query(None, ge=1, le=500),
        client_reference: Optional[str] = None,
        auth=Depends(require_scope("View monitoring")),
    ):
        # Same org-scoping as list_nodes above -- this previously
        # returned every job ever submitted by every company to any
        # key with "View monitoring", not just the caller's own jobs.
        #
        # `status`/`limit` were added here as optional query params --
        # presentation.get_jobs() already accepts and correctly
        # applies both (used internally by the dashboard's jobs
        # panel), this route just never exposed them. Both default to
        # None, which get_jobs() already treats as "no filter" --
        # so an unfiltered GET /jobs call is byte-for-byte the same
        # request/response it always was; nothing about the existing,
        # working default path changes.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if client_reference is None:
            return jsonable_encoder(presentation.get_jobs(org_id=org_id, status=status, limit=limit))
        # Look up your own jobs by the label you gave them (still scoped to the
        # caller's organization, like every other read here).
        matches = [
            j for j in presentation.get_jobs(org_id=org_id, status=status)
            if j.get("client_reference") == client_reference
        ]
        return jsonable_encoder(matches[:limit] if limit is not None else matches)

    @app.get(
        "/jobs/{job_id}",
        response_model=JobOut,
        tags=["Jobs"],
        summary="Get a single job by id",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_job(job_id: str, auth=Depends(require_scope("View monitoring"))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        job = presentation.get_job(job_id, org_id)      # one direct lookup (memory, else the database), not a scan
        if job is not None:
            return jsonable_encoder(job)
        # Same reasoning as get_node: identical 404 for "doesn't
        # exist" and "belongs to a different company" so the error
        # can't be used to probe for other companies' job ids.
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")

    @app.post(
        "/jobs",
        response_model=JobSubmitResponse,
        tags=["Jobs"],
        summary="Submit a new job",
        responses={401: {"model": ErrorOut}, 400: {"model": ErrorOut}, 409: {"model": WorkersRequiredOut}},
    )
    def submit_job(
        payload: JobSubmitRequest,
        response: Response,
        auth=Depends(require_scope("Submit workflows")),
        idempotency_key: str = Header(default=None, alias="Idempotency-Key"),
    ):
        owner = auth["owner"]
        # A job is attributed to a company via its submitter's
        # organization_id -- not the API key itself, since scopes/keys
        # aren't org-scoped objects in this codebase, users are (see
        # gcon.management.users.User.organization_id). No owner (e.g.
        # a system/internal key with no user attached) or a user with
        # no organization both legitimately resolve to org_id=None.
        org_id = getattr(owner, "organization_id", None) if owner else None

        # The submitter's label. The deprecated `job_id` field is only ever
        # read as a label -- it never becomes the canonical id.
        client_reference = _clean_client_reference(
            payload.client_reference if payload.client_reference is not None else payload.job_id
        )

        # `artifacts` takes paths on the COORDINATOR's disk. A customer must never
        # be able to name one (it would read and hash any file the coordinator
        # can see, and list the result), so the field is refused here. To use
        # data in a job, reference an artifact your own jobs produced, in
        # `dataset_artifacts`.
        if payload.artifacts:
            raise HTTPException(
                status_code=400,
                detail="Registering artifacts by file path is not supported through the API.",
            )

        # Optional: refuse a callback_url until the organization has a signing secret, so no callback it
        # receives is one it could not have verified. Off unless GCON_REQUIRE_CALLBACK_SECRET is set.
        if (payload.callback_url and org_id
                and os.environ.get("GCON_REQUIRE_CALLBACK_SECRET", "").strip().lower() in ("1", "true", "yes")
                and not callback_secrets.status(presentation.coordinator.control_plane, org_id)["configured"]):
            raise HTTPException(
                status_code=400,
                detail="Create a callback signing secret first (POST /callback-secret) so you can verify "
                       "the callbacks GCON sends to this callback_url.",
            )

        # A job is a command run inside the customer's own code: an uploaded bundle, or a GitHub repository. A
        # command with neither is refused here; a bundle hash that is not one of THIS organization's stored bundles
        # is refused the same way (never "exists, but it is someone else's").
        if payload.code_bundle and payload.github:
            raise HTTPException(status_code=400, detail="Send either code_bundle or github, not both.")
        if not payload.code_bundle and not payload.github:
            raise HTTPException(
                status_code=400,
                detail="A job needs code: upload it with POST /code-bundles and send the returned hash as code_bundle, "
                       "or name a GitHub repository with github (owner/repo@ref).",
            )
        if payload.include_repo_in_receipt and not payload.github:
            raise HTTPException(status_code=400, detail="include_repo_in_receipt only applies to a job that uses github.")
        if payload.github:
            try:
                github_source.parse(payload.github)
            except github_source.SourceError as e:
                raise HTTPException(status_code=e.status, detail=e.message)
        elif not presentation.coordinator.code_store.exists(org_id, payload.code_bundle):
            raise HTTPException(
                status_code=400,
                detail="code_bundle is not one of your uploaded bundles. Upload it with POST /code-bundles first.",
            )

        submitted_source = [None]

        def _do_submit(job_id):
            bundle, source = payload.code_bundle, None
            if payload.github:
                # Only a job that will really be created gets here (a replayed Idempotency-Key never does), so the
                # fetch happens once. The token is read here and handed to the fetch process; it goes nowhere else.
                try:
                    fetched = github_source.fetch_bundle(
                        presentation.coordinator.code_store, org_id, payload.github,
                        _github_credential(org_id, payload.github),
                    )
                except github_source.SourceError as e:
                    raise HTTPException(status_code=e.status, detail=e.message)
                bundle = fetched["code_bundle"]
                source = {"type": "github", "repo": fetched["repo"], "ref": fetched["ref"], "commit": fetched["commit"]}
                if payload.include_repo_in_receipt:
                    source["repo_in_receipt"] = True
                if fetched["skipped"]:
                    source["skipped"] = fetched["skipped"]
                submitted_source[0] = source
            # The same command as one of this organization's pending, running or completed jobs is not run twice
            # unless the caller says so. (A replayed Idempotency-Key never gets here: it returns the first job.)
            if org_id and not payload.confirm_rerun and presentation.coordinator.control_plane is not None:
                same = presentation.coordinator.control_plane.jobs.find_same_command(
                    org_id, payload.command, code_bundle=bundle,
                )
                if same is not None:
                    raise DuplicateJobError(same["job_id"], same["status"])
            try:
                presentation.submit_job(
                    job_id,
                    payload.command,
                    payload.artifacts,
                    created_by=owner.user_id if owner else None,
                    org_id=org_id,
                    kind=payload.kind,
                    requires=payload.requires,
                    stages=payload.stages,
                    dataset_artifacts=payload.dataset_artifacts,
                    callback_url=payload.callback_url,
                    verify=payload.verify,
                    client_reference=client_reference,
                    code_bundle=bundle,
                    source=source,
                    # Everything arriving through this route is a public job:
                    # only ever dispatched to a sandboxed worker, whatever
                    # GCON_SANDBOX_POLICY says.
                    sandbox_required=True,
                )
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            except PolicyRejectionError as e:
                # Same handling as ValueError above -- a policy-rejected
                # submission is a client-facing 400 (the request itself
                # was fine, but policy says no), not a 500.
                raise HTTPException(status_code=400, detail=str(e))
            except ConcurrentJobLimitError as e:
                # The organization is at its plan's concurrent-job limit: 429,
                # not a 500 -- the request is fine, retry once a job finishes.
                raise HTTPException(status_code=429, detail=str(e))
            except NotLeaderError as e:
                # 503 (not 400/404): the request itself is fine, this
                # coordinator process just isn't the one that should
                # handle it right now -- a client/load-balancer should
                # retry, ideally against the leader. See
                # gcon.cluster.leader_election / GCONCoordinator.submit_job.
                raise HTTPException(status_code=503, detail=str(e))

        if not idempotency_key:
            job_id = _new_job_id()
            _do_submit(job_id)
            return {"job_id": job_id, "submitted": True, "client_reference": client_reference,
                    "source": submitted_source[0]}

        # Durable idempotency, scoped per-org (see IdempotencyKeyRepository).
        # Job ids are now minted here, so two concurrent requests with the same
        # key would otherwise each create a job: the lookup, the submission and
        # the record therefore happen under one per-(org, key) lock.
        if len(idempotency_key) > _IDEMPOTENCY_KEY_MAX or not idempotency_key.isprintable():
            raise HTTPException(
                status_code=400,
                detail=f"Idempotency-Key must be at most {_IDEMPOTENCY_KEY_MAX} printable characters.",
            )
        request_hash = _request_fingerprint(payload)
        with _idempotency_lock(org_id, idempotency_key):
            record = presentation.get_idempotency_record(org_id, idempotency_key)
            if record is not None:
                stored_hash = record.get("request_hash")
                if stored_hash and stored_hash != request_hash:
                    raise HTTPException(
                        status_code=422,
                        detail="This Idempotency-Key was already used for a different request.",
                    )
                response.headers["Idempotent-Replayed"] = "true"
                original_id = record["job_id"]
                original = presentation.coordinator.jobs.get(original_id)
                if original is None and presentation.coordinator.control_plane is not None:
                    original = presentation.coordinator.control_plane.jobs.get(original_id)
                return {
                    "job_id": original_id,
                    "submitted": True,
                    "client_reference": (original or {}).get("client_reference"),
                    "source": (original or {}).get("source"),
                }
            job_id = _new_job_id()
            _do_submit(job_id)
            presentation.record_idempotency_key(org_id, idempotency_key, job_id, request_hash)
        return {"job_id": job_id, "submitted": True, "client_reference": client_reference,
                "source": submitted_source[0]}

    class CodeBundleOut(BaseModel):
        code_bundle: str = Field(description="sha256 of the uploaded zip. Send it as code_bundle when you submit a job.")
        size: int
        files: int

    @app.post(
        "/code-bundles",
        response_model=CodeBundleOut,
        tags=["Jobs"],
        summary="Upload the code a job will run",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 413: {"model": ErrorOut}},
    )
    async def upload_code_bundle(request: Request, auth=Depends(require_scope("Submit workflows"))):
        """The request body is one zip file. Send it with Content-Type application/octet-stream: the website's gateway only
        passes a raw body of that type (this route itself does not look at the type). Stored for your organization only,
        under the sha256 of its bytes; uploading the same bytes again returns the same hash."""
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        limit = code_bundle_mod.max_bundle_bytes()
        declared = request.headers.get("content-length")
        if declared and declared.isdigit() and int(declared) > limit:
            raise HTTPException(status_code=413, detail=f"The bundle is larger than the limit of {limit} bytes.")
        body = bytearray()
        async for block in request.stream():
            body.extend(block)
            if len(body) > limit:
                raise HTTPException(status_code=413, detail=f"The bundle is larger than the limit of {limit} bytes.")
        try:
            stored = presentation.coordinator.code_store.put(org_id, bytes(body))
        except code_bundle_mod.BundleError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"code_bundle": stored["hash"], "size": stored["size"], "files": stored["files"]}

    class JobOutputFileOut(BaseModel):
        path: str
        sha256: str
        size: int

    def _job_output_files(job_id, org_id):
        """(files, node that produced them) for a job of the caller's organization, from its signed receipt.
        404 for a job that is not theirs, has no receipt yet, or wrote no output files."""
        job = presentation.get_job(job_id, org_id)
        receipt_id = (job or {}).get("receipt_id")
        detail = presentation.get_receipt_detail(receipt_id, org_id=org_id) if receipt_id else None
        proof = (detail or {}).get("proof") or {}
        files = proof.get("output_files") or []
        if job is None or not files:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' has no output files.")
        return files, detail.get("agent_id")

    @app.get(
        "/jobs/{job_id}/outputs",
        response_model=List[JobOutputFileOut],
        tags=["Jobs"],
        summary="List the output files a job wrote",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def list_job_outputs(job_id: str, auth=Depends(require_scope("View monitoring"))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        files, _node = _job_output_files(job_id, org_id)
        return files

    @app.get(
        "/jobs/{job_id}/outputs/{file_path:path}",
        tags=["Jobs"],
        summary="Download one output file",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def download_job_output(job_id: str, file_path: str, auth=Depends(require_scope("View monitoring"))):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        files, node_id = _job_output_files(job_id, org_id)
        entry = next((f for f in files if f.get("path") == file_path), None)
        stored = presentation.coordinator.output_store.blob_path(job_id, node_id, entry["sha256"]) if entry else None
        if stored is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' has no output file '{file_path}'.")
        return FileResponse(
            stored, media_type="application/octet-stream", filename=file_path.rsplit("/", 1)[-1],
            headers={"X-Content-Type-Options": "nosniff"},
        )

    class CallbackSecretStatusOut(BaseModel):
        configured: bool
        created_at: Optional[str] = None

    class CallbackSecretCreatedOut(BaseModel):
        secret: str = Field(description="Shown only now. Store it; it cannot be read again, only replaced.")
        created_at: str

    def _callback_secret_org(auth):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if not org_id:
            raise HTTPException(status_code=400, detail="A callback signing secret belongs to an organization account.")
        if presentation.coordinator.control_plane is None:
            raise HTTPException(status_code=503, detail="Callback signing secrets are not available on this deployment.")
        return owner, org_id

    @app.get(
        "/callback-secret",
        response_model=CallbackSecretStatusOut,
        tags=["Jobs"],
        summary="Whether your organization has a callback signing secret",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def get_callback_secret_status(auth=Depends(require_scope("Submit workflows"))):
        _, org_id = _callback_secret_org(auth)
        return callback_secrets.status(presentation.coordinator.control_plane, org_id)

    @app.post(
        "/callback-secret",
        response_model=CallbackSecretCreatedOut,
        tags=["Jobs"],
        summary="Create or rotate your organization's callback signing secret",
        description=(
            "The secret that signs every callback_url delivery to your organization. It is returned here once and "
            "can never be read again, only replaced. Creating a new one replaces the old: callbacks queued from "
            "then on are signed with the new one; any already queued keep the one they were queued with."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def create_callback_secret(auth=Depends(require_scope("Submit workflows"))):
        owner, org_id = _callback_secret_org(auth)
        return callback_secrets.rotate(
            presentation.coordinator.control_plane, org_id, updated_by=getattr(owner, "user_id", None),
        )

    class GithubTokenIn(BaseModel):
        token: str = Field(description="A GitHub token that can read the repositories your jobs will name. Sent once; it can never be read back.")

    class GithubTokenStatusOut(BaseModel):
        configured: bool
        updated_at: Optional[str] = None

    def _github_token_org(auth):
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if not org_id:
            raise HTTPException(status_code=400, detail="A GitHub token belongs to an organization account.")
        if presentation.coordinator.control_plane is None:
            raise HTTPException(status_code=503, detail="GitHub tokens are not available on this deployment.")
        return owner, org_id

    @app.get(
        "/github-token",
        response_model=GithubTokenStatusOut,
        tags=["Jobs"],
        summary="Whether your organization has a GitHub token saved",
        description="Only whether one is saved and when. The token itself is never returned by any route.",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def get_github_token_status(auth=Depends(require_scope("Submit workflows"))):
        _, org_id = _github_token_org(auth)
        return github_tokens.status(presentation.coordinator.control_plane, org_id)

    @app.put(
        "/github-token",
        response_model=GithubTokenStatusOut,
        tags=["Jobs"],
        summary="Save (or replace) your organization's GitHub token",
        description=(
            "Used only by GCON's coordinator to fetch the repositories your jobs name with `github`. Stored encrypted; "
            "it is never returned, logged, put in a receipt, sent in a webhook or sent to a worker. Replaces any token "
            "already saved."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def put_github_token(payload: GithubTokenIn, auth=Depends(require_scope("Submit workflows"))):
        owner, org_id = _github_token_org(auth)
        try:
            return github_tokens.put(
                presentation.coordinator.control_plane, org_id, payload.token, updated_by=getattr(owner, "user_id", None),
            )
        except github_tokens.InvalidToken as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.delete(
        "/github-token",
        response_model=GithubTokenStatusOut,
        tags=["Jobs"],
        summary="Delete your organization's GitHub token",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def delete_github_token(auth=Depends(require_scope("Submit workflows"))):
        _, org_id = _github_token_org(auth)
        return github_tokens.delete(presentation.coordinator.control_plane, org_id)

    def _github_credential(org_id, source):
        """The token the fetch of `source` uses: a short-lived token for that one repository when the organization has
        connected the GitHub App and it covers the repository, otherwise the saved personal token (or none)."""
        owner, repo, _ref = github_source.parse(source)
        try:
            token = github_app.installation_token(presentation.coordinator.control_plane, org_id, owner, repo)
        except github_app.GitHubAppError as e:
            raise github_source.SourceError(e.code, e.message, e.status)
        return token or github_tokens.get(presentation.coordinator.control_plane, org_id)

    class GithubAppStatusOut(BaseModel):
        available: bool = Field(description="Whether this deployment has the GitHub App set up.")
        connected: bool
        account: Optional[str] = Field(default=None, description="The GitHub user or organization the App is installed on.")
        repository_selection: Optional[str] = Field(default=None, description="'selected' or 'all'.")
        connected_at: Optional[str] = None

    class GithubAppStartOut(BaseModel):
        install_url: str = Field(description="Send the browser here to install the App on GitHub.")

    class GithubAppCompleteIn(BaseModel):
        code: str = Field(description="The `code` GitHub put on the callback URL.")
        installation_id: int = Field(description="The `installation_id` GitHub put on the callback URL.")
        state: Optional[str] = Field(default=None, description="The `state` on the callback URL, if GitHub sent one.")

    def _github_app_call(fn, *args):
        try:
            out = fn(*args)
            log.info("GitHub App: %s succeeded", fn.__name__)
            return out
        except github_app.GitHubAppError as e:
            log.warning("GitHub App: %s was refused (%s)", fn.__name__, e.code)
            raise HTTPException(status_code=e.status, detail=e.message)

    @app.get(
        "/github-app",
        response_model=GithubAppStatusOut,
        tags=["Jobs"],
        summary="Whether your organization has connected the GCON GitHub App",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def get_github_app(auth=Depends(require_scope("Submit workflows"))):
        _, org_id = _github_token_org(auth)
        return github_app.status(presentation.coordinator.control_plane, org_id)

    @app.post(
        "/github-app/start",
        response_model=GithubAppStartOut,
        tags=["Jobs"],
        summary="Begin connecting the GCON GitHub App",
        description="Returns the GitHub address to send the browser to. Finish with POST /github-app/complete.",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 503: {"model": ErrorOut}},
    )
    def start_github_app(auth=Depends(require_scope("Submit workflows"))):
        owner, org_id = _github_token_org(auth)
        return _github_app_call(github_app.start, presentation.coordinator.control_plane, org_id, owner.user_id)

    @app.post(
        "/github-app/complete",
        response_model=GithubAppStatusOut,
        tags=["Jobs"],
        summary="Finish connecting the GCON GitHub App",
        description=(
            "Send the `code` and `installation_id` GitHub put on the callback address. Accepted only from the person "
            "who started the connection, once, within ten minutes, and only if the GitHub account they signed in with "
            "has that installation."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 403: {"model": ErrorOut}, 409: {"model": ErrorOut}},
    )
    def complete_github_app(payload: GithubAppCompleteIn, auth=Depends(require_scope("Submit workflows"))):
        owner, org_id = _github_token_org(auth)
        return _github_app_call(
            github_app.complete, presentation.coordinator.control_plane, org_id, owner.user_id,
            payload.code, payload.installation_id, payload.state,
        )

    @app.delete(
        "/github-app",
        response_model=GithubAppStatusOut,
        tags=["Jobs"],
        summary="Disconnect the GCON GitHub App",
        description="Stops GCON using the installation. To remove the App from GitHub itself, uninstall it in GitHub's settings.",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def delete_github_app(auth=Depends(require_scope("Submit workflows"))):
        _, org_id = _github_token_org(auth)
        return github_app.disconnect(presentation.coordinator.control_plane, org_id)

    # ------------------------------------------------------------
    # AI-agent access (the hosted MCP server, see gcon.agent_access). These routes are how a signed-in person approves
    # or ends an assistant's access; they need the person's own key, and the agent never holds one.
    # ------------------------------------------------------------

    agent_access = AgentAccess(presentation.coordinator.control_plane, management) if presentation.coordinator.control_plane is not None else None
    app.state.agent_access = agent_access

    class AgentConsentOut(BaseModel):
        client_name: str
        redirect_host: Optional[str] = None
        can: List[str]
        cannot: List[str]

    class AgentConsentIn(BaseModel):
        approve: bool

    class AgentConsentResultOut(BaseModel):
        redirect_url: str = Field(description="Send the browser here: it returns the person to the assistant.")

    class AgentGrantOut(BaseModel):
        grant_id: str
        client_name: str
        created_at: str
        last_used_at: Optional[str] = None
        active: bool

    def _agent_context(auth):
        owner, org_id = _github_token_org(auth)
        if agent_access is None:
            raise HTTPException(status_code=503, detail="AI-agent access is not available on this deployment.")
        return agent_access, owner, org_id

    @app.get(
        "/agent/consent/{request_id}",
        response_model=AgentConsentOut,
        tags=["Agents"],
        summary="What an assistant is asking to do, before you approve it",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_agent_consent(request_id: str, auth=Depends(require_scope("Submit workflows"))):
        access, _, _ = _agent_context(auth)
        try:
            return access.describe_request(request_id)
        except ConsentError as e:
            raise HTTPException(status_code=e.status, detail=e.message)

    @app.post(
        "/agent/consent/{request_id}",
        response_model=AgentConsentResultOut,
        tags=["Agents"],
        summary="Approve or deny an assistant's request",
        description=(
            "Approving creates a connection limited to submitting and watching your organization's jobs. It uses a "
            "dedicated key that the assistant never receives; end it any time with DELETE /agent/grants/{grant_id}."
        ),
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def answer_agent_consent(request_id: str, payload: AgentConsentIn, auth=Depends(require_scope("Submit workflows"))):
        access, owner, org_id = _agent_context(auth)
        try:
            return {"redirect_url": access.complete_consent(request_id, org_id, owner.user_id, payload.approve)}
        except ConsentError as e:
            raise HTTPException(status_code=e.status, detail=e.message)

    @app.get(
        "/agent/grants",
        response_model=List[AgentGrantOut],
        tags=["Agents"],
        summary="The assistants you have connected",
        responses={401: {"model": ErrorOut}},
    )
    def list_agent_grants(auth=Depends(require_scope("Submit workflows"))):
        access, owner, org_id = _agent_context(auth)
        return access.list_grants(org_id, owner.user_id)

    class AgentGrantEndedOut(BaseModel):
        grant_id: str
        active: bool

    @app.delete(
        "/agent/grants/{grant_id}",
        response_model=AgentGrantEndedOut,
        tags=["Agents"],
        summary="Disconnect an assistant",
        description="Ends the connection and its dedicated key at once. Your other API keys are not affected.",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def revoke_agent_grant(grant_id: str, auth=Depends(require_scope("Submit workflows"))):
        access, owner, org_id = _agent_context(auth)
        if not access.revoke_grant(org_id, owner.user_id, grant_id):
            raise HTTPException(status_code=404, detail="Connection not found.")
        return {"grant_id": grant_id, "active": False}

    @app.post(
        "/jobs/clear",
        response_model=ClearJobsOut,
        tags=["Jobs"],
        summary="Permanently clear failed or cancelled jobs",
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}},
    )
    def clear_jobs(payload: ClearJobsIn, auth=Depends(require_scope("Submit workflows"))):
        # Clears only the jobs named in the request, only if they belong to the
        # caller's organization, are failed or cancelled, and have no receipt.
        # Everything else comes back in `skipped` with a reason and is left
        # untouched. Another organization's job id gets the same "not_found"
        # as a job that doesn't exist, so ids can't be probed.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if not org_id:
            raise HTTPException(status_code=400, detail="Clearing jobs needs an organization account.")
        ids = [j.strip() for j in payload.job_ids if isinstance(j, str) and j.strip()]
        if not ids:
            raise HTTPException(status_code=400, detail="Choose at least one job to clear.")
        if len(ids) > MAX_CLEAR_JOBS:
            raise HTTPException(status_code=400, detail=f"You can clear at most {MAX_CLEAR_JOBS} jobs at a time.")
        try:
            result = presentation.coordinator.clear_jobs_for_org(org_id, ids)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {
            "cleared": result["cleared"],
            "skipped": [{**sk, "message": _CLEAR_MESSAGES.get(sk["reason"], "This job could not be cleared.")} for sk in result["skipped"]],
        }

    @app.post(
        "/jobs/{job_id}/cancel",
        response_model=JobCancelResponse,
        tags=["Jobs"],
        summary="Cancel a queued or running job",
        responses={401: {"model": ErrorOut}, 400: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def cancel_job(job_id: str, auth=Depends(require_scope("Submit workflows"))):
        # SECURITY FIX: this route previously called
        # presentation.cancel_job(job_id) with no org check at all --
        # any authenticated key from ANY org could cancel ANY job in
        # the whole system just by knowing/guessing its job_id, a
        # real cross-tenant authorization bypass. Same org-ownership
        # check as get_job() above, and same reasoning: 404 (not 403)
        # for "doesn't exist" and "belongs to a different company" so
        # this can't be used to probe which job_ids exist elsewhere.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if presentation.get_job(job_id, org_id) is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
        try:
            result = presentation.cancel_job(job_id)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return jsonable_encoder(result)

    @app.get(
        "/jobs/{job_id}/attempts",
        response_model=List[JobAttemptOut],
        tags=["Jobs"],
        summary="Durable dispatch-attempt history for a job",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_job_attempts(job_id: str, auth=Depends(require_scope("View monitoring"))):
        # Same org-scoping + same-404-either-way pattern as
        # get_node_enrollment_history -- an org-scoped key can only
        # pull attempt history for jobs that are actually theirs, and
        # gets the same 404 for "doesn't exist" vs "belongs to a
        # different company" so this can't be used to probe which job
        # ids exist elsewhere in the cluster.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if presentation.get_job(job_id, org_id) is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
        return jsonable_encoder(presentation.get_job_attempts(job_id))

    @app.post(
        "/jobs/{job_id}/retry",
        response_model=JobRetryOut,
        tags=["Jobs"],
        summary="Retry a failed or stuck-pending job",
        responses={401: {"model": ErrorOut}, 400: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def retry_job(job_id: str, auth=Depends(require_scope("Submit workflows"))):
        # Backend (coordinator.retry_job/presentation.retry_job) was
        # already fully built and tested; this route simply never
        # existed. Same org-ownership check as cancel_job above --
        # written correctly from the start this time.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if presentation.get_job(job_id, org_id) is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
        try:
            result = presentation.retry_job(job_id)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return jsonable_encoder(result)

    # ------------------------------------------------------------
    # Workflows
    # ------------------------------------------------------------

    class WorkflowJobIn(BaseModel):
        # A label that is only meaningful inside this request (it is what
        # `depends_on` refers to). GCON mints the real job ids and returns the
        # label -> id mapping; the label is stored as the job's client_reference.
        job_id: str
        command: str
        depends_on: List[str] = Field(default_factory=list)
        code_bundle: Optional[str] = Field(
            default=None,
            description="sha256 of the zip this job's command runs in, uploaded with POST /code-bundles. Required, as "
                        "for POST /jobs; a workflow job cannot use github. Jobs may share one bundle.",
        )

    class WorkflowSubmitRequest(BaseModel):
        # Optional label, stored as the workflow's client_reference. GCON mints
        # the canonical workflow_id.
        workflow_id: Optional[str] = None
        name: str = ""
        jobs: List[WorkflowJobIn]

    class WorkflowSubmitResponse(BaseModel):
        workflow_id: str
        status: str
        submitted: bool
        client_reference: Optional[str] = None
        jobs: Dict[str, str] = Field(
            default_factory=dict,
            description="Your job label -> the canonical GCON job_id.",
        )

    def _create_workflow(payload, owner):
        from gcon.workflow.workflow import Workflow, WorkflowJob
        from gcon.workflow.workflow_engine import max_workflow_jobs

        # Before any of it is built: the most jobs one workflow may have.
        if len(payload.jobs) > max_workflow_jobs():
            raise HTTPException(
                status_code=400,
                detail=f"A workflow can have at most {max_workflow_jobs()} jobs ({len(payload.jobs)} were submitted).",
            )
        labels = [job_in.job_id for job_in in payload.jobs]
        if len(set(labels)) != len(labels):
            raise HTTPException(status_code=400, detail="Job labels within a workflow must be unique.")
        # As for POST /jobs, a job is a command run inside the customer's own uploaded code; a hash that is not one
        # of THIS organization's stored bundles is refused the same way (never "exists, but it is someone else's").
        owner_org = getattr(owner, "organization_id", None) if owner else None
        for job_in in payload.jobs:
            if not job_in.code_bundle:
                raise HTTPException(
                    status_code=400,
                    detail=f"Job '{job_in.job_id}' needs code: upload it with POST /code-bundles and send the returned "
                           "hash as code_bundle on each job of the workflow.",
                )
            if not presentation.coordinator.code_store.exists(owner_org, job_in.code_bundle):
                raise HTTPException(
                    status_code=400,
                    detail=f"Job '{job_in.job_id}': code_bundle is not one of your uploaded bundles. "
                           "Upload it with POST /code-bundles first.",
                )
        client_reference = _clean_client_reference(payload.workflow_id)
        # Canonical ids are minted here, exactly as for POST /jobs: a workflow
        # can neither pick nor collide with another tenant's job or workflow id.
        canonical = {label: _new_job_id() for label in labels}
        workflow = Workflow(
            workflow_id=_new_workflow_id(),
            name=payload.name or (client_reference or ""),
            # Persisted with the workflow definition, so the platform-set
            # sandbox requirement survives into every job the engine submits.
            metadata={"client_reference": client_reference, "sandbox_required": True},
            created_by=owner.user_id if owner else None,
            # Same attribution rule as a directly submitted job: the
            # submitter's organization (None for a system key).
            org_id=getattr(owner, "organization_id", None) if owner else None,
        )
        try:
            for job_in in payload.jobs:
                workflow.add_job(WorkflowJob(
                    job_id=canonical[job_in.job_id], command=job_in.command,
                    metadata={"client_reference": _clean_client_reference(job_in.job_id),
                              "code_bundle": job_in.code_bundle},
                ))
            for job_in in payload.jobs:
                for parent_label in job_in.depends_on:
                    if parent_label not in canonical:
                        raise ValueError(
                            f"Job '{job_in.job_id}' depends on '{parent_label}', "
                            "which is not a job in this workflow."
                        )
                    workflow.add_dependency(canonical[parent_label], canonical[job_in.job_id])

            # After the workflow is known to be valid (a bad request is told so first); before anything is created.
            _check_workers_for_workflow(getattr(owner, "organization_id", None) if owner else None)
            state = presentation.submit_workflow(workflow)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except NotLeaderError as e:
            # Same as submit_job: the request is fine, this coordinator is
            # just not the leader right now -- retry against the leader.
            raise HTTPException(status_code=503, detail=str(e))

        return {
            "workflow_id": workflow.workflow_id, "status": state.status, "submitted": True,
            "client_reference": client_reference, "jobs": canonical,
        }

    @app.post(
        "/workflows",
        response_model=WorkflowSubmitResponse,
        tags=["Workflows"],
        summary="Submit a new workflow (DAG of jobs)",
        responses={401: {"model": ErrorOut}, 400: {"model": ErrorOut}, 409: {"model": WorkersRequiredOut}, 422: {"model": ErrorOut}},
    )
    def submit_workflow(
        payload: WorkflowSubmitRequest,
        response: Response,
        auth=Depends(require_scope("Submit workflows")),
        idempotency_key: str = Header(default=None, alias="Idempotency-Key"),
    ):
        owner = auth["owner"]
        if not idempotency_key:
            return _create_workflow(payload, owner)

        # Same rules as POST /jobs: durable, per organization, one lock per (org, key) around
        # look up -> create -> record. Kept in its own table, so a key used for a job and the same
        # text used for a workflow are two different keys.
        if len(idempotency_key) > _IDEMPOTENCY_KEY_MAX or not idempotency_key.isprintable():
            raise HTTPException(
                status_code=400,
                detail=f"Idempotency-Key must be at most {_IDEMPOTENCY_KEY_MAX} printable characters.",
            )
        org_id = getattr(owner, "organization_id", None) if owner else None
        request_hash = _workflow_fingerprint(payload)
        with _idempotency_lock(org_id, f"workflow:{idempotency_key}"):
            record = presentation.get_workflow_idempotency_record(org_id, idempotency_key)
            if record is not None:
                stored_hash = record.get("request_hash")
                if stored_hash and stored_hash != request_hash:
                    raise HTTPException(
                        status_code=422,
                        detail="This Idempotency-Key was already used for a different request.",
                    )
                replayed = _replay_workflow(record["workflow_id"])
                if replayed is not None:
                    response.headers["Idempotent-Replayed"] = "true"
                    return replayed
                # The workflow it created is gone (for example after the database was reset): the key
                # no longer refers to anything, so the request is made afresh.
            result = _create_workflow(payload, owner)
            presentation.record_workflow_idempotency_key(org_id, idempotency_key, result["workflow_id"], request_hash)
        return result

    def _replay_workflow(workflow_id):
        """The response the original request got, rebuilt from the workflow itself: its current status, and the
        label -> job id mapping (a job's label is stored as its client_reference)."""
        engine = presentation.coordinator.workflow_engine
        workflow = engine.workflows.get(workflow_id)
        state = engine.states.get(workflow_id)
        if workflow is None or state is None:
            return None
        return {
            "workflow_id": workflow_id, "status": state.status, "submitted": True,
            "client_reference": (workflow.metadata or {}).get("client_reference"),
            "jobs": {(j.metadata or {}).get("client_reference"): j.job_id for j in workflow.jobs.values()},
        }

    @app.get(
        "/workflows",
        response_model=List[WorkflowOut],
        tags=["Workflows"],
        summary="List all workflows",
        responses={401: {"model": ErrorOut}},
    )
    def list_workflows(auth=Depends(require_scope("View monitoring"))):
        # Org-scoped keys only ever see their own company's workflows.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        return jsonable_encoder(presentation.get_workflows(org_id=org_id))

    # ------------------------------------------------------------
    # Receipts & Artifacts
    # ------------------------------------------------------------

    @app.get(
        "/receipts",
        response_model=List[ReceiptOut],
        tags=["Receipts"],
        summary="List all job receipts",
        responses={401: {"model": ErrorOut}},
    )
    def list_receipts(
        verified: Optional[bool] = None,
        limit: Optional[int] = Query(None, ge=1, le=500),
        auth=Depends(require_scope("View monitoring")),
    ):
        # Same org-scoping as list_nodes/list_jobs above -- this
        # previously returned every receipt ever issued to any company
        # to any key with "View monitoring", not just the caller's
        # own receipts. Receipts are the customer-facing proof
        # artifact, so this was the sharpest version of the
        # cross-tenant leak: any org's API key could read every other
        # org's execution receipts.
        #
        # `verified`/`limit`: presentation.get_receipts() itself takes
        # no filter args (only org_id) -- unlike get_jobs(), it was
        # never extended, so it's left completely untouched here and
        # still backs the plain, unfiltered call exactly as before.
        # When a filter IS given, this instead calls the already-
        # built, already-used-by-the-dashboard get_receipts_page()
        # (real DB-backed filtering, see its own docstring) and
        # returns just its `items` -- offset/total pagination isn't
        # exposed here, this is deliberately just "give me my most
        # recent N verified/unverified receipts", not a new paging
        # API surface.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        if verified is None and limit is None:
            return jsonable_encoder(presentation.get_receipts(org_id=org_id))
        items, _total = presentation.get_receipts_page(
            verified=verified, org_id=org_id, limit=limit or 50, offset=0,
        )
        for item in items:
            # The same id GET /receipts/{id} and a job's receipt_id use (the database row's own id is a different one).
            item["receipt_id"] = item.pop("payload_receipt_id", None) or item["receipt_id"]
        return jsonable_encoder(items)

    @app.get(
        "/receipts/{receipt_id}",
        response_model=ReceiptDetailOut,
        tags=["Receipts"],
        summary="Get full evidence detail for a single receipt",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_receipt(receipt_id: str, auth=Depends(require_scope("View monitoring"))):
        # Same org-check pattern as get_job: confirm this receipt_id
        # is actually in the caller's own org-scoped list BEFORE
        # fetching detail, and use the same 404 for "doesn't exist"
        # and "belongs to a different org" -- get_receipt_detail()
        # itself takes no org_id and does no scoping (it's the
        # internal staff dashboard's method, staff sees everything),
        # so this route enforces isolation itself rather than relying
        # on that method to.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        detail = presentation.get_receipt_detail(receipt_id, org_id=org_id)
        # Ownership is the job's: the receipt must belong to a job of the caller's organization.
        if detail is None or (org_id is not None and presentation.get_job(detail.get("job_id"), org_id) is None):
            raise HTTPException(status_code=404, detail=f"Receipt '{receipt_id}' not found.")
        return jsonable_encoder(detail)

    @app.get(
        "/artifacts",
        response_model=List[ArtifactOut],
        tags=["Artifacts"],
        summary="List all registered artifacts",
        responses={401: {"model": ErrorOut}},
    )
    def list_artifacts(auth=Depends(require_scope("View monitoring"))):
        # Only the caller's own organization's artifacts.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        return jsonable_encoder(presentation.get_artifacts(org_id=org_id, scoped=True))

    # ------------------------------------------------------------
    # Telemetry
    # ------------------------------------------------------------

    @app.get(
        "/telemetry/events",
        response_model=List[TelemetryEventOut],
        tags=["Telemetry"],
        summary="List job-lifecycle telemetry events",
        responses={401: {"model": ErrorOut}},
    )
    def list_telemetry_events(
        job_id: Optional[str] = None,
        node_id: Optional[str] = None,
        since: Optional[str] = None,
        limit: int = Query(200, ge=1, le=500),
        auth=Depends(require_scope("View monitoring")),
    ):
        # Same org-scoping as list_receipts/list_jobs above - a
        # telemetry_events row has no org_id column of its own, so
        # TelemetryRepository.query() joins through jobs.org_id itself
        # (see its docstring); this was simply never wired to a route
        # at all before, so presentation.get_telemetry_events()'s
        # already-correct org_id handling was unreachable from the API.
        owner = auth["owner"]
        org_id = getattr(owner, "organization_id", None) if owner else None
        return jsonable_encoder(presentation.get_telemetry_events(
            job_id=job_id, node_id=node_id, since=since, org_id=org_id, limit=limit,
        ))

    # ------------------------------------------------------------
    # Plan: what the organization's plan allows and how much of it is in use
    # ------------------------------------------------------------

    def _org_of(auth):
        owner = auth["owner"]
        return getattr(owner, "organization_id", None) if owner else None

    @app.get(
        "/account/plan",
        response_model=PlanOut,
        tags=["Account"],
        summary="Your plan, its limits, and your current job usage",
        responses={401: {"model": ErrorOut}},
    )
    def get_account_plan(auth=Depends(require_scope("View monitoring"))):
        return management.get_customer_plan(_org_of(auth))

    # ------------------------------------------------------------
    # Billing (read-only). Invoices are generated and finalized by
    # staff; customers can see the price list, a live preview of
    # their own usage, and their own issued invoices.
    # ------------------------------------------------------------

    @app.get(
        "/billing/pricing",
        response_model=PricingOut,
        tags=["Billing"],
        summary="Current price list",
        responses={401: {"model": ErrorOut}},
    )
    def get_billing_pricing(auth=Depends(require_scope("View monitoring"))):
        return jsonable_encoder(management.get_pricing())

    @app.get(
        "/billing/usage",
        response_model=UsagePreviewOut,
        tags=["Billing"],
        summary="Preview your usage and charges for a period",
        description=(
            "What an invoice for your organization would contain for the period, "
            "computed from your completed jobs and receipts right now. Nothing is "
            "created or charged. Give both `period_start` and `period_end` "
            "(ISO-8601, end exclusive, no timezone means UTC), or neither for the "
            "current UTC calendar month. At most 366 days."
        ),
        responses={400: {"model": ErrorOut}, 401: {"model": ErrorOut}, 503: {"model": ErrorOut}},
    )
    def get_billing_usage(
        period_start: Optional[str] = None,
        period_end: Optional[str] = None,
        auth=Depends(require_scope("View monitoring")),
    ):
        try:
            return jsonable_encoder(
                management.preview_org_usage(_org_of(auth), period_start, period_end)
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except RuntimeError as e:
            raise HTTPException(status_code=503, detail=str(e))

    @app.get(
        "/billing/invoices",
        response_model=List[InvoiceOut],
        tags=["Billing"],
        summary="List your organization's invoices",
        description="Issued invoices only (open, paid, failed, void), newest period first.",
        responses={401: {"model": ErrorOut}},
    )
    def list_billing_invoices(
        limit: int = Query(50, ge=1, le=200),
        auth=Depends(require_scope("View monitoring")),
    ):
        return jsonable_encoder(management.get_customer_invoices(_org_of(auth), limit=limit))

    @app.get(
        "/billing/invoices/{invoice_id}",
        response_model=InvoiceOut,
        tags=["Billing"],
        summary="Get one of your organization's invoices",
        responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}},
    )
    def get_billing_invoice(invoice_id: str, auth=Depends(require_scope("View monitoring"))):
        invoice = management.get_customer_invoice(_org_of(auth), invoice_id)
        if invoice is None:
            # Same 404 for "doesn't exist", "belongs to another company" and
            # "still a draft", so it cannot be used to probe invoice ids.
            raise HTTPException(status_code=404, detail=f"Invoice '{invoice_id}' not found.")
        return jsonable_encoder(invoice)

    # ------------------------------------------------------------
    # Whoami
    # ------------------------------------------------------------

    @app.get(
        "/whoami",
        response_model=WhoamiOut,
        tags=["Auth"],
        summary="Identify the API key making this request",
        responses={401: {"model": ErrorOut}},
    )
    def whoami(auth=Depends(require_scope(tenant=False))):
        key = auth["key"]
        owner = auth["owner"]
        return {
            "key_id": key.key_id,
            "key_name": key.name,
            "scopes": key.scopes,
            "owner_user_id": owner.user_id if owner else None,
            "owner_name": owner.name if owner else None,
        }

    return app