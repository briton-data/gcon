# GCON API Reference

Complete guide to the GCON Public API (`/api/v1`) and the `gcon_sdk` Python client.

This document was rebuilt by reading the live source — `src/gcon/api/api_v1.py`
(the FastAPI app that defines every route) and `sdk/gcon_sdk/client.py` (the
SDK that wraps it) — not from assumptions about what the API "should" have.
If this ever disagrees with what you see running, trust the code and the
interactive docs at `/api/v1/docs` over this file.

---

## Table of Contents

1. [REST API Overview](#rest-api-overview)
2. [Authentication](#authentication)
3. [Endpoints](#endpoints) (including [Account and plans](#account-and-plans) and [Billing](#billing))
4. [Python SDK](#python-sdk)
5. [Verification](#verification)
6. [Error Handling](#error-handling)
7. [Interactive Docs](#interactive-docs)

---

## REST API Overview

**Base URL:**
```
http://localhost:8000/api/v1
```

**Protocol:** HTTP/REST, JSON request and response bodies.

**API Version:** v1 (`FastAPI` app mounted at `/api/v1` by the dashboard's
`web_server.py`, defined in `src/gcon/api/api_v1.py`).

The public API is intentionally separate from the dashboard's own
cookie-session routes (`/management/...`, `/dashboard/...`): every request
here is authenticated with a real API key, never a browser session. Both
the public API and the dashboard read from the same shared
`PresentationLayer`/`Coordinator` instances, so they always report the same
live state — there is no mock or placeholder data.

There is no `/events` or `/stream` endpoint on `/api/v1` in the current
build. Live push updates are served to the dashboard UI itself over a
WebSocket at `/ws` (cookie-authenticated), not through the public API.

---

## Authentication

Every route in `api_v1.py` is protected by an API key, checked by
`require_scope()`. Send the key as **either**:

```bash
curl -H "Authorization: Bearer gcon_YOUR_API_KEY" \
  http://localhost:8000/api/v1/cluster

# or

curl -H "X-API-Key: gcon_YOUR_API_KEY" \
  http://localhost:8000/api/v1/cluster
```

There is no unauthenticated/dev mode — a request with no key returns
`401` with `"Missing API key. Send it as 'Authorization: Bearer <key>' or
'X-API-Key: <key>'."`.

### Getting an API key

1. Log in to the dashboard.
2. Go to **Management → API Keys → Create Key**.
3. Choose scopes. Scopes are free-form strings (`APIKeyManager.create_key`
   accepts any list), but only two values are actually enforced by the
   public API today:
   - `View monitoring` — required by every `GET` endpoint below
   - `Submit workflows` — required by every job/workflow write endpoint
   - A key created without an explicit scope list defaults to both:
     `["Submit workflows", "View monitoring"]`.
4. Copy the secret — it's shown only once.

An invalid, unknown, expired, or revoked key returns `401` with a
deliberately generic `"Invalid or expired API key."` (so a failed request
can't be used to enumerate valid keys). A key missing the required scope
returns `401` with `"This API key does not have the '<scope>' scope."`.

---

## Endpoints

Every route below is defined in `src/gcon/api/api_v1.py`. "Scope" is the
value passed to `require_scope(...)` for that route.

### Cluster

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/cluster` | `View monitoring` | Current cluster state |
| `GET` | `/health` | `View monitoring` | Overall cluster health |
| `GET` | `/metrics` | `View monitoring` | Aggregate node/job metrics |

#### `GET /cluster`

```json
{
  "total_nodes": 4,
  "idle_nodes": 2,
  "registered_node_count": 4,
  "running_jobs": 1,
  "completed_jobs": 126,
  "failed_jobs": 3
}
```
The response model (`ClusterStateOut`) allows extra fields, and the
coordinator's raw payload also includes `registered_nodes` (the full
per-node list) alongside the counts above.

#### `GET /health`

```json
{
  "state": "healthy",
  "score": 98,
  "reason": "All checks passing",
  "reasons": [],
  "computed_at": "2026-08-10T09:00:00+00:00",
  "checks": { "coordinator": {"healthy": true}, "storage": {"healthy": true} },
  "services": {
    "coordinator": "online",
    "cluster": "healthy",
    "event_system": "running",
    "storage": "connected"
  },
  "last_issue": null,
  "metrics": {
    "total_nodes": 4,
    "running_jobs": 1,
    "completed_jobs": 126,
    "failed_jobs": 3
  }
}
```

#### `GET /metrics`

```json
{
  "avg_cpu": 12.4,
  "avg_memory": 34.1,
  "running_jobs": 1,
  "completed_jobs": 126,
  "failed_jobs": 3,
  "event_count": 512,
  "uptime_seconds": 7340
}
```

---

### Nodes

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/nodes` | `View monitoring` | List all registered nodes |
| `GET` | `/nodes/{node_id}` | `View monitoring` | Get one node |

```json
{
  "node_id": "worker-01",
  "status": "idle",
  "cpu": 5.2,
  "memory": 12.4,
  "running_jobs": 0,
  "last_seen": "2026-08-10T09:00:00+00:00",
  "draining": false
}
```
`cpu`/`memory` come back as the string `"N/A"` instead of a number until
the node has reported a reading. `GET /nodes/{node_id}` returns `404` if
the node isn't currently registered.

---

### Jobs

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/jobs` | `View monitoring` | List all jobs |
| `GET` | `/jobs/{job_id}` | `View monitoring` | Get one job |
| `POST` | `/code-bundles` | `Submit workflows` | Upload the code a job runs in |
| `GET` `PUT` `DELETE` | `/github-token` | `Submit workflows` | Check, save or delete your organization's GitHub token (write-only) |
| `POST` | `/jobs` | `Submit workflows` | Submit a new job |
| `POST` | `/jobs/{job_id}/cancel` | `Submit workflows` | Cancel a running job |
| `POST` | `/workflows` | `Submit workflows` | Submit a workflow (a DAG of jobs). Every job needs `code_bundle`, as for `POST /jobs` (a hash from `POST /code-bundles`; `github` is not available in a workflow). Supports `Idempotency-Key` |
| `GET` | `/workflows` | `View monitoring` | List workflows |
| `GET` | `/jobs/{job_id}/outputs` | `View monitoring` | List the files a job wrote |
| `GET` | `/jobs/{job_id}/outputs/{path}` | `View monitoring` | Download one of them |

There is **no** `DELETE /jobs/{job_id}` — cancellation is a `POST` to a
`/cancel` sub-path, not a `DELETE` on the job resource.

#### `POST /code-bundles`

A job is a command run **inside your code**, so the code is uploaded first. The request body is one zip file
(`Content-Type: application/octet-stream`: the website gateway only passes a raw body of that type); the response gives its sha256, which you send as `code_bundle` when you submit.

```bash
(cd my-project && zip -r ../code.zip . -x '.git/*')
curl -X POST "$GCON_URL/api/v1/code-bundles" -H "Authorization: Bearer $GCON_API_KEY" \
     -H "Content-Type: application/octet-stream" --data-binary @code.zip
# {"code_bundle": "9f2c…", "size": 1842, "files": 12}
```

- The bundle is stored for your organization only, under the hash of its bytes. Uploading the same bytes again
  returns the same hash. A hash that is not one of your own bundles is refused at submission.
- A worker pulls it from GCON itself (never from anywhere else) and checks the hash before it unpacks anything. It is
  unpacked into `/work`, which is the job's working directory. The container still has no network.
- Refused with `400`: not a zip, an entry with an absolute path, `..`, a backslash or a drive letter, a symbolic
  link or anything that is not a plain file, an encrypted entry, a repeated name, an empty zip, too many files, or
  too much once unpacked. `413`: larger than the size limit.
- Limits (placeholders; set on the coordinator and on workers by environment variable): `GCON_CODE_BUNDLE_MAX_BYTES`
  (50 MB), `GCON_CODE_BUNDLE_MAX_UNPACKED_BYTES` (200 MB), `GCON_CODE_BUNDLE_MAX_FILES` (10 000).
- **Offline packages.** A bundle may carry wheels for the worker to install before your command runs:
  `.gcon/requirements.txt` plus `.gcon/wheels/*.whl`. The worker runs
  `pip install --no-index --find-links /work/.gcon/wheels -r /work/.gcon/requirements.txt`. The wheels must be built for the worker's
  Python and platform (`python:3.12-slim`, `manylinux2014_x86_64` unless the operator changed
  `GCON_JOB_DOCKER_IMAGE`), not for your own machine. `gcon run --wheels` does this for you.

#### `POST /jobs`

**Request (minimal):**
```json
{
  "client_reference": "my-job-001",
  "command": "python train.py --epochs 10",
  "code_bundle": "9f2c…"
}
```
**Code is required, from one of two places:** `code_bundle` (a bundle you uploaded) or `github` (`owner/repo@ref`,
see [GitHub source](#run-code-from-github)). A command with neither is refused with `400`, so is a request with both,
and so is a hash that is not one of your uploaded bundles. The command runs in `/work`, inside your code.
**You do not choose the job's id.** GCON generates the canonical `job_id`
(`job_<32 hex>`) and returns it; use the *returned* id for every later call.
`client_reference` is your own label for the job (up to 128 printable
characters): it is stored, returned on the job, and searchable
(`GET /jobs?client_reference=...`), but it is not unique and nothing is looked
up or authorised by it. The old `job_id` request field is deprecated: if
sent (and `client_reference` is not), it is stored as the `client_reference`.

**How and where a job runs is not yours to choose either.** Every job from
this API runs only on a worker that executes it inside a container
(`docs/WORKER_SANDBOX.md`). A request that names `sandbox`, `trusted`,
`privileged`, `image`, `execution_backend`, `node_id`, `org_id` or similar
fields is rejected with `422`.
`artifacts` is optional — a plain list of file paths to register, not a
separate upload step.

**Request (full — every field `JobSubmitRequest` actually accepts):**
```json
{
  "client_reference": "my-job-001",
  "command": "python train.py --epochs 10",
  "code_bundle": "9f2c…",
  "artifacts": ["model.pkl"],
  "kind": "resourced",
  "requires": {"gpu": true, "min_vram_gb": 12, "min_cpu_cores": 4},
  "stages": {"expected": 15},
  "dataset_artifacts": ["artifact-id-already-registered"],
  "callback_url": "https://example.com/gcon-webhook"
}
```
- `github`: `"owner/repo@ref"` instead of `code_bundle` (not both). The response and `GET /jobs/{id}` then carry
  `source: {"type": "github", "repo", "ref", "commit"}`, the full commit SHA the ref resolved to.
- `include_repo_in_receipt`: with `github` only (`400` otherwise), default `false`. The signed receipt always records the exact commit (`proof.source_commit`, a full 40-character SHA that GCON got from git, never the ref you typed); `true` also records the repository's name (`proof.source_repo`). Receipts are shared with third parties, so the name stays out unless you ask. `code_bundle_hash` remains the binding to the bytes that ran.
- `code_bundle`: the sha256 `POST /code-bundles` returned (required unless `github` is sent, see above). The same command over different code
  is a different job: the duplicate check (`409 duplicate_job`) and `Idempotency-Key` both take the bundle into
  account.
- `kind`: `"command"` (default, unstructured), `"resourced"` (adds
  `requires`, matched against node capabilities at scheduling time), or
  `"staged"` (adds `stages`, a per-checkpoint progress contract the
  job's own code reports via `GCON_STAGE_REPORT_PATH`).
- `requires` / `stages`: only meaningful for their matching `kind`.
- `dataset_artifacts`: IDs of artifacts *already registered* with this
  coordinator (not filepaths) — folded into the receipt's `input_hash`
  at completion.
- `callback_url`: GCON POSTs a signed JSON payload here on completion/
  failure/cancellation instead of requiring the submitter to poll. It is
  signed with your organization's callback signing secret (see
  [Callback signing secret](#callback-signing-secret) below).

**Not exposed here:** `verify` (replicated-execution verification —
dispatch to N nodes, compare results — see `docs/ARCHITECTURE.md`'s
Already Built section) is a real, working parameter on
`GCONCoordinator.submit_job()` at the Python level, but
`JobSubmitRequest` doesn't have a matching field yet. A `POST /jobs` call
today cannot request replicated verification — only direct
`coordinator.submit_job(..., verify={...})` calls can. This is a real
gap in the public API surface, not a deliberate design choice; worth
knowing if you're building against `/api/v1` expecting parity with the
Python API.

**Response:**
```json
{ "job_id": "job_3f9c0b7e2a4d4e0c9d6a1f2b8c7e5a10", "submitted": true, "client_reference": "my-job-001" }
```

**`Idempotency-Key` header (optional, up to 255 printable characters):**
retrying a submission with the same key returns the job the first request
created (`Idempotent-Replayed: true`) instead of creating another. Keys are
scoped to your organization and survive restarts. Re-using a key for a
*different* request (different command, kind, artifacts, ...) is a `422`;
changing only `client_reference` is not a different request.

**Errors:** `400` if the job can't be submitted (e.g. no `code_bundle`, a bundle that is not yours, a policy rejection).
`401` for a missing/invalid/under-scoped key. `422` for a malformed body, a
platform-only field, or an `Idempotency-Key` re-used for a different request.

#### `GET /jobs/{job_id}/outputs`

Anything the job writes to `/gcon_io/outputs` (the path is also in `$GCON_OUTPUT_DIR`) is sent back when it ends, even if it
failed. The worker uploads before it reports the result, so the files are there when the job shows as finished.

```json
[ { "path": "results/metrics.json", "sha256": "ab12…", "size": 214 } ]
```
`GET /jobs/{job_id}/outputs/results/metrics.json` downloads one file (raw bytes). The list comes from the job's signed
receipt, and the sha256 values are computed by GCON from the bytes it received, so check a download against them.
`404` for a job that is not yours, has no receipt yet, or wrote nothing.

- Only plain files are uploaded: symbolic links and anything else are skipped, and a note is added to the job's stderr
  (`gcon: output 'x' is not a plain file and was not uploaded`). Files beyond the limits are left out the same way:
  `GCON_JOB_OUTPUT_MAX_BYTES` (20 MB in total) and `GCON_JOB_OUTPUT_MAX_FILES` (100).
- The receipt's signed `proof` carries `code_bundle_hash` (the bundle the worker ran) and `output_files`
  (the list above). Both are absent for jobs that had no bundle and for older receipts; changing either breaks the
  signature. `GET /receipts/{id}` returns them in `proof`.
- For a job with `verify`, each replica's own receipt records its own bundle hash and output files; they are not compared.

#### `GET /jobs` / `GET /jobs/{job_id}`

```json
{
  "job_id": "my-job-001",
  "status": "completed",
  "node_id": "worker-01",
  "created_at": "2026-08-10T09:00:00+00:00",
  "completed_at": "2026-08-10T09:00:04+00:00",
  "receipt_id": "a1b2c3d4e5f6...",
  "artifacts": 1,
  "created_by": "user_abc123",
  "workflow_id": null
}
```
`GET /jobs` returns a plain JSON array (not wrapped in `{"jobs": [...],
"total": ...}`) — there's no pagination (`limit`/`offset`) or `status`
query filter on this endpoint. `artifacts` here is a **count**, not a list
of artifact objects; fetch `/artifacts` separately for file details.
`GET /jobs/{job_id}` returns `404` if the job doesn't exist.

#### `POST /jobs/{job_id}/cancel`

```json
{ "job_id": "my-job-001", "cancelled": true, "process_killed": false }
```
**Errors:** `400` if the job can't be cancelled (already finished, etc.).

#### Run code from GitHub

Instead of uploading a folder, a job can name a repository: `"github": "acme/tools@main"`. The ref is a branch, a tag
or a full 40-character commit SHA (a short SHA works only if it is the tip of a branch or tag). GCON resolves it to
one commit, fetches exactly that commit from `https://github.com` and stores it as an ordinary bundle, so from there
the job is the same as an uploaded one: the worker pulls the bundle by its hash and never learns that GitHub was
involved. The same commit always gives the same bundle hash. Full details, limits and the security model are in
[GITHUB_SOURCE.md](GITHUB_SOURCE.md).

```json
{ "command": "python train.py", "github": "acme/tools@4f9c2a1d5e0b8a7c6d5e4f3a2b1c0d9e8f7a6b5c" }
```

Response: `{ "job_id": "...", "submitted": true, "source": { "type": "github", "repo": "acme/tools", "ref": "4f9c...", "commit": "4f9c..." } }`.
The fetch happens during the request, so a submit can take a few seconds (up to the timeout). A repository GCON
cannot use creates **no job**: `400` (not found, or private and your token cannot read it; bad ref; too large;
unsupported), `502` (GitHub unreachable), `504` (took too long), `503` (busy, or not available on this deployment).
Symbolic links and submodule entries are left out of the bundle and listed in `source.skipped`.

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/github-token` | `Submit workflows` | Whether your organization has a token saved, and when (never the token) |
| `PUT` | `/github-token` | `Submit workflows` | Save it, or replace it: body `{ "token": "..." }` |
| `DELETE` | `/github-token` | `Submit workflows` | Delete it |

A public repository needs no token. For a private one, save a token that can read it (a fine-grained token with
read-only "Contents" access is enough). The token is stored encrypted, is used only by the coordinator to fetch your
code, and is **never returned** by any route, written to a log, put in a receipt or webhook, or sent to a worker: it
can be replaced or deleted, not read. All three routes need a key that belongs to an organization (`400` otherwise).

#### Callback signing secret

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/callback-secret` | `Submit workflows` | Whether your organization has one (never the secret itself) |
| `POST` | `/callback-secret` | `Submit workflows` | Create it, or replace it with a new one |

`POST /callback-secret` returns `{ "secret": "...", "created_at": "..." }`. **The secret is shown only in that
response**; keep it, because it can be replaced but never read again. Replacing it applies to callbacks queued
from then on; one already queued keeps the secret it was queued with. Both endpoints need a key that belongs to
an organization (`403` otherwise).

Every callback carries:

| Header | Meaning |
|---|---|
| `X-GCON-Timestamp` | Unix seconds when this attempt was sent (fresh on every retry). |
| `X-GCON-Signature-V2` | `sha256=` + HMAC-SHA256 of `"<timestamp>.<raw request body>"` keyed by your secret. |
| `X-GCON-Event`, `X-GCON-Delivery` | The event, and a delivery id you can use to ignore a retry you already handled. |
| `X-GCON-Signature` | The original signature, over the body alone. Still sent so existing receivers keep working; it has no timestamp and so no replay protection. Verify `X-GCON-Signature-V2` instead. |

A receiver must (1) recompute the HMAC over the **raw** body bytes with the timestamp, compare in constant time,
and (2) reject a delivery whose timestamp is more than about five minutes from its own clock, which is what stops
a captured delivery being replayed later:

```python
import hashlib, hmac, time

def verify(secret: str, raw_body: bytes, timestamp: str, signature: str, tolerance: int = 300) -> bool:
    try:
        if abs(time.time() - int(timestamp)) > tolerance:
            return False
    except (TypeError, ValueError):
        return False
    expected = "sha256=" + hmac.new(secret.encode(), timestamp.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)
```

An organization that has not created a secret still receives its callbacks, but they are signed with a random
secret nobody can check, so **create one before relying on a `callback_url`**. The operator can make that
mandatory with `GCON_REQUIRE_CALLBACK_SECRET=1`, after which a `callback_url` is refused (`400`) until the
organization has a secret, and can stop sending the original signature header with
`GCON_WEBHOOK_LEGACY_SIGNATURE=0`.

---

### Workflows

| Method | Path | Scope | Summary |
|---|---|---|---|
| `POST` | `/workflows` | `Submit workflows` | Submit a workflow (DAG of jobs) |
| `GET` | `/workflows` | `View monitoring` | List all workflows |

There is no `GET /workflows/{workflow_id}` detail route on the public API
today — only the list endpoint.

#### `POST /workflows`

**Request:**
```json
{
  "workflow_id": "training-pipeline-v1",   // optional: your label, returned as client_reference
  "name": "Training pipeline",
  "jobs": [
    { "job_id": "download", "command": "python download_data.py", "depends_on": [] },
    { "job_id": "train", "command": "python train.py", "depends_on": ["download"] }
  ]
}
```
Note the field is `jobs` (each with `job_id` / `command` / `depends_on`),
not `tasks` / `task_id`. Here `job_id` is a **label that only means something
inside this request** (it is what `depends_on` refers to, and must be unique
within it): GCON mints the canonical workflow and job ids and returns the
label → id map. Workflow jobs run under the same sandbox rule as `POST /jobs`.

**Response:**
```json
{
  "workflow_id": "wf_5d1c...",
  "status": "pending",
  "submitted": true,
  "client_reference": "training-pipeline-v1",
  "jobs": { "download": "job_a1...", "train": "job_b2..." }
}
```
**`Idempotency-Key` header (optional, up to 255 printable characters):** works as for `POST /jobs`. Retrying with
the same key returns the workflow the first request created (`Idempotent-Replayed: true`, same `workflow_id` and
`jobs` map) instead of creating another. Keys are scoped to your organization, survive restarts, and are separate
from job keys (a key used for a job and the same text used for a workflow do not clash). Re-using a key for a
*different* workflow (different jobs, commands or dependencies; the `name` and `workflow_id` label do not count)
is a `422`. A request that is refused (`400`) does not use up its key.

**Limits:**
- A workflow can have at most 200 jobs (`GCON_MAX_WORKFLOW_JOBS`); more is a `400` before anything is created.
- Every job in the workflow is checked against your plan's rules (allowed programs) **when you submit**, so a job
  your plan does not allow refuses the whole workflow with a `400` that names it, instead of failing it later.
- Your plan's limit on concurrent jobs does not fail a workflow. A job the limit holds back waits (it stays
  ready, not failed) and starts as your running jobs finish, including after a restart.

**Errors:** `400` for an invalid DAG (cycle, unknown dependency, etc.), too many jobs, or a job your plan does
not allow. `422` for an `Idempotency-Key` re-used for a different workflow.

#### `GET /workflows`

Returns a plain array of workflow state summaries (`workflow_id`,
`status`, plus whatever else `WorkflowState.summary()` includes — the
schema allows extra fields).

---

### Receipts & Artifacts

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/receipts` | `View monitoring` | List all job receipts |
| `GET` | `/artifacts` | `View monitoring` | List all registered artifacts |

There is no `/receipts/{receipt_id}` or `/receipts/{receipt_id}/verify`
route on the public API — receipt verification is done directly against
the signed proof (see [Verification](#verification)), not as a server
round-trip.

#### `GET /receipts`

```json
[
  {
    "receipt_id": "a1b2c3d4e5f6...",
    "job_id": "my-job-001",
    "status": "completed",
    "created_at": "2026-08-10T09:00:04+00:00"
  }
]
```

This is the summary list only. Detail fields that exist on a receipt —
`attested_node_id` (mTLS-verified node identity, if any), the full signed
`proof`, and (for `verify=`-tagged jobs, Python-API-only today — see
`POST /jobs` above) `execution_proof`/`replicas` — are not included here
and have no dedicated public-API route to fetch them by id (see the note
at the top of this section). They're only reachable today via the
dashboard's session-authenticated Receipt Inspector, or by calling
`coordinator.get_receipt_detail()` directly if you're working inside the
same process.

#### `GET /artifacts`

```json
[
  {
    "artifact_id": "art_001",
    "filename": "model.pkl",
    "sha256": "9f86d081884c7d65...",
    "size": 524288,
    "uploaded_at": "2026-08-10T09:00:04+00:00"
  }
]
```

---

### Account and plans

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/account/plan` | `View monitoring` | Your plan, its limits, and your jobs in flight |

Every organization is on one of three plans, set by GCON staff (a customer cannot
choose or change their own): **Standard**, **Pro** or **Enterprise**. A plan
controls exactly four things: how many API requests per minute the organization may
make, how many of its jobs may be pending or running at once, which programs its
jobs may start with, and how long one job may run. Staff can edit each plan's
numbers at any time and the change applies on the customer's next request or job,
so always read the current values from this route instead of hard-coding them.

```json
{
  "plan": "Standard",
  "requests_per_minute": 600,
  "max_concurrent_jobs": 50,
  "allowed_programs": ["python", "python3", "nvidia-smi", "echo"],
  "max_runtime_seconds": 3600,
  "jobs_in_flight": 3
}
```

`null` for a limit means that plan has no limit; `allowed_programs: null` means any
program. Starting values (staff can change them): Standard 600 requests/minute,
20 concurrent jobs, 1 hour per job and the four programs above; Pro 3000, 100, 4
hours and also `bash`, `sh`, `pip`, `pip3`; Enterprise 6000, 1000, 24 hours and
any program. An organization still carrying an old label (such as "Free") is
limited as Standard until staff pick a plan for it, and then `plan` shows that old
label.

#### Command rules

A job's `command` is checked before it is queued, so a bad one costs nothing:

- It cannot be empty, longer than 10,000 characters, or contain control/binary
  characters. This applies to everyone.
- On a plan with a list of allowed programs, the command must be **one simple
  command** that starts with a listed program, written as listed
  (`python`, not `/usr/bin/python`). Anything that could run a second program is
  refused: `;`, `&&`, `||`, `|`, `&`, redirects such as `>`, command substitution
  (`` ` `` and `$(...)`), several lines, and a variable prefix such as
  `NAME=value python x.py`. Quoted text is fine: `python -c "a; b"`.
- A refused command is a `400` whose `detail` says what was wrong and which
  programs the plan allows. Nothing is queued.

This is a gate against typos and unsupported programs, not a security boundary: an
allowed interpreter such as `python` can still run any code. Jobs run in a sandbox
whatever the plan.

A job that is still running when it reaches the plan's `max_runtime_seconds` is
stopped by the worker and ends as failed with a timeout error. Submitting a job when
you are at your concurrent-job limit returns `429` (see
[Rate limiting](#rate-limiting)); retry once one of your jobs has finished.

---

### Billing

Read-only. Invoices are generated by GCON (automatically each month, or by staff) and
charged by staff; there is no customer route that creates, changes or charges anything. All four routes need
the `View monitoring` scope and only ever return your own organization's data.

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/billing/pricing` | `View monitoring` | The current price list (rates in cents per unit) |
| `GET` | `/billing/usage` | `View monitoring` | Preview your usage and charges for a period (nothing is created or charged) |
| `GET` | `/billing/invoices` | `View monitoring` | Your issued invoices, newest period first (`?limit=` 1-200, default 50) |
| `GET` | `/billing/invoices/{invoice_id}` | `View monitoring` | One invoice with its line items |

**Usage preview.** `GET /billing/usage?period_start=2026-10-01&period_end=2026-11-01`
returns what an invoice for that period would contain right now, built from your
completed jobs and receipts with the same rules staff use to generate the real
invoice. Give both parameters (ISO-8601 date or timestamp, end exclusive, no
timezone means UTC) or neither, which means the current UTC calendar month. A
period can span at most 366 days. A bad period is a `400` with the reason.

```json
{
  "period_start": "2026-10-01T00:00:00+00:00",
  "period_end": "2026-11-01T00:00:00+00:00",
  "currency": "usd",
  "usage": {
    "job_count": 12, "compute_seconds": 3600.0,
    "llm_input_tokens": 0, "llm_output_tokens": 0,
    "receipt_count": 0, "verification_count": 0, "assurance_decision_count": 0
  },
  "line_items": [
    {"description": "Compute (measured job runtime)", "quantity": 3600.0,
     "unit": "gpu_second", "unit_price_cents": 0.05, "amount_cents": 180}
  ],
  "amount_cents": 180
}
```

**What is billed.** Only genuine usage: a job's runtime is capped at its own `timeout`
(and unusable values are ignored), a receipt is billed only if its signed proof verifies and it
belongs to a completed job of yours, and token counts that aren't valid numbers are ignored.
The total is the exact usage rounded **once** to a whole cent; if that differs from the sum of the
separately rounded lines, the difference is shown as a `Rounding adjustment` line, so the lines always
add up to the total. If GCON has set a separate rate for compute on **your own workers**
(`own_worker_gpu_second_cents` in `/billing/pricing`, otherwise `null` = the standard rate), that
compute appears as its own `Compute (your own workers)` line and the rest as `Compute (shared pool)`.
Which workers are yours is decided by the worker's organization at enrollment.

**Billing periods.** An invoice covers a period that has ended, at most 366 days, and never overlaps
another invoice of the same organization. The same period written in different ways (`2026-09-01`,
`2026-09-01T00:00:00Z`) is the same period and cannot be invoiced twice.

**Monthly invoicing.** Once a month has ended, GCON creates a **draft** invoice for every organization
that had completed jobs in it. Drafts are charged by staff, or automatically only if the operator sets
`GCON_BILLING_AUTO_FINALIZE=1`. Environment: `GCON_BILLING_AUTO_INVOICE` (default `1`),
`GCON_BILLING_INTERVAL_SECONDS` (3600), `GCON_BILLING_CATCHUP_MONTHS` (3),
`GCON_BILLING_FIRST_RUN_DELAY` (120), `GCON_BILLING_MAX_JOB_SECONDS` (604800, the ceiling for a job with no timeout),
`GCON_PRICE_OWN_WORKER_GPU_SECOND_CENTS`. Staff routes (dashboard, session login):
`GET /management/billing/status`, `POST /management/billing/run` (`{"months": 1-24}`),
`POST /management/billing/pricing` (any subset of the price fields; a price an environment variable sets can't be changed),
`POST /management/billing/invoices/finalize-drafts` (`{"org_id": ...}` optional).

**Invoices.** Only invoices that staff have issued are visible: `open`, `paid`,
`failed` or `void`. A `draft` is a staff working copy and is never shown. An
invoice that does not exist, belongs to another organization, or is still a
draft all return the same `404`. Payment-gateway details (provider, charge id,
error text) are not part of the customer view. The one exception is
`hosted_invoice_url`: when a payment provider hosts the invoice (Stripe), it is the page
where the customer pays, and it is `null` for invoices paid by hand. A customer site
should show a Pay button for `open` and `failed` invoices that have one.

**Stripe.** With `GCON_PAYMENT_PROVIDER=stripe`, finalizing an invoice creates the matching
invoice at Stripe, which emails it and hosts the payment page; the GCON invoice becomes
`open`. It becomes `paid` only when Stripe's signed webhook says so
(`POST /api/v1/webhooks/stripe`, called by Stripe, not documented in the OpenAPI schema).
A failed attempt shows as `failed` and the customer can still pay from the same page; an
invoice voided in Stripe becomes `void`. Setup: see "Taking payments with Stripe" in
`docs/DEPLOYMENT.md`.

> **Check which provider is running before presenting invoices as real charges.** The
> default is invoicing by hand (staff record each payment), and `mock` marks invoices paid
> without any payment. Only with the Stripe provider configured does `paid` mean Stripe
> confirmed a payment.

---

### Auth

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/whoami` | *(any valid key)* | Identify the calling API key |
| `POST` | `/auth/change-password` | *(any valid key)* | Change your password (`current_password`, `new_password`) |
| `POST` | `/auth/delete-account` | *(any valid key)* | Delete your account and workspace (`password`, `org_name`) |

```json
{
  "key_id": "key_abc123",
  "key_name": "CI pipeline",
  "scopes": ["Submit workflows", "View monitoring"],
  "owner_user_id": "user_abc123",
  "owner_name": "Jane Doe"
}
```

#### `POST /auth/change-password`

Body: `{"current_password": "...", "new_password": "..."}`. Returns `{"changed": true}`.
A wrong current password, a new password that is too short, or one equal to the current
one is a `400` with the reason. Wrong attempts are rate-limited (`429`). On success every
outstanding reset link is cancelled and every *other* browser-session key is revoked; the
key making the request, and keys you created yourself for your own code, stay valid.

#### `POST /auth/delete-account`

Body: `{"password": "...", "org_name": "<your workspace name>"}`. Returns `{"deleted": true}`.
Removes every account, API key and worker enroll token of your organization, and the
organization itself. Refused with a `400` (and nothing deleted) when the password or
workspace name is wrong, while any job is queued or running, or while one of your own
workers is online. Job records, receipts and invoices are kept by GCON as its evidence and
billing record, but nothing can sign in to reach them afterwards.

---

### Shared worker pool

GCON operates a pool of shared, sandboxed workers. Your organization's own
workers are always tried first; the pool is used only when none of them is
available, and only as your organization's mode allows.

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/org/shared-pool` | *(any valid key)* | The organization's current mode and what each mode means |

The mode is **read-only here**. An API key can leak, and a leaked key must not
be able to move your jobs onto shared machines, so GCON changes the mode on your
request (an Owner or Administrator on GCON's side, audit-logged).

- `off`: your jobs never run on shared workers.
- `basic` (default): a job may run on a shared worker only if it brings nothing
  of its own beyond the command (no artifacts, no datasets).
- `full`: you have opted in; jobs may use shared workers including their
  artifacts and datasets.

Shared workers always run jobs in a fresh container with its own private
directory, and the result must carry that worker's signed attestation that it
ran in a container. A job's `execution_pool` field says where it ran:
`shared`, or `dedicated` for one of your own workers. The receipt names the
worker that ran it and carries that worker's own signature.

### Worker enrollment

| Method | Path | Scope | Summary |
|---|---|---|---|
| `GET` | `/enroll/ca` | *(none, public)* | The coordinator's CA certificate (`ca_cert_pem`, `ca_cert_b64`) and its `sha256_fingerprint` |

A CA certificate is not a secret. A website that builds a worker's join command
fetches it here and puts `ca_cert_b64` (and optionally the fingerprint) into the
command, so a customer never handles a CA file: the worker installs it and
verifies enrollment against it.

---

## Python SDK

### Installation

```bash
cd sdk && pip install -e .
# or just copy gcon_sdk/ into your project — its only dependency is `requests`
```

### Basic usage

```python
from gcon_sdk import GconClient

client = GconClient(api_key="gcon_...", base_url="http://localhost:8000")

# Cluster info
print(client.get_cluster())
print(client.get_health())
print(client.list_nodes())
print(client.get_node("worker-01"))

# Jobs: upload the code first (bytes or the path of a .zip), then submit with its hash
bundle = client.upload_code_bundle("code.zip")
client.submit_job("job-001", "python main.py", code_bundle=bundle["code_bundle"])
job = client.get_job("job-001")
jobs = client.list_jobs()
client.cancel_job("job-001")

# Workflows / receipts / artifacts
print(client.list_workflows())
print(client.list_receipts())
print(client.list_artifacts())

# Your plan and its limits
print(client.get_plan())

# Billing (read-only)
print(client.get_pricing())
print(client.get_usage())                       # current month
print(client.get_usage("2026-10-01", "2026-11-01"))
print(client.list_invoices())
print(client.get_invoice("<invoice_id>"))

# Who am I
print(client.whoami())
```

> **Note:** `GconClient` (`sdk/gcon_sdk/client.py`) currently exposes
> `whoami`, `get_cluster`, `get_health`, `get_metrics`, `list_nodes`,
> `get_node`, `list_jobs`, `get_job`, `submit_job`, `cancel_job`,
> `list_workflows`, `list_receipts`, and `list_artifacts`. It does **not**
> have a `submit_workflow`, `get_receipt`, or `verify_receipt` wrapper
> yet — call `POST /workflows` directly (e.g. with `requests`) until the
> SDK grows a helper for it. It also has `get_plan` and the billing reads
> `get_pricing`, `get_usage`, `list_invoices` and `get_invoice`.

Use it as a context manager to close the underlying session:

```python
with GconClient(api_key="gcon_...") as client:
    print(client.list_jobs())
```

### Error handling

All non-2xx responses raise `gcon_sdk.GconAPIError`, carrying
`.status_code` and `.detail`:

```python
from gcon_sdk import GconClient, GconAPIError

client = GconClient(api_key="gcon_...")
try:
    # The first argument is only your label (sent as `client_reference`);
    # the canonical job id is minted by GCON and returned.
    job = client.submit_job("nightly-1", "echo hi")
    print(job["job_id"])                       # job_<32 hex>
    client.submit_job("x", "echo hi", artifacts=["/etc/passwd"])
except GconAPIError as e:
    print(e.status_code, e.detail)
```

### Command-line tool

`cli/` is a small command-line client (`gcon run`, `gcon shadow`, `gcon receipt`, plus a GitHub Action) for the same API. `gcon run --github owner/repo@ref` runs a repository instead, and `gcon github-token set|status|delete` manages the token. `gcon run --code .` zips your folder, uploads it (`POST /code-bundles`), submits the job with the hash, and with `--out DIR` downloads the files the job wrote (checked against the receipt's sha256). It also calls `GET /jobs/{id}` and `GET /receipts/{id}`, sends an `Idempotency-Key` on submit, and sends `confirm_rerun` only when you pass `--rerun`. `gcon shadow` and the GitHub Action do not attach code yet, so the API refuses their jobs. It maps API answers to exit codes: `409 duplicate_job` and `400`/`422` to 3, `401`/`403`/`429` and a `409` that reports `workers_needed` to 4. See [`cli/README.md`](../cli/README.md).

---

## Verification

There is no server-side `/receipts/{id}/verify` endpoint. Receipts are
checked against their signed proof directly. The coordinator itself
recomputes `verified` live via `ExecutionVerifier.validate_proof()` on
every call to `get_receipts()` (so the dashboard and `GET /receipts` can
never show a stale flag) — there is no stored `verified` field anywhere
in a receipt; a signature is always re-checked, never trusted from
storage. Standalone, without a running coordinator:

```python
from gcon.execution.run_job import JobRunner

runner = JobRunner()
receipt = runner.get_job_receipt("a1b2c3d4e5f6...")
print(runner.print_receipt(receipt["receipt_id"], format="summary"))
```

Note there are two related but distinct verification paths in the
codebase — `gcon.execution.verifier.ExecutionVerifier` for locally-run,
single-agent job receipts (`JobRunner`), and the coordinator's own
verifier in `gcon.cluster.coordinator` for HMAC-signed, cluster-issued
receipts. Don't assume one substitutes for the other.

**Important distinction:** in both paths, the signature is created by
whichever process calls `create_receipt()` (the coordinator, in the
cluster path) — not by the worker node that actually ran the job. A
valid signature proves the record hasn't been tampered with since that
process signed it; it does not, by itself, independently prove the node
that reported the underlying result was telling the truth. See
`docs/ARCHITECTURE.md`'s Security Model for the full picture, including
`attested_node_id` (binds a receipt to the coordinator's own record of
an mTLS-verified node identity — real, but still coordinator-vouched, not
node-signed) and replicated-execution verification (`verify=`, adds
independent cross-node agreement evidence, Python API only today).

---

## Rate limiting

Every route that needs an API key is limited per organization to its **plan's
requests per minute** (a rolling 60 seconds; see [Account and plans](#account-and-plans)).
The count is per organization, so extra API keys do not buy extra allowance. Over the limit you get `429 Too
Many Requests` with a `Retry-After` header (whole seconds) and the usual
`{"detail": ...}` body. Requests that fail authentication are not counted. The
sign-up and login routes have their own, stricter limits.

The request counts are held in memory by the coordinator process: restarting it
resets them. Separately, an organization may have at most its plan's
`max_concurrent_jobs` jobs pending or running; submitting another returns `429`
with a message naming the limit (no `Retry-After`, because it depends on when one
of your jobs finishes).

Staff set each plan's numbers in the control plane (Organizations, Plans). Two
server settings override the plans for **every** organization when set:
`GCON_API_RATE_LIMIT_PER_MINUTE` (a number for everyone; `0` turns request
limiting off) and `GCON_MAX_CONCURRENT_JOBS_PER_ORG` (a number for everyone).

Clients should wait `Retry-After` seconds and retry, rather than retrying
immediately.

---

## Error Handling

### HTTP status codes actually used by `/api/v1`

| Code | Meaning | Where it comes from |
|------|----------|---|
| `200 OK` | Request succeeded | all `GET`s and successful `POST`s |
| `400 Bad Request` | Invalid input / `ValueError` from the coordinator (duplicate job/workflow id, bad DAG, job not cancellable, etc.) | `submit_job`, `cancel_job`, `submit_workflow` |
| `401 Unauthorized` | Missing, invalid, expired, or under-scoped API key | `require_scope()` |
| `404 Not Found` | Node, job or invoice id doesn't exist (or belongs to another organization) | `get_node`, `get_job`, `get_billing_invoice` |
| `429 Too Many Requests` | Over the plan's request limit (see `Retry-After`), or at the plan's concurrent-job limit on `POST /jobs`; see [Rate limiting](#rate-limiting) | `require_scope()`, `submit_job` |
| `422 Unprocessable Entity` | Request body fails Pydantic validation | FastAPI's default, before your handler runs |

There is currently no `201 Created` or `409 Conflict` in this router —
duplicate-id and "not ready" conditions both surface as `400`. `503` is
returned only by `GET /billing/usage`, when billing data is not available on
the coordinator.

### Error response format

FastAPI's default shape, produced by every `HTTPException` in this router:

```json
{ "detail": "Job 'my-job' already exists." }
```

There is no `error`, `status_code`, or `request_id` field in the body —
the status code lives only in the HTTP response line.

---

## Interactive Docs

Once the server is running:

```
http://localhost:8000/api/v1/docs          # Swagger UI
http://localhost:8000/api/v1/redoc         # ReDoc
http://localhost:8000/api/v1/openapi.json  # raw schema
```

These are generated straight from `api_v1.py`'s route/model definitions,
so they're the fastest way to confirm this document against whatever
version of GCON you're actually running.
