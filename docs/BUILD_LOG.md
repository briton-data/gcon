# GCON build log

What was built, what was deliberately left out, and why. Newest decisions last in each section.
Statements here come from the decisions recorded in chat; checks marked **(verified)** were run against the code on the date given.

## Built

- **Customer API (`/api/v1`)**: signup/login with a session key, API keys, jobs (submit/cancel/retry/clear), receipts, workflows, nodes, cluster, health, telemetry, account plan, billing reads, change password, delete account. 36 routes.
- **Plans** (Standard / Pro / Enterprise), set from the staff dashboard: label, API request rate, concurrent-job cap, allowed programs, runtime limit. Starting numbers are placeholders to confirm.
- **Job command filters** (2026-10-12): cheap check at the door, worker fails fast if the program is missing, allowed programs per plan, runtime limit per plan. Rule: an invalid job is rejected and recorded nowhere.
- **Distributed correctness**: durable attempts, retry cap, restart recovery, stale-attempt fencing, idempotency key on `POST /jobs`, per-node Ed25519 worker attestation, assurance synthesis, Postgres backend for the control plane.
- **Shared worker pool and self-enrollment** (2026-10-10): verified-TLS enrollment, pool flag per node, per-org pool mode changed only by a logged-in Owner/Administrator.
- **Customer site (`gcon-web`)**: landing, auth, jobs, submit, job detail, API keys, settings (profile, plan, password, delete account), workers, usage & billing.
- **Billing (2026-10-15)**: receipts billed only when their signature verifies, periods must have ended and cannot overlap, own-worker GPU rate, total rounded once with an explicit adjustment line, automatic monthly **draft** invoices, staff dashboard controls.
- **Worker observability (staff dashboard, Cluster > Infra tab)**: a Workers panel counts every worker once, by who hosts it (GCON hosted fleet, customer hosted, shared pool, unassigned) and by state (working, idle, offline, quarantined), per customer with their own and GCON-leased workers kept apart, and lists quarantined workers (the platform's sign of a possible compromise) and hosted workers held out of the pool, with the reason. Counts only; one aggregate, `Coordinator.get_worker_overview()`.
- **Benchmarks** (two, both must keep running; `tests/test_benchmarks_still_run.py` runs each small):
  - `benchmarks/benchmark.py`: the platform over HTTP. A real server with simulated workers, every `/api/v1` route called (it exits non-zero if one is not), the staff dashboard on a second port (every read-only page and `/management` route, live websocket viewers, a check that the worker view adds up to what was registered), idempotent retries, hosted-worker leases. `--smoke` is the quick version.
  - `scripts/benchmark.py`: the platform in-process. Scheduler throughput, the same over the durable SQLite control plane, workflows, what the dashboard costs as the fleet grows (100, 1,000, 5,000 workers), and the real gRPC transport (enrollment, registration, control-stream heartbeats). It prints what it does not cover and why: webhook delivery, Docker-sandboxed hosted workers, several coordinators.

## Deliberately deferred

| Item | Why |
|---|---|
| VIP / load balancer in front of coordinators | deployment work, outside the code; see "Running two coordinators" |
| Password-reset email | no SMTP provider yet (`GCON_SMTP_*` unset), so reset links are not delivered |
| Persisting the coordinator CA | built (2026-10-16); it only works once a Railway volume is attached, see "Before the fleet goes live". Without one, workers must re-enroll after every redeploy |
| Stripe against the real Stripe | Stripe-hosted invoices are built (2026-11-13) and tested only against a fake Stripe, because there is no Stripe account here. The first real run is yours, in test mode: see "Taking payments with Stripe" in DEPLOYMENT.md. Card-on-file charging and subscriptions are not built |
| Customer-created worker enroll tokens | tokens are issued by GCON staff; the Workers page says so |
| Customer roles | customer accounts have no roles, so customer self-serve pool-mode changes stay off |
| Assurance counters across restarts | the Assure counters reset when the coordinator restarts |
| Artifact persistence | the artifact registry is in memory |
| Cryptographic proof (ZK/TEE) | not implemented; receipts are HMAC + per-node Ed25519 signatures |
| Non-root worker image | `docker/Dockerfile` runs the worker as root on purpose. Job containers run with every capability dropped, so a root-owned job-IO directory is not writable by a non-root worker's job reports, and the shared `jobio` volume is created root-owned by the Docker daemon container. A non-root worker needs the job containers to run as the worker's uid (`GCON_JOB_DOCKER_USER=uid:gid`, which already exists) and the volume handed to that uid, and it must be tested against a real Docker daemon first |

## Before the fleet goes live (owner checklist, 2026-11-01)

Status on 2026-11-01: Railway was down, so none of the latest commits (plan fee and included usage, invoicing by hand, Pro-only verification, Workers page, new docs) are deployed yet. Do these when it is back.

**Railway service variables (coordinator)**

| Setting | Value | Why |
|---|---|---|
| `GCON_GRPC_MAX_WORKERS` | `1200` | Each connected worker holds one server thread for as long as it is connected. The default `256` is a hard ceiling: measured with 320 workers, exactly 256 connected and 64 never did. 700 workers need about 1,400 threads and about 210 MB |
| Railway volume | attach one | Databases, certificate authority and signing key follow it automatically. Check `GET /management/persistence` (staff login) or look for the red "Data is not persistent" banner. Without it every redeploy wipes organizations, API keys, invoices and the CA, and all workers are rejected |
| `GCON_PAYMENT_PROVIDER` | leave unset (or `manual`) until Stripe is tested | Invoicing by hand: Finalize issues an invoice (status open), staff use Mark paid with a payment reference. `stripe` issues Stripe-hosted invoices (needs `STRIPE_SECRET_KEY` and `GCON_STRIPE_WEBHOOK_SECRET`, see DEPLOYMENT.md). `mock` is for development only because it marks invoices paid without any payment |
| `GCON_AUTOSCALE_ENABLED` | leave unset | The AutoScaler is a demo. It creates fake in-process workers inside the coordinator process. It does not provision machines. Growing the hosted fleet today means adding machines by hand and enrolling them with the fleet token |
| `GCON_QUEUE_TIMEOUT_SECONDS` | your choice (for example `900`); unset or `0` = never | How long a job may wait for a worker before it fails with a reason. Left off until you pick a number |
| `GCON_TRUSTED_PROXY_IP_HEADER` | `X-Real-IP` | Railway's proxy sits in front of the coordinator, so without this every visitor looks like the same address to the login limiter and one person's wrong passwords lock everyone out of that account. Railway's documentation says its edge sets `X-Real-IP` to the client address; use that one rather than `X-Forwarded-For`, which community reports disagree about (whether a client-supplied value can pass through). Check it after the deploy, see "Check the client address after the deploy" |

**Check the client address after the deploy** (needs `GCON_TRUSTED_PROXY_IP_HEADER` set and a redeploy; use a made-up email so no real account is touched)

1. From your computer, send 5 wrong logins: `for i in 1 2 3 4 5; do curl -s -o /dev/null -w "%{http_code}\n" -X POST https://YOUR-HOST/auth/login -H "Content-Type: application/json" -d '{"email":"probe@example.invalid","password":"x"}'; done` (expect 401 each time).
2. Send a sixth one from the same computer while claiming to be someone else: add `-H "X-Real-IP: 198.51.100.9" -H "X-Forwarded-For: 198.51.100.9"`. It must be **429**. A 401 means a header you control is being believed, so the limiter can be dodged: do not go live.
3. From a different network (a phone on mobile data), send the same request without extra headers. It must be **401**. A 429 means every visitor still looks like one address, so the header is not being read: check the variable name, that the service was redeployed, and what the proxy really sends.
4. Wait 15 minutes (or restart) so the made-up address is released.

Separately from the address, an account is also locked after 20 wrong passwords in 15 minutes counted across all addresses (`GCON_LOGIN_ACCOUNT_MAX_ATTEMPTS`; 0 turns it off). A staff user can unlock it from the Users screen like any other lockout.

**Hosted worker machines (Docker backend)**

- `GCON_JOB_DOCKER_IMAGE`: the default is `python:3.12-slim`, which has no CUDA and no ML libraries. Set it to an image with CUDA and the libraries your customers need.
- `GCON_JOB_DOCKER_GPUS`: set it (for example `all`) on GPU machines. They need the NVIDIA container toolkit.
- Job containers have no network by default (`GCON_JOB_DOCKER_NETWORK=none`). A job cannot `pip install`, `git clone` or download model weights. Put what jobs need into the image, or decide deliberately to allow a network.
- The Docker backend has not been run end to end in the build sandbox (no Docker there). Run one real GPU job on the first hosted machine before opening the fleet to customers.

**Measured capacity (2026-10-31, one shared CPU, localhost)**

- 582 workers connected at once with the pool at 1024: 1,172 threads, 173 MB, about 22% of one core for heartbeats.
- Benchmark: 700 simulated workers, 20 customers, 50 jobs a second: all 2,500 jobs completed, queue wait p99 330 ms, end to end p99 1.06 s, no stuck jobs. The first thing to strain is the SQLite write lock. Move to Postgres (`GCON_CONTROL_PLANE_DATABASE_URL`, already built) when running a second coordinator or past roughly 50 sustained jobs a second.
- Not measured: all 700 reconnecting after a coordinator restart, and real workers over Railway's network.

**Housekeeping**

- No automated backups. Use Railway volume backups. Do not copy the live SQLite files with `tar` while the coordinator runs.
- Worker certificates last 825 days and nothing warns before they expire. Add a reminder for about two years after the first enrollment. The CA lasts 10 years.
- Delete the old `certs/` and `certs-from-railway/` folders from your computer (old CA and worker keys from earlier deploys; they are git-ignored, not in the repository).
- Decided (2026-11-13): customers pay through Stripe-hosted invoices (Stripe emails the invoice and hosts the page). Built; not yet run against real Stripe. Card-on-file charging is not built.

## v1 contract freeze: checklist (2026-10-16)

Freeze means: v1 only gets additive changes; anything breaking goes to `/api/v2`.

**Fix before freezing**
- [ ] 16 routes declare no response schema and the spec declares no bearer security scheme **(verified)**
- [ ] `command` is described as "Shell command" but the filter allows one allowed program plus arguments, and `python <anything>` passes **(verified)**; decide and document the meaning
- [ ] `docs/API.md` omits 11 existing routes (`/auth/*`, `/jobs/clear`, attempts, retry, enrollment-history, telemetry) **(verified)**
- [x] `docs/DEPLOYMENT.md` said Postgres is not wired; corrected (2026-10-16)
- [x] Postgres billing: `GET /billing/invoices*` failed (`ORDER BY rowid`) and fractional `unit_price_cents` was stored as 0. Fixed by migration 16 (exact `unit_price`, `position`); tested on PostgreSQL 16 (2026-10-16)
- [x] Production persistence: databases, certificate authority and signing key now follow an attached Railway volume automatically; startup warning and a dashboard banner when they don't (2026-10-16). **Still to do by you: attach the volume**
- [x] Review fixes (2026-11-01), each reproduced before it was fixed: (1) a customer's finished jobs and receipts no longer 404 once the coordinator has dropped them from memory, and lookups are direct instead of scanning every job; `GET /receipts?limit=N` now returns the same receipt ids that `GET /receipts/{id}` opens; (2) the staff session cookie is Secure behind Railway's TLS proxy (`X-Forwarded-Proto`), so `GCON_FORCE_HTTPS` stays unset; (3) an unknown email costs the same login time as a real one (staff and customers), and a missing or non-text staff password is a 422, not a 500; (4) `limit` on `/jobs`, `/receipts` and `/telemetry/events` must be 1 to 500 (the default listing is unchanged, because the Evidence and Activity pages rely on it); (5) job containers get a memory cap by default (90% of the machine's RAM, `GCON_JOB_DOCKER_MEMORY_LIMIT` to change it). No default CPU cap: Docker refuses `--cpus` above the host's cores.

**Decide now (cheap while additive, costly later)**
- [ ] List routes return bare arrays with no paging beyond `limit`
- [ ] Errors: `detail` is a string, except validation errors (an array); no machine-readable `code`
- [ ] Rate-limit headers exist only on 429 (`Retry-After`)
- [ ] Mark `/artifacts`, `/workflows` and proof fields as experimental in the spec
- [ ] Whether customers get `POST` to mint worker enroll tokens in v1 or v2

**Then freeze**
- [ ] Commit `openapi-v1.json` and a contract test that fails on removed fields, renamed fields or changed types

**Also open from earlier rounds (found by re-reading this log against the code, 2026-10-16)**
- [ ] Plan numbers (request rate, concurrent jobs, runtime, allowed programs) are placeholders; `/account/plan` exposes them, so confirm them before they become promises
- [x] **(fixed 2026-11-14)** Job spec is now durable: `jobs.spec_json` (migration 21) holds `kind`, `verify`, `requires`, `stages`, `dataset_artifacts` and the sandbox flag, so a replicated job is re-queued as replicated after a coordinator restart (its retry budget counts dispatches, not replica rows). Jobs stored before the migration have no spec and keep the old behaviour: a replicated one is failed with the reason
- [ ] `recover_jobs` only watches a replicated job's first node **(verified)**: a non-first replica dying triggers no recovery
- [x] A runner thread that died on an unexpected exception left its job "running" forever while the worker showed idle **(reproduced, then fixed 2026-10-16)**: both runner threads are now wrapped; the job ends as `failed` with the reason (and a job already in a final state is never overwritten)
- [x] **(fixed 2026-10-23)** "Idle" is defined three ways: `get_idle_nodes()` counts draining and quarantined workers; `get_idle_node_count()` does not; neither considers the sandbox policy, so a worker that cannot take customer jobs (no sandbox) shows idle while jobs sit pending. The reason is in the Scheduler tab's last failure message. Now one definition (`registry.dispatchable`: idle, connected, not draining, not quarantined, not outdated) is used by the scheduler, `get_idle_nodes` and the idle count, and each worker states why it cannot take customer jobs (`blockers`, `serves`) on the Administration tab
- [ ] A job completes with NO receipt when receipt creation throws (best-effort by design); the Evidence coverage number is the only signal
- [ ] Receipts signed before a lost signing key can never be checked again; they now report "signed with a key this coordinator no longer has" instead of "Invalid signature". Back up the signing key file (`GCON_HMAC_KEY_PATH`)
- [x] **(fixed 2026-10-23: a worker shows "not connected" and gets no job until its stream is up)** Register can finish before the worker's Control stream is up ("registered" is not "connected"); flagged earlier, never fixed
- [ ] `Idempotency-Key`: a replay with a different request body silently returns the original job, and keys never expire (deliberately not built; decide before freezing)
- [x] **(built 2026-11-14)** A queued job now carries `waiting_reason` (shown by `GET /jobs` and `GET /jobs/{id}`), and `GCON_QUEUE_TIMEOUT_SECONDS` fails a job that waited too long with a reason. **The timeout is off (0) until you choose a number**: your rule is that a valid job queues whether or not workers are online
- [ ] Leftovers from 2026-10-10: per-org pool metering, docker image addresses, a `gcon-worker` / terminal CLI. **Done 2026-10-23:** enroll-token expiry and use limit (staff mint tokens in Administration; starting figures 72 h and 5 uses, placeholders to confirm), tier cap on enrolled workers (`max_workers` per plan, placeholders 5 / 25 / 100, enforced at Enroll), worker version check (`GCON_MIN_WORKER_VERSION`; workers currently report a hardcoded 1.0.0). Also: archive offline workers (migration 17), and clear/dismiss for notifications, resolved incidents, the event feed and old audit entries. **Still open:** the legacy shared `GCON_ENROLL_TOKEN` enrolls workers with no organization and never expires
- [ ] No unified assurance badge in the staff dashboard (the `assurance` field exists on receipts)

## Running two coordinators (high availability), as of 2026-10-16

Design: active-passive. N coordinators share one control-plane database; one holds a lease and dispatches, the rest wait. A standby serves nothing (not even the dashboard) until it becomes leader.

What works: two processes on **one host** with `--ha`, sharing one data dir (SQLite). That gives restart-without-outage, nothing more.

What does **not** work yet across hosts (each **verified**):
- **The lease was not safe on Postgres: FIXED (2026-10-16).** Two standbys racing for an expired lease both believed they were leader in about 90% of rounds (132-141 of 150, PostgreSQL 16). The update is now a compare-and-swap (and the first acquisition `ON CONFLICT DO NOTHING`); 3 x 150 races afterwards gave exactly one leader every time, and the tests fail on the old code.
- **The identity database is SQLite only** (`GCON_DB_PATH`, default `data/gcon.db`): organizations, users, API keys, sessions, audit. A second coordinator on another host has none of them. `GCON_CONTROL_PLANE_DATABASE_URL` covers only the control plane.
- **Signing and certificate material is generated locally**: the receipt HMAC key (`GCON_HMAC_KEY_PATH`, default `./keys/hmac_secret.key`) and the worker CA (`keys/grpc`). A second coordinator makes its own, so receipts signed by one fail verification on the other and workers' certificates stop validating.
- **No standby serving, no leader flag in `/health`, no VIP or load balancer, and workers dial a single address.**
- Railway attaches a volume to one service instance, so on Railway today there is effectively one coordinator.

To get real cross-host HA: guard the lease update (compare-and-swap on holder and term, handle the insert race); move the identity database to Postgres; load the HMAC key, CA key and enroll token from shared secrets; expose leadership in `/health` and route through a load balancer; give workers a failover address list; make the job spec durable.

## v2 agenda (not v1 blockers)

- **Worker allocation (leases): BUILT (2026-10-23)**, described in full in `docs/WORKERS_AND_ENROLLMENT.md`. GCON hosts a fleet (workers enrolled with an operator-only fleet token, no organization); a customer on a plan with `max_leased_workers` > 0 requests N workers (`POST /workers/leases`, all or none), keeps those exact workers until it releases them, goes idle (60 min) or loses them, and they run that customer's jobs and nobody else's. A partial unique index allows one open lease per worker. At the end of a lease the worker is told to clean itself (`Sanitize`), verifies it, and returns to the pool only if it answers clean; a failed, silent or lost worker is HELD until staff have it cleaned. Customer-hosted workers (enroll with an organization token) are unchanged. Staff: fleet panel in Administration, per-worker lease history for tracing. **Done 2026-10-24:** the old shared pool is kept but has a master switch on the staff dashboard, off by default and stored (`GCON_SHARED_POOL` is only the starting value); its worker flags and organization modes are managed in the same panel, and a hosted worker can never be flagged; Standard now includes 1 hosted worker; a job (or workflow) with no worker to run it is refused at submission with a `409` that says what to do; verification needs 2 workers (`not_enough_workers_to_verify`); `GET /account/plan` shows the worker limits. **Still open / decisions:** (1) none left for the pool: it stays available behind the switch; (2) the shared `GCON_ENROLL_TOKEN` (never expires, organization-less) and the enroll port needing it; (3) there is deliberately no "pool capacity" endpoint (it would tell customers the fleet size; a refused request reports how many are free); (4) GPU memory is not scrubbed or verified; (5) Windows hosted workers untested; (6) plan numbers and token defaults are placeholders.
- **What "verified" means**: today the Verify pillar and `receipt.verified` mean only "the receipt signature is intact", which the coordinator checks against its own key, so every job that finishes is "verified". The intended meaning is independent replicated execution (`assurance.level`: `verified` / `disputed`), which exists but is only for jobs submitted with `verify`. A disputed job still reports status `completed` and `verified: true` **(verified)**. Needs: separate integrity, attestation and verification everywhere they are shown; count assurance outcomes in the Verify pillar; say why a verify job is waiting (it needs N free workers at once; with fewer it waits silently) **(verified)**; replicas on independent owners, not only the customer's own workers; a way to compare non-deterministic output. **Done 2026-10-22 (staff dashboard Verify pillar only)**: Verify now counts replicated-execution outcomes (verified = replicas agreed, disputed, awaiting replicas, no verdict, completed with verify not requested); the receipt-signature count moved to the Evidence pillar as "signature not confirmed". Everything else in this list is still open, including the other places that show `receipt.verified` as "verified".
- Where the work comes from: a git repository/ref instead of a bare command string; other languages and runtimes; environment and secrets.
- Customer roles and scoped keys for account-level actions.
- Envelope responses with paging; one error shape with codes.
- Real payment provider and invoice delivery.
- Performance: the single coordinator process tops out around 120 jobs/s on the benchmark, and SQLite lock contention is the first limit.

- **Codebase inventory (2026-10-24):** `docs/CODEMAP.md` is generated from the code (`python scripts/gen_codemap.py`) and `tests/test_codemap_current.py` fails when it is stale. After changing a route, table, migration, environment variable, event, plan limit, permission, dashboard tab, test file or doc, regenerate it. `docs/CUSTOMER_SIDE_CARRYOVER.md` is the hand-written guide for wiring the customer site to the backend and must be updated whenever a customer-facing route, field or error changes.
- **Trust Center redesign (2026-10-26):** the page now explains the score (50% receipt integrity, 30% workers online, 20% platform health, the weights read from one place, `HealthService.TRUST_WEIGHTS`, so the page and the formula cannot drift), shows "--" and "No receipts yet" instead of a 100% that means nothing, separates **receipt signatures** ("Signatures valid") from **replica verification** (verified / disputed / awaiting, from the same numbers as the Overview), replaces the bar strip with a line chart (axis, hover value, dots where the score fell) and adds "What is affecting trust" listing the failing health checks and open problems with a link to where to fix each. This also settles the naming collision on this page. The history is in memory only (about 25 minutes, 500 samples, empty after a restart), and the page says so; persisting it needs a schema change and was not attempted. The `/trust-center` response gained `components`, `replica_verification`, `affecting` and `history_window`; its existing keys are unchanged.

## 2026-11-14: repeated commands, website gateway

- **Built:** a job whose command matches one of the organization's last 500 pending, running or completed jobs (whitespace ignored) is refused with 409 `duplicate_job` unless the request sends `confirm_rerun: true`. Failed and cancelled jobs never block. The website asks "Run this again?"; the SDK has `confirm_rerun=`. Tests that repeat commands on purpose send it by default (`tests/support/label_client.py`).
- **Not built, needs a design:** jobs must be a real runnable executable that cannot be faked (`python train` passes today even if `train` does not exist). The 2026-11-11 decision is attached work (uploaded through the website or CLI/SDK) with bare commands rejected; nothing of it exists yet.
- **Website:** the browser now calls the site's own `/api/v1` and `api/gateway.js` checks and forwards each request; set `GCON_BACKEND_URL` on Vercel. The backend then sees the gateway, not the visitor: confirm `GCON_TRUSTED_PROXY_IP_HEADER` is `X-Real-IP` (the gateway sets it) or login limiting counts every visitor as one.

## 2026-11-29: command-line tool

- **Built:** `cli/` (package `gcon-cli` 0.2.0, command `gcon`): `run`, `check`, `receipt`, `shadow`, and a GitHub Action (`cli/action.yml`). Versions 0.1 and 0.2 were both supplied; 0.2 contains everything in 0.1 plus `shadow` and the Action, so only 0.2 is kept. It is a client of the public API and changes nothing in `src/gcon` or `sdk/`.
- **Where it lives and why:** a folder in this repo next to `sdk/`, with its own `pyproject.toml` (Python 3.9+, `requests`, `PyYAML`), so it changes together with the API it calls. Not a separate repository for now; split it out only if it needs its own releases (PyPI, Marketplace). The Action is used as `YOUR-ORG/gcon-rebuild/cli@<full commit sha>`.
- **Tests:** 30 unit tests against a fake API (`cd cli && python -m unittest discover -s tests`). They are not part of `pytest tests/` and not run by CI. **Not verified:** it has not been run against the live API or the website gateway, and the GitHub Action has never run on a real runner. Try `gcon run --dry-run`, then one `echo` job, then `gcon shadow` on a harmless command.
- **Checked against the code (2026-11-29):** the fields and codes the CLI reads exist in `api_v1.py` and the coordinator (`client_reference`, `confirm_rerun`, 409 `duplicate_job`, 409 with `workers_needed`, `Idempotency-Key`, `receipt_id`, `assurance.level`, `output_hash`, `execution_proof.agreement`/`max_deviation`/`compared_fields`). `api/gateway.js` in gcon-web allows these paths and passes the `Idempotency-Key` header, so the CLI's default URL (the website) works through it.
- **Known limits:** `gcon shadow` can only match self-contained commands (GCON's copy has none of your files). The spec refuses `image`, `code`, `inputs`, `outputs`, `env`, `secrets` and `network` because the API cannot do them yet. The User-Agent header still says `gcon-cli/0.1`.
- **Depends on the open decision above:** when bare commands are rejected and work is attached through the website or CLI/SDK (2026-11-11), the CLI must gain that attach step, and its `echo hello` examples and the README quick start will stop working as written.

## 2026-11-30: code bundles (stage 1 of "use my repo")

- **Built:** a job is now a command run inside the customer's uploaded code. `POST /code-bundles` takes one zip (size cap; refuses path escape, symbolic links, encrypted or repeated entries, too many files, too much unpacked) and stores it per organization under its sha256 (`src/gcon/cluster/code_store.py`, no database table). `POST /jobs` requires `code_bundle`; a command with none, or a hash that is not the organization's own, is `400`. The duplicate check and the idempotency fingerprint include the bundle. The hash reaches the worker in `JobAssign.metadata_json` (no proto change for that). The worker pulls the bundle over its own connection (new RPC `PullCodeBundle`), checks the hash and the zip again, unpacks it into `/work`, installs `.gcon/wheels` offline if present, runs the command, uploads `/gcon_io/outputs` (new RPC `UploadOutputs`) **before** it reports the result, and the coordinator hashes the files itself. **Approved changes:** the two RPCs (proto and regenerated stubs), and two new signed receipt fields, `code_bundle_hash` and `output_files`, only on jobs that had a bundle. `GET /jobs/{id}/outputs` and `/outputs/{path}` serve files that the signed receipt lists. SDK: `upload_code_bundle()`, `submit_job(code_bundle=)`. CLI: `gcon run --code`, `--wheels`, `--out`. A GitHub token is never sent to a worker; the GitHub clone is stage 2.
- **Placeholders to confirm:** 50 MB per bundle, 200 MB unpacked, 10 000 files (`GCON_CODE_BUNDLE_MAX_BYTES`, `_MAX_UNPACKED_BYTES`, `_MAX_FILES`); 20 MB and 100 files of outputs per job (`GCON_JOB_OUTPUT_MAX_BYTES`, `_MAX_FILES`); `GCON_CODE_STORE_DIR` (default: a `files` folder in the data directory).
- **Decisions made while building (say if you disagree):** wheels travel as `.gcon/requirements.txt` plus `.gcon/wheels/` in the bundle and the CLI downloads them for `python 3.12` / `manylinux2014_x86_64` (the default worker image), not for the customer's machine; a worker on the subprocess backend refuses a bundle job; output files over the limit are left out and a note is added to the job's stderr rather than failing the job; the CLI leaves out `.git`, `__pycache__`, `*.pyc`, `.venv`, `venv`; outputs are downloaded only with `--out`; the duplicate guard compares the bundle too; the receipt detail (`GET /receipts/{id}`) shows the two new fields; the download route has no JSON schema, so `tests/api/test_openapi_contract.py` exempts it.
- **Tests:** new files under `tests/execution`, `tests/cluster`, `tests/transport`, `tests/api` (`test_code_bundle*.py`, `test_code_store.py`, `test_code_bundles_api.py`), `cli/tests/test_bundle.py`. `tests/conftest.py` gives every test its own `GCON_CODE_STORE_DIR`; `tests/support/label_client.py` uploads a tiny bundle for any `POST /jobs` that has none (like `confirm_rerun`); the SDK tests do the same through `upload_code_bundle`; `benchmarks/benchmark.py` uploads a bundle and calls the new routes. **Not verified:** no real container has run a bundle job (the docker command line and the unpack/upload path are tested with a stand-in for `docker run`); not run through the website gateway.
- **Breaks until fixed (not part of stage 1):** the website's Submit Job form (no upload step; `api/gateway.js` must also allow the new routes and a large raw body); `gcon shadow` (reports `not_comparable`) and the GitHub Action (`cli/action.yml`, no `--code` input); workflows still accept bare commands (`POST /workflows` was not changed); the README and CLI examples that used `echo hello` were rewritten. The CLI version is still 0.2.0 and the User-Agent still says 0.1.
- **Deferred:** no retention or clean-up of stored bundles or outputs; replicas' output files are recorded per receipt but not compared; the GitHub clone (stage 2).

### Follow-up, same day: the website (gcon-web)

- Uploads must be sent as `Content-Type: application/octet-stream`, not `application/zip`: Vercel hands a function a raw request body only for that type (checked in `@vercel/node`'s own body parser), so a zip sent as `application/zip` never reaches the gateway. The coordinator does not look at the type. SDK, CLI, benchmark, README and `docs/API.md` now use octet-stream. Through the website a bundle is limited to 4 MB (Vercel's own request limit is about 4.5 MB) and an output file larger than 4 MB cannot be returned; direct calls to the coordinator keep the 50 MB placeholder limit.
- gcon-web changes (separate repo): the gateway allows `POST /code-bundles` (zip signature, 4 MB, octet-stream only) and `GET /jobs/<id>/outputs/<up to 8 path parts>`; Submit Job takes a .zip and uploads it first; "Run sample job" uploads an embedded 139-byte zip and runs `python main.py`; the receipt view lists the code bundle hash and output files with a Download button that checks each file against the receipt's sha256; docs, help, API Keys example and `llms.txt` updated.

