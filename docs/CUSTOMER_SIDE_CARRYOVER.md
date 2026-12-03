# Customer-side carryover map

This records what was **removed from the internal staff dashboard UI**
when the control plane became aggregate-only, and **which backend route
each removed control called**.

Nothing in this document was deleted from the backend. Every route
listed below is still live, still registered, and still tested. The
removals were frontend-only, on the basis that this functionality
belongs to the customer-facing product rather than to internal staff
operations.

When the customer dashboard is built, this is the wiring list — the
work is building a UI against routes that already exist, not
re-implementing the routes.

---

## 1. Control Operations panel (removed from Overview)

The whole `#operations-panel` block, plus `setupOperationsPanel()` and
`populateOperationsSelectors()` in `dashboard.js`.

| Removed control | Backend route | Method |
|---|---|---|
| Pause Scheduler | `/cluster/scheduler/pause` | POST |
| Resume Scheduler | `/cluster/scheduler/resume` | POST |
| Refresh | `/cluster` | GET |
| Emergency Stop | `/cluster/emergency-stop` | POST |
| Drain Node | `/cluster/nodes/{node_id}/drain` | POST |
| Restart Worker | `/cluster/nodes/{node_id}/restart` | POST |
| Stop Worker | `/cluster/nodes/{node_id}/stop` | POST |
| Cancel Running Job | `/jobs/{job_id}/cancel` | POST |
| Clear Queue | `/cluster/queue/clear` | POST |
| Retry Failed Jobs | `/jobs/retry-failed` | POST |
| Clear Failed Jobs | `/jobs/clear-failed` | POST |
| Verify Receipts | `/receipts/verify-all` | POST |
| Export Logs | `/logs/export` | GET |
| Export Metrics | `/metrics/export` | GET |
| Snapshot Cluster | `/cluster/snapshot` | GET |
| Scale Up / Scale Down (`cc-scale-*`) | `/admin/scale-{up,down}` | POST |

Note: the Scale Up/Down controls still exist in the **Administration**
tab (`admin-scale-*`), which was left untouched. Only the duplicate
copies on the Overview were removed.

## 2. Executions tab (removed entirely)

Removed: `loadExecutionsTab`, `setupExecutionsTab`,
`renderExecutionsTable`, `renderExecutionSummaryTiles`,
`openExecutionDetail`, `buildLifecycleStepper`, and the
`#tab-executions` markup.

| Capability | Backend route |
|---|---|
| Paginated / filtered job list | `/jobs` (server-side pagination via `get_jobs_page`) |
| Per-job detail drawer | `/jobs/{job_id}` (`get_execution_detail`) |
| Per-client job list | `/management/organizations/{org_id}/jobs` |

`Coordinator.get_jobs_page()` already supports `status`, `search`,
`org_id`, `limit`, `offset` and queries the durable control-plane DB,
so a customer-facing job list does not need new backend work.

## 3. Receipts tab (removed entirely)

Removed: `loadReceiptsTab`, `setupReceiptsTab`, `renderReceiptCards`,
`renderReceiptSummaryTiles`, `openReceiptDetail` (191 lines), and the
`#tab-receipts` markup.

| Capability | Backend route |
|---|---|
| Paginated receipt list | `/receipts` |
| Receipt detail | `/receipts/{receipt_id}` (`get_receipt_detail`) |
| Bulk re-verification | `/receipts/verify-all` |

`get_receipt_detail()` still returns the full payload the removed
drawer rendered, including `stages`, `execution_proof`, `replicas`,
`policy` and `output`. This is the richest single endpoint for the
customer evidence view — it is the product surface.

## 4. Topology Map tab (removed entirely)

Removed: `loadTopology`, `buildTopologySvg` callers,
`buildTopologyLegend`, `openNodeTopologyDetail`,
`openCoordinatorTopologyDetail`, `attachTopologyHandlers`.

| Capability | Backend route |
|---|---|
| Topology graph data | `/topology` |

`buildTopologySvg()` itself was **kept** — the small Live Topology
preview on the Infra tab still uses it.

## 5. Analytics & History tab (removed entirely)

Removed: `loadAnalytics`, `renderBarChart`, `#tab-analytics` markup.
This was job history, which is customer-side.

| Capability | Backend route |
|---|---|
| Historical job/analytics data | `/analytics` |

## 6. Live Metrics tab (merged, not removed)

`loadMonitoring` and `#tab-monitoring` were removed, but the panels
that were not duplicated elsewhere (Avg CPU, Avg Memory, Node Health,
Storage Capacity) were folded into the merged **Infra** tab. The
Coordinator/Scheduler status panel was dropped as a genuine duplicate
— it is already shown in the header strip and on Overview.

## 7. Trust Center (trimmed to aggregate)

Kept as a tab, but these per-item sections were removed:

- Verification Failures list (per-receipt rows)
- Node Trust Status table (per-node rows)
- Verification Timeline (per-event rows)

Retained: the four aggregate metric cards, Trust Score History, and
the Signature Validation summary — all already aggregate.

The data behind the removed sections still arrives in the same
`/trust-center` payload (`verification_failures`, `node_trust`,
`verification_timeline`); only the rendering was removed.

---

## What changed in the backend (and why)

Two additive changes were made, both required for the pillars to show
real numbers rather than invented ones:

1. `PresentationLayer.get_dashboard_metrics()` now also returns
   `pending_jobs` and `cancelled_jobs`, counted in the same single
   loop that already produced running/completed/failed. Without this
   the Orchestrate pillar's "queued" figure would have to be derived
   by subtraction, which would silently fold cancelled jobs into
   "queued".

2. `Coordinator.get_policy_evaluation_counts()` (plus the
   `_record_policy_result()` helper and two running counters) provides
   the Assure pillar's compliant/exception totals. These are counted
   incrementally, matching the existing `_verified_receipt_count`
   pattern, because this payload is rebuilt on every websocket tick
   and scanning every receipt's `policy_report` per tick would be
   O(total receipts).

   **Known limitation, stated honestly:** `policy_report` is attached
   to an in-memory receipt and has no persisted column, so these
   counts are per-process and reset when the coordinator restarts.
   The method returns `evaluated` alongside the counts so the UI can
   tell "nothing evaluated yet" apart from "everything passed" —
   `renderPillars()` shows `--` rather than `0` in that case, so an
   empty counter is never displayed as a clean bill of health.
   Making these survive a restart requires a schema migration to
   persist policy results, which was **not** attempted here.

No route was deleted, renamed, or had its behaviour changed.

---

## Added 2026-10-24: workers, hosted fleet and leases

The map above is about what left the staff dashboard. This part is what the **customer** side now needs for
workers. Full behaviour is in `docs/WORKERS_AND_ENROLLMENT.md`. Everything marked "exists" is live and tested.

### 8. Hosted workers (leases): the customer wiring list

| Capability | Route (customer API key) | Status |
|---|---|---|
| See what my plan allows and what I hold | `GET /account/plan` -> `max_workers` (own workers; **0 = none, not unlimited**), `max_leased_workers` (**0 = none, not unlimited**), `leased_workers_held` (includes leases still ending or being cleaned) | exists |
| Request N hosted workers (all or none) | `POST /workers/leases` `{count}`; errors `400 bad_request`, `403 plan_limit`, `409 not_enough_workers` (with `available`) | exists |
| List my leases | `GET /workers/leases` (open and recently ended) | exists |
| Release one | `DELETE /workers/leases/{lease_id}` (finishes its running job, is cleaned, returns to the pool) | exists |
| See my workers, including leased ones | `GET /nodes`, `GET /nodes/{node_id}` (a hosted worker's `address` is null) | exists, see gaps |
| Enrollment attempts for one of my workers | `GET /nodes/{node_id}/enrollment-history` | exists |
| Submit a job or workflow | `POST /jobs`, `POST /workflows`: **new `409`** when I have no worker to run it (below) | exists |
| Is GCON's old shared pool on? | `GET /org/shared-pool` -> `enabled` (false unless staff turned the pool on in the dashboard; hide any pool UI while false) | exists |

Lease states for the UI: `active`, `ending` (finishing a running job), `sanitizing` (being cleaned), `ended` with
`end_reason` `customer_release` / `idle` / `staff_release` / `worker_lost`.

### 8.1 How the site should handle the submission `409` (no workers)

`POST /jobs` and `POST /workflows` return `409` when the organization has nothing that could run the job. Body:
`detail` (a sentence to show as is), `code` (`no_workers` or `not_enough_workers_to_verify`), `workers_have`,
`workers_needed`, `max_leased_workers`, `leased_workers_held`, `request_workers`.

| What the site does | When |
|---|---|
| Show `detail` and a **Request worker** button that calls `POST /workers/leases` `{count: workers_needed - workers_have}` and then re-submits | `request_workers` is not null (the plan has room) |
| Show `detail` with **Release a worker you do not need**, **Add your own worker**, **Upgrade plan** | `request_workers` is null and `max_leased_workers` > 0 (at the limit) |
| Show `detail` with **Add your own worker**, **Upgrade plan** | `request_workers` is null and `max_leased_workers` = 0 |
| Do not offer verification when the customer has fewer than 2 workers (use `workers_have`, i.e. count of own workers from `/nodes` plus active leases from `/workers/leases`); explain that it needs 2 | before submitting a job with `verify` |

Other submission errors keep their meaning: `400` an invalid request (shown before this check), `429` the concurrent-job
limit, `409` from `/workers/leases` is a different body (`not_enough_workers`, with `available`). Distinguish by `code`.
A lease is released automatically after it sits idle (60 minutes by default), so a customer returning after a day will
get this `409`; the site should say their worker was released for being idle, not that something broke.

### 9. Gaps: needed on the customer side, not available to customers today

| Gap | Today |
|---|---|
| Why my own worker is not taking jobs | The reasons (`connected`, `serves`, `blockers`, `can_run_customer_jobs`, `agent_version`, `outdated`, `sandboxed`) exist on the **staff** `/nodes` only. The customer `NodeOut` model omits them. |
| Create my own worker enrollment token | Staff only (`/management/enroll-tokens`). A customer who self-hosts must ask staff for a token. |
| Archive my own offline workers | Staff only (`/management/nodes/{id}/archive`). Offline workers keep counting against `max_workers` until staff archive them. |
| Notifications, incidents, event feed, audit log | The clear/dismiss controls added to the staff dashboard are staff-only. There is no customer notification feed. |
| Show the customer, before they submit, that they have no worker | The data exists (`/account/plan` and `GET /workers/leases` and `/nodes`); the site must use it, see 8.1 |

### 10. Backend changes since the map above (all additive unless stated)

- `PresentationLayer.get_dashboard_metrics()` returns a `verification` block (verified / disputed / unavailable /
  awaiting / not_requested). **"Verified" now means only that replicas of a job agreed.** A receipt's signature being
  intact is not verification; the customer UI must not label it so. Per job, the outcome is the `verification` field
  of `GET /jobs/{job_id}` (`agreed` / `disputed` / `unavailable`).
- Behaviour change (not a route): "idle" now means dispatchable (connected, not draining, not quarantined, not
  outdated; for hosted workers, under an active lease). `get_idle_nodes`, the idle count and the scheduler agree.
- Staff `GET /nodes` gained `connected`, `agent_version`, `outdated`, `sandboxed`, `shared_pool`, `serves`,
  `blockers`, `can_run_customer_jobs`, and the node summary gained `customer_ready`.
- `GET /account/plan` gained `max_workers`, `max_leased_workers`, `leased_workers_held`.
- Staff `GET /trust-center` gained `components` (the three parts of the trust score with weights, counts and, for
  a part with nothing to measure, a null rate), `replica_verification`, `affecting` (what is pulling trust down now)
  and `history_window`. Its existing keys are unchanged. This is a staff route; a customer-facing trust view should
  read the same ideas from the customer API, not from here.
- New tables: `fleet_nodes`, `worker_leases` (migration 18); `nodes.archived_at` (migration 17); `enroll_tokens.kind`.

### 11. Decisions made 2026-10-24 and their state

| Decision | State |
|---|---|
| Hosted workers are claimed by the customer (`POST /workers/leases`); no automatic assignment | built |
| The old shared pool is kept but off (it duplicates leases) | **built**: master switch on the staff dashboard (Administration, "Shared worker pool"), off by default, stored; flags and modes managed in the same panel |
| The Standard plan includes 1 hosted worker; Pro 4; Enterprise 20 (placeholders) | **built** (`max_leased_workers`) |
| A job with no worker to run it is refused with an error that says what to do | **built**: the `409` above |
| Verification needs 2 workers, so on Standard it needs the customer's own workers or a larger plan | **built**: `not_enough_workers_to_verify` |
| Standard `max_workers` (own workers) is 5 | placeholder: set to 0 if self-hosting should be a paid feature |
| The shared `GCON_ENROLL_TOKEN` (never expires, organization-less) | undecided; see `docs/WORKERS_AND_ENROLLMENT.md` section 12 |

### 12. Staff-dashboard controls that exist in the backend but have no button (checked 2026-10-25)

Method: every staff route listed in `docs/CODEMAP.md` was searched for in `static/js/dashboard.js` and the templates.
145 routes; the ones below have no caller. Most are **deliberate**: Round 7 removed per-node and per-job controls from
the staff console on purpose (incident response is not done from that UI; the routes were kept for the customer side).

| Route(s) | What it does | Why there is no button |
|---|---|---|
| `POST /cluster/nodes/{id}/drain`, `/stop`, `/restart`, `/clear-quarantine` | Operate one worker | Removed in Round 7 on purpose. The dashboard still **shows** draining and quarantined state. |
| `POST /cluster/emergency-stop`, `POST /cluster/queue/clear` | Cluster-wide stop; empty the queue | Removed in Round 7 on purpose |
| `POST /jobs/{id}/cancel`, `/jobs/{id}/retry`, `GET /jobs/{id}` | One job | Removed in Round 7 on purpose (per-job drill-in belongs to the customer side). The customer API already has cancel/retry/detail for a customer's own jobs. |
| `POST /jobs/retry-failed`, `/jobs/clear-failed`, `GET /jobs/status-counts` | Bulk failed-job actions | Removed in Round 7 with the job list |
| `POST /receipts/verify-all`, `GET /receipts-summary` | Re-check all receipts | Removed in Round 7 with the receipts tab |
| `GET /analytics`, `/artifacts`, `/cluster/snapshot`, `/hero-status`, `/system-metrics`, `/trust-history`, `/logs/export`, `/metrics/export`, `/management/search`, `/management/dashboard-cards` | Read-only data and exports | Data endpoints, not controls; the dashboard gets its numbers through the live feed instead |
| `POST /admin/scale-up`, `/admin/scale-down` | Scale workers | The buttons exist; they only work with a real cloud provisioner (explicitly left as is) |

Built since: shared pool switch, flags and modes (panel in Administration); lease history per hosted worker.

**One decision this raises:** hosted-fleet workers have Release, Clean and History on the dashboard but no Stop or
Drain. For a suspected compromised hosted worker the runbook is "release its lease, do not return it to the pool,
stop it", and stopping it is done outside the dashboard today. Adding Stop and Drain for hosted workers only would
reverse Round 7 for that one place; it needs an explicit yes.

---

## Wired in gcon-web, 2026-10-29

| Item from section 8 | Where on the site | State |
|---|---|---|
| Plan worker limits (`max_workers`, `max_leased_workers`, `leased_workers_held`) | Workers, "Workers on your plan" | wired |
| Request / list / release hosted workers | Workers, "GCON-hosted workers" | wired |
| Own workers (hosted ones left out of the list) | Workers, "Your own workers" | wired |
| Submission `409` (8.1): show `detail`, **Request N workers and submit** when `request_workers` is set, otherwise links to Workers and plan; says so when the last hosted worker was released for being idle | Submit job | wired |
| Workflow `409` | New workflow | shows `detail` plus a link to Workers (no request button) |
| `GET /org/shared-pool` | Dashboard, job page | only used to word "nothing can run this job"; `enabled: false` counts as off. The Workers page no longer shows pool mode |
| Verification is a plan feature (`verification` in `GET /account/plan`; Standard off, Pro and Enterprise on) | Submit job locks "Run and verify" with a note when it is off; Account plan shows the row; a verified job from a plan without it is refused with `400` | wired |
| Verification with fewer than 2 workers | Submit job shows a note when "Run and verify" is picked and you have fewer than 2 workers; the option is not hidden because the site cannot see archived workers. The backend 409 is still the final check | wired (soft) |
| `GET /enroll/ca`, run_worker command | removed from Workers: tokens are staff-issued, so the page now says to contact GCON | removed |
| `GET /nodes/{id}/enrollment-history`, `/cluster`, `/metrics`, `/artifacts` | no caller on the site | not wired, no screen asked for |
| Hosted-worker calls in the Python SDK | `list_worker_leases()`, `request_workers(count)`, `release_worker(lease_id)` | added |
| Plan fee and included usage (`monthly_fee_cents`, `included_usage_cents` in `GET /account/plan`; staff edit both per plan on the Plans screen) | Account plan rows; the usage preview and each invoice show a "<Plan> plan, monthly fee" line and an "Included usage" credit that only offsets usage. No fee for the month a customer joins, and none for a period that is not one whole calendar month | wired |
| Invoices are issued by hand (`GCON_PAYMENT_PROVIDER` unset or `manual`): Finalize makes an invoice `open`; staff Mark paid records the reference and makes it `paid` | Customer Billing shows Open, then Paid | wired |
| Stripe-hosted invoices (`GCON_PAYMENT_PROVIDER=stripe`): an `open` or `failed` invoice carries `hosted_invoice_url` in `GET /billing/invoices` and `GET /billing/invoices/{id}`; it turns `paid` by itself when Stripe confirms | A **Pay** button opening `hosted_invoice_url` for `open` and `failed` invoices that have one; no button for `paid`, `void` or when the value is `null` | not wired (gcon-web) |

## Queued jobs: `waiting_reason` (2026-11-14)

`GET /jobs` and `GET /jobs/{id}` return `waiting_reason` (string or null). It is set only while `status` is `pending` and says why the job has not started, for example that no worker is available. Show it under the "waiting for a worker" state. If the operator sets `GCON_QUEUE_TIMEOUT_SECONDS`, a job that waits too long becomes `failed` and `error` says that no worker became available.

## Code bundles and output files (2026-11-30)

`POST /jobs` now **requires** `code_bundle`: the sha256 returned by `POST /code-bundles` (body: one zip file, `Content-Type: application/octet-stream`, the only raw body type Vercel passes to the gateway, response `{code_bundle, size, files}`). A job with no `code_bundle`, or one that is not the organization's own, is `400`; a zip the server refuses (path escape, symbolic link, too many files, too large unpacked) is `400`, and one over the size limit is `413`. The website's Submit Job form must add this upload step or every submission fails. Wording the customer should see: "A job runs your command inside the code you upload." The command runs in `/work`; the container has no network.

When a job ends, files it wrote to `/gcon_io/outputs` are listed by `GET /jobs/{id}/outputs` (`[{path, sha256, size}]`) and downloaded with `GET /jobs/{id}/outputs/{path}` (raw bytes; `404` for another organization's job). The signed receipt's `proof` gains `code_bundle_hash` and `output_files` (absent on older receipts). The duplicate check (409 `duplicate_job`) and `Idempotency-Key` now take the bundle into account, so the same command over edited code is not a duplicate. `api/gateway.js` must allow `POST /code-bundles` (a raw body, up to the bundle limit; Vercel's default body limit is smaller) and `GET /jobs/{id}/outputs...`.

## Code from GitHub (2026-12-02)

`POST /jobs` accepts `github: "owner/repo@ref"` **instead of** `code_bundle` (both, or neither, is `400`). The coordinator fetches the commit itself, so the website uploads nothing for this path and the 4 MB gateway limit does not apply to it; a submit can take several seconds. Response and `GET /jobs/{id}` gain `source: {type, repo, ref, commit}` (null for uploaded bundles). Errors to show as they are: `400` (not found / private and the token cannot read it / bad ref / too large), `502` (GitHub unreachable), `504` (too slow), `503` (busy, or not available on this deployment); no job is created. Token routes: `GET|PUT|DELETE /github-token` (write-only: `{configured, updated_at}`; `PUT {token}`). **Wired in gcon-web:** `github-token` is in the gateway's `AREAS`; Settings, Security tab has a "GitHub access" card (status, save/replace, delete; the field is cleared after saving and the token is never shown again). The receipt's `proof` gains `source_commit` (always, full SHA) and `source_repo` (only if the job was submitted with `include_repo_in_receipt: true`) for GitHub jobs; absent otherwise, never null. **Wired (2026-12-02, with the stage 1 website follow-up rebuilt):** Submit Job has a "Your code" choice (a zip uploaded first, or a GitHub repository with the "put the repository's name in the receipt" box); the receipt view shows the code bundle hash, the commit and (if opted in) the repository, plus the output files with hash-checked downloads; the docs, help, API Keys example, landing page and `llms.txt` describe all of it. **Not wired:** a "Connect GitHub" button (the token is pasted in Settings, Security). Details: `docs/GITHUB_SOURCE.md`.

## Repeated commands (2026-11-14)

`POST /jobs` returns 409 with `code: "duplicate_job"`, `existing_job_id` and `existing_status` when the same command is already pending, running or completed. Ask the customer; to run it again send the same body with `confirm_rerun: true`.
