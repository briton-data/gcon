"""
Versioned migrations for GCON's control-plane database.

Each `Migration` is applied at most once (tracked in
`schema_migrations`, see `db.py`), in ascending `version` order,
inside its own transaction. To change the schema in the future, add
a new `Migration` to `MIGRATIONS` with the next version number —
never edit a migration that has already shipped, and never reorder
this list.

Every statement here is portable SQL (see the dialect notes in
`db.py`); the only engine-specific fragment is the `{{PK}}` token,
expanded by `render_migration_sql()` per dialect.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    up_sql: List[str] = field(default_factory=list)


MIGRATIONS: List[Migration] = [
    Migration(
        version=1,
        name="initial_control_plane_schema",
        up_sql=[
            # -------------------------------------------------- nodes
            """
            CREATE TABLE nodes (
                node_id             TEXT PRIMARY KEY,
                hostname            TEXT NOT NULL,
                status              TEXT NOT NULL DEFAULT 'unknown',
                transport_endpoint  TEXT,
                agent_version       TEXT,
                auth_fingerprint    TEXT,
                registered_at       TEXT NOT NULL,
                last_seen_at        TEXT,
                draining            INTEGER NOT NULL DEFAULT 0,
                metadata_json       TEXT,
                UNIQUE (auth_fingerprint)
            )
            """,
            "CREATE INDEX idx_nodes_status ON nodes (status)",
            "CREATE INDEX idx_nodes_last_seen ON nodes (last_seen_at)",
            # ---------------------------------------- node_capabilities
            """
            CREATE TABLE node_capabilities (
                capability_id     TEXT PRIMARY KEY,
                node_id           TEXT NOT NULL REFERENCES nodes (node_id) ON DELETE CASCADE,
                capability_key    TEXT NOT NULL,
                capability_value  TEXT NOT NULL,
                updated_at        TEXT NOT NULL,
                UNIQUE (node_id, capability_key)
            )
            """,
            "CREATE INDEX idx_node_capabilities_node ON node_capabilities (node_id)",
            # -------------------------------------------------- jobs
            """
            CREATE TABLE jobs (
                job_id           TEXT PRIMARY KEY,
                command          TEXT NOT NULL,
                status           TEXT NOT NULL DEFAULT 'pending',
                priority         INTEGER NOT NULL DEFAULT 0,
                workflow_id      TEXT,
                created_by       TEXT,
                timeout_seconds  INTEGER,
                submitted_at     TEXT NOT NULL,
                completed_at     TEXT,
                result_json      TEXT
            )
            """,
            "CREATE INDEX idx_jobs_status ON jobs (status)",
            "CREATE INDEX idx_jobs_workflow ON jobs (workflow_id)",
            "CREATE INDEX idx_jobs_submitted_at ON jobs (submitted_at)",
            # ----------------------------------------------- job_attempts
            """
            CREATE TABLE job_attempts (
                attempt_id          TEXT PRIMARY KEY,
                job_id              TEXT NOT NULL REFERENCES jobs (job_id) ON DELETE CASCADE,
                node_id             TEXT REFERENCES nodes (node_id) ON DELETE SET NULL,
                attempt_number      INTEGER NOT NULL,
                status              TEXT NOT NULL DEFAULT 'dispatched',
                request_message_id  TEXT,
                dispatched_at       TEXT NOT NULL,
                completed_at        TEXT,
                error               TEXT,
                UNIQUE (job_id, attempt_number),
                UNIQUE (request_message_id)
            )
            """,
            "CREATE INDEX idx_job_attempts_node ON job_attempts (node_id)",
            "CREATE INDEX idx_job_attempts_status ON job_attempts (status)",
            "CREATE INDEX idx_job_attempts_job ON job_attempts (job_id)",
            # -------------------------------------------------- receipts
            """
            CREATE TABLE receipts (
                receipt_id    TEXT PRIMARY KEY,
                job_id        TEXT NOT NULL REFERENCES jobs (job_id) ON DELETE CASCADE,
                attempt_id    TEXT REFERENCES job_attempts (attempt_id) ON DELETE SET NULL,
                node_id       TEXT REFERENCES nodes (node_id) ON DELETE SET NULL,
                receipt_hash  TEXT NOT NULL,
                signature     TEXT,
                payload_json  TEXT NOT NULL,
                uploaded_at   TEXT NOT NULL,
                verified      INTEGER NOT NULL DEFAULT 0,
                UNIQUE (receipt_hash)
            )
            """,
            "CREATE INDEX idx_receipts_job ON receipts (job_id)",
            "CREATE INDEX idx_receipts_node ON receipts (node_id)",
            # ------------------------------------------------- heartbeats
            """
            CREATE TABLE heartbeats (
                id             {{PK}},
                node_id        TEXT NOT NULL REFERENCES nodes (node_id) ON DELETE CASCADE,
                sequence       INTEGER NOT NULL,
                status         TEXT NOT NULL,
                cpu_percent    REAL,
                memory_percent REAL,
                running_jobs   INTEGER,
                received_at    TEXT NOT NULL,
                UNIQUE (node_id, sequence)
            )
            """,
            "CREATE INDEX idx_heartbeats_node_time ON heartbeats (node_id, received_at)",
            # ---------------------------------------------- cluster_events
            """
            CREATE TABLE cluster_events (
                id           {{PK}},
                event_type   TEXT NOT NULL,
                node_id      TEXT REFERENCES nodes (node_id) ON DELETE SET NULL,
                job_id       TEXT REFERENCES jobs (job_id) ON DELETE SET NULL,
                payload_json TEXT,
                created_at   TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_cluster_events_type_time ON cluster_events (event_type, created_at)",
            "CREATE INDEX idx_cluster_events_node ON cluster_events (node_id)",
            # --------------------------------------------- execution_logs
            """
            CREATE TABLE execution_logs (
                id          {{PK}},
                job_id      TEXT NOT NULL REFERENCES jobs (job_id) ON DELETE CASCADE,
                attempt_id  TEXT REFERENCES job_attempts (attempt_id) ON DELETE CASCADE,
                node_id     TEXT REFERENCES nodes (node_id) ON DELETE SET NULL,
                stream      TEXT NOT NULL DEFAULT 'stdout',
                sequence    INTEGER NOT NULL,
                content     TEXT NOT NULL,
                logged_at   TEXT NOT NULL,
                UNIQUE (attempt_id, stream, sequence)
            )
            """,
            "CREATE INDEX idx_execution_logs_job ON execution_logs (job_id)",
            "CREATE INDEX idx_execution_logs_attempt ON execution_logs (attempt_id)",
            # -------------------------------------------------- settings
            """
            CREATE TABLE settings (
                key         TEXT PRIMARY KEY,
                value       TEXT NOT NULL,
                updated_at  TEXT NOT NULL,
                updated_by  TEXT
            )
            """,
        ],
    ),
    Migration(
        version=2,
        name="add_org_id_to_nodes_and_jobs",
        up_sql=[
            # Dedicated-node multi-tenancy: which company a node belongs
            # to (set at agent registration, see AgentDaemon/run_worker.py
            # --org-id and grpc_transport.py's Register handler) and
            # which company a job was submitted for (set at submission
            # time, derived from the submitting API key's owner's
            # organization -- see api_v1.py's submit_job route).
            # NULL is a legitimate value: pre-migration rows, and any
            # node/job that genuinely isn't associated with a company
            # (e.g. local dev clusters), aren't backfilled or guessed at.
            "ALTER TABLE nodes ADD COLUMN org_id TEXT",
            "CREATE INDEX idx_nodes_org ON nodes (org_id)",
            "ALTER TABLE jobs ADD COLUMN org_id TEXT",
            "CREATE INDEX idx_jobs_org ON jobs (org_id)",
        ],
    ),
    Migration(
        version=3,
        name="billing_staking_webhooks_ha_retention",
        up_sql=[
            # ------------------------------------------------- billing
            # Invoices are generated from get_org_usage_summary() metering
            # data (see gcon.billing.invoicing) -- this table stores the
            # generated line items and status, not a payment integration
            # itself. No card/bank data ever lands here; a real charge is
            # made (or not) via gcon.billing.providers.PaymentProvider,
            # referenced by provider + provider_charge_id once attempted.
            """
            CREATE TABLE invoices (
                invoice_id          TEXT PRIMARY KEY,
                org_id              TEXT NOT NULL,
                period_start        TEXT NOT NULL,
                period_end          TEXT NOT NULL,
                currency            TEXT NOT NULL DEFAULT 'usd',
                amount_cents        INTEGER NOT NULL DEFAULT 0,
                status              TEXT NOT NULL DEFAULT 'draft',
                provider            TEXT,
                provider_charge_id  TEXT,
                provider_error      TEXT,
                created_at          TEXT NOT NULL,
                finalized_at        TEXT,
                paid_at             TEXT,
                UNIQUE (org_id, period_start, period_end)
            )
            """,
            "CREATE INDEX idx_invoices_org ON invoices (org_id)",
            "CREATE INDEX idx_invoices_status ON invoices (status)",
            """
            CREATE TABLE invoice_line_items (
                line_item_id   TEXT PRIMARY KEY,
                invoice_id     TEXT NOT NULL REFERENCES invoices (invoice_id) ON DELETE CASCADE,
                description    TEXT NOT NULL,
                quantity       REAL NOT NULL,
                unit           TEXT NOT NULL,
                unit_price_cents INTEGER NOT NULL,
                amount_cents   INTEGER NOT NULL
            )
            """,
            "CREATE INDEX idx_invoice_line_items_invoice ON invoice_line_items (invoice_id)",
            # ------------------------------------------------- staking
            # One bonded-deposit ledger row per node. Balances are GCON's
            # own accounting units (see gcon.execution.staking module
            # docstring) -- there is no on-chain token here, this is the
            # scaffolding a real bonded-stake system would sit behind.
            """
            CREATE TABLE node_stakes (
                node_id              TEXT PRIMARY KEY REFERENCES nodes (node_id) ON DELETE CASCADE,
                bonded_amount        INTEGER NOT NULL DEFAULT 0,
                unbonding_amount     INTEGER NOT NULL DEFAULT 0,
                unbonding_release_at TEXT,
                slashed_total        INTEGER NOT NULL DEFAULT 0,
                updated_at           TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE stake_events (
                event_id     TEXT PRIMARY KEY,
                node_id      TEXT NOT NULL,
                event_type   TEXT NOT NULL,
                amount       INTEGER NOT NULL,
                reason       TEXT,
                job_id       TEXT,
                receipt_id   TEXT,
                created_at   TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_stake_events_node ON stake_events (node_id)",
            "CREATE INDEX idx_stake_events_type ON stake_events (event_type)",
            # ------------------------------------------------- webhooks
            """
            CREATE TABLE webhook_subscriptions (
                subscription_id  TEXT PRIMARY KEY,
                org_id           TEXT NOT NULL,
                url              TEXT NOT NULL,
                secret           TEXT NOT NULL,
                event_types_json TEXT NOT NULL,
                active           INTEGER NOT NULL DEFAULT 1,
                created_at       TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_webhook_subscriptions_org ON webhook_subscriptions (org_id)",
            """
            CREATE TABLE webhook_deliveries (
                delivery_id      TEXT PRIMARY KEY,
                subscription_id  TEXT REFERENCES webhook_subscriptions (subscription_id) ON DELETE CASCADE,
                org_id           TEXT,
                url              TEXT NOT NULL,
                secret           TEXT NOT NULL,
                job_id           TEXT,
                event_type       TEXT NOT NULL,
                payload_json     TEXT NOT NULL,
                status           TEXT NOT NULL DEFAULT 'pending',
                attempt_count    INTEGER NOT NULL DEFAULT 0,
                response_code    INTEGER,
                last_error       TEXT,
                created_at       TEXT NOT NULL,
                last_attempt_at  TEXT,
                next_attempt_at  TEXT
            )
            """,
            "CREATE INDEX idx_webhook_deliveries_status ON webhook_deliveries (status)",
            "CREATE INDEX idx_webhook_deliveries_subscription ON webhook_deliveries (subscription_id)",
            # A job can also register a one-off callback URL at submit
            # time without a standing subscription (the common case for
            # a single batch of jobs) -- see JobSubmitRequest.callback_url.
            "ALTER TABLE jobs ADD COLUMN callback_url TEXT",
            # --------------------------------------------- HA / failover
            # Single shared row per lease name, contended by every
            # coordinator process pointed at this same control-plane DB.
            # SQLite's own locking (a write takes the one process-level
            # RLock plus the file lock) makes acquisition atomic without
            # needing a separate distributed-lock service. See
            # gcon.cluster.leader_election.
            """
            CREATE TABLE coordinator_leases (
                lease_name   TEXT PRIMARY KEY,
                holder_id    TEXT NOT NULL,
                term         INTEGER NOT NULL DEFAULT 0,
                acquired_at  TEXT NOT NULL,
                expires_at   TEXT NOT NULL,
                updated_at   TEXT NOT NULL
            )
            """,
        ],
    ),
    Migration(
        version=4,
        name="receipt_verification_and_uploaded_at_indexes",
        up_sql=[
            # The `verified` column has existed since the initial
            # schema but was never actually written by anything --
            # ReceiptRepository.mark_verified() had no caller, so it
            # always sat at its DEFAULT 0. Coordinator._commit_receipt_
            # verification now persists real results into it (see that
            # method), which is what makes the two indexes below useful
            # for real server-side filtering (WHERE verified = ?)
            # instead of always false-negative-matching every row.
            "CREATE INDEX idx_receipts_verified ON receipts (verified)",
            # Backs ORDER BY uploaded_at DESC LIMIT ? OFFSET ? --
            # ReceiptRepository.search_paginated's primary access
            # pattern, and list_recent's before it.
            "CREATE INDEX idx_receipts_uploaded_at ON receipts (uploaded_at)",
        ],
    ),
    Migration(
        version=5,
        name="org_scoped_enroll_tokens",
        up_sql=[
            # Per-org bootstrap secrets for the Enroll RPC (see
            # transport/grpc_transport.py and
            # persistence/repositories/enroll_tokens.py). Replaces the
            # single shared GCON_ENROLL_TOKEN env var as the source of
            # truth for which org a newly-enrolling worker belongs to.
            # token_hash only -- the plaintext token is never stored,
            # only returned once at creation time (see
            # EnrollTokenRepository.create_token). revoked_at NULL
            # means active; a token is never deleted outright so
            # audit history of who could once enroll survives revocation.
            """
            CREATE TABLE enroll_tokens (
                token_id     TEXT PRIMARY KEY,
                org_id       TEXT NOT NULL,
                token_hash   TEXT NOT NULL,
                label        TEXT,
                created_at   TEXT NOT NULL,
                revoked_at   TEXT,
                UNIQUE (token_hash)
            )
            """,
            "CREATE INDEX idx_enroll_tokens_org ON enroll_tokens (org_id)",
        ],
    ),
    Migration(
        version=6,
        name="telemetry_events",
        up_sql=[
            # Job-lifecycle trace stream -- distinct from the existing
            # cluster_events table (transport/connection-level events
            # only, see grpc_transport.py) and from event_types.py's
            # in-memory notification bus (dashboard alerts like
            # POLICY_VIOLATION/EXECUTION_DISPUTED). This is the fuller
            # "what happened to this job, in order, across every stage"
            # record: trace_id is minted once at submit_job() and
            # threaded through assign_job -> dispatch -> _run_job/
            # _run_replicated_job -> create_receipt -> validate_proof,
            # so a job's whole lifecycle is one queryable trace instead
            # of scattered log lines (see gcon.telemetry.TelemetryEvent).
            # High-volume/append-only, hence {{PK}} like heartbeats/
            # cluster_events/execution_logs above, not an
            # application-generated TEXT id.
            """
            CREATE TABLE telemetry_events (
                id           {{PK}},
                event_id     TEXT NOT NULL,
                trace_id     TEXT NOT NULL,
                job_id       TEXT REFERENCES jobs (job_id) ON DELETE SET NULL,
                node_id      TEXT REFERENCES nodes (node_id) ON DELETE SET NULL,
                event_type   TEXT NOT NULL,
                level        TEXT NOT NULL DEFAULT 'INFO',
                payload_json TEXT,
                created_at   TEXT NOT NULL,
                UNIQUE (event_id)
            )
            """,
            "CREATE INDEX idx_telemetry_events_trace ON telemetry_events (trace_id, created_at)",
            "CREATE INDEX idx_telemetry_events_job ON telemetry_events (job_id, created_at)",
            "CREATE INDEX idx_telemetry_events_node ON telemetry_events (node_id, created_at)",
            "CREATE INDEX idx_telemetry_events_type_time ON telemetry_events (event_type, created_at)",
        ],
    ),
    Migration(
        version=7,
        name="node_enrollment_audit",
        up_sql=[
            # Durable "who/where brought this worker online" audit
            # trail. Deliberately its own table, NOT extra columns on
            # `nodes` and NOT a row in `cluster_events`/
            # `telemetry_events`: those two both FK-reference
            # nodes(node_id), which doesn't exist yet at Enroll() time
            # (a node's row is only created later, at Register() -- see
            # grpc_transport.py). node_id here is a plain TEXT column
            # for that reason, not a foreign key.
            #
            # Before this, grpc_transport.py's Enroll() handler already
            # *knew* the presented enroll_token and the caller's real
            # source IP (context.peer()) -- see the Enroll RPC's own
            # logger.info() call -- but only ever put them in a log
            # line, never anywhere durable/queryable. An operator
            # asking "which credential and which IP actually brought
            # this worker online" had no way to answer that once the
            # log line scrolled past or rotated out.
            #
            # Append-only / one row per enrollment attempt (not one row
            # per node_id) on purpose, same audit philosophy as
            # enroll_tokens' own revoked-not-deleted rows: a node that
            # gets re-enrolled (new cert after rotation, moved to a new
            # host, etc.) keeps its full enrollment history instead of
            # overwriting the only record of the first one.
            # enroll_token_id is nullable because the legacy single
            # shared GCON_ENROLL_TOKEN dev/fallback path (see Enroll())
            # has no per-org token row to point to. accepted/reason
            # also capture REJECTED enrollment attempts (bad/unknown
            # token), which is itself useful security signal that
            # previously wasn't even reaching the log line above.
            """
            CREATE TABLE node_enrollment_audit (
                id               {{PK}},
                node_id          TEXT NOT NULL,
                org_id           TEXT,
                enroll_token_id  TEXT,
                source_ip        TEXT,
                accepted         INTEGER NOT NULL,
                reason           TEXT,
                created_at       TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_node_enrollment_audit_node ON node_enrollment_audit (node_id, created_at)",
        ],
    ),
    Migration(
        version=8,
        name="job_submission_idempotency_keys",
        up_sql=[
            # Durable API-level idempotency for POST /jobs. Before
            # this, a client retrying a submission after a dropped
            # response (or any other ambiguous-outcome situation) had
            # no way to safely retry with an Idempotency-Key and get
            # back the SAME job rather than risk creating a second
            # one -- job_id uniqueness alone doesn't cover this: a
            # client that generates a fresh job_id per retry attempt
            # (a very ordinary thing to do) sails right past the
            # existing "job_id already exists" check in submit_job.
            # Deliberately its own small table rather than a column on
            # `jobs`, since a job has at most one idempotency key but
            # an idempotency key can only ever resolve to one job --
            # the natural direction for the lookup this exists to
            # serve (key -> job_id) is the table's own primary key.
            # Scoped by (org_id, idempotency_key) rather than the key
            # alone: two different orgs' clients could coincidentally
            # pick the same key string, and API keys are already
            # org-scoped, so nothing stops that from happening in the
            # wild.
            """
            CREATE TABLE job_submission_idempotency_keys (
                org_id           TEXT NOT NULL DEFAULT '',
                idempotency_key  TEXT NOT NULL,
                job_id           TEXT NOT NULL REFERENCES jobs (job_id) ON DELETE CASCADE,
                created_at       TEXT NOT NULL,
                PRIMARY KEY (org_id, idempotency_key)
            )
            """,
        ],
    ),
    Migration(
        version=9,
        name="node_ed25519_public_key",
        up_sql=[
            # This node's own Ed25519 public key, as registered at
            # Register() time (see RegisterRequest.
            # ed25519_public_key_pem and gcon.execution.
            # worker_identity) -- what lets a receipt's
            # worker_attestation block be independently verified
            # later, against the specific key that was on file when
            # the attestation was made, not whatever key (if any) the
            # node happens to present today. NULL for a node that
            # hasn't registered one (older agent build, or a
            # transport with no per-node identity at all) -- real,
            # not an error; that node's receipts simply carry no
            # worker_attestation block.
            "ALTER TABLE nodes ADD COLUMN ed25519_public_key TEXT",
        ],
    ),
    Migration(
        version=10,
        name="observability_history_and_incidents",
        up_sql=[
            # One row per sampling tick: the control plane's own
            # aggregate state (queue depth, running/failed counts,
            # worker counts, DB write latency, ...) as a JSON blob.
            # Without this every dashboard number is point-in-time and
            # "what was the queue depth two hours ago?" is unanswerable.
            # A blob (not a column per metric) so adding a metric later
            # never needs a migration; the few fields queried by range
            # are all read back through taken_at.
            """
            CREATE TABLE metric_snapshots (
                snapshot_id  TEXT PRIMARY KEY,
                taken_at     TEXT NOT NULL,
                data_json    TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_metric_snapshots_taken_at ON metric_snapshots (taken_at)",
            # One row per incident (a rule firing for a subject), with
            # first/last seen and a resolved state -- so "current
            # operational problems" survive a restart and resolved ones
            # stay visible as history.
            """
            CREATE TABLE incidents (
                incident_id  TEXT PRIMARY KEY,
                rule         TEXT NOT NULL,
                subject      TEXT NOT NULL,
                severity     TEXT NOT NULL,
                title        TEXT NOT NULL,
                status       TEXT NOT NULL DEFAULT 'open',
                first_seen   TEXT NOT NULL,
                last_seen    TEXT NOT NULL,
                resolved_at  TEXT,
                detail_json  TEXT
            )
            """,
            "CREATE INDEX idx_incidents_status ON incidents (status)",
            "CREATE INDEX idx_incidents_rule_subject ON incidents (rule, subject)",
        ],
    ),
    Migration(
        version=11,
        name="incident_ownership",
        up_sql=[
            # Who on the staff has taken an incident, and when. NULL
            # means unowned. open_incident() only refreshes last_seen/
            # severity/title/detail on an existing open row, so an
            # owner survives every sampling tick until it is released
            # or the incident resolves.
            "ALTER TABLE incidents ADD COLUMN owner TEXT",
            "ALTER TABLE incidents ADD COLUMN owner_at TEXT",
        ],
    ),
    Migration(
        version=12,
        name="workflows",
        up_sql=[
            # Durable workflow (DAG) definitions and runtime state, so a
            # coordinator restart no longer orphans in-flight workflows.
            # definition_json = jobs + dependencies; state_json = per-job
            # state (PENDING/READY/RUNNING/COMPLETED/FAILED/CANCELLED/BLOCKED).
            """
            CREATE TABLE workflows (
                workflow_id      TEXT PRIMARY KEY,
                name             TEXT,
                org_id           TEXT,
                created_by       TEXT,
                status           TEXT NOT NULL,
                definition_json  TEXT NOT NULL,
                state_json       TEXT NOT NULL,
                created_at       TEXT NOT NULL,
                updated_at       TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_workflows_org ON workflows (org_id)",
        ],
    ),
    Migration(
        version=13,
        name="job_client_reference_and_idempotency_fingerprint",
        up_sql=[
            # `job_id` is now minted by GCON for every job submitted through
            # the public API; the customer's own label for a job lives here
            # instead. It is a correlation tag only -- never a key: it is
            # not unique, not looked up across organizations, and nothing in
            # GCON dispatches, signs or authorises on it.
            "ALTER TABLE jobs ADD COLUMN client_reference TEXT",
            "CREATE INDEX idx_jobs_org_client_reference ON jobs (org_id, client_reference)",
            # SHA-256 of the request an Idempotency-Key was first used with,
            # so the same key re-used for a DIFFERENT request is refused
            # instead of silently returning an unrelated job. NULL for rows
            # written before this migration (those skip the comparison).
            "ALTER TABLE job_submission_idempotency_keys ADD COLUMN request_hash TEXT",
        ],
    ),
    Migration(
        version=14,
        name="org_shared_pool_settings",
        up_sql=[
            # One row per organization that has chosen a shared-pool mode
            # (see OrgPoolSettingsRepository). No row means the default.
            # Deliberately its own table: it is a tenancy decision made by
            # the customer, not a property of the organization record, and
            # the scheduler reads it on every dispatch.
            """
            CREATE TABLE org_pool_settings (
                org_id TEXT PRIMARY KEY,
                mode TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            # Which workers the operator has explicitly put in the shared
            # pool. A worker is never in the pool just because it has no org.
            """
            CREATE TABLE shared_pool_nodes (
                node_id TEXT PRIMARY KEY,
                added_by TEXT NOT NULL,
                added_at TEXT NOT NULL
            )
            """,
        ],
    ),
    Migration(
        version=15,
        name="enroll_token_expiry_and_use_limit",
        up_sql=[
            # Both optional: NULL means "no limit", which is what every
            # existing token keeps. No default is chosen here -- the caller
            # that mints a token decides.
            "ALTER TABLE enroll_tokens ADD COLUMN expires_at TEXT",
            "ALTER TABLE enroll_tokens ADD COLUMN max_uses INTEGER",
            "ALTER TABLE enroll_tokens ADD COLUMN uses INTEGER NOT NULL DEFAULT 0",
        ],
    ),
    Migration(
        version=16,
        name="invoice_line_item_exact_price_and_order",
        up_sql=[
            # unit_price_cents was declared INTEGER, but prices are fractions of a cent (0.05 per GPU-second).
            # SQLite stores the fraction anyway; PostgreSQL rounds it to 0. The exact price now has its own
            # DOUBLE PRECISION column (the legacy column keeps a rounded value and is read only for rows
            # written before this migration).
            "ALTER TABLE invoice_line_items ADD COLUMN unit_price DOUBLE PRECISION",
            # Line items used to be ordered by SQLite's rowid, which PostgreSQL does not have. Rows written
            # before this migration keep NULL here and are read in storage order, exactly as before.
            "ALTER TABLE invoice_line_items ADD COLUMN position INTEGER",
        ],
    ),
    Migration(
        version=17,
        name="node_archived_at",
        up_sql=[
            # A worker staff have archived (gone for good, or deregistered): hidden from the dashboard and no
            # longer counted against its organization's worker cap. The row itself stays, because receipts and
            # job attempts still point at it. NULL = active. A worker that reconnects clears it.
            "ALTER TABLE nodes ADD COLUMN archived_at TEXT",
        ],
    ),
    Migration(
        version=18,
        name="hosted_fleet_and_worker_leases",
        up_sql=[
            # Enrollment tokens come in two kinds. 'org' (every token so far) enrolls a worker into ONE
            # organization. 'fleet' is an operator-only token that enrolls a GCON-hosted worker into no
            # organization at all; such a worker then serves a customer only while that customer holds a lease on it.
            "ALTER TABLE enroll_tokens ADD COLUMN kind TEXT NOT NULL DEFAULT 'org'",
            # The hosted fleet: workers GCON itself runs. Membership is recorded when a worker enrolls with a fleet
            # token, never declared by the worker. `held_reason` keeps a worker out of leasing until it has been
            # cleaned (it was lost while leased, or its last clean-up failed). `sanitizing_since`/`sanitize_ref`
            # track a clean-up that has been asked for and not yet answered.
            """
            CREATE TABLE fleet_nodes (
                node_id          TEXT PRIMARY KEY,
                enrolled_at      TEXT NOT NULL,
                enroll_token_id  TEXT,
                held_reason      TEXT,
                held_at          TEXT,
                sanitizing_since TEXT,
                sanitize_ref     TEXT
            )
            """,
            # A customer's exclusive hold on one hosted worker. States: active (the customer's jobs run on it),
            # ending (no new jobs; waiting for the running one to finish), sanitizing (the worker is being cleaned),
            # ended (finished; the worker is back in the pool, or held if the clean-up did not succeed).
            # Rows are never deleted: this is the record of which customer had which worker, and when.
            """
            CREATE TABLE worker_leases (
                lease_id         TEXT PRIMARY KEY,
                node_id          TEXT NOT NULL,
                org_id           TEXT NOT NULL,
                state            TEXT NOT NULL,
                requested_by     TEXT,
                started_at       TEXT NOT NULL,
                last_activity_at TEXT NOT NULL,
                ending_at        TEXT,
                ended_at         TEXT,
                end_reason       TEXT,
                ended_by         TEXT,
                sanitize_result  TEXT
            )
            """,
            # The guarantee everything else rests on: a worker can have at most ONE open lease, enforced by the
            # database itself, so two requests racing for the same worker cannot both win.
            "CREATE UNIQUE INDEX uq_worker_leases_node_open ON worker_leases (node_id) WHERE state != 'ended'",
            "CREATE INDEX idx_worker_leases_org ON worker_leases (org_id, state)",
        ],
    ),
    Migration(
        version=19,
        name="workflow_submission_idempotency_keys",
        up_sql=[
            # Idempotency-Key for POST /workflows, the same idea as job_submission_idempotency_keys (version 8)
            # but its own table: that one points at a job with ON DELETE CASCADE, and a workflow is not a job
            # (and when the organization's concurrent-job cap holds every job back, none exists yet). No foreign
            # key: if the workflow is later gone, the key simply no longer refers to anything and a retry
            # makes the workflow afresh.
            """
            CREATE TABLE workflow_submission_idempotency_keys (
                org_id           TEXT NOT NULL DEFAULT '',
                idempotency_key  TEXT NOT NULL,
                workflow_id      TEXT NOT NULL,
                request_hash     TEXT,
                created_at       TEXT NOT NULL,
                PRIMARY KEY (org_id, idempotency_key)
            )
            """,
        ],
    ),
    Migration(
        version=20,
        name="hosted_invoices_and_billing_customers",
        up_sql=[
            # The page where the customer pays an invoice a payment provider hosts (Stripe's hosted invoice page).
            # NULL for invoices issued by hand.
            "ALTER TABLE invoices ADD COLUMN hosted_invoice_url TEXT",
            # Which customer record a payment provider holds for an organization. `scope` is the provider plus its
            # mode ('stripe:test' / 'stripe:live'): a customer made with a test key does not exist under a live key,
            # so switching keys must not reuse the old id.
            """
            CREATE TABLE billing_customers (
                org_id       TEXT NOT NULL,
                scope        TEXT NOT NULL,
                customer_id  TEXT NOT NULL,
                created_at   TEXT NOT NULL,
                PRIMARY KEY (org_id, scope)
            )
            """,
        ],
    ),
    Migration(
        version=21,
        name="job_spec",
        up_sql=[
            # What a job was submitted with beyond its command (kind, requires, verify, stages, dataset_artifacts,
            # require_sandbox), as JSON. Without it a coordinator restart cannot re-run a replicated job faithfully.
            # NULL for jobs submitted before this migration.
            "ALTER TABLE jobs ADD COLUMN spec_json TEXT",
        ],
    ),
    Migration(
        version=22,
        name="agent_access",
        up_sql=[
            # AI-agent access (the hosted MCP server): OAuth clients that registered themselves, authorization
            # requests waiting for the person's consent, one-time codes, the grants people have approved, and the
            # hashed access/refresh tokens of each grant. Only hashes of tokens and codes are stored.
            """
            CREATE TABLE agent_clients (
                client_id TEXT PRIMARY KEY,
                info_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE agent_auth_requests (
                request_id TEXT PRIMARY KEY,
                client_id TEXT NOT NULL,
                params_json TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE agent_grants (
                grant_id TEXT PRIMARY KEY,
                org_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                client_id TEXT NOT NULL,
                client_name TEXT NOT NULL,
                backing_key_id TEXT NOT NULL,
                backing_secret_sealed TEXT NOT NULL,
                scopes_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                last_used_at TEXT,
                revoked_at TEXT
            )
            """,
            "CREATE INDEX idx_agent_grants_org ON agent_grants (org_id, user_id)",
            """
            CREATE TABLE agent_secrets (
                token_hash TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                grant_id TEXT NOT NULL,
                params_json TEXT,
                expires_at TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_agent_secrets_grant ON agent_secrets (grant_id)",
            """
            CREATE TABLE agent_audit (
                audit_id TEXT PRIMARY KEY,
                at TEXT NOT NULL,
                org_id TEXT,
                user_id TEXT,
                grant_id TEXT,
                client_id TEXT,
                event TEXT NOT NULL,
                detail TEXT
            )
            """,
            "CREATE INDEX idx_agent_audit_org ON agent_audit (org_id, at)",
        ],
    ),
    Migration(
        version=23,
        name="policy_evaluations",
        up_sql=[
            # The result of the policy check made on each receipt (PolicyEngine.evaluate), kept so the Assure counts
            # survive a restart. Before this, the result lived only on the in-memory receipt and the counters reset to
            # zero whenever the coordinator restarted. One row per receipt (a replicated job has one per replica).
            # Rows exist only for receipts evaluated after this migration; older receipts have none, and the counts
            # say so rather than guessing. No foreign key: the row is kept whether or not the receipt row was saved.
            """
            CREATE TABLE policy_evaluations (
                receipt_id    TEXT PRIMARY KEY,
                job_id        TEXT NOT NULL,
                trusted       INTEGER NOT NULL,
                failed_checks TEXT,
                evaluated_at  TEXT NOT NULL
            )
            """,
            "CREATE INDEX idx_policy_evaluations_job ON policy_evaluations (job_id)",
        ],
    ),
]
