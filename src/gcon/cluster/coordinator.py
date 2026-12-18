import time
import threading
import socket
import uuid
import itertools
import json
import logging
import os
from collections import deque
from queue import Queue
from datetime import datetime, UTC

from .registry import NodeRegistry, node_connected, version_below, FLEET_MIN_WORKER_VERSION
from .worker_leases import WorkerLeaseManager
from .scheduler import Scheduler
from .communication import CommunicationManager
from gcon.cluster.autoscaler import AutoScaler
from gcon.monitoring.observability import ObservabilityService
from gcon.transport.local_transport import LocalTransport
from gcon.transport.errors import NodeUnavailableError

from gcon.execution.verifier import ExecutionVerifier
from gcon.execution.replication import parse_verify_mode, MAX_REPLICA_OUTPUT_BYTES
from gcon.cluster.code_store import CodeBundleStore, OutputStore
from gcon.execution.artifact_registry import ArtifactRegistry
from gcon.execution.command_check import check_command_shape, check_program_allowed
from gcon.transport.url_safety import validate_outbound_url
from gcon.execution.output_limits import cap_result
from gcon.execution.policy_engine import PolicyEngine
from gcon.execution.staking import StakeLedger
from gcon.execution.assurance import synthesize_assurance
from gcon.storage.storage_manager import StorageManager
from gcon.events.event import Event
from gcon.events.event_types import EventType
from gcon.events.event_bus import EventBus
from gcon.workflow.workflow_engine import WorkflowEngine
from gcon.monitoring.scheduler_stats import SchedulerStats
from gcon.monitoring.health_service import HealthService
from gcon.monitoring.metrics import MetricsCollector
from gcon.dashboard.dashboard import Dashboard
from gcon.transport.config import TransportConfig
from gcon.billing.pricing import load_pricing, estimate_job_cost
from gcon.billing.automation import BillingAutomation
from gcon import telemetry as telemetry_module

class NotLeaderError(RuntimeError):
    """Raised by a standby coordinator (see gcon.cluster.leader_election)
    when asked to do something only the active leader may do."""
    pass


class WorkersRequiredError(RuntimeError):
    """Raised by submit_job() when an organization has no worker that could ever run the job (or, for a verified
    job, not enough distinct workers). `body` is what the public API returns with the 409: what is missing, the plan's
    limit, what is held and how to request more. Only raised when ManagementLayer has wired the resolver."""

    def __init__(self, body):
        super().__init__(body["detail"])
        self.body = body


class ConcurrentJobLimitError(RuntimeError):
    """Raised by submit_job() when an organization already has as many jobs
    pending/running as it may (its plan's `max_concurrent_jobs`, or the
    GCON_MAX_CONCURRENT_JOBS_PER_ORG override). A RuntimeError, as it always
    was, so existing `except RuntimeError` handlers still catch it; the public
    API maps it to 429 rather than letting it surface as a 500."""
    pass


class PolicyRejectionError(RuntimeError):
    """Raised by submit_job() when PolicyEngine.check_submission()
    rejects the submission outright (see policy_engine.py's module
    docstring for why this is a real pre-dispatch gate, distinct from
    evaluate()'s post-hoc trust-signal check). The job is never
    created, queued, or persisted -- there is nothing to clean up."""
    pass



_coordinator_logger = logging.getLogger("gcon.coordinator")


def _log_line(message):
    """
    Leveled replacement for this module's former bare print() calls: same
    text, but through `logging` so operators can filter by level and ship it
    to a log aggregator. Lifecycle events that need job/trace ids use
    self.telemetry.<level>(..., job_id=..., trace_id=...) instead.
    """
    text = str(message)
    lowered = text.lower()
    if text.startswith("[WARN]") or "failed" in lowered or "error" in lowered or "[quarantine]" in lowered:
        _coordinator_logger.warning(text)
    else:
        _coordinator_logger.info(text)

_REQUIRES_NUMERIC = ("min_vram_gb", "min_cpu_cores")


def _validate_requires(requires):
    """requires, when given, is a JSON object: `gpu` a boolean and `min_vram_gb` /
    `min_cpu_cores` finite non-negative numbers. Anything else is a ValueError
    (HTTP 400)."""
    if requires is None:
        return
    if not isinstance(requires, dict):
        raise ValueError("requires must be an object, e.g. {\"gpu\": true, \"min_vram_gb\": 12}.")
    if "gpu" in requires and not isinstance(requires["gpu"], bool):
        raise ValueError("requires.gpu must be true or false.")
    for key in _REQUIRES_NUMERIC:
        if key in requires:
            value = requires[key]
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or value != value or value in (float("inf"), float("-inf")) or value < 0:
                raise ValueError(f"requires.{key} must be a non-negative number (got {value!r}).")


_NOT_GIVEN = object()      # "no value passed" (None is a real receipt value)

class GCONCoordinator:
    """
    Coordinates GCON agents, job execution, and receipt management.
    """
    def __init__(self, transport=None, control_plane=None):
        # A real, stable identity for this coordinator process — not a
        # hardcoded display string. Hostname makes it recognizable in a
        # multi-host deployment; the short uuid disambiguates restarts.
        self.coordinator_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
        self.started_at = datetime.now(UTC)

        # Node offline-detection window is derived from the same
        # heartbeat_interval_seconds / heartbeat_miss_threshold config
        # the transport layer uses (env -> control-plane DB ->
        # default), not a value hardcoded independently in
        # NodeRegistry. Previously NodeRegistry always used a fixed
        # 10s timeout regardless of this config, so operators raising
        # the heartbeat interval (e.g. to reduce load when scaling to
        # hundreds of nodes) got mass false "offline" flips as soon as
        # any heartbeat took longer than 10s to arrive.
        transport_config = TransportConfig.load(control_plane)
        node_timeout_seconds = (
            transport_config.heartbeat_interval_seconds
            * transport_config.heartbeat_miss_threshold
        )
        self.registry = NodeRegistry(timeout_seconds=node_timeout_seconds)
        # Workers older than this never receive a job (GCON_MIN_WORKER_VERSION, e.g. "1.2.0"). Unset = no check.
        self.registry.min_worker_version = os.environ.get("GCON_MIN_WORKER_VERSION", "").strip() or None
        # Historical/durable node records restored from the control
        # plane (see restore_from_persistence). This is deliberately
        # separate from self.registry, which holds *live* scheduling
        # state (transport channel, heartbeat timer) for nodes that
        # are actually connected right now -- a coordinator restart
        # can restore what nodes existed, but not fabricate a live
        # connection to them; agents repopulate self.registry
        # themselves by reconnecting and calling register_agent().
        self.nodes = {}

        self.scheduler = Scheduler(self.registry, control_plane)
        self.communication = CommunicationManager(transport=transport)
        self.agents = {}
        self.event_bus = EventBus()

        # GCON-hosted workers leased to customers (see cluster/worker_leases.py). Needs the durable store: without a
        # control plane there is no fleet and no leases.
        self.worker_leases = None
        if control_plane is not None:
            self.worker_leases = WorkerLeaseManager(
                control_plane, self.registry,
                cap_resolver=lambda org_id: (
                    self.org_leased_worker_cap_resolver(org_id) if self.org_leased_worker_cap_resolver else 0),
                send_sanitize=lambda node_id, ref: self.communication.sanitize_node(node_id, ref),
                publish=self._publish_lease_event,
            )
            self.registry.fleet_lookup = control_plane.fleet_nodes.is_member
            self.registry.lease_lookup = self.worker_leases.lookup
        
        self.jobs = {}
        self.jobs_lock = threading.RLock()
        self.job_queue = Queue()
        
        self.receipts = {}
        # Guards self.receipts. receive_receipt() (called from every
        # per-job _run_job worker thread as soon as a job completes)
        # inserts into this dict concurrently with reads from
        # get_receipts()/verify_all_receipts()/etc. -- notably from
        # health_check_loop's periodic compute_trust() call. Iterating
        # self.receipts.items()/.values() without holding this lock
        # (or a snapshot taken under it) races with those inserts and
        # raises "dictionary changed size during iteration".
        self.receipts_lock = threading.RLock()
        # Cache of job_id -> already-computed validate_proof() result.
        # A receipt's proof is immutable once stored (receive_receipt
        # only ever stores a brand-new receipt for a job_id, never
        # mutates one in place), so re-running the real HMAC check on
        # the same unchanged receipt every single time get_receipts()
        # is called -- previously every 3s, forever, via
        # health_check_loop -- was pure repeated work that only ever
        # grew with cumulative history, not with load. Guarded by
        # receipts_lock alongside self.receipts; invalidated in
        # receive_receipt() so a genuinely new/overwritten receipt for
        # a job_id is still verified fresh, exactly as before.
        self._receipt_verified_cache = {}
        # FIFO of job_ids whose receipt has arrived (or been
        # overwritten) but not yet been through validate_proof(). Lets
        # health_check_loop's periodic tick verify only what's new
        # since the last tick (see _drain_pending_receipt_verifications)
        # instead of re-scanning all of self.receipts every 3s to find
        # out what isn't cached yet -- that scan was itself O(total
        # receipts) even after the cache eliminated the crypto cost.
        self._pending_receipt_ids = deque()
        # Running totals mirroring _receipt_verified_cache's contents,
        # kept in lockstep by every code path that writes to that
        # cache (get_receipts() and _drain_pending_receipt_verifications).
        # Lets compute_trust() read a verification rate in O(1) on the
        # health tick instead of rebuilding/summing the full receipt
        # list every call.
        self._verified_receipt_count = 0
        self._unverified_receipt_count = 0
        # Running totals for policy/assurance evaluation, kept by the
        # same incremental pattern as the two counters above. A
        # policy_report is attached to a receipt in-memory but is not
        # a persisted column, so unlike the verification counts these
        # cannot be rebuilt by a DB query -- they count evaluations
        # performed by THIS coordinator process and reset on restart.
        # With a database each result is also stored (policy_evaluations,
        # migration 23) and the totals are read from there; these in-memory
        # counters are what a coordinator without a database uses.
        self._policy_compliant_count = 0
        self._policy_exception_count = 0
        # Per-replica receipt trail for verify-tagged jobs (see
        # gcon.execution.replication and _run_replicated_job). Every
        # replica keeps its own independently-signed receipt here,
        # keyed by job_id -> list of receipts (one per node that
        # actually completed), so which specific node produced which
        # specific signed result is never collapsed into a single
        # record. self.receipts (job_id -> one receipt) still also
        # gets one canonical entry per verify-tagged job -- the first
        # replica to complete -- purely so every existing consumer of
        # self.receipts (get_receipts/get_receipt_detail/health-check
        # verification cache/dashboard) keeps working unchanged for
        # verify-tagged jobs too; those consumers surfacing the full
        # replica list is follow-up work, not done here.
        self.replica_receipts = {}
        self.replica_receipts_lock = threading.RLock()
        self.artifact_registry = ArtifactRegistry() 
        self.storage_manager = StorageManager()
        self.workflow_engine = WorkflowEngine(self)
        self.health_service = HealthService(self)
        self.verifier = ExecutionVerifier()
        # policy.json (or GCON_POLICY_FILE) at the repo root -- this
        # file already existed and looked authoritative, but nothing
        # ever loaded it at runtime until now (see PolicyEngine's
        # docstring for the full history). Missing/malformed file
        # falls back to PolicyEngine's built-in defaults, same as
        # before.
        # A policy file the operator POINTED at must exist: silently running
        # without one would turn every submission limit off.
        _explicit_policy = os.environ.get("GCON_POLICY_FILE")
        if _explicit_policy and not os.path.isfile(_explicit_policy):
            raise ValueError(f"GCON_POLICY_FILE={_explicit_policy!r} does not exist.")
        self.policy_engine = PolicyEngine(
            policy_file=_explicit_policy or "policy.json"
        )
        # self.jobs/self.receipts are unbounded in-memory dicts -- every
        # job ever submitted stayed in memory for the coordinator's
        # entire lifetime, which is a real problem at the job volumes
        # this project is aiming for (10k-15M+ jobs). See
        # _evict_completed_if_over_capacity for what gets evicted, when,
        # and the honest fidelity limits of falling back to the DB for
        # an evicted job (jobs are only partially durable today -- see
        # that method's docstring). Defaults chosen to keep a generous
        # recent-history window for the dashboard while still bounding
        # memory for a long-running coordinator; override via env for a
        # specific deployment's real memory budget.
        self._max_jobs_in_memory = int(os.environ.get("GCON_MAX_JOBS_IN_MEMORY", "5000"))
        self._max_receipts_in_memory = int(os.environ.get("GCON_MAX_RECEIPTS_IN_MEMORY", "5000"))
        # On a shared coordinator, one noisy org submitting a flood of
        # jobs shouldn't be able to starve every other org's
        # scheduling -- caps how many jobs a single org_id can have
        # pending+running at once; further submissions are rejected
        # outright (see submit_job) rather than silently queued behind
        # an unbounded backlog. 0 disables the cap entirely (today's
        # unlimited behavior), which is also what applies to jobs with
        # org_id=None -- there's no org to attribute a flood to, so
        # this cap can't protect against one; that's still bounded
        # overall by _max_jobs_in_memory.
        self._max_concurrent_jobs_per_org = int(
            os.environ.get("GCON_MAX_CONCURRENT_JOBS_PER_ORG", "0")
        )
        # Optional callable(org_id) -> int giving an organization's own cap from
        # its plan (0 = none). Set by ManagementLayer, which knows the plans.
        # The environment value above, when set, wins over it for everyone.
        self.org_job_cap_resolver = None
        # Optional callable(org_id) -> {"allowed_programs": [...] or None,
        # "max_runtime_seconds": int} from the org's plan, also set by
        # ManagementLayer. Programs are checked at submission; the runtime
        # limit is handed to the worker when the job is dispatched.
        self.org_job_rules_resolver = None
        # Optional callable(org_id) -> the most workers the org's plan allows (0 = no limit), also set by
        # ManagementLayer. Enforced when a worker enrolls (see the Enroll handler in grpc_transport).
        self.org_worker_cap_resolver = None
        # Customer code bundles (uploaded through POST /code-bundles, pulled by workers) and the output files
        # workers send back. Nothing is created on disk until the first upload.
        self.code_store = CodeBundleStore()
        self.output_store = OutputStore()
        # Optional callable(org_id, replicas) -> None, or the refusal dict, set by ManagementLayer: does this
        # organization have the workers to run a job needing `replicas` distinct ones? Checked at submission.
        self.org_worker_gate_resolver = None
        # Set by the management layer: org_id -> {"org_name", "email"}, who a payment provider should send an organization's invoices to.
        self.billing_contact_resolver = None
        # The shared pool (an organization's job falling back to an organization-less worker staff flagged) has a
        # master switch, OFF by default: hosted workers are claimed through leases instead
        # (docs/WORKERS_AND_ENROLLMENT.md). Staff flip it on the dashboard; the choice is stored. GCON_SHARED_POOL
        # only sets the starting value for a deployment that has never stored a choice.
        self._shared_pool_env_default = os.environ.get("GCON_SHARED_POOL", "off").strip().lower() in (
            "on", "1", "true", "yes")
        self._shared_pool_override = None       # set directly (tests); wins over the stored choice
        self._shared_pool_cache = (None, 0.0)   # (stored value, when read): the decision is asked once per job
        # Optional callable(org_id) -> how many GCON-hosted workers the org's plan lets it lease at once
        # (0 = the plan has no hosted workers), also set by ManagementLayer.
        self.org_leased_worker_cap_resolver = None
        # recover_jobs() (worker-loss reassignment) and retry_job/
        # retry_failed_jobs (manual retry) previously had no cap at
        # all -- a job that fails deterministically (bad command, a
        # node that always dies on it, etc.) would retry forever,
        # each pass indistinguishable from the last with nothing
        # durable recording how many times it had already been tried.
        # job["attempt_number"] (incremented once per dispatch, in
        # assign_job -- the single choke point every dispatch/retry
        # already goes through) is the cap's source of truth; it's a
        # transport-agnostic in-memory counter so the cap works the
        # same under GrpcTransport and LocalTransport, unlike the
        # durable job_attempts table (GrpcTransport/control_plane
        # only -- see JobAttemptRepository), which is used for
        # receipt binding, not for this.
        self._max_job_attempts = int(os.environ.get("GCON_MAX_JOB_ATTEMPTS", "3"))
        # How long a job may wait in the queue for a worker before it is failed with a clear reason. 0 (the default)
        # keeps today's behaviour: a valid job waits as long as it takes.
        self._queue_timeout_seconds = float(os.environ.get("GCON_QUEUE_TIMEOUT_SECONDS", "0") or 0)
        self._last_queue_sweep = 0.0
        # Sandbox policy (GCON_SANDBOX_POLICY): "required" (the default)
        # only dispatches to workers that run jobs inside a container
        # (docker backend) -- a job on a raw-subprocess worker runs with
        # that worker's own OS privileges and can read its private keys
        # and touch anything else on the host. "trusted" is the explicit,
        # deployment-wide statement that every workload here is the
        # operator's own, so unsandboxed workers may be used. Anything
        # else is rejected rather than guessed at: a typo must not
        # quietly downgrade isolation.
        self._sandbox_policy = os.environ.get("GCON_SANDBOX_POLICY", "required").strip().lower()
        if self._sandbox_policy not in ("required", "trusted"):
            raise ValueError(
                f"GCON_SANDBOX_POLICY={self._sandbox_policy!r} is not valid; "
                "use 'required' (default) or 'trusted'."
            )
        # Consecutive receipt-verification failures (see
        # _commit_receipt_verification) that auto-quarantine a node --
        # see registry.py's set_quarantined for what that actually
        # does. 0 disables this entirely (today's behavior: a node
        # with failing receipts stays in the idle pool exactly like
        # any other node). A pass resets the streak to 0; only
        # CONSECUTIVE failures count, so one bad receipt among many
        # good ones doesn't quarantine a node that's actually fine.
        self._quarantine_after_failures = int(
            os.environ.get("GCON_QUARANTINE_AFTER_FAILURES", "0")
        )
        self._node_verification_failure_streak = {}
        self._quarantine_lock = threading.Lock()
        self.scheduler_paused = False

        # Bounded, in-memory trust-score time series, sampled every
        # health_check_loop tick (see check_cluster_health). Never
        # pre-seeded — it only ever contains real, live-computed
        # samples taken while this coordinator has been running.
        self._trust_history = deque(maxlen=500)
        # Last observed overall health state / set of unverified
        # receipt ids, used only to detect *transitions* so we emit
        # one HEALTH_DEGRADED/RECOVERED or RECEIPT_VERIFICATION_FAILED
        # event when something actually changes, instead of publishing
        # the same event on every health-check tick.
        self._last_health_state = None
        self._known_unverified_receipt_ids = set()

        # Signals scheduler_loop/health_check_loop to exit; set by
        # shutdown(). Without this there is no way to stop these
        # daemon threads short of process exit, so every coordinator
        # ever constructed (e.g. one per test) keeps running forever.
        self._shutdown_event = threading.Event()
        # job_ids whose "no node available" condition has already been
        # reported to telemetry, so a job that sits waiting for an
        # eligible node produces ONE event, not one per scheduler pass.
        # Cleared when the job is actually dispatched.
        self._dispatch_failure_reported = set()
        # Live scheduler-loop counters for the dashboard's Scheduler page.
        self.scheduler_stats = SchedulerStats()

        # Durable control-plane handle (jobs/nodes/receipts survive a
        # restart in its DB, see gcon.persistence). Optional: local-only
        # coordinators (most existing tests, the default LocalTransport
        # path) pass none and simply run with no persisted history,
        # exactly as before.
        self.control_plane = control_plane
        if control_plane is not None:
            self.registry.shared_pool_lookup = control_plane.shared_pool_nodes.is_member
        # Job-lifecycle telemetry (see gcon.telemetry's module
        # docstring): trace_id minted once per job at submit_job(),
        # threaded through dispatch/execution/verification, one
        # queryable trace per job rather than scattered log lines.
        # control_plane=None (see above) means events still flow
        # through the in-memory ring buffer and drive derived_metrics()
        # for this process's lifetime, just without surviving a
        # restart -- same optional-durability pattern as everything
        # else here.
        self.telemetry = telemetry_module.TelemetryCollector(control_plane=control_plane)
        # Sampled metric history + incidents (see monitoring/observability.py).
        # Never on the dispatch path; sampled from health_check_loop below.
        self.observability = ObservabilityService(self)
        # Monthly invoice drafts for every organization with usage (see billing/automation.py). Leader only,
        # ticked from health_check_loop below, and it does its work in its own thread.
        self.billing_automation = BillingAutomation(self)
        if self._sandbox_policy == "trusted":
            self.telemetry.warning(
                "GCON_SANDBOX_POLICY=trusted: jobs may run on unsandboxed workers "
                "with full access to the worker host. Only appropriate when every "
                "workload is your own."
            )
        # Bonded-stake ledger (see gcon.execution.staking). Requires a
        # real control-plane DB to persist balances against, same
        # restriction as the receipt/job durability above -- a
        # local-only coordinator with no control_plane simply has no
        # staking (gating is off by default anyway; see StakeLedger).
        self.stake_ledger = StakeLedger(control_plane) if control_plane is not None else None
        # Outbound webhook delivery (see gcon.transport.webhooks).
        # Same control_plane-required guard as everything else durable
        # here -- _dispatch_webhook() already no-ops without one, this
        # just means there's also no background sender thread to run.
        self.webhook_dispatcher = None
        if control_plane is not None:
            from gcon.transport.webhooks import WebhookDispatcher
            self.webhook_dispatcher = WebhookDispatcher(control_plane, event_bus=self.event_bus)
            self.webhook_dispatcher.start()
        # HA leader election (see gcon.cluster.leader_election) is set
        # up by run_coordinator.py, not here -- unlike webhooks/staking
        # it needs an operator-chosen coordinator identity + whether
        # this process should even participate, which __init__ doesn't
        # take as arguments. None here just means "not running as part
        # of an HA cluster" (the default/back-compat case).
        self.leader_elector = None
        # DB-level retention sweep state (see _maybe_sweep_retention).
        # Lazily constructs RetentionPolicy on first tick rather than
        # here so env vars set after coordinator construction (common
        # in tests) are still picked up.
        self._retention_policy = None
        self._last_retention_sweep = 0.0
        self._last_file_sweep = 0.0
        self._file_retention_warned = False
        self.restore_from_persistence()

        # The thread is a small supervisor around scheduler_loop: it restarts
        # the loop if it dies unexpectedly (see _scheduler_supervisor). The
        # attribute keeps its name and meaning -- is_alive() is still what
        # health and observability read to mean "dispatch is running".
        self.scheduler_thread = threading.Thread(
                target=self._scheduler_supervisor,
                daemon=True
        )
        self.scheduler_thread.start()

        self.health_check_thread = threading.Thread(
                target=self.health_check_loop,
                daemon=True
        )
        self.health_check_thread.start()

        # AutoScaler is owned here, not by PresentationLayer, so the
        # dashboard's manual scale_up/scale_down buttons and this
        # loop's automatic decisions share one instance -- and
        # therefore one `scaled_nodes` bookkeeping list. Two separate
        # AutoScaler(coordinator) instances (previously: one built
        # fresh inside PresentationLayer.__init__, none anywhere else)
        # would each track their own idea of "which nodes did I
        # create", so a manual scale-down could never remove a node
        # the automatic loop had created, and vice versa -- see
        # gcon.cluster.autoscaler's AutoScaler for the bookkeeping
        # this shares.
        self.autoscaler = AutoScaler(self)

        # Opt-in: GCON_AUTOSCALE_ENABLED=1 (default off). Automatically
        # creating/destroying cluster nodes is a real behavior change
        # that every existing caller of GCONCoordinator() -- most
        # tests included -- should not suddenly get for free just by
        # constructing a coordinator. GCON_AUTOSCALE_INTERVAL_SECONDS
        # (default 5.0) controls how often check_scale() runs; slower
        # than health_check_loop's 3s on purpose, since scaling
        # decisions should react to a sustained gap between pending
        # jobs and idle nodes, not every single momentary blip.
        self.autoscale_enabled = os.environ.get("GCON_AUTOSCALE_ENABLED", "0") in ("1", "true", "True")
        self.autoscale_thread = None
        if self.autoscale_enabled:
            self.autoscale_thread = threading.Thread(
                target=self.autoscale_loop,
                daemon=True,
            )
            self.autoscale_thread.start()

        _log_line("GCON Coordinator initialized.")

    def restore_from_persistence(self):
        """
        Load jobs, receipts, and node records already durably written
        to the control-plane DB (by a previous run of this coordinator
        / its GrpcTransport, via JobRepository / ReceiptRepository /
        NodeRepository) back into the in-memory views the dashboard
        and API read from, so a coordinator restart doesn't wipe the
        dashboard's history even though the underlying rows survived.

        No-op if this coordinator wasn't given a control_plane (e.g.
        LocalTransport-based tests), and cleanly handles a fresh/empty
        database (list_all() -> [] on first boot, nothing to restore).
        Never raises -- a corrupt or unreachable DB should degrade to
        "empty history", not prevent the coordinator from starting.
        """
        if self.control_plane is None:
            return

        try:
            # Bounded, not list_all(): a coordinator that's been
            # running for months could otherwise have to load every
            # job it's ever seen just to restart. Non-terminal jobs
            # (pending/running) are loaded in full regardless -- they
            # need reconciliation below no matter how many there are
            # -- then topped up with the most recent terminal jobs, up
            # to the same cap in-memory eviction already uses
            # (_max_jobs_in_memory), so restore never hands the
            # in-memory store more than it would keep after its first
            # eviction pass anyway. See gcon.persistence.retention for
            # the complementary DB-side purge that keeps the
            # underlying table itself from growing unbounded.
            non_terminal = self.control_plane.jobs.list_non_terminal()
            recent_terminal = self.control_plane.jobs.list_recent_terminal(
                self._max_jobs_in_memory
            )
            # self.jobs is insertion-ordered oldest-first (get_jobs's
            # fast path relies on that to reverse it into newest-first
            # cheaply) -- recent_terminal comes back newest-first from
            # the DB, so re-sort the combined set back to ascending
            # submitted_at before inserting, rather than inserting in
            # DESC order and silently breaking that invariant.
            combined = sorted(non_terminal + recent_terminal, key=lambda j: j["submitted_at"])
            for job in combined:
                self.jobs[job["job_id"]] = {
                    "command": job["command"],
                    "node_id": None,
                    "status": job["status"],
                    "artifacts": [],
                    "created_at": job["submitted_at"],
                    "completed_at": job.get("completed_at"),
                    "result": job.get("result"),
                    "created_by": job.get("created_by"),
                    "workflow_id": job.get("workflow_id"),
                    "org_id": job.get("org_id"),
                    "client_reference": job.get("client_reference"),
                    # Not persisted as its own column: any job attributed to
                    # an organization came through the customer path.
                    "require_sandbox": job.get("org_id") is not None,
                }
        except Exception as e:
            _log_line(f"[RESTORE] Failed to restore jobs from control plane: {e!r}")

        # Reconcile jobs that were still in flight (dispatched but not
        # yet marked completed/failed) when this coordinator last
        # stopped, whether cleanly or via a crash. Nothing else will
        # ever revisit them: dispatch only happens synchronously inside
        # submit_job(), there is no background loop that re-scans
        # "pending" jobs, and recover_jobs() -- the only code path that
        # un-sticks a "running" job -- is only ever triggered by a live
        # node-disconnect event, which these jobs can never generate
        # since their node_id was intentionally nulled out just above
        # (we have no way to know which node, if any, was still working
        # on them). Left alone they would sit in self.jobs forever
        # showing a stale "pending"/"running" status that no longer
        # reflects reality, invisible to any recovery path.
        #
        # These used to be unconditionally marked "failed" here,
        # requiring the customer to resubmit. They're now re-dispatched
        # as a fresh, durably-recorded attempt instead, using the same
        # job_attempts model _run_job/recover_jobs already use --
        # queue_job() puts them back through the ordinary
        # scheduler_loop -> assign_job() -> _run_job() path, so the new
        # attempt is created and numbered by the exact same mechanism
        # (JobAttemptRepository.record_attempt, called from
        # GrpcTransport.send_job) as every other retry, not a special
        # restart-only code path. Two cases still can't be safely
        # auto-resumed, and are reconciled the old way (failed, needs
        # resubmission) with a specific, accurate reason instead of the
        # old generic message:
        #
        # 1. Replicated (verify=N) jobs. The jobs table has no column
        #    for verify config (replica count, tolerance) -- it was
        #    never durably persisted anywhere, not even as an event
        #    payload (checked). Silently re-dispatching such a job as
        #    plain single-node would quietly downgrade a customer's
        #    requested multi-witness assurance to none, with no
        #    indication that happened -- worse than failing it
        #    outright. Detecting "this was replicated" doesn't need
        #    that missing config, though: _run_replicated_job dispatches
        #    all N replicas in parallel and only writes any final state
        #    once every one of them has resolved (join()s all N
        #    threads first) -- so more than one job_attempts row still
        #    sitting at status='dispatched' for the same job_id is only
        #    possible if it was a replicated dispatch; a single-node
        #    job can never have more than one attempt in flight at once
        #    (the next attempt only ever gets created after the
        #    previous one's thread has already finished, via
        #    recover_jobs's explicit reset+reassign). This needs no
        #    stored verify config to detect correctly -- it falls
        #    straight out of the durable attempt shape.
        # 2. Jobs that had already reached (or would immediately
        #    re-reach) the max-attempts cap -- resuming them once more
        #    just to immediately hit GCON_MAX_JOB_ATTEMPTS on the very
        #    next loss would be pointless and inconsistent with how
        #    recover_jobs/retry_job enforce the same cap.
        interrupted_statuses = {"pending", "running"}
        resumed = 0
        reconciled_failed = 0
        for job_id, job in self.jobs.items():
            if job["status"] not in interrupted_statuses:
                continue

            try:
                attempts = self.control_plane.job_attempts.list_for_job(job_id)
            except Exception as e:
                _log_line(f"[RESTORE] Failed to load attempt history for '{job_id}': {e!r}")
                attempts = []

            open_attempts = [a for a in attempts if a["status"] == "dispatched"]
            failure_reason = None
            try:
                spec = self.control_plane.jobs.get_spec(job_id)
            except Exception as e:
                _log_line(f"[RESTORE] Failed to load the stored spec for '{job_id}': {e!r}")
                spec = None
            if spec:
                for key in ("kind", "requires", "verify", "stages", "dataset_artifacts", "code_bundle", "source"):
                    if spec.get(key) is not None:
                        job[key] = spec[key]
                if spec.get("require_sandbox") is not None:
                    job["require_sandbox"] = bool(spec["require_sandbox"])
            replicas = (job.get("verify") or {}).get("replicas", 2) if job.get("verify") else 1
            # Each replica of a replicated dispatch is its own attempt row; the retry budget counts dispatches.
            attempts_used = -(-len(attempts) // replicas) if replicas > 1 else len(attempts)
            if len(open_attempts) > 1 and not job.get("verify"):
                failure_reason = (
                    "Job was mid-flight as a replicated (multi-witness) "
                    "execution when the coordinator restarted. "
                    "It was submitted before verification settings were "
                    "stored, so it cannot be safely resumed "
                    "automatically -- resubmit with the same verify "
                    "parameters."
                )
            elif attempts_used >= self._max_job_attempts:
                failure_reason = (
                    f"Job had already reached the max attempt limit "
                    f"({self._max_job_attempts}) across restarts and "
                    "will not be resumed automatically. Resubmit it as "
                    "a new job if you want to try again."
                )

            if failure_reason is not None:
                job["status"] = "failed"
                job["completed_at"] = datetime.now(UTC).isoformat()
                job["result"] = {"error": failure_reason}
                reconciled_failed += 1
                try:
                    self.control_plane.jobs.set_status(
                        job_id, "failed", result=job["result"], completed=True,
                    )
                except Exception as e:
                    _log_line(
                        f"[RESTORE] Failed to persist reconciled status "
                        f"for job {job_id}: {e!r}"
                    )
                continue

            # Safe to resume: seed the in-memory attempt counter from
            # durable history (so GCON_MAX_JOB_ATTEMPTS keeps counting
            # across restarts instead of silently getting a fresh
            # budget -- see the cap check above, which already used
            # this same count) and re-queue for a fresh dispatch.
            # queue_job() -> scheduler_loop() -> assign_job() is the
            # exact same path every other retry already goes through;
            # assign_job() increments attempt_number itself, and
            # send_job() records the new job_attempts row -- nothing
            # here creates either directly, so a late completion from
            # the pre-crash attempt (job_attempts already correctly
            # scopes it by attempt_id; GrpcTransport.send_job's
            # is_latest_attempt check -- see its comment -- refuses to
            # let it overwrite the durable job status once this new
            # attempt exists) can't clobber the resumed attempt's
            # outcome or receipt.
            job["attempt_number"] = attempts_used
            job["status"] = "pending"
            job["node_id"] = None
            try:
                self.control_plane.jobs.set_status(job_id, "pending", completed=False)
            except Exception as e:
                _log_line(f"[RESTORE] Failed to persist resumed status for '{job_id}': {e!r}")
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_RESUMED_AFTER_RESTART",
                source="Coordinator",
                payload={"job_id": job_id, "prior_attempts": len(attempts)},
            ))
            self.queue_job(job_id)
            resumed += 1

        if resumed:
            _log_line(f"[RESTORE] Re-queued {resumed} in-flight job(s) for a fresh attempt after coordinator restart.")
        if reconciled_failed:
            _log_line(
                f"[RESTORE] Marked {reconciled_failed} in-flight job(s) as "
                "failed after coordinator restart (could not be safely resumed)."
            )

        try:
            # Bounded, same reasoning as jobs above -- see
            # ReceiptRepository.list_recent's docstring for why
            # receipts (unlike jobs) have no non-terminal subset that
            # must be loaded in full.
            for receipt in self.control_plane.receipts.list_recent(
                self._max_receipts_in_memory
            ):
                # `payload` is exactly the receipt dict the issuing side
                # (ExecutionVerifier.create_receipt locally, or
                # ReceiptGenerator.generate on a remote agent) built --
                # same shape self.receipts already stores at runtime
                # (receive_receipt), so no translation is needed here.
                payload = receipt.get("payload") or {}
                job_id = receipt.get("job_id") or payload.get("job_id")
                if job_id is None:
                    continue
                self.receipts[job_id] = payload
                # Queue it so its verification result (and contribution
                # to the running verified/unverified totals used by
                # compute_trust) gets computed the first time anything
                # asks -- the health tick's next drain, or a
                # get_receipts() call, whichever comes first -- instead
                # of silently sitting uncounted until some caller
                # happens to touch it. Safe without receipts_lock here:
                # this runs before scheduler_thread/health_check_thread
                # are started, so nothing else is touching self.receipts
                # yet.
                self._pending_receipt_ids.append(job_id)
        except Exception as e:
            _log_line(f"[RESTORE] Failed to restore receipts from control plane: {e!r}")

        try:
            for node in self.control_plane.nodes.list_all():
                self.nodes[node["node_id"]] = node
        except Exception as e:
            _log_line(f"[RESTORE] Failed to restore nodes from control plane: {e!r}")

        # Workflows last: reconciling each DAG needs the restored job statuses.
        try:
            restored_workflows = self.workflow_engine.restore()
            if restored_workflows:
                _log_line(f"[RESTORE] Restored {restored_workflows} workflow(s) from the control plane.")
        except Exception as e:
            _log_line(f"[RESTORE] Failed to restore workflows from control plane: {e!r}")

        if self.jobs or self.receipts or self.nodes:
            _log_line(
                f"[RESTORE] Restored {len(self.jobs)} job(s), "
                f"{len(self.receipts)} receipt(s), {len(self.nodes)} node "
                "record(s) from the control plane."
            )

    def get_persisted_nodes(self):
        """
        Historical node records restored from the control plane on
        boot (see restore_from_persistence), keyed by node_id. Unlike
        self.registry, these are not live/connected nodes -- an agent
        that hasn't reconnected since the restart will still appear
        here (with whatever status it last reported) but will not be
        schedulable until it registers again.
        """
        return dict(self.nodes)

    def register_agent(self, node):
        """
        Register a GCON agent with the coordinator.
        """
        self.registry.register(node)
        self.communication.register_node(node)

        # For gRPC-connected agents, grpc_transport.py's Register() RPC
        # handler already writes this node's row to control_plane.nodes
        # (with the real transport endpoint, TLS auth fingerprint, etc.)
        # BEFORE this method ever runs. But this method is also called
        # directly for LocalTransport/manually-constructed nodes (see
        # GCONNode, and this coordinator's own tests), which have no
        # equivalent RPC handler to do that write -- so with a real
        # control_plane attached, jobs run on such a node could never
        # actually persist a receipt at all: receipts.job_id/node_id
        # are FK columns, and the INSERT would fail every single time
        # with no row for this node_id to reference (this exact gap is
        # what surfaced the receipts.upload() IntegrityError-swallowing
        # bug fixed alongside this one -- that bug is what let this one
        # stay invisible). upsert() is idempotent, so this is a safe
        # no-op for a node already registered via the real gRPC path.
        if self.control_plane is not None:
            try:
                # For a node the gRPC Register handler already recorded, keep
                # what it recorded (real hostname, endpoint, version, the
                # authenticated fingerprint): this call must not wipe them.
                already = self.control_plane.nodes.get(node.node_id)
                self.control_plane.nodes.upsert(
                    node_id=node.node_id,
                    hostname=already["hostname"] if already else node.node_id,
                    status=node.status,
                    org_id=getattr(node, "org_id", None),
                )
            except Exception as e:
                _log_line(f"[WARN] Failed to persist node registration for '{node.node_id}': {e!r}")

        _log_line(f"Node '{node.node_id}' registered successfully.")
        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type=EventType.NODE_REGISTERED,
                source="Coordinator",
                payload={
                    "node_id": node.node_id,
                    "status": node.status
        },
    )
)
    
    def count_inflight_jobs(self, org_id):
        """How many of this organization's jobs are pending or running."""
        with self.jobs_lock:
            return sum(
                1 for j in self.jobs.values()
                if j.get("org_id") == org_id and j.get("status") in ("pending", "running")
            )

    def _concurrent_job_cap(self, org_id):
        """The organization's concurrent-job cap, 0 = none. The environment
        value wins when set (it applies to everyone); otherwise the plan's."""
        if self._max_concurrent_jobs_per_org > 0:
            return self._max_concurrent_jobs_per_org
        resolver = self.org_job_cap_resolver
        if resolver is None:
            return 0
        try:
            return max(int(resolver(org_id) or 0), 0)
        except Exception as exc:
            # A lookup failure must not stop every customer from submitting.
            self.telemetry.warning(
                f"Could not resolve the concurrent-job cap for org '{org_id}': {exc!r}"
            )
            return 0

    def _job_rules(self, org_id):
        """The organization's plan rules for its jobs. No resolver, no
        organization, or a failed lookup all mean no extra rules."""
        none = {"allowed_programs": None, "max_runtime_seconds": 0, "verification": True}
        resolver = self.org_job_rules_resolver
        if resolver is None or org_id is None:
            return none
        try:
            rules = resolver(org_id) or none
            return {
                "allowed_programs": rules.get("allowed_programs"),
                "max_runtime_seconds": int(rules.get("max_runtime_seconds") or 0),
                "verification": bool(rules.get("verification", True)),
            }
        except Exception as exc:
            self.telemetry.warning(
                f"Could not resolve the job rules for org '{org_id}': {exc!r}"
            )
            return none

    def check_workflow_jobs_acceptable(self, jobs, org_id):
        """Refuse a whole workflow whose steps could never be accepted, BEFORE any of it is registered or run.

        submit_job() checks one job's command (its shape, and the organization's allowed programs) when that job is
        submitted, and a workflow's later steps are only submitted once earlier ones finish, so a step the plan does not
        allow used to fail the workflow midway, after the steps before it had run. This applies the same two checks to every
        step up front. Raises ValueError naming the first step that fails. Only what can be known now is checked: a
        concurrent-job cap is about what is running later, and is still handled as each step is submitted."""
        rules = self._job_rules(org_id)
        for job in jobs:
            try:
                check_command_shape(job.command)
                if org_id is not None:
                    check_program_allowed(job.command, rules["allowed_programs"])
            except ValueError as exc:
                label = (getattr(job, "metadata", None) or {}).get("client_reference") or job.job_id
                raise ValueError(f"Job '{label}': {exc}") from None

    def _job_timeout_seconds(self, job):
        """Seconds the worker may run this job before killing it (the plan's
        max runtime), or None for no limit."""
        seconds = self._job_rules(job.get("org_id"))["max_runtime_seconds"]
        return seconds if seconds > 0 else None

    def submit_job(
        self, job_id, command, artifacts=None, created_by=None, workflow_id=None,
        org_id=None, kind="command", requires=None, stages=None, dataset_artifacts=None,
        callback_url=None, verify=None, client_reference=None, sandbox_required=False,
        code_bundle=None, source=None,
    ):
        """
        Submit a new job to the coordinator.

        `code_bundle` is the sha256 of a bundle already stored for this organization (see code_store.py); the
        worker that runs the job pulls it and runs the command inside it.

        `client_reference` is the submitter's own label for the job (a
        correlation tag, stored and echoed back, never used as a key).
        `sandbox_required=True` is set for every job that arrives through
        the public API: such a job -- and any job attributed to an
        organization -- is only ever dispatched to a worker that runs it
        inside a container, whatever GCON_SANDBOX_POLICY says. See
        `_must_sandbox`.

        `created_by` is the user_id of the authenticated principal that
        submitted this job (from an API key owner or, in the future, a
        dashboard session) -- it is real ownership metadata, never a
        placeholder, and is left as None when the submission path has
        no authenticated identity attached (e.g. internal/system jobs).
        `workflow_id` links a job back to the workflow that generated
        it, when applicable. `org_id` is the company this job should
        be attributed to for the dashboard's Companies panel and
        org-scoped API access -- normally derived from `created_by`'s
        organization (see api_v1.py's submit_job route), left None for
        jobs with no company association.

        `kind` is one of "command" (default -- today's plain,
        unstructured behavior), "resourced" (adds `requires`, matched
        against node capabilities at scheduling time so the job never
        lands on a node that can't run it), or "staged" (adds
        `stages`, a per-checkpoint progress-reporting contract -- see
        GCONAgent.execute_job's stage_report_path). GCON still never
        interprets what a job's command actually does; these only
        change scheduling (`requires`) and what proof looks like
        (`stages`), never how the command itself runs.

        `dataset_artifacts` are IDs of artifacts already registered
        with this coordinator (not filepaths, unlike `artifacts`) that
        this job declares as its input data. Their content hashes get
        folded into the job's receipt input_hash at completion (see
        _run_job), so which exact data version fed a run becomes part
        of the tamper-evident record.

        `callback_url`, if given, is POSTed a signed JSON payload when
        this job reaches a terminal state (completed/failed/
        cancelled) -- see gcon.transport.webhooks -- so the submitter
        doesn't have to poll. Independent of, and in addition to, any
        standing org-level webhook subscription for the same org_id.

        `verify`, if given, e.g. {"replicas": 2, "tolerance": 0.02},
        dispatches this job to N independently-selected idle nodes
        instead of one, and compares their results for agreement --
        see gcon.execution.replication and _run_replicated_job. This
        is orthogonal to `kind`/`requires`/`stages`: a "resourced" or
        "staged" job can also ask for replication. None (default)
        means today's single-node dispatch, completely unchanged.
        By default replicas must print identical bytes. For results that
        differ slightly between hardware, `mode` relaxes that:
        {"replicas": 2, "atol": 1e-4} or {"replicas": 2, "mode":
        "cosine_similarity", "threshold": 0.999} -- see
        gcon.execution.replication.VERIFY_MODES. ("tolerance" is
        unrelated: it only reports runtime spread.)
        Independent of HMAC signing -- each replica still gets its
        own normal signed receipt; `verify` only adds a derived
        agreement annotation on top, it never replaces or weakens the
        per-node signature.

        Raises ConcurrentJobLimitError (a RuntimeError) if `org_id` is given
        and that org already has as many jobs pending/running as its plan
        allows (or GCON_MAX_CONCURRENT_JOBS_PER_ORG, which wins when set) --
        a shared-coordinator fairness guard. With no plan resolver attached and
        the env var unset there is no cap, as before.
        org_id=None jobs are never capped by this (nothing to
        attribute a flood to), only by the coordinator-wide
        _max_jobs_in_memory bound.

        Raises PolicyRejectionError if PolicyEngine.check_submission()
        rejects this submission's declared kind/requires/verify/org_id
        against policy.json's submission-time settings (max_replicas,
        max_requires, require_org_id) -- see policy_engine.py. This is
        a real pre-dispatch gate: unlike the post-hoc evaluate() check
        that annotates a completed job's receipt, this can and does
        refuse the job outright, before it's created or queued.

        Raises NotLeaderError if this coordinator is running as part
        of an HA cluster (leader_elector set -- see
        gcon.cluster.leader_election) and is currently a standby, not
        the leader. A standby's job_queue is never drained (see
        scheduler_loop's HA gating), so silently accepting a
        submission here would durably persist the job but leave it
        pending forever -- rejecting it immediately, loudly, lets the
        caller retry against the actual leader instead.
        """
        if self.leader_elector is not None and not self.leader_elector.is_leader:
            raise NotLeaderError(
                "This coordinator is a standby, not the current leader; "
                "resubmit to the active coordinator."
            )
        if artifacts is None:
             artifacts = []

        # Turn away a blank / oversized / binary command before it is queued.
        check_command_shape(command)

        if kind not in ("command", "resourced", "staged"):
            raise ValueError(
                f"Unknown job kind '{kind}' -- must be one of "
                "'command', 'resourced', 'staged'."
            )

        if verify is not None:
            replicas = verify.get("replicas", 2)
            if not isinstance(replicas, int) or replicas < 2:
                raise ValueError(
                    f"verify.replicas must be an int >= 2 (got {replicas!r}) "
                    "-- replication needs at least 2 independent nodes to "
                    "compare against each other."
                )
            parse_verify_mode(verify)   # refuse an unusable mode/threshold/atol before anything is queued

        # `requires` is customer input read by the scheduler on every pass, so a
        # malformed value must be refused here, not discovered there.
        _validate_requires(requires)

        # The organization's plan says which programs its jobs may start with
        # (see gcon.execution.command_check). Organization-less submissions
        # (staff, internal) are not restricted.
        if org_id is not None:
            rules = self._job_rules(org_id)
            check_program_allowed(command, rules["allowed_programs"])
            if verify is not None and not rules["verification"]:
                raise ValueError("Verification is not included in your plan. Upgrade to run a job on several workers and compare the results.")

        # Real, pre-dispatch assurance gate (see policy_engine.py's
        # module docstring) -- checks only what's knowable right now
        # (declared kind/requires/verify/org_id), so unlike
        # PolicyEngine.evaluate() (which runs post-hoc on a job's
        # actual measured metrics, after it's too late to reject),
        # this CAN and does refuse the submission outright. Runs
        # before the job is created/queued/persisted anywhere, so a
        # rejection leaves nothing to clean up.
        allowed, reason = self.policy_engine.check_submission(
            kind=kind, requires=requires, verify=verify, org_id=org_id,
        )
        if not allowed:
            raise PolicyRejectionError(
                f"Submission rejected by policy: {reason}"
            )

        # callback_url is fetched by the coordinator itself, so it is checked
        # here for every caller (and again at delivery time): see url_safety.
        if callback_url:
            validate_outbound_url(callback_url)

        dataset_artifacts = dataset_artifacts or []
        for artifact_id in dataset_artifacts:
            known = self.artifact_registry.get_artifact(artifact_id)
            # An artifact belonging to another organization is reported exactly
            # like one that does not exist, so ids can't be probed across tenants.
            if known is None or (org_id is not None and known.org_id != org_id):
                raise ValueError(
                    f"dataset_artifacts references unknown artifact "
                    f"'{artifact_id}' -- register it first."
                )

        # Nothing could ever run this job: refuse it now, with what to do about it, instead of queueing it forever.
        # After every validation above (an invalid request is told so first) and before the concurrency cap (a cap
        # that says "wait for a job to finish" would mislead someone who has no worker). A workflow's jobs were
        # admitted when the workflow was, so the engine's own submissions are not gated again.
        if org_id is not None and workflow_id is None and self.org_worker_gate_resolver is not None:
            refusal = self.org_worker_gate_resolver(org_id, (verify or {}).get("replicas", 2) if verify is not None else 1)
            if refusal:
                raise WorkersRequiredError(refusal)

        cap = self._concurrent_job_cap(org_id) if org_id is not None else 0   # resolved once, outside the lock
        if cap > 0:
            in_flight = self.count_inflight_jobs(org_id)
            if in_flight >= cap:
                raise ConcurrentJobLimitError(
                    f"org '{org_id}' already has {in_flight} job(s) pending/running, "
                    f"at its concurrent-job limit of {cap} -- wait for one to "
                    "finish before submitting more."
                )

        with self.jobs_lock:
            if job_id in self.jobs:
                raise ValueError(f"Job '{job_id}' already exists.")
        artifact_ids = []

        for filepath in artifacts:
            artifact_id = self.artifact_registry.register_artifact(filepath, org_id=org_id)
            artifact_ids.append(artifact_id)
        
        
        # The cap and the duplicate-id check were made above, before the artifacts were registered, so they are
        # only a quick refusal for the common case. They are made again here, in the same lock hold that inserts
        # the job: otherwise simultaneous submissions all see room and all get in.
        with self.jobs_lock:
            if job_id in self.jobs:
                raise ValueError(f"Job '{job_id}' already exists.")
            if cap > 0:
                in_flight = self.count_inflight_jobs(org_id)
                if in_flight >= cap:
                    raise ConcurrentJobLimitError(
                        f"org '{org_id}' already has {in_flight} job(s) pending/running, "
                        f"at its concurrent-job limit of {cap} -- wait for one to "
                        "finish before submitting more."
                    )
            self.jobs[job_id] = {
                "command": command,
                "node_id": None,
                "status": "pending",
                "artifacts": artifact_ids,
                "created_at": datetime.now(UTC).isoformat(),
                "completed_at": None,
                "created_by": created_by,
                "workflow_id": workflow_id,
                "org_id": org_id,
                "kind": kind,
                "requires": requires,
                "stages": stages,
                "dataset_artifacts": dataset_artifacts,
                "callback_url": callback_url,
                "verify": verify,
                "client_reference": client_reference,
                "code_bundle": code_bundle,
                # Where the bundle came from when it was not uploaded: {"type": "github", "repo", "ref", "commit"}.
                "source": source,
                # Decided once, here, from who submitted it -- never from
                # anything the job's own payload says.
                "require_sandbox": bool(sandbox_required) or org_id is not None,
                # Minted once, here, and threaded through the rest of
                # this job's life (assign_job -> dispatch -> _run_job/
                # _run_replicated_job -> the receipt itself as an
                # unsigned sibling field) -- see gcon.telemetry's
                # module docstring. Carried on the in-memory job dict,
                # not a new jobs-table column: telemetry_events already
                # links back to this job via job_id independently, so
                # a durable trace_id column on jobs would just be a
                # second, redundant place for the same fact to live.
                "trace_id": telemetry_module.new_trace_id(),
    }
        self.queue_job(job_id)

        if self.control_plane is not None:
            # Persist immediately, not just lazily at dispatch time
            # (grpc_transport.py's send_job() also calls ensure_exists,
            # but only once a node picks the job up -- without this, a
            # job that's still pending when the coordinator restarts,
            # or a LocalTransport-based coordinator that never dispatches
            # over gRPC at all, would never get a durable row, and
            # org_id specifically would never make it into the DB for
            # jobs dispatched through send_job's no-op ensure_exists,
            # since that call site doesn't have org_id in scope).
            try:
                self.control_plane.jobs.ensure_exists(
                    job_id, command, workflow_id=workflow_id,
                    created_by=created_by, org_id=org_id,
                    client_reference=client_reference,
                )
                if callback_url:
                    self.control_plane.db.execute(
                        "UPDATE jobs SET callback_url = ? WHERE job_id = ?",
                        (callback_url, job_id),
                    )
                # What the job was submitted with, so a coordinator restart can run it again as it was asked
                # (in particular a replicated job, which used to be failed on restart).
                self.control_plane.jobs.set_spec(job_id, {
                    "kind": kind, "requires": requires, "verify": verify, "stages": stages,
                    "dataset_artifacts": dataset_artifacts,
                    "code_bundle": code_bundle, "source": source,
                    "require_sandbox": self.jobs[job_id].get("require_sandbox"),
                })
            except Exception as e:
                self.telemetry.warning(f"[PERSIST] Failed to persist job '{job_id}': {e!r}")

        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_SUBMITTED",
                source="Coordinator",
                payload={
                    "job_id": job_id,
                    "command": command,
                    "artifacts": artifact_ids,
                    "created_by": created_by,
                    "workflow_id": workflow_id,
                    "org_id": org_id,
        },
    )
)
        self.telemetry.emit(
            "job_submitted", trace_id=self.jobs[job_id]["trace_id"],
            job_id=job_id, payload={"command": command, "org_id": org_id, "kind": kind},
        )
        self.telemetry.info(f"[QUEUE] Job {job_id} queued")
        self.telemetry.info(f"[QUEUE] Pending jobs: {self.job_queue.qsize()}")
    
    @staticmethod
    def _dispatch_metadata(job):
        """What travels to the worker in JobAssign.metadata_json, or None. A staged job carries its stages; a job
        with a code bundle carries the bundle's hash, which is all the worker needs to pull and check it."""
        metadata = {}
        if job.get("kind") == "staged":
            metadata = {"kind": "staged", "stages": job.get("stages")}
        if job.get("code_bundle"):
            metadata["code_bundle"] = job["code_bundle"]
        return metadata or None

    def _bundle_receipt_fields(self, job_id, job, node_id):
        """The extra, signed receipt fields for a job that ran a code bundle: the bundle's hash and what the
        worker uploaded (hashed here, from the bytes this coordinator received). Empty for any other job."""
        if not job.get("code_bundle"):
            return {}
        fields = {
            "code_bundle_hash": job["code_bundle"],
            "output_files": self.output_store.manifest(job_id, node_id),
        }
        # Provenance for a job whose code THIS coordinator fetched from GitHub: the full commit SHA git reported
        # (set only by github_source.fetch_bundle, never taken from the request), plus the repository's name only if
        # the customer opted in (a receipt is shared with third parties; a private repository's name should not
        # travel unless they say so). Anything that is not a full SHA is left out rather than signed.
        source = job.get("source") or {}
        commit = source.get("commit")
        if (source.get("type") == "github" and isinstance(commit, str) and len(commit) == 40
                and all(c in "0123456789abcdef" for c in commit)):
            fields["source_commit"] = commit
            if source.get("repo_in_receipt") and source.get("repo"):
                fields["source_repo"] = source["repo"]
        return fields

    def _output_files_hash(self, job_id, job, node_id):
        """One hash for the files this node's run of a code-bundle job wrote (path and sha256 of each, in path order),
        so replicas can be compared on what they wrote and not only on what they printed. A replica that wrote no
        files hashes the empty list, so "wrote nothing" and "wrote something" differ. None for a job that has no
        code bundle (no files are tracked for it): such a job is compared on its output hash alone."""
        if not job.get("code_bundle"):
            return None
        manifest = self.output_store.manifest(job_id, node_id)
        return self.verifier.hash_data({"files": sorted(
            [str(entry.get("path")), str(entry.get("sha256"))] for entry in manifest
        )})

    def _must_sandbox(self, job):
        """
        True if this job may only run on a worker that executes it inside a
        container. GCON_SANDBOX_POLICY=trusted is an operator statement about
        INTERNAL workloads: it can relax this for a job submitted by the
        operator's own code, but never for a job that came through the public
        API or belongs to an organization -- the customer asks what to run,
        the platform decides how privileged the worker is.
        """
        return (
            self._sandbox_policy == "required"
            or bool(job.get("require_sandbox", True))
            # A job on a shared worker is always held to the sandbox check,
            # whatever else was asked: there the sandbox is the only boundary.
            or job.get("execution_pool") == "shared"
        )

    @property
    def shared_pool_enabled(self):
        """The shared pool's master switch: a directly set value, else the stored dashboard choice, else the
        deployment's starting value. The stored choice is re-read at most every 2 seconds."""
        if self._shared_pool_override is not None:
            return self._shared_pool_override
        plane = self.control_plane
        if plane is not None:
            stored, read_at = self._shared_pool_cache
            now = time.monotonic()
            if now - read_at > 2.0:
                try:
                    stored = plane.settings.get("shared_pool_enabled")
                except Exception:
                    stored = None
                self._shared_pool_cache = (stored, now)
            if stored in ("on", "off"):
                return stored == "on"
        return self._shared_pool_env_default

    @shared_pool_enabled.setter
    def shared_pool_enabled(self, value):
        self._shared_pool_override = None if value is None else bool(value)

    def set_shared_pool_enabled(self, enabled, by=None):
        """Store the master switch (what the dashboard switch does). Takes effect on the next job placement."""
        if self.control_plane is None:
            raise ValueError("The shared-pool switch needs a coordinator with a control plane.")
        self.control_plane.settings.set("shared_pool_enabled", "on" if enabled else "off", updated_by=by)
        self._shared_pool_override = None
        self._shared_pool_cache = (None, 0.0)
        return bool(enabled)

    def _shared_pool_allowed(self, job):
        """
        May this job be placed on the shared pool (operator-run workers that
        serve any organization) when none of its own organization's workers
        is available? Decided by the customer's pool mode -- see
        OrgPoolSettingsRepository. Fails closed: no org, no control plane, or
        any error reading the setting means no.
        """
        org_id = job.get("org_id")
        if not self.shared_pool_enabled or not org_id or self.control_plane is None:
            return False
        try:
            mode = self.control_plane.org_pool_settings.get_mode(org_id)
        except Exception:
            return False
        if mode == "full":
            return True
        if mode != "basic":
            return False
        # basic: only jobs that bring nothing of the customer's own beyond
        # the command (no artifacts, no datasets).
        return not (job.get("artifacts") or job.get("dataset_artifacts"))

    def _note_execution_pool(self, job, nodes):
        """
        Record on an organization's job whether it landed on one of its own
        (dedicated) workers or on the shared pool.
        """
        if not job.get("org_id"):
            return
        shared = False
        for node in nodes:
            try:
                if self.registry.get_node_info(node.node_id).get("shared_pool"):
                    shared = True
            except ValueError:
                pass
        job["execution_pool"] = "shared" if shared else "dedicated"

    def _enforce_sandbox_evidence(self, job_id, job, node, result):
        """
        A worker DECLARES it is sandboxed; this checks that what it then SIGNED
        about a job that required a sandbox agrees. The boundary is "declared
        and verified execution capability", not who owns the worker.

        For a job that required a sandbox, run by a remote worker, the result
        must carry that worker's Ed25519-signed attestation, the signature must
        verify against the key registered for the node, it must be about THIS
        job on THIS node, and it must say execution_backend == "docker".
        Anything else -- missing, unverifiable, about another job, or "subprocess"
        -- means the job was not (provably) run in a container: the result is
        replaced with a failure, and the node is demoted and quarantined so it
        receives no more public jobs until staff clear it.

        This catches a misconfigured or downgraded worker, and makes a dishonest
        one provably so (it signed the statement). It cannot prove a worker that
        lies in its own signature actually ran Docker -- only attestation from
        hardware/the daemon could -- and in-process agents (no transport) are
        trusted by construction, as before.
        """
        if not self._must_sandbox(job) or getattr(node, "transport", None) is None:
            return result
        reason = None
        payload_json = result.get("worker_attestation_payload_json")
        signature = result.get("worker_attestation_signature")
        payload = None
        if not payload_json or not signature:
            reason = "no signed execution attestation"
        else:
            try:
                payload = json.loads(payload_json)
            except (TypeError, ValueError):
                reason = "unreadable execution attestation"
        if reason is None:
            public_key_pem = None
            if self.control_plane is not None:
                try:
                    info = self.control_plane.nodes.get(node.node_id)
                    public_key_pem = info.get("ed25519_public_key") if info else None
                except Exception:
                    public_key_pem = None
            from gcon.execution.worker_identity import verify_attestation
            if not public_key_pem or not verify_attestation(public_key_pem, payload, signature):
                reason = "execution attestation could not be verified against the node's registered key"
            elif payload.get("job_id") != job_id or payload.get("node_id") != node.node_id:
                reason = "execution attestation is about a different job or node"
            elif payload.get("execution_backend") != "docker":
                reason = f"node reported execution_backend={payload.get('execution_backend')!r}, not 'docker'"
        if reason is None:
            return result

        message = (
            f"Sandbox requirement not met: {reason}. The job required a sandboxed worker, "
            f"so this result was rejected and node '{node.node_id}' was quarantined."
        )
        self.telemetry.error(
            f"[SANDBOX] {message} (job '{job_id}')",
            event_type="sandbox_evidence_mismatch", trace_id=job.get("trace_id"),
            job_id=job_id, node_id=node.node_id, payload={"reason": reason},
        )
        try:
            node.sandboxed = False
            self.registry.set_quarantined(node.node_id, True, reason=f"sandbox evidence: {reason}")
            self.event_bus.publish(Event(
                event_type=EventType.NODE_QUARANTINED, source="Coordinator",
                payload={"node_id": node.node_id, "job_id": job_id, "reason": reason},
            ))
        except Exception as e:  # never let the demotion itself lose the failure
            _log_line(f"[WARN] could not quarantine '{node.node_id}' after sandbox mismatch: {e!r}")
        rejected = dict(result)
        rejected.update(status="failed", error=message, stdout="", return_code=-1)
        for field in ("worker_attestation_payload_json", "worker_attestation_signature"):
            rejected.pop(field, None)
        return rejected

    def assign_job(self, job_id):
        """
        Assign a job to an available node and execute it.
        """

        if job_id not in self.jobs:
            raise ValueError(f"Job '{job_id}' does not exist.")

        job = self.jobs[job_id]
        
        if job["status"] != "pending":
    # Already assigned/running/completed -- most likely a race
    # with the background scheduler_loop thread, which also
    # consumes the job queue. Assigning twice would run the
    # same job on two nodes.
            self.telemetry.info(
                f"[QUEUE] Job {job_id} is already '{job['status']}', "
                "skipping re-assignment."
    )
            self._dispatch_failure_reported.discard(job_id)
            return

        # attempt_number is incremented at the point a dispatch really
        # happens (see _count_dispatch_attempt, called once a node is
        # claimed), NOT here at the top: this method is called again
        # on every scheduler pass while a job is waiting for an eligible
        # node, and counting those passes burned the job's retry budget
        # (GCON_MAX_JOB_ATTEMPTS) before it had ever run.

        verify_cfg = job.get("verify")
        if verify_cfg:
            self._assign_replicated_job(job_id, job, verify_cfg)
            return

        node = self.scheduler.select_node(
            requires=job.get("requires"), org_id=job.get("org_id"),
            require_sandbox=self._must_sandbox(job),
            shared_pool=self._shared_pool_allowed(job),
        )

        if node is None:
            first_report = job_id not in self._dispatch_failure_reported
            self._dispatch_failure_reported.add(job_id)
            if job.get("requires"):
                if first_report:
                    self.telemetry.emit(
                        "job_dispatch_failed", trace_id=job.get("trace_id") or telemetry_module.new_trace_id(),
                        job_id=job_id, level="WARN",
                        payload={"reason": "no node satisfies requires", "requires": job["requires"],
                                 "sandbox_policy": self._sandbox_policy},
                    )
                raise RuntimeError(
                    f"No available node satisfies job '{job_id}'s requirements "
                    f"({job['requires']}) -- either none are idle right now, or "
                    "none have matching reported capabilities."
                )
            if first_report:
                self.telemetry.emit(
                    "job_dispatch_failed", trace_id=job.get("trace_id") or telemetry_module.new_trace_id(),
                    job_id=job_id, level="WARN",
                    payload={"reason": "no available nodes", "sandbox_policy": self._sandbox_policy},
                )
            raise RuntimeError(
                "No available nodes to execute the job."
                + (" (Sandbox required for this job: only sandboxed workers qualify.)"
                   if self._must_sandbox(job) else "")
            )

    # Mark node and job as busy/running. select_node() worked from a
    # snapshot, so the node can have been deregistered (e.g. a
    # concurrent "Scale Down") in the window between that snapshot
    # and this heartbeat call. That race is the same recoverable
    # "nothing to assign to right now" condition as node is None
    # above, not a bug -- re-raise as RuntimeError so scheduler_loop
    # requeues the job and retries, instead of the underlying
    # ValueError killing the scheduler thread with nothing to
    # restart it.
        node.status = "busy"

        try:
            self.registry.heartbeat(
                node.node_id,
                "busy",
                node.heartbeat()["timestamp"]
            )
        except ValueError:
            raise RuntimeError(
                f"Node '{node.node_id}' was deregistered before it could be assigned."
            )

        self._count_dispatch_attempt(job_id, job)
        self._note_execution_pool(job, [node])
        job["status"] = "running"
        job["node_id"] = node.node_id

        # Captured now, not read fresh inside the thread -- this is
        # the specific attempt this dispatch IS, fixed at launch time,
        # so _run_job can tell a late/stale outcome (the job having
        # since moved to a newer attempt) from its own current one.
        # See _run_job's docstring.
        dispatch_attempt_number = job["attempt_number"]

        thread = threading.Thread(
        target=self._run_job_guarded,
        args=(node, job_id, dispatch_attempt_number),
        daemon=True
    )

      
        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_STARTED",
                source="Scheduler",
                payload={
                    "job_id": job_id,
                    "node_id":node.node_id,
        },
    )
)
        thread.start()
        return 

    def _count_dispatch_attempt(self, job_id, job):
        """
        Every real dispatch -- first attempt or a retry -- reaches this
        exactly once, after the node(s) have been successfully claimed
        (submit_job only ever queues; scheduler_loop and recover_jobs
        are the only callers of assign_job). Counting here is what makes
        the cap in recover_jobs/retry_job/retry_failed_jobs correct: a
        pass that found no eligible node, or lost the race for one, is
        not an attempt.
        """
        job["attempt_number"] = job.get("attempt_number", 0) + 1
        self.scheduler_stats.dispatched()
        # First dispatch only: submit -> first dispatch is the queue wait
        # (later attempts are retries, not waiting in line).
        job.setdefault("first_dispatched_at", datetime.now(UTC).isoformat())
        self._dispatch_failure_reported.discard(job_id)

    def _assign_replicated_job(self, job_id, job, verify_cfg):
        """
        Claim N independent idle nodes for a verify-tagged job and
        dispatch _run_replicated_job on them, instead of the single
        node + _run_job path assign_job normally takes.

        Each scheduler.select_node() call is independently atomic
        (see NodeRegistry.claim_best_idle_node) -- calling it N times
        in a row can never claim the same node twice, since a node
        this call just claimed is marked busy before the lock is
        released and so is no longer idle for the next call. If fewer
        than N nodes are available, every node already claimed in
        this attempt is released back to idle before raising, so a
        failed replicated dispatch never leaves nodes stranded busy
        with nothing actually running on them.
        """
        replicas = verify_cfg.get("replicas", 2)
        nodes = []

        for _ in range(replicas):
            node = self.scheduler.select_node(
                requires=job.get("requires"), org_id=job.get("org_id"),
                require_sandbox=self._must_sandbox(job),
                shared_pool=self._shared_pool_allowed(job),
            )
            if node is None:
                for claimed in nodes:
                    claimed.status = "idle"
                    try:
                        self.registry.heartbeat(
                            claimed.node_id, "idle", claimed.heartbeat()["timestamp"]
                        )
                    except ValueError:
                        pass
                raise RuntimeError(
                    f"Only {len(nodes)}/{replicas} nodes available to satisfy "
                    f"job '{job_id}'s verification replica count "
                    f"(requires={job.get('requires')})."
                )
            nodes.append(node)

        self._note_execution_pool(job, nodes)
        for node in nodes:
            node.status = "busy"
            try:
                self.registry.heartbeat(
                    node.node_id, "busy", node.heartbeat()["timestamp"]
                )
            except ValueError:
                # This node was deregistered in the window between being
                # claimed and this heartbeat call -- release every other
                # claimed node the same way a failed initial claim does
                # above, then let assign_job's caller retry, same
                # recoverable-condition contract as the single-node path.
                for other in nodes:
                    if other is node:
                        continue
                    other.status = "idle"
                    try:
                        self.registry.heartbeat(
                            other.node_id, "idle", other.heartbeat()["timestamp"]
                        )
                    except ValueError:
                        pass
                raise RuntimeError(
                    f"Node '{node.node_id}' was deregistered before it could "
                    f"be assigned as a replica for job '{job_id}'."
                )

        self._count_dispatch_attempt(job_id, job)
        job["status"] = "running"
        # node_id holds the first replica for backward compatibility with
        # every existing job-detail consumer that expects a single node_id;
        # replica_node_ids is the real, complete list.
        job["node_id"] = nodes[0].node_id
        job["replica_node_ids"] = [n.node_id for n in nodes]

        # Captured now, not read fresh inside the thread -- same
        # reasoning as the single-node path's dispatch_attempt_number
        # (see _run_job's docstring): this group dispatch IS attempt
        # dispatch_attempt_number, fixed at launch time, so
        # _run_replicated_job can tell a late/stale group outcome (the
        # job having since moved to a newer attempt) from its own
        # current one.
        dispatch_attempt_number = job["attempt_number"]

        thread = threading.Thread(
            target=self._run_replicated_job_guarded,
            args=(nodes, job_id, dispatch_attempt_number),
            daemon=True,
        )

        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_STARTED",
                source="Scheduler",
                payload={
                    "job_id": job_id,
                    "node_id": nodes[0].node_id,
                    "replica_node_ids": job["replica_node_ids"],
                },
            )
        )
        thread.start()

    def _attested_node_id(self, node_id):
        """
        The mTLS-authenticated identity the control plane has on file
        for `node_id`, if any -- see grpc_transport.py's Register
        handler (only ever sets this after verifying the connecting
        certificate's Common Name matches the claimed node_id) and
        NodeRepository.upsert's auth_fingerprint COALESCE handling
        (preserves it across later registration calls that don't pass
        one, e.g. register_agent's own post-Register upsert).

        Returns None -- not an error -- when there's no control_plane
        at all, when this node_id has no row yet, or when it connected
        over a transport with no cryptographic identity (e.g.
        LocalTransport, used for in-process/dev/test nodes). Passing
        None through to create_receipt()/generate_execution_proof()
        means "nothing to attest," not "attested and empty" -- see
        their docstrings.
        """
        if self.control_plane is None:
            return None
        try:
            info = self.control_plane.nodes.get(node_id)
        except Exception as e:
            _log_line(f"[WARN] Could not look up auth_fingerprint for '{node_id}': {e!r}")
            return None
        if info is None:
            return None
        return info.get("auth_fingerprint")

    def _build_worker_attestation(self, result, node_id):
        """
        Turns the raw worker_attestation_payload_json/
        worker_attestation_signature fields GrpcTransport.send_job
        passed through (see its own comment -- transport just moves
        bytes, doesn't verify them) into the dict
        verifier.create_receipt expects, by looking up node_id's
        currently-registered Ed25519 public key (see
        gcon.execution.worker_identity and the node_ed25519_public_key
        migration) and attaching it alongside.

        Returns None -- not an error -- when there's nothing to
        attach: no attestation on this result at all (older agent
        build, or LocalTransport, which has no per-node identity), no
        control_plane to look a public key up in, or no public key on
        file for this node. create_receipt treats None as "no
        worker_attestation block," not "attested and empty."
        Deliberately does NOT verify the signature here -- that's
        validate_worker_attestation's job, on demand, every time it's
        asked, never a value computed once and trusted forever (see
        its own docstring for why).
        """
        payload_json = result.get("worker_attestation_payload_json")
        signature = result.get("worker_attestation_signature")
        if not payload_json or not signature or self.control_plane is None:
            return None
        try:
            info = self.control_plane.nodes.get(node_id)
        except Exception as e:
            _log_line(f"[WARN] Could not look up ed25519_public_key for '{node_id}': {e!r}")
            return None
        public_key_pem = info.get("ed25519_public_key") if info else None
        if not public_key_pem:
            return None
        try:
            payload = json.loads(payload_json)
        except (TypeError, ValueError) as e:
            _log_line(f"[WARN] Malformed worker_attestation_payload_json for '{node_id}': {e!r}")
            return None
        if isinstance(payload, dict) and payload.get("image"):
            # One short line per job that ran in a container, searchable in the event log by event_type
            # "job_image", job_id, node_id or the image text.
            image_id = str(payload.get("image_id") or "")
            self.telemetry.info(
                f"[IMAGE] job={payload.get('job_id')} node={node_id} image={payload['image']} id={image_id[7:19] or '-'}",
                event_type="job_image", job_id=payload.get("job_id"), node_id=node_id,
                payload={"image": payload["image"], "image_id": image_id or None},
            )
        return {"payload": payload, "signature": signature, "public_key_pem": public_key_pem}

    def _persist_receipt(self, job_id, receipt, attempt_id, node_id, trace_id=None):
        """Save a signed receipt to the database. Tries three times (a locked or briefly unreachable database is the
        usual cause; the save is idempotent, keyed on the receipt's hash), and if it still fails says so as an
        event of type "receipt_persist_failed": until it is saved, the receipt exists only in memory and is lost on
        a restart. Never raises, and never changes the job's outcome. Returns True when saved."""
        last_error = None
        for pause in (0, 0.2, 0.6):
            if pause:
                time.sleep(pause)
            try:
                self.control_plane.receipts.upload(
                    job_id=job_id,
                    payload=receipt,
                    receipt_hash=self.verifier.hash_data(receipt),
                    attempt_id=attempt_id,
                    node_id=node_id,
                    signature=receipt["proof"]["signature"],
                )
                return True
            except Exception as e:
                last_error = e
        self.telemetry.error(
            f"[ERROR] Receipt for job '{job_id}' on '{node_id}' could not be saved after 3 tries and is lost if the "
            f"coordinator restarts: {last_error!r}",
            event_type="receipt_persist_failed", trace_id=trace_id, job_id=job_id, node_id=node_id,
            payload={"error": repr(last_error)},
        )
        return False

    def receive_receipt(self, job_id, receipt):
        """
        Store a receipt for a completed job.
        """

        if job_id not in self.jobs:
            raise ValueError(f"Job '{job_id}' does not exist.")

        with self.receipts_lock:
            self.receipts[job_id] = receipt
            # A fresh/overwritten receipt invalidates any cached
            # verification result from a previous receipt that used
            # to live at this job_id -- see _receipt_verified_cache --
            # and its contribution to the running totals, since those
            # totals must stay in lockstep with the cache's contents.
            had_cached = self._receipt_verified_cache.pop(job_id, None)
            if had_cached is True:
                self._verified_receipt_count -= 1
            elif had_cached is False:
                self._unverified_receipt_count -= 1
            # Queue it for verification -- picked up either by the next
            # health-tick drain or by the next get_receipts() call,
            # whichever comes first.
            self._pending_receipt_ids.append(job_id)

        _log_line(f"Receipt received for job '{job_id}'.")

    def receive_replica_receipt(self, job_id, receipt, is_primary):
        """
        Store one replica's independently-signed receipt in the
        per-replica trail (self.replica_receipts), for a verify-tagged
        job. Called once per node that completed, from
        _run_replicated_job -- unlike receive_receipt (which always
        overwrites the single job_id -> receipt slot), this appends,
        so every replica's own signed record survives even though
        they all share the same job_id.

        `is_primary` additionally routes this same receipt through
        receive_receipt() -- storing it in self.receipts too -- so
        every existing consumer of self.receipts (get_receipts,
        get_receipt_detail, the health-check verification cache, the
        dashboard) keeps working for verify-tagged jobs without
        modification, seeing the first replica's receipt as if it
        were an ordinary single-node job. The complete replica list
        lives only in self.replica_receipts for now; surfacing all N
        receipts in the dashboard/API is follow-up work, not done
        here.
        """
        with self.replica_receipts_lock:
            self.replica_receipts.setdefault(job_id, []).append(receipt)

        if is_primary:
            self.receive_receipt(job_id, receipt)

    def get_job_status(self, job_id):
        """
        Get the current status of a job.
        """

        if job_id not in self.jobs:
            raise ValueError(f"Job '{job_id}' does not exist.")

        return self.jobs[job_id]
    
    def check_cluster_health(self):
        """
        Check node health and recover jobs from failed nodes, then
        sample live health/trust state and publish events for any
        real change (never a hardcoded/synthetic tick) so the
        notification system and Trust Center's history chart stay
        current without polling from the request path.
        """
        offline_nodes = self.registry.check_node_health()

        for node_id in offline_nodes:
            _log_line(f"Node '{node_id}' marked OFFLINE")
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC),
                event_type="NODE_OFFLINE",
                source="Coordinator",
                payload={"node_id": node_id},
            ))
            self.recover_jobs(node_id)

        if self.worker_leases is not None:
            try:
                self.worker_leases.tick()
            except Exception as e:
                # Leases must never affect scheduling or health.
                _log_line(f"[LEASES] tick failed: {e!r}")

        self._sample_health_and_trust()
        self._maybe_sweep_retention()
        self._maybe_sweep_stored_files()

    def _publish_lease_event(self, event_type, payload):
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type=event_type, source="Leases", payload=payload))

    def _maybe_sweep_retention(self):
        """
        Runs the DB-level retention purge (see gcon.persistence
        .retention) at most once every GCON_RETENTION_SWEEP_INTERVAL_
        SECONDS (default 300 = 5 min) -- check_cluster_health ticks
        every 3s, and there is no reason to re-run a DELETE-heavy
        sweep that often. A no-op with no control_plane, or when
        no retention policy is actually configured (RetentionPolicy
        .enabled is False by default -- see its docstring for why
        this stays opt-in).
        """
        if self.control_plane is None:
            return
        interval = float(os.environ.get("GCON_RETENTION_SWEEP_INTERVAL_SECONDS", "300"))
        now = time.monotonic()
        if now - self._last_retention_sweep < interval:
            return
        self._last_retention_sweep = now

        if self._retention_policy is None:
            from gcon.persistence.retention import RetentionPolicy
            self._retention_policy = RetentionPolicy()
        if not self._retention_policy.enabled:
            return
        try:
            removed = self._retention_policy.sweep(self.control_plane)
            if any(removed.values()):
                _log_line(f"[RETENTION] Purged: {removed}")
        except Exception as e:
            _log_line(f"[RETENTION] Sweep failed: {e!r}")

    def _maybe_sweep_stored_files(self):
        """Delete old uploaded code bundles and old job output files from disk, when GCON_FILE_RETENTION_DAYS is set
        (a number of days; unset = keep everything, as before). Same cadence as the database retention sweep
        (GCON_RETENTION_SWEEP_INTERVAL_SECONDS). A bundle or output folder that a queued or running job (or a
        workflow job not yet submitted) still needs is never deleted, whatever its age. Receipts keep the names and
        hashes of what was deleted; the files themselves cannot be downloaded afterwards, and a finished job cannot be
        retried once its bundle is gone. A value that is not a positive number deletes nothing and is logged once."""
        raw = os.environ.get("GCON_FILE_RETENTION_DAYS", "").strip()
        if not raw:
            return
        interval = float(os.environ.get("GCON_RETENTION_SWEEP_INTERVAL_SECONDS", "300"))
        now = time.monotonic()
        if now - self._last_file_sweep < interval:
            return
        self._last_file_sweep = now
        try:
            days = float(raw)
            if not days > 0:
                raise ValueError(raw)
        except ValueError:
            if not self._file_retention_warned:
                self._file_retention_warned = True
                _log_line(f"[RETENTION] GCON_FILE_RETENTION_DAYS={raw!r} is not a positive number of days; stored files are kept.")
            return
        cutoff = time.time() - days * 86400
        try:
            with self.jobs_lock:
                live = [(job_id, job) for job_id, job in self.jobs.items()
                        if str(job.get("status", "")).lower() not in ("completed", "failed", "cancelled")]
                known = set(self.jobs)
            keep_jobs = {job_id for job_id, _ in live}
            keep_bundles = {job.get("code_bundle") for _, job in live if job.get("code_bundle")}
            # A workflow job that has not been submitted yet is not in self.jobs but will need its code.
            for workflow in list(self.workflow_engine.workflows.values()):
                for wjob in workflow.jobs.values():
                    if wjob.job_id not in known and wjob.metadata.get("code_bundle"):
                        keep_bundles.add(wjob.metadata["code_bundle"])
            bundles = self.code_store.purge_older_than(cutoff, keep_bundles)
            outputs = self.output_store.purge_older_than(cutoff, keep_jobs)
            if bundles or outputs:
                _log_line(f"[RETENTION] Deleted {bundles} stored code bundle(s) and {outputs} job output folder(s) "
                          f"older than {days:g} day(s).")
        except Exception as e:
            _log_line(f"[RETENTION] Stored-file sweep failed: {e!r}")

    def _sample_health_and_trust(self):
        """
        Compute live health + trust exactly once per tick, record the
        trust sample, and publish an event only when the observed
        state actually changes (state transition or a receipt that
        newly failed/regained verification).
        """
        health = self.health_service.compute()
        # Verify only what's arrived since the last tick instead of
        # rebuilding the full receipts list every 3s -- see
        # _drain_pending_receipt_verifications. get_receipts() (full
        # list, still O(total receipts)) stays reserved for the
        # dashboard/API callers that actually need every receipt
        # rendered, which run at human/request cadence, not a fixed
        # timer that only gets tighter as history grows.
        newly_verified = self._drain_pending_receipt_verifications()
        with self.receipts_lock:
            verified_count = self._verified_receipt_count
            total_count = verified_count + self._unverified_receipt_count
        trust = self.health_service.compute_trust(
            verified_count=verified_count, total_count=total_count
        )

        self._trust_history.append({
            "timestamp": trust["computed_at"],
            "score": trust["trust_score"],
        })

        state = health["state"]
        if state != self._last_health_state:
            if self._last_health_state is not None:
                if state == "healthy":
                    self.event_bus.publish(Event(
                        event_type=EventType.HEALTH_RECOVERED,
                        source="HealthService",
                        payload={"state": state, "reason": health["reason"]},
                    ))
                else:
                    event_type = (
                        EventType.HEALTH_CRITICAL if state == "critical"
                        else EventType.HEALTH_DEGRADED
                    )
                    self.event_bus.publish(Event(
                        event_type=event_type,
                        source="HealthService",
                        payload={"state": state, "reason": health["reason"]},
                    ))
            self._last_health_state = state

        # Each receipt is verified exactly once, ever (see
        # _receipt_verified_cache), so a receipt_id can only ever
        # appear here on the single tick it was first verified --
        # equivalent to the old "re-check every receipt every tick"
        # loop in outcome (the FAILED/RECOVERED events still only fire
        # once per transition), just without redundantly re-examining
        # every already-known receipt on every subsequent tick.
        for job_id, receipt, is_valid in newly_verified:
            receipt_id = receipt.get("receipt_id", job_id)
            if not is_valid:
                if receipt_id not in self._known_unverified_receipt_ids:
                    self._known_unverified_receipt_ids.add(receipt_id)
                    self.event_bus.publish(Event(
                        event_type=EventType.RECEIPT_VERIFICATION_FAILED,
                        source="Verifier",
                        payload={"receipt_id": receipt_id, "job_id": job_id},
                    ))
                    # Slash the node that produced this receipt -- see
                    # gcon.execution.staking module docstring for why
                    # this specific trigger (a bad/missing HMAC
                    # signature) and not ordinary job failure. A no-op
                    # if this coordinator has no control_plane, or the
                    # node has nothing bonded.
                    if self.stake_ledger is not None:
                        node_id = receipt.get("agent_id")
                        if node_id:
                            slashed = self.stake_ledger.slash_for_failed_verification(
                                node_id, job_id=job_id, receipt_id=receipt_id,
                            )
                            if slashed is not None:
                                self.event_bus.publish(Event(
                                    event_type=EventType.NODE_STAKE_SLASHED,
                                    source="StakeLedger",
                                    payload={
                                        "node_id": node_id,
                                        "amount": slashed["slashed_total"],
                                        "reason": "failed_receipt_verification",
                                        "job_id": job_id,
                                        "receipt_id": receipt_id,
                                    },
                                ))
                    # Auto-quarantine a node whose receipts fail
                    # verification GCON_QUARANTINE_AFTER_FAILURES times
                    # in a row -- see registry.py's set_quarantined for
                    # what quarantine actually does. Independent of
                    # staking (stake_ledger may be None/disabled while
                    # this still runs, and vice versa): they're two
                    # separate consequences of the same failure, not
                    # one gating the other. No-op while
                    # _quarantine_after_failures is 0 (the default).
                    if self._quarantine_after_failures > 0:
                        node_id = receipt.get("agent_id")
                        if node_id:
                            self._register_verification_failure(node_id, job_id)
            elif receipt_id in self._known_unverified_receipt_ids:
                self._known_unverified_receipt_ids.discard(receipt_id)
                self.event_bus.publish(Event(
                    event_type=EventType.RECEIPT_VERIFICATION_RECOVERED,
                    source="Verifier",
                    payload={"receipt_id": receipt_id, "job_id": receipt.get("job_id", job_id)},
                ))

            if is_valid and self._quarantine_after_failures > 0:
                # A good receipt clears this node's failure streak,
                # whether or not it was the specific
                # RECEIPT_VERIFICATION_RECOVERED transition above --
                # an ordinary node that's never failed still needs its
                # (empty) streak left alone, and a node recovering
                # after one bad receipt shouldn't carry that single
                # strike forward into a future unrelated failure.
                node_id = receipt.get("agent_id")
                if node_id:
                    with self._quarantine_lock:
                        self._node_verification_failure_streak.pop(node_id, None)

    def _register_verification_failure(self, node_id, job_id):
        """
        Record one more consecutive receipt-verification failure for
        `node_id` and quarantine it (registry.py's set_quarantined)
        once GCON_QUARANTINE_AFTER_FAILURES is reached. Called from
        check_cluster_health's newly-failed-receipt handling, once per
        transition to failed -- see that call site for why this
        specific hook point and not _commit_receipt_verification
        (which fires from two different callers and would risk
        double-counting the same receipt).
        """
        with self._quarantine_lock:
            streak = self._node_verification_failure_streak.get(node_id, 0) + 1
            self._node_verification_failure_streak[node_id] = streak
            if streak < self._quarantine_after_failures:
                return
            # Reset now, under the same lock acquisition -- so
            # clearing the quarantine later starts counting fresh
            # rather than immediately re-triggering on the very next
            # single failure.
            self._node_verification_failure_streak.pop(node_id, None)

        try:
            self.registry.set_quarantined(
                node_id, True,
                reason=f"{streak} consecutive receipt verification failures (last: job '{job_id}')",
            )
        except ValueError:
            # Node was removed/went offline between the failure and
            # this check -- nothing left to quarantine.
            return

        _log_line(f"[QUARANTINE] node '{node_id}' auto-quarantined after {streak} consecutive verification failures")
        self.event_bus.publish(Event(
            event_type=EventType.NODE_QUARANTINED,
            source="Coordinator",
            payload={"node_id": node_id, "job_id": job_id, "consecutive_failures": streak},
        ))

    def get_trust_score(self):
        """
        Return the current live trust score. Also used as the read
        path for /trust-center and the dashboard hero, so the number
        shown to a user is always freshly computed, not the
        background sample.
        """
        return self.health_service.compute_trust()

    def get_trust_history(self, limit=100):
        """
        Return the recorded trust-score time series, newest last,
        for the Trust Center's history chart. Entirely built from
        real samples taken by check_cluster_health(); empty until
        the coordinator has been running long enough to take one.
        """
        return list(self._trust_history)[-limit:]

    
    def on_node_disconnected(self, node_id):
        """
        Handle an immediate, known disconnect (e.g. the gRPC stream
        for this node closed) rather than waiting for the heartbeat
        timeout to notice.

        Mirrors what check_cluster_health()/registry.check_node_health()
        do for a *silently* lost node -- mark it offline in the
        registry (which also removes it from
        registry.available_nodes(), so the scheduler's pool can never
        dispatch new work to it) and recover any job it was running --
        but does so immediately instead of waiting out the full
        heartbeat window, during which a node we already know is gone
        could otherwise still be selected by the scheduler.
        """
        changed = self.registry.mark_offline(node_id)
        if not changed:
            # Either never registered with this coordinator's scheduler
            # (e.g. only ever known at the transport layer) or already
            # offline -- nothing further to do.
            return

        _log_line(f"Node '{node_id}' marked OFFLINE (disconnected)")
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC),
            event_type="NODE_OFFLINE",
            source="Coordinator",
            payload={"node_id": node_id, "reason": "disconnected"},
        ))
        self.recover_jobs(node_id)

    def recover_jobs(self, node_id):
        """
        Recover unfinished jobs assigned to a failed node.
        """

        _log_line(f"Recovering jobs from '{node_id}'...")
        with self.jobs_lock:

            for job_id, job in list(self.jobs.items()):

                if job["node_id"] == node_id and job["status"] == "running":

                    if job.get("attempt_number", 0) >= self._max_job_attempts:
                        # Already tried self._max_job_attempts times
                        # (assign_job increments attempt_number on
                        # every dispatch, including this job's
                        # original one) -- reassigning again would be
                        # an unbounded retry loop for a job that keeps
                        # losing its worker or keeps failing. Mark it
                        # permanently failed instead, with a message
                        # that says why, rather than silently retrying
                        # forever or leaving it stuck.
                        _log_line(
                            f"Job '{job_id}' lost node '{node_id}' after "
                            f"{job.get('attempt_number', 0)} attempt(s) -- "
                            f"max ({self._max_job_attempts}) reached, not retrying."
                        )
                        job["status"] = "failed"
                        job["node_id"] = None
                        job["completed_at"] = datetime.now(UTC).isoformat()
                        job["result"] = {
                            "status": "error",
                            "message": (
                                f"Exceeded max attempts "
                                f"({self._max_job_attempts}); last attempt "
                                f"lost its worker node ('{node_id}')."
                            ),
                        }
                        self._persist_job_status(job_id, job)
                        self.event_bus.publish(Event(
                            timestamp=datetime.now(UTC),
                            event_type="JOB_FAILED",
                            source="Coordinator",
                            payload={
                                "job_id": job_id,
                                "node_id": node_id,
                                "reason": "max_attempts_exceeded",
                            },
                        ))
                        continue

                    _log_line(f"Recovering job '{job_id}'")

                    # Reset the job
                    job["status"] = "pending"
                    job["node_id"] = None

                    # Reassign the job -- only for the job(s) we just
                    # reset above, not every job in self.jobs. This
                    # used to run unconditionally for the whole
                    # collection (a stray indent had it outside the
                    # `if`), which meant every recovery pass silently
                    # tried to re-assign every already-pending/running/
                    # completed job in the cluster too.
                    try:
                        self.assign_job(job_id)
                        _log_line(f"Job '{job_id}' reassigned successfully.")
                    except RuntimeError as e:
                        # No idle node exists at this exact instant
                        # (e.g. the only other node hasn't registered
                        # yet). This is scheduler_loop's own normal
                        # "nothing available right now" case -- see
                        # its docstring -- and it always requeues via
                        # queue_job() rather than dropping the job.
                        # This call site did not: it left the job
                        # sitting at status="pending" without ever
                        # putting it back on self.job_queue, so
                        # nothing -- not scheduler_loop, not a later
                        # capacity change -- would ever look at it
                        # again. Found via a real end-to-end test
                        # (kill the only node mid-job, bring up a
                        # replacement a moment later): the job stayed
                        # "pending" forever instead of picking up the
                        # replacement once it registered. Matches
                        # scheduler_loop's handling now: requeue and
                        # let the normal dispatch loop retry it once a
                        # node is actually idle.
                        _log_line(f"Recovery failed for '{job_id}': {e} -- requeuing.")
                        self.queue_job(job_id)
    
    
    def receive_heartbeat(self, heartbeat, worker_reported=False):
        """
        Process a heartbeat received from a node.
        """
        node_id = heartbeat["node_id"]
        status = heartbeat["status"]

        self.registry.heartbeat(
            heartbeat["node_id"],
            heartbeat["status"],
            heartbeat["timestamp"],
            worker_reported=worker_reported,
        )

        _log_line(f"Heartbeat received from {node_id} ({status})")
    
    def receive_resource_report(self, resources, worker_reported=False):
        """
        Process a resource report received from a node.

        `resources` must carry node_id/running_jobs/status/timestamp;
        cpu/memory/gpu_* are optional -- see registry.py's
        update_node_resources docstring for why (RemoteNodeProxy
        genuinely has no cpu/memory data of its own to report).
        """

        node_id = resources["node_id"]

        self.registry.update_node_resources(node_id, resources, worker_reported=worker_reported)

        cpu = resources.get("cpu")
        memory = resources.get("memory")
        _log_line(
            f"Resources updated for {node_id} "
            f"(CPU: {cpu if cpu is not None else 'unchanged'}%, "
            f"Memory: {memory if memory is not None else 'unchanged'}%, "
            f"Jobs: {resources['running_jobs']})"
    )
        
    def dashboard(self):
        dashboard = Dashboard(self)

        self.event_bus.subscribe(dashboard.handle_event)

        dashboard.refresh()
        dashboard.display()

        return dashboard
    
    def _advance_workflow(self, job_id, job, success, cancelled=None):
        """A job ended: advance its workflow's DAG (if it has one), then give any workflow job of the same
        organization that the concurrent-job cap was holding back a chance, since this job's slot is free."""
        self._advance_workflow_dag(job_id, job, success, cancelled)
        org_id = job.get("org_id")
        if org_id is not None:
            try:
                self.workflow_engine.retry_deferred(org_id)
            except Exception as e:
                _log_line(f"[WARN] retrying deferred workflow jobs for org '{org_id}' failed: {e}")

    def _advance_workflow_dag(self, job_id, job, success, cancelled=None):
        """
        If `job` belongs to a workflow, tell the workflow engine it
        finished so the DAG actually advances -- dispatching newly-
        unblocked dependents on success, or blocking them on failure.

        Without this call, workflow_engine.process_completed_job()/
        process_failed_job() are never invoked by anything: a
        workflow's jobs would each run exactly once (its initial root
        jobs) and nothing downstream in the DAG would ever be
        submitted, silently stalling every workflow after its first
        layer. Best-effort: workflow bookkeeping must never prevent
        the job itself from being recorded as completed/failed above,
        so any failure here is caught and logged rather than raised.
        """
        workflow_id = job.get("workflow_id")
        if not workflow_id:
            return

        # A job that did not succeed because someone cancelled it is
        # CANCELLED to the DAG, not FAILED. _run_job's failure paths all call
        # this with success=False, so cancel_requested is the signal.
        if cancelled is None:
            cancelled = (not success) and bool(job.get("cancel_requested"))

        try:
            engine = self.workflow_engine
            workflow = engine.workflows.get(workflow_id)
            dag = engine.dags.get(workflow_id)
            state = engine.states.get(workflow_id)
            if workflow is None or dag is None or state is None:
                return

            if success:
                engine.process_completed_job(workflow, dag, state, job_id)
            elif cancelled:
                engine.process_cancelled_job(dag, state, job_id)
            else:
                engine.process_failed_job(dag, state, job_id)
        except Exception as e:
            _log_line(f"[WARN] workflow advancement failed for job "
                  f"'{job_id}' (workflow '{workflow_id}'): {e}")

    def _run_job_guarded(self, node, job_id, dispatch_attempt_number):
        """Run `_run_job` so that an unexpected exception can never strand the job.

        Only part of `_run_job` is inside a try block. An exception anywhere else (recording the worker's
        resources, capping the result, a bug in a later step) used to end the thread silently: the job stayed
        "running" forever while its worker showed idle, and nothing ever recovered it.
        """
        try:
            self._run_job(node, job_id, dispatch_attempt_number)
        except Exception as e:
            self._fail_stranded_job(job_id, dispatch_attempt_number, [node], e)

    def _run_replicated_job_guarded(self, nodes, job_id, dispatch_attempt_number):
        try:
            self._run_replicated_job(nodes, job_id, dispatch_attempt_number)
        except Exception as e:
            self._fail_stranded_job(job_id, dispatch_attempt_number, list(nodes), e)

    def _fail_stranded_job(self, job_id, dispatch_attempt_number, nodes, error):
        """Last resort for a runner thread that died: free its workers and, if the job is still running on this
        very attempt, end it as failed with the reason, so the customer sees an outcome instead of "running".
        A job that already reached a final state (or moved to a newer attempt) is left exactly as it is."""
        job = self.jobs.get(job_id)
        trace_id = job.get("trace_id") if job else None
        try:
            self.telemetry.error(
                f"[ERROR] The runner for '{job_id}' (attempt {dispatch_attempt_number}) failed unexpectedly: {error!r}",
                event_type="job_runner_crashed", trace_id=trace_id, job_id=job_id,
                payload={"dispatch_attempt_number": dispatch_attempt_number, "error": repr(error)},
            )
        except Exception:
            pass
        for node in nodes:
            try:
                node.status = "idle"
                self.registry.heartbeat(node.node_id, "idle", node.heartbeat()["timestamp"])
            except Exception:
                pass
        if job is None:
            return
        with self.jobs_lock:
            if job.get("status") != "running" or job.get("attempt_number") != dispatch_attempt_number:
                return
            cancelled = job.get("cancel_requested", False)
            job["status"] = "cancelled" if cancelled else "failed"
            job["completed_at"] = datetime.now(UTC).isoformat()
            job["result"] = {"status": "error",
                             "message": f"Internal error while recording this job's result: {error}"}
        for step in (
            lambda: self._persist_job_status(job_id, job),
            lambda: self._advance_workflow(job_id, job, success=False),
            lambda: self._dispatch_webhook(job_id, job, "JOB_CANCELLED" if cancelled else "JOB_FAILED"),
            lambda: self.event_bus.publish(Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_CANCELLED" if cancelled else "JOB_FAILED",
                source="Coordinator",
                payload={"job_id": job_id, "error": str(error)})),
            lambda: self._evict_completed_if_over_capacity(),
        ):
            try:
                step()
            except Exception:
                pass

    def _run_job(self, node, job_id, dispatch_attempt_number):
        """
        Execute a job in a background thread.

        `dispatch_attempt_number` is the job["attempt_number"] value
        assign_job() set right before spawning this thread -- this
        specific dispatch's identity. Every mutation of the shared
        `job` dict below holds self.jobs_lock. That lock stops two
        writers from corrupting the dict mid-write, but it does NOT
        stop a *stale* writer: if recover_jobs() reassigns this job to
        a second attempt while this thread is still blocked on its own
        (now-abandoned) network call, this thread eventually unblocks
        -- success or failure -- with an outcome for an attempt the
        job has already moved past. Before the dispatch_attempt_number
        staleness check below, that outcome still got written
        unconditionally: a dead first attempt's late failure could
        silently overwrite a second attempt's real, in-progress-or-
        completed result. Found via a real two-node kill/replace
        integration test (see
        tests/transport/test_coordinator_receipt_attempt_linking.py).
        Every job-state/workflow/notification side effect below is
        skipped when this dispatch is no longer current; freeing the
        node back to idle happens regardless, since the node really is
        free either way, and a successful-but-stale result's receipt
        is still recorded (see the success branch) so "what happened
        on every attempt" stays answerable even for a stale one.
        """

        job = self.jobs[job_id]

        # Only "staged" jobs need anything communicated to the agent
        # itself -- "resourced"'s `requires` was already consumed by
        # the scheduler back in assign_job(), before this node was
        # even chosen, so it has no reason to travel any further.
        dispatch_metadata = self._dispatch_metadata(job)

        try:
            response = self.communication.send_job(
                node.node_id,
                job_id,
                job["command"],
                timeout=self._job_timeout_seconds(job),
                metadata=dispatch_metadata,
            )

            result = response["result"]
            # See Transport.send_job's docstring -- real (GrpcTransport)
            # dispatches carry the job_attempts row id created for this
            # specific attempt; None on LocalTransport, which has no
            # durable attempt tracking.
            attempt_id = response.get("attempt_id")

        except Exception as e:
            if isinstance(e, NodeUnavailableError) and not job.get("cancel_requested", False):
                # The worker went away -- disconnected mid-job, was removed,
                # or wasn't reachable at dispatch. That says nothing about
                # whether the JOB is bad, so it must not be failed here.
                # Hand it to the same recovery the disconnect / heartbeat-
                # timeout path runs (requeue on another node, bounded by
                # GCON_MAX_JOB_ATTEMPTS).
                #
                # This used to fail the job outright, and that raced
                # on_node_disconnected() -> recover_jobs(): both fire from
                # the same lost connection, and if this handler won, the job
                # was already terminal by the time recovery looked for it, so
                # it was never requeued (a real worker SIGKILL failed a job
                # permanently in ~8% of runs, on the original code too).
                # recover_jobs() is safe to call from either side: it only
                # touches jobs still "running" on this node, so whichever
                # runs second finds nothing to do. The node is deliberately
                # NOT set back to idle -- it is gone, and the registry's
                # offline handling owns its state.
                self.telemetry.warning(
                    f"[RECOVER] Worker '{node.node_id}' was lost while running "
                    f"'{job_id}' (attempt {dispatch_attempt_number}): {e} -- "
                    "handing the job to recovery instead of failing it.",
                    event_type="worker_lost_mid_job", trace_id=job.get("trace_id"),
                    job_id=job_id, node_id=node.node_id,
                    payload={"dispatch_attempt_number": dispatch_attempt_number, "error": str(e)},
                )
                self.recover_jobs(node.node_id)
                return

            # Anything going wrong here (network error, agent crash,
            # bad response shape, etc.) must NOT leave the job
            # "running" and the node "busy" forever.
            self.telemetry.error(
                f"[ERROR] _run_job failed for '{job_id}' on "
                f"'{node.node_id}': {e}",
                event_type="job_execution_failed", trace_id=job.get("trace_id"),
                job_id=job_id, node_id=node.node_id, payload={"error": str(e)},
            )

            # Best-effort: tell the node to stop the job before freeing
            # it back to idle. Without this, a dispatch that failed
            # from the *coordinator's* side (timeout, bad response,
            # etc.) while the agent is genuinely still alive and
            # working leaves that subprocess running orphaned on the
            # node -- which the scheduler can now immediately hand a
            # second job to, since nothing here ever told it to stop.
            # At scale, dispatch timeouts are a certainty, not an edge
            # case, so this isn't a rare double-booking: it's a
            # standing resource-contention risk that gets worse the
            # longer a busy cluster runs. cancel_job() itself never
            # blocks long (it either fails fast on an unreachable node
            # or fires a one-way message on the stream -- see
            # grpc_transport.py), and any failure here must not stop
            # this method from still freeing the node/failing the job
            # below, since a node the agent genuinely can't reach isn't
            # made worse by a cancel it'll never receive.
            try:
                self.communication.cancel_job(node.node_id, job_id)
            except Exception as cancel_error:
                self.telemetry.warning(
                    f"[WARN] best-effort cancel_job failed for "
                    f"'{job_id}' on '{node.node_id}' (proceeding "
                    f"anyway): {cancel_error}"
                )

            with self.jobs_lock:
                is_stale = job.get("attempt_number") != dispatch_attempt_number

            if is_stale:
                # See _run_job's docstring. The job has already moved
                # to a newer attempt (recover_jobs reassigned it while
                # this dispatch was still in flight) -- this failure
                # belongs to an attempt that's no longer current, so
                # it must not touch job state, advance the workflow,
                # fire a JOB_FAILED/JOB_CANCELLED notification, or
                # persist a status the job doesn't actually have.
                # Freeing the node is still correct: it really is idle
                # now, independent of which attempt this was.
                self.telemetry.warning(
                    f"[STALE] Discarding a failure for '{job_id}' "
                    f"attempt {dispatch_attempt_number} on "
                    f"'{node.node_id}' -- job is now on attempt "
                    f"{job.get('attempt_number')}: {e}",
                    event_type="stale_attempt_discarded", trace_id=job.get("trace_id"),
                    job_id=job_id, node_id=node.node_id,
                    payload={"dispatch_attempt_number": dispatch_attempt_number, "error": str(e)},
                )
                node.status = "idle"
                self.registry.heartbeat(
                    node.node_id, "idle", node.heartbeat()["timestamp"]
                )
                self._evict_completed_if_over_capacity()
                return

            self._advance_workflow(job_id, job, success=False)

            with self.jobs_lock:
                cancelled = job.get("cancel_requested", False)
                job["status"] = "cancelled" if cancelled else "failed"
                job["completed_at"] = datetime.now(UTC).isoformat()
                job["result"] = {"status": "error", "message": str(e)}
            self._persist_job_status(job_id, job)
            self._dispatch_webhook(job_id, job, "JOB_FAILED" if job["status"] == "failed" else "JOB_CANCELLED")

            node.status = "idle"
            self.registry.heartbeat(
                node.node_id,
                "idle",
                node.heartbeat()["timestamp"]
            )

            self.event_bus.publish(
                Event(
                    timestamp=datetime.now(UTC),
                    event_type="JOB_CANCELLED" if cancelled else "JOB_FAILED",
                    source="Coordinator",
                    payload={
                        "job_id": job_id,
                        "node_id": node.node_id,
                        "error": str(e),
                    },
                )
            )
            self._evict_completed_if_over_capacity()
            return

        node.status = "idle"

        self.registry.heartbeat(
            node.node_id,
            "idle",
            node.heartbeat()["timestamp"]
        )

        heartbeat = node.heartbeat()
        self.receive_heartbeat(heartbeat)

        resources = node.report_resources()
        self.receive_resource_report(resources)

        result = cap_result(result)
        result = self._enforce_sandbox_evidence(job_id, job, node, result)

        with self.jobs_lock:
            is_stale = job.get("attempt_number") != dispatch_attempt_number

        if is_stale and result["status"] != "success":
            # See _run_job's docstring. A failed/cancelled outcome for
            # an attempt that's no longer current carries nothing
            # worth recording on its own (no receipt is created for a
            # non-success result either way) -- discard, same as the
            # exception-path staleness check above.
            self.telemetry.warning(
                f"[STALE] Discarding a non-success result for '{job_id}' "
                f"attempt {dispatch_attempt_number} on '{node.node_id}' "
                f"-- job is now on attempt {job.get('attempt_number')}.",
                event_type="stale_attempt_discarded", trace_id=job.get("trace_id"),
                job_id=job_id, node_id=node.node_id,
                payload={"dispatch_attempt_number": dispatch_attempt_number},
            )
            self._evict_completed_if_over_capacity()
            return

        if is_stale:
            # A genuinely successful result, just late -- the job has
            # already been resolved by a newer attempt. Job state,
            # the webhook, and the JOB_COMPLETED notification all
            # belong to whichever attempt is actually current (it
            # already fired them, or will) -- not touched here. The
            # receipt below is still created and persisted, tagged
            # with this attempt's own attempt_id, so "what happened on
            # every attempt" stays a real, durable answer even for a
            # stale one instead of the outcome just vanishing.
            self.telemetry.warning(
                f"[STALE] A successful result arrived for '{job_id}' "
                f"attempt {dispatch_attempt_number} on '{node.node_id}' "
                f"after the job moved to attempt "
                f"{job.get('attempt_number')} -- recording its receipt, "
                f"not touching job state.",
                event_type="stale_attempt_discarded", trace_id=job.get("trace_id"),
                job_id=job_id, node_id=node.node_id,
                payload={"dispatch_attempt_number": dispatch_attempt_number},
            )
        elif result["status"] != "success":
            self._finalize_job_outcome(job_id, job, node, result)
        # A successful, current attempt is finalized further down, once its
        # receipt has been created -- see _finalize_job_outcome.

        if result["status"] == "success":
            # Generate a real, cryptographically signed receipt for
            # this execution using the coordinator's shared verifier
            # instance (so later verification uses the same key).
            try:
                # dataset_artifacts (declared at submission -- IDs of
                # artifacts already registered with this coordinator,
                # see submit_job) get folded into input_hash alongside
                # the command itself, so which exact data version fed
                # this run is part of the tamper-evident record, not
                # just the command string. Falls back to hashing the
                # command alone (today's behavior, byte-identical)
                # when a job declares none.
                dataset_artifacts = job.get("dataset_artifacts") or []
                if dataset_artifacts:
                    dataset_hashes = []
                    for artifact_id in dataset_artifacts:
                        artifact = self.artifact_registry.get_artifact(artifact_id)
                        if artifact:
                            dataset_hashes.append(artifact.sha256)
                    input_hash = self.verifier.hash_data({
                        "command": job["command"],
                        "dataset_artifacts": dataset_hashes,
                    })
                else:
                    input_hash = self.verifier.hash_data(job["command"])
                output_hash = self.verifier.hash_data(result.get("stdout", ""))
                receipt = self.verifier.create_receipt(
                    job_id, node.node_id, result, input_hash, output_hash,
                    attested_node_id=self._attested_node_id(node.node_id),
                    worker_attestation=self._build_worker_attestation(result, node.node_id),
                    **self._bundle_receipt_fields(job_id, job, node.node_id),
                )
                # Unsigned sibling field, same precedent as
                # execution_proof/usage/policy_report -- lets a later
                # validate_proof() call (see
                # _drain_pending_receipt_verifications) look up this
                # job's trace_id straight off the receipt itself,
                # without a separate job_id->trace_id lookup that could
                # go stale once a job is evicted from self.jobs (see
                # _evict_completed_if_over_capacity).
                receipt["trace_id"] = job.get("trace_id")
                self.receive_receipt(job_id, receipt)

                # Persist this coordinator-signed receipt so it survives
                # a restart. Before this fix, nothing here ever reached
                # the control-plane DB -- the only receipt that did was
                # the separate, incompatible one agent_daemon.py used to
                # upload independently (Ed25519, signature nested one
                # level differently than this HMAC scheme expects), so
                # restore_from_persistence() had only the unverifiable
                # copy to reload after every restart. That agent-side
                # upload has been removed (see agent_daemon.py) now that
                # the coordinator's own signed receipt -- the one
                # verify_all_receipts()/validate_proof() actually
                # check -- is the one being saved here.
                if self.control_plane is not None:
                    self._persist_receipt(job_id, receipt, attempt_id, node.node_id, job.get("trace_id"))

                self.event_bus.publish(Event(
                    timestamp=datetime.now(UTC),
                    event_type="RECEIPT_GENERATED",
                    source="Coordinator",
                    payload={"job_id": job_id, "node_id": node.node_id},
                ))

                # Evaluate the now-signed receipt against policy.json
                # (max runtime/CPU/memory, GPU requirement). This is
                # necessarily after-the-fact -- runtime_seconds etc.
                # only exist once the job has already finished -- so a
                # violation can't reject or stop the job (it's already
                # over); it's a trust signal attached to the receipt,
                # surfaced in the dashboard (get_receipt_detail) and,
                # on failure, published as a real notification the
                # same way offline nodes and failed jobs already are.
                policy_report = self.policy_engine.evaluate(receipt)
                if not is_stale:
                    # Only the currently-authoritative attempt's
                    # policy result belongs on job["policy_report"] --
                    # a stale attempt's own result is still evaluated
                    # (its receipt gets one either way) but must not
                    # overwrite what the real, current attempt already
                    # reported.
                    job["policy_report"] = policy_report
                self._record_policy_result(policy_report, receipt.get("receipt_id"), job_id)
                if not policy_report["trusted"]:
                    failed_checks = [
                        c["message"] for c in policy_report["checks"] if not c["passed"]
                    ]
                    self.telemetry.emit(
                        "policy_violation", trace_id=job.get("trace_id"), level="WARN",
                        job_id=job_id, node_id=node.node_id,
                        payload={"failed_checks": failed_checks},
                    )
                    self.event_bus.publish(Event(
                        timestamp=datetime.now(UTC),
                        event_type="POLICY_VIOLATION",
                        source="Coordinator",
                        payload={
                            "job_id": job_id,
                            "node_id": node.node_id,
                            "failed_checks": failed_checks,
                        },
                    ))
            except Exception as e:
                self.telemetry.warning(
                    f"[WARN] Receipt generation failed for '{job_id}': {e}",
                    event_type="receipt_generation_failed", trace_id=job.get("trace_id"), job_id=job_id,
                    node_id=node.node_id, payload={"error": repr(e)},
                )

            if not is_stale:
                # Announce completion only now, with the receipt already
                # stored (or its creation attempted and logged above), so
                # nothing that reacts to "completed" can look for a receipt
                # that isn't there yet.
                self._finalize_job_outcome(job_id, job, node, result)

            if not is_stale:
                # The is_stale-and-success case already recorded its
                # receipt above; a JOB_COMPLETED notification and
                # workflow advance for it would be wrong -- the
                # current attempt (a different one) already fired
                # these, or will, when it finishes.
                self.event_bus.publish(
                    Event(
                        timestamp=datetime.now(UTC),
                        event_type="JOB_COMPLETED",
                        source="Coordinator",
                        payload={
                            "job_id": job_id,
                            "node_id": node.node_id,
                        },
                    )
                )
                self._advance_workflow(job_id, job, success=True)
        else:
            cancelled = job.get("cancel_requested", False)
            self.event_bus.publish(
                Event(
                    timestamp=datetime.now(UTC),
                    event_type="JOB_CANCELLED" if cancelled else "JOB_FAILED",
                    source="Coordinator",
                    payload={
                        "job_id": job_id,
                        "node_id": node.node_id,
                    },
                )
            )
            self._advance_workflow(job_id, job, success=False)

        self._evict_completed_if_over_capacity()

    def _run_replicated_job(self, nodes, job_id, dispatch_attempt_number):
        """
        Execute a verify-tagged job on all `nodes` in parallel and
        compare their results for agreement (see
        gcon.execution.replication). Each node's own dispatch/failure
        handling mirrors _run_job's single-node path exactly (same
        best-effort cancel_job on error, same node-freed-to-idle
        guarantee) -- the only difference is that failure of one
        replica does not by itself fail the job; the job only fails
        if too few replicas succeed to produce a usable result.

        Every successful replica gets its own independently
        HMAC-signed receipt via self.verifier (untouched, unmodified
        -- see replication.py's module docstring for why). The
        agreement result across replicas is attached as a receipt-level
        "execution_proof" field, outside the signed "proof" dict.

        `dispatch_attempt_number` fences this whole group dispatch the
        same way _run_job's does for a single-node one (see its
        docstring for the real bug this closes): unlike _run_job,
        there's only one staleness check here, made once after every
        per-node thread has joined, not per node -- the whole group
        was dispatched as a single attempt (assign_job increments
        attempt_number once for the group, not once per replica), so
        it either belongs to the job's current attempt or it doesn't.
        When it doesn't, every replica's own receipt is still created
        and persisted (each tagged with its own real attempt_id, from
        job_attempts -- the audit trail this closes a gap in is
        per-node, not per-group), but none of it is allowed to
        overwrite job state, become the job's "primary" receipt, or
        fire a completion notification for an attempt the job has
        already moved past.
        """
        job = self.jobs[job_id]

        dispatch_metadata = self._dispatch_metadata(job)

        results_lock = threading.Lock()
        successes = []  # list of (node, result, attempt_id) for nodes that completed
        failures = []   # list of (node, exception) for nodes that errored

        # A replica LOST to the infrastructure (the worker dropped, the transport failed or timed out: an exception
        # from send_job, not a result whose status is an error) is replaced on another worker, so a job that asked
        # for N-way verification still gets N. A job that fails on its own code is not retried: that would fail the
        # same way again. At most `requested` replacements per job, and never on a worker that already ran it.
        requested = (job.get("verify") or {}).get("replicas", 2)
        replacements_left = [requested]
        used_node_ids = {n.node_id for n in nodes}
        all_nodes = list(nodes)
        replaced = []  # {"replaces": lost node id, "node_id": replacement node id}

        def replace_lost_replica(lost_node):
            if job.get("cancel_requested") or job.get("attempt_number") != dispatch_attempt_number:
                return
            with results_lock:
                if replacements_left[0] <= 0:
                    return
                replacements_left[0] -= 1
                excluded = set(used_node_ids)
            try:
                replacement = self.scheduler.select_node(
                    requires=job.get("requires"), org_id=job.get("org_id"),
                    require_sandbox=self._must_sandbox(job),
                    shared_pool=self._shared_pool_allowed(job),
                    exclude_node_ids=excluded,
                )
            except Exception as select_error:
                self.telemetry.warning(
                    f"[WARN] Could not look for a replacement replica for '{job_id}': {select_error!r}",
                    trace_id=job.get("trace_id"), job_id=job_id,
                )
                return
            if replacement is None:
                self.telemetry.warning(
                    f"[WARN] No other worker available to replace lost replica '{lost_node.node_id}' of job "
                    f"'{job_id}'; the verification will be recorded as incomplete.",
                    event_type="replica_replacement_unavailable", trace_id=job.get("trace_id"),
                    job_id=job_id, node_id=lost_node.node_id,
                )
                return
            replacement.status = "busy"
            try:
                self.registry.heartbeat(replacement.node_id, "busy", replacement.heartbeat()["timestamp"])
            except ValueError:
                return  # deregistered between being claimed and now
            with results_lock:
                used_node_ids.add(replacement.node_id)
                all_nodes.append(replacement)
                replaced.append({"replaces": lost_node.node_id, "node_id": replacement.node_id})
            with self.jobs_lock:
                job["replica_node_ids"] = [n.node_id for n in all_nodes]
                self._note_execution_pool(job, all_nodes)
            self.telemetry.warning(
                f"[REPLICA] Replica on '{lost_node.node_id}' of job '{job_id}' was lost; re-running it on "
                f"'{replacement.node_id}'.",
                event_type="replica_replaced", trace_id=job.get("trace_id"), job_id=job_id,
                node_id=replacement.node_id, payload={"replaces": lost_node.node_id},
            )
            run_one(replacement)

        def run_one(node):
            try:
                response = self.communication.send_job(
                    node.node_id,
                    job_id,
                    job["command"],
                    timeout=self._job_timeout_seconds(job),
                    metadata=dispatch_metadata,
                )
                result = response["result"]
                attempt_id = response.get("attempt_id")
            except Exception as e:
                self.telemetry.error(
                    f"[ERROR] _run_replicated_job failed for '{job_id}' on "
                    f"'{node.node_id}': {e}",
                    trace_id=job.get("trace_id"), job_id=job_id, node_id=node.node_id,
                )
                try:
                    self.communication.cancel_job(node.node_id, job_id)
                except Exception as cancel_error:
                    self.telemetry.warning(
                        f"[WARN] best-effort cancel_job failed for "
                        f"'{job_id}' on '{node.node_id}' (proceeding "
                        f"anyway): {cancel_error}",
                        trace_id=job.get("trace_id"), job_id=job_id, node_id=node.node_id,
                    )

                node.status = "idle"
                try:
                    self.registry.heartbeat(
                        node.node_id, "idle", node.heartbeat()["timestamp"]
                    )
                except ValueError:
                    pass

                with results_lock:
                    failures.append((node, e))
                replace_lost_replica(node)
                return

            node.status = "idle"
            self.registry.heartbeat(
                node.node_id, "idle", node.heartbeat()["timestamp"]
            )
            heartbeat = node.heartbeat()
            self.receive_heartbeat(heartbeat)
            resources = node.report_resources()
            self.receive_resource_report(resources)

            result = cap_result(result)
            result = self._enforce_sandbox_evidence(job_id, job, node, result)

            with results_lock:
                successes.append((node, result, attempt_id))

        threads = [threading.Thread(target=run_one, args=(node,), daemon=True) for node in nodes]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        with self.jobs_lock:
            is_stale = job.get("attempt_number") != dispatch_attempt_number
            if not is_stale:
                job["replica_failures"] = [
                    {"node_id": n.node_id, "error": str(e)} for n, e in failures
                ]
                job["replica_replacements"] = list(replaced)

        # No replica produced a result at all -- fail the job exactly the
        # way the single-node path fails on a dispatch error. Every node
        # has already been freed to idle in run_one above.
        successful_results = [r for _, r, _ in successes if r.get("status") == "success"]
        if not successful_results:
            if is_stale:
                # See this method's docstring. Nothing succeeded, so
                # there's no receipt to preserve either -- same as
                # _run_job's non-success staleness case, just discard.
                self.telemetry.warning(
                    f"[STALE] Discarding an all-replicas-failed result "
                    f"for '{job_id}' attempt {dispatch_attempt_number} "
                    f"-- job is now on attempt {job.get('attempt_number')}.",
                    event_type="stale_attempt_discarded", trace_id=job.get("trace_id"),
                    job_id=job_id,
                    payload={"dispatch_attempt_number": dispatch_attempt_number},
                )
                self._evict_completed_if_over_capacity()
                return
            self._advance_workflow(job_id, job, success=False)
            with self.jobs_lock:
                cancelled = job.get("cancel_requested", False)
                job["status"] = "cancelled" if cancelled else "failed"
                job["completed_at"] = datetime.now(UTC).isoformat()
                job["result"] = {
                    "status": "error",
                    "message": f"All {len(nodes)} replicas failed or errored.",
                }
            self._persist_job_status(job_id, job)
            self._dispatch_webhook(job_id, job, "JOB_FAILED" if job["status"] == "failed" else "JOB_CANCELLED")
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_CANCELLED" if cancelled else "JOB_FAILED",
                source="Coordinator",
                payload={"job_id": job_id, "replica_node_ids": [n.node_id for n in nodes]},
            ))
            self._evict_completed_if_over_capacity()
            return

        # Primary result: the first replica to complete successfully.
        # Kept as job["node_id"]/job["result"] for every existing
        # consumer that expects a single node/result per job.
        primary_node, primary_result, _ = successes[0]
        for n, r, _ in successes:
            if r.get("status") == "success":
                primary_node, primary_result = n, r
                break

        if is_stale:
            # See this method's docstring. The group succeeded, just
            # late -- the job has already been resolved by a newer
            # attempt. Job state/webhook are left alone (the current
            # attempt already set them, or will); every replica's
            # receipt below is still created and persisted, just never
            # allowed to become job["policy_report"] or self.receipts'
            # "primary" slot for this job.
            self.telemetry.warning(
                f"[STALE] A successful replicated result arrived for "
                f"'{job_id}' attempt {dispatch_attempt_number} after "
                f"the job moved to attempt {job.get('attempt_number')} "
                f"-- recording each replica's receipt, not touching "
                f"job state.",
                event_type="stale_attempt_discarded", trace_id=job.get("trace_id"),
                job_id=job_id,
                payload={"dispatch_attempt_number": dispatch_attempt_number},
            )
        # (A current, non-stale group is finalized further down, after every
        # replica's receipt exists and the replicas have been compared --
        # see the note above the JOB_COMPLETED notification.)

        # Build one input_hash for the whole group -- every replica ran
        # the same command against the same declared inputs, so this is
        # computed once, exactly like the single-node path in _run_job.
        try:
            dataset_artifacts = job.get("dataset_artifacts") or []
            if dataset_artifacts:
                dataset_hashes = []
                for artifact_id in dataset_artifacts:
                    artifact = self.artifact_registry.get_artifact(artifact_id)
                    if artifact:
                        dataset_hashes.append(artifact.sha256)
                input_hash = self.verifier.hash_data({
                    "command": job["command"],
                    "dataset_artifacts": dataset_hashes,
                })
            else:
                input_hash = self.verifier.hash_data(job["command"])

            # Per-successful-node output_hash + comparison inputs.
            comparable = []
            per_node_output_hash = {}
            per_node_attempt_id = {}
            for node, result, attempt_id in successes:
                if result.get("status") != "success":
                    continue
                output_hash = self.verifier.hash_data(result.get("stdout", ""))
                per_node_output_hash[node.node_id] = output_hash
                per_node_attempt_id[node.node_id] = attempt_id
                comparable.append({
                    "output": result.get("stdout", ""),
                    "output_hash": output_hash,
                    "output_files_hash": self._output_files_hash(job_id, job, node.node_id),
                    "metrics": result.get("metrics", {}),
                })

            from gcon.execution.replication import compare_results, build_execution_proof
            verify_cfg = job.get("verify") or {}
            tolerance = verify_cfg.get("tolerance", 0.02)
            mode, parameter = parse_verify_mode(verify_cfg)
            comparison = compare_results(comparable, tolerance=tolerance, mode=mode, parameter=parameter)
            witnesses = [node.node_id for node, r, _ in successes if r.get("status") == "success"]
            execution_proof = build_execution_proof(
                witnesses=witnesses,
                comparison=comparison,
                replica_group_id=job_id,
            )

            if not is_stale:
                with self.jobs_lock:
                    job["verification"] = {
                        "method": "replication",
                        "outcome": "agreed" if comparison["agree"] else "disputed",
                        "agreement": comparison["agree"],
                        "replicas": len(witnesses),
                        # How many were asked for, and whether fewer completed than that: "agreed" by 2 of 3
                        # replicas is a weaker statement than 3 of 3, and the record should say so itself.
                        "requested": verify_cfg.get("replicas", 2),
                        "incomplete": len(witnesses) < verify_cfg.get("replicas", 2),
                        # how many lost replicas were re-run on another worker to reach `requested`
                        "replaced": len(replaced),
                        "witnesses": witnesses,
                        "compared_fields": comparison["compared_fields"],
                        "mismatches": comparison["mismatches"],
                        **{k: comparison[k] for k in ("mode", "parameter", "score") if k in comparison},
                    }

            first_success_seen = False
            for node, result, _attempt_id in successes:
                if result.get("status") != "success":
                    continue
                output_hash = per_node_output_hash[node.node_id]
                node_attempt_id = per_node_attempt_id.get(node.node_id)
                try:
                    receipt = self.verifier.create_receipt(
                        job_id, node.node_id, result, input_hash, output_hash,
                        attested_node_id=self._attested_node_id(node.node_id),
                        worker_attestation=self._build_worker_attestation(result, node.node_id),
                        **self._bundle_receipt_fields(job_id, job, node.node_id),
                    )
                except ValueError as mismatch_error:
                    # create_receipt refuses to sign when the claimed
                    # node_id disagrees with the mTLS-authenticated
                    # identity on file -- a real, expected-under-attack
                    # outcome, not a bug. Scoped to just this node: the
                    # other replicas in this group are unaffected and
                    # still get their own receipts.
                    self.telemetry.warning(
                        f"[WARN] Refused receipt for job '{job_id}' replica "
                        f"'{node.node_id}': {mismatch_error}",
                        event_type="policy_violation", trace_id=job.get("trace_id"),
                        job_id=job_id, node_id=node.node_id,
                        payload={"reason": "attested_node_id mismatch", "error": str(mismatch_error)},
                    )
                    self.event_bus.publish(Event(
                        timestamp=datetime.now(UTC),
                        event_type="POLICY_VIOLATION",
                        source="Coordinator",
                        payload={
                            "job_id": job_id,
                            "node_id": node.node_id,
                            "failed_checks": [str(mismatch_error)],
                        },
                    ))
                    continue
                # Sibling to "proof", not inside it -- see replication.py's
                # module docstring for why this is deliberately unsigned.
                receipt["execution_proof"] = execution_proof
                # Replicas can print different bytes (a dispute, or agreement within a tolerance), so keep
                # what THIS one printed: it matches the hash its node signed, and can be re-compared offline.
                stdout = result.get("stdout", "")
                if len(stdout.encode("utf-8", errors="replace")) <= MAX_REPLICA_OUTPUT_BYTES:
                    receipt["replica_output"] = stdout
                receipt["trace_id"] = job.get("trace_id")

                # Policy is evaluated per-replica (each node's own
                # reported metrics can differ -- e.g. one ran hotter or
                # slower than another even in agreement) and attached
                # directly to that replica's own receipt, the same way
                # execution_proof is: a receipt-level field describing
                # that specific node's run, not a single job-wide verdict.
                policy_report = self.policy_engine.evaluate(receipt)
                receipt["policy_report"] = policy_report
                self._record_policy_result(policy_report, receipt.get("receipt_id"), job_id)

                is_primary = not first_success_seen and not is_stale
                first_success_seen = True
                # is_primary is forced False above when this group is
                # stale -- receive_replica_receipt still appends this
                # receipt to the full per-replica audit trail either
                # way, it just never becomes self.receipts[job_id] (the
                # slot every existing consumer treats as THIS job's
                # current receipt) for an attempt the job has already
                # moved past.
                self.receive_replica_receipt(job_id, receipt, is_primary=is_primary)
                if is_primary:
                    # Keep job["policy_report"] pointing at the primary
                    # replica's own evaluation, so every existing
                    # consumer that reads it off the job dict (rather
                    # than the receipt) still sees a real, non-fabricated
                    # result for verify-tagged jobs too.
                    job["policy_report"] = policy_report

                if not policy_report["trusted"]:
                    failed_checks = [
                        c["message"] for c in policy_report["checks"] if not c["passed"]
                    ]
                    self.telemetry.emit(
                        "policy_violation", trace_id=job.get("trace_id"), level="WARN",
                        job_id=job_id, node_id=node.node_id,
                        payload={"failed_checks": failed_checks},
                    )
                    self.event_bus.publish(Event(
                        timestamp=datetime.now(UTC),
                        event_type="POLICY_VIOLATION",
                        source="Coordinator",
                        payload={
                            "job_id": job_id,
                            "node_id": node.node_id,
                            "failed_checks": failed_checks,
                        },
                    ))

                # Confirmed safe (receipts.py's ReceiptRepository dedupes
                # on receipt_hash, not job_id -- each replica's receipt
                # has a distinct node_id/signature, so a distinct hash;
                # multiple replicas persisting under the same job_id is
                # exactly what list_for_job() and the UNIQUE(receipt_hash)
                # idempotency guarantee were already built to support).
                if self.control_plane is not None:
                    self._persist_receipt(job_id, receipt, node_attempt_id, node.node_id, job.get("trace_id"))

                self.event_bus.publish(Event(
                    timestamp=datetime.now(UTC),
                    event_type="RECEIPT_GENERATED",
                    source="Coordinator",
                    payload={
                        "job_id": job_id,
                        "node_id": node.node_id,
                        "replica_group_id": job_id,
                    },
                ))

            if not comparison["agree"]:
                self.telemetry.emit(
                    "replica_disagreement", trace_id=job.get("trace_id"), level="WARN",
                    job_id=job_id,
                    payload={"witnesses": witnesses, "mismatches": comparison["mismatches"]},
                )
                self.event_bus.publish(Event(
                    timestamp=datetime.now(UTC),
                    event_type="EXECUTION_DISPUTED",
                    source="Coordinator",
                    payload={
                        "job_id": job_id,
                        "witnesses": witnesses,
                        "mismatches": comparison["mismatches"],
                    },
                ))
            else:
                self.telemetry.emit(
                    "verification_pass", trace_id=job.get("trace_id"),
                    job_id=job_id, payload={"witnesses": witnesses},
                )
        except Exception as e:
            self.telemetry.warning(
                f"[WARN] Replicated receipt generation failed for '{job_id}': {e}",
                trace_id=job.get("trace_id"), job_id=job_id,
            )
            if not is_stale:
                # The replicas could not be compared. Say so on the job
                # rather than leaving "no verdict" indistinguishable from
                # "not a replicated job". (Keeps a real verdict if one was
                # already recorded before the failure.)
                with self.jobs_lock:
                    job.setdefault("verification", {
                        "method": "replication",
                        "outcome": "unavailable",
                        "agreement": None,
                        "error": str(e),
                    })

        if not is_stale:
            # Announce completion only now: every replica's receipt exists
            # and the verdict is on the job, so the job, the JOB_COMPLETED
            # webhook and the receipt all tell the same story.
            with self.jobs_lock:
                job["node_id"] = primary_node.node_id
                job["status"] = "completed"
                job["completed_at"] = datetime.now(UTC).isoformat()
                job["result"] = primary_result
            self._persist_job_status(job_id, job)
            self._dispatch_webhook(job_id, job, "JOB_COMPLETED")
            verification = job.get("verification") or {}
            if verification.get("outcome") == "disputed":
                # Same event the in-app notification already uses, so a
                # customer with a webhook (or callback_url) hears about a
                # dispute without having to open the receipt.
                self._dispatch_webhook(job_id, job, "EXECUTION_DISPUTED")

        if not is_stale:
            # The is_stale case already recorded every replica's
            # receipt above; a JOB_COMPLETED notification and workflow
            # advance for it would be wrong -- the current attempt (a
            # different dispatch) already fired these, or will, when
            # it finishes.
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC),
                event_type="JOB_COMPLETED",
                source="Coordinator",
                payload={"job_id": job_id, "node_id": primary_node.node_id},
            ))
            self._advance_workflow(job_id, job, success=True)
        self._evict_completed_if_over_capacity()

    def _dispatch_webhook(self, job_id, job, event_type):
        """Enqueues (never blocks on) a webhook delivery for this
        job's terminal state -- see gcon.transport.webhooks. A no-op
        without a control_plane, same guard as _persist_job_status.
        `job` (self.jobs[job_id]) has no "job_id" key of its own (it's
        keyed by job_id in the dict, not self-describing), so job_id
        is passed in explicitly rather than read off `job`."""
        if self.control_plane is None:
            return
        try:
            from gcon.transport.webhooks import dispatch_job_event
            job_for_webhook = dict(job)
            job_for_webhook["job_id"] = job_id
            job_for_webhook["verification"] = self._job_verification(job)
            dispatch_job_event(self.control_plane, job_for_webhook, event_type)
        except Exception as e:
            _log_line(f"[WARN] Failed to enqueue webhook for job '{job_id}': {e!r}")

    @staticmethod
    def _job_verification(job):
        """
        The replicated-execution verdict for this job, or None if it wasn't
        replicated. Held as job["verification"] in memory; it is also
        persisted inside the job's result JSON (see _persist_job_status),
        so a job reloaded after a restart or evicted from memory still
        carries it -- a dispute verdict must not silently disappear.
        """
        verification = job.get("verification")
        if verification is None and isinstance(job.get("result"), dict):
            verification = job["result"].get("verification")
        return verification

    def _finalize_job_outcome(self, job_id, job, node, result):
        """
        Record a single-node job's final status and announce it (durable
        status write + webhook). Split out of _run_job so a successful job
        can be finalized only AFTER its receipt exists: announcing
        "completed" first left a window (measured: 52 of 60 jobs, median
        1.3ms) where the job read completed but GET-ing its receipt found
        nothing, and the JOB_COMPLETED webhook went out before the receipt
        it points at was there.
        """
        with self.jobs_lock:
            # Re-affirm node_id here too (not just at original
            # dispatch) -- this is the actual node that produced
            # `result`, and this write happens under the same lock
            # recover_jobs() uses, so the two can no longer interleave.
            job["node_id"] = node.node_id

            if result["status"] == "success":
                job["status"] = "completed"
                job["completed_at"] = datetime.now(UTC).isoformat()
            else:
                cancelled = job.get("cancel_requested", False)
                job["status"] = "cancelled" if cancelled else "failed"
                job["completed_at"] = datetime.now(UTC).isoformat()

            job["result"] = result

        self._persist_job_status(job_id, job)
        self._dispatch_webhook(job_id, job, "JOB_COMPLETED" if job["status"] == "completed"
                                else ("JOB_CANCELLED" if job["status"] == "cancelled" else "JOB_FAILED"))

    def _persist_job_status(self, job_id, job):
        """
        Write this job's terminal status back to the control-plane DB.

        Real, separate gap found while testing _evict_completed_if_
        over_capacity's DB fallback: control_plane.jobs.set_status()
        was previously called ONLY from restore_from_persistence's
        restart-reconciliation path -- never on a job's NORMAL
        completion. So the durable jobs table showed every job stuck
        at "pending" (whatever ensure_exists first wrote) forever,
        regardless of what actually happened, until/unless that
        coordinator process happened to restart. An evicted job's
        _load_job_from_control_plane() fallback was therefore silently
        wrong -- not merely reduced-fidelity (the known, documented
        gap on kind/requires/stages/etc.) but reporting a stale status
        a completed job never actually had. Called from both of
        _run_job's terminal exits (success/failure and the earlier
        dispatch-exception branch).
        """
        if self.control_plane is None:
            return
        result = job.get("result")
        verification = job.get("verification")
        if verification is not None and isinstance(result, dict):
            # Persisted copy only -- the in-memory job["result"] stays the
            # agent's own result object, untouched.
            result = dict(result, verification=verification)
        try:
            self.control_plane.jobs.set_status(
                job_id, job["status"], result=result, completed=True,
            )
        except Exception as e:
            _log_line(f"[WARN] Failed to persist status for job '{job_id}': {e!r}")

    def _evict_completed_if_over_capacity(self):
        """
        Bound self.jobs/self.receipts' in-memory size. Called after
        every job reaches a terminal state (_run_job's every exit
        path). Only ever evicts jobs already in a terminal state
        (completed/failed/cancelled) -- a pending/running job is never
        touched no matter how old, since nothing else re-discovers an
        in-flight job once it's gone from here. Receipts are always
        eligible: a receipt only exists once its job is already done.
        Evicts oldest-first (dict insertion order) in one trim per
        call down to the configured cap, rather than one-in-one-out.

        Fidelity note, read before assuming an evicted entry is fully
        gone: receipts are safe to evict with no data loss -- the
        identical payload is already durably persisted (_run_job's
        control_plane.receipts.upload call, from the earlier
        signature-verification fix) and get_receipt_detail() falls
        back to the DB for a receipt_id it can't find in memory. Jobs
        are a narrower story: the durable jobs table only ever
        captures command/status/completed_at/result/created_by/
        workflow_id/org_id (see restore_from_persistence, which has
        had exactly this gap since before this fix, on every
        coordinator restart) -- NOT kind/requires/stages/
        dataset_artifacts/policy_report. So an evicted job's
        get_execution_detail() falls back to that same narrower shape
        restore_from_persistence already produces today -- this fix
        does not make that fidelity any worse, it just makes the same
        existing gap reachable via a cap instead of only via a
        restart. Fully preserving those fields across eviction would
        need the jobs table schema extended first (new columns, a
        migration) -- deliberately out of scope for what was asked as
        a memory-growth fix, not something to bundle in silently.
        """
        with self.jobs_lock:
            overflow = len(self.jobs) - self._max_jobs_in_memory
            if overflow > 0:
                terminal = [
                    jid for jid, j in self.jobs.items()
                    if j.get("status") in ("completed", "failed", "cancelled")
                ]
                for jid in terminal[:overflow]:
                    del self.jobs[jid]

        with self.receipts_lock:
            overflow = len(self.receipts) - self._max_receipts_in_memory
            if overflow > 0:
                for jid in list(self.receipts.keys())[:overflow]:
                    del self.receipts[jid]

    def _load_job_from_control_plane(self, job_id):
        """
        Cold-path fallback for a job evicted from self.jobs (see
        _evict_completed_if_over_capacity) or from before this
        coordinator's current process started. Returns the same
        reduced shape restore_from_persistence() already reconstructs
        on every restart -- command/status/completed_at/result/
        created_by/workflow_id/org_id only, NOT kind/requires/stages/
        dataset_artifacts/policy_report/artifacts (empty list). This
        is an existing, pre-dating-this-fix fidelity gap, not a new
        one -- see _evict_completed_if_over_capacity's docstring.
        Returns None if there's no control_plane, or no row for this
        job_id.
        """
        if self.control_plane is None:
            return None
        try:
            row = self.control_plane.jobs.get(job_id)
        except Exception:
            return None
        if row is None:
            return None
        try:
            source = (self.control_plane.jobs.get_spec(job_id) or {}).get("source")
        except Exception:
            source = None
        return {
            "command": row["command"],
            "source": source,
            "node_id": None,
            "status": row["status"],
            "artifacts": [],
            "created_at": row["submitted_at"],
            "completed_at": row.get("completed_at"),
            "result": row.get("result"),
            "created_by": row.get("created_by"),
            "workflow_id": row.get("workflow_id"),
            "org_id": row.get("org_id"),
        }

    def _load_receipt_from_control_plane(self, job_id=None, receipt_id=None, org_id=None):
        """
        Cold-path fallback for a receipt evicted from self.receipts
        (see _evict_completed_if_over_capacity), or from before this
        coordinator's current process started. Unlike jobs, this is
        the FULL, byte-identical receipt payload -- no fidelity loss
        -- since receipts are already completely, durably persisted
        (see _run_job's control_plane.receipts.upload call). Look up
        by exactly one of job_id (fast: list_for_job is indexed) or
        receipt_id (a full-table scan through each row's parsed
        payload -- there is no receipt_id index in the DB -- so this
        is deliberately only reached as a fallback for a cache miss,
        never on the hot path). Returns None if there's no
        control_plane, or nothing matches.
        """
        if self.control_plane is None:
            return None
        try:
            if job_id is not None:
                rows = self.control_plane.receipts.list_for_job(job_id)
                return rows[-1]["payload"] if rows else None
            if org_id is not None:      # a customer's lookup: only their own receipts are read
                row = self.control_plane.receipts.find_for_org_by_payload_id(receipt_id, org_id)
                return row["payload"] if row else None
            for row in self.control_plane.receipts.list_all():
                if row["payload"].get("receipt_id") == receipt_id:
                    return row["payload"]
        except Exception:
            return None
        return None

    def _scheduler_supervisor(self):
        """
        Runs scheduler_loop() and starts it again if it dies.

        scheduler_loop deliberately lets an unexpected exception escape (it is
        not swallowed -- see its docstring) so a real fault is never hidden.
        Before, that ended the only thread dispatching jobs and nothing
        brought it back until the whole coordinator was restarted by hand.
        Now the escape is caught HERE: it is logged with its traceback,
        counted (scheduler_stats.restarts_total, shown on the Scheduler page
        and raised as an incident), published as SCHEDULER_RESTARTED, and the
        loop is started again after a short, growing pause.

        A crash that keeps recurring is not retried forever: more than
        GCON_SCHEDULER_MAX_RESTARTS (default 5) crashes within
        GCON_SCHEDULER_RESTART_WINDOW_SECONDS (default 300) and the
        supervisor stops, so this thread ends and health/observability report
        the scheduler dead exactly as they did before this existed.
        """
        def _int_env(name, default):
            try:
                value = int(os.environ.get(name, "").strip() or default)
            except ValueError:
                return default
            return value if value > 0 else default

        crash_times = deque()

        while not self._shutdown_event.is_set():
            try:
                self.scheduler_loop()
                return              # scheduler_loop only returns normally on shutdown
            except Exception as exc:
                # Read at crash time, so a changed setting applies without a restart.
                max_restarts = _int_env("GCON_SCHEDULER_MAX_RESTARTS", 5)
                window = _int_env("GCON_SCHEDULER_RESTART_WINDOW_SECONDS", 300)
                now = time.monotonic()
                crash_times.append(now)
                while crash_times and now - crash_times[0] > window:
                    crash_times.popleft()
                gave_up = len(crash_times) > max_restarts
                self.scheduler_stats.restarted(f"{type(exc).__name__}: {exc}")
                _coordinator_logger.error(
                    "[SCHEDULER] Loop crashed (%d in the last %ds): %s",
                    len(crash_times), window, exc, exc_info=True,
                )
                try:
                    self.event_bus.publish(Event(
                        timestamp=datetime.now(UTC),
                        event_type=EventType.SCHEDULER_RESTARTED,
                        source="Coordinator",
                        payload={"error": f"{type(exc).__name__}: {exc}"[:300],
                                 "crashes_in_window": len(crash_times),
                                 "gave_up": gave_up},
                    ))
                except Exception:
                    _coordinator_logger.warning("could not publish SCHEDULER_RESTARTED", exc_info=True)
                if gave_up:
                    _coordinator_logger.critical(
                        "[SCHEDULER] Crashed more than %d times in %ds: not restarting it again. "
                        "No jobs will be dispatched until the coordinator is restarted.",
                        max_restarts, window,
                    )
                    return
                # 1s, 2s, 4s ... capped at 30s; woken early by shutdown.
                self._shutdown_event.wait(min(30, 2 ** (len(crash_times) - 1)))

    def scheduler_loop(self):
        """
        Continuously assign waiting jobs to idle nodes.

        RuntimeError is assign_job()'s expected "no available node right
        now" signal and is handled by simply requeuing the job and retrying
        later -- that is a normal, recoverable condition and must never
        end the loop.

        Anything else (a bug in select_node/assign_job, corrupted
        internal state, etc.) is genuinely unexpected. It is
        deliberately NOT swallowed here: it propagates out of this method,
        so a real fault is never hidden. The job is put back on the
        queue first so it isn't lost. _scheduler_supervisor catches it,
        records and announces it, and starts this loop again; if it keeps
        crashing the supervisor gives up and the thread ends, which
        health_service/observability read via `scheduler_thread.is_alive()`.
        """

        # Consecutive assign_job() failures since the last success. The
        # has_available_node() gate below only knows "some node is idle",
        # not whether it can take THIS job (requires / org_id / stake /
        # replica count), so a job with no eligible node passes the gate
        # and fails inside assign_job. Requeuing at the back and moving
        # on lets every other queued job get its turn (a job nobody can
        # take must not block one behind it) -- but once every queued job
        # has been tried without a single success there's nothing more to
        # do until a node or job changes, so wait instead of spinning.
        consecutive_misses = 0

        while not self._shutdown_event.is_set():

            if self.scheduler_paused:
                self.scheduler_stats.tick("paused")
                self._shutdown_event.wait(0.2)
                continue

            # HA gating: a standby coordinator (leader_elector set but
            # not currently leader) must never dispatch -- two
            # coordinators both assigning jobs off the same queue
            # against the same node pool is exactly the double-
            # dispatch race the atomic claim_best_idle_node() fix
            # closed for a single coordinator; it does nothing to
            # protect against a second *process* doing it. See
            # gcon.cluster.leader_election's module docstring. A
            # coordinator with no leader_elector (the default,
            # single-coordinator case) is unaffected -- always "leader".
            if self.leader_elector is not None and not self.leader_elector.is_leader:
                self.scheduler_stats.tick("standby")
                self._shutdown_event.wait(0.5)
                continue

            self._expire_stale_queued_jobs()

            if self.job_queue.empty():
                self.scheduler_stats.tick("idle_queue_empty")
                self._shutdown_event.wait(0.1)
                continue
            
            if not self.scheduler.has_available_node():
                self.scheduler_stats.tick("waiting_for_worker")
                self._shutdown_event.wait(0.1)
                continue

            self.scheduler_stats.tick("dispatching")

            job_id = self.job_queue.get()

            try:
                self.assign_job(job_id)
                consecutive_misses = 0
                # Logged only once the job really was dispatched. Logging
                # before the attempt wrote two lines on every pass, and a
                # job nobody can take is retried ~10x/second, so one
                # undispatchable job produced ~20 log lines a second forever
                # (and "Remaining jobs" was wrong, the job was still waiting).
                # A waiting job is reported once, via the job_dispatch_failed
                # telemetry event.
                _log_line(f"[QUEUE] Dispatching {job_id}")
                _log_line(f"[QUEUE] Remaining jobs: {self.job_queue.qsize()}")
            except RuntimeError as miss:
                # Expected, recoverable: "no available node right now".
                # Put the job back and try again on the next tick.
                self.job_queue.put(job_id)
                _j = self.jobs.get(job_id) or {}
                self.scheduler_stats.failed_pass(
                    "awaiting_matching_worker" if _j.get("requires")
                    else "insufficient_replica_workers" if _j.get("verify")
                    else "no_available_nodes",
                    str(miss),
                )
                consecutive_misses += 1
                if consecutive_misses >= self.job_queue.qsize():
                    consecutive_misses = 0
                    self._shutdown_event.wait(0.1)
            except Exception:
                # Genuinely unexpected (a bug in select_node/assign_job,
                # corrupted internal state, etc.). Do NOT swallow this:
                # health_service.check_coordinator() detects cluster
                # trouble via scheduler_thread.is_alive(), and a loop
                # that absorbs every exception can never be observed as
                # unhealthy even when something is seriously wrong. Put
                # the job back so it isn't lost, then let the exception
                # propagate to _scheduler_supervisor, which records it and
                # restarts the loop (or gives up if it keeps crashing).
                self.job_queue.put(job_id)
                raise

            # Deliberately no sleep here: as long as there's queued
            # work and an idle node to take it, loop straight back to
            # the top and dispatch again immediately. A fixed sleep
            # after every single dispatch previously capped throughput
            # at 1 job / tick (~20/s) regardless of how many nodes
            # were idle or how fast jobs actually ran, which meant a
            # burst of hundreds/thousands of queued jobs took far
            # longer to drain than the work itself required. The
            # 0.1s/0.2s waits above already throttle the loop whenever
            # there's genuinely nothing to do (empty queue, no idle
            # node, paused), so this can't spin hot on an empty queue.
            
    def health_check_loop(self):
        """
        Periodically check for nodes that have gone silent (missed
        their heartbeat window) and recover any jobs they were
        running. Runs continuously in the background so heartbeat
        loss is detected in real time, not just when a button is
        clicked.
        """
        while not self._shutdown_event.is_set():
            if self._shutdown_event.wait(3):
                break
            try:
                self.check_cluster_health()
            except Exception as e:
                _log_line(f"[HEALTH] Health check loop error: {e}")
            try:
                self.observability.maybe_tick()
            except Exception as e:
                # Observability must never affect scheduling or health.
                _log_line(f"[OBSERVABILITY] sample failed: {e!r}")
            try:
                self.billing_automation.maybe_tick()
            except Exception as e:
                # Billing must never affect scheduling or health either.
                _log_line(f"[BILLING] automatic invoicing tick failed: {e!r}")

    def autoscale_loop(self):
        """
        Periodically compare pending job count against idle node
        count (see AutoScaler.check_scale) and scale the cluster up
        or down accordingly. Only started when GCON_AUTOSCALE_ENABLED
        is set -- see __init__.

        AutoScaler.scale_up() deliberately raises RuntimeError under
        any transport other than LocalTransport (see its own
        docstring): a coordinator process cannot fabricate a live
        network connection to a node that doesn't exist yet, and this
        codebase does not implement a real cloud/container
        provisioner. That's a permanent, structural fact about the
        current transport for the coordinator's whole lifetime, not a
        transient failure -- so rather than calling check_scale()
        every tick and catching (and re-logging) the same
        "unsupported" error forever, that capability is checked once,
        up front. If it can't actually scale anything, this logs once
        and returns without ever entering the polling loop: the
        manual scale_up/scale_down admin endpoints still work exactly
        as before (they raise the same clear, attributable error
        rather than silently no-op'ing), this just means the
        *automatic* path has nothing useful to do under this
        transport.
        """
        if not isinstance(self.communication.transport, LocalTransport):
            _log_line(
                "[AUTOSCALER] GCON_AUTOSCALE_ENABLED is set, but this "
                "coordinator's transport does not support automatic node "
                "provisioning (see AutoScaler.scale_up's docstring) -- the "
                "automatic scaling loop will not run. Manual scale_up/"
                "scale_down via the dashboard/admin API are unaffected."
            )
            return

        interval = float(os.environ.get("GCON_AUTOSCALE_INTERVAL_SECONDS", "5.0"))
        while not self._shutdown_event.is_set():
            if self._shutdown_event.wait(interval):
                break
            try:
                self.autoscaler.check_scale()
            except Exception as e:
                # Mirrors health_check_loop's forgiving pattern, not
                # scheduler_loop's deliberate re-raise: an autoscaling
                # hiccup isn't a cluster-health signal the way a
                # scheduler_thread death is, so it shouldn't be able to
                # kill this thread over a transient issue.
                _log_line(f"[AUTOSCALER] Autoscale loop error: {e}")

    def queue_job(self, job_id):
        """Add a job to the pending queue."""
        self.job_queue.put(job_id)   
        
    
    def deregister_agent(self, node_id):
        """
        Remove an agent from the running cluster.
        """

        node = self.registry.get_node(node_id)

        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type=EventType.NODE_DEREGISTERED,
                source="Coordinator",
                payload={
                    "node_id":node.node_id,
                    "status": node.status
        },
    )
)
        self.registry.remove(node_id)

        _log_line(f"Node '{node_id}' deregistered successfully.")

    # ------------------------------------------------------------
    # Scheduler control
    # ------------------------------------------------------------

    def pause_scheduler(self):
        """
        Stop assigning new jobs to nodes. Already-running jobs are
        unaffected and continue to completion.
        """
        self.scheduler_paused = True
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="SCHEDULER_PAUSED",
            source="Coordinator", payload={},
        ))
        _log_line("[SCHEDULER] Paused.")

    def resume_scheduler(self):
        """
        Resume assigning queued jobs to idle nodes.
        """
        self.scheduler_paused = False
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="SCHEDULER_RESUMED",
            source="Coordinator", payload={},
        ))
        _log_line("[SCHEDULER] Resumed.")

    def shutdown(self, timeout=5.0):
        """
        Stop this coordinator's background daemon threads
        (scheduler_loop, health_check_loop, autoscale_loop if
        enabled) cleanly.

        Without this there was no way to stop them short of process
        exit, so every constructed coordinator (e.g. one per test)
        kept running forever, accumulating threads and competing for
        the GIL/CPU with everything created afterward. Safe to call
        more than once. Does not touch already-running jobs; their
        worker threads (_run_job) are independent and short-lived, so
        they finish on their own.
        """
        self._shutdown_event.set()
        self.scheduler_thread.join(timeout=timeout)
        self.health_check_thread.join(timeout=timeout)
        if self.autoscale_thread is not None:
            self.autoscale_thread.join(timeout=timeout)
        if self.webhook_dispatcher is not None:
            self.webhook_dispatcher.stop()
        if getattr(self, "leader_elector", None) is not None:
            self.leader_elector.stop()
        _log_line("[COORDINATOR] Shutdown complete.")

    # ------------------------------------------------------------
    # Node lifecycle control
    # ------------------------------------------------------------

    def drain_node(self, node_id):
        """
        Stop assigning new jobs to a node. Any job it's currently
        running is left to finish naturally.
        """
        self.registry.get_node(node_id)  # raises if missing
        self.registry.set_draining(node_id, True)
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="NODE_DRAINING",
            source="Coordinator", payload={"node_id": node_id},
        ))

    def clear_quarantine(self, node_id):
        """
        Manually clear a node's quarantine (see registry.py's
        set_quarantined and _register_verification_failure -- the
        automatic trigger) and reset its failure streak, so a single
        stale strike doesn't linger and immediately re-quarantine it
        on the next failure. An operator action, distinct from the
        auto-quarantine itself: GCON doesn't un-quarantine nodes on
        its own, since a node that failed verification needs a human
        to actually decide it's trustworthy again (fixed, replaced
        hardware, etc) rather than just waiting out a timer.
        """
        self.registry.get_node(node_id)  # raises if missing
        self.registry.set_quarantined(node_id, False)
        with self._quarantine_lock:
            self._node_verification_failure_streak.pop(node_id, None)
        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="NODE_QUARANTINE_CLEARED",
            source="Coordinator", payload={"node_id": node_id},
        ))
        _log_line(f"[NODE] '{node_id}' is draining — no new jobs will be assigned.")

    def restart_worker(self, node_id):
        """
        Restart a worker in place: cancel any job it's currently
        running, then reset it to idle. The node keeps its identity
        and stays registered (unlike stop_worker, which removes it).
        """
        node = self.registry.get_node(node_id)
        info = self.registry.get_node_info(node_id)

        was_running = info["status"] == "busy"
        if was_running:
            self._cancel_node_job(node_id)

        self.registry.set_draining(node_id, False)
        node.status = "idle"
        self.registry.heartbeat(node_id, "idle", node.heartbeat()["timestamp"])

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="NODE_RESTARTED",
            source="Coordinator", payload={"node_id": node_id, "had_running_job": was_running},
        ))
        _log_line(f"[NODE] '{node_id}' restarted.")

    def stop_worker(self, node_id):
        """
        Forcibly stop and remove a worker: cancel any job it's
        currently running, then deregister it from the cluster.
        """
        info = self.registry.get_node_info(node_id)
        if info["status"] == "busy":
            self._cancel_node_job(node_id)

        self.deregister_agent(node_id)
        _log_line(f"[NODE] '{node_id}' stopped and removed.")

    def _cancel_node_job(self, node_id):
        """
        Find whatever job is currently running on a node and cancel
        it (kills the underlying subprocess).
        """
        with self.jobs_lock:
        
            for job_id, job in self.jobs.items():
                if job["node_id"] == node_id and job["status"] == "running":
                    job["cancel_requested"] = True
                    node = self.registry.get_node(node_id)
                    node.cancel()
                    return job_id
        return None

    # ------------------------------------------------------------
    # Job control
    # ------------------------------------------------------------

    def cancel_job(self, job_id):
        """
        Cancel a specific job. Two cases:

          - "running": kill its process on the worker (the original
            behaviour of this method).
          - "pending" (queued, not yet dispatched -- e.g. it needs a
            GPU and no worker currently has one): there is no process
            to kill, so this simply marks it cancelled directly. It is
            deliberately left in self.job_queue rather than removed
            (Queue has no way to remove one specific item): when the
            scheduler eventually pops it, assign_job() already refuses
            to dispatch a job whose status isn't still "pending" (the
            same guard that protects against its own race with
            scheduler_loop), so it is silently skipped instead of run.

        Any other status (already completed/failed/cancelled) is
        refused, same as before.
        """
        if job_id not in self.jobs:
            row = self._load_job_from_control_plane(job_id)
            if row is not None:         # dropped from memory, so it finished long ago
                raise ValueError(f"Job '{job_id}' is not pending or running (status: {row['status']}).")
            raise ValueError(f"Job '{job_id}' does not exist.")

        job = self.jobs[job_id]

        if job["status"] == "pending":
            with self.jobs_lock:
                if job["status"] != "pending":       # lost a race with the scheduler picking it up
                    raise ValueError(f"Job '{job_id}' is not pending or running (status: {job['status']}).")
                job["status"] = "cancelled"
                job["completed_at"] = datetime.now(UTC).isoformat()
                job["cancel_requested"] = True
            self._persist_job_status(job_id, job)
            self._advance_workflow(job_id, job, success=False, cancelled=True)
            _log_line(f"[JOB] Cancelled queued job '{job_id}' before it was dispatched.")
            return False

        if job["status"] != "running":
            raise ValueError(f"Job '{job_id}' is not pending or running (status: {job['status']}).")

        job["cancel_requested"] = True
        node = self.registry.get_node(job["node_id"])
        killed = node.cancel()

        _log_line(f"[JOB] Cancel requested for '{job_id}' (process killed: {killed}).")
        return killed

    def _expire_stale_queued_jobs(self):
        """Fail jobs that have waited for a worker longer than GCON_QUEUE_TIMEOUT_SECONDS (0 = never). Checked at
        most every 5 seconds. The job ends as 'failed' with the reason, like any other failure; a job that was
        picked up in the meantime is left alone. Their ids stay in the queue and are skipped by assign_job."""
        timeout = self._queue_timeout_seconds
        if timeout <= 0:
            return
        now = time.monotonic()
        if now - self._last_queue_sweep < 5.0:
            return
        self._last_queue_sweep = now
        cutoff = datetime.now(UTC).timestamp() - timeout
        expired = []
        with self.jobs_lock:
            for job_id, job in self.jobs.items():
                if job.get("status") != "pending" or not job.get("created_at"):
                    continue
                try:
                    created = datetime.fromisoformat(str(job["created_at"])).timestamp()
                except ValueError:
                    continue
                if created <= cutoff:
                    job["status"] = "failed"
                    job["completed_at"] = datetime.now(UTC).isoformat()
                    job["result"] = {"error": (
                        f"No worker became available within {int(timeout)} seconds, so the job was not run. "
                        "Submit it again once a worker is online, or request a worker for your organization."
                    )}
                    expired.append((job_id, job))
        for job_id, job in expired:
            self._persist_job_status(job_id, job)
            self._advance_workflow(job_id, job, success=False)
            _log_line(f"[QUEUE] Job '{job_id}' failed: no worker within {int(timeout)} s.")

    def _waiting_reason(self, job):
        """Why a pending job has not started, in words a customer can act on. None unless the job is pending."""
        if job.get("status") != "pending":
            return None
        if not self.registry.available_nodes():
            return "No worker is available right now. The job is queued and starts as soon as one is."
        if job.get("verify"):
            return (f"Waiting for {(job['verify'] or {}).get('replicas', 2)} available workers "
                    "to run it for verification.")
        if job.get("requires"):
            return "Waiting for a worker that meets this job's requirements."
        return "Waiting for a worker that can take this job."

    def clear_queue(self):
        """
        Remove every job still waiting in the queue and mark them
        cancelled. Jobs already running are unaffected.
        """
        cleared = []
        while not self.job_queue.empty():
            job_id = self.job_queue.get()
            job = self.jobs.get(job_id)
            if job and job["status"] == "pending":
                job["status"] = "cancelled"
                job["completed_at"] = datetime.now(UTC).isoformat()
                cleared.append(job_id)
                self._advance_workflow(job_id, job, success=False, cancelled=True)

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="QUEUE_CLEARED",
            source="Coordinator", payload={"cleared_job_ids": cleared},
        ))
        _log_line(f"[QUEUE] Cleared {len(cleared)} pending job(s).")
        return cleared

    def clear_failed_jobs(self):
        """
        Permanently drop every currently failed job (as opposed to
        retry_failed_jobs, which re-queues them for another attempt).
        Jobs in any other status are unaffected.

        This now deletes from BOTH the in-memory job set and (when a
        control_plane is attached) the durable jobs table. It used to
        only do the former -- which meant it could only ever clear
        whatever happened to still be resident in the bounded
        in-memory set at that moment, silently leaving anything
        beyond that bound (or already evicted from memory) untouched
        in the DB, where restore_from_persistence() would reload it
        right back on the next coordinator restart. "Clear Failed"
        deleting 200 of 900 failed jobs and having the rest reappear
        after a restart was that bug, not a capacity limit working as
        intended.
        """
        cleared = []

        with self.jobs_lock:
            for job_id, job in self.jobs.items():
                if job["status"] == "failed":
                    cleared.append(job_id)
            for job_id in cleared:
                del self.jobs[job_id]

        deleted_from_db = 0
        if self.control_plane is not None:
            try:
                deleted_from_db = self.control_plane.jobs.delete_by_status("failed")
            except Exception as e:
                _log_line(f"[WARN] Failed to durably delete failed jobs from control plane: {e!r}")

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="FAILED_JOBS_CLEARED",
            source="Coordinator",
            payload={"cleared_job_ids": cleared, "deleted_from_db": deleted_from_db},
        ))
        _log_line(
            f"[QUEUE] Cleared {len(cleared)} failed job(s) from memory, "
            f"{deleted_from_db} from the durable store."
        )
        return cleared

    # Statuses a customer may clear. Deliberately NOT "completed": a receipt has
    # no organization of its own (it is attributed to an org only through its
    # job), so deleting a completed job would strand its receipt -- it would
    # drop out of the customer's evidence list and could no longer be opened.
    # Failed and cancelled jobs never have receipts.
    CLEARABLE_STATUSES = ("failed", "cancelled")

    def clear_jobs_for_org(self, org_id, job_ids):
        """
        Permanently remove the given jobs for ONE organization. Unlike
        clear_failed_jobs()/clear_completed_jobs() (staff tools that act on
        every organization's jobs at once), this only ever touches jobs the
        caller names explicitly, that belong to `org_id`, that are failed or
        cancelled, and that have no receipt. Anything else is skipped with a
        reason -- never deleted, never an error for the whole batch.

        Deletes from the durable store as well as memory: memory alone would
        let the job come straight back on the next restart (see
        clear_failed_jobs).

        Returns {"cleared": [job_id, ...], "skipped": [{"job_id", "reason"}, ...]}
        where reason is "not_found" (also used for another org's job, so
        job ids can't be probed), "not_clearable" or "has_receipt".
        """
        if not org_id:
            raise ValueError("An organization is required to clear jobs.")
        cleared, skipped, seen = [], [], set()
        for job_id in job_ids:
            if job_id in seen:
                continue
            seen.add(job_id)
            reason = self._clear_one_job_for_org(org_id, job_id)
            if reason is None:
                cleared.append(job_id)
            else:
                skipped.append({"job_id": job_id, "reason": reason})
        if cleared:
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC), event_type="JOBS_CLEARED",
                source="Coordinator", payload={"org_id": org_id, "job_ids": cleared},
            ))
            _log_line(f"[JOBS] Org '{org_id}' cleared {len(cleared)} job(s).")
        return {"cleared": cleared, "skipped": skipped}

    def _clear_one_job_for_org(self, org_id, job_id):
        # Evidence check first, outside jobs_lock (keeps lock order simple).
        with self.receipts_lock:
            has_receipt = job_id in self.receipts
        if not has_receipt and self.control_plane is not None:
            try:
                has_receipt = bool(self.control_plane.receipts.list_for_job(job_id))
            except Exception as e:
                _log_line(f"[WARN] Could not check receipts for '{job_id}': {e!r}")
                return "has_receipt"       # can't prove there is none -> don't delete
        with self.jobs_lock:
            job = self.jobs.get(job_id)
            row = None
            if job is None:
                row = self.control_plane.jobs.get(job_id) if self.control_plane is not None else None
                owner, status = (row or {}).get("org_id"), (row or {}).get("status")
                exists = row is not None
            else:
                owner, status, exists = job.get("org_id"), job.get("status"), True
            if not exists or owner != org_id:
                return "not_found"
            if status not in self.CLEARABLE_STATUSES:
                return "not_clearable"
            if has_receipt:
                return "has_receipt"
            if self.control_plane is not None and self.control_plane.jobs.get(job_id) is not None:
                if self.control_plane.jobs.delete_owned_terminal(job_id, org_id, self.CLEARABLE_STATUSES) == 0:
                    return "not_clearable"   # its stored state changed under us
            self.jobs.pop(job_id, None)
        return None

    def retry_failed_jobs(self):
        """
        Re-queue every currently failed job for another attempt.
        """
        retried = []
        skipped_max_attempts = []
        reopen = []

        with self.jobs_lock:
            for job_id, job in self.jobs.items():
                if job["status"] == "failed":
                    if job.get("attempt_number", 0) >= self._max_job_attempts:
                        # Same cap as retry_job/recover_jobs, applied
                        # silently-per-job here rather than raising --
                        # this is a bulk "retry everything failed"
                        # sweep, one already-exhausted job shouldn't
                        # abort retrying the rest.
                        skipped_max_attempts.append(job_id)
                        continue
                    job["status"] = "pending"
                    job["node_id"] = None
                    job["completed_at"] = None
                    job.pop("cancel_requested", None)
                    self.queue_job(job_id)
                    retried.append(job_id)
                    reopen.append((job_id, job))

        for _job_id, _job in reopen:
            self._reopen_workflow_job(_job_id, _job)

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="FAILED_JOBS_RETRIED",
            source="Coordinator",
            payload={"job_ids": retried, "skipped_max_attempts": skipped_max_attempts},
        ))
        _log_line(
            f"[QUEUE] Retrying {len(retried)} failed job(s); "
            f"{len(skipped_max_attempts)} skipped (max attempts reached)."
        )
        return retried

    def _reopen_workflow_job(self, job_id, job):
        """A retried job that belongs to a workflow puts that workflow back in
        flight (see WorkflowEngine.reopen_job); best effort like
        _advance_workflow."""
        workflow_id = job.get("workflow_id")
        if not workflow_id:
            return
        try:
            engine = self.workflow_engine
            dag = engine.dags.get(workflow_id)
            state = engine.states.get(workflow_id)
            if dag is not None and state is not None:
                engine.reopen_job(dag, state, job_id)
        except Exception as e:
            _log_line(f"[WARN] workflow reopen failed for job '{job_id}' (workflow '{workflow_id}'): {e}")

    def retry_job(self, job_id):
        """
        Re-queue a single job for another attempt. Unlike
        retry_failed_jobs (which only ever targets "failed" jobs),
        this also accepts a "pending" job that never got picked up by
        a worker -- the same node-unassigned symptom, just without an
        error attached -- since a stuck-pending job needs the exact
        same reset (clear any stale node/attempt state, push it back
        onto the queue) to get another real dispatch attempt rather
        than sitting wherever it already was in the queue ordering.
        """
        with self.jobs_lock:
            job = self.jobs.get(job_id)
            if job is None:
                if self._load_job_from_control_plane(job_id) is not None:
                    raise ValueError(f"Job '{job_id}' finished long ago and is no longer held for retry. Submit it again.")
                raise ValueError(f"Job '{job_id}' does not exist.")
            if job["status"] not in ("failed", "pending"):
                raise ValueError(
                    f"Job '{job_id}' has status '{job['status']}'; only "
                    "'failed' or 'pending' jobs can be retried."
                )
            if job.get("attempt_number", 0) >= self._max_job_attempts:
                raise ValueError(
                    f"Job '{job_id}' has already reached the max attempt "
                    f"limit ({self._max_job_attempts}) and will not be "
                    "retried automatically. Resubmit it as a new job if "
                    "you want to try again."
                )
            was_failed = job["status"] == "failed"
            job["status"] = "pending"
            job["node_id"] = None
            job["completed_at"] = None
            job.pop("cancel_requested", None)
            self.queue_job(job_id)
        if was_failed:
            self._reopen_workflow_job(job_id, job)

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="JOB_RETRIED",
            source="Coordinator", payload={"job_id": job_id},
        ))
        _log_line(f"[QUEUE] Retrying job '{job_id}'.")
        return job_id

    def clear_completed_jobs(self):
        """
        Remove completed jobs from the working set to declutter the
        dashboard. Running/pending/failed jobs are left alone.
        """
        with self.jobs_lock:
            cleared = [jid for jid, j in self.jobs.items() if j["status"] == "completed"]
            for job_id in cleared:
                del self.jobs[job_id]

        _log_line(f"[JOBS] Cleared {len(cleared)} completed job(s).")
        return cleared
    
     
    def rediscover_nodes(self):
        """
        Re-check every node's heartbeat freshness right now (rather
        than waiting for the next periodic health check), marking
        any that have gone silent as offline and recovering their
        in-flight jobs.
        """
        offline_nodes = self.registry.check_node_health()
        for node_id in offline_nodes:
            _log_line(f"Node '{node_id}' marked OFFLINE")
            self.recover_jobs(node_id)

        _log_line(f"[DISCOVERY] Rediscovery complete. {len(offline_nodes)} node(s) newly offline.")
        return {
            "checked": len(self.registry.nodes),
            "newly_offline": offline_nodes,
        }

    # ------------------------------------------------------------
    # Receipts, snapshots, emergency control
    # ------------------------------------------------------------

    def verify_all_receipts(self):
        """
        Cryptographically verify every stored receipt's signed proof
        against the coordinator's verifier, using the real HMAC
        signature check (not a stub).
        """
        results = []
        with self.receipts_lock:
            receipts_snapshot = list(self.receipts.items())
        for receipt_id, receipt in receipts_snapshot:
            proof = receipt.get("proof", {})
            is_valid, message = self.verifier.validate_proof(proof)
            results.append({
                "receipt_id": receipt_id,
                "job_id": receipt.get("job_id"),
                "valid": is_valid,
                "message": message,
            })

        _log_line(f"[VERIFY] Checked {len(results)} receipt(s).")
        return results

    def get_cluster_snapshot(self):
        """
        Return a full point-in-time dump of cluster state, for the
        "Snapshot Cluster" export.
        """
        return {
            "taken_at": datetime.now(UTC).isoformat(),
            "cluster_state": self.get_cluster_state(),
            "nodes": self.get_nodes(),
            "jobs": self.get_jobs(),
            "receipts": self.get_receipts(),
            "artifacts": self.get_artifacts(),
            "events": [
                {
                    "timestamp": e.timestamp.isoformat(),
                    "event_type": e.event_type,
                    "source": e.source,
                    "payload": e.payload,
                }
                for e in self.get_all_events()
            ],
        }

    def export_logs(self):
        """
        Collect stdout/stderr for every job that has actually run,
        for the "Export Logs" download.
        """
        lines = []
         
        with self.jobs_lock:
            jobs_snapshot = list(self.jobs.items())
        for job_id, job in jobs_snapshot:
            result = job.get("result")
            if not result:
                continue
            lines.append(f"===== {job_id} ({job['status']}) =====")
            lines.append(f"command: {job.get('command')}")
            lines.append(f"node: {job.get('node_id')}")
            if "stdout" in result:
                lines.append("--- stdout ---")
                lines.append(result.get("stdout") or "(empty)")
            if "stderr" in result:
                lines.append("--- stderr ---")
                lines.append(result.get("stderr") or "(empty)")
            if "message" in result:
                lines.append(f"error: {result['message']}")
            lines.append("")

        return "\n".join(lines) if lines else "No job output recorded yet."

    def emergency_stop(self):
        """
        Pause the scheduler and cancel every currently running job.
        Registered nodes are left in place (this is a stop, not a
        teardown) but no new work will be assigned until resumed.
        """
        self.pause_scheduler()

        cancelled = []
        with self.jobs_lock:
            jobs_snapshot = list(self.jobs.items())
        for job_id, job in jobs_snapshot:
            if job["status"] == "running":
                try:
                    self.cancel_job(job_id)
                    cancelled.append(job_id)
                except ValueError:
                    pass

        self.event_bus.publish(Event(
            timestamp=datetime.now(UTC), event_type="EMERGENCY_STOP",
            source="Coordinator", payload={"cancelled_job_ids": cancelled},
        ))
        _log_line(f"[EMERGENCY] Stopped. Cancelled {len(cancelled)} running job(s).")
        return cancelled
        
    def get_pending_job_count(self):
        """
        Return the number of jobs waiting in the queue.
        """
        return self.job_queue.qsize()


    def get_idle_node_count(self):
        """
        Return the number of idle nodes currently available.
        """
        return len(self.registry.available_nodes())


    def get_total_node_count(self):
        """
        Return the total number of registered nodes.
        """
        return len(self.registry.list_nodes())


    def get_registered_nodes(self):
        """
        Return a list of registered node IDs.
        """
        return self.registry.list_nodes()
    
    def get_idle_nodes(self):
        """
        Return all currently idle node objects.
        """
        # Same definition of "idle" as the scheduler and get_idle_node_count: a worker a job can really be
        # sent to (connected, not draining, not quarantined, not outdated).
        return self.registry.available_nodes()
    
    def register_job_artifact(self, job_id, node_id, filepath):
        """
        Store and register an artifact produced by a completed job.

        Returns:
            artifact_id
        """

        stored_path = self.storage_manager.store_artifact(
            node_id,
            filepath
    )

        artifact_id = self.artifact_registry.register_artifact(
             stored_path, org_id=(self.jobs.get(job_id) or {}).get("org_id"),
    )

        job = self.jobs.get(job_id)

        if job is not None:
            job.setdefault("artifacts", []).append(artifact_id)
            
        self.event_bus.publish(
            Event(
                timestamp=datetime.now(UTC),
                event_type="ARTIFACT_REGISTERED",
                source="StorageManager",
                payload={
                    "artifact_id": artifact_id
        },
    )
)

        return artifact_id
    
    def get_cluster_state(self):
        """
        Return a snapshot of the current cluster state, in the flat
        shape expected by the dashboard.
        """
        with self.jobs_lock:
            jobs_snapshot = list(self.jobs.values())
 
        return {
            "total_nodes": self.get_total_node_count(),
            "idle_nodes": self.get_idle_node_count(),
            "registered_node_count": len(self.get_registered_nodes()),
            "registered_nodes": self.get_registered_nodes(),
            "running_jobs": sum(
                1 for job in jobs_snapshot
                if job["status"] == "running"
            ),
            "completed_jobs": sum(
                1 for job in jobs_snapshot
                if job["status"] == "completed"
            ),
            "failed_jobs": sum(
                1 for job in jobs_snapshot
                if job["status"] == "failed"
            ),
        }

    def get_events(self,limit=20):
        """
        Return recent cluster events.
        """
        return self.event_bus.get_recent_events(limit)
    
    def get_all_events(self):
        """
        Return the full event history (used by analytics/diagnostics).
        """
        return self.event_bus.get_events()

    def submit_workflow(self, workflow):
        """
        Submit a workflow DAG for execution via the workflow engine.
        """
        return self.workflow_engine.submit_workflow(workflow)


    def get_workflows(self, org_id=None):
        """
        Return a summary of every workflow the engine knows about.
        Empty until a workflow has actually been submitted.

        `org_id` limits the list to one customer's workflows (an org-scoped
        API key must never see another customer's); None returns all of them
        for internal staff.
        """
        return [
            state.summary()
            for state in list(self.workflow_engine.states.values())
            if org_id is None or state.org_id == org_id
        ]


    def get_nodes(self, org_id=None):
        """
        Return a list of dicts describing every registered node, for
        use by presentation/dashboard clients. Uses getattr/get with
        defaults so a missing field never crashes the endpoint.

        `org_id` optionally filters down to nodes belonging to a
        single client -- used by the dashboard's Clients panel and
        by an org-scoped API key's view of its own fleet.
        """
        nodes = []
        # One query for every hosted worker's record, instead of one per worker per call.
        fleet_rows = (
            {r["node_id"]: r for r in self.control_plane.fleet_nodes.list_all()}
            if self.control_plane is not None else {}
        )
        
        for node_id, info in self.registry.snapshot().items():
            if org_id is not None and info.get("org_id") != org_id:
                continue
            connected = node_connected(info["node"])
            blockers, serves = self._node_blockers(info, connected, fleet_rows)
            nodes.append({
                "node_id": node_id,
                "status": info.get("status", "unknown"),
                # A hosted worker's address is GCON's infrastructure, not something its current customer needs.
                "address": None if (info.get("fleet") and org_id is not None) else info.get("address"),
                "cpu": info.get("cpu", "N/A"),
                "memory": info.get("memory", "N/A"),
                "running_jobs": info.get("running_jobs", 0),
                "last_seen": (
                    info["last_seen"].isoformat()
                    if isinstance(info.get("last_seen"), datetime)
                    else info.get("last_seen", "N/A")
                ),
                "draining": info.get("draining", False),
                "quarantined": info.get("quarantined", False),
                "quarantine_reason": info.get("quarantine_reason"),
                "org_id": info.get("org_id"),
                "gpu_name": info.get("gpu_name"),
                "gpu_memory_total": info.get("gpu_memory_total", 0),
                "gpu_memory_used": info.get("gpu_memory_used", 0),
                "gpu_utilization_percent": info.get("gpu_utilization_percent", 0.0),
                # Registered is not connected: the control stream comes up just after registration.
                "connected": connected,
                "agent_version": info.get("agent_version"),
                "outdated": bool(info.get("outdated")),
                "sandboxed": bool(getattr(info["node"], "sandboxed", False)),
                "shared_pool": bool(info.get("shared_pool")),
                "fleet": bool(info.get("fleet")),
                "lease_state": info.get("lease_state"),
                # Who this worker can take jobs from, and what (if anything) stops it taking a customer's job
                # right now. Empty blockers = it can run a customer job as soon as it is idle.
                "serves": serves,
                "blockers": blockers,
                "can_run_customer_jobs": not blockers,
            })

        return nodes

    def _node_blockers(self, info, connected, fleet_rows=None):
        """(blockers, serves) for one registry entry. The same rules the scheduler applies (select_node and
        registry.dispatchable), stated per worker so staff can see WHY an 'online' worker is not taking jobs."""
        node = info["node"]
        sandboxed = bool(getattr(node, "sandboxed", False))
        blockers = []
        if info.get("status") == "offline":
            blockers.append("offline: no heartbeat")
        elif not connected:
            blockers.append("registered but its control stream is not connected")
        if info.get("outdated"):
            blockers.append(
                f"worker version {info.get('agent_version') or 'unknown'} is below the minimum "
                f"{self.registry.min_worker_version}")
        if info.get("draining"):
            blockers.append("draining")
        if info.get("quarantined"):
            blockers.append("quarantined")
        if info.get("fleet"):
            # Hosted by GCON: serves a customer only while that customer holds a lease on it.
            row = (fleet_rows or {}).get(node.node_id)
            state = info.get("lease_state")
            if state is None:
                serves = "GCON hosted fleet, not leased"
                blockers.append("hosted worker, not leased to any organization")
            else:
                serves = f"GCON hosted fleet, leased to organization {info.get('lease_org_id')}"
                if state != "active":
                    blockers.append(f"lease is {state}: no new jobs; the worker is being cleaned")
            if row and row.get("held_reason"):
                blockers.append(f"held out of the pool: {row['held_reason']}")
            if not sandboxed:
                blockers.append("no verified container sandbox (hosted workers require one)")
            if version_below(info.get("agent_version"), FLEET_MIN_WORKER_VERSION):
                blockers.append(
                    f"worker version {info.get('agent_version') or 'unknown'} cannot clean itself between customers; "
                    f"needs {FLEET_MIN_WORKER_VERSION} or newer")
        elif info.get("org_id") is not None:
            serves = f"organization {info['org_id']}"
            if self._sandbox_policy == "required" and not sandboxed:
                blockers.append("no verified container sandbox (customer jobs require one)")
        elif info.get("shared_pool"):
            serves = "shared pool"
            if not sandboxed:
                blockers.append("no verified container sandbox (the shared pool requires one)")
        else:
            serves = "jobs with no organization only"
            blockers.append(
                "no organization (enrolled with the shared token) and not in the shared pool: takes no customer jobs")
        return blockers, serves

    def archive_node(self, node_id):
        """Take a worker that is gone off the dashboard and out of its organization's worker count. Only a worker
        that is offline (or already absent from the live registry) can be archived: an online one is drained or
        stopped first. The record itself stays, because receipts and job attempts still point at it; a worker
        that reconnects later clears the archive on its own."""
        try:
            status = self.registry.get_node_info(node_id).get("status")
        except ValueError:
            status = None
        if status is not None and status != "offline":
            raise ValueError(f"Worker '{node_id}' is {status}, not offline. Drain or stop it first.")
        if self.control_plane is not None and self.control_plane.worker_leases.get_open_for_node(node_id):
            raise ValueError(f"Worker '{node_id}' has an open lease; release the lease first.")
        known_durably = self.control_plane is not None and self.control_plane.nodes.get(node_id) is not None
        if status is None and not known_durably:
            raise ValueError(f"Worker '{node_id}' is not known to this coordinator.")
        if status is not None:
            self.event_bus.publish(Event(
                timestamp=datetime.now(UTC), event_type=EventType.NODE_DEREGISTERED, source="Coordinator",
                payload={"node_id": node_id, "status": "archived"},
            ))
            self.registry.remove(node_id)
        if known_durably:
            self.control_plane.nodes.archive(node_id)
        _log_line(f"Node '{node_id}' archived.")
        return {"node_id": node_id, "archived": True}

    def archive_offline_nodes(self):
        """Archive every worker that is currently offline. Returns the ids archived."""
        gone = [
            node_id for node_id, info in self.registry.snapshot().items() if info.get("status") == "offline"
        ]
        archived = []
        for node_id in gone:
            try:
                self.archive_node(node_id)
                archived.append(node_id)
            except ValueError:
                continue
        return {"archived": archived, "count": len(archived)}

    def get_jobs_page(self, status=None, search=None, org_id=None, limit=50, offset=0):
        """
        Real server-side pagination for the Executions tab -- distinct
        from get_jobs() above, which only ever sees this coordinator's
        bounded in-memory job set (see restore_from_persistence's
        docstring for why that's bounded: unlimited history there
        would defeat the whole point of that bound). This queries the
        durable control-plane DB directly when one is attached, so
        "page 40 of failed jobs from three days ago" works correctly
        even though that job is long gone from memory.

        Returns (items, total_count). Falls back to paginating over
        the in-memory get_jobs() result only when there's no
        control_plane at all (LocalTransport / most tests) -- still
        correctly bounded to a single page's worth of dict work
        either way, just scoped to whatever this process currently
        holds instead of full history.
        """
        if self.control_plane is not None:
            rows, total = self.control_plane.jobs.search_paginated(
                status=status, search=search, org_id=org_id, limit=limit, offset=offset,
            )
            items = []
            for row in rows:
                # Enrich with what's only available in-memory (receipt
                # id, live node assignment) when this job is still
                # resident there; a job old enough to have been
                # evicted from memory just gets these as None -- the
                # full detail drawer (get_execution_detail) still has
                # the DB-fallback path for that case.
                live = self.jobs.get(row["job_id"])
                receipt = self.receipts.get(row["job_id"]) if live else None
                result = (live or {}).get("result") or {}
                items.append({
                    "job_id": row["job_id"],
                    "status": row["status"],
                    "node_id": (live or {}).get("node_id"),
                    "created_at": row["submitted_at"],
                    "completed_at": row.get("completed_at"),
                    "receipt_id": receipt.get("receipt_id", row["job_id"]) if receipt else None,
                    "created_by": row.get("created_by"),
                    "workflow_id": row.get("workflow_id"),
                    "org_id": row.get("org_id"),
                    "client_reference": row.get("client_reference"),
                    "runtime_seconds": result.get("runtime_seconds"),
                })
            return items, total

        # No control_plane at all: fall back to slicing the in-memory
        # get_jobs() result.
        all_jobs = self.get_jobs(org_id=org_id, status=status)
        if search:
            needle = search.lower()
            all_jobs = [
                j for j in all_jobs
                if needle in j["job_id"].lower()
            ]
        total = len(all_jobs)
        return all_jobs[offset:offset + limit], total

    def get_job_status_counts(self):
        """Cheap grouped counts for the Executions tab's summary
        tiles -- see JobRepository.count_by_status's docstring for why
        this replaces computing them by filtering a fetched job list."""
        if self.control_plane is not None:
            counts = self.control_plane.jobs.count_by_status()
        else:
            counts = {}
            with self.jobs_lock:
                for job in self.jobs.values():
                    counts[job["status"]] = counts.get(job["status"], 0) + 1
        return {
            "total": sum(counts.values()),
            "queued": counts.get("pending", 0),
            "running": counts.get("running", 0),
            "completed": counts.get("completed", 0),
            "failed": counts.get("failed", 0),
            "cancelled": counts.get("cancelled", 0),
        }

    def get_jobs(self, created_by=None, org_id=None, status=None, limit=None):
        """
        Return a dashboard summary about all jobs, newest first.

        `created_by` optionally filters the result down to jobs
        submitted by a single user_id -- used by
        ManagementLayer.get_user_stats() to compute real, live
        per-user usage metrics instead of a permanently-zero counter.

        `org_id` optionally filters down to jobs submitted for a
        single client -- used by the dashboard's Clients panel and
        by an org-scoped API key's view of its own jobs.

        `status` optionally filters to a single job status (e.g.
        "failed", "pending"). `limit` caps how many jobs are
        returned. Both exist because the dashboard's jobs panel was
        previously handed every job ever submitted, unfiltered and
        unpaginated -- fine at low volume, unusable once a cluster
        has run a few hundred jobs and someone just wants to see
        what's currently failed or pending.
        """
        jobs = []
        has_filter = created_by is not None or org_id is not None or status is not None

        # Newest first: self.jobs is insertion-ordered (oldest first),
        # which buried exactly the jobs someone checking the dashboard
        # cares most about -- the ones that just ran -- at the bottom.
        if limit is not None and not has_filter:
            # Fast path: with no filter, the answer is exactly "the
            # last `limit` jobs in insertion order" -- no need to copy
            # every job in history into a new list first just to read
            # the most recent handful off the end of it. islice over
            # reversed(dict.items()) walks the dict directly and stops
            # after `limit`, so this is O(limit), not O(total jobs).
            # Still done under jobs_lock (not released early) because
            # taking only part of a live iterator over self.jobs while
            # another thread concurrently inserts (submit_job) would
            # raise "dictionary changed size during iteration" -- same
            # hazard the full-copy path below guards against, just
            # bounded to a slice instead of a whole-dict copy.
            with self.jobs_lock:
                jobs_snapshot = list(
                    itertools.islice(reversed(self.jobs.items()), limit)
                )
        else:
            # Filtered and/or unlimited: still need to search the full
            # history to guarantee every matching job is found, so
            # there's no way to bound this to less than O(total jobs)
            # without an index on status/created_by/org_id -- that's a
            # real design decision (what to index, memory cost of
            # maintaining it), not something to invent silently here.
            with self.jobs_lock:
                jobs_snapshot = list(self.jobs.items())
            jobs_snapshot = list(reversed(jobs_snapshot))

        for job_id, job in jobs_snapshot:
            if created_by is not None and job.get("created_by") != created_by:
                continue
            if org_id is not None and job.get("org_id") != org_id:
                continue
            if status is not None and job["status"] != status:
                continue
            jobs.append(self._job_summary(job_id, job))
            if limit is not None and len(jobs) >= limit:
                break
        return jobs

    def get_job_for_org(self, job_id, org_id=None):
        """One job by id, without scanning every job: from memory when it is still there, otherwise from the control plane
        (a finished job is dropped from memory past _max_jobs_in_memory, and after a restart only live ones are reloaded).
        None when there is no such job or it belongs to another organization (`org_id=None` means any, as for staff)."""
        with self.jobs_lock:
            job = self.jobs.get(job_id)
        receipt = _NOT_GIVEN
        if job is None:
            job = self._load_job_from_control_plane(job_id)
            receipt = self._load_receipt_from_control_plane(job_id=job_id) if job is not None else None
        if job is None or (org_id is not None and job.get("org_id") != org_id):
            return None
        return self._job_summary(job_id, job, receipt)

    def _job_summary(self, job_id, job, receipt=_NOT_GIVEN):
        """One job as the dashboard and the customer API show it. `receipt` defaults to the in-memory one; a job read
        back from the database passes the receipt it found there (or None)."""
        if receipt is _NOT_GIVEN:
            receipt = self.receipts.get(job_id)
        result = job.get("result") or {}
        metrics = result.get("metrics") if isinstance(result.get("metrics"), dict) else {}
        # Raw stdout: hashed into the receipt's output_hash (a
        # verification proof, not a readable result) but never
        # otherwise surfaced -- fine for jobs where only the side
        # effect mattered, useless for a job whose entire point is
        # a computed answer (e.g. an ML prediction). Capped at 8KB
        # so one runaway job can't bloat every /jobs response;
        # full output is still in job["result"] in-process.
        stdout = result.get("stdout")
        output = None
        if stdout is not None:
            output = stdout if len(stdout) <= 8192 else stdout[:8192] + "... (truncated)"
        return {
            "job_id": job_id,
            "status": job["status"],
            "node_id": job.get("node_id"),
            "created_at": job.get("created_at"),
            "completed_at": job.get("completed_at"),
            "receipt_id": receipt.get("receipt_id", job_id) if receipt else None,
            "artifacts": len(job.get("artifacts", [])),
            "created_by": job.get("created_by"),
            "workflow_id": job.get("workflow_id"),
            "org_id": job.get("org_id"),
            "client_reference": job.get("client_reference"),
            # For a job submitted with `github`: {type, repo, ref, commit}; None otherwise.
            "source": job.get("source"),
            # Automatically measured wall-clock runtime for this
            # job (GCONAgent.execute_job), None until it finishes.
            # This is the real, always-available "compute usage"
            # signal -- distinct from the opt-in "usage" below,
            # which only exists if the job's own command chose to
            # report something (e.g. LLM token counts).
            "runtime_seconds": result.get("runtime_seconds"),
            # Opt-in usage report a job's own command wrote to
            # GCON_USAGE_REPORT_PATH (see GCONAgent.execute_job) --
            # None if the job hasn't finished yet, ran on a node
            # too old to capture it, or (most commonly) the job's
            # command didn't write one. Never fabricated.
            "usage": metrics.get("usage"),
            "output": output,
            # How this job was configured at submission (see
            # submit_job) -- previously stored on the job but
            # never returned, so a customer had no way to see
            # which capabilities they had actually asked for.
            "kind": job.get("kind", "command"),
            "requires": job.get("requires"),
            "verify": job.get("verify"),
            # Why a queued job has not started (None once it has).
            "waiting_reason": self._waiting_reason(job),
            # 'shared' if an organization's job ran on the shared worker
            # pool, 'dedicated' if on one of its own workers, None for a
            # job with no org or not yet placed.
            "execution_pool": job.get("execution_pool"),
            # Replicated-execution verdict (None for a job that
            # wasn't replicated) -- whether the replicas agreed.
            "verification": self._job_verification(job),
            # Why a non-successful job ended the way it did. The
            # agent reports this under "error" (timeout / exception)
            # or, for the dispatch-failure path, "message"; a
            # command that simply exited non-zero has neither, so
            # fall back to its stderr. Capped like "output" so one
            # runaway job can't bloat every /jobs response.
            "error": self._job_error_text(job, result),
            "return_code": result.get("return_code"),
        }

    @staticmethod
    def _job_error_text(job, result):
        """
        Human-readable reason a job did not succeed, or None for a job
        that is still pending/running or completed successfully. Never
        fabricated: returns None when the result carries no error text.
        """
        if job.get("status") not in ("failed", "cancelled"):
            return None
        text = result.get("error") or result.get("message")
        if not text:
            text = result.get("stderr")
        if not text:
            return None
        text = str(text)
        return text if len(text) <= 4096 else text[:4096] + "... (truncated)"

    def get_storage(self):
        """
        Return storage information.
        """
        return {
            "artifacts": self.artifact_registry.artifacts
        }

    def get_metrics(self):
        """
        Return cluster metrics.
        """
        collector = MetricsCollector(self)

        return {
            "nodes": collector.collect_node_metrics(),
            "jobs": collector.collect_job_metrics(),
        }
        
    def _commit_receipt_verification(self, job_id, receipt, is_valid):
        """
        Record a freshly-computed validate_proof() result for job_id
        into _receipt_verified_cache and keep the running
        _verified_receipt_count/_unverified_receipt_count totals in
        lockstep with it. Shared by get_receipts() and
        _drain_pending_receipt_verifications(), since both can end up
        being the first to verify a given job_id.

        `receipt` is the exact receipt object this is_valid result was
        computed for. The identity check against self.receipts[job_id]
        happens under the same lock acquisition as the cache write --
        not as a separate check beforehand -- so a receive_receipt()
        overwrite landing in the gap between "we finished verifying"
        and "we're about to cache the result" can't still get its
        stale result committed under the new receipt's job_id: this
        becomes a no-op instead, and the re-queued job_id (see
        receive_receipt) gets verified fresh on the next call.

        Returns True if this call actually committed the result,
        False if it was skipped -- either because another concurrent
        caller already had (a receipt's verification result is
        deterministic given its immutable proof, so it's safe to just
        skip rather than recompute or double-count), or because the
        receipt was superseded before we could commit.
        """
        with self.receipts_lock:
            if job_id in self._receipt_verified_cache:
                return False
            if self.receipts.get(job_id) is not receipt:
                return False
            self._receipt_verified_cache[job_id] = is_valid
            if is_valid:
                self._verified_receipt_count += 1
            else:
                self._unverified_receipt_count += 1

        # Persist outside the receipts_lock -- a DB write acquires
        # ControlPlaneDatabase's own lock, and there's no need to hold
        # both for its duration. Best-effort: a failure here doesn't
        # invalidate the in-memory result just committed above (which
        # is what every existing verified/unverified check in this
        # process actually reads), it only means the DB's `verified`
        # column -- used by search_paginated's WHERE verified=? filter
        # and count_by_verified's summary tiles -- stays stale for
        # this one receipt until the next successful write.
        if self.control_plane is not None:
            try:
                self.control_plane.receipts.mark_verified_by_job_id(job_id, is_valid)
            except Exception as e:
                _log_line(f"[WARN] Failed to persist verification result for '{job_id}': {e!r}")

        return True

    def _drain_pending_receipt_verifications(self):
        """
        Verify only the receipts that have arrived (or been
        overwritten) since the last drain, instead of rescanning all
        of self.receipts to work out what isn't cached yet -- that
        scan was itself O(total receipts) even after
        _receipt_verified_cache eliminated the repeated HMAC cost, so
        health_check_loop's 3-second tick would still fall further and
        further behind as cumulative history grew. This is what that
        tick calls now, so its per-tick cost is O(receipts since the
        last tick), not O(receipts ever recorded).

        Returns the list of (job_id, receipt, is_valid) newly verified
        by this call, for health_check_loop's event-publishing.
        """
        with self.receipts_lock:
            pending = list(self._pending_receipt_ids)
            self._pending_receipt_ids.clear()
            receipts_by_id = {
                job_id: self.receipts.get(job_id) for job_id in pending
                if job_id not in self._receipt_verified_cache
            }

        newly_verified = []
        for job_id, receipt in receipts_by_id.items():
            if receipt is None:
                # Removed or reassigned again since we queued it; a
                # later receive_receipt() call already re-queued it,
                # so it'll be picked up on the next drain.
                continue
            if self.receipts.get(job_id) is not receipt:
                # Cheap early skip: already stale by the time we got
                # here, no need to spend a validate_proof() call on a
                # receipt we're not going to be able to commit anyway
                # (the authoritative check is in
                # _commit_receipt_verification below).
                continue
            is_valid, _ = self.verifier.validate_proof(receipt.get("proof", {}))
            # This is the "official" automatic verification moment for
            # a single-node job's receipt (the replicated path's own
            # agreement check already emits verification_pass/fail
            # itself in _run_replicated_job -- this covers the
            # single-node HMAC-signature-only case, which never goes
            # through that comparison at all). trace_id comes off the
            # receipt itself (see create_receipt call sites above),
            # not a job_id lookup, so this still works for a receipt
            # whose job has since been evicted from self.jobs.
            self.telemetry.emit(
                "verification_pass" if is_valid else "verification_fail",
                trace_id=receipt.get("trace_id") or telemetry_module.new_trace_id(),
                level="INFO" if is_valid else "WARN",
                job_id=job_id, node_id=receipt.get("node_id"),
            )
            if self._commit_receipt_verification(job_id, receipt, is_valid):
                newly_verified.append((job_id, receipt, is_valid))

        return newly_verified

    def get_receipts_page(self, verified=None, search=None, org_id=None, limit=50, offset=0):
        """Real server-side pagination for the Receipts tab -- see
        get_jobs_page's docstring, same reasoning. Returns (items,
        total_count).

        `org_id` filters to receipts whose job belongs to that org --
        see ReceiptRepository.search_paginated's join against jobs
        for the DB-backed path, and get_receipts()'s docstring for
        why a receipt row needs this indirection (no org_id column
        of its own)."""
        if self.control_plane is not None:
            rows, total = self.control_plane.receipts.search_paginated(
                verified=verified, search=search, org_id=org_id, limit=limit, offset=offset,
            )
            items = []
            for row in rows:
                payload = row.get("payload") or {}
                items.append({
                    "receipt_id": row["receipt_id"],
                    "payload_receipt_id": (row.get("payload") or {}).get("receipt_id"),   # the id a job and GET /receipts/{id} use
                    "job_id": row["job_id"],
                    "node_id": row.get("node_id"),
                    "created_at": row.get("uploaded_at"),
                    "verified": bool(row.get("verified")),
                    "status": (self.jobs.get(row["job_id"]) or {}).get("status", "failed"),
                })
            return items, total

        # No control_plane: fall back to slicing the in-memory
        # get_receipts() result (already bounded by
        # _max_receipts_in_memory, so still cheap even unfiltered).
        all_receipts = self.get_receipts(org_id=org_id)
        if verified is not None:
            all_receipts = [r for r in all_receipts if bool(r.get("verified")) == verified]
        if search:
            needle = search.lower()
            all_receipts = [
                r for r in all_receipts
                if needle in r.get("receipt_id", "").lower() or needle in r.get("job_id", "").lower()
            ]
        total = len(all_receipts)
        return all_receipts[offset:offset + limit], total

    def get_receipt_verification_counts(self):
        """Cheap grouped counts for the Receipts tab's (and the
        websocket bootstrap payload's) summary tiles -- see
        ReceiptRepository.count_by_verified's docstring for why this
        replaces PresentationLayer.get_receipts_summary's previous
        approach of building the entire receipt list just to sum()
        a boolean over it."""
        if self.control_plane is not None:
            return self.control_plane.receipts.count_by_verified()
        with self.receipts_lock:
            total = len(self.receipts)
            verified = self._verified_receipt_count
        return {"total": total, "verified": verified, "unverified": total - verified}

    def _record_policy_result(self, policy_report, receipt_id=None, job_id=None):
        """Fold one PolicyEngine.evaluate() result into the Assure totals. Called once per receipt that actually gets
        evaluated -- including once per replica on a verify-tagged job, since each replica carries its own
        policy_report.

        Counted incrementally in memory (the Assure pillar is rendered on every websocket tick) AND, when there is a
        database, saved as one row per receipt (policy_evaluations), so the totals survive a restart. A failed save is
        an event (policy_result_persist_failed), never a failed job: the in-memory count still holds until a restart."""
        if not policy_report:
            return
        trusted = bool(policy_report.get("trusted"))
        with self.receipts_lock:
            if trusted:
                self._policy_compliant_count += 1
            else:
                self._policy_exception_count += 1
        if self.control_plane is not None and receipt_id:
            failed = [c.get("message") for c in (policy_report.get("checks") or []) if not c.get("passed")]
            try:
                self.control_plane.policy_evaluations.record(
                    receipt_id, job_id or "", trusted, failed, datetime.now(UTC).isoformat())
            except Exception as e:
                self.telemetry.warning(
                    f"[WARN] Policy result for receipt '{receipt_id}' could not be saved; the Assure totals will not "
                    f"include it after a restart: {e!r}",
                    event_type="policy_result_persist_failed", job_id=job_id, payload={"error": repr(e)},
                )

    def get_policy_evaluation_counts(self):
        """Aggregate counts for the control plane's Assure pillar: {"compliant", "exceptions", "evaluated"}.

        With a database these are the stored results (policy_evaluations), so they survive a restart; they cover
        receipts evaluated since that table existed (receipts from before have no stored result, and are not
        guessed). Without a database, or if it cannot be read, they are this process's own running totals, which
        start again at zero. `evaluated` is returned so a caller can tell "no exceptions yet" from "nothing
        evaluated" and not show a zero as a clean bill of health."""
        if self.control_plane is not None:
            try:
                return self.control_plane.policy_evaluations.counts()
            except Exception as e:
                _log_line(f"[WARN] Could not read stored policy results, using this process's own totals: {e!r}")
        with self.receipts_lock:
            compliant = self._policy_compliant_count
            exceptions = self._policy_exception_count
        return {
            "compliant": compliant,
            "exceptions": exceptions,
            "evaluated": compliant + exceptions,
        }

    def get_receipts(self, org_id=None):
        """
        Return a dashboard-friendly summary of all receipts.

        `org_id`, when given, filters down to receipts belonging to
        jobs submitted for that org (looked up via self.jobs -- a
        receipt row itself carries no org_id column, only its job_id
        does; see get_receipts_page's DB-backed counterpart, which
        joins against the jobs table for the same reason). This
        previously had NO org filtering at all -- any caller got
        every receipt in history regardless of which org's job it
        belonged to.

        `verified` is the real signed-proof HMAC check (the same check
        `verify_all_receipts` uses), computed once per receipt and
        cached in _receipt_verified_cache rather than re-run on every
        call -- a receipt's proof cannot change after it's stored (see
        receive_receipt), so re-verifying an unchanged receipt again
        is wasted work, not extra safety. The cache is invalidated
        whenever a job_id's receipt is actually replaced, so a
        genuinely new proof is still verified fresh. This call is
        still O(total receipts) to build the snapshot/result list, but
        no longer does an HMAC check per receipt on every call --
        previously the dominant cost at scale, since this is invoked
        every 3s by health_check_loop regardless of how much of the
        receipt history is actually new.
        """
        receipts = []

        # Two lock acquisitions total for this whole call -- not one
        # per receipt. Taking the lock inside the per-item loop below
        # (an earlier version of this fix did exactly that) trades the
        # HMAC cost for ~N RLock acquire/release pairs instead, which
        # profiled as the new dominant cost at scale: a plain dict
        # snapshot copy is cheap enough to just take once up front.
        with self.receipts_lock:
            receipts_snapshot = list(self.receipts.items())
            cache_snapshot = dict(self._receipt_verified_cache)

        new_results = {}
        for job_id, receipt in receipts_snapshot:
            if job_id in cache_snapshot:
                continue
            is_valid, _ = self.verifier.validate_proof(receipt.get("proof", {}))
            new_results[job_id] = (receipt, is_valid)

        for job_id, (receipt, is_valid) in new_results.items():
            self._commit_receipt_verification(job_id, receipt, is_valid)

        for job_id, receipt in receipts_snapshot:

            if org_id is not None:
                job_org_id = (self.jobs.get(job_id) or {}).get("org_id")
                if job_org_id is None and job_id not in self.jobs:
                    # Evicted from in-memory self.jobs (see
                    # _evict_completed_if_over_capacity) -- fall back
                    # to the durable record rather than treating a
                    # merely-evicted job as org_id=None and either
                    # wrongly excluding it or, worse, wrongly
                    # including it under a filter it doesn't match.
                    job_org_id = (self._load_job_from_control_plane(job_id) or {}).get("org_id")
                if job_org_id != org_id:
                    continue

            is_valid = cache_snapshot.get(job_id)
            if is_valid is None:
                is_valid = new_results[job_id][1]

            receipts.append({
                # self.receipts is keyed by job_id (see receive_receipt),
                # but the receipt's own real identity is its receipt_id
                # field — a content hash — so that is what's displayed
                # and what get_receipt_detail() looks callers up by.
                "receipt_id": receipt.get("receipt_id", job_id),
                "job_id": receipt.get("job_id", job_id),
                "status": receipt.get("status", "unknown"),
                "created_at": receipt.get("issued_at", "N/A"),
                "verified": is_valid,
        })

        return receipts

    def _resolve_artifacts(self, artifact_ids):
        """
        Shared artifact-resolution used by both get_receipt_detail and
        get_execution_detail, so the two views can never disagree
        about what an execution actually produced.
        """
        artifacts = []
        for artifact_id in artifact_ids:
            artifact = self.artifact_registry.get_artifact(artifact_id)
            if artifact:
                artifacts.append({
                    "artifact_id": artifact.artifact_id,
                    "filename": artifact.filename,
                    "sha256": artifact.sha256,
                    "size": artifact.size,
                    "uploaded_at": artifact.uploaded_at,
                })
        return artifacts

    def get_receipt_detail(self, receipt_id, org_id=None):
        """
        Return the full record for a single receipt, for the Receipt
        Explorer: proof (hash/signature/timestamp/metrics), live
        verification, the execution it attests to, and the artifacts
        that execution produced. Returns None if not found.

        Reuses the job and artifact registries rather than storing a
        second copy of this data on the receipt itself.
        """
        with self.receipts_lock:
            receipts_snapshot = list(self.receipts.values())

        receipt = None
        for candidate in receipts_snapshot:
            if candidate.get("receipt_id") == receipt_id:
                receipt = candidate
                break

        if receipt is None:
            receipt = self._load_receipt_from_control_plane(receipt_id=receipt_id, org_id=org_id)

        if receipt is None:
            return None

        proof = receipt.get("proof", {})
        is_valid, message = self.verifier.validate_proof(proof)
        if is_valid:
            is_valid, message = self.verifier.validate_receipt_fields(receipt)
        registered_key = None
        if self.control_plane is not None and receipt.get("agent_id"):
            try:
                node_row = self.control_plane.nodes.get(receipt["agent_id"])
                registered_key = node_row.get("ed25519_public_key") if node_row else None
            except Exception:
                registered_key = None
        worker_attestation_valid, worker_attestation_message = (
            self.verifier.validate_worker_attestation(
                receipt, registered_public_key_pem=registered_key,
                require_registered_key=self.control_plane is not None,
            )
        )

        job_id = receipt.get("job_id")
        with self.jobs_lock:
            job = self.jobs.get(job_id)
        if job is None:
            job = self._load_job_from_control_plane(job_id) or {}

        artifacts = self._resolve_artifacts(job.get("artifacts", []))

        # Real, human-readable proof of what actually ran -- e.g. a
        # GPU job's own printed "device: Tesla T4" / measured gflops /
        # loss values -- was being hashed into output_hash but never
        # otherwise surfaced anywhere in the dashboard (same 8KB cap
        # as get_jobs()'s "output" field, so one runaway job's stdout
        # can't bloat this response).
        job_result = job.get("result") or {}
        stdout = job_result.get("stdout")
        output = None
        if stdout is not None:
            output = stdout if len(stdout) <= 8192 else stdout[:8192] + "... (truncated)"
        # A replica carries its own output (see _run_replicated_job);
        # the job's output is only the primary replica's.
        output = receipt.get("replica_output", output)

        # For a verify-tagged job, every replica's own independently-
        # signed receipt lives in self.replica_receipts (see
        # _run_replicated_job/receive_replica_receipt) -- this receipt
        # is only ever one of them (the primary, or whichever one this
        # receipt_id resolves to). Surface the sibling list so the
        # Receipt Inspector can show the full witness set, not just
        # this one node's view of it.
        with self.replica_receipts_lock:
            replica_list = list(self.replica_receipts.get(job_id, []))
        replicas_summary = None
        if replica_list:
            replicas_summary = [
                {
                    "receipt_id": r.get("receipt_id"),
                    "node_id": r.get("agent_id"),
                    "output_hash": r.get("output_hash"),
                    "policy_trusted": (r.get("policy_report") or {}).get("trusted"),
                }
                for r in replica_list
            ]

        # Per-replica policy_report (attached directly to this receipt
        # by _run_replicated_job) takes precedence over the job-level
        # one, which for a verify-tagged job only ever reflects the
        # primary replica -- a non-primary receipt has its own real
        # evaluation and shouldn't silently show someone else's.
        policy_report = receipt.get("policy_report", job.get("policy_report"))

        # One reconciled decision over the four trust signals above
        # (crypto/attestation/policy/replication), instead of leaving
        # every caller to reconcile the sibling fields themselves --
        # see gcon.execution.assurance's module docstring for the
        # precedence rules. Built from values already computed on
        # this call (is_valid, worker_attestation_valid/_message,
        # policy_report, and receipt["execution_proof"] below) -- no
        # new verification work happens here.
        assurance = synthesize_assurance(
            crypto_verified=is_valid,
            crypto_message=message,
            worker_attestation=(
                {
                    "verified": worker_attestation_valid,
                    "verification_message": worker_attestation_message,
                }
                if receipt.get("worker_attestation")
                else None
            ),
            policy_report=policy_report,
            execution_proof=receipt.get("execution_proof"),
        )

        return {
            "receipt_id": receipt.get("receipt_id"),
            "job_id": job_id,
            "agent_id": receipt.get("agent_id"),
            "status": receipt.get("status", "unknown"),
            "issued_at": receipt.get("issued_at"),
            "input_hash": receipt.get("input_hash"),
            "output_hash": receipt.get("output_hash"),
            "output": output,
            "verified": is_valid,
            "verification_message": message,
            "kind": job.get("kind", "command"),
            "stages_expected": (job.get("stages") or {}).get("expected"),
            # PolicyEngine.evaluate()'s report, or None if this receipt
            # predates policy wiring / policy evaluation itself failed
            # (see the [WARN] log -- deliberately not fabricated as
            # trusted here).
            "policy": policy_report,
            # None for an ordinary single-node job. For a verify-tagged
            # job, the comparison result across all replicas (see
            # gcon.execution.replication) -- deliberately NOT part of
            # the signed "proof" below; see replication.py's module
            # docstring for why.
            "execution_proof": receipt.get("execution_proof"),
            "replicas": replicas_summary,
            # Job-self-reported, opt-in, never independently verified by
            # GCON (see GCONAgent.execute_job's usage_report_path
            # docstring) -- deliberately not part of the signed "proof"
            # below, same reasoning as execution_proof above.
            "usage": receipt.get("usage"),
            # Estimated using current pricing against this one job's
            # measured runtime + reported usage -- see
            # billing.pricing.estimate_job_cost's docstring for why
            # this is deliberately NOT the same rounding invoicing.py
            # uses for a real invoice line.
            "cost_estimate": estimate_job_cost(job_result, load_pricing(self.control_plane), receipt=receipt),
            "proof": {
                "algorithm": "HMAC-SHA256",
                "gpu": proof.get("gpu"),
                "runtime_seconds": proof.get("runtime_seconds"),
                "timestamp": proof.get("timestamp"),
                "metrics": proof.get("metrics", {}),
                # Present (possibly partial -- see GCONAgent.execute_job)
                # only for "staged" jobs; already inside metrics (agent_
                # daemon.py folds it in before upload) but pulled up to
                # the top level here since it's proof content in its own
                # right, not just another metric among cpu/memory/gpu.
                "stages": proof.get("metrics", {}).get("stages", []),
                "signature": proof.get("signature"),
                # Only for a job that ran a code bundle (see _bundle_receipt_fields); signed into the proof.
                **{k: proof[k] for k in ("code_bundle_hash", "output_files", "source_commit", "source_repo") if proof.get(k)},
            },
            # The node's OWN Ed25519 signature over its own result
            # (see gcon.execution.worker_identity), independent of
            # GCON's HMAC key above -- None when this receipt has none
            # (older agent build, or a transport with no per-node
            # identity), not a fabricated failing block. `verified`
            # here is recomputed fresh on every call (see
            # validate_worker_attestation's own docstring for why it's
            # never a value stored on the receipt and just read back).
            "worker_attestation": (
                {
                    "verified": worker_attestation_valid,
                    "verification_message": worker_attestation_message,
                    # Exactly what the node signed. Without it the signature below cannot be
                    # re-checked by anyone holding only the receipt (gcon-verify).
                    "payload": (receipt.get("worker_attestation") or {}).get("payload"),
                    "node_id": (receipt.get("worker_attestation") or {}).get("payload", {}).get("node_id"),
                    "job_spec_hash": (receipt.get("worker_attestation") or {}).get("payload", {}).get("job_spec_hash"),
                    "attempt_id": (receipt.get("worker_attestation") or {}).get("payload", {}).get("attempt_id"),
                    # How the node itself says it ran the job ("docker" |
                    # "subprocess"; None from a worker that predates the
                    # field). Part of what the node signed, so it counts
                    # only when `verified` above is True.
                    "execution_backend": (receipt.get("worker_attestation") or {}).get("payload", {}).get("execution_backend"),
                    # Which container image the node says the job ran in (reference, and the content id that
                    # reference pointed at on that machine). Signed by the node; None for a job that did not
                    # run in a container or from a worker that predates the field.
                    "image": (receipt.get("worker_attestation") or {}).get("payload", {}).get("image"),
                    "image_id": (receipt.get("worker_attestation") or {}).get("payload", {}).get("image_id"),
                    "signature": (receipt.get("worker_attestation") or {}).get("signature"),
                    "public_key_pem": (receipt.get("worker_attestation") or {}).get("public_key_pem"),
                }
                if receipt.get("worker_attestation")
                else None
            ),
            "execution": {
                "node_id": job.get("node_id"),
                "created_at": job.get("created_at"),
                "completed_at": job.get("completed_at"),
                "status": job.get("status"),
            },
            "artifacts": artifacts,
            "assurance": assurance,
        }

    def get_execution_detail(self, job_id):
        """
        Return the full lifecycle record for a single execution, for
        the Executions page: the job itself, the artifacts it
        produced, and — if one exists — its receipt's live
        verification. Returns None if the job isn't found.

        A job only ever reaches "receipt generated" by actually
        having an entry in self.receipts keyed to its job_id; there
        is no separate flag to go stale.
        """
        with self.jobs_lock:
            job = self.jobs.get(job_id)

        if job is None:
            job = self._load_job_from_control_plane(job_id)

        if job is None:
            return None

        with self.receipts_lock:
            receipts_snapshot = list(self.receipts.values())

        receipt = None
        for candidate in receipts_snapshot:
            if candidate.get("job_id") == job_id:
                receipt = candidate
                break

        if receipt is None and self.control_plane is not None:
            receipt = self._load_receipt_from_control_plane(job_id=job_id)

        verified = None
        verification_message = None
        if receipt is not None:
            verified, verification_message = self.verifier.validate_proof(receipt.get("proof", {}))

        artifacts = self._resolve_artifacts(job.get("artifacts", []))

        return {
            "job_id": job_id,
            "status": job.get("status"),
            "node_id": job.get("node_id"),
            "created_at": job.get("created_at"),
            "completed_at": job.get("completed_at"),
            "artifacts": artifacts,
            "receipt_id": receipt.get("receipt_id") if receipt else None,
            "verified": verified,
            "verification_message": verification_message,
        }

    def get_job_attempts(self, job_id):
        """
        Return the durable dispatch-attempt history for one job, most
        recent first: attempt_number, which node it was dispatched to,
        its status, and when it was dispatched/completed. This is
        what answers "how many times was this job attempted, where,
        by which worker, and what happened on each attempt" --
        previously unanswerable even though every real (GrpcTransport)
        dispatch already recorded a durable row for it (see
        JobAttemptRepository); nothing ever read it back.

        Returns [] (not an error) when there's no control_plane (a
        LocalTransport-only coordinator, e.g. most tests) or the job
        has no recorded attempts yet -- both real, non-error cases,
        not "job not found" (callers that need to distinguish "job
        doesn't exist" should check get_jobs/get_execution_detail
        first, same pattern as get_node_enrollment_history).
        """
        if self.control_plane is None:
            return []
        attempts = self.control_plane.job_attempts.list_for_job(job_id)
        return list(reversed(attempts))

    def get_node_summary(self):
        """
        Return a live breakdown of registered nodes by status, for the
        dashboard's Node Summary widget. Always derived from the
        current registry snapshot — never stored.
        """
        nodes = self.get_nodes()

        summary = {"total": len(nodes), "idle": 0, "busy": 0, "offline": 0, "draining": 0,
                   "customer_ready": 0}

        for node in nodes:
            status = node.get("status", "unknown")
            if status in summary:
                summary[status] += 1
            if node.get("draining"):
                summary["draining"] += 1
            # Workers that could run a customer's job (as opposed to merely being online).
            if node.get("can_run_customer_jobs"):
                summary["customer_ready"] += 1

        return summary
    
    _WORKER_STATES = ("working", "idle", "offline", "quarantined", "other")
    _WORKER_ATTENTION_LIMIT = 20

    def get_worker_overview(self, limit=25):
        """
        What the staff dashboard needs to see about the workers at a glance, in one pass over the registry.

        Every worker is counted once as exactly one KIND and exactly one STATE, so the numbers add up:

          kind   gcon_fleet       hosted by GCON (leased to a customer, free, or held out of the pool)
                 customer_hosted  a customer's own machine, enrolled to their organization
                 shared_pool      an operator-placed worker that serves any organization's jobs
                 unassigned       enrolled with the shared token and in no pool: takes no customer jobs
          state  quarantined > offline > working > idle > other, first match wins. Quarantined comes first
                 because it is the platform's own sign that a worker may be compromised (its signed results failed
                 verification, or its sandbox evidence did not match); it is never folded into "idle".

        `attention` lists quarantined workers and hosted workers held out of the pool (a clean-up that did not
        finish) with the reason, capped, with `attention_total` the real count. `by_customer` has one row per
        organization that has any worker, own and GCON-leased kept apart, the ones needing attention first,
        capped at `limit` with `customers_with_workers` the real count.
        """
        def blank():
            return {"total": 0, "working": 0, "idle": 0, "offline": 0, "quarantined": 0, "other": 0}

        kinds = {name: blank() for name in ("gcon_fleet", "customer_hosted", "shared_pool", "unassigned")}
        kinds["gcon_fleet"].update({"leased": 0, "available": 0, "held": 0})
        states = {name: 0 for name in self._WORKER_STATES}
        customers = {}
        attention = []
        held_reasons = {}
        if self.control_plane is not None:
            held_reasons = {r["node_id"]: r["held_reason"] for r in self.control_plane.fleet_nodes.list_all()
                            if r.get("held_reason")}

        for node_id, info in self.registry.snapshot().items():
            if info.get("quarantined"):
                state = "quarantined"
            elif info.get("status") == "offline":
                state = "offline"
            elif info.get("status") == "busy" or info.get("running_jobs", 0) > 0:
                state = "working"
            elif info.get("status") == "idle":
                state = "idle"
            else:
                state = "other"

            if info.get("fleet"):
                kind = "gcon_fleet"
                customer = info.get("lease_org_id") if info.get("lease_state") else None
                share = "leased"
                held = node_id in held_reasons
                if held:
                    kinds[kind]["held"] += 1
                    attention.append({"node_id": node_id, "kind": kind, "state": "held", "org_id": customer,
                                      "reason": f"held out of the pool: {held_reasons[node_id]}"})
                elif customer:
                    kinds[kind]["leased"] += 1
                else:
                    kinds[kind]["available"] += 1
            elif info.get("org_id") is not None:
                kind, customer, share = "customer_hosted", info["org_id"], "own"
            elif info.get("shared_pool"):
                kind, customer, share = "shared_pool", None, None
            else:
                kind, customer, share = "unassigned", None, None

            if state == "quarantined":
                attention.append({"node_id": node_id, "kind": kind, "state": "quarantined", "org_id": customer,
                                  "reason": info.get("quarantine_reason") or "quarantined"})

            states[state] += 1
            kinds[kind]["total"] += 1
            kinds[kind][state] += 1
            if customer is not None:
                row = customers.setdefault(customer, {"org_id": customer, "own": 0, "leased": 0, **blank()})
                row[share] += 1
                row["total"] += 1
                row[state] += 1

        rows = sorted(customers.values(), key=lambda r: (-r["quarantined"], -r["offline"], -r["total"], r["org_id"]))
        # Quarantined ones first, then held; stable within each so the list does not reshuffle between ticks.
        attention.sort(key=lambda a: (a["state"] != "quarantined", a["node_id"]))
        return {
            "total": sum(states.values()),
            "states": states,
            "kinds": kinds,
            "by_customer": rows[:max(0, limit)],
            "customers_with_workers": len(rows),
            "attention": attention[:self._WORKER_ATTENTION_LIMIT],
            "attention_total": len(attention),
        }

    def get_artifacts(self, org_id=None, scoped=False):
        """
        Return a dashboard-friendly summary of artifacts: all of them for the
        staff dashboard, or with scoped=True only those owned by `org_id`.
        """

        artifacts = []

        for artifact in self.artifact_registry.list_artifacts(org_id=org_id, scoped=scoped):
            artifacts.append({
                "artifact_id": artifact.artifact_id,
                "filename": artifact.filename,
                "sha256": artifact.sha256,
                "size": artifact.size,
                "uploaded_at": artifact.uploaded_at,
        })

        return artifacts
    def get_cluster_status(self):
        """
        Return an overall summary of the cluster.
        """
        jobs = self.get_jobs()
        nodes = self.get_nodes()
        receipts = self.get_receipts()
        artifacts = self.get_artifacts()

        return {
            "total_nodes": len(nodes),
            "online_nodes": sum(
                1 for node in nodes
                if node["status"] in ("idle", "running", "online")
        ),
            "total_jobs": len(jobs),
            "running_jobs": sum(
                1 for job in jobs
                if job["status"] == "running"
        ),
            "completed_jobs": sum(
                1 for job in jobs
                if job["status"] == "completed"
        ),
            "total_receipts": len(receipts),
            "total_artifacts": len(artifacts),
    }
        
        
    def get_cluster_health(self):
        """
        Return overall cluster health, computed from real subsystem
        state (coordinator queue, node registry, receipts, storage
        disk, API latency) rather than a bare percentage. See
        HealthService for how each branch is derived.
        """
        health = self.health_service.compute()
        cluster = self.get_cluster_state()

        checks = health["checks"]

        return {
            # Overall cluster health
            "state": health["state"],
            "score": health["score"],
            "reason": health["reason"],
            "reasons": health["reasons"],
            "computed_at": health["computed_at"],

            # Per-branch detail, for the Health Inspector drill-down
            "checks": checks,

            # Kept for callers of the old shape (navbar badge, etc.)
            "services": {
                "coordinator": "online" if checks["coordinator"]["healthy"] else "degraded",
                "cluster": health["state"],
                "event_system": "running",
                "storage": "connected" if checks["storage"]["healthy"] else "degraded",
            },

            # The single most significant unhealthy branch right now,
            # for the Trust & Health panel's "Last detected issue" line.
            "last_issue": self.health_service.last_detected_issue(health),

            # Useful summary metrics
            "metrics": {
                "total_nodes": cluster["total_nodes"],
                "running_jobs": cluster["running_jobs"],
                "completed_jobs": cluster["completed_jobs"],
                "failed_jobs": cluster["failed_jobs"],
            },
        }

    def get_health_details(self):
        """
        Return the full health source-tree for the Health Inspector
        drill-down view (one entry per branch, each with its own
        metrics and explanation).
        """
        return self.health_service.compute()