"""
GCON Presentation Layer

Acts as the boundary between the GCON Core Engine and any user
interface (web, terminal, CLI, or future clients).

The Presentation Layer never owns cluster state or business logic.
It simply provides a unified interface to the coordinator.
"""

from datetime import datetime, UTC


class PresentationLayer:
    """
    Unified presentation interface for GCON.

    This class provides a single entry point for all presentation
    clients. It delegates all operations to the GCON Core Engine
    while remaining independent of any specific UI technology.
    """

    def __init__(self, coordinator):
        """
        Initialize the Presentation Layer.

        Args:
            coordinator: The active GCONCoordinator instance.
        """
        self.coordinator = coordinator
        # Reuse the coordinator's own AutoScaler (see
        # GCONCoordinator.__init__) rather than constructing a second,
        # separate AutoScaler(coordinator) here. Two independent
        # instances would each keep their own `scaled_nodes` list --
        # a node the coordinator's automatic autoscale_loop created
        # would be invisible to this layer's manual scale_down (and
        # vice versa), since AutoScaler.scale_down only ever removes
        # nodes it personally remembers creating.
        self.autoscaler = coordinator.autoscaler
        self.started_at = datetime.now(UTC)
        self._events_cleared_at = None
  
    def get_nodes(self, org_id=None):
        """
        Return information about all registered nodes.

        `org_id` optionally filters down to nodes belonging to a
        single company -- passed straight through to
        GCONCoordinator.get_nodes(), which does the actual filtering.
        Used by the dashboard's Companies panel and by an org-scoped
        API key's view of its own fleet (see api/api_v1.py).
        """

        return self.coordinator.get_nodes(org_id=org_id)

    def get_node_enrollment_history(self, node_id):
        """
        Durable "who/where brought this worker online" trail for one
        node -- every Enroll RPC attempt (accepted or rejected) ever
        made under this node_id, most recent first: which enroll
        token was presented (enroll_token_id, None for the legacy
        shared-token dev path), which real source IP made the
        request, and whether it was accepted.

        Previously this information only ever reached a single
        log.info() line in grpc_transport.py's Enroll() handler --
        gone once that line rotates out of the log, and never
        queryable at all from the dashboard/API. See
        migrations/registry.py version 7 and
        persistence/repositories/node_enrollment_audit.py.

        Returns [] (not an error) for a node_id with no enrollment
        history -- e.g. a node whose control_plane predates this
        feature, or a purely LocalTransport/dev node that was never
        enrolled via the Enroll RPC at all.
        """
        if self.coordinator.control_plane is None:
            return []
        return self.coordinator.control_plane.node_enrollment_audit.list_for_node(node_id)

    def get_idempotent_job_id(self, org_id, idempotency_key):
        """
        Returns the job_id already recorded for (org_id,
        idempotency_key), or None if this key hasn't been used before
        -- see the job_submission_idempotency_keys migration and
        IdempotencyKeyRepository for the full reasoning. Durable
        idempotency needs somewhere durable to check against: a
        coordinator with no control_plane (LocalTransport-only, e.g.
        most tests) has no way to offer this at all, so it's treated
        as "key not seen yet" rather than an error -- the caller falls
        through to an ordinary (non-idempotent) submission in that
        configuration, same as it always has.
        """
        if self.coordinator.control_plane is None:
            return None
        return self.coordinator.control_plane.idempotency_keys.get_job_id(org_id, idempotency_key)

    def get_idempotency_record(self, org_id, idempotency_key):
        """{job_id, request_hash, created_at} for (org_id, key), or None."""
        if self.coordinator.control_plane is None:
            return None
        return self.coordinator.control_plane.idempotency_keys.get(org_id, idempotency_key)

    def record_idempotency_key(self, org_id, idempotency_key, job_id, request_hash=None):
        if self.coordinator.control_plane is None:
            return
        self.coordinator.control_plane.idempotency_keys.record(
            org_id, idempotency_key, job_id, datetime.now(UTC).isoformat(),
            request_hash=request_hash,
        )

    def get_workflow_idempotency_record(self, org_id, idempotency_key):
        """{workflow_id, request_hash, created_at} for (org_id, key), or None."""
        if self.coordinator.control_plane is None:
            return None
        return self.coordinator.control_plane.workflow_idempotency_keys.get(org_id, idempotency_key)

    def record_workflow_idempotency_key(self, org_id, idempotency_key, workflow_id, request_hash=None):
        if self.coordinator.control_plane is None:
            return
        self.coordinator.control_plane.workflow_idempotency_keys.record(
            org_id, idempotency_key, workflow_id, datetime.now(UTC).isoformat(),
            request_hash=request_hash,
        )

    def get_job_attempts(self, job_id):
        """
        Durable dispatch-attempt history for one job -- see
        coordinator.get_job_attempts's docstring.
        """
        return self.coordinator.get_job_attempts(job_id)

    def get_jobs(self, status=None, limit=None, org_id=None):
        """
        Return information about all jobs, newest first.

        `status` filters to a single job status; `limit` caps how
        many are returned. `org_id` scopes to a single company's
        jobs -- see coordinator.get_jobs() for why each exists.
        """
        return self.coordinator.get_jobs(status=status, limit=limit, org_id=org_id)

    def get_jobs_page(self, status=None, search=None, org_id=None, limit=50, offset=0):
        """Real server-side pagination for the Executions tab -- see
        coordinator.get_jobs_page's docstring. Returns
        (items, total_count)."""
        return self.coordinator.get_jobs_page(
            status=status, search=search, org_id=org_id, limit=limit, offset=offset,
        )

    def get_job_status_counts(self):
        return self.coordinator.get_job_status_counts()
    
    def get_storage(self):
        """
        Return storage information.
        """
        return {
            "artifacts": getattr(
                self.coordinator.artifact_registry,
                "artifacts",
            {}
        )
    }
        
    def get_workflows(self, org_id=None):
        """
        Return workflow information (optionally only one org's).
        """
        return self.coordinator.get_workflows(org_id=org_id)
    
    def get_metrics(self):
        """
        Return cluster metrics.
        """
        return self.coordinator.get_metrics()
  
    def get_events(self, limit=20):
        """
        Return the most recent cluster events, formatted for display.
        """
        events = self.coordinator.get_events(limit=limit)
        # "Clear" hides what was there when staff pressed it; the events themselves are kept, because
        # other parts of the coordinator (for example the scheduler's paused/resumed history) read them.
        if self._events_cleared_at is not None:
            events = [e for e in events if e.timestamp > self._events_cleared_at]

        formatted = []
        for event in events[-limit:]:
            formatted.append({
                "timestamp": event.timestamp.strftime("%H:%M:%S"),
                "message": self._format_event_message(event),
                "event_type": event.event_type,
            })

        # Most recent first
        formatted.reverse()
        return formatted

    @staticmethod
    def _format_event_message(event):
        """
        Build a short human-readable description of an event.
        """
        payload = event.payload or {}
        node_id = payload.get("node_id")
        job_id = payload.get("job_id")

        messages = {
            "NODE_REGISTERED": f"Node {node_id} registered",
            "NODE_DEREGISTERED": f"Node {node_id} deregistered",
            "NODE_ONLINE": f"Node {node_id} came online",
            "NODE_OFFLINE": f"Node {node_id} went offline",
            "NODE_IDLE": f"Node {node_id} is idle",
            "NODE_BUSY": f"Node {node_id} is busy",
            "JOB_SUBMITTED": f"Job {job_id} submitted",
            "JOB_ASSIGNED": f"Job {job_id} assigned to {node_id}",
            "JOB_STARTED": f"Job {job_id} started on {node_id}",
            "JOB_COMPLETED": f"Job {job_id} completed",
            "JOB_FAILED": f"Job {job_id} failed",
            "JOB_CANCELLED": f"Job {job_id} cancelled",
            
            "ARTIFACT_REGISTERED": f"Artifact registered for job {job_id}",
            "RECEIPT_GENERATED": f"Receipt generated for job {job_id}",
            "CLUSTER_STARTED": "Cluster started",
            "CLUSTER_STOPPED": "Cluster stopped",
            
            "SCHEDULER_PAUSED": "Scheduler paused",
            "SCHEDULER_RESUMED": "Scheduler resumed",
            "NODE_DRAINING": f"Node {node_id} draining — no new jobs will be assigned",
            "NODE_RESTARTED": f"Node {node_id} restarted",
            "QUEUE_CLEARED": f"Queue cleared ({len(payload.get('cleared_job_ids', []))} job(s))",
            "FAILED_JOBS_RETRIED": f"Retried {len(payload.get('job_ids', []))} failed job(s)",
            "FAILED_JOBS_CLEARED": f"Cleared {len(payload.get('job_ids', []))} failed job(s)",
            "WORKER_LEASE_STARTED": f"Hosted worker {node_id} leased to organization {payload.get('org_id')}",
            "WORKER_LEASE_ENDING": f"Lease on hosted worker {node_id} ending ({payload.get('end_reason')})",
            "WORKER_LEASE_ENDED": f"Lease on hosted worker {node_id} ended ({payload.get('sanitize_result') or 'over'})",
            "WORKER_HELD": f"Hosted worker {node_id} held out of the pool: {payload.get('reason')}",
            "WORKER_RETURNED_TO_POOL": f"Hosted worker {node_id} cleaned and returned to the pool",
            "EMERGENCY_STOP": f"Emergency stop — cancelled {len(payload.get('cancelled_job_ids', []))} running job(s)",
        }

        return messages.get(event.event_type, f"{event.event_type} ({event.source})")

    def submit_workflow(self, workflow):
        """
        Submit a multi-job workflow (DAG) for execution.
        Delegates to the coordinator's workflow engine.
        """
        return self.coordinator.submit_workflow(workflow)

    def submit_job(
        self, job_id, command, artifacts=None, created_by=None, workflow_id=None,
        org_id=None, kind="command", requires=None, stages=None, dataset_artifacts=None,
        callback_url=None, verify=None, client_reference=None, sandbox_required=False,
        code_bundle=None,
        source=None,
    ):
        """
        Submit a new job to the cluster.

        `created_by` carries real ownership metadata (the submitting
        user's user_id) through to the coordinator so job/usage
        analytics are computed from live execution data rather than
        remaining permanently zero. Callers with no authenticated
        identity (internal/system submissions) leave it as None.

        `org_id` similarly carries which company this job should be
        attributed to (see api_v1.py's submit_job route, which derives
        it from the submitting user's organization_id) for the
        dashboard's Companies panel.

        `kind`/`requires`/`stages`/`dataset_artifacts`/`verify` -- see
        GCONCoordinator.submit_job.
        """
        return self.coordinator.submit_job(
            job_id,
            command,
            artifacts,
            created_by=created_by,
            workflow_id=workflow_id,
            org_id=org_id,
            kind=kind,
            requires=requires,
            stages=stages,
            dataset_artifacts=dataset_artifacts,
            callback_url=callback_url,
            verify=verify,
            client_reference=client_reference,
            sandbox_required=sandbox_required,
            code_bundle=code_bundle,
            source=source,
        )

    def register_node(self, node):
        """
        Register a new node with the cluster.
        """
        return self.coordinator.register_agent(node)


    def clear_events(self):
        """Hide the events shown so far from the live feed. Returns how many were hidden."""
        shown = len(self.get_events(limit=10000))
        self._events_cleared_at = datetime.now(UTC)
        return shown

    def deregister_node(self, node_id):
        """
        Remove a node from the cluster.
        """
        return self.coordinator.deregister_agent(node_id)
    
    def get_cluster_state(self):
        return self.coordinator.get_cluster_state()
    
    def get_org_cluster_state(self, org_id):
        """One organization's slice of get_cluster_state(): the same keys, but only
        its own workers and its own jobs. The platform-wide version counts every
        customer's (and GCON's) infrastructure and work, which a customer must not
        learn from a count."""
        nodes = self.coordinator.get_nodes(org_id=org_id)
        jobs = self.coordinator.get_jobs(org_id=org_id)
        by_status = {}
        for job in jobs:
            by_status[job.get("status")] = by_status.get(job.get("status"), 0) + 1
        return {
            "total_nodes": len(nodes),
            "idle_nodes": sum(1 for n in nodes if n.get("status") == "idle"),
            "registered_node_count": len(nodes),
            "registered_nodes": [n["node_id"] for n in nodes],
            "running_jobs": by_status.get("running", 0),
            "completed_jobs": by_status.get("completed", 0),
            "failed_jobs": by_status.get("failed", 0),
        }

    def get_org_metrics(self, org_id):
        """One organization's slice of get_system_metrics(): usage of its own workers
        and counts of its own jobs only. The platform-only fields (uptime, event
        count, disk, artifact count, coordinator/scheduler status, node summary)
        are not part of it."""
        nodes = self.coordinator.get_nodes(org_id=org_id)
        jobs = self.coordinator.get_jobs(org_id=org_id)
        cpu = [n["cpu"] for n in nodes if isinstance(n.get("cpu"), (int, float))]
        mem = [n["memory"] for n in nodes if isinstance(n.get("memory"), (int, float))]
        return {
            "avg_cpu": round(sum(cpu) / len(cpu), 1) if cpu else 0,
            "avg_memory": round(sum(mem) / len(mem), 1) if mem else 0,
            "queued_jobs": sum(1 for j in jobs if j["status"] == "pending"),
            "running_jobs": sum(1 for j in jobs if j["status"] == "running"),
            "completed_jobs": sum(1 for j in jobs if j["status"] == "completed"),
            "failed_jobs": sum(1 for j in jobs if j["status"] == "failed"),
        }

    def get_cluster_health(self):
        """
        Return overall cluster health.
        """
        return self.coordinator.get_cluster_health()
    
    def get_org_health(self, org_id):
        """One organization's slice of get_cluster_health(): the overall state, and counts of its own workers
        and jobs only. The platform-wide version carries every customer's job counts and GCON's own internal
        detail (queue, storage, node registry, the reasons behind the score), none of which a customer should
        learn from a health check."""
        health = self.coordinator.get_cluster_health()
        own = self.get_org_cluster_state(org_id)
        return {
            "state": health["state"],
            "computed_at": health["computed_at"],
            "metrics": {key: own[key] for key in ("total_nodes", "running_jobs", "completed_jobs", "failed_jobs")},
        }

    def get_health_details(self):
        """
        Return detailed health information.
        """
        return self.coordinator.get_health_details()
    
    def get_dashboard_metrics(self):
        """
        Return summary metrics for the dashboard.
        """
        jobs = self.coordinator.get_jobs()
        nodes = self.coordinator.get_nodes()

        running_jobs = 0
        completed_jobs = 0
        failed_jobs = 0
        pending_jobs = 0
        cancelled_jobs = 0
        oldest_pending = None
        # Same pass, split by origin: a job linked to a workflow belongs
        # to the Orchestrate pillar, any other job to Execute. Counted
        # here rather than re-scanning the job list per pillar.
        origin_keys = ("pending", "running", "completed", "failed", "cancelled")
        by_origin = {
            "workflow": {k: 0 for k in origin_keys},
            "direct": {k: 0 for k in origin_keys},
        }
        # Verify pillar: independent replicated execution only (a job
        # submitted with `verify`). A receipt's signature being intact
        # is NOT verification -- that is Evidence. `not_requested` is
        # completed jobs that never asked for replication, so nothing
        # is ever shown as verified just because it finished.
        verification = {
            "verified": 0, "disputed": 0, "unavailable": 0,
            "awaiting": 0, "not_requested": 0,
        }

        for job in jobs:

            status = job.get("status", "").lower()
            if status in origin_keys:
                origin = "workflow" if job.get("workflow_id") else "direct"
                by_origin[origin][status] += 1

            if job.get("verify"):
                outcome = (job.get("verification") or {}).get("outcome")
                if outcome == "agreed":
                    verification["verified"] += 1
                elif outcome == "disputed":
                    verification["disputed"] += 1
                elif outcome == "unavailable" or status == "completed":
                    # Completed with no usable verdict: say so rather
                    # than leaving it out of every bucket.
                    verification["unavailable"] += 1
                elif status in ("pending", "running"):
                    verification["awaiting"] += 1
            elif status == "completed":
                verification["not_requested"] += 1

            if status == "running":
                running_jobs += 1

            elif status == "completed":
                completed_jobs += 1

            elif status == "failed":
                failed_jobs += 1

            elif status == "pending":
                pending_jobs += 1
                # Same pass as the counters: oldest queued job's
                # submit time, for the Workload page's wait-age.
                try:
                    created = datetime.fromisoformat(job.get("created_at") or "")
                    if created.tzinfo is None:
                        created = created.replace(tzinfo=UTC)
                    if oldest_pending is None or created < oldest_pending:
                        oldest_pending = created
                except (TypeError, ValueError):
                    pass

            elif status == "cancelled":
                cancelled_jobs += 1

        return {
            "total_nodes": len(nodes),
            "total_jobs": len(jobs),
            "running_jobs": running_jobs,
            "completed_jobs": completed_jobs,
            "failed_jobs": failed_jobs,
            # Counted in the same pass the three above already use, so
            # the Orchestrate pillar can show a real queued figure
            # rather than deriving one by subtraction (which would
            # silently fold cancelled jobs into "queued").
            "pending_jobs": pending_jobs,
            "cancelled_jobs": cancelled_jobs,
            "workflow_jobs": by_origin["workflow"],
            "direct_jobs": by_origin["direct"],
            "verification": verification,
            # Seconds the longest-waiting queued job has been waiting
            # (None when nothing is queued or no timestamp parses).
            # Computed server-side so browser clock skew can't distort it.
            "oldest_pending_age_seconds": (
                max(0.0, (datetime.now(UTC) - oldest_pending).total_seconds())
                if oldest_pending is not None else None
            ),
        }

    def get_dashboard(self):
        """
        Return all data required by the Home Dashboard, including the
        live-derived widgets (health, alerts, summaries) it needs to
        answer "is this trustworthy and does it need my attention?"
        within a glance.

        Health is computed once here and threaded into the widgets
        that depend on it, rather than recomputing the same live
        health-service pass multiple times per request.
        """
        health = self.get_cluster_health()
        trust = self.get_trust_score()
        receipts_summary = self.get_receipts_summary()

        return {
            "metrics": self.get_dashboard_metrics(),
            "nodes": self.get_nodes(),
            # Capped, not the full history: nothing in the Home
            # Dashboard actually reads this field today (metrics.*
            # above already carries the running/completed/failed
            # counts it needs) -- but rather than drop the key
            # entirely and risk breaking an undiscovered consumer,
            # bounding it means this payload -- rebuilt on every /ws
            # tick -- stops scaling with total job history.
            "jobs": self.get_jobs(limit=50),
            "events": self.get_events(),
            "storage": self.get_storage(),
            "workflows": self.get_workflows(),
            "receipts_count": receipts_summary["total"],
            "health": health,
            "trust": trust,
            "hero": self.get_hero_status(health, trust),
            "global_status": self.get_global_status(health),
            "node_summary": self.get_node_summary(),
            "receipts_summary": receipts_summary,
            "policy_summary": self.get_policy_summary(),
            "storage_summary": self.get_storage_summary(health),
            "critical_alerts": self.get_critical_alerts(health),
            "execution_timeline": self.get_execution_timeline(),
    }

    # ------------------------------------------------------------------
    # Home Dashboard widgets
    # ------------------------------------------------------------------

    def get_node_summary(self):
        """
        Return a live breakdown of registered nodes by status, for the
        Node Summary widget.
        """
        return self.coordinator.get_node_summary()

    def get_receipts_summary(self):
        """
        Return live verification counts across all receipts, for the
        Receipt Summary widget.

        Uses Coordinator.get_receipt_verification_counts() -- a
        grouped COUNT query (or, without a control_plane, the
        already-bounded in-memory running counters) -- instead of
        building the full receipt list via get_receipts() just to
        sum() a boolean over it. That was the same O(total receipts)
        cost this whole pagination pass exists to remove, hiding
        inside a summary widget that's part of the periodic websocket
        payload -- i.e. it ran on every dashboard refresh tick,
        regardless of how much receipt history had accumulated.
        """
        return self.coordinator.get_receipt_verification_counts()

    def get_policy_summary(self):
        """
        Return live assurance counts (policy-compliant vs policy
        exceptions) for the control plane's Assure pillar.

        Delegates to Coordinator.get_policy_evaluation_counts(), which
        keeps these as running totals rather than scanning every
        receipt's policy_report per call -- this is part of the
        websocket payload, so it runs on every dashboard tick.

        Note the `evaluated` field: with a database these are the
        stored results (policy_evaluations, migration 23) and survive a
        restart, but they cover only receipts evaluated since that
        table existed; without a database they are this process's own
        totals. The pillar uses `evaluated` to distinguish "nothing
        evaluated yet" from "everything passed".
        """
        return self.coordinator.get_policy_evaluation_counts()

    def get_storage_summary(self, health=None):
        """
        Return artifact counts/size alongside live disk capacity, for
        the Storage Summary widget. Disk figures are reused from the
        health service's storage branch rather than recomputed here.
        """
        health = health or self.get_cluster_health()
        artifacts = self.get_artifacts()
        total_bytes = sum(a.get("size") or 0 for a in artifacts)
        disk = health.get("checks", {}).get("storage", {}).get("metrics", {})

        return {
            "artifact_count": len(artifacts),
            "artifacts_total_bytes": total_bytes,
            "disk_free_bytes": disk.get("free_bytes", 0),
            "disk_total_bytes": disk.get("total_bytes", 0),
            "disk_remaining_pct": disk.get("remaining_capacity_pct", 0),
        }

    def get_critical_alerts(self, health=None):
        """
        Return operator-actionable alerts. This is a re-shaping of
        data already computed by the health service and job state —
        not a separate alerting engine — so it can never disagree
        with what Cluster Health and Executions already show.
        """
        health = health or self.get_cluster_health()
        alerts = []

        for reason in health.get("reasons", []):
            if not reason["healthy"]:
                alerts.append({
                    "id": f"health:{reason['check']}",
                    "severity": "critical" if health["state"] == "critical" else "warning",
                    "source": reason["label"],
                    "message": reason["detail"],
                })

        failed_jobs = [j for j in self.get_jobs() if j.get("status") == "failed"]
        if failed_jobs:
            alerts.append({
                "id": "jobs:failed",
                "severity": "warning",
                "source": "Executions",
                "message": f"{len(failed_jobs)} job(s) failed and may need attention.",
            })

        return alerts

    def get_execution_timeline(self, limit=8):
        """
        Return the most recently created jobs, newest first, for the
        Home Dashboard's Execution Timeline widget.
        """
        jobs = self.get_jobs()
        jobs_sorted = sorted(jobs, key=lambda j: j.get("created_at") or "", reverse=True)
        return jobs_sorted[:limit]

    def get_global_status(self, health=None):
        """
        Return the top-line system statuses shown in the Global Status
        Bar — each sourced from the same live health checks used
        elsewhere, never re-derived or hardcoded. Heartbeat age is the
        longest time since any active node last reported in.
        """
        health = health or self.get_cluster_health()
        checks = health.get("checks", {})
        coordinator_check = checks.get("coordinator", {})

        now = datetime.now(UTC)
        heartbeat_age_seconds = None
        for node in self.get_nodes():
            last_seen = node.get("last_seen")
            if not last_seen or last_seen == "N/A":
                continue
            try:
                seen_at = datetime.fromisoformat(last_seen)
            except ValueError:
                continue
            age = (now - seen_at).total_seconds()
            if heartbeat_age_seconds is None or age > heartbeat_age_seconds:
                heartbeat_age_seconds = age

        # running / paused / standby / stalled / dead -- the same state the
        # Scheduler page shows. "Thread is alive" alone (what this used to
        # report) stays true while the scheduler is paused or hung.
        scheduler_state = self.coordinator.observability.scheduler()["state"]

        return {
            "coordinator_id": self.coordinator.coordinator_id,
            "cluster_state": health.get("state"),
            "coordinator_online": coordinator_check.get("healthy", False),
            "scheduler_state": scheduler_state,
            "scheduler_running": scheduler_state == "running",
            "storage_online": checks.get("storage", {}).get("healthy", False),
            "receipt_engine_online": checks.get("receipt_service", {}).get("healthy", False),
            "heartbeat_age_seconds": (
                round(heartbeat_age_seconds) if heartbeat_age_seconds is not None else None
            ),
        }

    def get_trust_score(self):
        """
        Return the live execution-trust score (receipt verification
        integrity + node reliability + operational health). See
        HealthService.compute_trust — always freshly computed.
        """
        return self.coordinator.get_trust_score()

    def get_trust_history(self, limit=100):
        """
        Return the recorded trust-score time series for the Trust
        Center's history chart, newest last.
        """
        return self.coordinator.get_trust_history(limit=limit)

    def get_hero_status(self, health=None, trust=None):
        """
        Return the live figures shown in the dashboard's hero header:
        connected nodes, running executions, verified receipts, trust
        score, and coordinator status. Accepts already-computed
        health/trust so get_dashboard() doesn't pay for the same
        computation twice.
        """
        health = health or self.get_cluster_health()
        trust = trust or self.get_trust_score()
        global_status = self.get_global_status(health)
        nodes = self.get_nodes()
        job_counts = self.get_job_status_counts()
        receipts_summary = self.get_receipts_summary()

        return {
            "product_name": "GCON",
            "tagline": "Execution Verification Platform",
            "connected_nodes": sum(1 for n in nodes if n.get("status") != "offline"),
            "total_nodes": len(nodes),
            "running_executions": job_counts["running"],
            "verified_receipts": receipts_summary["verified"],
            "total_receipts": receipts_summary["total"],
            "trust_score": trust["trust_score"],
            "coordinator_id": global_status["coordinator_id"],
            "coordinator_online": global_status["coordinator_online"],
            "cluster_state": global_status["cluster_state"],
        }

    def get_trust_center(self):
        """
        Return everything the Trust Center page needs: the live trust
        score and its history, receipt verification statistics and
        the receipts currently failing verification, per-node trust
        status, and the underlying health breakdown — all sourced
        from the same live coordinator state used elsewhere, so this
        view can never disagree with the Home Dashboard.

        `verification_failures` is capped at the 20 most recent
        failing receipts (via get_receipts_page, a real DB query, not
        the full unverified set filtered out of get_receipts()) --
        this is a status widget, not the Receipts tab; a cluster with
        thousands of unverified receipts doesn't need all of them
        shipped here to make the point that something's wrong.
        """
        health = self.get_cluster_health()
        trust = self.get_trust_score()
        receipts_summary = self.get_receipts_summary()
        failures, _ = self.get_receipts_page(verified=False, limit=20)
        nodes = self.get_nodes()

        node_trust = [
            {
                "node_id": n["node_id"],
                "status": n["status"],
                "trusted": n["status"] != "offline",
                "last_seen": n["last_seen"],
            }
            for n in nodes
        ]

        history = self.get_trust_history(limit=500)
        replica = self.get_dashboard_metrics()["verification"]
        return {
            "trust": trust,
            "history": history,
            "receipts_summary": receipts_summary,
            "verification_failures": failures,
            "node_trust": node_trust,
            "health": health,
            "verification_timeline": self.get_events(limit=30),
            # What the page needs to EXPLAIN the score (additive; the keys above are unchanged).
            "components": self._trust_components(trust, health, nodes),
            "replica_verification": replica,
            "affecting": self._trust_affecting(health, receipts_summary, replica),
            "history_window": {
                "samples": len(history),
                "from": history[0]["timestamp"] if history else None,
                "to": history[-1]["timestamp"] if history else None,
                "persisted": False,     # kept in memory by the coordinator; empty after a restart
            },
        }

    def _trust_components(self, trust, health, nodes):
        """The three parts of the trust score with their weights and what each is made of. A part that has nothing
        to measure (no receipts, no workers) reports rate None, never a 100% that means nothing."""
        service = self.coordinator.health_service
        weights = {k: int(round(v * 100)) for k, v in service.TRUST_WEIGHTS.items()}
        reasons = {r["check"]: r for r in health["reasons"]}
        online = sum(1 for n in nodes if n["status"] != "offline")
        total_receipts = trust["total_receipts"]
        return {
            "measured": bool(total_receipts or nodes),
            "integrity": {
                "weight": weights["integrity"], "verified": trust["verified_receipts"], "total": total_receipts,
                "rate": trust["verification_rate"] if total_receipts else None,
            },
            "workers": {
                "weight": weights["workers"], "online": online, "total": len(nodes),
                "rate": trust["node_trust_rate"] if nodes else None,
            },
            "platform": {
                "weight": weights["platform"], "rate": trust["operational_score"],
                "checks": [reasons[k] for k in service.TRUST_PLATFORM_CHECKS if k in reasons],
            },
        }

    @staticmethod
    def _trust_affecting(health, receipts_summary, replica):
        """What is pulling trust (or health) down right now, from the same data as everything else on the page."""
        items = []
        severity = "bad" if health["state"] == "critical" else "warn"
        for r in health["reasons"]:
            if not r["healthy"]:
                items.append({"severity": severity, "key": r["check"], "text": f"{r['label']}: {r['detail']}"})
        if replica["disputed"]:
            items.append({"severity": "bad", "key": "disputed",
                          "text": f"{replica['disputed']} job(s) where the replicas disagreed"})
        if receipts_summary["unverified"]:
            items.append({"severity": "warn", "key": "signatures",
                          "text": f"{receipts_summary['unverified']} receipt signature(s) not confirmed yet "
                                  "(some may just not have been checked yet)"})
        return items

    # ------------------------------------------------------------------
    # Cluster Visualization
    # ------------------------------------------------------------------

    def get_topology(self):
        """
        Return a coordinator/node graph describing the current cluster
        shape, for the live topology view. Includes enough detail per
        node (cpu/memory/heartbeat/draining) to power click-to-inspect
        without a second round-trip.
        """
        nodes = self.coordinator.get_nodes()
        global_status = self.get_global_status()

        return {
            "coordinator": {
                "id": self.coordinator.coordinator_id,
                "online": global_status["coordinator_online"],
                "scheduler_running": global_status["scheduler_running"],
                "started_at": self.coordinator.started_at.isoformat(),
                "total_nodes": len(nodes),
                "running_jobs": self.get_job_status_counts()["running"],
            },
            "nodes": [
                {
                    "node_id": node["node_id"],
                    "status": node["status"],
                    "cpu": node["cpu"],
                    "memory": node["memory"],
                    "running_jobs": node["running_jobs"],
                    "last_seen": node["last_seen"],
                    "draining": node["draining"],
                    "quarantined": node["quarantined"],
                    "quarantine_reason": node["quarantine_reason"],
                }
                for node in nodes
            ],
        }

    # ------------------------------------------------------------------
    # Explorer views
    # ------------------------------------------------------------------

    def get_receipts(self, org_id=None):
        """
        Return all generated job receipts, optionally filtered to
        one org (see coordinator.get_receipts's docstring for why a
        receipt needs an org_id passed in rather than having one of
        its own).
        """
        return self.coordinator.get_receipts(org_id=org_id)

    def get_telemetry_events(self, job_id=None, node_id=None, since=None, org_id=None, limit=200):
        """
        GET /telemetry/events's backing call -- see
        gcon.telemetry's module docstring for what a telemetry event
        actually is (a job-lifecycle trace entry, distinct from
        cluster_events/the dashboard notification bus). Requires a
        real control_plane (durable telemetry_events table); a
        LocalTransport-only coordinator with no control_plane has
        nothing durable to query here (its events only ever lived in
        self.telemetry's in-memory ring buffer for that process's
        lifetime) -- returns an empty list rather than raising, same
        "no control_plane = nothing durable" shape as other read paths.
        """
        if self.coordinator.control_plane is None:
            return []
        return self.coordinator.control_plane.telemetry_events.query(
            job_id=job_id, node_id=node_id, since=since, org_id=org_id, limit=limit,
        )

    def get_receipts_page(self, verified=None, search=None, org_id=None, limit=50, offset=0):
        """Real server-side pagination for the Receipts tab -- see
        coordinator.get_receipts_page's docstring. Returns
        (items, total_count)."""
        return self.coordinator.get_receipts_page(
            verified=verified, search=search, org_id=org_id, limit=limit, offset=offset,
        )

    def get_receipt_detail(self, receipt_id, org_id=None):
        """
        Return the full record for one receipt (proof, live
        verification, execution details, artifacts) for the Receipt
        Explorer's detail view. `org_id` (a customer's lookup) keeps a
        database fallback to that organization's own receipts.
        """
        return self.coordinator.get_receipt_detail(receipt_id, org_id=org_id)

    def get_job(self, job_id, org_id=None):
        """One job by id (memory, else the database), or None; see coordinator.get_job_for_org."""
        return self.coordinator.get_job_for_org(job_id, org_id)

    def get_execution_detail(self, job_id):
        """
        Return the full lifecycle record for one execution (status,
        timestamps, artifacts, and its receipt's live verification if
        one exists) for the Executions page's detail view.
        """
        return self.coordinator.get_execution_detail(job_id)

    def get_artifacts(self, org_id=None, scoped=False):
        """
        Return registered artifacts (all of them, or only `org_id`'s when scoped).
        """
        return self.coordinator.get_artifacts(org_id=org_id, scoped=scoped)

    # ------------------------------------------------------------------
    # Real-Time Monitoring
    # ------------------------------------------------------------------

    def get_system_metrics(self):
        """
        Return aggregate resource usage across all nodes, plus basic
        cluster throughput figures, for the monitoring view. Every
        field here is derived from a live source already used
        elsewhere on the dashboard (get_node_summary,
        get_storage_summary, get_global_status) -- nothing here is a
        separate, potentially-drifting computation.
        """
        nodes = self.coordinator.get_nodes()

        cpu_values = [n["cpu"] for n in nodes if isinstance(n["cpu"], (int, float))]
        mem_values = [n["memory"] for n in nodes if isinstance(n["memory"], (int, float))]

        jobs = self.coordinator.get_jobs()
        queued = sum(1 for j in jobs if j["status"] == "pending")
        completed = sum(1 for j in jobs if j["status"] == "completed")
        failed = sum(1 for j in jobs if j["status"] == "failed")
        running = sum(1 for j in jobs if j["status"] == "running")

        uptime_seconds = (datetime.now(UTC) - self.started_at).total_seconds()

        health = self.get_cluster_health()
        global_status = self.get_global_status(health)
        storage = self.get_storage_summary(health)

        return {
            "avg_cpu": round(sum(cpu_values) / len(cpu_values), 1) if cpu_values else 0,
            "avg_memory": round(sum(mem_values) / len(mem_values), 1) if mem_values else 0,
            "queued_jobs": queued,
            "running_jobs": running,
            "completed_jobs": completed,
            "failed_jobs": failed,
            "event_count": self.coordinator.event_bus.count(),
            "uptime_seconds": int(uptime_seconds),
            "node_summary": self.get_node_summary(),
            "scheduler_running": global_status.get("scheduler_running"),
            "coordinator_online": global_status.get("coordinator_online"),
            "heartbeat_age_seconds": global_status.get("heartbeat_age_seconds"),
            "disk_remaining_pct": storage.get("disk_remaining_pct"),
            "artifact_count": storage.get("artifact_count", 0),
        }

    # ------------------------------------------------------------------
    # Analytics & History
    # ------------------------------------------------------------------

    def get_analytics(self):
        """
        Return job outcome breakdown and a recent event timeline, for
        the analytics/history view.
        """
        jobs = self.coordinator.get_jobs()

        completed = sum(1 for j in jobs if j["status"] == "completed")
        failed = sum(1 for j in jobs if j["status"] == "failed")
        running = sum(1 for j in jobs if j["status"] == "running")
        pending = sum(1 for j in jobs if j["status"] == "pending")
        total = len(jobs) or 1

        return {
            "totals": {
                "completed": completed,
                "failed": failed,
                "running": running,
                "pending": pending,
            },
            "success_rate": round((completed / total) * 100, 1),
            "timeline": self.get_events(limit=50),
        }

    # ------------------------------------------------------------------
    # Administration
    # ------------------------------------------------------------------

    def get_admin_config(self):
        """
        Return cluster configuration and diagnostic information for
        the administration view.
        """
        return {
            "min_nodes": self.autoscaler.MIN_NODES,
            "total_nodes": self.coordinator.get_total_node_count(),
            "idle_nodes": self.coordinator.get_idle_node_count(),
            "pending_jobs": self.coordinator.get_pending_job_count(),
            "subscriber_count": self.coordinator.event_bus.subscriber_count(),
            "event_count": self.coordinator.event_bus.count(),
            "uptime_seconds": int((datetime.now(UTC) - self.started_at).total_seconds()),
        }

    def scale_up(self):
        """
        Manually add a worker node to the cluster.
        """
        self.autoscaler.scale_up()
        return self.get_admin_config()

    def scale_down(self):
        """
        Manually remove an idle worker node from the cluster.
        """
        self.autoscaler.scale_down()
        return self.get_admin_config()
    
    
    # ------------------------------------------------------------------
# Operations Panel — scheduler control
# ------------------------------------------------------------------

    def pause_scheduler(self):
        """
        Stop assigning new jobs to nodes. Already-running jobs finish
        normally.
        """
        self.coordinator.pause_scheduler()
        return {"scheduler_paused": True}

    def resume_scheduler(self):
        """
        Resume assigning queued jobs to idle nodes.
        """
        self.coordinator.resume_scheduler()
        return {"scheduler_paused": False}
    
    
    # ------------------------------------------------------------------
# Operations Panel — node lifecycle control
# ------------------------------------------------------------------

    def drain_node(self, node_id):
        """
        Stop assigning new jobs to a node without interrupting the
    job it may currently be running.
        """
        self.coordinator.drain_node(node_id)
        return {"node_id": node_id, "draining": True}

    def clear_quarantine(self, node_id):
        """
        Manually clear a node's auto-quarantine (see
        coordinator.clear_quarantine for why this is a manual, not
        automatic, action).
        """
        self.coordinator.clear_quarantine(node_id)
        return {"node_id": node_id, "quarantined": False}

    def restart_worker(self, node_id):
        """
        Cancel a node's in-flight job (if any) and reset it to idle,
        keeping it registered.
        """
        self.coordinator.restart_worker(node_id)
        return {"node_id": node_id, "restarted": True}

    def stop_worker(self, node_id):
        """
        Cancel a node's in-flight job (if any) and remove it from
    the cluster entirely.
        """
        self.coordinator.stop_worker(node_id)
        return {"node_id": node_id, "stopped": True}

    def rediscover_nodes(self):
        """
        Force an immediate heartbeat freshness check across every
        registered node, recovering jobs from any that have gone
        silent.
        """
        return self.coordinator.rediscover_nodes()
    
    # ------------------------------------------------------------------
# Operations Panel — job control
# ------------------------------------------------------------------

    def cancel_job(self, job_id):
        """
        Cancel a specific running job by killing its process.
        """
        killed = self.coordinator.cancel_job(job_id)
        return {"job_id": job_id, "cancelled": True, "process_killed": killed}

    def clear_queue(self):
        """
        Remove every job still waiting in the queue.
        """
        return {"cleared_job_ids": self.coordinator.clear_queue()}

    def retry_failed_jobs(self):
        """
        Re-queue every currently failed job for another attempt.
        """
        return {"retried_job_ids": self.coordinator.retry_failed_jobs()}

    def retry_job(self, job_id):
        """
        Re-queue a single failed or stuck-pending job for another attempt.
        """
        return {"retried_job_id": self.coordinator.retry_job(job_id)}

    def clear_failed_jobs(self):
        """
        Permanently drop every currently failed job.
        """
        return {"cleared_job_ids": self.coordinator.clear_failed_jobs()}
    
    # ------------------------------------------------------------------
# Operations Panel — receipts, snapshots, export, emergency control
# ------------------------------------------------------------------

    def verify_all_receipts(self):
        """
        Cryptographically verify every stored receipt.
        """
        return self.coordinator.verify_all_receipts()

    def get_cluster_snapshot(self):
        """
        Return a full point-in-time dump of cluster state.
        """
        return self.coordinator.get_cluster_snapshot()

    def export_logs(self):
        """
        Return collected stdout/stderr for every job that has run.
        """
        return self.coordinator.export_logs()

    def emergency_stop(self):
        """
        Pause the scheduler and cancel every currently running job.
        """
        return {"cancelled_job_ids": self.coordinator.emergency_stop()}