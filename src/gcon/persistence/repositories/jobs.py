from __future__ import annotations

import json
from datetime import datetime, UTC
from typing import Any, Dict, List, Optional

from gcon.persistence.db import ControlPlaneDatabase


# A signed receipt is the durable proof of a job. receipts.job_id is ON DELETE
# CASCADE, so deleting a job used to delete its receipts as a side effect --
# retention settings meant for jobs silently destroyed receipts (which have
# their own, separate retention). Every job deletion here therefore skips a job
# that still has a receipt; once a receipt is purged by its own retention, the
# job becomes deletable on the next pass.
_HAS_NO_RECEIPT = "NOT EXISTS (SELECT 1 FROM receipts r WHERE r.job_id = jobs.job_id)"


class JobRepository:
    def __init__(self, db: ControlPlaneDatabase):
        self.db = db

    def create(
        self,
        job_id: str,
        command: str,
        priority: int = 0,
        workflow_id: Optional[str] = None,
        created_by: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
        org_id: Optional[str] = None,
        client_reference: Optional[str] = None,
    ) -> None:
        self.db.execute(
            """
            INSERT INTO jobs (
                job_id, command, status, priority, workflow_id,
                created_by, timeout_seconds, submitted_at, org_id,
                client_reference
            ) VALUES (?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                command,
                priority,
                workflow_id,
                created_by,
                timeout_seconds,
                datetime.now(UTC).isoformat(),
                org_id,
                client_reference,
            ),
        )

    def ensure_exists(
        self,
        job_id: str,
        command: str,
        priority: int = 0,
        workflow_id: Optional[str] = None,
        created_by: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
        org_id: Optional[str] = None,
        client_reference: Optional[str] = None,
    ) -> None:
        """
        Idempotent get-or-create. `job_attempts.job_id` is a foreign
        key into this table, but the coordinator's in-memory job
        objects (created by the scheduler, which this task does not
        touch) are never explicitly persisted here on submission --
        so the transport layer calls this immediately before
        recording a dispatch attempt, guaranteeing the referenced row
        exists no matter which subsystem created the job_id first.
        Safe to call for a job_id that already exists (no-op).
        """
        existing = self.get(job_id)
        if existing is not None:
            # "Already there" is only a no-op for the SAME owner. A job_id that
            # exists under a different organization must never be silently
            # adopted: the caller would then write attempts, logs and receipts
            # into someone else's job.
            if org_id is not None and existing.get("org_id") not in (None, org_id):
                raise ValueError(f"Job '{job_id}' already exists.")
            return
        try:
            self.create(
                job_id, command, priority=priority, workflow_id=workflow_id,
                created_by=created_by, timeout_seconds=timeout_seconds,
                org_id=org_id, client_reference=client_reference,
            )
        except Exception:
            # Lost a race with a concurrent ensure_exists/create for the
            # same job_id -- fine as long as the row exists now.
            if self.get(job_id) is None:
                raise

    def set_status(
        self,
        job_id: str,
        status: str,
        result: Optional[Dict[str, Any]] = None,
        completed: bool = False,
    ) -> None:
        if completed:
            self.db.execute(
                "UPDATE jobs SET status = ?, result_json = ?, completed_at = ? WHERE job_id = ?",
                (
                    status,
                    json.dumps(result) if result is not None else None,
                    datetime.now(UTC).isoformat(),
                    job_id,
                ),
            )
        else:
            self.db.execute(
                "UPDATE jobs SET status = ? WHERE job_id = ?", (status, job_id)
            )

    def get(self, job_id: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one("SELECT * FROM jobs WHERE job_id = ?", (job_id,))
        return self._row_to_dict(row)

    def list_by_status(self, status: str) -> List[Dict[str, Any]]:
        rows = self.db.query(
            "SELECT * FROM jobs WHERE status = ? ORDER BY submitted_at", (status,)
        )
        return [self._row_to_dict(r) for r in rows]

    def search_paginated(
        self, status: str = None, search: str = None, org_id: str = None,
        limit: int = 50, offset: int = 0,
    ) -> tuple:
        """
        Real server-side pagination against the full durable history --
        not the coordinator's bounded in-memory job set (see
        GCONCoordinator.get_jobs_page for why this exists: at real
        throughput, "fetch everything and filter/paginate in the
        browser" is the direct cause of an unusably huge payload and a
        hung tab, whether or not the DOM itself is paginated).

        `search` matches job_id or command via a substring LIKE (case-
        sensitive on the default SQLite build -- fine for the job-ID/
        command-fragment lookups this powers; a case-insensitive full-
        text search would need FTS5, real infra work not justified by
        this dashboard's own search box). `org_id`, `status`, and
        `search` all compose freely (each just ANDs another WHERE
        clause) -- e.g. the Executions tab's company filter and search
        box together stay on this one indexed query path rather than
        falling back to an in-memory scan. Returns (rows, total_count)
        where total_count is the *filtered* count (before limit/
        offset), for computing page numbers.
        """
        where = []
        params: List[Any] = []
        if status:
            where.append("status = ?")
            params.append(status)
        if org_id:
            where.append("org_id = ?")
            params.append(org_id)
        if search:
            where.append("(job_id LIKE ? OR command LIKE ?)")
            like = f"%{search}%"
            params.extend([like, like])
        where_sql = f"WHERE {' AND '.join(where)}" if where else ""

        count_row = self.db.query_one(f"SELECT COUNT(*) AS n FROM jobs {where_sql}", tuple(params))
        total = count_row["n"] if count_row else 0

        rows = self.db.query(
            f"SELECT * FROM jobs {where_sql} ORDER BY submitted_at DESC LIMIT ? OFFSET ?",
            tuple(params) + (limit, offset),
        )
        return [self._row_to_dict(r) for r in rows], total

    def count_by_status(self) -> Dict[str, int]:
        """One grouped COUNT query for the Executions tab's summary
        tiles (total/queued/running/completed/failed) -- replaces
        computing these by fetching and filtering the entire job list
        client- or server-side, which is exactly the O(total jobs)
        cost this whole pagination pass exists to remove."""
        rows = self.db.query("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status")
        return {r["status"]: r["n"] for r in rows}

    def delete_by_status(self, status: str) -> int:
        """Permanently deletes every job in `status` from the durable
        store. This is what "Clear Failed" actually needs and
        previously didn't have: GCONCoordinator.clear_failed_jobs()
        only ever removed jobs from its own bounded in-memory dict --
        anything beyond that bound (or already evicted from memory)
        stayed in this table untouched, and restore_from_persistence()
        would load it right back on the next restart. Never touches
        pending/running jobs -- same "never delete anything in flight"
        rule as purge_terminal_older_than, just triggered by an
        explicit action instead of an age/count threshold. Returns
        the number of rows removed."""
        if status in ("pending", "running"):
            raise ValueError(f"refusing to delete '{status}' jobs -- they are not terminal")
        cursor = self.db.execute(
            f"DELETE FROM jobs WHERE status = ? AND {_HAS_NO_RECEIPT}", (status,)
        )
        return cursor.rowcount

    def delete_owned_terminal(self, job_id: str, org_id: str, statuses) -> int:
        """Permanently delete ONE job from the durable store, but only if it
        belongs to `org_id` AND its stored status is still one of `statuses`
        (all of which must be terminal). The ownership and status checks are
        part of the DELETE itself, so a job that was retried, re-assigned or
        belongs to another organization is simply not matched (returns 0)
        rather than being deleted on the strength of an earlier check.
        Attempts and logs go with it (ON DELETE CASCADE). Returns rows removed."""
        if not org_id:
            raise ValueError("an organization is required")
        statuses = tuple(statuses)
        if not statuses or any(s in ("pending", "running") for s in statuses):
            raise ValueError("only terminal statuses may be deleted")
        marks = ",".join("?" for _ in statuses)
        cursor = self.db.execute(
            f"DELETE FROM jobs WHERE job_id = ? AND org_id = ? AND status IN ({marks}) AND {_HAS_NO_RECEIPT}",
            (job_id, org_id, *statuses),
        )
        return cursor.rowcount

    def list_all(self) -> List[Dict[str, Any]]:
        rows = self.db.query("SELECT * FROM jobs ORDER BY submitted_at")
        return [self._row_to_dict(r) for r in rows]

    def list_non_terminal(self) -> List[Dict[str, Any]]:
        """Every job not yet in a terminal state (pending/running) --
        unbounded, deliberately: these need reconciliation on restart
        (see GCONCoordinator.restore_from_persistence) no matter how
        many there are, so bounding this the way list_recent_terminal
        bounds finished jobs would silently drop in-flight jobs from
        recovery. In practice this set stays small on its own -- it
        can never exceed however many jobs are actually
        pending/dispatched at once, which is bounded by cluster size,
        not history."""
        rows = self.db.query(
            "SELECT * FROM jobs WHERE status IN ('pending', 'running') ORDER BY submitted_at"
        )
        return [self._row_to_dict(r) for r in rows]

    def list_recent_terminal(self, limit: int) -> List[Dict[str, Any]]:
        """The most recent `limit` finished jobs (completed/failed/
        cancelled), newest first. Used instead of list_all() by
        restore_from_persistence so a coordinator restart never has
        to load a table that's grown across months of operation just
        to repopulate the dashboard's recent-history view -- see this
        module's retention.py for the complementary DB-side purge
        that keeps the table itself from growing unbounded in the
        first place."""
        rows = self.db.query(
            """
            SELECT * FROM jobs WHERE status NOT IN ('pending', 'running')
            ORDER BY submitted_at DESC LIMIT ?
            """,
            (limit,),
        )
        return [self._row_to_dict(r) for r in rows]

    def count_terminal(self) -> int:
        row = self.db.query_one(
            "SELECT COUNT(*) AS n FROM jobs WHERE status NOT IN ('pending', 'running')"
        )
        return row["n"] if row else 0

    def purge_terminal_older_than(self, cutoff_iso: str) -> int:
        """Physically deletes terminal jobs whose completed_at (or
        submitted_at, for the rare terminal job that never got a
        completed_at) is older than `cutoff_iso`. Returns the number
        of rows removed. Never touches pending/running jobs regardless
        of age -- an old but still-in-flight job is a bug to
        investigate, not something retention should make disappear."""
        cursor = self.db.execute(
            f"""
            DELETE FROM jobs
            WHERE status NOT IN ('pending', 'running')
              AND COALESCE(completed_at, submitted_at) < ?
              AND {_HAS_NO_RECEIPT}
            """,
            (cutoff_iso,),
        )
        return cursor.rowcount

    def purge_terminal_keep_newest(self, keep: int) -> int:
        """Deletes terminal jobs beyond the newest `keep`, by
        submitted_at. Row-count-based retention, for a deployment that
        cares about "keep the DB under X rows" more than "keep Y days
        of history"."""
        cursor = self.db.execute(
            f"""
            DELETE FROM jobs WHERE job_id IN (
                SELECT job_id FROM jobs WHERE status NOT IN ('pending', 'running')
                ORDER BY submitted_at DESC LIMIT -1 OFFSET ?
            ) AND {_HAS_NO_RECEIPT}
            """,
            (keep,),
        )
        return cursor.rowcount

    @staticmethod
    def _row_to_dict(row) -> Optional[Dict[str, Any]]:
        if row is None:
            return None
        d = dict(row)
        d["result"] = json.loads(d.pop("result_json")) if d.get("result_json") else None
        d.pop("spec_json", None)       # internal; read only through get_spec(), never handed to API callers
        return d

    def set_spec(self, job_id: str, spec: Dict[str, Any]) -> None:
        """Store what the job was submitted with (see migration 21)."""
        self.db.execute("UPDATE jobs SET spec_json = ? WHERE job_id = ?", (json.dumps(spec), job_id))

    def get_spec(self, job_id: str) -> Optional[Dict[str, Any]]:
        """The stored submission spec, or None for a job submitted before it was stored."""
        row = self.db.execute("SELECT spec_json FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        raw = row["spec_json"] if row is not None else None
        return json.loads(raw) if raw else None

    # A job with one of these statuses is "the same work already asked for"; a failed or cancelled one may be re-submitted freely.
    _DUPLICATE_STATUSES = ("pending", "running", "completed")

    def find_same_command(
        self, org_id: str, command: str, limit: int = 500, code_bundle: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """The newest of the organization's last `limit` pending/running/completed jobs whose command is the same
        as `command` once whitespace is collapsed, or None. When `code_bundle` is given the job must also have
        been submitted with that same bundle: `python train.py` over edited code is different work."""
        wanted = " ".join(str(command).split())
        marks = ",".join("?" for _ in self._DUPLICATE_STATUSES)
        rows = self.db.execute(
            f"SELECT job_id, command, status, spec_json FROM jobs WHERE org_id = ? AND status IN ({marks}) "
            "ORDER BY submitted_at DESC LIMIT ?",
            (org_id, *self._DUPLICATE_STATUSES, limit),
        ).fetchall()
        for row in rows:
            if " ".join(str(row["command"]).split()) == wanted:
                if code_bundle is not None:
                    try:
                        row_bundle = (json.loads(row["spec_json"]) if row["spec_json"] else {}).get("code_bundle")
                    except ValueError:
                        row_bundle = None
                    if row_bundle != code_bundle:
                        continue
                return {"job_id": row["job_id"], "status": row["status"]}
        return None
