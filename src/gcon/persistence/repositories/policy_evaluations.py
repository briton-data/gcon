"""
The policy result of each receipt, so the Assure counts survive a restart (migration 23, policy_evaluations).
Two operations: record one, and count them.
"""
import json
from typing import Any, Dict, List, Optional


class PolicyEvaluationRepository:
    def __init__(self, db):
        self.db = db

    def record(self, receipt_id: str, job_id: str, trusted: bool, failed_checks: Optional[List[str]],
               evaluated_at: str) -> bool:
        """Store the result for `receipt_id`. True when a row was written; False when one already exists (the same
        receipt evaluated twice is counted once)."""
        try:
            with self.db.transaction() as conn:
                conn.execute(
                    "INSERT INTO policy_evaluations (receipt_id, job_id, trusted, failed_checks, evaluated_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (receipt_id, job_id, 1 if trusted else 0,
                     json.dumps(failed_checks) if failed_checks else None, evaluated_at),
                )
        except self.db.IntegrityError:
            return False
        return True

    def counts(self) -> Dict[str, int]:
        """{"compliant": n, "exceptions": n, "evaluated": n} over every stored result."""
        rows = self.db.query("SELECT trusted, COUNT(*) AS n FROM policy_evaluations GROUP BY trusted")
        by_trusted: Dict[int, int] = {int(r["trusted"]): int(r["n"]) for r in rows}
        compliant, exceptions = by_trusted.get(1, 0), by_trusted.get(0, 0)
        return {"compliant": compliant, "exceptions": exceptions, "evaluated": compliant + exceptions}

    def get(self, receipt_id: str) -> Optional[Dict[str, Any]]:
        row = self.db.query_one(
            "SELECT receipt_id, job_id, trusted, failed_checks, evaluated_at FROM policy_evaluations WHERE receipt_id = ?",
            (receipt_id,),
        )
        if not row:
            return None
        out = dict(row)
        out["trusted"] = bool(out["trusted"])
        out["failed_checks"] = json.loads(out["failed_checks"]) if out.get("failed_checks") else []
        return out
