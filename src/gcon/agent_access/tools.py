"""
The tools an AI agent gets: submit a job, see its status, wait for it, list jobs, read its output, cancel it, read its
receipt, and see which workers are free. Eight, on purpose; none of them lets an agent hold a connection open for long.

Each one calls the public API (/api/v1) in-process, presenting the grant's dedicated key, so the API's own authorization,
tenant isolation, rate limit, idempotency and job lifecycle decide everything. There is no tool for API keys, GitHub
tokens or the GitHub App, callback secrets, billing, enrollment or account deletion, and the key never reaches the agent.
Anything returned to the agent that can be large (job output, output files) is cut at MAX_OUTPUT_BYTES, with a way to
continue.
"""
import asyncio
import os
import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import httpx2
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.mcpserver.exceptions import ToolError

HARD_MAX_OUTPUT_BYTES = 64 * 1024
TERMINAL = ("completed", "failed", "cancelled")
_JOB_FIELDS = ("job_id", "client_reference", "status", "created_at", "completed_at", "runtime_seconds", "receipt_id",
               "artifacts", "kind", "workflow_id", "verification")
MAX_WAIT_SECONDS = 25          # one wait never holds the agent's tool call longer than this; call wait_for_job again
_POLL_SECONDS = 1.5
_RECEIPT_NOTE = (
    "verified means the receipt's signature is intact and GCON recorded these values; it does not prove the "
    "computation was correct. Independent evidence is a replicated run (verification.outcome 'agreed'). "
    "worker_attestation is the worker's own signed statement, not GCON's."
)


def max_output_bytes() -> int:
    try:
        wanted = int(os.environ.get("GCON_MCP_MAX_OUTPUT_BYTES", HARD_MAX_OUTPUT_BYTES))
    except ValueError:
        wanted = HARD_MAX_OUTPUT_BYTES
    return max(1024, min(wanted, HARD_MAX_OUTPUT_BYTES))


def _cut(text: Optional[str], cap: int) -> Dict[str, Any]:
    text = text or ""
    raw = text.encode("utf-8")
    if len(raw) <= cap:
        return {"output": text, "output_truncated": False}
    return {"output": raw[:cap].decode("utf-8", errors="ignore"), "output_truncated": True,
            "output_note": "Cut at the size limit. Use read_job_output to read the output files in pieces."}


def _job_view(job: Dict[str, Any], cap: int, with_output: bool) -> Dict[str, Any]:
    view = {k: job.get(k) for k in _JOB_FIELDS if k in job}
    if with_output:
        view.update(_cut(job.get("output"), cap))
    return view


class AgentTools:
    def __init__(self, service, api_app):
        self.service, self.api_app = service, api_app

    def _grant(self) -> str:
        token = get_access_token()
        grant_id = getattr(token, "subject", None)
        if not grant_id:
            raise ToolError("Not signed in.")
        return grant_id

    async def _api(self, grant_id: str, method: str, path: str, **kwargs):
        secret = self.service.backing_secret(grant_id)
        if not secret:
            raise ToolError("This connection was revoked. Connect GCON again.")
        headers = {"Authorization": f"Bearer {secret}", **kwargs.pop("headers", {})}
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=self.api_app), base_url="http://gcon.internal") as client:
            return await client.request(method, path, headers=headers, **kwargs)

    @staticmethod
    def _fail(response, what: str) -> ToolError:
        try:
            detail = response.json().get("detail")
        except Exception:
            detail = None
        if isinstance(detail, dict):
            detail = detail.get("message") or detail.get("code")
        if response.status_code == 401:
            return ToolError("This connection is no longer valid. Connect GCON again.")
        return ToolError(f"{what}: {detail or 'the request was refused'} (HTTP {response.status_code}).")

    # ---- the tools ----
    async def submit_job(self, command: str, github: Optional[str] = None, code_bundle: Optional[str] = None,
                         idempotency_key: Optional[str] = None, confirm_rerun: bool = False,
                         verify_replicas: Optional[int] = None) -> Dict[str, Any]:
        """Submit a job and return at once with its job_id (it does not wait; use wait_for_job). Give `command` and
        where its code comes from: `github` as owner/repo@ref (the repository is fetched at that exact commit) or
        `code_bundle` (the hash of a bundle already uploaded; `gcon run --code .` in a shell uploads the current
        folder and runs it). Send the same `idempotency_key` when retrying so the job is created once. A command
        identical to one already queued, running or finished is refused unless `confirm_rerun` is true.
        `verify_replicas` (2 or more) runs the job on that many different workers and compares their output: it costs
        that many times as much, so set it only when the person asked for independent verification."""
        grant = self._grant()
        body: Dict[str, Any] = {"command": command, "confirm_rerun": confirm_rerun}
        if verify_replicas is not None:
            if isinstance(verify_replicas, bool) or not isinstance(verify_replicas, int) or verify_replicas < 2:
                raise ToolError("verify_replicas must be a whole number, 2 or more (or left out for a normal job).")
            body["verify"] = {"replicas": verify_replicas}
        if github:
            body["github"] = github
        if code_bundle:
            body["code_bundle"] = code_bundle
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else {}
        response = await self._api(grant, "POST", "/jobs", json=body, headers=headers)
        if response.status_code >= 300:
            raise self._fail(response, "The job was not submitted")
        self.service.note_use(grant, "tool:submit_job", (github or code_bundle or "")[:80])
        return response.json()

    async def job_status(self, job_id: str) -> Dict[str, Any]:
        """The status of one job, with its (size-limited) text output."""
        grant = self._grant()
        response = await self._api(grant, "GET", f"/jobs/{quote(job_id, safe='')}")
        if response.status_code >= 300:
            raise self._fail(response, "Job not found" if response.status_code == 404 else "Could not read the job")
        self.service.note_use(grant, "tool:job_status", job_id)
        return _job_view(response.json(), max_output_bytes(), with_output=True)

    async def list_jobs(self, status: Optional[str] = None, limit: int = 20) -> Dict[str, Any]:
        """Your most recent jobs (newest first as the API returns them), optionally only those with a given status
        (pending, running, completed, failed, cancelled). At most 50."""
        grant = self._grant()
        limit = max(1, min(int(limit), 50))
        params = {"limit": limit}
        if status:
            params["status"] = status
        response = await self._api(grant, "GET", "/jobs", params=params)
        if response.status_code >= 300:
            raise self._fail(response, "Could not list jobs")
        self.service.note_use(grant, "tool:list_jobs", status or "")
        return {"jobs": [_job_view(j, 0, with_output=False) for j in response.json()[:limit]]}

    async def read_job_output(self, job_id: str, file: Optional[str] = None, offset: int = 0) -> Dict[str, Any]:
        """Without `file`: the list of files the job wrote. With `file`: up to 64 KB of that file starting at byte
        `offset`. When more remains, `next_offset` says where to continue."""
        grant = self._grant()
        cap, offset = max_output_bytes(), max(0, int(offset))
        if not file:
            response = await self._api(grant, "GET", f"/jobs/{quote(job_id, safe='')}/outputs")
            if response.status_code >= 300:
                raise self._fail(response, "Could not list the output files")
            self.service.note_use(grant, "tool:read_job_output", job_id)
            return {"files": [{"path": f.get("path"), "size": f.get("size")} for f in response.json()]}
        response = await self._api(
            grant, "GET", f"/jobs/{quote(job_id, safe='')}/outputs/{quote(file, safe='/')}",
            headers={"Range": f"bytes={offset}-{offset + cap - 1}"},
        )
        if response.status_code == 416:                      # offset beyond the end
            return {"file": file, "offset": offset, "returned_bytes": 0, "next_offset": None, "content": ""}
        if response.status_code >= 300:
            raise self._fail(response, "Could not read the file")
        data, total = response.content, None
        if response.status_code == 206 and "/" in response.headers.get("content-range", ""):
            total = int(response.headers["content-range"].rsplit("/", 1)[1])
        else:                                                # the whole file came back: slice it here
            total = len(data)
            data = data[offset:offset + cap]
        self.service.note_use(grant, "tool:read_job_output", f"{job_id}:{file}")
        if b"\x00" in data[:4096]:
            return {"file": file, "binary": True, "total_bytes": total,
                    "note": "This is a binary file, so its content is not shown."}
        end = offset + len(data)
        return {"file": file, "offset": offset, "returned_bytes": len(data), "total_bytes": total,
                "next_offset": end if end < total else None, "content": data.decode("utf-8", errors="replace")}

    async def cancel_job(self, job_id: str) -> Dict[str, Any]:
        """Cancel one of your jobs. Safe to repeat: a job that already finished or was already cancelled is reported
        as it is, not as an error."""
        grant = self._grant()
        path = f"/jobs/{quote(job_id, safe='')}"
        current = await self._api(grant, "GET", path)
        if current.status_code >= 300:
            raise self._fail(current, "Job not found" if current.status_code == 404 else "Could not read the job")
        status = str(current.json().get("status", "")).lower()
        if status in TERMINAL:
            self.service.note_use(grant, "tool:cancel_job", f"{job_id}:already {status}")
            return {"job_id": job_id, "cancelled": status == "cancelled", "status": status,
                    "note": f"The job is already {status}; nothing was changed."}
        response = await self._api(grant, "POST", f"{path}/cancel")
        if response.status_code >= 300:
            again = await self._api(grant, "GET", path)       # lost a race with the job ending: report where it is
            if again.status_code < 300 and str(again.json().get("status", "")).lower() in TERMINAL:
                status = str(again.json().get("status")).lower()
                return {"job_id": job_id, "cancelled": status == "cancelled", "status": status,
                        "note": f"The job is already {status}; nothing was changed."}
            raise self._fail(response, "The job was not cancelled")
        self.service.note_use(grant, "tool:cancel_job", job_id)
        return {"job_id": job_id, "cancelled": True, "status": "cancelled"}

    async def wait_for_job(self, job_id: str, max_seconds: int = 20) -> Dict[str, Any]:
        """Wait up to `max_seconds` (at most 25) for a job to finish, then return its status. `done` says whether it
        reached completed, failed or cancelled; when it is false the job is still going, so call wait_for_job again
        or come back later with job_status. A verified job also carries `verification` (agreed or disputed)."""
        grant = self._grant()
        limit = max(1, min(int(max_seconds), MAX_WAIT_SECONDS))
        deadline = time.monotonic() + limit
        path = f"/jobs/{quote(job_id, safe='')}"
        while True:
            response = await self._api(grant, "GET", path)
            if response.status_code >= 300:
                raise self._fail(response, "Job not found" if response.status_code == 404 else "Could not read the job")
            job = response.json()
            done = str(job.get("status", "")).lower() in TERMINAL
            if done or time.monotonic() + _POLL_SECONDS > deadline:
                self.service.note_use(grant, "tool:wait_for_job", job_id)
                return {**_job_view(job, max_output_bytes(), with_output=True), "done": done}
            await asyncio.sleep(_POLL_SECONDS)

    async def get_receipt(self, receipt_id: str) -> Dict[str, Any]:
        """The evidence for a finished job: what ran (input and output hashes), which worker ran it, whether the
        signatures check out, and for a replicated job whether the replicas agreed. Take receipt_id from job_status."""
        grant = self._grant()
        response = await self._api(grant, "GET", f"/receipts/{quote(receipt_id, safe='')}")
        if response.status_code >= 300:
            raise self._fail(response, "Receipt not found" if response.status_code == 404 else "Could not read the receipt")
        self.service.note_use(grant, "tool:get_receipt", receipt_id)
        detail = response.json()
        proof = detail.get("proof") or {}
        keep = ("receipt_id", "job_id", "agent_id", "status", "issued_at", "input_hash", "output_hash",
                "execution_proof", "replicas", "policy")
        view = {k: detail.get(k) for k in keep if k in detail}
        view["verified"] = detail.get("verified")
        view["verification_message"] = detail.get("verification_message")
        view["proof"] = {k: proof[k] for k in ("algorithm", "gpu", "runtime_seconds", "timestamp", "code_bundle_hash",
                                                "output_files", "source_commit", "source_repo") if k in proof}
        view["worker_attestation"] = detail.get("worker_attestation")
        view["note"] = _RECEIPT_NOTE
        return view

    async def get_capacity(self) -> Dict[str, Any]:
        """Your workers and your plan's limits, so you know before submitting whether a job can start: which workers
        are idle, which have a GPU and how much of it is used, and why a worker cannot take jobs. Only your own
        organization's workers are listed, not GCON's shared ones."""
        grant = self._grant()
        nodes = await self._api(grant, "GET", "/nodes")
        if nodes.status_code >= 300:
            raise self._fail(nodes, "Could not list workers")
        plan = await self._api(grant, "GET", "/account/plan")
        self.service.note_use(grant, "tool:get_capacity", "")
        workers = []
        for n in nodes.json():
            workers.append({k: n.get(k) for k in ("node_id", "status", "gpu_name", "gpu_memory_total", "gpu_memory_used",
                                                  "gpu_utilization_percent", "running_jobs", "draining", "quarantined",
                                                  "sandboxed", "blockers") if k in n})
        usable = [w for w in workers if w.get("status") == "idle" and not w.get("draining") and not w.get("quarantined")]
        result: Dict[str, Any] = {
            "workers": workers,
            "summary": {"workers": len(workers), "idle_and_usable": len(usable),
                        "idle_with_gpu": sum(1 for w in usable if w.get("gpu_name"))},
            "note": "Only your own organization's workers are listed. A job that needs more idle workers than are free (for example verification with several replicas) waits until they are.",
        }
        if plan.status_code < 300:
            p = plan.json()
            result["plan"] = {k: p.get(k) for k in ("plan", "max_concurrent_jobs", "jobs_in_flight", "allowed_programs",
                                                    "max_runtime_seconds", "verification") if k in p}
        return result

