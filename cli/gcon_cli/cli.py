"""gcon: run a job and read its receipt. Exit codes:
0 ok | 1 job failed/cancelled | 2 verdict blocked | 3 spec/validation | 4 auth, plan, workers | 5 network/timeout
"""
import argparse
import getpass
import hashlib
import json
import os
import re
import sys
import time
import uuid

from . import __version__
from .client import ApiError, Client, NetworkError
from .spec import SpecError, build_payload, load_file, spec_sha256
from . import bundle as bundle_mod
from . import shadow as shadow_mod

OK, FAILED, BLOCKED, SPEC, ACCESS, NET = 0, 1, 2, 3, 4, 5
GITHUB_SOURCE_RE = re.compile(r"^[^/@\s]+/[^/@\s]+@\S+$")   # owner/repo@ref; GCON checks it for real
GITHUB_TOKEN_ENV = "GCON_GITHUB_TOKEN"
BAD_LEVELS = "disputed,invalid,attestation_mismatch,policy_violation"
LEVELS = {  # same wording as the GCON dashboard
    "verified": "Verified: every applicable check passed.",
    "policy_violation": "Policy violation: the job ran but exceeded a platform limit.",
    "attestation_mismatch": "Attestation mismatch: the worker's own signature did not verify.",
    "disputed": "Disputed: workers running the same job did not agree.",
    "invalid": "Invalid: GCON's signature check on the receipt failed.",
}


def err(msg):
    print(msg, file=sys.stderr)


def idem_key(body):
    """One key per invocation, reused by every retry. In CI it is stable per run and attempt."""
    run = os.environ.get("GITHUB_RUN_ID") or os.environ.get("CI_PIPELINE_ID")
    if run:
        seed = "%s|%s|%s" % (spec_sha256(body), run, os.environ.get("GITHUB_RUN_ATTEMPT", "1"))
        return "cli-" + hashlib.sha256(seed.encode()).hexdigest()[:40]
    return "cli-" + uuid.uuid4().hex


def spec_from_args(a):
    if a.command:
        cmd = list(a.command)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        spec = {"name": a.name or "cli-" + time.strftime("%Y%m%d-%H%M%S"), "command": " ".join(cmd)}
        if a.gpu:
            spec["resources"] = {"gpu": True}
        if a.verify:
            spec["verify"] = {"replicas": a.verify}
        return spec
    return load_file(a.file or "gcon.yaml")


def wait_for_job(client, job_id, timeout):
    end, delay = time.time() + timeout, 2.0
    while True:
        job = client.job(job_id)
        if job.get("status") in ("completed", "failed", "cancelled"):
            return job
        if time.time() > end:
            raise NetworkError("Timed out after %ds waiting for %s (it may still be running)." % (timeout, job_id))
        time.sleep(delay)
        delay = min(delay * 1.3, 6.0)


def fetch_receipt(client, job):
    rid = job.get("receipt_id")
    for _ in range(6):  # the receipt can lag the status by a moment
        if rid:
            return client.receipt(rid)
        time.sleep(2)
        rid = client.job(job["job_id"]).get("receipt_id")
    return None


def level_of(rc):
    a = (rc or {}).get("assurance") or {}
    lvl = a.get("level")
    if lvl == "invalid" and not rc.get("verified") and "too old" in (rc.get("verification_message") or "").lower():
        return "unverifiable"  # an old signature says nothing about tampering
    return lvl


def summary(job, rc, sha):
    lines = ["job        %s  (%s)" % (job.get("job_id"), job.get("status")), "node       %s" % (job.get("node_id") or "-")]
    src = job.get("source")
    if isinstance(src, dict) and src.get("commit"):
        lines.append("source     github %s@%s  commit %s" % (src.get("repo"), src.get("ref"), src["commit"]))
    if rc:
        lvl = level_of(rc)
        lines += ["receipt    %s" % rc.get("receipt_id"),
                  "verdict    %s" % (LEVELS.get(lvl) or lvl or "no assurance decision returned"),
                  "signature  %s" % ("valid" if rc.get("verified") else (rc.get("verification_message") or "not valid")),
                  "input      %s" % (rc.get("input_hash") or "-"), "output     %s" % (rc.get("output_hash") or "-")]
        wa = rc.get("worker_attestation")
        if wa:
            lines.append("worker sig %s (Ed25519)" % ("valid" if wa.get("verified") else "INVALID"))
        ep = rc.get("execution_proof")
        if ep:
            lines.append("replicas   %s on %s; largest runtime deviation %.2f%%" % (
                "agreed" if ep.get("agreement") else "DISAGREED", ", ".join(ep.get("compared_fields") or []) or "-",
                100 * (ep.get("max_deviation") or 0)))
        else:
            lines.append("note       single-worker run: the verdict rests on GCON's and the worker's own signatures.")
    lines.append("spec sha   %s  (computed by this CLI; GCON does not record it yet)" % sha)
    return "\n".join(lines)


def cmd_check(a):
    try:
        body = build_payload(spec_from_args(a))
    except SpecError as exc:
        err("Spec problem: %s" % exc)
        return SPEC
    print(json.dumps({"request": body, "spec_sha256": spec_sha256(body)}, indent=2))
    return OK


def safe_output_path(base, rel):
    """base/rel, or None if rel could land outside base (the file names come from the server)."""
    if not rel or rel.startswith("/") or "\\" in rel or ":" in rel.split("/")[0] or ".." in rel.split("/"):
        return None
    target = os.path.realpath(os.path.join(base, *rel.split("/")))
    return target if target.startswith(os.path.realpath(base) + os.sep) else None


def download_outputs(client, job_id, files, out_dir):
    """Save the job's output files under out_dir/<job id>/. Each file's sha256 must match the one in the signed
    receipt, or it is not written. Returns True if every file was saved."""
    base = os.path.join(out_dir, job_id)
    ok = True
    for f in files:
        target = safe_output_path(base, f.get("path"))
        if target is None:
            err("Skipped an output file with an unsafe name: %r" % f.get("path"))
            ok = False
            continue
        data = client.output_bytes(job_id, f["path"])
        if hashlib.sha256(data).hexdigest() != f.get("sha256"):
            err("Output file %s does not match the hash in the receipt; not saved." % f["path"])
            ok = False
            continue
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb") as fh:
            fh.write(data)
    if ok:
        err("saved %d output file(s) to %s" % (len(files), base))
    return ok


def cmd_run(a):
    try:
        body = build_payload(spec_from_args(a))
    except SpecError as exc:
        err("Spec problem: %s Nothing was queued." % exc)
        return SPEC
    github = getattr(a, "github", None)
    if github:
        if a.code or a.wheels:
            err("--github runs the repository as it is: do not combine it with --code or --wheels. Nothing was queued.")
            return SPEC
        if not GITHUB_SOURCE_RE.match(github):
            err("--github must look like owner/repo@ref, for example acme/tools@main. Nothing was queued.")
            return SPEC
        body["github"] = github
        if getattr(a, "include_repo_in_receipt", False):
            body["include_repo_in_receipt"] = True
    elif getattr(a, "include_repo_in_receipt", False):
        err("--include-repo-in-receipt only applies to --github. Nothing was queued.")
        return SPEC
    sha = spec_sha256(body)
    zipped = None
    if a.code:
        try:
            zipped, nfiles = bundle_mod.build(a.code, a.wheels, a.wheels_python, a.wheels_platform)
        except bundle_mod.BundleError as exc:
            err("Code problem: %s Nothing was queued." % exc)
            return SPEC
    elif a.wheels:
        err("--wheels needs --code. Nothing was queued.")
        return SPEC
    if a.dry_run:
        shown = {"request": body, "spec_sha256": sha}
        if zipped is not None:
            shown["code"] = {"files": nfiles, "bytes": len(zipped), "sha256": hashlib.sha256(zipped).hexdigest()}
        print(json.dumps(shown, indent=2))
        return OK
    if zipped is None and not github:
        err("A job needs code: add --code DIR (the folder your command runs in, usually --code .) or "
            "--github owner/repo@ref. Nothing was queued.")
        return SPEC
    try:
        client = Client(base_url=a.url)
        key = a.idempotency_key or idem_key(body)
        if a.rerun:
            body["confirm_rerun"] = True
        if zipped is not None:
            try:
                up = client.upload_code(zipped)
            except ApiError as exc:
                if exc.status in (400, 413):
                    err("GCON did not accept the code: %s Nothing was queued." % exc.detail)
                    return SPEC
                return handle_submit_error(exc)
            body["code_bundle"] = up["code_bundle"]
            err("uploaded code: %d file(s), %d bytes (%s)" % (up.get("files", nfiles), up.get("size", len(zipped)), up["code_bundle"][:12]))
        try:
            res = client.submit(body, key)
        except ApiError as exc:
            return handle_submit_error(exc)
        job_id = res.get("job_id")
        src = res.get("source")
        if isinstance(src, dict) and src.get("commit"):
            err("github %s@%s resolved to commit %s" % (src.get("repo"), src.get("ref"), src["commit"]))
        err("submitted %s (idempotency key %s)" % (job_id, key))
        if a.no_wait:
            print(json.dumps(res) if a.json else job_id)
            return OK
        job = wait_for_job(client, job_id, a.timeout)
        rc = fetch_receipt(client, job) if job.get("status") == "completed" else None
        files = ((rc or {}).get("proof") or {}).get("output_files") or []
        saved = True
        if files and a.out:
            saved = download_outputs(client, job_id, files, a.out)
        elif files:
            err("The job wrote %d output file(s); add --out DIR to download them." % len(files))
    except ApiError as exc:
        err("GCON error: %s" % exc.detail)
        return ACCESS if exc.status in (401, 403, 429) else NET
    except NetworkError as exc:
        err("Network problem: %s\nThe job may have been submitted. Re-run with --idempotency-key to get the same job back." % exc)
        return NET

    if a.json:
        print(json.dumps({"job": job, "receipt": rc, "spec_sha256": sha}, indent=2))
    else:
        print(summary(job, rc, sha))
    write_ci_outputs(job, rc, summary(job, rc, sha))
    if job.get("status") != "completed":
        return FAILED
    if not saved:
        err("Some output files could not be saved (see above).")
        return NET
    lvl = level_of(rc)
    if a.require_verified and lvl != "verified":
        err("Blocked: --require-verified and the verdict is %s." % (lvl or "missing"))
        return BLOCKED
    if lvl in {x.strip() for x in a.fail_on.split(",") if x.strip()}:
        err("Blocked: verdict is %s." % lvl)
        return BLOCKED
    return OK


def handle_submit_error(exc):
    code = exc.body.get("code") if isinstance(exc.body, dict) else None
    if exc.status == 409 and code == "duplicate_job":
        err("%s\nNothing was created. Add --rerun to run the same command again." % exc.detail)
        return SPEC
    if exc.status == 409 and isinstance(exc.body.get("workers_needed"), int):
        err("%s\nAdd a worker (Workers page, or POST /workers/leases) and run again." % exc.detail)
        return ACCESS
    if exc.status == 400 or exc.status == 422:
        err("GCON did not accept this job: %s Nothing was queued." % exc.detail)
        return SPEC
    if exc.status == 429:
        err("Rate or plan limit: %s (retry after %ss)" % (exc.detail, exc.retry_after or "?"))
        return ACCESS
    if exc.status in (401, 403):
        err("Authentication failed: %s" % exc.detail)
        return ACCESS
    err("GCON error: %s" % exc)
    return NET


def cmd_receipt(a):
    try:
        client = Client(base_url=a.url)
        target = a.id
        if target.startswith("job_"):
            job = client.job(target)
            target = job.get("receipt_id")
            if not target:
                err("That job has no receipt yet (status: %s)." % job.get("status"))
                return FAILED
        rc = client.receipt(target)
    except ApiError as exc:
        err("GCON error: %s" % exc.detail)
        return ACCESS if exc.status in (401, 403) else (FAILED if exc.status == 404 else NET)
    except NetworkError as exc:
        err("Network problem: %s" % exc)
        return NET
    print(json.dumps(rc, indent=2) if a.json else summary({"job_id": rc.get("job_id"), "status": rc.get("status")}, rc, "-"))
    return OK


def read_github_token():
    """The token, from $GCON_GITHUB_TOKEN or stdin (a hidden prompt when stdin is a terminal). Never from an argument,
    so it cannot end up in shell history or a process list."""
    token = os.environ.get(GITHUB_TOKEN_ENV)
    if not token:
        token = getpass.getpass("GitHub token (input is hidden): ") if sys.stdin.isatty() else sys.stdin.readline()
    return (token or "").strip()


def cmd_github_token(a):
    try:
        client = Client(base_url=a.url)
        if a.action == "set":
            token = read_github_token()
            if not token:
                err("No token given. Set $%s or pipe the token in on stdin. Nothing was saved." % GITHUB_TOKEN_ENV)
                return SPEC
            res = client.set_github_token(token)
            err("GitHub token saved. GCON can read it back to nobody; it is used only to fetch your repositories.")
        elif a.action == "delete":
            res = client.delete_github_token()
            err("GitHub token deleted.")
        else:
            res = client.github_token_status()
    except ApiError as exc:
        err("GCON error: %s" % exc.detail)
        return SPEC if exc.status in (400, 422) else (ACCESS if exc.status in (401, 403, 429) else NET)
    except NetworkError as exc:
        err("Network problem: %s" % exc)
        return NET
    if a.action == "status":
        print("GitHub token: %s%s" % ("saved" if res.get("configured") else "not saved",
                                       " (updated %s)" % res["updated_at"] if res.get("updated_at") else ""))
    return OK


def cmd_shadow(a):
    cmd = list(a.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        err("Give the command to run after --, for example: gcon shadow -- python eval.py")
        return SPEC
    return shadow_mod.run_shadow(cmd, lambda: Client(base_url=a.url), name=a.name, gpu=a.gpu,
                                 wait=a.wait, report_path=a.report, code=a.code)


def write_ci_outputs(job, rc, text):
    """GitHub Actions: step outputs and a job summary. Does nothing outside Actions."""
    out, summ = os.environ.get("GITHUB_OUTPUT"), os.environ.get("GITHUB_STEP_SUMMARY")
    try:
        if out:
            with open(out, "a", encoding="utf-8") as fh:
                fh.write("job_id=%s\nreceipt_id=%s\nverdict=%s\n" % (
                    job.get("job_id") or "", (rc or {}).get("receipt_id") or "", level_of(rc) or ""))
        if summ:
            with open(summ, "a", encoding="utf-8") as fh:
                fh.write("### GCON receipt\n```\n%s\n```\n" % text)
    except OSError:
        pass  # CI niceties must never fail the build


def parser():
    p = argparse.ArgumentParser(prog="gcon", description="Run a job on GCON and read its receipt.")
    p.add_argument("--version", action="version", version="gcon-cli " + __version__)
    p.add_argument("--url", help="GCON base URL (default: $GCON_URL or the hosted site)")
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp):
        sp.add_argument("-f", "--file", help="spec file (default: ./gcon.yaml)")
        sp.add_argument("--name", help="job name when no spec file is used")
        sp.add_argument("--gpu", action="store_true")
        sp.add_argument("--verify", type=int, metavar="N", help="replicate on N workers and compare")
        sp.add_argument("command", nargs="*", help="after --, the command to run (instead of a spec file)")

    r = sub.add_parser("run", help="submit a job, wait, print the receipt")
    common(r)
    r.add_argument("--code", metavar="DIR", help="the folder your command runs in (uploaded; required unless --dry-run or --github)")
    r.add_argument("--github", metavar="OWNER/REPO@REF", help="run a GitHub repository instead of uploading a folder: ref is a branch, a tag or a full commit SHA (private repositories need `gcon github-token set`)")
    r.add_argument("--include-repo-in-receipt", action="store_true", help="with --github: also put the repository's name in the signed receipt (the exact commit is always recorded; the name is left out unless you ask, because receipts are shared)")
    r.add_argument("--wheels", metavar="REQUIREMENTS", help="requirements file: its wheels are downloaded now and installed on the worker offline (needs --code)")
    r.add_argument("--wheels-python", default=bundle_mod.DEFAULT_PYTHON, help="Python version of the worker image (default: %(default)s)")
    r.add_argument("--wheels-platform", default=bundle_mod.DEFAULT_PLATFORM, help="platform of the worker (default: %(default)s)")
    r.add_argument("--out", metavar="DIR", help="download the files the job wrote to /gcon_io/outputs into DIR/<job id>/")
    r.add_argument("--no-wait", action="store_true")
    r.add_argument("--json", action="store_true")
    r.add_argument("--timeout", type=int, default=3600)
    r.add_argument("--fail-on", default=BAD_LEVELS, help="verdicts that make the exit code 2 (default: %(default)s)")
    r.add_argument("--require-verified", action="store_true", help="exit 2 unless the verdict is exactly 'verified'")
    r.add_argument("--rerun", action="store_true", help="run again even if the same command already ran")
    r.add_argument("--idempotency-key")
    r.add_argument("--dry-run", action="store_true", help="show the request and exit, no network")
    r.set_defaults(fn=cmd_run)

    c = sub.add_parser("check", help="validate a spec offline and print the request")
    common(c)
    c.set_defaults(fn=cmd_check)

    h = sub.add_parser("shadow", help="run your command as usual and compare against a GCON copy; exit code is always yours")
    h.add_argument("--name")
    h.add_argument("--gpu", action="store_true")
    h.add_argument("--code", metavar="DIR", help="the folder your command runs in; GCON's copy needs it (without it GCON refuses the copy and the result is not_comparable)")
    h.add_argument("--wait", type=int, default=600, help="seconds to wait for GCON after your command ends (0 = do not wait)")
    h.add_argument("--report", metavar="FILE", help="write a JSON report")
    h.add_argument("command", nargs="*", help="after --, your command")
    h.set_defaults(fn=cmd_shadow)

    g = sub.add_parser("github-token", help="save, check or delete your organization's GitHub token (write-only: it can never be read back)")
    g.add_argument("action", choices=["set", "status", "delete"], help="set reads the token from $GCON_GITHUB_TOKEN or stdin, never from an argument")
    g.set_defaults(fn=cmd_github_token)

    x = sub.add_parser("receipt", help="show a receipt by job id (job_...) or receipt id")
    x.add_argument("id")
    x.add_argument("--json", action="store_true")
    x.set_defaults(fn=cmd_receipt)
    return p


def main(argv=None):
    a = parser().parse_args(argv)
    try:
        return a.fn(a)
    except KeyboardInterrupt:
        err("Interrupted. A submitted job keeps running; use `gcon receipt <job id>` later.")
        return NET


if __name__ == "__main__":
    sys.exit(main())
