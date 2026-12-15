"""Shadow mode: run YOUR command locally exactly as before, and let GCON run a copy on the side.

The local command's exit code is always the exit code of `gcon shadow`. Nothing GCON does (errors,
timeouts, a disputed verdict) can change it. The only output added is a short report on stderr.
GCON hashes the job's stdout (output_hash = sha256 of stdout), so that is what is compared.
"""
import hashlib
import json
import shlex
import subprocess
import sys
import threading
import time

from .client import ApiError, NetworkError
from .spec import NAME_RE, build_payload

GCON_STDOUT_CAP = 5 * 1024 * 1024  # GCON truncates a job's stdout beyond this, so a comparison would be meaningless


def _submit(client, payload, key, box, code_dir=None):
    try:
        body = dict(payload)
        body["confirm_rerun"] = True  # a shadow run is a deliberate repeat of a command
        if code_dir:
            # GCON runs only work that comes with its code: send the folder the local command runs in.
            from . import bundle
            zipped, _files = bundle.build(code_dir)
            body["code_bundle"] = client.upload_code(zipped)["code_bundle"]
        box["job_id"] = client.submit(body, key).get("job_id")
    except (ApiError, NetworkError) as exc:
        box["error"] = str(getattr(exc, "detail", exc))
    except Exception as exc:  # never let the shadow side raise into the real run
        box["error"] = "unexpected error: %s" % exc


def _wait(client, job_id, timeout):
    end, delay = time.time() + timeout, 2.0
    while True:
        job = client.job(job_id)
        if job.get("status") in ("completed", "failed", "cancelled"):
            return job
        if time.time() > end:
            return None
        time.sleep(delay)
        delay = min(delay * 1.3, 6.0)


def compare(local_stdout, job, receipt):
    """Return (result, reason). result is matched | differs | not_comparable."""
    if job is None:
        return "not_comparable", "GCON had not finished within the wait time."
    if job.get("status") != "completed":
        return "not_comparable", "GCON's copy ended as '%s', so it says nothing about your result." % job.get("status")
    if not receipt or not receipt.get("output_hash"):
        return "not_comparable", "GCON returned no output hash."
    if len(local_stdout) > GCON_STDOUT_CAP:
        return "not_comparable", "Output is larger than GCON's stdout cap, so GCON's hash covers only a truncated copy."
    try:
        local_stdout.decode("utf-8")
    except UnicodeDecodeError:
        return "not_comparable", "Local output is not valid UTF-8 text, which GCON hashes as text."
    if hashlib.sha256(local_stdout).hexdigest() == receipt["output_hash"]:
        return "matched", "stdout is byte-for-byte identical."
    return "differs", ("stdout differs. That can be legitimate: timestamps, absolute paths, randomness, "
                       "or a different environment in GCON's container.")


def run_shadow(cmd_args, client_factory, name=None, gpu=False, wait=600, report_path=None, err=sys.stderr, code=None):
    """Returns the local command's exit code, always."""
    command = shlex.join(cmd_args)
    spec = {"name": name or "shadow-" + time.strftime("%Y%m%d-%H%M%S"), "command": command}
    if gpu:
        spec["resources"] = {"gpu": True}
    box, thread, client = {}, None, None
    try:
        if not NAME_RE.match(spec["name"]):
            raise ValueError("bad --name")
        payload = build_payload(spec)
        client = client_factory()
        key = "shadow-" + hashlib.sha256((command + str(time.time())).encode()).hexdigest()[:36]
        thread = threading.Thread(target=_submit, args=(client, payload, key, box, code), daemon=True)
        thread.start()
    except Exception as exc:  # shadow is best effort
        box["error"] = str(exc)

    # The real run: stdin and stderr untouched, stdout streamed live and also captured.
    captured = bytearray()
    try:
        proc = subprocess.Popen(cmd_args, stdout=subprocess.PIPE)
    except OSError as exc:
        print("gcon shadow: cannot start %r: %s" % (cmd_args[0], exc), file=err)
        return 127
    out = getattr(sys.stdout, "buffer", None)
    for chunk in iter(lambda: proc.stdout.read1(65536), b""):
        captured.extend(chunk)
        if out is not None:
            out.write(chunk)
            out.flush()
        else:
            sys.stdout.write(chunk.decode("utf-8", "replace"))
            sys.stdout.flush()
    proc.stdout.close()
    code = proc.wait()

    report = {"local_exit_code": code, "local_stdout_sha256": hashlib.sha256(bytes(captured)).hexdigest(),
              "gcon_job_id": None, "gcon_status": None, "gcon_output_hash": None, "gcon_verdict": None}
    if thread is not None:
        thread.join(timeout=60)
    if box.get("error") or not box.get("job_id"):
        report.update(result="not_comparable", reason="GCON did not accept the shadow job: %s" % box.get("error", "no job id (still submitting)"))
    else:
        report["gcon_job_id"] = box["job_id"]
        job = receipt = None
        try:
            job = _wait(client, box["job_id"], wait) if wait > 0 else None
            if job and job.get("status") == "completed" and job.get("receipt_id"):
                receipt = client.receipt(job["receipt_id"])
        except Exception as exc:
            report["note"] = "lookup problem: %s" % exc
        report["gcon_status"] = (job or {}).get("status")
        report["gcon_output_hash"] = (receipt or {}).get("output_hash")
        report["gcon_verdict"] = ((receipt or {}).get("assurance") or {}).get("level")
        result, reason = compare(bytes(captured), job, receipt)
        if wait <= 0:
            reason = "Not waiting for GCON (--wait 0). Check `gcon receipt %s` later." % box["job_id"]
        report.update(result=result, reason=reason)

    print("[gcon shadow] %s: %s" % (report["result"], report["reason"]), file=err)
    if report["gcon_job_id"]:
        print("[gcon shadow] job %s  verdict %s" % (report["gcon_job_id"], report["gcon_verdict"] or "-"), file=err)
    if report_path:
        try:
            with open(report_path, "w", encoding="utf-8") as fh:
                json.dump(report, fh, indent=2)
        except OSError as exc:
            print("[gcon shadow] could not write report: %s" % exc, file=err)
    return code
