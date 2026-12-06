"""
AgentDaemon — the persistent process that runs on every worker
machine and communicates with the Coordinator's `GrpcTransport` over
gRPC/HTTP2/mTLS.

This wraps `gcon.execution.agent.GCONAgent` (the execution engine --
untouched, imported and used exactly as-is) with everything the
"persistent daemon" requirement asks for: automatic registration,
mutual authentication (its own client certificate), heartbeats,
automatic reconnect with exponential backoff, receiving job
submissions and cancellations, streaming logs, signing each of its
own job results with a per-node Ed25519 key before ever sending them
(`gcon.execution.worker_identity` -- real worker attestation, not the
still-present-but-unused `gcon.execution.receipt.ReceiptGenerator`/
`_upload_receipt`; see _run_job's comment for why that one stayed
disabled), and graceful shutdown.

Connection model: the daemon is the gRPC *client*. It dials the
coordinator and keeps the `Control` bidirectional stream open for its
entire lifetime, reconnecting (with backoff) whenever the connection
drops. See `grpc_transport.py`'s module docstring for why agents
dial out rather than the coordinator dialing in.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Optional

import grpc

from gcon.execution import code_bundle
from gcon.execution.agent import GCONAgent
from gcon.execution.docker_executor import job_io_path
from gcon.execution.receipt import ReceiptGenerator
from gcon.execution.worker_identity import (
    build_attestation_payload,
    ensure_node_keypair,
    sign_attestation,
)
from gcon.transport import tls
from gcon.transport.config import TransportConfig
from gcon.transport.idempotency import SequenceCounter
from gcon.transport.proto import gcon_transport_pb2 as pb
from gcon.transport.proto import gcon_transport_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)


_TLS_TRUST_FAILURE_MARKERS = (
    "certificate verify failed",
    "certificate signature failure",
    "unknown ca",
    "bad certificate",
    "handshake failed",
)


# What this worker reports at registration. A hosted-fleet worker must report at least
# registry.FLEET_MIN_WORKER_VERSION (the first version that can clean itself when asked); a test checks the two agree.
AGENT_VERSION = "1.1.0"


def _looks_like_tls_trust_failure(exc: BaseException) -> bool:
    text = str(exc).lower()
    return any(marker in text for marker in _TLS_TRUST_FAILURE_MARKERS)


class AgentDaemon:
    def __init__(
        self,
        node_id: str,
        coordinator_address: str,
        cert_dir: str,
        agent: Optional[GCONAgent] = None,
        hostname: Optional[str] = None,
        capabilities: Optional[Dict[str, str]] = None,
        config: Optional[TransportConfig] = None,
        sni_override: Optional[str] = None,
        enroll_token: Optional[str] = None,
        enroll_address: Optional[str] = None,
        enroll_insecure: bool = False,
    ):
        self.node_id = node_id
        self.coordinator_address = coordinator_address
        self.cert_dir = cert_dir
        self.agent = agent or GCONAgent(node_id=node_id)
        self.hostname = hostname or socket.gethostname()
        # Forces TLS SNI / hostname verification to a fixed name
        # (e.g. "bore.pub") regardless of what host we actually dial
        # -- needed when the coordinator sits behind a proxy whose
        # real hostname (e.g. Railway's "caboose.proxy.rlwy.net")
        # isn't in the server cert's SAN, but a name that IS in the
        # SAN (bore.pub/localhost) still reaches it at the TCP layer.
        # None (default) preserves the existing behavior of
        # verifying against whatever host we actually resolved.
        self.sni_override = sni_override
        # Shared bootstrap secret for first-boot self-enrollment (see
        # _ensure_enrolled). Only ever used once per worker -- after
        # a cert exists on disk it's never read again, so it's safe
        # to bake the same value into every worker's provisioning
        # image without that being a per-node secret.
        self.enroll_token = enroll_token
        # External host:port for the coordinator's plaintext enroll
        # port (see GrpcTransport.start()'s second server) -- NOT the
        # same as coordinator_address's port once behind something
        # like Railway's TCP proxy, where each exposed internal port
        # gets its own distinct external port/proxy. Falls back to
        # coordinator_address only for the simple case (no proxy in
        # front, internal port + 1 reachable directly).
        self.enroll_address = enroll_address or coordinator_address
        # Legacy: enroll over a plaintext channel (no CA needed, nothing
        # verified). Off by default; see _ensure_enrolled.
        self.enroll_insecure = enroll_insecure
        self.capabilities = {k: str(v) for k, v in (capabilities or {}).items()}
        self.config = config or TransportConfig.load(control_plane=None)

        self._stop = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix=f"job-{node_id}")
        self._hb_sequence = SequenceCounter()
        self._active_jobs: Dict[str, object] = {}
        self._run_thread: Optional[threading.Thread] = None

        # This node's own Ed25519 identity for signing its own job
        # results before they're ever sent anywhere -- see
        # gcon.execution.worker_identity's module docstring for why
        # this is a genuinely separate, per-node scheme from
        # ReceiptGenerator/KeyManager (still present, still unused --
        # see _run_job's comment). Generated once and persisted
        # alongside this node's mTLS cert in cert_dir; the private key
        # never leaves this object.
        self._ed25519_private_key, self._ed25519_public_key_pem = ensure_node_keypair(
            cert_dir, node_id
        )

    # ------------------------------------------------------------- control
    def start(self) -> None:
        """Start the daemon's connection loop in a background thread.
        Returns immediately; use `run_forever()` to block instead."""
        self._run_thread = threading.Thread(target=self.run_forever, daemon=True)
        self._run_thread.start()

    def run_forever(self) -> None:
        backoff = self.config.reconnect_initial_backoff_seconds
        while not self._stop.is_set():
            try:
                logger.info("Connecting to coordinator at %s ...", self.coordinator_address)
                self._connect_and_serve()
                backoff = self.config.reconnect_initial_backoff_seconds
            except Exception as exc:
                logger.exception(
                    "Lost connection to coordinator; reconnecting in %.1fs", backoff
                )
                if _looks_like_tls_trust_failure(exc):
                    logger.error(
                        "The TLS handshake with the coordinator failed on certificate "
                        "verification. If the coordinator was redeployed without persistent "
                        "storage, its certificate authority was recreated and this worker's "
                        "certificate is no longer trusted: delete the certificate files in %s "
                        "and run the join command again to enroll this worker anew.",
                        self.cert_dir,
                    )
                self._stop.wait(backoff)
                backoff = min(
                    backoff * self.config.reconnect_backoff_multiplier,
                    self.config.reconnect_max_backoff_seconds,
                )

    def stop(self, reason: str = "operator requested shutdown") -> None:
        """Graceful shutdown: stop accepting new jobs, let in-flight
        jobs finish (bounded by `graceful_shutdown_grace_seconds`),
        notify the coordinator, then tear down the connection."""
        logger.info("Graceful shutdown requested: %s", reason)
        self._shutdown_reason = reason
        self._stop.set()
        self._executor.shutdown(wait=True, cancel_futures=False)
        if self._run_thread is not None:
            self._run_thread.join(timeout=self.config.graceful_shutdown_grace_seconds)

    # ------------------------------------------------------------ session
    def _resolve_ipv4_target(self) -> tuple[str, str]:
        """
        Resolve `self.coordinator_address` to an IPv4 literal.

        gRPC's default (c-ares) resolver doesn't consult the local
        routing table, so in environments with a broken/absent IPv6
        route but a real AAAA record for the target (Colab, several
        container/sandbox setups, some corporate networks), it can
        get stuck retrying an unreachable IPv6 address indefinitely
        instead of falling through to a working IPv4 one.

        Returns (ipv4_target, original_host) so the caller can keep
        using `original_host` for TLS SNI / hostname verification --
        forcing IPv4 at the socket layer must not change what
        certificate identity we validate against.
        """
        host, _, port = self.coordinator_address.rpartition(":")
        if not host:
            # no ":" in the address -- nothing to split, leave as-is
            return self.coordinator_address, self.coordinator_address
        infos = socket.getaddrinfo(host, int(port), socket.AF_INET, socket.SOCK_STREAM)
        if not infos:
            raise OSError(f"No IPv4 address found for coordinator host '{host}'")
        ipv4 = infos[0][4][0]
        return f"{ipv4}:{port}", host

    def _ensure_enrolled(self) -> None:
        """
        First-boot self-enrollment: if this node has no cert on disk
        yet, generate a keypair + CSR locally, send it to the
        coordinator's unauthenticated Enroll RPC along with the
        shared bootstrap token, and write back the signed cert + CA
        cert it returns. No-ops immediately if a cert already exists
        (every boot after the first) -- so this is safe to call
        unconditionally on every startup, not just "first ever" ones.

        The coordinator's CA certificate (public, not a secret) must
        already be in the cert dir as ca.cert.pem, delivered with the
        join command from a channel the user already trusts (the
        customer website over HTTPS). Enrollment is then an ordinary
        server-verified TLS connection against that CA, so neither the
        token nor the certificate that comes back can be read or
        replaced by anyone on the network.

        Without a CA on disk this refuses to enroll rather than trust
        whoever answers -- unless `enroll_insecure` was set explicitly
        (legacy trust-on-first-use over plaintext, the old behaviour).
        """
        cert_path = os.path.join(self.cert_dir, f"agent-{self.node_id}.cert.pem")
        ca_cert_path = os.path.join(self.cert_dir, tls.CA_CERT_FILE)
        if os.path.exists(cert_path) and os.path.exists(ca_cert_path):
            return  # already enrolled from a previous boot -- nothing to do

        if not self.enroll_token:
            raise RuntimeError(
                f"No certificate found for node '{self.node_id}' in {self.cert_dir} "
                "and no enroll_token was provided -- pass --enroll-token / set "
                "GCON_ENROLL_TOKEN to self-enroll, or pre-provision a cert."
            )

        os.makedirs(self.cert_dir, exist_ok=True)
        if self.enroll_insecure:
            logger.warning(
                "\n" + "!" * 72 + "\n"
                "!! INSECURE ENROLLMENT -- LOCAL DEVELOPMENT ONLY\n"
                "!! The enroll token is sent in plaintext and the coordinator is NOT\n"
                "!! verified: anyone on the network path can read the token or hand\n"
                "!! this worker a certificate authority of their own.\n"
                "!! Never do this over the internet. Use the join command from the\n"
                "!! website (it carries the CA certificate) instead.\n"
                + "!" * 72
            )
            channel = grpc.insecure_channel(self.enroll_address)
        elif os.path.exists(ca_cert_path):
            with open(ca_cert_path, "rb") as f:
                trusted_ca = f.read()
            options = []
            sni_name = self.sni_override or self.enroll_address.rsplit(":", 1)[0]
            if sni_name:
                options.append(("grpc.ssl_target_name_override", sni_name))
            channel = grpc.secure_channel(
                self.enroll_address,
                grpc.ssl_channel_credentials(root_certificates=trusted_ca),
                options=options,
            )
        else:
            raise RuntimeError(
                f"Cannot enroll '{self.node_id}': the coordinator's CA certificate is not at "
                f"{ca_cert_path}. Enrollment is verified against it so the token and the "
                "certificate cannot be intercepted -- put the CA certificate there (the join "
                "command from the website does this), or pass --enroll-insecure to accept an "
                "unverified plaintext enrollment."
            )
        key_pem, csr_pem = tls.generate_agent_csr(self.node_id)

        logger.info("No cert on disk for '%s' -- self-enrolling with coordinator at %s ...",
                    self.node_id, self.enroll_address)
        try:
            stub = pb_grpc.AgentControlStub(channel)
            response = stub.Enroll(
                pb.EnrollRequest(
                    node_id=self.node_id, enroll_token=self.enroll_token, csr_pem=csr_pem,
                ),
                timeout=15,
            )
        finally:
            channel.close()

        if not response.accepted:
            raise RuntimeError(f"Enrollment rejected by coordinator: {response.reason}")

        key_path = os.path.join(self.cert_dir, f"agent-{self.node_id}.key.pem")
        with open(key_path, "wb") as f:
            f.write(key_pem)
        os.chmod(key_path, 0o600)
        with open(cert_path, "wb") as f:
            f.write(response.cert_pem)
        with open(ca_cert_path, "wb") as f:
            f.write(response.ca_cert_pem)
        logger.info("Enrolled '%s'; cert + CA saved to %s", self.node_id, self.cert_dir)

    def _connect_and_serve(self) -> None:
        self._ensure_enrolled()
        credentials = tls.load_agent_channel_credentials(self.cert_dir, self.node_id)
        try:
            target, original_host = self._resolve_ipv4_target()
        except OSError:
            logger.warning(
                "Could not resolve an IPv4 address for %s; falling back to "
                "letting gRPC's own resolver pick (may retry IPv6).",
                self.coordinator_address,
            )
            target, original_host = self.coordinator_address, None
        options = [
            ("grpc.keepalive_time_ms", 20000),
            ("grpc.keepalive_timeout_ms", 10000),
            ("grpc.keepalive_permit_without_calls", 1),
            ("grpc.max_send_message_length", self.config.grpc_max_message_bytes),
            ("grpc.max_receive_message_length", self.config.grpc_max_message_bytes),
        ]
        # sni_override wins when set (e.g. "bore.pub" for a coordinator
        # behind a proxy whose real hostname isn't in the cert's SAN);
        # otherwise fall back to the previous behavior of validating
        # against whatever host we actually resolved, so dialing an
        # IP literal doesn't silently change what cert identity we
        # check against.
        sni_name = self.sni_override or original_host
        if sni_name is not None:
            options.append(("grpc.ssl_target_name_override", sni_name))
        channel = grpc.secure_channel(target, credentials, options=options)
        try:
            stub = pb_grpc.AgentControlStub(channel)

            response = stub.Register(
                pb.RegisterRequest(
                    node_id=self.node_id,
                    hostname=self.hostname,
                    agent_version=AGENT_VERSION,
                    capabilities=self.capabilities,
                    ed25519_public_key_pem=self._ed25519_public_key_pem,
                ),
                timeout=15,
            )
            if not response.accepted:
                raise RuntimeError(f"Registration rejected by coordinator: {response.reason}")

            session_token = response.session_token
            heartbeat_interval = response.heartbeat_interval_seconds or int(
                self.config.heartbeat_interval_seconds
            )
            logger.info("Registered as node '%s'; heartbeat every %ss", self.node_id, heartbeat_interval)

            outbound: "queue.Queue[Optional[pb.AgentEnvelope]]" = queue.Queue()
            stream_stop = threading.Event()

            def request_generator():
                while not stream_stop.is_set() and not self._stop.is_set():
                    try:
                        env = outbound.get(timeout=0.5)
                    except queue.Empty:
                        continue
                    if env is None:
                        return
                    yield env

            hb_thread = threading.Thread(
                target=self._heartbeat_loop,
                args=(outbound, session_token, heartbeat_interval, stream_stop),
                daemon=True,
            )
            hb_thread.start()

            try:
                for coordinator_envelope in stub.Control(request_generator()):
                    self._handle_coordinator_envelope(
                        coordinator_envelope, outbound, session_token, stub
                    )
                    if self._stop.is_set():
                        outbound.put(
                            pb.AgentEnvelope(
                                node_id=self.node_id,
                                session_token=session_token,
                                shutdown_notice=pb.ShutdownNotice(
                                    reason=getattr(self, "_shutdown_reason", "shutdown")
                                ),
                            )
                        )
                        break
            finally:
                stream_stop.set()
                outbound.put(None)
                hb_thread.join(timeout=2)
        finally:
            channel.close()

    def _heartbeat_loop(self, outbound, session_token, interval, stop_event) -> None:
        while not stop_event.is_set() and not self._stop.is_set():
            status = "busy" if self._active_jobs else "idle"
            # Previously called self.agent.resource_snapshot(), guarded
            # by hasattr() -- that method was never implemented
            # anywhere in this codebase, so the guard always failed
            # silently and every real gRPC-connected agent has always
            # sent cpu_percent=0.0/memory_percent=0.0 in every
            # heartbeat, regardless of the node's actual load.
            # report_resources() (-> ResourceMonitor.collect()) is the
            # method that actually exists and returns real data,
            # including GPU now (see monitor.py) -- same call the
            # in-process/local coordinator path already uses.
            snapshot = self.agent.report_resources() if hasattr(self.agent, "report_resources") else {}
            outbound.put(
                pb.AgentEnvelope(
                    node_id=self.node_id,
                    session_token=session_token,
                    heartbeat=pb.Heartbeat(
                        sequence=self._hb_sequence.next(),
                        status=status,
                        cpu_percent=float(snapshot.get("cpu", 0.0)),
                        memory_percent=float(snapshot.get("memory", 0.0)),
                        running_jobs=len(self._active_jobs),
                        timestamp=_now_iso(),
                        gpu_name=str(snapshot.get("gpu_name") or ""),
                        gpu_memory_total=int(snapshot.get("gpu_memory_total", 0)),
                        gpu_memory_used=int(snapshot.get("gpu_memory_used", 0)),
                        gpu_utilization_percent=float(snapshot.get("gpu_utilization_percent", 0.0)),
                    ),
                )
            )
            stop_event.wait(interval)

    def _handle_coordinator_envelope(self, envelope, outbound, session_token, stub) -> None:
        kind = envelope.WhichOneof("payload")
        if kind == "job_assign":
            job = envelope.job_assign
            future = self._executor.submit(
                self._run_job, job, outbound, session_token, stub
            )
            self._active_jobs[job.job_id] = future
            # _run_job removes its own entry when it ends, but a very short job can end before the line above
            # runs, which would leave a stale entry (worker reports busy forever). This runs after the entry
            # exists, or immediately if the job is already over. It removes only this attempt's own entry: a
            # retry of the same job may already have registered a new one.
            def _forget(done, job_id=job.job_id):
                if self._active_jobs.get(job_id) is done:
                    self._active_jobs.pop(job_id, None)

            future.add_done_callback(_forget)
        elif kind == "job_cancel":
            job_id = envelope.job_cancel.job_id
            if job_id in self._active_jobs and hasattr(self.agent, "cancel"):
                self.agent.cancel()
        elif kind == "ping":
            pass  # keepalive; no response payload required
        elif kind == "sanitize":
            # A hosted worker's lease is over: remove what the customer's jobs left here, then say how it went.
            self._executor.submit(self._run_sanitize, envelope.sanitize.ref, outbound, session_token)

    def _run_sanitize(self, ref, outbound, session_token) -> None:
        from gcon.execution.sanitize import sanitize_host
        try:
            ok, detail = sanitize_host(
                docker_image=getattr(self.agent, "docker_image", None),
                running_jobs=len(self._active_jobs),
            )
        except Exception as exc:  # never claim clean because the clean-up itself blew up
            logger.exception("Host clean-up raised")
            ok, detail = False, f"clean-up raised {exc!r}"
        outbound.put(
            pb.AgentEnvelope(
                node_id=self.node_id,
                session_token=session_token,
                sanitize_result=pb.SanitizeResult(ref=ref, ok=ok, detail=detail[:500]),
            )
        )

    def _run_job(self, job_assign, outbound, session_token, stub) -> None:
        timeout = job_assign.timeout_seconds or None

        # metadata_json carries staged-job info ({"kind": "staged", "stages": {...}})
        # and/or the sha256 of the job's code bundle ({"code_bundle": "..."}) -- see JobAssign in
        # gcon_transport.proto. "resourced" jobs' `requires` never
        # reaches here at all: it's matched by the scheduler before a
        # node is even chosen, so the agent has no need to know about
        # it.
        stage_report_path = None
        job_metadata = {}
        if job_assign.metadata_json:
            try:
                job_metadata = json.loads(job_assign.metadata_json)
            except ValueError:
                job_metadata = {}
            if job_metadata.get("kind") == "staged":
                stage_report_path = job_io_path("stages", job_assign.job_id, ".jsonl")

        # usage_report_path applies to every job kind, not just staged
        # ones -- any job's subprocess (an AI-agent workload calling
        # an LLM, for instance) may want to self-report usage, so this
        # is generated unconditionally rather than gated on
        # metadata_json/kind the way stage_report_path is above. This
        # was previously never derived at all on this path, which
        # meant GCONAgent.execute_job's usage_report_path parameter
        # was permanently unreachable for every job run over gRPC too.
        usage_report_path = job_io_path("usage", job_assign.job_id, ".json")

        # A job submitted with a code bundle: the worker pulls it from the coordinator (never from anywhere else,
        # and never with a GitHub token) and checks it against the hash it was assigned before unpacking anything.
        bundle_hash = job_metadata.get("code_bundle") if isinstance(job_metadata, dict) else None
        bundle_path = None
        output_notes = []
        try:
            extra = {}
            if bundle_hash:
                bundle_path = self._pull_code_bundle(job_assign, session_token, stub, bundle_hash)
                extra = {
                    "code_bundle_path": bundle_path,
                    "on_outputs": lambda outputs_dir: output_notes.extend(
                        self._upload_outputs(job_assign, session_token, stub, outputs_dir)
                    ),
                }
            result = self.agent.execute_job(
                job_assign.job_id,
                job_assign.command,
                timeout=timeout,
                stage_report_path=stage_report_path,
                usage_report_path=usage_report_path,
                **extra,
            )
            if output_notes:
                result["stderr"] = (result.get("stderr") or "") + "".join(f"gcon: {n}\n" for n in output_notes)
        except Exception as exc:  # the execution engine is untouched and may itself
            # raise rather than return an error dict for unexpected failures;
            # the transport layer must still report *something* back so the
            # coordinator's dispatch doesn't hang until JobDispatchTimeoutError.
            logger.exception("Job '%s' raised during execution", job_assign.job_id)
            result = {
                "job_id": job_assign.job_id,
                "status": "error",
                "error": str(exc),
                "stdout": "",
                "stderr": "",
                "timestamp": _now_iso(),
            }
        finally:
            self._active_jobs.pop(job_assign.job_id, None)
            if bundle_path:
                try:
                    os.unlink(bundle_path)
                except OSError:
                    pass

        self._report_result(job_assign, result, outbound, session_token)
        self._stream_logs(job_assign, result, session_token, stub)
        # _upload_receipt() intentionally not called here anymore.
        # It independently built and uploaded a second, Ed25519-signed
        # receipt (ReceiptGenerator.generate) for every job -- separate
        # from, and incompatible with, the HMAC receipt the coordinator
        # already creates and signs itself the moment _report_result()
        # above lands (GCONCoordinator._run_job -> ExecutionVerifier.
        # create_receipt). The coordinator's verifier could never check
        # this one (different scheme, signature nested one level up
        # from where validate_proof() looks), and because it was the
        # only receipt ever persisted to the control-plane DB, it
        # silently overwrote the correct in-memory receipt on every
        # coordinator restart -- the cause of every receipt showing
        # "Unverified" / "Proof missing signature" in the dashboard.
        # _upload_receipt()/ReceiptGenerator are left in place (still
        # covered by tests) in case a real per-agent asymmetric-signing
        # design replaces the coordinator-side scheme later.

    _TRANSFER_CHUNK_BYTES = 1024 * 1024

    def _pull_code_bundle(self, job_assign, session_token, stub, bundle_hash) -> str:
        """Fetch the job's code bundle into a private temporary file and return its path. Raises if the bytes do
        not hash to `bundle_hash` or are over the size limit; the file is deleted in that case."""
        import tempfile

        fd, path = tempfile.mkstemp(prefix="bundle-", suffix=".zip")
        digest, size, limit = hashlib.sha256(), 0, code_bundle.max_bundle_bytes()
        try:
            with os.fdopen(fd, "wb") as out:
                request = pb.CodeBundleRequest(
                    node_id=self.node_id, session_token=session_token,
                    job_id=job_assign.job_id, bundle_hash=bundle_hash,
                )
                for chunk in stub.PullCodeBundle(request, timeout=300):
                    size += len(chunk.data)
                    if size > limit:
                        raise code_bundle.BundleError(f"The code bundle is larger than the limit of {limit} bytes.")
                    digest.update(chunk.data)
                    out.write(chunk.data)
            if digest.hexdigest() != bundle_hash:
                raise code_bundle.BundleError("The code bundle's hash does not match the one this job was assigned.")
            return path
        except BaseException:
            try:
                os.unlink(path)
            except OSError:
                pass
            raise

    def _upload_outputs(self, job_assign, session_token, stub, outputs_dir) -> list:
        """Send the files the job left in `outputs_dir` to the coordinator. Returns notes (strings) about anything
        that was not sent; never raises, because the job itself already ran. Symbolic links and anything that is
        not a plain file are skipped: the directory was written by the job, so a link in it could point at any
        file on this worker."""
        import stat as _stat
        from gcon.cluster import code_store

        notes, files, total = [], [], 0
        max_files, max_bytes = code_store.max_output_files(), code_store.max_output_bytes()
        for root, dirs, names in os.walk(outputs_dir, followlinks=False):
            dirs.sort()
            for name in sorted(names):
                full = os.path.join(root, name)
                rel = os.path.relpath(full, outputs_dir).replace(os.sep, "/")
                try:
                    st = os.lstat(full)
                except OSError:
                    continue
                if not _stat.S_ISREG(st.st_mode):
                    notes.append(f"output '{rel}' is not a plain file and was not uploaded")
                elif len(files) >= max_files or total + st.st_size > max_bytes:
                    notes.append(f"output '{rel}' was not uploaded: over the output limit")
                else:
                    files.append((rel, full))
                    total += st.st_size
        if not files:
            return notes

        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)

        def chunks():
            for rel, full in files:
                fd = os.open(full, flags)
                with os.fdopen(fd, "rb") as fh:
                    block = fh.read(self._TRANSFER_CHUNK_BYTES)
                    while True:
                        following = fh.read(self._TRANSFER_CHUNK_BYTES)
                        yield pb.OutputChunk(
                            node_id=self.node_id, session_token=session_token, job_id=job_assign.job_id,
                            attempt_id=job_assign.attempt_id, path=rel, data=block, end_of_file=not following,
                        )
                        if not following:
                            break
                        block = following

        try:
            ack = stub.UploadOutputs(chunks(), timeout=300)
            if not ack.accepted:
                notes.append(f"output files were not stored: {ack.reason}")
        except (grpc.RpcError, OSError) as exc:
            logger.exception("Failed to upload outputs for job '%s'", job_assign.job_id)
            notes.append(f"output files could not be uploaded ({exc.__class__.__name__})")
        return notes

    def _report_result(self, job_assign, result, outbound, session_token) -> None:
        import json as _json

        metrics = result.get("metrics") if isinstance(result.get("metrics"), dict) else {}
        # Fold in stage checkpoints (staged jobs only -- see _run_job).
        # No new proto field needed: metrics_json is already a generic
        # JSON bag, so this rides along with gpu_name/cpu_percent/etc.
        # without touching the wire schema.
        if result.get("stages"):
            metrics = dict(metrics)
            metrics["stages"] = result["stages"]

        status = str(result.get("status", "unknown"))
        stdout = str(result.get("stdout", "") or "")
        timestamp = str(result.get("timestamp", _now_iso()))
        # Signed before this message is ever put on the wire -- see
        # gcon.execution.worker_identity's module docstring. job_spec_hash
        # is computed from job_assign.command, i.e. what THIS node was
        # actually told to run (from its own JobAssign, not whatever the
        # coordinator might claim later); output_hash is this node's own
        # attestation of its own stdout, matching (but computed
        # independently of) what the coordinator separately hashes from
        # the same bytes once this result arrives.
        # Which image the job ran in (docker backend): only taken if it was recorded for THIS job.
        ran_in = getattr(self.agent, "last_image", None) or {}
        if ran_in.get("job_id") != job_assign.job_id:
            ran_in = {}
        attestation_payload = build_attestation_payload(
            job_id=job_assign.job_id,
            attempt_id=job_assign.attempt_id,
            node_id=self.node_id,
            job_spec_hash=hashlib.sha256(job_assign.command.encode()).hexdigest(),
            output_hash=hashlib.sha256(stdout.encode()).hexdigest(),
            status=status,
            timestamp=timestamp,
            # How THIS node actually ran the job (container or raw host
            # subprocess) -- signed along with the rest, so a receipt says
            # so in the node's own words. See build_attestation_payload.
            execution_backend=getattr(self.agent, "execution_backend", None),
            image=(ran_in.get("image") or None) and str(ran_in["image"])[:200],
            image_id=ran_in.get("image_id") or None,
        )
        attestation_signature = sign_attestation(self._ed25519_private_key, attestation_payload)

        outbound.put(
            pb.AgentEnvelope(
                node_id=self.node_id,
                session_token=session_token,
                job_result=pb.JobResult(
                    job_id=job_assign.job_id,
                    request_message_id=job_assign.request_message_id,
                    status=status,
                    return_code=int(result.get("return_code", 0) or 0),
                    runtime_seconds=float(result.get("runtime_seconds", 0.0) or 0.0),
                    stdout=stdout,
                    stderr=str(result.get("stderr", "") or ""),
                    error=str(result.get("error", "") or ""),
                    metrics_json=_json.dumps(metrics),
                    timestamp=timestamp,
                    worker_attestation_payload_json=_json.dumps(attestation_payload, sort_keys=True),
                    worker_attestation_signature=attestation_signature,
                ),
            )
        )

    def _stream_logs(self, job_assign, result, session_token, stub) -> None:
        """
        Streams the job's captured stdout/stderr to the coordinator's
        `StreamLogs` RPC. `GCONAgent.execute_job` (execution engine,
        untouched) returns output synchronously once the job has
        finished rather than yielding it incrementally, so this
        replays it as a sequence of line-chunks over the same
        client-streaming RPC a truly-incremental agent would use --
        the transport contract (idempotent, sequenced, resumable log
        chunks) is exercised either way.
        """

        def chunks():
            sequence = 0
            for stream_name, text in (("stdout", result.get("stdout") or ""),
                                       ("stderr", result.get("stderr") or "")):
                for line in text.splitlines() or [""]:
                    if line == "" and text == "":
                        continue
                    sequence += 1
                    yield pb.LogChunk(
                        node_id=self.node_id,
                        session_token=session_token,
                        job_id=job_assign.job_id,
                        attempt_id=job_assign.attempt_id,
                        stream=stream_name,
                        sequence=sequence,
                        content=line,
                    )

        chunk_list = list(chunks())
        if not chunk_list:
            return
        try:
            stub.StreamLogs(iter(chunk_list), timeout=30)
        except grpc.RpcError:
            logger.exception("Failed to stream logs for job '%s'", job_assign.job_id)

    def _upload_receipt(self, job_assign, result, session_token, stub) -> None:
        import json as _json

        try:
            receipt = ReceiptGenerator.generate(result)
        except Exception:
            logger.exception("Failed to generate receipt for job '%s'", job_assign.job_id)
            return
        try:
            stub.UploadReceipt(
                pb.ReceiptUpload(
                    node_id=self.node_id,
                    session_token=session_token,
                    job_id=job_assign.job_id,
                    attempt_id=job_assign.attempt_id,
                    receipt_hash=receipt["receipt_hash"],
                    signature=receipt.get("signature", ""),
                    payload_json=_json.dumps(receipt),
                ),
                timeout=15,
            )
        except grpc.RpcError:
            logger.exception("Failed to upload receipt for job '%s'", job_assign.job_id)


def _now_iso() -> str:
    from datetime import datetime, UTC

    return datetime.now(UTC).isoformat()
