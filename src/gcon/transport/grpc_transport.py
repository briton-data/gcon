"""
GrpcTransport — the real, network `Transport` implementation.

Runs a gRPC server (`AgentControlServicer`) that agent daemons
(`gcon.transport.agent_daemon.AgentDaemon`) connect to. Implements the
`Transport` interface so `CommunicationManager` can be constructed
with `CommunicationManager(transport=GrpcTransport(...))` and behave
identically, from the coordinator's point of view, to
`LocalTransport` -- `send_job` still blocks and returns
`{"status": "success", "result": {...}}`, `cancel_job` still returns
a bool, etc. The network round trip, mutual-TLS authentication,
heartbeats, reconnect tolerance, and idempotent message processing
are all internal to this class.

Concurrency model
-------------------
Each connected agent has one `NodeSession`: an outbound queue of
`CoordinatorEnvelope` messages (job assignments, cancellations,
pings) and a table of `threading.Event`s that `send_job` blocks on,
keyed by the idempotency `request_message_id` of the dispatch. The
`Control` RPC handler runs two loops concurrently for the lifetime of
one agent's stream: a reader loop (a background thread) that consumes
inbound `AgentEnvelope`s (heartbeats, job results, shutdown notices)
and a writer loop (the RPC handler itself, as a generator) that
drains the outbound queue and yields envelopes to the client. This is
the standard gRPC bidi-streaming pattern; it's what lets the
coordinator *push* a job assignment down a connection the agent
itself opened, without polling.
"""

from __future__ import annotations

import collections
import ipaddress
import logging
import os
import queue
import secrets
import threading
import time
import uuid
from concurrent import futures
from datetime import datetime, UTC
from typing import Any, Dict, List, Optional, Callable
from urllib.parse import unquote

import grpc

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.x509.oid import NameOID

from gcon.persistence.control_plane import ControlPlane
from gcon.transport import tls
from gcon.transport import tls_rotation
from gcon.transport.config import TransportConfig
from gcon.transport.errors import (
    JobDispatchTimeoutError,
    NodeUnauthenticatedError,
    NodeUnavailableError,
)
from gcon.transport.idempotency import new_message_id
from gcon.transport.interfaces import Transport
from gcon.transport.proto import gcon_transport_pb2 as pb
from gcon.transport.proto import gcon_transport_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)

# The one shared bootstrap secret every worker's provisioning image
# carries identically -- proves "allowed to enroll something", not
# a per-node identity (the CSR's keypair is that). Rotate by
# changing this env var + redeploying; already-enrolled workers are
# unaffected since they never present this again after Enroll.
def _enroll_token() -> str:
    """Read live rather than a module-level constant -- the exact
    same test-isolation bug class as management_layer.py's
    BOOTSTRAP_OWNER_EMAIL/NAME (see that fix's comment for the full
    story): a module-level `_ENROLL_TOKEN = os.environ.get(...)`
    resolved once at first import of this module would silently
    freeze to whatever was in the environment at that moment for the
    rest of the process -- including start()'s decision of whether
    to open the plaintext enroll port at all, which made it
    effectively impossible to test the self-enrollment path in a
    process where grpc_transport had already been imported (by any
    other fixture/module) before a test tried to set
    GCON_ENROLL_TOKEN. Also drops the "TEMP debug line -- remove once
    confirmed fixed" logging that was living here as leftover
    debugging cruft; it never actually got removed after whatever it
    was diagnosing was resolved.
    """
    return os.environ.get("GCON_ENROLL_TOKEN", "")


def _legacy_token_unusable():
    """None while the single shared GCON_ENROLL_TOKEN may still enroll a worker; otherwise the reason it may not.

    That token has no organization and, by itself, never expires. GCON_ENROLL_TOKEN_EXPIRES_AT (ISO 8601; a value with no
    time zone is read as UTC) gives it an end: after that moment it enrolls nothing, while the environment variable
    still opens the enroll port, which per-organization and fleet tokens need. Unset, behaviour is as it always was. A
    value that cannot be read is treated as already expired, because the safe mistake for a credential is to stop
    accepting it."""
    raw = os.environ.get("GCON_ENROLL_TOKEN_EXPIRES_AT", "").strip()
    if not raw:
        return None
    try:
        when = datetime.fromisoformat(raw)
    except ValueError:
        logger.error("GCON_ENROLL_TOKEN_EXPIRES_AT=%r is not an ISO 8601 date; the shared enroll token is refused until it is fixed", raw)
        return "the shared enroll token is switched off (its expiry setting is unreadable); use a per-organization enroll token"
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    if datetime.now(UTC) >= when:
        return "the shared enroll token has expired; use a per-organization enroll token"
    return None


def _enroll_plaintext_allowed() -> bool:
    """
    GCON_ENROLL_INSECURE=1 serves the enroll port WITHOUT TLS, the way it
    always used to. Off by default: over plaintext the token is readable on
    the network and a man in the middle can hand the worker a CA of their
    own, which the worker would then trust as the coordinator. Kept only so
    an existing dev/single-tenant setup can opt back in explicitly.
    """
    return os.environ.get("GCON_ENROLL_INSECURE", "").strip().lower() in ("1", "true", "yes", "on")


def _peer_common_name(context: grpc.ServicerContext) -> Optional[str]:
    """Extract the client certificate's Common Name from an mTLS peer
    connection -- this is the agent's authenticated identity, as
    verified by the TLS handshake itself (not something the agent
    merely claims in a message field)."""
    auth_context = context.auth_context() or {}
    names = auth_context.get("x509_common_name")
    if not names:
        return None
    value = names[0]
    return value.decode("utf-8") if isinstance(value, bytes) else value


def _peer_org_id(context: grpc.ServicerContext) -> Optional[str]:
    """Extract the client certificate's Organizational Unit (OU) --
    where org_id is burned in at signing time, see tls.py's
    sign_agent_csr -- as the TLS-authenticated org identity for this
    connection. Unlike _peer_common_name, gRPC's auth_context()
    doesn't expose OU directly (it only surfaces
    "x509_common_name"), so this parses the full peer certificate
    from "x509_pem_cert", mirroring the existing revocation-check
    pattern in Register() below. Returns None for certs signed
    before org-scoped enrollment existed (no OU present) or any
    parse failure -- callers must treat None as "no attested org,"
    never as "org confirmed empty."""
    auth_context = context.auth_context() or {}
    cert_der = auth_context.get("x509_pem_cert")
    if not cert_der:
        return None
    try:
        pem_bytes = cert_der[0]
        if isinstance(pem_bytes, str):
            pem_bytes = pem_bytes.encode()
        cert = x509.load_pem_x509_certificate(pem_bytes)
        ou_attrs = cert.subject.get_attributes_for_oid(NameOID.ORGANIZATIONAL_UNIT_NAME)
        return ou_attrs[0].value if ou_attrs else None
    except Exception as e:
        logger.warning("failed to parse peer cert for org_id: %r", e)
        return None


def _peer_address(context: grpc.ServicerContext) -> Optional[str]:
    """Extract just the remote IP (no "ipv4:"/"ipv6:" scheme prefix,
    no port) from context.peer(), which gRPC formats as
    "ipv4:203.0.113.5:54321" or "ipv6:[2001:db8::1]:54321". This is
    the real TCP peer address of whoever dialed in -- the same trust
    boundary as request.client.host in web_server.py's
    _client_ip_from_request, and for the same reason: a connecting
    node cannot spoof its own source address the way it could a
    self-reported "hostname" or "address" field in the request body.
    Returns None if context.peer() is missing or in an unexpected
    format, rather than guessing.
    """
    peer = context.peer()
    if not peer:
        return None

    candidate = None
    if peer.startswith("ipv6:"):
        # "ipv6:[2001:db8::1]:54321" -> "2001:db8::1" on Linux/macOS.
        # On Windows, gRPC's Python implementation percent-encodes the
        # brackets instead: "ipv6:%5B::1%5D:10250" (%5B/%5D = [/]) --
        # confirmed on a real Windows run, where the unencoded-only
        # check below silently fell through and returned the whole
        # garbled "%5B::1%5D:10250" string as if it were an IP. unquote()
        # is a harmless no-op on the already-literal Linux/macOS form.
        rest = unquote(peer[len("ipv6:"):])
        candidate = rest[1:rest.index("]")] if rest.startswith("[") and "]" in rest else rest
    elif peer.startswith("ipv4:"):
        # "ipv4:203.0.113.5:54321" -> "203.0.113.5"
        rest = peer[len("ipv4:"):]
        candidate = rest.rsplit(":", 1)[0] if ":" in rest else rest

    if candidate is not None:
        # Whatever was cut out must actually BE an address. This value is stored in the audit trail and keys the
        # enroll throttle, so a half-parsed string is worse than none.
        try:
            ipaddress.ip_address(candidate)
        except ValueError:
            return None
        return candidate

    # Unix socket or another scheme gRPC may report locally
    # ("unix:/tmp/gcon.sock") -- not a routable address, so don't
    # try to parse a host/port out of it.
    return None


class _PendingResult:
    def __init__(self):
        self.event = threading.Event()
        self.envelope: Optional[pb.JobResult] = None
        # True when the waiter was released because the node's session
        # closed (worker disconnected / was removed), rather than because a
        # result arrived or the wait ran out. send_job uses it to report
        # "worker lost" instead of "timed out" -- see NodeSession.close().
        self.session_closed = False


class NodeSession:
    """Live connection state for one registered node. Not durable --
    this is exactly the "process, not currently durable across a
    restart" state `gcon.storage.database` already called out;
    durable facts about the node itself live in `ControlPlane.nodes`.
    """

    def __init__(self, node_id: str, session_token: str):
        self.node_id = node_id
        self.session_token = session_token
        self.outbound: "queue.Queue[Optional[pb.CoordinatorEnvelope]]" = queue.Queue()
        self.connected = threading.Event()
        self.pending_results: Dict[str, _PendingResult] = {}
        self._lock = threading.RLock()

    def register_waiter(self, request_message_id: str) -> _PendingResult:
        pending = _PendingResult()
        with self._lock:
            self.pending_results[request_message_id] = pending
        return pending

    def resolve(self, request_message_id: str, envelope: pb.JobResult) -> bool:
        with self._lock:
            pending = self.pending_results.pop(request_message_id, None)
        if pending is None:
            return False
        pending.envelope = envelope
        pending.event.set()
        return True

    def send(self, envelope: pb.CoordinatorEnvelope) -> None:
        self.outbound.put(envelope)

    def close(self) -> None:
        self.connected.clear()
        self.outbound.put(None)
        with self._lock:
            for pending in self.pending_results.values():
                pending.session_closed = True
                pending.event.set()
            self.pending_results.clear()


class _EnrollThrottle:
    """Sliding one-minute window of Enroll attempts, per source address and overall.

    The enroll port takes no client certificate, so anyone who can reach it can call it. Without a limit
    each refused attempt still costs a database write (the audit row) and a thread from a small pool.
    Memory is bounded: idle sources are dropped once the table grows. A limit of 0 turns that limit off.
    """

    _WINDOW_SECONDS = 60.0
    _MAX_SOURCES = 5000

    def __init__(self, per_source: int, overall: int):
        self.per_source = per_source
        self.overall = overall
        self._by_source: Dict[str, "collections.deque[float]"] = {}
        self._all: "collections.deque[float]" = collections.deque()
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls) -> "_EnrollThrottle":
        def _read(name: str, default: int) -> int:
            try:
                return max(0, int(os.environ.get(name, default)))
            except ValueError:
                return default
        return cls(_read("GCON_ENROLL_RATE_PER_SOURCE", 60), _read("GCON_ENROLL_RATE_OVERALL", 1200))

    def allow(self, source: Optional[str]) -> bool:
        now = time.monotonic()
        cutoff = now - self._WINDOW_SECONDS
        key = source or "unknown"
        with self._lock:
            while self._all and self._all[0] < cutoff:
                self._all.popleft()
            if self.overall and len(self._all) >= self.overall:
                return False
            hits = self._by_source.get(key)
            if hits is None:
                if len(self._by_source) >= self._MAX_SOURCES:
                    for k in [k for k, d in self._by_source.items() if not d or d[-1] < cutoff]:
                        del self._by_source[k]
                hits = self._by_source[key] = collections.deque()
            while hits and hits[0] < cutoff:
                hits.popleft()
            if self.per_source and len(hits) >= self.per_source:
                return False
            hits.append(now)
            self._all.append(now)
            return True


class AgentControlServicer(pb_grpc.AgentControlServicer):
    def __init__(
        self,
        control_plane: ControlPlane,
        config: TransportConfig,
        on_heartbeat: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        on_node_disconnected: Optional[Callable[[str], None]] = None,
        on_node_registered=None,
    ):
        self.control_plane = control_plane
        self.config = config
        self.on_heartbeat = on_heartbeat
        self.on_node_disconnected = on_node_disconnected
        self.on_node_registered = on_node_registered
        # org_id -> the most workers its plan allows (0 = no limit). Set by the coordinator wiring; None = no cap.
        self.org_worker_cap_resolver = None
        # callable(node_id, ref, ok, detail): a hosted worker's answer to a clean-up request (see
        # cluster/worker_leases.py). Set by the coordinator wiring.
        self.on_sanitize_result = None
        # CodeBundleStore / OutputStore (cluster/code_store.py): where a job's code bundle is read from and its
        # output files are kept. Set by the coordinator wiring; None means this coordinator serves neither.
        self.code_store = None
        self.output_store = None
        self._sessions: Dict[str, NodeSession] = {}
        self._lock = threading.RLock()
        self._enroll_throttle = _EnrollThrottle.from_env()

    # -------------------------------------------------------- registration
    def Register(self, request, context):
        peer_cn = _peer_common_name(context)
        if peer_cn is None:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "no client certificate presented")
        if peer_cn != request.node_id:
            # Mutual authentication: the TLS-verified certificate identity
            # must match the node_id the agent claims in-band. A node
            # cannot register as an identity it doesn't hold a certificate
            # for.
            context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f"certificate identity '{peer_cn}' does not match claimed node_id "
                f"'{request.node_id}'",
            )
        # Application-level revocation check: the TLS handshake itself
        # only proves this certificate chains to a CA we (still) trust,
        # not that it hasn't since been individually revoked -- gRPC's
        # Python SSL credentials have no CRL/OCSP support, so a revoked
        # cert would otherwise keep authenticating successfully right
        # up until the CA that signed it is itself rotated out of the
        # trust bundle (a much coarser, slower control). See
        # gcon.transport.tls_rotation.revoke_node_cert.
        cert_der = context.auth_context().get("x509_pem_cert")
        if cert_der and self.config is not None:
            revoked = False
            try:
                pem_bytes = cert_der[0]
                if isinstance(pem_bytes, str):
                    pem_bytes = pem_bytes.encode()
                fingerprint = x509.load_pem_x509_certificate(pem_bytes).fingerprint(hashes.SHA256()).hex()
                revoked = tls_rotation.is_fingerprint_revoked(self.config.tls_cert_dir, fingerprint)
            except Exception as e:
                # Fail open on a revocation-check bug/misconfiguration --
                # this is a defense-in-depth check on top of mTLS, not
                # the only auth this RPC has; a bug here shouldn't turn
                # into every legitimate node being unable to register.
                # Deliberately outside the abort() call below: context
                # .abort() raises its own internal exception to unwind
                # the handler, which must NOT be caught here (it would
                # otherwise get logged as if it were a check failure and
                # swallowed, letting a revoked node register anyway).
                logger.warning(f"revocation check failed for '{peer_cn}' (allowing): {e!r}")
            if revoked:
                context.abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    f"certificate for '{peer_cn}' has been revoked",
                )

        session_token = uuid.uuid4().hex
        with self._lock:
            self._sessions[request.node_id] = NodeSession(request.node_id, session_token)

        capabilities = dict(request.capabilities)
        # "org_id" used to be trusted straight out of this reserved
        # capability key (see gcon_agent_daemon.py / run_worker.py) --
        # but that made it 100% self-reported: any worker holding the
        # one shared enroll token could claim any org_id it liked.
        # Now the authoritative value is the TLS-attested one baked
        # into the node's cert at Enroll time (see tls.py's
        # sign_agent_csr + _peer_org_id above); the capability is
        # still popped out (never treated as a real hardware
        # capability) and kept ONLY as a fallback for nodes whose
        # certs predate org-scoped enrollment (no OU present, e.g.
        # dev certs from generate_dev_certs.py). A worker that claims
        # a self-reported org_id disagreeing with its own attested
        # one is logged, not trusted -- the attested value always
        # wins when both are present.
        self_reported_org_id = capabilities.pop("org_id", None)
        attested_org_id = _peer_org_id(context)
        if attested_org_id:
            if self_reported_org_id and self_reported_org_id != attested_org_id:
                logger.warning(
                    "node '%s' self-reported org_id=%r does not match TLS-attested "
                    "org_id=%r; using the attested value",
                    request.node_id, self_reported_org_id, attested_org_id,
                )
            org_id = attested_org_id
        else:
            # No OU on this cert at all -- a legacy/dev cert, e.g. one issued
            # through the single shared GCON_ENROLL_TOKEN. The org_id the node
            # reports about ITSELF is never believed: anyone holding that
            # token could otherwise claim any tenant. The node stays
            # unattributed (org_id=None; NodeRepository.upsert's COALESCE keeps
            # any org_id already on record), so no organization's jobs are
            # dispatched to it on its own say-so.
            if self_reported_org_id:
                logger.warning(
                    "node '%s' reported org_id=%r but its certificate carries no "
                    "organization; ignoring the self-reported value",
                    request.node_id, self_reported_org_id,
                )
            org_id = None

        self.control_plane.nodes.upsert(
            node_id=request.node_id,
            hostname=request.hostname or request.node_id,
            status="idle",
            transport_endpoint=context.peer(),
            agent_version=request.agent_version or None,
            auth_fingerprint=peer_cn,
            metadata={"capabilities": capabilities},
            org_id=org_id,
            # `or None`: proto3 has no NULL for a string field, an
            # older agent build with no keypair sends "" here, not
            # nothing -- NodeRepository.upsert's COALESCE only
            # protects an existing key from a real None, so passing
            # "" straight through would silently wipe it on every
            # reconnect from an agent that just hasn't been upgraded
            # yet.
            ed25519_public_key=request.ed25519_public_key_pem or None,
        )
        if capabilities:
            self.control_plane.node_capabilities.set_capabilities(
                request.node_id, capabilities
            )
        self.control_plane.cluster_events.record(
            "NODE_REGISTERED", node_id=request.node_id,
            payload={"hostname": request.hostname},
        )
        
        if self.on_node_registered:
            self.on_node_registered(
                request.node_id, capabilities,
                org_id=org_id,
                address=_peer_address(context),
            )
        
        logger.info("Node '%s' registered from %s", request.node_id, context.peer())
        return pb.RegisterResponse(
            accepted=True,
            session_token=session_token,
            heartbeat_interval_seconds=int(self.config.heartbeat_interval_seconds),
        )

    # -------------------------------------------------------- self-enrollment
    def Enroll(self, request, context):
        """
        Reachable with NO client certificate -- this is the one RPC
        that must work before a worker has any cert to present (see
        GrpcTransport.start()'s second, non-mTLS port, which is the
        only port this actually needs to answer on). Security here
        is the shared token, not TLS client identity.
        """
        # Resolution order: a per-org token (persistence/repositories/
        # enroll_tokens.py) minted for a specific customer takes
        # priority -- this is what makes org_id an attested fact
        # rather than a self-reported one (see _peer_org_id and the
        # Register handler above). The single shared GCON_ENROLL_TOKEN
        # env var is kept ONLY as a legacy/dev fallback (no org_id
        # attached -- see generate_dev_certs.py-style single-tenant
        # setups) so existing deployments minted before org-scoped
        # tokens existed don't break; new deployments should issue
        # per-org tokens via scripts/create_enroll_token.py instead of
        # relying on this.
        source_ip = _peer_address(context)
        # Before any database or crypto work: this port is reachable without a certificate.
        if not self._enroll_throttle.allow(source_ip):
            return pb.EnrollResponse(accepted=False, reason="too many enrollment attempts; try again in a minute")
        # What an audit row or log line may say about the claimed node_id: only a well-formed one, never the raw
        # text of a stranger's request.
        try:
            tls.validate_node_id(request.node_id)
            node_label = request.node_id
        except ValueError:
            node_label = "(unknown)" if not request.node_id else "(invalid)"
        org_id = None
        enroll_token_id = None
        # A fleet token enrolls a GCON-hosted worker: NO organization (a fleet token stores a marker where an
        # organization id would be, and that marker must never reach a certificate).
        is_fleet = False
        if self.control_plane is not None:
            token_row = self.control_plane.enroll_tokens.get_by_token(request.enroll_token)
            if token_row is not None and token_row.get("revoked_at") is None:
                is_fleet = token_row.get("kind") == "fleet"
                # A real token that is expired or out of uses is refused as
                # such -- it must not fall through to the legacy shared token.
                unusable = self.control_plane.enroll_tokens.unusable_reason(token_row)
                if unusable:
                    self.control_plane.node_enrollment_audit.record(
                        node_id=node_label, accepted=False,
                        org_id=None if is_fleet else token_row["org_id"], enroll_token_id=token_row["token_id"],
                        source_ip=source_ip, reason=unusable,
                    )
                    return pb.EnrollResponse(accepted=False, reason=unusable)
                org_id = None if is_fleet else token_row["org_id"]
                enroll_token_id = token_row["token_id"]
        if org_id is None and not is_fleet:
            enroll_token = _enroll_token()
            if not enroll_token or not secrets.compare_digest(request.enroll_token, enroll_token):
                # Durable audit trail for a REJECTED attempt too -- see
                # migrations/registry.py version 7's docstring. This is
                # useful security signal on its own (repeated bad-token
                # attempts from one IP), not just a record of who
                # succeeded.
                if self.control_plane is not None:
                    self.control_plane.node_enrollment_audit.record(
                        node_id=node_label,
                        accepted=False, source_ip=source_ip,
                        reason="invalid or missing enroll token",
                    )
                return pb.EnrollResponse(accepted=False, reason="invalid or missing enroll token")
            # Only someone who already holds the shared token is told that it has run out.
            legacy_unusable = _legacy_token_unusable()
            if legacy_unusable:
                if self.control_plane is not None:
                    self.control_plane.node_enrollment_audit.record(
                        node_id=node_label, accepted=False, source_ip=source_ip, reason=legacy_unusable,
                    )
                return pb.EnrollResponse(accepted=False, reason=legacy_unusable)
        if not request.node_id:
            if self.control_plane is not None:
                self.control_plane.node_enrollment_audit.record(
                    node_id="(unknown)", accepted=False, org_id=org_id,
                    enroll_token_id=enroll_token_id, source_ip=source_ip,
                    reason="node_id is required",
                )
            return pb.EnrollResponse(accepted=False, reason="node_id is required")
        if node_label == "(invalid)":
            reason = str(tls.NODE_ID_RULE)
            if self.control_plane is not None:
                self.control_plane.node_enrollment_audit.record(
                    node_id=node_label, accepted=False, org_id=org_id,
                    enroll_token_id=enroll_token_id, source_ip=source_ip, reason=reason,
                )
            return pb.EnrollResponse(accepted=False, reason=reason)
        # The name of a hosted-fleet worker can only be enrolled again with a fleet token. Without this, anyone
        # holding an organization's token or the shared one could enroll under a hosted worker's name and take
        # over its identity (and the customer's jobs it is running).
        if (self.control_plane is not None and not is_fleet
                and self.control_plane.fleet_nodes.is_member(request.node_id)):
            reason = "node_id belongs to the GCON-hosted fleet and can only be enrolled with a fleet token"
            self.control_plane.node_enrollment_audit.record(
                node_id=request.node_id, accepted=False, org_id=org_id,
                enroll_token_id=enroll_token_id, source_ip=source_ip, reason=reason,
            )
            return pb.EnrollResponse(accepted=False, reason=reason)
        # A node name that already belongs to another organization (or to none)
        # cannot be enrolled under a different one: the certificate would let
        # the holder take over that node's identity and session.
        if self.control_plane is not None:
            existing_node = self.control_plane.nodes.get(request.node_id)
            if existing_node is not None and existing_node.get("org_id") != org_id:
                reason = "node_id is already registered to a different organization"
                logger.warning("Enroll rejected for node_id=%s: %s", request.node_id, reason)
                self.control_plane.node_enrollment_audit.record(
                    node_id=request.node_id, accepted=False, org_id=org_id,
                    enroll_token_id=enroll_token_id, source_ip=source_ip, reason=reason,
                )
                return pb.EnrollResponse(accepted=False, reason=reason)
        # The plan's worker cap. A worker enrolling again under its own name (after a redeploy) is not
        # a new worker, so it is not counted against itself.
        if org_id is not None and self.control_plane is not None and self.org_worker_cap_resolver is not None:
            try:
                cap = int(self.org_worker_cap_resolver(org_id) or 0)
            except Exception as exc:
                logger.warning("Could not look up the worker cap for org %s: %r", org_id, exc)
                cap = 0
            if cap > 0:
                enrolled = self.control_plane.nodes.count_active_for_org(org_id, exclude_node_id=request.node_id)
                if enrolled >= cap:
                    reason = (f"this organization already has {enrolled} workers and its plan allows {cap}; "
                              "archive a worker that is gone, or move to a larger plan")
                    self.control_plane.node_enrollment_audit.record(
                        node_id=request.node_id, accepted=False, org_id=org_id,
                        enroll_token_id=enroll_token_id, source_ip=source_ip, reason=reason,
                    )
                    return pb.EnrollResponse(accepted=False, reason=reason)
        try:
            cert_pem = tls.sign_agent_csr(
                self.config.tls_cert_dir, request.csr_pem, request.node_id, org_id=org_id,
            )
        except ValueError as e:
            logger.warning("Enroll rejected for node_id=%s: %s", request.node_id, e)
            if self.control_plane is not None:
                self.control_plane.node_enrollment_audit.record(
                    node_id=request.node_id, accepted=False, org_id=org_id,
                    enroll_token_id=enroll_token_id, source_ip=source_ip, reason=str(e),
                )
            return pb.EnrollResponse(accepted=False, reason=str(e))

        # The certificate is signed but not yet handed out: count the use now,
        # atomically, so the last remaining use cannot be taken twice.
        if enroll_token_id is not None and not self.control_plane.enroll_tokens.consume(enroll_token_id):
            reason = "enroll token has expired or been used up"
            self.control_plane.node_enrollment_audit.record(
                node_id=request.node_id, accepted=False, org_id=org_id,
                enroll_token_id=enroll_token_id, source_ip=source_ip, reason=reason,
            )
            return pb.EnrollResponse(accepted=False, reason=reason)

        ca_cert_path = os.path.join(self.config.tls_cert_dir, tls.CA_CERT_FILE)
        with open(ca_cert_path, "rb") as f:
            ca_cert_pem = f.read()

        if self.control_plane is not None:
            if is_fleet:
                self.control_plane.fleet_nodes.add(request.node_id, enroll_token_id)
            self.control_plane.node_enrollment_audit.record(
                node_id=request.node_id, accepted=True, org_id=org_id,
                enroll_token_id=enroll_token_id, source_ip=source_ip,
                reason="enrolled into the GCON-hosted fleet" if is_fleet else None,
            )
        logger.info(
            "Enrolled new node via CSR: node_id=%s org_id=%s%s from %s",
            request.node_id, org_id, " (hosted fleet)" if is_fleet else "", source_ip,
        )
        return pb.EnrollResponse(accepted=True, cert_pem=cert_pem, ca_cert_pem=ca_cert_pem)

    # -------------------------------------------------------- control stream
    def Control(self, request_iterator, context):
        state = {"node_id": None, "session": None}
        stop = threading.Event()
        # Who the TLS handshake says is on the other end of this stream. A
        # session token proves a Register happened; it does not prove this
        # connection belongs to that node.
        stream_peer_cn = _peer_common_name(context)

        def reader():
            try:
                for envelope in request_iterator:
                    if state["session"] is None:
                        session = self._sessions.get(envelope.node_id)
                        if session is None or not secrets.compare_digest(
                            session.session_token.encode(), envelope.session_token.encode()
                        ):
                            logger.warning(
                                "Rejecting Control stream for unknown/invalid session: %s",
                                envelope.node_id,
                            )
                            stop.set()
                            return
                        if stream_peer_cn is None or stream_peer_cn != session.node_id:
                            logger.warning(
                                "Rejecting Control stream for node '%s': the certificate presented "
                                "belongs to '%s'", envelope.node_id, stream_peer_cn,
                            )
                            stop.set()
                            return
                        state["node_id"] = envelope.node_id
                        state["session"] = session
                        session.connected.set()
                        self.control_plane.nodes.set_status(envelope.node_id, "idle")
                    elif envelope.node_id != state["node_id"]:
                        # This stream was authenticated as one node. Speaking for another
                        # one (heartbeats, results, shutdown notices) is hostile: end it.
                        logger.warning(
                            "Control stream for node '%s' sent a message as '%s'; closing it",
                            state["node_id"], envelope.node_id,
                        )
                        stop.set()
                        return

                    self._handle_agent_envelope(state["session"], envelope)
            except grpc.RpcError:
                # Expected when the agent's channel closes (graceful
                # shutdown or a genuine network drop) -- the writer
                # loop's `finally` below handles disconnect bookkeeping
                # either way, so this isn't logged as an error.
                logger.info("Control stream for node %s ended (peer disconnected)", state["node_id"])
            except Exception:
                logger.exception("Control stream reader failed for node %s", state["node_id"])
            finally:
                stop.set()

        reader_thread = threading.Thread(target=reader, daemon=True)
        reader_thread.start()

        try:
            while not stop.is_set():
                session = state["session"]
                if session is None:
                    time.sleep(0.02)
                    continue
                try:
                    envelope = session.outbound.get(timeout=0.1)
                except queue.Empty:
                    continue
                if envelope is None:
                    break
                yield envelope
        finally:
            node_id = state["node_id"]
            session = state["session"]
            if node_id is not None:
                with self._lock:
                    if self._sessions.get(node_id) is session:
                        del self._sessions[node_id]
                if session is not None:
                    session.close()
                # Best-effort: during a coordinator-wide shutdown the
                # control-plane database may already be closing
                # concurrently with the last few agents disconnecting.
                # Disconnect bookkeeping should never crash the gRPC
                # server's request-handling thread pool over that race.
                try:
                    self.control_plane.nodes.set_status(node_id, "offline")
                    self.control_plane.cluster_events.record(
                        "NODE_DISCONNECTED", node_id=node_id
                    )
                except Exception:
                    logger.warning(
                        "Could not persist disconnect bookkeeping for node '%s' "
                        "(control plane likely shutting down)", node_id,
                    )
                if self.on_node_disconnected:
                    self.on_node_disconnected(node_id)
                logger.info("Node '%s' disconnected", node_id)

    def _handle_agent_envelope(self, session: NodeSession, envelope) -> None:
        kind = envelope.WhichOneof("payload")
        # Identity comes from the authenticated session, never from the message body.
        node_id = session.node_id
        if kind == "heartbeat":
            hb = envelope.heartbeat
            # `record()`'s return value only tells us whether this exact
            # (node_id, sequence) row was already logged -- it protects
            # the append-only heartbeat log from duplicate rows when an
            # agent retries delivery within the *same* session. It must
            # never gate whether the node is considered alive: an agent
            # that restarted resets its sequence counter to 1, so its
            # new session's early heartbeats collide with rows left over
            # from its previous session and come back False here even
            # though the node is genuinely up. Previously that also
            # skipped updating registry/dashboard status, so a restarted
            # node could sit marked offline indefinitely (until its new
            # sequence climbed back past the old session's high-water
            # mark) despite heartbeating normally the whole time.
            self.control_plane.heartbeats.record(
                node_id=node_id,
                sequence=hb.sequence,
                status=hb.status,
                cpu_percent=hb.cpu_percent,
                memory_percent=hb.memory_percent,
                running_jobs=hb.running_jobs,
            )
            self.control_plane.nodes.set_status(node_id, hb.status)
            if self.on_heartbeat:
                self.on_heartbeat(
                    node_id,
                    {
                        "status": hb.status,
                        "cpu_percent": hb.cpu_percent,
                        "memory_percent": hb.memory_percent,
                        "running_jobs": hb.running_jobs,
                        "timestamp": hb.timestamp,
                        # gpu_name is "" (proto3 string default) rather
                        # than absent when the agent has no GPU or
                        # hasn't sampled yet -- normalized to None here
                        # so update_node_resources' "preserve last
                        # known reading" semantics (see registry.py)
                        # apply the same way they do for the in-process
                        # path, not treated as a real empty-string GPU
                        # name.
                        "gpu_name": hb.gpu_name or None,
                        "gpu_memory_total": hb.gpu_memory_total,
                        "gpu_memory_used": hb.gpu_memory_used,
                        "gpu_utilization_percent": hb.gpu_utilization_percent,
                    },
                    )
        elif kind == "job_result":
            jr = envelope.job_result
            resolved = session.resolve(jr.request_message_id, jr)
            attempt = self.control_plane.job_attempts.get_by_request_id(
                jr.request_message_id
            )
            if attempt is not None and attempt.get("node_id") != node_id:
                # A node can only report on attempts that were dispatched to it.
                logger.warning(
                    "node '%s' sent a result for request_message_id=%s which belongs to node '%s'; ignoring",
                    node_id, jr.request_message_id, attempt.get("node_id"),
                )
                attempt = None
            if attempt is not None:
                self.control_plane.job_attempts.set_status(
                    attempt["attempt_id"],
                    status=jr.status,
                    error=jr.error or None,
                    completed=True,
                )
            if not resolved:
                logger.warning(
                    "Received JobResult for unknown/expired request_message_id=%s "
                    "(job_id=%s) -- dispatcher likely already timed out.",
                    jr.request_message_id, jr.job_id,
                )
        elif kind == "sanitize_result":
            # Whose answer it is comes from the session (proved by the stream), never from the message.
            sr = envelope.sanitize_result
            if self.on_sanitize_result is not None:
                self.on_sanitize_result(session.node_id, sr.ref, bool(sr.ok), sr.detail)
        elif kind == "shutdown_notice":
            self.control_plane.cluster_events.record(
                "NODE_SHUTDOWN_NOTICE",
                node_id=node_id,
                payload={"reason": envelope.shutdown_notice.reason},
            )

    # -------------------------------------------------------------- logs
    def _node_ran_job(self, node_id, job_id):
        """True only if `job_id` was actually dispatched to `node_id` (it has an
        attempt row there). A session proves who the node is, not which jobs
        it may write about."""
        try:
            return any(a.get("node_id") == node_id for a in self.control_plane.job_attempts.list_for_job(job_id))
        except Exception:
            return False

    def StreamLogs(self, request_iterator, context):
        last_sequence = 0
        for chunk in request_iterator:
            session = self._sessions.get(chunk.node_id)
            if session is None or session.session_token != chunk.session_token:
                context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid session")
            if not self._node_ran_job(chunk.node_id, chunk.job_id):
                context.abort(grpc.StatusCode.PERMISSION_DENIED, "this node was not assigned that job")
            self.control_plane.execution_logs.append(
                job_id=chunk.job_id,
                attempt_id=chunk.attempt_id or None,
                node_id=chunk.node_id,
                stream=chunk.stream or "stdout",
                sequence=chunk.sequence,
                content=chunk.content,
            )
            last_sequence = chunk.sequence
        return pb.LogAck(last_sequence_received=last_sequence)

    # ------------------------------------------------- code bundles and outputs
    _BUNDLE_CHUNK_BYTES = 1024 * 1024

    def PullCodeBundle(self, request, context):
        session = self._sessions.get(request.node_id)
        if session is None or session.session_token != request.session_token:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid session")
        if not self._node_ran_job(request.node_id, request.job_id):
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "this node was not assigned that job")
        if self.code_store is None:
            context.abort(grpc.StatusCode.UNIMPLEMENTED, "this coordinator does not store code bundles")
        spec = self.control_plane.jobs.get_spec(request.job_id) or {}
        # A worker may only fetch the bundle its own job was submitted with, from that job's organization.
        if not spec.get("code_bundle") or spec["code_bundle"] != request.bundle_hash:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "that is not this job's code bundle")
        job = self.control_plane.jobs.get(request.job_id) or {}
        path = self.code_store.path(job.get("org_id"), request.bundle_hash)
        if path is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "the code bundle is not stored")
        with open(path, "rb") as fh:
            for block in iter(lambda: fh.read(self._BUNDLE_CHUNK_BYTES), b""):
                yield pb.CodeBundleChunk(data=block)

    def UploadOutputs(self, request_iterator, context):
        from gcon.cluster.code_store import OutputRejected

        upload = None
        try:
            for chunk in request_iterator:
                session = self._sessions.get(chunk.node_id)
                if session is None or session.session_token != chunk.session_token:
                    context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid session")
                if not self._node_ran_job(chunk.node_id, chunk.job_id):
                    context.abort(grpc.StatusCode.PERMISSION_DENIED, "this node was not assigned that job")
                if self.output_store is None:
                    context.abort(grpc.StatusCode.UNIMPLEMENTED, "this coordinator does not store job outputs")
                if upload is None:
                    upload = self.output_store.begin(chunk.job_id, chunk.node_id)
                elif (upload.job_id, upload.node_id) != (chunk.job_id, chunk.node_id):
                    return pb.OutputAck(accepted=False, reason="one upload may only carry one job's files")
                upload.add_chunk(chunk.path, chunk.data, chunk.end_of_file)
            if upload is None:
                return pb.OutputAck(accepted=True, file_count=0, total_bytes=0)
            manifest = upload.commit()
        except OutputRejected as exc:
            if upload is not None:
                upload.abort()
            return pb.OutputAck(accepted=False, reason=str(exc))
        return pb.OutputAck(
            accepted=True, file_count=len(manifest), total_bytes=sum(f["size"] for f in manifest),
        )

    # ----------------------------------------------------------- receipts
    def UploadReceipt(self, request, context):
        session = self._sessions.get(request.node_id)
        if session is None or session.session_token != request.session_token:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid session")
        if not self._node_ran_job(request.node_id, request.job_id):
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "this node was not assigned that job")

        import json as _json

        existing = self.control_plane.receipts.get_by_hash(request.receipt_hash)
        stored = self.control_plane.receipts.upload(
            job_id=request.job_id,
            payload=_json.loads(request.payload_json),
            receipt_hash=request.receipt_hash,
            attempt_id=request.attempt_id or None,
            node_id=request.node_id,
            signature=request.signature or None,
        )
        return pb.ReceiptAck(accepted=stored is not None, duplicate=existing is not None)


class GrpcTransport(Transport):
    """
    `Transport` implementation used by `CommunicationManager` when
    running against real, remote agents. Owns the gRPC server
    lifecycle; `register_node`/`send_job`/`cancel_job` operate on
    whichever agent is currently connected under that node_id (an
    agent that reconnects after a network blip re-registers and
    resumes receiving dispatches transparently).
    """

    def __init__(
        self,
        control_plane: Optional[ControlPlane] = None,
        config: Optional[TransportConfig] = None,
        on_heartbeat: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        on_node_registered: Optional[Callable[..., None]] = None,
        on_node_disconnected: Optional[Callable[[str], None]] = None,
    ):
        self.control_plane = control_plane or ControlPlane()
        self.config = config or TransportConfig.load(self.control_plane)
        self.servicer = AgentControlServicer(
            self.control_plane, self.config,
            on_heartbeat=on_heartbeat, on_node_disconnected=on_node_disconnected,
            on_node_registered=on_node_registered,
        )
        self._server: Optional[grpc.Server] = None
        self._enroll_server: Optional[grpc.Server] = None

    # ---------------------------------------------------------- lifecycle
    def start(self) -> None:
        self._server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=self.config.grpc_max_workers),
            options=[
                ("grpc.max_send_message_length", self.config.grpc_max_message_bytes),
                ("grpc.max_receive_message_length", self.config.grpc_max_message_bytes),
            ],
        )
        pb_grpc.add_AgentControlServicer_to_server(self.servicer, self._server)
        hostname = (
            self.config.grpc_host
            if self.config.grpc_host not in ("0.0.0.0", "")
            else "localhost"
        )
        # Whether a CA already exists BEFORE the credentials below create one.
        # If it does not but workers are already enrolled, the cert directory
        # was lost (e.g. a redeploy with no persistent volume): a fresh CA
        # means every existing worker certificate is now untrusted.
        ca_existed = os.path.exists(os.path.join(self.config.tls_cert_dir, tls.CA_KEY_FILE)) and \
            os.path.exists(os.path.join(self.config.tls_cert_dir, tls.CA_CERT_FILE))
        # Dynamic (hot-reloadable) credentials, not the static
        # tls.load_server_credentials -- so gcon.transport.tls_rotation
        # .rotate_ca()/reissue_coordinator_cert() take effect for the
        # next incoming connection without restarting this server. See
        # tls_rotation's module docstring for exactly what "hot" does
        # and doesn't cover here.
        credentials = tls_rotation.load_dynamic_server_credentials(
            self.config.tls_cert_dir, hostname=hostname,
        )
        if not ca_existed and self.control_plane is not None:
            enrolled = [n for n in self.control_plane.nodes.list_all() if n.get("auth_fingerprint")]
            if enrolled:
                logger.warning(
                    "A NEW certificate authority was just created in %s, but %d worker(s) are "
                    "already enrolled under the previous one. Their certificates are no longer "
                    "trusted and they cannot reconnect until they are enrolled again. This "
                    "means the certificate directory (and, to keep tokens/nodes/receipts, the "
                    "data directory) is not on persistent storage -- mount a persistent volume "
                    "for both before relying on this deployment.",
                    self.config.tls_cert_dir, len(enrolled),
                )
        bind_addr = f"{self.config.grpc_host}:{self.config.grpc_port}"
        actual_port = self._server.add_secure_port(bind_addr, credentials)
        self._server.start()
        logger.info("GrpcTransport listening on %s (TLS, mTLS required)", bind_addr)

        # Second, separate server: no client certificate required (TLS by
        # default, plaintext only with GCON_ENROLL_INSECURE), same servicer, but only
        # Enroll is actually usable here (every other handler
        # immediately aborts via _peer_common_name(context) returning
        # None -- see Register). This exists solely so a worker with
        # no cert yet has *something* to dial; the shared enroll
        # token is what gates Enroll itself. Skipped entirely if no
        # token is configured, so an operator who hasn't opted into
        # self-enrollment doesn't get an unauthenticated port opened
        # on their coordinator for nothing.
        if _enroll_token():
            # Bounded: at most 32 enroll calls in flight (the rest are refused at once rather than
            # queued), and a request over 64 KB is refused before it is read -- a CSR is a few KB.
            self._enroll_server = grpc.server(
                futures.ThreadPoolExecutor(max_workers=4),
                maximum_concurrent_rpcs=32,
                options=[("grpc.max_receive_message_length", 64 * 1024)],
            )
            pb_grpc.add_AgentControlServicer_to_server(self.servicer, self._enroll_server)
            enroll_port = getattr(self.config, "grpc_enroll_port", self.config.grpc_port + 1)
            enroll_bind_addr = f"{self.config.grpc_host}:{enroll_port}"
            if _enroll_plaintext_allowed():
                self._enroll_server.add_insecure_port(enroll_bind_addr)
                logger.warning(
                    "GrpcTransport enroll port listening on %s in PLAINTEXT "
                    "(GCON_ENROLL_INSECURE is set): enroll tokens are readable on the network "
                    "and workers cannot verify who they are enrolling with.",
                    enroll_bind_addr,
                )
            else:
                # Server-side TLS only (the worker has no certificate yet, so
                # no client auth here). The worker verifies this server against
                # the CA certificate it was given with its join command.
                leaf = tls.issue_coordinator_cert(self.config.tls_cert_dir, hostname=hostname)
                with open(leaf.key_path, "rb") as f:
                    leaf_key = f.read()
                with open(leaf.cert_path, "rb") as f:
                    leaf_cert = f.read()
                self._enroll_server.add_secure_port(
                    enroll_bind_addr, grpc.ssl_server_credentials([(leaf_key, leaf_cert)]),
                )
                logger.info(
                    "GrpcTransport enroll port listening on %s (TLS, token-gated, Enroll only)",
                    enroll_bind_addr,
                )
            self._enroll_server.start()
            if os.environ.get("GCON_ENROLL_TOKEN_EXPIRES_AT", "").strip():
                logger.info("The shared GCON_ENROLL_TOKEN ends at %s (GCON_ENROLL_TOKEN_EXPIRES_AT)",
                            os.environ["GCON_ENROLL_TOKEN_EXPIRES_AT"].strip())
            else:
                logger.warning(
                    "The shared GCON_ENROLL_TOKEN never expires (set GCON_ENROLL_TOKEN_EXPIRES_AT to end it); "
                    "workers it enrolls belong to no organization.")
        else:
            logger.warning(
                "Worker self-enrollment is DISABLED: the enroll port is not open because "
                "GCON_ENROLL_TOKEN is not set. Workers cannot enroll themselves, and that "
                "includes per-organization enroll tokens (they are checked on the enroll port). "
                "Set GCON_ENROLL_TOKEN to open it; note that this value is itself a valid "
                "operator enroll token for workers with no organization."
            )

        return actual_port

    def wait_for_termination(self, timeout: Optional[float] = None) -> None:
        if self._server is not None:
            self._server.wait_for_termination(timeout=timeout)

    # ------------------------------------------------------ Transport API
    def register_node(self, node: Any) -> None:
        # Real registration happens via the Register RPC (see
        # AgentControlServicer.Register), driven by the remote agent
        # dialing in -- there is nothing for the coordinator side to
        # do here beyond accepting a node_id string for interface
        # symmetry with LocalTransport. Kept as a no-op rather than
        # raising, so code written against the Transport interface
        # doesn't need to branch on which implementation is active.
        pass

    def unregister_node(self, node_id: str) -> None:
        with self.servicer._lock:
            session = self.servicer._sessions.pop(node_id, None)
        if session is not None:
            session.close()
        self.control_plane.nodes.remove(node_id)

    def get_node(self, node_id: str) -> Any:
        session = self.servicer._sessions.get(node_id)
        if session is None or not session.connected.is_set():
            raise NodeUnavailableError(f"Node '{node_id}' is not connected.")
        return session

    def sanitize_node(self, node_id: str, ref: str) -> bool:
        """Ask a connected hosted worker to remove everything a customer's jobs could have left on it. False when
        the worker is not connected. The answer arrives as a SanitizeResult (see on_sanitize_result)."""
        try:
            session = self.get_node(node_id)
        except NodeUnavailableError:
            return False
        session.send(pb.CoordinatorEnvelope(sanitize=pb.Sanitize(ref=ref)))
        return True

    def list_node_ids(self) -> List[str]:
        return [
            node_id
            for node_id, session in list(self.servicer._sessions.items())
            if session.connected.is_set()
        ]

    def send_job(
        self,
        node_id: str,
        job_id: str,
        command: str,
        timeout: Optional[float] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        import json as _json

        session = self.get_node(node_id)

        request_message_id = new_message_id()
        self.control_plane.jobs.ensure_exists(job_id, command, timeout_seconds=int(timeout) if timeout else None)
        attempt = self.control_plane.job_attempts.record_attempt(job_id, node_id, request_message_id)

        pending = session.register_waiter(request_message_id)
        session.send(
            pb.CoordinatorEnvelope(
                job_assign=pb.JobAssign(
                    job_id=job_id,
                    command=command,
                    timeout_seconds=int(timeout) if timeout else 0,
                    request_message_id=request_message_id,
                    attempt_id=attempt["attempt_id"],
                    metadata_json=_json.dumps(metadata) if metadata else "",
                )
            )
        )

        wait_timeout = timeout or self.config.job_dispatch_timeout_seconds
        # Give the network/agent a little slack beyond the job's own
        # execution timeout, since the agent enforces the same
        # deadline locally and needs time to report back.
        got_result = pending.event.wait(timeout=wait_timeout + 15)

        if pending.envelope is None and pending.session_closed:
            # The wait was cut short because the worker's connection went
            # away with this job still in flight. That is not a timeout --
            # the job never got its time -- and the caller needs to be able
            # to tell the two apart: a lost worker means "run it elsewhere",
            # a timeout means the job itself ran too long.
            raise NodeUnavailableError(
                f"Node '{node_id}' disconnected while job '{job_id}' was running."
            )

        if not got_result or pending.envelope is None:
            raise JobDispatchTimeoutError(
                f"No result received for job '{job_id}' on node '{node_id}' "
                f"within {wait_timeout + 15}s"
            )

        jr = pending.envelope
        import json as _json

        result = {
            "job_id": jr.job_id,
            "status": jr.status,
            "return_code": jr.return_code,
            "runtime_seconds": jr.runtime_seconds,
            "stdout": jr.stdout,
            "stderr": jr.stderr,
            "timestamp": jr.timestamp,
        }
        if jr.error:
            result["error"] = jr.error
        if jr.metrics_json:
            result["metrics"] = _json.loads(jr.metrics_json)
        # Raw pass-through only -- this is a transport, not the place
        # to verify a signature or decide what it means for a receipt.
        # Empty for an agent build with no keypair (see JobResult's
        # own proto comment); coordinator.py's _run_job is what
        # actually verifies this (against the node's registered
        # public key) and embeds it into the receipt it creates.
        if jr.worker_attestation_payload_json:
            result["worker_attestation_payload_json"] = jr.worker_attestation_payload_json
            result["worker_attestation_signature"] = jr.worker_attestation_signature

        # Only the job's most recent attempt is allowed to write the
        # durable job status. `attempt` (recorded above, before
        # dispatch) vs. the latest row job_attempts has *now* tells us
        # whether that's still true: if the coordinator has since
        # reassigned this job to a newer attempt (recover_jobs after
        # this node went quiet, or -- see coordinator.py's
        # restore_from_persistence -- a fresh attempt created after a
        # coordinator restart), a newer job_attempts row already
        # exists the moment that redispatch happens, even before it
        # finishes. This result is stale in that case: writing it here
        # would overwrite a job's durable status with an outcome from
        # an attempt that's no longer authoritative -- and unlike the
        # in-memory job dict (which _run_job's own attempt_number
        # fencing protects -- see its docstring), a bad write here is
        # durable, so a crash landing before the real current
        # attempt's own completion overwrites it back could leave it
        # wrong permanently, not just transiently.
        latest_attempts = self.control_plane.job_attempts.list_for_job(job_id)
        is_latest_attempt = bool(latest_attempts) and latest_attempts[-1]["attempt_id"] == attempt["attempt_id"]
        if is_latest_attempt:
            self.control_plane.jobs.set_status(job_id, jr.status, result=result, completed=True)
        else:
            logger.warning(
                "Discarding a stale job-status write for job_id=%s "
                "attempt_id=%s -- a newer attempt already exists.",
                job_id, attempt["attempt_id"],
            )

        # attempt_id was already durably recorded above (record_attempt,
        # before dispatch) and marked completed/failed by
        # AgentControlServicer's job_result handler once jr arrived --
        # surfaced here too so the coordinator can bind whichever
        # receipt it creates from `result` to the specific attempt that
        # actually produced it (see JobAttemptRepository's module
        # docstring), instead of the receipts.attempt_id column staying
        # permanently None the way it did before this was threaded
        # through.
        return {"status": "success", "result": result, "attempt_id": attempt["attempt_id"]}

    def cancel_job(self, node_id: str, job_id: str) -> bool:
        try:
            session = self.get_node(node_id)
        except NodeUnavailableError:
            return False
        session.send(pb.CoordinatorEnvelope(job_cancel=pb.JobCancel(job_id=job_id)))
        return True

    def shutdown(self, grace_period: Optional[float] = None) -> None:
        grace = grace_period if grace_period is not None else self.config.graceful_shutdown_grace_seconds
        with self.servicer._lock:
            sessions = list(self.servicer._sessions.values())
        for session in sessions:
            session.close()
        if self._server is not None:
            self._server.stop(grace).wait()
        if self._enroll_server is not None:
            self._enroll_server.stop(grace).wait()
        # Extra bounded wait for each Control stream's own disconnect
        # bookkeeping (run on the server's request-handling threads,
        # not something server.stop().wait() strictly synchronizes on)
        # to finish, so a caller that closes the ControlPlane database
        # immediately after shutdown() returns doesn't race it.
        deadline = time.monotonic() + min(grace, 5)
        while self.servicer._sessions and time.monotonic() < deadline:
            time.sleep(0.05)
        logger.info("GrpcTransport shut down gracefully (grace=%ss)", grace)
