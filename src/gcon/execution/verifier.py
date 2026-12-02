"""
GCON Verifier - Cryptographic verification and proof generation.

The verifier:
1. Hashes inputs and outputs
2. Creates cryptographic signatures
3. Validates execution receipts
4. Generates proof of work
"""

import hashlib
import json
import hmac
import os
import secrets
from pathlib import Path
from datetime import datetime, UTC
from typing import Dict, Any, Optional, Tuple
import logging

from gcon.execution.worker_identity import verify_attestation as _verify_worker_attestation

from gcon.config import resolve_hmac_key_path
from gcon.execution.hmac_keyring import HmacKeyring

logger = logging.getLogger(__name__)


class ExecutionVerifier:
    """Verifies execution and generates cryptographic proofs."""

    def __init__(self, secret_key: Optional[str] = None):
        """
        Initialize ExecutionVerifier.

        Args:

            secret_key: Explicit HMAC key (used directly, single-key
                mode, no rotation/persistence -- this is what the test
                suite passes to get a fixed, known key). If not
                provided, a rotation-capable keyring is loaded from
                (or generated into) GCON_HMAC_KEY_PATH, defaulting to
                "./keys/hmac_secret.key" -- see HmacKeyring. Never
                falls back to a hardcoded constant, since anyone with
                source access could forge signatures with a known key.
        """
        if secret_key is not None:
            self._keyring = None
            self._explicit_key = secret_key
        else:
            self._keyring = HmacKeyring.load_or_create(
                resolve_hmac_key_path()
            )
            self._explicit_key = None
        logger.info("ExecutionVerifier initialized")

    @property
    def secret_key(self) -> str:
        """The key currently used to sign new proofs. Kept for
        backward compatibility with anything reading this directly;
        prefer sign_data/verify_signature, which are rotation-aware."""
        if self._explicit_key is not None:
            return self._explicit_key
        return self._keyring.current_secret

    def rotate_key(self) -> str:
        """Generates and activates a new signing key, retiring (not
        deleting) the previous one -- see HmacKeyring.rotate. Returns
        the new key_id. Raises RuntimeError in explicit-single-key
        mode (nothing to rotate; that mode exists for tests that want
        a fixed key)."""
        if self._keyring is None:
            raise RuntimeError(
                "This ExecutionVerifier was constructed with an explicit "
                "secret_key (single-key mode); there is no keyring to rotate."
            )
        return self._keyring.rotate()

    
    @staticmethod
    def hash_data(data: Any, algorithm: str = "sha256") -> str:
        """
        Generate cryptographic hash of data.
        
        Args:
            data: Data to hash (string or dict)
            algorithm: Hash algorithm to use
            
        Returns:
            Hex digest of hash
        """
        if isinstance(data, dict):
            data = json.dumps(data, sort_keys=True)
        
        if isinstance(data, str):
            data = data.encode()
        
        if algorithm == "sha256":
            return hashlib.sha256(data).hexdigest()
        elif algorithm == "sha512":
            return hashlib.sha512(data).hexdigest()
        else:
            return hashlib.sha256(data).hexdigest()
    
    @staticmethod
    def hash_file(filepath: str, algorithm: str = "sha256", chunk_size: int = 65536) -> str:
        """
        Generate hash of a file.
        
        Args:
            filepath: Path to file to hash
            algorithm: Hash algorithm to use
            chunk_size: Chunk size for reading large files
            
        Returns:
            Hex digest of file hash
        """
        if algorithm == "sha256":
            hasher = hashlib.sha256()
        elif algorithm == "sha512":
            hasher = hashlib.sha512()
        else:
            hasher = hashlib.sha256()
        
        try:
            with open(filepath, 'rb') as f:
                while True:
                    chunk = f.read(chunk_size)
                    if not chunk:
                        break
                    hasher.update(chunk)
            return hasher.hexdigest()
        except FileNotFoundError:
            logger.error(f"File not found: {filepath}")
            return ""
    
    def sign_data(self, data: Dict[str, Any]) -> str:
        """
        Create HMAC signature of data, using the currently-active
        signing key (self.secret_key).

        Args:
            data: Data to sign
            
        Returns:
            Hex digest of HMAC signature
        """
        message = json.dumps(data, sort_keys=True).encode()
        signature = hmac.new(
            self.secret_key.encode(),
            message,
            hashlib.sha256
        ).hexdigest()
        return signature
    
    def verify_signature(self, data: Dict[str, Any], signature: str, key_id: Optional[str] = None) -> bool:
        """
        Verify HMAC signature of data.

        Args:
            data: Data to verify
            signature: Expected signature
            key_id: Which key in the keyring signed this (see
                HmacKeyring) -- None means "whatever key
                self.secret_key currently resolves to", which is
                right for single-key mode and for verifying a proof
                that predates key rotation being wired in (no key_id
                field at all, signed against the one key that existed
                at the time). A key_id that names a since-retired key
                is still honored, as long as HmacKeyring still has it
                on file -- see its docstring for the revocation window.

        Returns:
            True if signature is valid
        """
        if key_id is not None and self._keyring is not None:
            secret = self._keyring.get_secret(key_id)
            if secret is None:
                return False
        else:
            secret = self.secret_key
        message = json.dumps(data, sort_keys=True).encode()
        computed_signature = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
        return hmac.compare_digest(computed_signature, signature)
    
    def generate_execution_proof(
        self,
        job_id: str,
        gpu_name: str,
        runtime: float,
        input_hash: str,
        output_hash: str,
        metrics: Optional[Dict[str, Any]] = None,
        attested_node_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        status: Optional[str] = None,
        code_bundle_hash: Optional[str] = None,
        output_files: Optional[list] = None,
        source_commit: Optional[str] = None,
        source_repo: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Generate execution proof receipt.
        
        Args:
            job_id: Unique job identifier
            gpu_name: GPU used for execution
            runtime: Execution time in seconds
            input_hash: Hash of input data
            output_hash: Hash of output data
            metrics: Execution metrics
            attested_node_id: The node identity the coordinator has on
                file as mTLS-authenticated for this connection (see
                gcon.transport.grpc_transport's Register handler,
                which only ever records a node's certificate Common
                Name after verifying it matches the claimed node_id --
                and gcon.persistence.repositories.nodes.NodeRepository
                .upsert, which preserves that fingerprint across
                reconnects rather than overwriting it with None).
                None when there's no control_plane to look it up in,
                or the node connected over a transport with no
                cryptographic identity at all (e.g. LocalTransport,
                used for in-process/dev/test nodes) -- both real,
                legitimate cases, not errors. When given, it's folded
                into the signed payload itself, so the receipt makes a
                checkable claim about a transport-authenticated
                identity, not just whatever create_receipt's caller
                asserts the node's id to be.
        """
        proof_data = {
            "job_id": job_id,
            "gpu": gpu_name,
            "runtime_seconds": runtime,
            "input_hash": input_hash,
            "output_hash": output_hash,
            "timestamp": datetime.now(UTC).isoformat(),
            "metrics": metrics or {}
        }
        if attested_node_id is not None:
            proof_data["attested_node_id"] = attested_node_id
        # The receipt's top-level agent_id and status live OUTSIDE this payload;
        # signing them in as well makes them tamper-evident (see
        # validate_receipt_fields). Absent from receipts made before this
        # existed, which keep validating exactly as they did.
        if agent_id is not None:
            proof_data["agent_id"] = agent_id
        if status is not None:
            proof_data["status"] = status
        # The customer's code (sha256 of the bundle the worker ran) and the files the job wrote back
        # ([{"path", "sha256", "size"}], hashed by the coordinator from the bytes it received). Signed in, so both
        # are tamper-evident. Absent for a job that had no bundle and for receipts made before this existed, which
        # keep validating exactly as they did.
        if code_bundle_hash is not None:
            proof_data["code_bundle_hash"] = code_bundle_hash
        if output_files:
            proof_data["output_files"] = output_files
        # Provenance on top of code_bundle_hash (which stays the authoritative binding to the exact bytes that ran),
        # only for a job whose code the COORDINATOR fetched from GitHub itself: the full 40-character commit SHA it
        # got from git (never a branch name or anything the submitter typed), and, only if the customer chose to
        # share it, the repository's name. Absent otherwise -- never null -- so every receipt made before this
        # existed, and every job that did not come from GitHub, is signed and checked exactly as it was. The
        # signature covers whatever fields the proof has, so no verifier needs to know about these in advance.
        if source_commit is not None:
            if not (isinstance(source_commit, str) and len(source_commit) == 40
                    and all(c in "0123456789abcdef" for c in source_commit)):
                raise ValueError("source_commit must be a full 40-character commit SHA; refusing to sign anything else.")
            proof_data["source_commit"] = source_commit
            if source_repo is not None:
                proof_data["source_repo"] = source_repo
        # key_id is folded into the signed payload itself (not just
        # attached alongside it) -- see HmacKeyring -- so it's
        # tamper-evident the same way every other proof field is: an
        # attacker can't point verification at a different (weaker or
        # compromised) key by editing this field post-hoc without
        # invalidating the signature. None in single-key/explicit-key
        # mode (no keyring, nothing to identify) or for a coordinator
        # that predates rotation -- both verify the same way they
        # always did.
        if self._keyring is not None:
            proof_data["key_id"] = self._keyring.current_key_id

        signature = self.sign_data(proof_data)

        # No "verified" field here. A proof at the moment of creation
        # hasn't been verified by anyone -- it's only been signed.
        # Whether a proof is actually valid can only be answered by
        # calling validate_proof() on it, every time, live; storing a
        # static verdict here would be meaningless at best (it was
        # never included in what's signed -- see validate_proof()'s
        # proof_copy below -- so it's also freely editable without
        # invalidating the signature) and actively misleading at worst
        # to any consumer that read it instead of calling
        # validate_proof(). (A previous version of this method set
        # "verified": True unconditionally right here, before any
        # check ever ran -- run_job.py's JobRunner was reading that
        # exact field as "proof_valid" in its own output, meaning it
        # reported every job's proof as valid regardless of whether
        # the signature actually checked out. Fixed there too -- see
        # run_job.py's execute_job().)
        proof = {
            **proof_data,
            "signature": signature,
        }

        logger.info(f"Execution proof generated for job {job_id}")
        return proof
    
    def validate_proof(
        self, proof: Dict[str, Any], max_age_seconds: Optional[float] = None,
    ) -> Tuple[bool, str]:
        """
        Validate execution proof.

        A signed receipt is a permanent record, so its age does not make it
        invalid: it used to be rejected after 24 hours, which silently turned
        every older receipt "invalid" the moment the in-memory cache was
        rebuilt after a restart. A caller that does want freshness (e.g. to
        reject a replayed proof) passes `max_age_seconds`.
        
        Args:
            proof: Proof dictionary to validate
            max_age_seconds: reject a proof older than this; None (default) = no limit
            
        Returns:
            Tuple of (is_valid, message)
        """
        if "signature" not in proof:
            return False, "Proof missing signature"
        
        signature = proof["signature"]
        proof_copy = {
    k: v
    for k, v in proof.items()
    if k not in ("signature", "verified")
}
        
        key_id = proof.get("key_id")
        if key_id is not None and self._keyring is not None and self._keyring.get_secret(key_id) is None:
            # Not a forgery: the key that signed this is simply not here (the signing key file was lost or
            # replaced, e.g. by a redeploy that did not keep it), so it can't be checked either way.
            return False, (f"Signed with key '{key_id}', which this coordinator no longer has "
                           "(the signing key was lost or replaced), so it cannot be checked")
        if not self.verify_signature(proof_copy, signature, key_id=key_id):
            return False, "Invalid signature"
        
        # The timestamp must be well-formed; it is only compared to the clock
        # when the caller asks for a maximum age.
        try:
            timestamp = datetime.fromisoformat(proof.get("timestamp", ""))
            if max_age_seconds is not None:
                diff = (datetime.now(UTC) - timestamp).total_seconds()
                if diff > max_age_seconds:
                    return False, "Proof timestamp is too old"
        except (ValueError, TypeError):
            return False, "Invalid timestamp format"
        
        return True, "Proof is valid"

    @staticmethod
    def validate_receipt_fields(receipt: Dict[str, Any]) -> Tuple[bool, str]:
        """
        The receipt's top-level job_id / input_hash / output_hash (and agent_id /
        status, for receipts that sign them) sit beside the signed proof, not in
        it, so editing them does not break the signature. This compares each to
        the value inside the signed proof and fails on any difference.
        """
        proof = receipt.get("proof") or {}
        for field in ("job_id", "input_hash", "output_hash", "agent_id", "status"):
            if field in proof and receipt.get(field) != proof[field]:
                return False, f"Receipt {field} does not match the signed proof"
        return True, "Receipt fields match the signed proof"

    @staticmethod
    def validate_worker_attestation(
        receipt: Dict[str, Any],
        registered_public_key_pem: Optional[str] = None,
        require_registered_key: bool = False,
    ) -> Tuple[bool, str]:
        """
        Re-checks a receipt's worker_attestation block (see
        create_receipt) fresh, every call -- there is no stored
        verified: bool anywhere in this scheme, deliberately, for
        exactly the reason validate_proof's own callers already learned
        the hard way with the HMAC scheme: a receipt that's re-read
        later must never trust a verdict computed (and possibly wrong,
        or computed against a since-rotated key) at creation time.

        Independent of validate_proof: this checks the node's OWN
        Ed25519 signature, not GCON's HMAC key -- a caller with no
        access to (or no trust in) GCON's own signing key can still run
        this check.

        A key embedded in the same block as the signature proves nothing
        about WHO signed (anyone can generate a keypair and sign), so the
        coordinator passes `registered_public_key_pem`, the key the node
        enrolled with: the block's key must be that key and the signature
        is verified against it. `require_registered_key=True` makes a node
        with no key on file fail rather than fall back to the embedded one.
        Whatever the key, the attestation must agree with the receipt
        about the job, the node, the status and the output hash.

        Returns (False, "No worker attestation on this receipt") --
        not an error -- for a receipt with none (older agent build, or
        a transport with no per-node identity); that's a real,
        unremarkable case, not a validation failure to alarm over.
        """
        attestation = receipt.get("worker_attestation")
        if not attestation:
            return False, "No worker attestation on this receipt"

        payload = attestation.get("payload")
        signature = attestation.get("signature")
        public_key_pem = attestation.get("public_key_pem")
        if not payload or not signature or not public_key_pem:
            return False, "Worker attestation is missing payload, signature, or public key"

        if registered_public_key_pem is not None:
            if "".join(public_key_pem.split()) != "".join(registered_public_key_pem.split()):
                return False, "Worker attestation was not signed by the key registered for this node"
            verify_key = registered_public_key_pem
        elif require_registered_key:
            return False, "No registered key on file for this node to verify the attestation against"
        else:
            verify_key = public_key_pem

        if not _verify_worker_attestation(verify_key, payload, signature):
            return False, "Worker attestation signature is invalid"

        if payload.get("job_id") != receipt.get("job_id"):
            return False, "Worker attestation job_id does not match the receipt's"

        # What the node signed must be what the receipt says happened.
        for field, receipt_field in (("node_id", "agent_id"), ("status", "status"), ("output_hash", "output_hash")):
            if payload.get(field) != receipt.get(receipt_field):
                return False, f"Worker attestation {field} does not match the receipt's {receipt_field}"

        return True, "Worker attestation is valid"

    def create_receipt(
        self,
        job_id: str,
        agent_id: str,
        execution_result: Dict[str, Any],
        input_hash: str,
        output_hash: str,
        attested_node_id: Optional[str] = None,
        worker_attestation: Optional[Dict[str, Any]] = None,
        code_bundle_hash: Optional[str] = None,
        output_files: Optional[list] = None,
        source_commit: Optional[str] = None,
        source_repo: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Create a complete execution receipt.
        
        Args:
            job_id: Job identifier
            agent_id: Agent identifier, as claimed by whatever called
                this (e.g. the coordinator's own NodeRegistry bookkeeping)
            execution_result: Result from agent execution
            input_hash: Hash of input
            output_hash: Hash of output
            attested_node_id: See generate_execution_proof's docstring.
                When given and it disagrees with agent_id, this raises
                rather than signing a receipt that would otherwise
                assert two different things about who ran this job --
                a mismatch here means either a real attack (a stream
                serving results under a different identity than the
                one the coordinator dispatched to) or a coordinator
                bookkeeping bug; either way, silently picking one and
                signing it would hide the problem instead of surfacing
                it.
            code_bundle_hash / output_files: See generate_execution_proof.
            worker_attestation: {"payload": dict, "signature": str,
                "public_key_pem": str} -- the node's OWN Ed25519
                signature over its own result, made before it ever
                sent it (see gcon.execution.worker_identity), plus the
                public key that was on file for that node at the time.
                Deliberately embedded here as raw, re-checkable data
                (payload + signature + key), not a precomputed
                verified: bool -- see validate_worker_attestation and
                validate_proof's own docstring for why a stored
                verdict is exactly the mistake this codebase already
                made once with the HMAC scheme. None when the node has
                no keypair registered (older agent build, or a
                transport with no per-node identity) -- the receipt
                simply has no worker_attestation block, not a
                fabricated failing one.

        Returns:
            Complete receipt with proof

        Raises:
            ValueError: if attested_node_id is given and != agent_id.
        """
        if attested_node_id is not None and attested_node_id != agent_id:
            raise ValueError(
                f"Refusing to create a receipt for job '{job_id}': claimed "
                f"agent_id '{agent_id}' does not match the mTLS-authenticated "
                f"node identity on file ('{attested_node_id}'). This could "
                f"mean a compromised/hijacked connection reported this "
                f"result under the wrong node's bookkeeping, or a real "
                f"coordinator bug -- either way, not something to sign over."
            )

        receipt = {
            "receipt_id": self.hash_data(f"{job_id}-{datetime.now(UTC).isoformat()}")[:16],
            "job_id": job_id,
            "agent_id": agent_id,
            "status": execution_result.get("status", "unknown"),
            "input_hash": input_hash,
            "output_hash": output_hash,
            # Deliberately NOT inside "proof" below (the signed/attested
            # payload). Unlike runtime/gpu -- which GCON measures itself,
            # independent of what the job claims -- usage is opt-in and
            # self-reported by the job's own subprocess (see
            # GCONAgent.execute_job's usage_report_path docstring). Signing
            # it into the cryptographic proof would misrepresent an
            # unverified self-report as something GCON attests to.
            "usage": execution_result.get("usage"),
            "proof": self.generate_execution_proof(
                job_id=job_id,
                gpu_name=execution_result.get("metrics", {}).get("gpu_name", "Unknown"),
                runtime=execution_result.get("runtime_seconds", 0),
                input_hash=input_hash,
                output_hash=output_hash,
                metrics=execution_result.get("metrics", {}),
                attested_node_id=attested_node_id,
                agent_id=agent_id,
                status=execution_result.get("status", "unknown"),
                code_bundle_hash=code_bundle_hash,
                output_files=output_files,
                source_commit=source_commit,
                source_repo=source_repo,
            ),
            "issued_at": datetime.now(UTC).isoformat()
        }
        if worker_attestation is not None:
            # Also deliberately outside "proof": it has its own,
            # separate signature (the node's, not GCON's HMAC key) --
            # folding it into "proof" would make it look like part of
            # what GCON's own signature covers, when the entire point
            # is that it's independently checkable without GCON's key
            # at all.
            receipt["worker_attestation"] = worker_attestation

        logger.info(f"Receipt created: {receipt['receipt_id']} for job {job_id}")
        return receipt