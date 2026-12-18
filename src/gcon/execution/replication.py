"""
GCON Replicated-Execution Verification.

HMAC-signed receipts (see gcon.execution.verifier.ExecutionVerifier)
prove that a specific, trusted signing key vouches for a record --
they do NOT prove the record describes a computation that actually
happened as claimed. A compromised or dishonest node can sign a
fabricated result just as easily as a real one; the crypto only
protects the packaging, not the computation inside it.

This module adds an independent, additive layer on top: dispatch the
same job to N nodes and compare their reported results. Agreement
across independently-selected nodes is evidence the computation was
actually performed, in a way no signature alone can provide.

Design note (see gcon-rebuild verification-design discussion):
  - ZK proof of real training workloads isn't tractable yet
    (proving overhead for real workloads, float-vs-finite-field
    mismatch) -- ruled out for now, not attempted here.
  - TEE needs confidential-computing hardware (e.g. Nvidia H100
    confidential mode) the current fleet (T4s) doesn't have -- ruled
    out for now, not attempted here.
  - Redundancy/replication is the one of the three actually
    buildable with what GCON has today -- this module.

This module never imports or modifies ExecutionVerifier. Each
replica still gets its own independently HMAC-signed receipt exactly
as before (see coordinator.py's _run_replicated_job). The comparison
result computed here is attached to each receipt as a sibling
"execution_proof" field, OUTSIDE the signed "proof" dict -- it is
deliberately not part of the signed payload. It doesn't need to be:
the two (or more) things it points to -- each replica's own signed
receipt -- are already independently tamper-evident, so any auditor
holding those receipts can redo this exact comparison themselves.
Folding the comparison into the signature would also require
delaying signing until every replica finishes, which would change
ExecutionVerifier's contract; keeping it a separate, unsigned,
independently-reproducible annotation avoids that.
"""

import math
import re
from typing import Any, Dict, List, Optional, Tuple

# How the printed output of two replicas is compared (verify["mode"]).
#   exact              -- byte-identical output (the default, and the only behaviour before this).
#   atol               -- same text, and every non-integer number within `atol` of its counterpart.
#   cosine_similarity  -- same text, and the non-integer numbers, read in order as one vector, have a
#                         cosine similarity of at least `threshold`.
# In both tolerant modes the text around the numbers and every integer (class ids, token ids, counts)
# must still be identical. gcon-sdk's gcon_sdk/compare.py applies the same rules offline; the two are
# held together by tests/execution/compare_vectors.json.
VERIFY_MODES = ("exact", "atol", "cosine_similarity")
DEFAULT_COSINE_THRESHOLD = 0.999

# A replica's full output is kept on its receipt up to this size, so the comparison can be redone
# offline against the hash the node signed.
MAX_REPLICA_OUTPUT_BYTES = 256 * 1024

_NUMBER = re.compile(
    r"(?<![\w.])([-+]?(?:(?:\d+\.\d*|\.\d+|\d+)(?:[eE][-+]?\d+)?|(?:nan|inf(?:inity)?)\b))(?![\w.])",
    re.IGNORECASE,
)
_INTEGER = re.compile(r"[-+]?\d+")
_TRUNCATED = "\n[output truncated: "


def _finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def parse_verify_mode(verify: Dict[str, Any]) -> Tuple[str, Optional[float]]:
    """(mode, parameter) from a `verify` dict; ValueError if it is not usable.

    `{"atol": 1e-4}` alone means mode "atol". The parameter is the atol or the cosine threshold,
    None for "exact".
    """
    mode = verify.get("mode")
    if mode is None:
        mode = "atol" if "atol" in verify else "exact"
    if mode not in VERIFY_MODES:
        raise ValueError(f"verify.mode must be one of {', '.join(VERIFY_MODES)} (got {mode!r}).")
    if "atol" in verify and mode != "atol":
        raise ValueError("verify.atol only applies to mode 'atol'.")
    if "threshold" in verify and mode != "cosine_similarity":
        raise ValueError("verify.threshold only applies to mode 'cosine_similarity'.")
    if mode == "atol":
        atol = verify.get("atol")
        if not _finite_number(atol) or atol <= 0:
            raise ValueError(f"verify.atol must be a number greater than 0 (got {atol!r}).")
        return mode, float(atol)
    if mode == "cosine_similarity":
        threshold = verify.get("threshold", DEFAULT_COSINE_THRESHOLD)
        if not _finite_number(threshold) or not 0 < threshold <= 1:
            raise ValueError(f"verify.threshold must be greater than 0 and at most 1 (got {threshold!r}).")
        return mode, float(threshold)
    return mode, None


def compare_outputs(a: str, b: str, mode: str, parameter: float) -> Tuple[bool, Optional[float], str]:
    """Compare two outputs under a tolerant mode: (matches, score, reason).

    score is the largest absolute difference (atol) or the cosine similarity; None when the
    outputs could not be compared numerically at all.
    """
    if _TRUNCATED in a or _TRUNCATED in b:
        return False, None, "output was truncated, so it cannot be compared in full"
    # re.split with one capture group: text at even positions, numbers at odd ones.
    parts_a, parts_b = _NUMBER.split(a), _NUMBER.split(b)
    if len(parts_a) != len(parts_b) or parts_a[::2] != parts_b[::2]:
        return False, None, "the text around the numbers differs"

    xs: List[float] = []
    ys: List[float] = []
    for x, y in zip(parts_a[1::2], parts_b[1::2]):
        if _INTEGER.fullmatch(x) and _INTEGER.fullmatch(y):
            if x.lstrip("+") != y.lstrip("+"):
                return False, None, f"integer values differ: {x} and {y}"
            continue
        fx, fy = float(x), float(y)
        if not (math.isfinite(fx) and math.isfinite(fy)):
            return False, None, f"non-finite value in the output: {x} and {y}"
        xs.append(fx)
        ys.append(fy)

    if mode == "atol":
        worst = max((abs(x - y) for x, y in zip(xs, ys)), default=0.0)
        if worst > parameter:
            return False, worst, f"largest difference {worst:.6g} exceeds atol {parameter:g}"
        return True, worst, ""

    # The cosine of one-element vectors is 1 for any two values of the same sign, so it proves nothing.
    if len(xs) < 2:
        return False, None, "cosine_similarity needs at least 2 non-integer numbers; use atol for scalars"
    norm_x, norm_y = math.hypot(*xs), math.hypot(*ys)
    if norm_x == 0 or norm_y == 0:
        if norm_x == norm_y:
            return True, 1.0, ""
        return False, None, "one output is all zeros and the other is not"
    cosine = max(-1.0, min(1.0, math.fsum((x / norm_x) * (y / norm_y) for x, y in zip(xs, ys))))
    if cosine < parameter:
        return False, cosine, f"cosine similarity {cosine:.6f} is below the threshold {parameter:g}"
    return True, cosine, ""


DEFAULT_TOLERANCE = 0.02  # 2% relative tolerance on comparable numeric fields

# In the default "exact" mode output_hash must match exactly across replicas if every replica
# reported one (it's the same hash_data(stdout) computation
# GCONCoordinator already does for the primary receipt) -- any
# deviation here means the replicas produced genuinely different
# output, not just noisy timing.
_STRICT_FIELDS = ("output_hash", "output_files_hash")

# output_files_hash is the hash of the (path, sha256) list of the files a code-bundle job wrote (see
# coordinator._output_files_hash). It is None for any other job, and a field that is None on a replica is skipped
# rather than compared, so a job without output files is judged on its output_hash alone, exactly as before.

# Numeric fields that legitimately vary between honest runs on
# different hardware (clock speed, thermal throttling, scheduling
# jitter, ...). Measured against `tolerance` and REPORTED
# (compare_results()'s "metric_outliers" / "max_deviation") but they do
# NOT decide agreement: timing says nothing about whether the
# computation was performed correctly, and letting it decide made
# honest replicas disagree -- 18 of 20 identical `echo hi` runs on two
# healthy nodes came out "disputed" on runtime alone. Also
# deliberately excludes cpu_percent/memory_percent/gpu_memory_used --
# those reflect the *node's* load, not the computation.
_TOLERANT_METRIC_FIELDS = ("runtime_seconds",)


def compare_results(
    results: List[Dict[str, Any]],
    tolerance: float = DEFAULT_TOLERANCE,
    mode: str = "exact",
    parameter: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Compare N replicas' execution results for agreement.

    Agreement is decided by the strict fields only (_STRICT_FIELDS --
    currently output_hash, which must match exactly on every replica).
    Timing-style metrics (_TOLERANT_METRIC_FIELDS) are measured and
    reported but never cause a disagreement; see the comment on that
    constant for why.

    Args:
        results: one dict per successful replica, each shaped like:
            {"output_hash": <str>, "metrics": {"runtime_seconds": ..., ...}}
            (see coordinator.py's _run_replicated_job for how these
            are built from the same `result`/output_hash values the
            single-node path already computes).
        tolerance: relative spread (0.02 == 2%) beyond which a metric
            is listed in "metric_outliers". Informational only.
        mode / parameter: see VERIFY_MODES and parse_verify_mode. In a
            tolerant mode each result also carries "output" (the printed
            text), every pair of replicas must match under the mode, and
            the returned dict gains "mode", "parameter" and "score" (the
            worst score over all pairs). output_files_hash stays strict.

    Returns:
        {
            "agree": bool,
            "compared_fields": [str, ...],   # the fields that decided "agree"
            "max_deviation": float,          # largest metric spread, 0.0 if none
            "mismatches": [{"field": ..., "values": [...]}, ...],
            "metric_outliers": [{"field": ..., "values": [...],
                                 "deviation": ..., "tolerance": ...}, ...],
        }

    Cases that are NOT agreement, returned as agree=False with an
    explicit reason rather than a silent True:
      - fewer than 2 results: a single, unwitnessed result.
      - no strict field present on every replica: nothing was
        actually compared, so there is nothing to agree ON. (Missing
        data on one replica is skipped rather than compared as
        None-vs-value, but only as long as at least one field remains.)
    """
    if len(results) < 2:
        return {
            "agree": False,
            "compared_fields": [],
            "max_deviation": 0.0,
            "mismatches": [{
                "field": None,
                "reason": f"only {len(results)} successful replica(s) to compare; need at least 2",
            }],
            "metric_outliers": [],
        }

    compared_fields: List[str] = []
    mismatches: List[Dict[str, Any]] = []

    tolerant: Dict[str, Any] = {}
    strict_fields = _STRICT_FIELDS
    if mode != "exact":
        strict_fields = tuple(f for f in _STRICT_FIELDS if f != "output_hash")
        compared_fields.append("output")
        scores: List[float] = []
        reason = ""
        for i, first in enumerate(results):
            for second in results[i + 1:]:
                if first.get("output") is None or second.get("output") is None:
                    ok, score, why = False, None, "a replica reported no output"
                elif first["output"] == second["output"]:
                    continue
                else:
                    ok, score, why = compare_outputs(first["output"], second["output"], mode, parameter)
                if score is not None:
                    scores.append(score)
                if not ok and not reason:
                    reason = why
        if reason:
            mismatches.append({"field": "output", "values": [r.get("output_hash") for r in results],
                               "reason": reason})
        worst = (min(scores) if mode == "cosine_similarity" else max(scores)) if scores else None
        tolerant = {"mode": mode, "parameter": parameter, "score": worst}

    for field in strict_fields:
        values = [r.get(field) for r in results]
        if any(v is None for v in values):
            continue
        compared_fields.append(field)
        if len(set(values)) > 1:
            mismatches.append({"field": field, "values": values})

    if not compared_fields:
        return {
            "agree": False,
            "compared_fields": [],
            "max_deviation": 0.0,
            "mismatches": [{
                "field": None,
                "reason": (
                    "no strict field (" + ", ".join(_STRICT_FIELDS) + ") was present "
                    "on every replica, so nothing could be compared"
                ),
            }],
            "metric_outliers": [],
        }

    # Informational only -- never affects "agree". The spread is taken
    # over the whole set and scaled by the largest magnitude, so it
    # doesn't depend on which replica happened to be listed first
    # (measuring against results[0] made the same two runtimes agree or
    # disagree depending on completion order).
    max_deviation = 0.0
    metric_outliers: List[Dict[str, Any]] = []
    for field in _TOLERANT_METRIC_FIELDS:
        raw_values = [r.get("metrics", {}).get(field) for r in results]
        if any(v is None for v in raw_values):
            continue
        try:
            values = [float(v) for v in raw_values]
        except (TypeError, ValueError):
            continue
        spread = max(values) - min(values)
        scale = max(abs(v) for v in values)
        deviation = 0.0 if spread == 0 else spread / scale
        max_deviation = max(max_deviation, deviation)
        if deviation > tolerance:
            metric_outliers.append({
                "field": field,
                "values": values,
                "deviation": deviation,
                "tolerance": tolerance,
            })

    return {
        "agree": len(mismatches) == 0,
        "compared_fields": compared_fields,
        "max_deviation": max_deviation,
        "mismatches": mismatches,
        "metric_outliers": metric_outliers,
        **tolerant,
    }


def build_execution_proof(
    witnesses: List[str],
    comparison: Dict[str, Any],
    replica_group_id: str,
) -> Dict[str, Any]:
    """
    Package a comparison result into the receipt-level
    "execution_proof" field attached to every replica's receipt.
    Kept as a small separate function (rather than inlined at each
    call site) so every replica in a group gets a byte-identical
    execution_proof block.
    """
    return {
        "type": "replicated",
        "replica_group_id": replica_group_id,
        "witnesses": list(witnesses),
        "agreement": comparison["agree"],
        "compared_fields": comparison["compared_fields"],
        "max_deviation": comparison["max_deviation"],
        "mismatches": comparison["mismatches"],
        # Only for a tolerant mode, so an exact-match proof is unchanged.
        **{k: comparison[k] for k in ("mode", "parameter", "score") if k in comparison},
    }
