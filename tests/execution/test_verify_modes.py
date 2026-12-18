"""Tolerant comparison of replica outputs (verify mode atol / cosine_similarity)."""
import json
import pathlib

import pytest

from gcon.execution.replication import (
    build_execution_proof, compare_outputs, compare_results, parse_verify_mode,
)

VECTORS = json.loads((pathlib.Path(__file__).parent / "compare_vectors.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("case", VECTORS, ids=[c["name"] for c in VECTORS])
def test_vectors(case):
    matches, _score, reason = compare_outputs(case["a"], case["b"], case["mode"], case["parameter"])
    assert matches is case["matches"], reason


@pytest.mark.parametrize("verify, expected", [
    ({"replicas": 2}, ("exact", None)),
    ({"replicas": 2, "tolerance": 0.02}, ("exact", None)),
    ({"atol": 1e-4}, ("atol", 1e-4)),
    ({"mode": "cosine_similarity"}, ("cosine_similarity", 0.999)),
    ({"mode": "cosine_similarity", "threshold": 0.9999}, ("cosine_similarity", 0.9999)),
])
def test_parse(verify, expected):
    assert parse_verify_mode(verify) == expected


@pytest.mark.parametrize("verify", [
    {"mode": "fuzzy"}, {"mode": "atol"}, {"atol": 0}, {"atol": -1}, {"atol": True}, {"atol": "1e-4"},
    {"atol": float("inf")}, {"mode": "cosine_similarity", "threshold": 0},
    {"mode": "cosine_similarity", "threshold": 1.5}, {"threshold": 0.9},
    {"mode": "cosine_similarity", "atol": 1e-4},
])
def test_parse_refuses(verify):
    with pytest.raises(ValueError):
        parse_verify_mode(verify)


def _replica(output, files=None):
    return {"output": output, "output_hash": str(hash(output)), "output_files_hash": files, "metrics": {}}


def test_exact_mode_result_is_unchanged():
    comparison = compare_results([_replica("0.1"), _replica("0.1000001")])
    assert comparison["agree"] is False
    assert comparison["compared_fields"] == ["output_hash"]
    assert "mode" not in comparison
    assert "mode" not in build_execution_proof(["a", "b"], comparison, "j")


def test_tolerant_mode_agrees_and_records_how():
    comparison = compare_results([_replica("0.1"), _replica("0.1000001")], mode="atol", parameter=1e-4)
    assert comparison["agree"] is True
    proof = build_execution_proof(["a", "b"], comparison, "j")
    assert (proof["mode"], proof["parameter"]) == ("atol", 1e-4)


def test_every_pair_must_match():
    # each neighbour is within atol of the first, but the two ends are not within it of each other
    replicas = [_replica("1.0"), _replica("1.6"), _replica("0.4")]
    assert compare_results(replicas, mode="atol", parameter=1.0)["agree"] is False


def test_output_files_stay_strict():
    comparison = compare_results([_replica("0.1", "aa"), _replica("0.1", "bb")], mode="atol", parameter=1.0)
    assert comparison["agree"] is False
    assert [m["field"] for m in comparison["mismatches"]] == ["output_files_hash"]
