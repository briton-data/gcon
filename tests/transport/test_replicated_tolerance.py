"""
End-to-end over real gRPC and two real agents: replicas that print slightly different numbers are
disputed by default and agree under a tolerance, and each replica's receipt carries what is needed
to check that again offline (the signed payload and that replica's own output).
"""
import hashlib
import sys

import pytest

from tests.transport.conftest import wait_until
from tests.transport.test_grpc_transport import _start_agent
from tests.transport.test_worker_attestation import coordinator_over_grpc  # noqa: F401  (fixture)

# Each run prints a number that differs from the other replica's by far less than 1e-4.
COMMAND = f'{sys.executable} -c "import os; print([0.5 + os.getpid() * 1e-12, 0.25])"'


@pytest.mark.parametrize("verify, outcome", [
    ({"replicas": 2}, "disputed"),
    ({"replicas": 2, "atol": 1e-4}, "agreed"),
    ({"replicas": 2, "mode": "cosine_similarity", "threshold": 0.999}, "agreed"),
])
def test_tolerance_decides_the_verdict(coordinator_over_grpc, tmp_path, verify, outcome):  # noqa: F811
    coordinator, transport, address, cert_dir = coordinator_over_grpc
    names = {"node-tol-1", "node-tol-2"}
    daemons = [_start_agent(name, address, cert_dir, tmp_path) for name in sorted(names)]
    try:
        assert wait_until(lambda: names <= {n.node_id for n in coordinator.registry.available_nodes()}
                          and names <= set(transport.list_node_ids()))
        coordinator.submit_job("job-tol", COMMAND, verify=verify)
        assert wait_until(lambda: coordinator.jobs["job-tol"]["status"] == "completed", timeout=20)
        assert coordinator.jobs["job-tol"]["verification"]["outcome"] == outcome

        receipts = coordinator.replica_receipts["job-tol"]
        details = [coordinator.get_receipt_detail(r["receipt_id"]) for r in receipts]
        assert len(details) == 2
        for detail in details:
            assert detail["worker_attestation"]["verified"] is True
            assert detail["worker_attestation"]["payload"]["output_hash"] == detail["output_hash"]
            # each replica shows its OWN output, not the primary's
            assert hashlib.sha256(detail["output"].encode()).hexdigest() == detail["output_hash"]
            # the replication signal, not the overall level: a slow machine can add an unrelated
            # runtime-policy finding to the level
            assert detail["assurance"]["signals"]["replication"]["passed"] is (outcome == "agreed")
            if outcome == "disputed":
                assert detail["assurance"]["level"] == "disputed"
    finally:
        for daemon in daemons:
            daemon.stop()


def test_unusable_mode_is_refused_at_submission(coordinator_over_grpc):  # noqa: F811
    coordinator = coordinator_over_grpc[0]
    with pytest.raises(ValueError, match="atol"):
        coordinator.submit_job("job-bad", "echo hi", verify={"replicas": 2, "mode": "atol"})
    assert "job-bad" not in coordinator.jobs
