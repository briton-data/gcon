# Receipts and replicated runs: what they say, and what they do not

## A receipt

Every successful job gets a receipt, made by the coordinator when the result arrives. It has three kinds of content:

| Part | Signed by | What it says |
|---|---|---|
| `proof` (job id, node, status, input hash, output hash, runtime, GPU, metrics, and for a code-bundle job the bundle hash, the output-file list and, for a GitHub source, the commit) | the coordinator's HMAC key | GCON recorded these values for this job and has not changed them since. The coordinator refuses to sign if the node identity on the connection disagrees with the node the job was sent to. |
| `worker_attestation` (job, attempt, node, hash of the command it received, hash of its own output, status, the backend it ran in, and for a container job the image and image id) | the **worker's** own key | The worker says this. It can be checked with the public key stored beside it, without GCON's key. It is the worker's claim: a dishonest worker can sign something false, and the signature then proves who lied. |
| `usage`, `policy_report`, `execution_proof` (replica agreement), `trace_id` | nothing | Reported alongside, outside the signature. `usage` is whatever the job's own code reported about itself. |

**`verified: true` means the signature is intact.** It does not mean the computation was correct, and a third party who does not hold GCON's key cannot check the coordinator's part. That needs the coordinator, or a copy of the key. The only independent evidence GCON offers is agreement between replicas, below. There is no zero-knowledge or hardware (TEE) proof.

### Where receipts are kept, and what can go wrong

- A job is marked `completed` only after its receipt has been created (or creation has failed, see below), so a client that sees `completed` can fetch the receipt unless creation failed.
- The receipt is then saved to the database. The save is tried three times. If it still fails, the coordinator records an event of type **`receipt_persist_failed`** (job id, node, error) and the receipt exists only in memory until the next restart. The job is not failed.
- If a receipt cannot be created at all, the job still completes, has no `receipt_id`, and the coordinator records **`receipt_generation_failed`**. The staff per-client usage summary counts such jobs (`completed_jobs_missing_receipt`). Search the event log for either event type to find them.
- **The signing key.** Receipts are signed with the key in `GCON_HMAC_KEY_PATH` (default `keys/hmac_secret.key`). Rotating it keeps the old keys, so old receipts still verify. If the file is lost, old receipts can no longer be verified and nobody can recreate it, and the same key is the root of the encryption of stored webhook secrets. Back it up apart from the database, and restrict who can read the backup.

## Replicated runs (`verify`)

A job submitted with `verify: {"replicas": N}` (N at least 2) runs on N different workers at the same time. Each successful replica gets its own receipt.

- **What is compared:** the hash of each replica's **standard output**, exactly. Nothing else decides agreement. Runtime and GPU metrics are reported, never compared for agreement. A job whose output differs from run to run (a timestamp, a random seed, a process id) is reported as disputed every time. **Files a job writes (its output files) are not compared.** Each replica's receipt lists its own files with hashes, so they can be compared by hand, but GCON does not do it.
- **The verdict** is on the job (`verification`) and in a webhook: `agreed`, `disputed` (outputs differ, or fewer than two replicas finished, which the `mismatches` entry says in words), or `unavailable` (the comparison itself failed).
- **A disputed job still has status `completed`**, so billing and existing clients keep working. A client that cares must look at `verification.outcome`. A second webhook, `EXECUTION_DISPUTED`, is sent for it.
- **`requested` and `incomplete`:** the record shows how many replicas were asked for and whether fewer finished. `agreed` with `incomplete: true` means the replicas that finished agree, which is weaker than all N agreeing. The replicas that failed are in `replica_failures` on the job. A lost replica is not replaced.
- **What agreement does and does not show:** that independent workers produced the same stdout from the same command. It does not show the answer is right, and workers run by one party can agree on a wrong answer. Cost: N times the compute, and N workers free at the same moment (the job waits until they are).
