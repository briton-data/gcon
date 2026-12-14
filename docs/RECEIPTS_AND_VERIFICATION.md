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

- **What is compared:** the hash of each replica's **standard output**, exactly, and for a job that ran a code bundle also a hash of the **files it wrote** (each file's path and sha256, in path order; a replica that wrote nothing differs from one that wrote something). Runtime and GPU metrics are reported, never compared for agreement. A job whose output differs from run to run (a timestamp, a random seed, a process id, in what it prints or in a file it writes) is reported as disputed every time. A job with no code bundle has no tracked files and is judged on its output alone.
- **A lost replica is replaced.** If a worker drops or the transport fails mid-run (the dispatch raises, as opposed to a job whose own code fails), the replica is re-run at once on another worker that has not run this job, so N-way verification still gets N. At most N replacements per job, none after a cancel. A job that fails on its own code is not re-run. If no other worker is free, nothing waits for one: the verdict is recorded as incomplete. The replaced replicas are listed on the job (`replica_replacements`), the lost ones in `replica_failures`, and each replacement is an event of type `replica_replaced` (`replica_replacement_unavailable` when there was nobody).
- **The verdict** is on the job (`verification`) and in a webhook: `agreed`, `disputed` (outputs or files differ, or fewer than two replicas finished, which the `mismatches` entry says in words), or `unavailable` (the comparison itself failed).
- **A disputed job still has status `completed`**, so billing and existing clients keep working. A client that cares must look at `verification.outcome`. A second webhook, `EXECUTION_DISPUTED`, is sent for it.
- **`requested`, `incomplete`, `replaced`:** the record shows how many replicas were asked for, whether fewer finished, and how many lost ones were re-run. `agreed` with `incomplete: true` means the replicas that finished agree, which is weaker than all N agreeing.
- **What agreement does and does not show:** that independent workers produced the same stdout and files from the same command. It does not show the answer is right, and workers run by one party can agree on a wrong answer. Cost: N times the compute (more when a replica is replaced; only replicas that finish are billed, as each receipt is), and N workers free at the same moment (the job waits until they are).

## Assurance

Every receipt gets one **assurance level**, computed when it is read (`gcon.execution.assurance`), from four signals and taking the worst that applies: `invalid` (the signature does not check out; nothing else is weighed), `disputed` (replicas disagreed), `attestation_mismatch` (the worker's own signature failed), `policy_violation` (the job exceeded a configured limit), `verified` (every signal that applies passed; the only level where `assured` is true). A signal that does not apply (no replicas asked for, an older worker with no attestation) is skipped, not counted as passed.

**The policy check** (`policy.json`: maximum runtime, CPU and memory, GPU requirement) runs on each receipt after the job has finished, so a violation cannot stop the job; it is a signal on the receipt, a `policy_violation` event, and a count. **The result of each check is stored** (table `policy_evaluations`, one row per receipt, so a replicated job has one per replica), and the staff dashboard's Assure counts are read from it: they survive a restart of the coordinator. They cover receipts checked since that table was created (migration 23): older receipts have no stored result and are not guessed at, so `evaluated` can be lower than the number of receipts. A result that cannot be saved is an event of type `policy_result_persist_failed`; the job is not affected. A coordinator running without a database keeps the counts in memory only, and they start again at zero.

The check judges what the job reported about itself (its runtime and metrics) against the limits in force when it ran. Changing `policy.json` later does not re-judge old receipts.

