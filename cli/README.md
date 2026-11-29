# gcon-cli (v0.2, standalone)

A small command-line client for the GCON public API. It changes nothing in the GCON core:
it only calls endpoints the web app already uses (`POST /jobs`, `GET /jobs/{id}`, `GET /receipts/{id}`).

## Install and try (nothing is sent until you drop --dry-run)

    pip install -e .
    export GCON_API_KEY=gcon_...            # Developer > API Keys
    export GCON_URL=https://gcon-web.vercel.app   # optional, this is the default

    gcon check -f examples/gcon.yaml        # validate offline, show the request
    gcon run --dry-run -- python train.py   # show what would be submitted
    gcon run -- echo hello                  # submit, wait, print the receipt
    gcon run -f gcon.yaml --require-verified
    gcon receipt job_0123abcd

## Shadow mode: try it without risking anything

    gcon shadow -- python eval.py --split test

Your command runs exactly as before (stdin and stderr untouched, stdout streamed live) and **its exit code is always
the exit code of `gcon shadow`**. In the background GCON runs a copy. When yours ends, the CLI compares your stdout
with GCON's `output_hash` (GCON hashes stdout) and prints `matched`, `differs` or `not_comparable` to stderr.
GCON problems (no key, no worker, timeout, failed copy) can never change your result. `--report r.json` writes a report.

Limits today: GCON's copy runs in a generic container with no access to your files, so only self-contained commands
can match. A failed GCON copy is reported as `not_comparable`, never as a mismatch. Different timestamps or paths
also give `differs`. Output over 5 MiB is not comparable (GCON truncates it).

## GitHub Action

`action.yml` in this folder (`cli/` of the gcon-rebuild repo, used as `YOUR-ORG/gcon-rebuild/cli@<sha>`). See `examples/github-workflow.yml`. Modes `run` (gate the build on the verdict)
and `shadow`. Outputs: `job_id`, `receipt_id`, `verdict`; the receipt summary is added to the job summary page.
Inputs reach the shell only through environment variables, and the command is split with `shlex` (no `eval`).
Pin the action to a full commit SHA. The API key goes in a repository secret.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Completed and the verdict is not blocked |
| 1 | Job failed or was cancelled |
| 2 | Verdict blocked (`--fail-on`, default `disputed,invalid,attestation_mismatch,policy_violation`, or `--require-verified`) |
| 3 | Spec error or GCON refused the job (nothing queued), or duplicate without `--rerun` |
| 4 | Auth, plan limit, rate limit, or no worker |
| 5 | Network or timeout. The job may exist; the same idempotency key returns it |

## What the spec supports today

`version, name, command, resources (gpu, min_vram_gb, min_cpu_cores), stages, verify (replicas, tolerance), callback_url`.

`image, code, inputs, outputs, env, secrets, network` are in the integration spec but the API cannot do them yet.
The CLI **refuses** them with an explanation instead of ignoring them, so a spec never claims more than GCON records.

## Behaviors worth knowing

- **Idempotency:** one key per invocation, reused by retries, so a lost response never creates a second job. In GitHub Actions or GitLab CI the key is stable per run and attempt.
- **Duplicates:** the API refuses the same command twice (409 `duplicate_job`); pass `--rerun` to run it again, like the web form's confirm.
- **Spec hash:** printed for your records. GCON does not store it yet, so it is not evidence.
- **Honest summary:** a run without `verify` prints that the verdict rests on GCON's and the worker's own signatures.

## Not verified

Tested with unit tests and a fake API only (30 tests, `python -m unittest discover -s tests`). Not run against the live API from where this was written (no network). The GitHub Action has been checked as valid YAML only; it has not run on a real runner. Try `--dry-run` first, then one `echo` job, then shadow mode on a harmless command.
