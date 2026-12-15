# gcon-cli (v0.2, standalone)

A small command-line client for the GCON public API. It changes nothing in the GCON core:
it only calls endpoints the web app already uses (`POST /jobs`, `GET /jobs/{id}`, `GET /receipts/{id}`).

## Install and try (nothing is sent until you drop --dry-run)

    pip install -e .
    export GCON_API_KEY=gcon_...            # Developer > API Keys
    export GCON_URL=https://gcon-web.vercel.app   # optional, this is the default

    gcon check -f examples/gcon.yaml        # validate offline, show the request
    gcon run --code . --dry-run -- python train.py   # show what would be submitted (and the code's hash)
    gcon run --code . -- python train.py             # upload this folder, submit, wait, print the receipt
    gcon run --code . --out results -- python train.py   # also download the files the job wrote
    gcon run --code . --wheels requirements.txt -- python train.py   # packages installed on the worker, offline
    gcon run --code . -f gcon.yaml --require-verified
    gcon receipt job_0123abcd

## Your code, packages and output files

A job is a command run inside your code. `--code DIR` zips the folder (left out: `.git`, `__pycache__`, `*.pyc`, `.venv`,
`venv`, whatever `.gitignore` ignores when the folder is in a git repository, and whatever the folder's `.gconignore` lists), uploads it with `POST /code-bundles` and submits the job with the hash. The same folder always gives the same zip.
The command runs in `/work` on the worker, which has no network. Symbolic links are refused, and a `.gcon` folder is
reserved. The server limits the size (placeholders: 50 MB zipped, 200 MB unpacked, 10 000 files).

`--wheels requirements.txt` runs `pip download` now, on your machine, for the worker's Python and platform
(`--wheels-python 3.12`, `--wheels-platform manylinux2014_x86_64` by default; change them if the operator changed the worker image),
puts the wheels in the upload and has the worker install them offline before your command. Every package needs a prebuilt wheel.

Files your job writes to `/gcon_io/outputs` (also in `$GCON_OUTPUT_DIR`) come back with the receipt. `--out DIR`
downloads them to `DIR/<job id>/`; each file is checked against the sha256 in the signed receipt and is not saved if it differs.

### What is left out: `.gitignore` and `.gconignore`

Inside a git repository the list of files comes from git itself (tracked files plus new ones that `.gitignore` does not ignore), so
`.env`, build output and the like stay on your machine. Outside one, `.gitignore` is not read. A `.gconignore` in the folder adds more, in
both cases: one pattern per line, `#` comments, `name` (a file or folder of that name at any depth), `dir/` (a folder), `/path` or `a/b`
(from the top of the folder), `*` and `?`. A line starting with `!` is refused, not guessed. Without either, only the built-in list
applies, so put secrets in one of them. Files already committed are bundled even if a later `.gitignore` line names them (that is how git
treats them). If everything is ignored the command stops with "has no files to upload".

## Your code from GitHub

`gcon run --github owner/repo@ref -- python train.py` runs a repository instead of a folder: the ref is a branch, a tag or a
full commit SHA, and GCON fetches exactly that commit itself (nothing is uploaded from your machine). The command prints the
commit the ref resolved to. Do not combine it with `--code` or `--wheels`.

A private repository needs your organization's GitHub token, saved once:

    export GCON_GITHUB_TOKEN=...      # or pipe it in: echo "$TOKEN" | gcon github-token set
    gcon github-token set             # also: gcon github-token status | delete

The signed receipt records the exact commit (`source_commit`). The repository's name is left out unless you add `--include-repo-in-receipt`, because receipts are shared with third parties.

The token is read from `$GCON_GITHUB_TOKEN` or stdin (a hidden prompt on a terminal), never from an argument, and cannot be
read back from GCON. See `docs/GITHUB_SOURCE.md`.

`gcon shadow --code DIR` and the GitHub Action's `code` input (default `.`, the checked-out repository) attach code the same way. Without it the API refuses their jobs (shadow reports `not_comparable`).
`--code` is required except with `--dry-run`. The spec file fields `code` and `outputs` are still refused: use the flags.

## Shadow mode: try it without risking anything

    gcon shadow --code . -- python eval.py --split test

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

Tested with unit tests and a fake API only (89 tests, `python -m unittest discover -s tests`). Not run against the live API from where this was written (no network). The GitHub Action has been checked as valid YAML only; it has not run on a real runner. Try `--dry-run` first, then one `echo` job, then shadow mode on a harmless command.
