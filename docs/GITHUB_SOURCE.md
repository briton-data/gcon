# Running code from GitHub

A job can run a GitHub repository instead of an uploaded folder. This is stage 2 of "use my repo"; stage 1 is the
uploaded bundle ([API.md](API.md), "Your code").

```
gcon github-token set                       # once, for private repositories
gcon run --github acme/tools@main --name train-1 -- python train.py
```

or `POST /jobs` with `"github": "acme/tools@main"`.

## What happens

1. **Check.** `owner/repo@ref` is checked against strict patterns. There is no field for a host or a URL: the only
   place GCON can ever contact is `https://github.com/<owner>/<repo>.git`.
2. **Resolve.** The ref becomes one full 40-character commit SHA: a full SHA is used as is; a tag or branch name is
   looked up (a tag wins over a branch of the same name, like git); a short SHA works only if it is the tip of exactly
   one branch or tag. Anything else is refused with a message asking for a branch, a tag or the full SHA.
3. **Fetch.** Exactly that commit, depth 1, no tags, no submodules, in a **separate process** and a temporary folder
   (`src/gcon/cluster/github_fetch.py`, run by `github_source.py`).
4. **Pack.** The zip is built straight from git's object store. Nothing is ever checked out, so no hook, filter, LFS
   smudge or `.gitattributes` rule can run. The zip is deterministic (fixed dates and modes, sorted names): the same
   commit is always the same bytes and the same hash.
5. **Store.** The zip goes through the same validation and into the same hash-addressed store as an upload
   (`code_store.put`). The job gets that hash as its `code_bundle`; the **worker pulls it exactly as before**.
6. **Clean up.** The temporary folder is deleted whether the fetch worked or not.

The job record and the submit response carry `source: {type, repo, ref, commit}`; `gcon run` prints
`github acme/tools@main resolved to commit <sha>`.

## The token

Each organization can save one GitHub token (`PUT /github-token`, `gcon github-token set`, Settings → Security in the
web app). It is **write-only**: it can be set, checked (`GET`: saved or not, and since when) and deleted. No route
returns it, and it is never in a log line, an error message, a receipt, a webhook or any message to a worker.

- **At rest:** sealed with Fernet (`gcon.persistence.secret_box`) in the control-plane settings, one row per
  organization. The key comes from `GCON_SECRETS_KEY`, which is **required on Railway and Kubernetes**: the coordinator
  refuses to start without it (see [DEPLOYMENT.md](DEPLOYMENT.md), "`GCON_SECRETS_KEY` is required"). The key file at
  `GCON_SECRETS_KEY_PATH` is for local development and tests only. There is **no key rotation**: GCON cannot re-encrypt
  stored tokens under a new key yet, so do not change the key once tokens are stored.
- **In use:** decrypted only inside the coordinator, sent to the fetch process on its standard input, and handed to
  the two git commands that talk to GitHub through the environment (`http.extraheader`), never on a command line and
  never written to `.git/config`. The fetch process runs with a minimal environment (no coordinator secrets).
- **From the CLI:** `gcon github-token set` reads `$GCON_GITHUB_TOKEN`, or stdin (a hidden prompt on a terminal). The
  command accepts no token argument, so it cannot end up in shell history or a process list.
- Use a fine-grained token with read-only "Contents" access to just the repositories you will run.

## The GitHub App (private repositories without a personal token)

An organization can instead install the GCON GitHub App (read-only **Contents**, only the repositories it picks). GCON keeps
only the installation id. For a job that names `owner/repo@ref`, the coordinator mints a token for that one repository
(about an hour, read-only) and uses it exactly where a saved personal token would go. The App is tried first when the
repository belongs to the account the App is installed on and the App can read it; otherwise the saved personal token (or
none, for a public repository) is used as before. If GitHub or the App's key is broken, the job is refused with a clear
error rather than silently using something else.

Connecting is proved, not trusted. `POST /github-app/start` (a signed-in GCON user) returns the GitHub install address.
GitHub then returns the browser to the App's **callback URL** with `code` and `installation_id`; the website sends them to
`POST /github-app/complete`. GCON exchanges the code, requires the signed-in GitHub user to have that installation, requires
the installation to belong to this App and not be suspended, then discards the GitHub user's token. **GitHub does not send
the `state` back when "Request user authorization during installation" is on**, so the protection against a forged
callback is a pending record: `complete` is accepted only from the same GCON user who started, once, within ten minutes
(a `state` that does come back is also checked). One installation can be connected to one GCON organization only.
`DELETE /github-app` forgets it here; uninstalling is done on GitHub.

App settings: Contents read-only, Metadata read-only, no other permissions, webhook off, "Request user authorization
(OAuth) during installation" on, **Callback URL** = the website's GitHub callback page (GitHub does not use the Setup URL
in this mode). Variables: see `docs/DEPLOYMENT.md`. Tests: `tests/api/test_github_app_api.py` (GitHub replaced by a
stand-in). **Not verified against real GitHub:** the exact fields of the live responses were written from GitHub's
documentation, not exercised.

## Limits (placeholders to confirm)

| Setting | Default | Meaning |
|---|---|---|
| `GCON_GITHUB_CLONE_TIMEOUT_SECONDS` | 120 | whole fetch, resolve to packed zip |
| `GCON_GITHUB_MAX_FETCH_BYTES` | 200 MB | what git may download; the process is killed beyond it |
| `GCON_GITHUB_MAX_CONCURRENT_CLONES` | 3 | fetches running at once; more wait up to 30 s, then `503` |
| `GCON_CODE_BUNDLE_MAX_BYTES`, `_MAX_UNPACKED_BYTES`, `_MAX_FILES` | 50 MB, 200 MB, 10 000 | the same bundle limits an upload has |

## Good to know

- **The coordinator needs the `git` program.** If it is not installed the job is refused with "not available on this
  deployment" and the reason is logged. The coordinator image is not built from `docker/Dockerfile` (that is the
  worker image): check that git is present on whatever Railway builds.
- A job takes its code **at submit time**. A branch that moves later does not change a job already submitted: the
  commit in `source` is what ran.
- Symbolic links and submodule entries are left out (listed in `source.skipped`). Git LFS files stay as pointer
  files. Python packages: this stage does not pack wheels, and the worker has no network, so a repository whose job
  needs `pip install` must carry what it needs (or use `gcon run --code . --wheels`).
- Only github.com. GitHub Enterprise and other hosts are not supported.
- The fetch runs during the submit request. Cheap checks (the plan's concurrent-job cap, command rules) still run
  after it, so an organization over its cap pays for one fetch before being told so.

## Receipts

`code_bundle_hash` stays the authoritative binding: it is the hash of the exact bytes the worker ran, and the bundle is
the commit's files. On top of it, the signed proof of a job whose code the coordinator fetched from GitHub carries
provenance:

| Field | When | Value |
|---|---|---|
| `source_commit` | always, for a `github` job | the full 40-character commit SHA that **git reported** after the fetch. Never a branch name, never the text the submitter typed |
| `source_repo` | only if the job was submitted with `include_repo_in_receipt` | `owner/repo` |

- **Only what the coordinator itself fetched.** The commit comes from the fetch process, which reads it back from git
  (`rev-parse FETCH_HEAD`) and refuses if it is not the commit asked for; the coordinator refuses any answer that is not
  a full lowercase SHA; and the signer refuses to sign anything else. A job with an uploaded bundle has neither field.
- **Absent, not null.** The fields exist only when they apply. Every receipt made before this, and every job that did not
  come from GitHub, is signed and checked exactly as before. The signature is an HMAC over whatever fields the proof has,
  so no verifier needs a list of fields and there is no receipt schema version to bump: removing `source_commit` from a
  new receipt, or changing it, breaks the signature (tested), and an old receipt verifies as it always did (tested).
- **The repository name is opt-in.** Receipts are shared with third parties and a private repository's name could leak,
  so `source_repo` is left out unless the customer asks: `include_repo_in_receipt: true` on the job, `--include-repo-in-receipt`
  in the CLI, `include_repo_in_receipt=True` in the SDK. It is a per-job choice (default off) and only valid with `github`
  (`400` otherwise). The commit SHA alone is always recorded.
- Both single-worker and replicated (verified) jobs get the fields; `GET /receipts/{id}` shows them in `proof`.

## Tests

`tests/cluster/test_github_fetch.py` (packing against a local git repository, process limits against a stand-in
`git`, token handling), `tests/api/test_github_source_api.py` (routes, submit flow, the token never leaking),
`tests/sdk/test_client_github.py`, `cli/tests/test_github.py`. One live check against a public repository runs only
with `GCON_TEST_NETWORK=1`.
