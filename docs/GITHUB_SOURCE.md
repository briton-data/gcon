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
  organization. The key comes from `GCON_SECRETS_KEY` (or, if that is unset, a key file at `GCON_SECRETS_KEY_PATH`,
  default `./keys/secrets.key`, as for the callback secret). **Set `GCON_SECRETS_KEY` explicitly on Railway**; without it, a redeploy that loses the key file
  makes every saved token unreadable, and the organization has to save it again.
- **In use:** decrypted only inside the coordinator, sent to the fetch process on its standard input, and handed to
  the two git commands that talk to GitHub through the environment (`http.extraheader`), never on a command line and
  never written to `.git/config`. The fetch process runs with a minimal environment (no coordinator secrets).
- **From the CLI:** `gcon github-token set` reads `$GCON_GITHUB_TOKEN`, or stdin (a hidden prompt on a terminal). The
  command accepts no token argument, so it cannot end up in shell history or a process list.
- Use a fine-grained token with read-only "Contents" access to just the repositories you will run.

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

The signed receipt already binds the exact content: it records `code_bundle_hash`, and the bundle is the commit's
files. Recording the repository and commit in the receipt itself is **a receipt change and is not built yet**; it
waits for approval (proposed signed fields: `source_repo`, `source_commit`).

## Tests

`tests/cluster/test_github_fetch.py` (packing against a local git repository, process limits against a stand-in
`git`, token handling), `tests/api/test_github_source_api.py` (routes, submit flow, the token never leaking),
`tests/sdk/test_client_github.py`, `cli/tests/test_github.py`. One live check against a public repository runs only
with `GCON_TEST_NETWORK=1`.
