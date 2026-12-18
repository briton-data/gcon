# GCON Python SDK

Official Python client for the [GCON](../README.md) Public API (`/api/v1`).

## Install

From this directory:

```bash
pip install -e .
```

Or just copy `gcon_sdk/` into your project — its only dependency is `requests`.

## Getting an API key

1. Log in to the GCON dashboard.
2. Go to **Management → API Keys → Create Key**.
3. Choose scopes (`View monitoring` for read-only, `Submit workflows` to submit/cancel jobs).
4. Copy the secret shown — it's only displayed once.

## Usage

```python
from gcon_sdk import GconClient

client = GconClient(api_key="gcon_...", base_url="http://localhost:8000")

# Read cluster state
print(client.get_cluster())
print(client.list_nodes())
print(client.get_health())

# Submit and track a job. GCON generates the job's id and returns it; the
# first argument is only your own label (stored as `client_reference`).
code = client.upload_code_bundle("code.zip")["code_bundle"]   # every job needs code (or github=...)
job = client.submit_job("job-42", "python train.py", code_bundle=code)
print(client.get_job(job["job_id"]))
print(client.list_jobs(client_reference="job-42"))   # find jobs by your label

# Run a GitHub repository instead of an uploaded bundle (a branch, a tag or a full commit SHA).
# The response says which commit the ref resolved to. Private repositories need a saved token,
# which is write-only: it can be set, checked and deleted, never read back.
client.set_github_token(os.environ["GITHUB_TOKEN"])
job = client.submit_job("job-43", "python train.py", github="acme/tools@main")   # receipt gets source_commit;
                                                                                 # add include_repo_in_receipt=True for source_repo too
print(job["source"])                # {"type": "github", "repo": "acme/tools", "ref": "main", "commit": "4f9c..."}
print(client.github_token_status()) # {"configured": True, "updated_at": "..."}
client.delete_github_token()

# Resourced jobs (matched against node capabilities before dispatch)
client.submit_job("job-gpu-1", "python train.py",
                   kind="resourced", requires={"gpu": True, "min_vram_gb": 12})

# Staged jobs (the job's own code reports progress checkpoints)
client.submit_job("job-staged-1", "python long_pipeline.py",
                   kind="staged", stages={"expected": 5})

# Replicated/verified jobs (runs on N independent nodes, compares results)
# (`tolerance` only reports runtime spread; it does not change what must match)
client.submit_job("job-verified-1", "python eval.py", code_bundle=code,
                   verify={"replicas": 2, "tolerance": 0.02})

# Accept float noise between chips: atol, or cosine similarity of the numbers
client.submit_job("job-verified-2", "python eval.py", code_bundle=code,
                   verify={"replicas": 2, "atol": 1e-4})
client.submit_job("job-verified-3", "python embed.py", code_bundle=code,
                   verify={"replicas": 2, "mode": "cosine_similarity", "threshold": 0.999})

# Cancel it
client.cancel_job(job["job_id"])

# Workflows: a DAG of jobs with dependencies between them. Each job_id here is
# a label for depends_on; the response maps labels to the ids GCON generated.
client.submit_workflow("wf-1", jobs=[
    {"job_id": "fetch", "command": "python fetch.py"},
    {"job_id": "train", "command": "python train.py", "depends_on": ["fetch"]},
])

# Workflows, receipts, artifacts
print(client.list_workflows())
print(client.list_receipts())
print(client.list_artifacts())

# Your plan (Standard/Pro/Enterprise), its limits, and jobs in flight
print(client.get_plan())

# GCON-hosted workers: list, request (up to your plan), release
print(client.list_worker_leases())
leases = client.request_workers(1)
client.release_worker(leases[0]["lease_id"])

# Billing (read-only): price list, usage preview, issued invoices
print(client.get_pricing())
print(client.get_usage("2026-10-01", "2026-11-01"))   # or no arguments: this month
print(client.list_invoices())
```

Use it as a context manager to close the underlying HTTP session automatically:

```python
with GconClient(api_key="gcon_...") as client:
    print(client.list_jobs())
```

## Error handling

All non-2xx responses raise `gcon_sdk.GconAPIError`, which carries `.status_code` and `.detail`:

```python
from gcon_sdk import GconClient, GconAPIError

client = GconClient(api_key="gcon_...")
try:
    client.get_job("job_does_not_exist")
except GconAPIError as e:
    print(e.status_code, e.detail)  # 404
```

## API reference

Full interactive docs (Swagger UI) are available at `{base_url}/api/v1/docs`,
and the raw OpenAPI schema at `{base_url}/api/v1/openapi.json`.
