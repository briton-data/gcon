# Sandboxed workers

Who can run what is decided by **declared and verified execution capability**, not by who owns the machine.

| Worker | Sandboxed | Can receive customer (public API / organization) jobs? |
|---|---|---|
| GCON-managed worker | yes | yes |
| Customer worker with a supported sandbox | yes | yes (their own organization's jobs) |
| Customer worker, unsandboxed | no | **no** |
| Internal trusted worker | no | **internal jobs only**, and only with `GCON_SANDBOX_POLICY=trusted` on the coordinator |

(A job is still only dispatched to a worker of its own organization; sharing one pool across organizations is a separate decision.)

## How "sandboxed" is established

1. **The worker proves it to itself.** At startup, a worker with `GCON_EXECUTION_BACKEND=docker` runs a throwaway container built the same way every job's is, and checks from inside it: no Linux capabilities, `no-new-privileges`, no network interface but loopback (when the network is `none`), a writable job IO directory, and none of the worker's credential directories visible. If any check fails, or Docker can't be reached, the worker **exits** instead of starting.
2. **It declares it.** Only after the probe passes does it register with `sandbox=docker` and `sandbox_verified=1`. A worker that sends only the first (an older build) counts as unsandboxed.
3. **The coordinator checks the receipt of every public job.** The worker signs, per job, which backend it used. If a job required a sandbox and the result is missing that signed statement, doesn't verify against the node's registered key, is about another job/node, or says anything other than `docker`, the result is rejected, the job fails, and the node is **quarantined** until staff clear it.

Limit: a worker that lies inside its own signature can't be caught by this. It makes the lie attributable to that node's key; it can't prove what a stranger's machine really ran.

## The worker image

`docker/Dockerfile` ships the Docker CLI and defaults to the docker backend. It does not contain a daemon: point it at one with `DOCKER_HOST`. `docker/docker-compose.worker.yml` runs a private `docker:dind` daemon next to it.

- `GCON_JOB_IO_ROOT` (default `/var/lib/gcon/jobio` in the image) must be a volume shared **at the same path** with the daemon, because `-v <path>:/gcon_io` is resolved by the daemon.
- A job submitted with a code bundle gets two more mounts, both inside the per-job directory under `GCON_JOB_IO_ROOT`: the unpacked code at `/work` (the working directory) and `/gcon_io/outputs`. The worker pulls the bundle from the coordinator over its own authenticated connection, checks its sha256 against the one it was assigned, and refuses it (same checks as the coordinator: no `..` or absolute names, no symbolic links) before unpacking. After the job it uploads what is in `outputs` before reporting the result; links and anything that is not a plain file are skipped, because the job wrote that directory. A worker on the subprocess backend refuses a bundle job. The container still has `--network none`; offline packages in the bundle (`.gcon/wheels`) are installed with `pip --no-index` first.
- The worker's cert/key directory is never mounted into job containers. The executor refuses to start a job if the job IO directory overlaps it.
- Don't mount the host's `/var/run/docker.sock` into the worker unless you accept that a compromised worker then controls the host. The compose file avoids that by giving the worker its own daemon.
- Prefer a rootless Docker daemon, and block the cloud metadata address (`169.254.169.254`) on the host.

## What the sandbox guarantees, and what it does not

A job on a Docker worker runs in a container that has, by construction (`docker_executor.build_docker_run_command`, the same command for every job and for the start-up probe):

- no Linux capabilities, and no way to gain privileges (`--cap-drop ALL`, `no-new-privileges`);
- no network unless the operator chose one (`GCON_JOB_DOCKER_NETWORK`; `host` is refused);
- at most 512 processes, and a memory cap (90% of the machine's RAM unless set);
- one writable host directory, private to that run, mounted at `/gcon_io`; and the job's own code at `/work`. A mount that overlaps the worker's certificate or key directory is refused before any container starts;
- a name of its own (`gcon-job-<job id>`) so it can be stopped or killed by name.

It does **not** give you:

- protection against a kernel-level container escape. This is a container, not a micro-VM;
- a read-only root filesystem: a job can write anywhere inside its own container, which disappears when the job ends;
- proof, to anyone but this coordinator, that a worker really ran Docker. The worker signs that it did (see above); a dishonest worker could sign it falsely;
- anything about what the code does with its output. GCON records and hashes it; it does not judge it.

**Not yet verified on a real daemon.** All of the above is checked by tests that replace Docker with a stand-in, and by the start-up probe on a real worker. The tests that run hostile jobs against a real Docker daemon exist (`tests/execution/test_docker_real_smoke.py`) but have not been run by anyone yet. Run them once on your first Docker machine and treat any failure as a finding.

### First real Docker job: checklist

On the first worker machine, before opening the fleet to customers:

1. Run the smoke tests against that machine's Docker: `GCON_TEST_DOCKER=1 python -m pytest tests/execution/test_docker_real_smoke.py -v --no-cov`. Every test should pass. They run an ordinary job, then a job that tries the network, one that tries to `chown`, a fork bomb, a memory hog, a mount of the credential directory, and they check that output files come back, that a running job is killed by name, and that leftover containers are removed.
2. Start the worker (`GCON_EXECUTION_BACKEND=docker`). The log must say `Sandbox verified:` with five checks. If it exits with `Sandbox verification FAILED`, the reasons are listed.
3. Submit one small job through the API or `gcon run --code . -- python main.py`. Open its receipt: `worker_attestation.verified` is true, `execution_backend` is `docker`, and `image` and `image_id` are filled in.
4. On a GPU machine, set `GCON_JOB_DOCKER_GPUS=all` and run one job that prints the GPU (`nvidia-smi`, or `torch.cuda.is_available()` in the image you chose). The NVIDIA container toolkit must be installed.
5. Stop the worker while a job runs (kill the process, not a clean stop), start it again, and check the log reports the leftover container it removed.

## Which image ran

Each job that runs in a container carries, inside the worker's signed statement in its receipt (`worker_attestation`), two fields:

- `image`: the reference the worker is configured with (`GCON_JOB_DOCKER_IMAGE`, for example `python:3.12-slim`);
- `image_id`: the content id (`sha256:...`) of the image that reference pointed at on that machine when the job started. A tag can point at a different image next month; the id cannot. It is empty when Docker could not say.

Both are the node's own signed statement, like `execution_backend`: they cannot be changed afterwards without breaking the signature, but a dishonest worker could sign an image it did not use. A job that did not run in a container has neither field, and receipts issued before this existed are unchanged and still verify. There is no new receipt format and no change to the wire protocol.

To find jobs by image: the receipt detail (`GET /receipts/{id}`) shows both fields under `worker_attestation`, and for every such job the coordinator writes one event of type `job_image` (fields `job_id`, `node_id`, and a payload with `image` and `image_id`) and one log line, `[IMAGE] job=... node=... image=... id=<first 12 characters>`. Search the event log or the coordinator log for the image text or the id. Pinning the image by digest (`GCON_JOB_DOCKER_IMAGE=python@sha256:...`) is the way to make the reference itself exact.

## Containers left over from a crash

Job containers are started with `--rm`, so a normal run leaves none behind. Two things deal with the rest:

- When a worker starts (after its sandbox check passes) it removes every `gcon-job-*` container on its Docker daemon, because it is running no job yet, and logs how many. Give each worker its own daemon (the compose file does); two workers sharing one daemon would remove each other's running jobs.
- Before a job's container is started, a container left under the same name by an earlier attempt of that job is removed, so a retry on the same worker does not fail with a name conflict.

At the end of a lease, `sanitize` still removes containers and files and checks the result.

## Operator reference (workers and coordinator)

Everything below is for whoever runs workers or a coordinator. Clients and API users never need it: from the API's side, a job simply runs sandboxed.

### Turning sandboxing on

Set `GCON_EXECUTION_BACKEND=docker` in the worker's environment (Docker must be installed where the worker runs, or use the worker image above).

- **Network.** Job containers have **no network by default**. A job that needs the internet (e.g. downloading a dataset) needs `GCON_JOB_DOCKER_NETWORK=bridge`. On a cloud host, also block the instance-metadata endpoint (`iptables -I DOCKER-USER -d 169.254.169.254 -j DROP`), which otherwise hands the host's cloud credentials to job code. `host` networking is refused.
- **Container hardening.** Job containers run with no Linux capabilities, no privilege escalation and a 512-process cap (`GCON_JOB_DOCKER_PIDS_LIMIT`, `-1` for unlimited), and a memory cap (`GCON_JOB_DOCKER_MEMORY_LIMIT`, for example `2g`; unset means 90% of the machine's RAM so a runaway job cannot take the worker down, `none` for no cap). There is deliberately no default CPU cap: Docker refuses `--cpus` above the machine's core count, so a fixed default would fail every job on a smaller machine; set `GCON_JOB_DOCKER_CPU_LIMIT` per machine if you want one, and see only their own report-file directory rather than the host's `/tmp`. They run as the image's default user; set `GCON_JOB_DOCKER_USER=1000:1000` to run as non-root if your image and job allow it.
- **Setting variables.** `export NAME=value` on Linux and macOS, `$env:NAME="value"` in PowerShell.

### Coordinator policy: `GCON_SANDBOX_POLICY`

- `required` (default): jobs go only to sandboxed workers; an unsandboxed worker gets none.
- `trusted`: unsandboxed workers may receive **internal** jobs, meaning jobs submitted by the operator's own code. A job submitted through the public API, or belonging to an organization, is never dispatched to an unsandboxed worker under either setting.

### A worker that must run unsandboxed

Only for internal infrastructure, and only with `GCON_SANDBOX_POLICY=trusted`. Start it as root on Linux/macOS and set `GCON_JOB_RUN_AS_USER=<an unprivileged account>`: jobs then run as that user and cannot read the worker's private keys. That protects the worker's identity only; it is not a sandbox.

### Coordinator and key hygiene

- Never expose the coordinator directly: put it behind TLS (`GCON_FORCE_HTTPS=1` or a reverse proxy).
- Encrypt the disk that holds the coordinator's `data/` folder.
- Keep certificates and signing keys private (file permissions `0600`).

See [DEPLOYMENT.md](DEPLOYMENT.md) and [SECURITY.md](../SECURITY.md) for the full detail.
