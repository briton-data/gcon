# GCON Deployment & Operations Guide

Production-ready deployment instructions for GCON clusters.

---

## Table of Contents

1. [Pre-Deployment Checklist](#pre-deployment-checklist)
2. [Local Development](#local-development)
3. [Standalone Server Deployment](#standalone-server-deployment)
4. [Docker Deployment](#docker-deployment)
5. [Multi-Node Cluster](#multi-node-cluster)
6. [Persistent Storage & Worker Enrollment](#persistent-storage--worker-enrollment)
7. [Taking payments with Stripe](#taking-payments-with-stripe)
8. [High Availability](#high-availability)
9. [Security Hardening](#security-hardening)
10. [Monitoring & Observability](#monitoring--observability)
11. [Troubleshooting](#troubleshooting)
12. [Operations Runbooks](#operations-runbooks)

---

## Pre-Deployment Checklist

- [ ] Python 3.12+ installed on all machines
- [ ] Network connectivity between coordinator and agents (bidirectional)
- [ ] Persistent storage configured (database or object store)
- [ ] SSH/security groups allow coordinator ↔ agent communication (default port 8000)
- [ ] SSL/TLS certificates (for production)
- [ ] API key strategy defined (dev vs prod)
- [ ] Backup and disaster recovery plan
- [ ] Monitoring and alerting configured
- [ ] Capacity planning (expected job throughput, storage)
- [ ] Team trained on operational tasks

---

## Local Development

### Quick Start (5 min)

```bash
# 1. Clone and install
git clone https://github.com/briton-data/gcon.git
cd gcon
pip install -r requirements.txt

# 2. Generate dev mTLS certs (coordinator + agent + CA)
python scripts/generate_dev_certs.py --node worker-01

# 3. Start the coordinator (gRPC on :50051, dashboard/API on :8000)
python scripts/run_coordinator.py

# 4. Open the dashboard
# http://localhost:8000

# 5. In another terminal, start an agent — it connects to the
#    coordinator over mTLS gRPC, not an HTTP "register" call
python scripts/run_worker.py \
  --node-id worker-01 \
  --coordinator localhost:50051 \
  --cert-dir keys/grpc

# 6. Create an API key from the dashboard (Management > API Keys),
#    then submit a test job with the SDK — there is no "dev" bypass
#    key; every /api/v1 call needs a real key (see docs/API.md)
python -c "
from gcon_sdk import GconClient
client = GconClient(api_key='gcon_YOUR_API_KEY')
client.submit_job('test-job', 'echo hello')
print(client.get_job('test-job'))
"
```

---

## Standalone Server Deployment

### Architecture

```
Internet
    ↓ HTTPS
  [Load Balancer / Reverse Proxy (nginx/HAProxy)]
    ↓
  [GCON Coordinator + Web Server]
    ├─ In-memory job queue
    ├─ Event bus
    ├─ Workflow engine
    └─ REST API + Dashboard
    ↑ HTTP (internal)
    ├─ [Agent 1]
    ├─ [Agent 2]
    └─ [Agent N]
```

### Host Setup

**OS:** Ubuntu 20.04 LTS or later, AlmaLinux 9, or similar

**System Requirements:**
- CPU: 4+ cores recommended
- RAM: 8GB+ (for queued jobs, event log)
- Storage: 100GB+ (for receipts and artifacts)
- Network: 1Gbps+ connection to agents

**System Packages:**

```bash
sudo apt-get update
sudo apt-get install -y \
  python3.12 python3.12-venv python3-pip \
  git curl wget tmux supervisor nginx
```

### Installation

```bash
# 1. Create service user
sudo useradd -m -s /bin/bash gcon

# 2. Clone repository
cd /opt
sudo git clone https://github.com/briton-data/gcon.git
sudo chown -R gcon:gcon gcon

# 3. Create virtual environment
cd gcon
python3.12 -m venv venv
source venv/bin/activate

# 4. Install dependencies
pip install --upgrade pip
pip install -r requirements.txt

# 5. Generate crypto keys (for production)
mkdir -p keys
chmod 700 keys
# Move or generate coordinator's signing key
# cp /path/to/coordinator.key keys/
```

### Configuration

**Environment Variables** (`/opt/gcon/.env`):

These are the real settings read by `gcon.transport.config.TransportConfig`
(the gRPC/agent side) and documented in `scripts/run_coordinator.py`'s own
docstring (the dashboard/API side). There is no S3 or Postgres storage
backend — persistence is SQLite via `gcon.persistence.control_plane`
(`data/gcon_control_plane.db`). Single-coordinator is still the default;
`--ha` opts into lease-based multi-coordinator failover on the same
SQLite file — see [High Availability](#high-availability) below and
[docs/FAILOVER.md](FAILOVER.md) for what that does and doesn't cover.
Env vars override the `settings` table in that database, which overrides
hardcoded defaults — see `TransportConfig`'s docstring for the full
precedence rule.

```bash
# gRPC transport (coordinator <-> agents, mTLS) — see gcon.transport.config
GCON_GRPC_HOST=0.0.0.0
GCON_GRPC_PORT=50051
GCON_TLS_CERT_DIR=/opt/gcon/keys/grpc
GCON_HEARTBEAT_INTERVAL_SECONDS=5
GCON_HEARTBEAT_MISS_THRESHOLD=3
GCON_JOB_DISPATCH_TIMEOUT_SECONDS=3600
GCON_GRPC_MAX_WORKERS=256          # effectively "how many agents can be
                                    # connected at once" - a hard ceiling: each connected
                                    # worker holds one thread, so with 256 the 257th
                                    # never connects. About 1.7 x the fleet size
                                    # (700 workers: 1200). See docs/BUILD_LOG.md
GCON_GRACEFUL_SHUTDOWN_GRACE_SECONDS=30

# Dashboard / public API (see scripts/run_coordinator.py docstring)
GCON_DASHBOARD_HOST=127.0.0.1
GCON_DASHBOARD_PORT=8000
GCON_FORCE_HTTPS=0                 # 1 to terminate TLS here too, enable
                                    # HSTS, and mark the session cookie Secure
GCON_API_CORS_ORIGINS=             # comma-separated origins allowed to
                                    # call /api/v1 from a browser; unset =
                                    # no CORS (API-key/SDK clients unaffected)
GCON_API_RATE_LIMIT_PER_MINUTE=    # unset = each organization gets its plan's
                                    # requests/minute (staff set the plans in
                                    # the dashboard: Organizations > Plans).
                                    # N = N for every organization whatever its
                                    # plan; 0 = request limiting off. Counts
                                    # are in memory, reset on restart.
GCON_MAX_CONCURRENT_JOBS_PER_ORG=  # unset = each organization gets its plan's
                                    # concurrent-job cap. N = N for everyone.
```

There is no `GCON_STORAGE_BACKEND`, `GCON_API_KEY_REQUIRED`, or
`GCON_ENABLE_HTTPS` setting — API-key auth on `/api/v1` and RBAC on
`/management` are always on (see `docs/API.md`), and HTTPS is controlled
by `GCON_FORCE_HTTPS` above, not a separate cert/key pair passed via env.

### Systemd Service

**File:** `/etc/systemd/system/gcon-coordinator.service`

`scripts/run_coordinator.py` is the real production entry point — it
starts the mTLS gRPC transport *and* serves the dashboard + `/api/v1` in
the same process. (`python -m gcon.dashboard.dashboard_server` is a
separate, in-memory **local-dev** convenience script — it boots a fake
local cluster of `GCON_LOCAL_NODE_COUNT` in-process agents with no mTLS,
useful for manual testing, not for a real fleet. Don't use it here.)

```ini
[Unit]
Description=GCON Coordinator
After=network.target

[Service]
Type=simple
User=gcon
WorkingDirectory=/opt/gcon
Environment="PATH=/opt/gcon/venv/bin"
EnvironmentFile=/opt/gcon/.env
ExecStart=/opt/gcon/venv/bin/python scripts/run_coordinator.py
Restart=on-failure
RestartSec=10
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

**Start:**

```bash
sudo systemctl daemon-reload
sudo systemctl enable gcon-coordinator
sudo systemctl start gcon-coordinator

# Check status
sudo systemctl status gcon-coordinator
sudo journalctl -u gcon-coordinator -f
```

### Reverse Proxy (nginx)

**File:** `/etc/nginx/sites-available/gcon`

```nginx
upstream gcon_backend {
    server 127.0.0.1:8000;
}

server {
    listen 443 ssl http2;
    server_name gcon.example.com;

    ssl_certificate /etc/letsencrypt/live/gcon.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/gcon.example.com/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    ssl_ciphers HIGH:!aNULL:!MD5;

    client_max_body_size 1G;

    location / {
        proxy_pass http://gcon_backend;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_buffering off;
        proxy_request_buffering off;
    }

    # Server-Sent Events (don't buffer)
    location /api/v1/stream {
        proxy_pass http://gcon_backend;
        proxy_buffering off;
        proxy_cache off;
        proxy_set_header Connection "";
        proxy_http_version 1.1;
    }
}

# Redirect HTTP to HTTPS
server {
    listen 80;
    server_name gcon.example.com;
    return 301 https://$server_name$request_uri;
}
```

**Enable:**

```bash
sudo ln -s /etc/nginx/sites-available/gcon /etc/nginx/sites-enabled/
sudo nginx -t
sudo systemctl restart nginx
```

---

## Docker Deployment

There is exactly one `Dockerfile` in this repo (`docker/Dockerfile`), and
it packages the **agent only** — not the coordinator. There is currently
no `docker-compose.yml` in the repo and no coordinator container image;
if you want the coordinator containerized you'll need to write that
Dockerfile yourself (a plain `python scripts/run_coordinator.py` on top
of the same base image works). What follows is what actually ships.

### Dockerfile

**File:** `docker/Dockerfile`

```dockerfile
# The Docker CLI, copied from the official image (a static binary). The worker
# only needs the CLI: it talks to a Docker daemon over DOCKER_HOST and runs every
# customer job in a container THERE. See docs/WORKER_SANDBOX.md.
FROM docker:27.5.1-cli AS docker-cli

FROM python:3.12.11-slim

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

# This image is a SANDBOXED worker: jobs run in containers, never as raw
# subprocesses next to the node's keys. run_worker verifies that at startup
# (a probe container) and exits if it cannot -- it will not quietly fall back.
ENV GCON_EXECUTION_BACKEND=docker
# `-v <path>:/gcon_io` is resolved by the Docker DAEMON, not by this container,
# so this directory must be a volume shared at the SAME path with the daemon.
ENV GCON_JOB_IO_ROOT=/var/lib/gcon/jobio
RUN mkdir -p /var/lib/gcon/jobio

WORKDIR /app

# Worker-only dependencies (not requirements.txt, which also holds the coordinator,
# the ML demo jobs and the test tools a worker never uses).
COPY requirements-worker.txt .
RUN pip install --no-cache-dir -r requirements-worker.txt

COPY src/ src/
COPY scripts/run_worker.py scripts/run_worker.py
COPY docker/entrypoint.sh entrypoint.sh
RUN chmod +x entrypoint.sh

# Proves the container's own status listener (started by entrypoint.sh) is answering.
# The worker itself is PID 1, so if it exits the container exits; this check does NOT
# detect a worker that is running but stuck -- that needs a heartbeat from the worker.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:%s' % os.environ.get('PORT','8080'), timeout=3).read()"

# Runs as root on purpose, for now. The job-IO directory is created by the worker and
# handed to job containers that run with every capability dropped, so a non-root worker
# also needs the job containers run as the same uid and the shared volume owned by it
# (see docs/BUILD_LOG.md). That has to be tested against a real Docker daemon first.
ENTRYPOINT ["./entrypoint.sh"]
```

### Entrypoint

**File:** `docker/entrypoint.sh`

The entrypoint doesn't `docker run` straight into `run_worker.py` — it
first **materializes the agent's mTLS cert material from base64-encoded
env vars**, because the image's filesystem is treated as ephemeral (the
comment in the script calls it out explicitly: "Enclave filesystem is a
ramdisk — nothing here survives a restart"). It expects:

- `GCON_CA_CERT_B64` — the CA's public cert, base64-encoded
- `GCON_AGENT_CERT_B64` / `GCON_AGENT_KEY_B64` — this node's own
  pre-issued cert/key pair, base64-encoded (generate these once with
  `scripts/generate_dev_certs.py`, or your real CA tooling — the CA's
  *private* key is never put in an env var or baked into the image)
- `GCON_NODE_ID` — used both to name the materialized cert files and as
  the agent's node id
- `GCON_TLS_CERT_DIR` — where to write them (default `/etc/gcon/certs`)

It also starts a trivial background HTTP listener on `$PORT` (default
`8080`) purely so host platforms that health-check by scanning for an
open port (e.g. some PaaS "web service" types) don't kill the container
— the agent itself never serves HTTP; it only holds an outbound gRPC
connection to the coordinator. Then it execs
`python scripts/run_worker.py`, which reads `GCON_NODE_ID`,
`GCON_COORDINATOR_ADDRESS`, and `GCON_TLS_CERT_DIR` (see
`scripts/run_worker.py`'s own `--help`).

**Build and run an agent container:**

```bash
docker build -f docker/Dockerfile -t gcon-agent .

docker run -d \
  -e GCON_NODE_ID=worker-01 \
  -e GCON_COORDINATOR_ADDRESS=coordinator.example.com:50051 \
  -e GCON_CA_CERT_B64="$(base64 -w0 keys/grpc/ca.cert.pem)" \
  -e GCON_AGENT_CERT_B64="$(base64 -w0 certs/agent-worker-01.cert.pem)" \
  -e GCON_AGENT_KEY_B64="$(base64 -w0 certs/agent-worker-01.key.pem)" \
  --name gcon-agent-worker-01 \
  gcon-agent
```

The coordinator itself is run as a plain process today (`python
scripts/run_coordinator.py`), not from a container image — see
[Multi-Node Cluster](#multi-node-cluster) and the systemd unit below.

---

## Multi-Node Cluster

### Architecture

```
┌─ Coordinator (Central)
│  ├─ REST API + Dashboard
│  ├─ Job scheduler
│  ├─ Event bus
│  └─ Storage (shared)
│
├─ Agents (Multiple hosts)
│  ├─ Agent 1 (GPU-1)
│  ├─ Agent 2 (GPU-2)
│  ├─ Agent 3 (GPU-3)
│  └─ Agent N (GPU-N)
│
└─ Storage Backend (Shared)
   ├─ Job metadata
   ├─ Receipts
   └─ Artifacts
```

### Agent Deployment

**On each worker node:**

Agents connect to the coordinator directly over mTLS gRPC via
`scripts/run_worker.py` — there's no separate "start-agent.py" wrapper or
HTTP `register()` call to write; the script itself is the entry point,
and every identifying value (node id, coordinator address, cert dir)
comes from CLI args or env vars (see the script's own docstring).

```bash
# 1. Install
git clone https://github.com/briton-data/gcon.git
cd gcon
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 2. Provision this node's mTLS identity (once, from your CA / dev-cert
#    tooling) — e.g. keys/grpc/{ca.cert.pem,worker-1.cert.pem,worker-1.key.pem}
#    or use scripts/generate_dev_certs.py for local/dev clusters.

# 3. Create systemd service
sudo tee /etc/systemd/system/gcon-agent.service > /dev/null << 'EOF'
[Unit]
Description=GCON Agent
After=network.target

[Service]
Type=simple
User=gcon
WorkingDirectory=/opt/gcon
Environment="PATH=/opt/gcon/venv/bin"
Environment="GCON_NODE_ID=worker-1"
Environment="GCON_COORDINATOR_ADDRESS=coordinator.internal:50051"
Environment="GCON_TLS_CERT_DIR=/opt/gcon/keys/grpc"
ExecStart=/opt/gcon/venv/bin/python scripts/run_worker.py
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl enable gcon-agent
sudo systemctl start gcon-agent
```

### Shared Storage Setup

There are **two databases**, and only one of them can live in PostgreSQL:

- **Control plane** (jobs, nodes, attempts, receipts, invoices, the leader
  lease): SQLite by default, or a real PostgreSQL server when
  `GCON_CONTROL_PLANE_DATABASE_URL` is set (`pip install gcon[postgres]`).
  Verified against PostgreSQL 16, including billing and the leader lease.
- **Identity** (organizations, users, API keys, sessions, audit log):
  **SQLite only** (`GCON_DB_PATH`). It is not covered by the PostgreSQL
  setting, so it must be on a persistent disk even when the control plane
  is on PostgreSQL.

There is no S3 or other artifact storage backend, and no
`GCON_STORAGE_BACKEND` / `GCON_ARTIFACT_BACKEND` setting. The SQLite files:

- `data/gcon.db` — coordinator's primary state
- `data/gcon_control_plane.db` — settings, API keys, users, audit log

Both use SQLite's WAL mode (you'll see matching `-shm`/`-wal` files next
to each `.db`). Default deployment is still single coordinator,
SQLite-backed. `--ha` (see [High Availability](#high-availability) below)
lets multiple coordinator processes share this same database file with
lease-based failover — but that's safe for multiple processes on **one
host**, not verified-safe across hosts over a network filesystem (SQLite's
locking guarantees there are unreliable) — see
[docs/FAILOVER.md](FAILOVER.md)'s operational notes for the honest
version of this. For a production deployment today, that still means:

- `data/` and `keys/`/`certs/` must live on durable, backed-up storage
  (see [Backup and Restore](#backup-and-restore) below) — there is no
  built-in replication.
- Running coordinators against the same `data/` directory **across
  different hosts** is not a supported HA setup — SQLite isn't a
  multi-writer network database. Same-host, multiple processes (e.g. a
  supervisor keeping two `--ha` processes running so one can restart
  without a full outage) is the supported case.
- Real cross-host HA needs more than a shared control-plane database: the
  identity database, the receipt signing key
  (`GCON_HMAC_KEY_PATH`) and the certificate authority (`GCON_TLS_CERT_DIR`)
  must also be shared, and workers need an address that follows the
  leader. The leader lease itself is safe across hosts on PostgreSQL (a
  compare-and-swap; two coordinators racing for an expired lease always
  produce exactly one leader). The rest is not built; see `docs/BUILD_LOG.md`.

---

## Persistent Storage & Worker Enrollment

**The coordinator needs persistent storage for two directories.** On a platform
whose filesystem is wiped on every deploy (Railway without a volume, a plain
container), anything not on a volume is lost:

| Directory | Setting | Holds |
|---|---|---|
| Certificate directory | `GCON_TLS_CERT_DIR` (default `keys/grpc`) | the certificate authority that every worker certificate is signed by, and the revocation list |
| Data directory | `GCON_DATA_DIR` (default `data`) | the databases: enrolled workers, enroll tokens, users, API keys, receipts, invoices |
| Signing key | `GCON_HMAC_KEY_PATH` (default `keys/hmac_secret.key`) | the receipt signing key, and the root of the key that encrypts stored webhook secrets |

**On Railway, attach a volume and these three locations are done** (the secrets key described below is the one other thing you must set). Railway sets
`RAILWAY_VOLUME_MOUNT_PATH` when a volume is attached, and all three locations
above then default to inside it (`<volume>/gcon.db`, `<volume>/keys/grpc`,
`<volume>/keys/hmac_secret.key`) with no other setting. An explicit
`GCON_DATA_DIR`, `GCON_TLS_CERT_DIR` or `GCON_HMAC_KEY_PATH` still wins. If the
service runs on Railway with no volume (or one of those paths points off it),
the coordinator logs a warning at startup and the staff dashboard shows a red
"Data is not persistent" banner on every page. **Do not add
`RAILWAY_VOLUME_MOUNT_PATH` yourself**: Railway sets it, and a hand-typed value
(for example `GCON`) is not a volume; the coordinator ignores a relative path
and reports an unmounted one as not durable, because every redeploy would
otherwise wipe organizations, API keys, invoices and the certificate
authority. `GET /management/persistence` reports the same thing.

If the certificate directory is lost, the coordinator creates a **new**
certificate authority on the next start and every enrolled worker is rejected
(`certificate verify failed` / `certificate signature failure`). The coordinator
logs `A NEW certificate authority was just created ... workers are already
enrolled` when it detects this. Mount a volume for both directories. Workers
cannot re-enroll themselves safely after an authority is lost, because they
would have to trust whatever answers; delete the worker's certificate files and
run its join command again.

**Enrollment is verified TLS.** The enroll port (gRPC port + 1, opened when
`GCON_ENROLL_TOKEN` is set; the coordinator logs a warning at startup when it is
not, because per-organization enroll tokens are checked on that port too; set
`GCON_ENROLL_TOKEN_EXPIRES_AT` to an ISO 8601 date to end the shared token's own power while keeping the port
open) serves
server-side TLS. A worker enrolls with:

1. the coordinator's CA certificate (public, not a secret), which a generated
   join command carries as `GCON_CA_CERT_B64` / `--ca-cert-b64` (fetch it from
   `GET /enroll/ca`), so a customer never handles a CA file. `GCON_CA_FINGERPRINT`
   / `--ca-fingerprint` adds an optional check that it is the expected CA;
2. an enroll token.

A worker with no CA certificate refuses to enroll. `GCON_ENROLL_INSECURE=1` on the
coordinator and `--enroll-insecure` on the worker restore the old plaintext
trust-on-first-use behaviour, **for local development only**: both sides print a
loud warning, the token is readable on the network, and the worker cannot tell
who it is enrolling with.

### `GCON_SECRETS_KEY` is required on Railway and Kubernetes

GCON encrypts the secrets it must read back (webhook signing secrets, organizations' GitHub tokens) with a Fernet key.
On a managed deployment (any of `RAILWAY_ENVIRONMENT`, `RAILWAY_PROJECT_ID`, `KUBERNETES_SERVICE_HOST` set, or
`GCON_REQUIRE_SECRETS_KEY=1`) the key **must** come from the `GCON_SECRETS_KEY` variable: the coordinator refuses to
start without it (exit status 2 and a message saying what to do), and GCON never creates a key file there. The key file
(`GCON_SECRETS_KEY_PATH`, default `keys/secrets.key`) is for local development and tests only.

- Generate one: `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`.
- **If the deployment already runs with a key file, set the variable to that file's contents**, not a new key. The same
  key keeps every stored secret readable; a different key makes them unreadable.
- **Do not change the key once secrets are stored.** GCON cannot re-encrypt stored secrets under a new key yet, so
  there is no rotation: a new key means every organization re-saves its GitHub token and every webhook secret is lost.
  Keep a copy of the key outside Railway.

### Running the shared worker pool

A shared-pool worker is an ordinary worker that runs jobs **in docker**
(`GCON_EXECUTION_BACKEND=docker`), has **no organization**, and that a GCON
Owner or Administrator has **explicitly put in the pool**
(`PUT /management/nodes/{node_id}/shared-pool` with `{"enabled": true}`; audited).
Being org-less and sandboxed is not enough, and a worker cannot declare itself
a pool member. A worker that belongs to an organization can never be one.

Each organization's mode (`off`, `basic`, `full`) is set the same way by an Owner
or Administrator (`PUT /management/organizations/{org_id}/shared-pool`, audited).
Customers can read it but not change it, and an API key cannot change it. The
scheduler gives a customer's job to a pool worker only when none of that
customer's own workers is available and the mode allows the job.

Because such a worker serves several customers, the sandbox is its only
isolation boundary. Each docker run gets a fresh container and its own private
directory, deleted afterwards; nothing carries over between jobs. Keep the
worker's host and Docker daemon dedicated to the pool.

---

## GitHub App and AI-agent access (optional)

Both are off until their variables are set; nothing else changes without them. Details: `docs/GITHUB_SOURCE.md` (GitHub App)
and `docs/AGENT_ACCESS.md` (AI assistants such as Claude).

| Variable | What it is |
|---|---|
| `GITHUB_APP_ID`, `GITHUB_APP_SLUG`, `GITHUB_APP_CLIENT_ID`, `GITHUB_APP_CLIENT_SECRET` | From the GitHub App's settings page. The slug is **only the name** from the App's link `github.com/apps/<slug>` (for example `gcon`), never the whole address and never ending in `.git`. GCON also asks GitHub which App the credentials belong to and sends people to that App; if the slug you set is someone else's App (App names are shared by everyone on GitHub), it logs an error naming the right slug and uses the right one. |
| `GITHUB_APP_PRIVATE_KEY` | The whole contents of the `.pem` file GitHub downloads when you press Generate a private key (from `-----BEGIN` to `-----END`). **Not** the `SHA256:` value GitHub lists beside the key: that is only its fingerprint. A one-line value with `\n` for the line breaks works. Treat it as a secret. |
| `GCON_PUBLIC_URL` | The address the coordinator is reached at, e.g. `https://gcon.up.railway.app` (on Railway, `RAILWAY_PUBLIC_DOMAIN` is used if this is unset). Turns on the MCP server together with the next one. |
| `GCON_AGENT_CONSENT_URL` | The website page that asks a person to approve an assistant, e.g. `https://your-site/connect-agent`. |
| `GCON_MCP_REDIRECT_URIS` | Optional. Extra allowed OAuth return addresses, comma separated (`/*` at the end allows one more path part). claude.ai, claude.com, ChatGPT and loopback addresses are always allowed. |
| `GCON_MCP_MAX_OUTPUT_BYTES` | Optional. Lowers the 64 KB cap on job output returned to an agent (it cannot be raised). |

## Taking payments with Stripe

GCON issues each invoice at Stripe. Stripe emails it and hosts the page where the customer pays, so card details
never reach GCON. When the payment succeeds Stripe calls GCON's webhook and the invoice becomes `paid`.

| Setting | Value |
|---|---|
| `GCON_PAYMENT_PROVIDER` | `stripe` |
| `STRIPE_SECRET_KEY` | A secret key (`sk_...`) or restricted key (`rk_...`) from the Stripe dashboard. Start with the test-mode key `sk_test_...`. A publishable key (`pk_...`) is refused at startup |
| `GCON_STRIPE_WEBHOOK_SECRET` | The signing secret (`whsec_...`) of the webhook endpoint you add below. Until it is set the webhook answers `503`, so Stripe retries and nothing is lost |
| `GCON_STRIPE_DAYS_UNTIL_DUE` | Optional, default `14` |

**One-time setup (test mode first)**

1. In Stripe (test mode): Developers, Webhooks, Add endpoint. URL: `https://<your-coordinator-host>/api/v1/webhooks/stripe`.
   Events: `invoice.paid`, `invoice.payment_failed`, `invoice.voided`.
2. Copy the endpoint's signing secret into `GCON_STRIPE_WEBHOOK_SECRET` and the test key into `STRIPE_SECRET_KEY`, set
   `GCON_PAYMENT_PROVIDER=stripe`, redeploy.
3. Generate an invoice for an organization, then Finalize it. The invoice becomes `open` and the customer's Billing page
   gets a pay link. Open the link and pay with Stripe's test card `4242 4242 4242 4242`: the invoice becomes `paid`.
   Do not wait for an email in test mode; use the pay link or the Stripe dashboard.
4. Check in the Stripe dashboard (Developers, Webhooks) that the deliveries show `200`. A `400` means the signing
   secret is wrong; a `503` means `GCON_STRIPE_WEBHOOK_SECRET` is not set on the server that received it.

**Going live.** Create a second webhook endpoint in Stripe's live mode (it has its own signing secret), switch
`STRIPE_SECRET_KEY` to the live key and `GCON_STRIPE_WEBHOOK_SECRET` to the live secret. Customers made in test mode are
not reused: GCON keeps one customer per organization for test mode and one for live mode.

**Things to know**

- The customer's invoice email goes to the email of the account that signed the organization up. An organization with no
  active account cannot be invoiced (Finalize says so and the invoice stays a draft).
- If Stripe is down or refuses a request, Finalize reports Stripe's message and the invoice stays a draft, so pressing
  Finalize again retries. Requests are idempotent for 24 hours, so a retry does not create a second Stripe invoice.
- If the invoice is created at Stripe but the email fails, the invoice is still `open` with its pay link; resend it from
  the Stripe dashboard.
- Stripe will not collect a card payment below its minimum charge (50 cents for USD). A tiny invoice can be issued but not
  paid by card; record it by hand or let usage roll into the next month.
- The webhook is public by design. Its only protection is the signature check, so keep the signing secret private. Payments
  recorded by hand (Mark paid) still work for invoices issued by hand and as a fallback.
- Payments, refunds and disputes themselves are managed in the Stripe dashboard; GCON only shows `open`, `failed`, `paid` or
  `void`.

## High Availability

Full detail, honest limitations, and how failover actually plays out:
**[docs/FAILOVER.md](FAILOVER.md)**. Quick version for a same-host
supervised setup:

```bash
# Two coordinator processes, same host, same DB file, under a supervisor
# that restarts either one if it dies (systemd shown below).

# /etc/systemd/system/gcon-coordinator-a.service
[Service]
ExecStart=/opt/gcon/venv/bin/python scripts/run_coordinator.py \
  --ha --coordinator-id coord-a --db /opt/gcon/data/gcon_control_plane.db
Restart=on-failure
RestartSec=5

# /etc/systemd/system/gcon-coordinator-b.service
[Service]
ExecStart=/opt/gcon/venv/bin/python scripts/run_coordinator.py \
  --ha --coordinator-id coord-b --db /opt/gcon/data/gcon_control_plane.db
Restart=on-failure
RestartSec=5
```

Whichever starts first (or is currently leading after a previous
failover) serves traffic; the other blocks as standby. Check who's
currently leading:

```bash
sqlite3 /opt/gcon/data/gcon_control_plane.db \
  "SELECT holder_id, term, expires_at FROM coordinator_leases WHERE lease_name = 'coordinator-leader';"
```

Read [docs/FAILOVER.md](FAILOVER.md) before relying on this in
production — in particular: this is same-host only (not safe across
hosts on the current SQLite backend), there's no VIP/load-balancer
wiring included (you still need to point agents at whichever process is
leading after a failover), and a standby doesn't serve read-only
dashboard/API traffic today, it's fully passive until it wins the lease.

---

## Security Hardening

### 1. Network Security

**Firewall Rules:**

```bash
# Allow only coordinator <-> agent traffic
sudo ufw allow from 10.0.0.0/8 to any port 8000 proto tcp  # Agents
sudo ufw allow from 203.0.113.0/24 to any port 443 proto tcp  # Public API

# Block direct access to coordinator from internet
sudo ufw default deny incoming
```

**TLS/SSL:**

```bash
# Get certificate (Let's Encrypt)
sudo certbot certonly --standalone -d gcon.example.com

# Configure nginx (see above)
sudo systemctl restart nginx
```

### 2. Cryptographic Keys

**This section previously described generating standalone RSA keypairs
by hand with `openssl` and distributing public keys "via config
management." That's not how the real system works — rewritten against
`gcon.transport.tls` and `gcon.execution.hmac_keyring`.**

There are two, genuinely different key systems in GCON — don't conflate
them:

**Transport identity (mTLS, per-node, asymmetric):**
Every agent's identity is an X.509 client certificate, issued from a
shared CA — not a bare RSA keypair you generate and distribute
manually.

```bash
# Provision the CA + coordinator + per-node certs together
python scripts/generate_dev_certs.py --cert-dir /etc/gcon/certs \
    --coordinator-hostname coordinator.internal \
    --node worker-01 --node worker-02
```

This is real dev/self-managed-CA tooling, built on `cryptography`
(already a dependency) — see `scripts/generate_dev_certs.py` and
`gcon.transport.tls`. Operators with an existing CA can point
`tls_cert_dir` at certificates issued by that CA instead of using this
script. The certificate's Common Name **is** the node's identity — the
coordinator verifies it during the mTLS handshake itself, and again
in-band at `Register` time (`grpc_transport.py::_peer_common_name`
checked against the claimed `node_id`) — an agent cannot register as an
identity it doesn't hold a certificate for.

```bash
chmod 600 /etc/gcon/certs/*.key.pem   # private keys: operator-owned, restrict like any private key
chmod 644 /etc/gcon/certs/*.cert.pem  # certs are not secret
```

**Receipt signing (HMAC, coordinator-held, symmetric):**
Execution receipts are HMAC-SHA256 signed, not RSA-signed, and — this is
important and easy to miss — signed by the **coordinator's** key, not by
each individual agent's own key. See
`gcon.execution.hmac_keyring.HmacKeyring`:

```bash
# GCON_HMAC_KEY_PATH, default ./keys/hmac_secret.key -- generated
# automatically (secrets.token_hex(32), genuinely random) on first run
# if it doesn't exist yet. There is no hardcoded default key anywhere
# in the source; a receipt forged with a guessed/well-known key is
# rejected (see tests/ regression coverage for this specific case).
export GCON_HMAC_KEY_PATH=/opt/gcon/keys/hmac_secret.key
chmod 600 /opt/gcon/keys/hmac_secret.key
```

`HmacKeyring` supports rotation (a new key can be activated while old
keys stay valid for verifying receipts signed before the rotation — see
its module docstring for the revocation window). Because signing is
coordinator-side, a receipt's signature proves "the coordinator recorded
this," not "node X independently attests to this" — see
`docs/ARCHITECTURE.md`'s Security Model for the full honest breakdown of
what this does and doesn't prove, and what `attested_node_id` (real,
partial mitigation) adds on top.

**Key storage (production):**

- Both key types above are files on disk — protect them like any
  private key material (owner-only permissions, backed-up, not committed)
- Store in a **Hardware Security Module (HSM)** or your cloud provider's
  key management service if your threat model requires it — GCON itself
  doesn't integrate with one today; this means protecting the raw key
  files at the filesystem/OS level
- Never commit `keys/` or `certs/` to version control

### 3. API Authentication

**API Keys:**

Every `/api/v1` request already requires a real API key — there is no
"require API keys" toggle to flip in production; it's unconditional (see
`docs/API.md`). Keys are created through the management layer (either
from the dashboard's **Management → API Keys** panel, or its
`POST /management/api-keys` route), not generated standalone with
`secrets.token_urlsafe` — that ties the key to an owner, its scopes, and
an expiry in `APIKeyManager`, which a hand-rolled token wouldn't have:

```bash
curl -X POST -b "session=<dashboard session cookie>" \
  -H "Content-Type: application/json" \
  -d '{"name": "CI pipeline", "owner_user_id": "user_abc123",
       "scopes": ["View monitoring", "Submit workflows"], "expires_in_days": 90}' \
  http://localhost:8000/management/api-keys
```

Send the returned secret as `Authorization: Bearer <key>` or
`X-API-Key: <key>` on `/api/v1` calls:

```bash
curl -H "Authorization: Bearer gcon_..." \
  https://gcon.example.com/api/v1/cluster
```

There is no JWT support — bearer tokens are opaque API-key secrets
looked up in the `api_keys` table, not signed/decoded JWTs.

### 4. Agent Verification

**This section previously referenced `gcon.verification.ReceiptVerifier`
and `registry.get_agent_public_key()` — neither exists. There is no
per-agent asymmetric public-key registry; see the Cryptographic Keys
section above for how signing actually works (coordinator-held HMAC key,
not per-agent RSA).** The real verification path:

```python
from gcon.execution.verifier import ExecutionVerifier

verifier = ExecutionVerifier()  # loads the coordinator's own HmacKeyring
is_valid, message = verifier.validate_proof(receipt["proof"])
if not is_valid:
    # Reject receipt, alert security team
    raise Exception(f"Invalid receipt for job '{receipt['job_id']}': {message}")
```

This is exactly what the coordinator itself does, live, on every call to
`get_receipts()`/`get_receipt_detail()` — never trust a stored `verified`
flag; there isn't one (see `docs/ARCHITECTURE.md`'s Security Model).

**What this does and does not verify:** a passing `validate_proof()`
confirms the receipt's signature matches the coordinator's key and
hasn't been tampered with since signing — it does **not** independently
confirm the agent that reported the underlying result was telling the
truth about what it ran (see the coordinator-vs-node-signing distinction
in `docs/ARCHITECTURE.md`). Two things that do add real evidence on top
of the signature:

- **`attested_node_id`** — if present in `receipt["proof"]`, it's the
  mTLS-authenticated identity the coordinator had on file for this node
  at signing time. `ExecutionVerifier.create_receipt()` already refuses
  to sign (raises `ValueError`) if this disagrees with the claimed
  `agent_id` — so if you have a receipt at all, that check already
  passed. Absent entirely (not `null`) for nodes with no control-plane
  record of an mTLS identity (e.g. `LocalTransport`/dev nodes).
- **`execution_proof`** — present only on jobs submitted with
  `verify={"replicas": N, ...}`; shows whether N independently-dispatched
  nodes agreed. See `docs/ARCHITECTURE.md`'s Already Built section.

---

## Monitoring & Observability

### Logging

**Configure structured logging:**

```python
import logging
import json

class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_data = {
            'timestamp': self.formatTime(record),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage()
        }
        if record.exc_info:
            log_data['exception'] = self.formatException(record.exc_info)
        return json.dumps(log_data)

handler = logging.FileHandler('/var/log/gcon/coordinator.log')
handler.setFormatter(JSONFormatter())
logger = logging.getLogger('gcon')
logger.addHandler(handler)
```

**Ship logs to central system:**

```bash
# Use ELK Stack, Splunk, Datadog, etc.
# Example with Filebeat:
sudo apt-get install filebeat

# /etc/filebeat/filebeat.yml
filebeat.inputs:
- type: log
  enabled: true
  paths:
    - /var/log/gcon/*.log

output.elasticsearch:
  hosts: ["elasticsearch:9200"]
```

### Metrics

**Export Prometheus metrics:**

```python
from prometheus_client import Counter, Gauge, Histogram, start_http_server
import time

# Metrics
jobs_submitted = Counter('gcon_jobs_submitted_total', 'Total jobs submitted')
jobs_completed = Counter('gcon_jobs_completed_total', 'Total jobs completed')
jobs_failed = Counter('gcon_jobs_failed_total', 'Total jobs failed')
job_duration = Histogram('gcon_job_duration_seconds', 'Job execution time')
agents_online = Gauge('gcon_agents_online', 'Number of online agents')
queue_depth = Gauge('gcon_queue_depth', 'Current job queue depth')

# Start metrics server
start_http_server(8001)  # Prometheus scrapes http://localhost:8001
```

**Prometheus config** (`/etc/prometheus/prometheus.yml`):

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'gcon'
    static_configs:
      - targets: ['localhost:8001']
```

### Alerting

**Prometheus alert rules** (`/etc/prometheus/alerts.yml`):

```yaml
groups:
  - name: gcon
    rules:
      - alert: CoordinatorDown
        expr: up{job="gcon"} == 0
        for: 2m
        annotations:
          summary: "GCON Coordinator is down"

      - alert: HighJobFailureRate
        expr: rate(gcon_jobs_failed_total[5m]) > 0.1
        annotations:
          summary: "Job failure rate is high (>10%)"

      - alert: NoAgentsOnline
        expr: gcon_agents_online == 0
        for: 1m
        annotations:
          summary: "No agents online"

      - alert: QueueDepthHigh
        expr: gcon_queue_depth > 1000
        annotations:
          summary: "Job queue depth exceeds 1000"
```

### Health Checks

```bash
# Simple health check endpoint
curl http://localhost:8000/api/v1/cluster

# Add to load balancer / k8s liveness probe
```

---

## Troubleshooting

### Coordinator won't start

**Check logs:**

```bash
journalctl -u gcon-coordinator -n 50
tail -f /var/log/gcon/coordinator.log
```

**Common issues:**

1. **Port already in use**
   ```bash
   lsof -i :8000
   sudo kill -9 <PID>
   ```

2. **Missing dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Permission errors**
   ```bash
   sudo chown -R gcon:gcon /opt/gcon
   sudo chown -R gcon:gcon /var/log/gcon
   ```

### Agents not registering

**Check network:**

```bash
# From agent:
curl -v http://coordinator:8000/api/v1/cluster

# From coordinator:
sudo tcpdump -i any -n port 8000
```

**Check agent logs:**

```bash
journalctl -u gcon-agent -f
```

**Issues:**

- Firewall blocking port 50051 (the gRPC transport port agents actually
  connect on — not 8000, which is the dashboard/API port) or the
  coordinator's gRPC hostname not resolvable
- Agent stuck as `busy` and not picking up new work — there's no
  configurable per-agent "capacity"/concurrency setting in the current
  code (`GCONAgent` takes only a `node_id`); check `status` and
  `running_jobs` on `GET /api/v1/nodes/{node_id}` instead

### Jobs stuck in pending

**Check cluster status:**

```bash
curl http://localhost:8000/api/v1/cluster
curl http://localhost:8000/api/v1/nodes
```

**Issues:**

- No agents registered (`total_nodes == 0`)
- All agents are `offline` (check agent heartbeats)
- All agents are `busy` (at capacity, add more agents)

### Storage running out of space

**Check disk usage:**

```bash
du -sh /var/lib/gcon/storage
df -h /var/lib/gcon/

# List largest artifacts
find /var/lib/gcon/storage -type f -exec du -h {} \; | sort -rh | head
```

**Solutions:**

- Archive old receipts/artifacts to S3
- Increase disk allocation
- Switch to cloud storage backend
- Let the coordinator delete old uploaded code bundles and job output files itself: set `GCON_FILE_RETENTION_DAYS`
  to a number of days (unset = keep everything, the default). It runs on the same timer as the database retention
  sweep (`GCON_RETENTION_SWEEP_INTERVAL_SECONDS`, 300 s). A bundle or output folder that a queued or running job, or a
  workflow job not yet submitted, still needs is never deleted. The receipt keeps the file names and hashes; the files
  can no longer be downloaded, and a finished job cannot be retried once its bundle is gone (uploading the same code
  again makes it current). A value that is not a positive number deletes nothing and is logged once. The database
  rows (jobs, receipts) have their own, separate opt-in: `GCON_DB_RETENTION_DAYS`.

---

## Operations Runbooks

### Graceful Coordinator Shutdown

```bash
# 1. Drain jobs (stop accepting new submissions)
# TODO: Add --drain flag to coordinator

# 2. Wait for running jobs to complete
watch -n 1 'curl http://localhost:8000/api/v1/cluster | grep running_jobs'

# 3. Stop coordinator
sudo systemctl stop gcon-coordinator

# 4. Backup state (if using disk storage)
tar czf /backups/gcon-state-$(date +%s).tar.gz /var/lib/gcon/storage
```

**Under `--ha`:** stopping the current leader this way releases its
lease cleanly (`coordinator.shutdown()` already calls
`leader_elector.stop(release=True)`), so a standby can acquire it
immediately rather than waiting out the full lease TTL — this is faster
than an unclean crash. See [docs/FAILOVER.md](FAILOVER.md).

### Add a New Agent

```bash
# 1. Provision machine
# 2. Install and configure (see above)
# 3. Start agent
sudo systemctl start gcon-agent

# 4. Verify registration
curl http://localhost:8000/api/v1/nodes | grep "docker-agent-1"

# 5. Confirm it's accepting jobs
# (submit a test job, check assignment)
```

### Deregister an Agent

There is no `DELETE /api/v1/nodes/{id}` on the public API — draining and
deregistration are dashboard/session-authenticated routes (RBAC
`"Manage cluster"` permission), not part of the API-key-authenticated
`/api/v1` surface. Call them from an authenticated dashboard session (or
script one with a logged-in session cookie), not with a bare `curl` and
an API key:

```bash
# Graceful deregistration (drain jobs first)

# 1. Drain the node — coordinator stops assigning it new jobs, running
#    jobs finish normally (POST /cluster/nodes/{node_id}/drain)
curl -X POST -b "session=<your dashboard session cookie>" \
  http://localhost:8000/cluster/nodes/gpu-1/drain

# 2. Wait for running jobs on gpu-1 to complete

# 3. Deregister it (POST /admin/nodes/{node_id}/deregister)
curl -X POST -b "session=<your dashboard session cookie>" \
  http://localhost:8000/admin/nodes/gpu-1/deregister

# 4. Stop agent
sudo systemctl stop gcon-agent

# 4. Perform maintenance
# (update hardware, upgrade software, etc.)

# 5. Re-register agent
sudo systemctl start gcon-agent
```

### Backup & Restore

```bash
# Back up the real state: the SQLite databases (data/), the mTLS keys
# (keys/, certs/) — there is no separate "storage" or S3 path; this is
# it, per gcon.persistence.control_plane and the repo's data/ directory
tar czf /backups/gcon-full-$(date +%Y%m%d).tar.gz \
  /opt/gcon/data \
  /opt/gcon/keys \
  /opt/gcon/certs

# Restore
sudo systemctl stop gcon-coordinator
tar xzf /backups/gcon-full-20260720.tar.gz -C /opt/gcon
sudo systemctl start gcon-coordinator
```

### Monitor Coordinator Health

`GET /api/v1/cluster` has no `status` field — use `GET /api/v1/health`,
whose `state` field is exactly what `HealthService.compute()` produces
(`"healthy"`, or one of the other states — check `checks`/`reasons` in
the same response for why, if not):

```bash
#!/bin/bash
# Monitor coordinator in production — requires an API key with
# 'View monitoring' scope (see docs/API.md)

while true; do
  response=$(curl -s -H "Authorization: Bearer $GCON_API_KEY" \
    http://localhost:8000/api/v1/health)
  state=$(echo "$response" | jq -r '.state')
  timestamp=$(date)

  echo "[$timestamp] Coordinator: $state"

  if [ "$state" != "healthy" ]; then
    echo "ALERT: Coordinator unhealthy! $(echo "$response" | jq -c '.reasons')"
    # Send to alert system
  fi
  
  sleep 30
done
```

