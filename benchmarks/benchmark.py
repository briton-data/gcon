#!/usr/bin/env python3
"""
benchmark.py -- load tool for the GCON coordinator + public REST API.

Not a unit/functional test and not scripts/benchmark.py (that one calls the
coordinator in-process, one job at a time). This one is a TRAFFIC SIMULATOR:

    * a real server process: the real coordinator, scheduler, SQLite control
      plane and FastAPI app (/api/v1) served by uvicorn on localhost;
    * N simulated nodes inside it: real GCONAgent objects registered with the
      coordinator, sending real heartbeats and taking real dispatches. Only the
      subprocess is replaced by `sleep(--job-ms)`, so the scheduler, locks,
      database and receipt path are the production code paths;
    * bots outside it, talking real HTTP with API keys: submitters that push
      jobs at a target rate, pollers, cancellers, readers and writers that hit
      every /api/v1 route, so the API is measured under contention from the
      scheduler, and the scheduler under contention from the API.

It reports throughput, queue/execution/end-to-end latency, per-endpoint API
latency, node utilisation and fairness, SQLite query cost, and LOCK CONTENTION
(every coordinator/db/registry/transport/telemetry lock is wrapped to time how
long threads wait for it and how long it is held).

    python benchmarks/benchmark.py --nodes 200 --jobs 5000
    python benchmarks/benchmark.py --nodes 200 --jobs 5000 --rate 400 --job-ms 250
    python benchmarks/benchmark.py --nodes 20 --jobs 500 --out before.json
    python benchmarks/benchmark.py --compare before.json after.json
    python benchmarks/benchmark.py --smoke        # one call to every route, then exit

Run it on a quiet machine. The bots share one Python process (the GIL); the
report says when the generator itself, not the server, was the bottleneck.
"""
from __future__ import annotations

import argparse
import http.client
import io
import itertools
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from datetime import datetime

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
perf = time.perf_counter

TERMINAL = {"completed", "failed", "cancelled", "canceled", "timeout", "timed_out", "rejected"}


# =============================================================================
# shared helpers
# =============================================================================

def pct(sorted_xs, p):
    if not sorted_xs:
        return 0.0
    return sorted_xs[min(len(sorted_xs) - 1, int(len(sorted_xs) * p))]


class ThreadDist:
    """Latency/size distribution that never makes threads fight over it: each
    thread appends to its own record, merged when asked."""
    CAP = 60000

    def __init__(self):
        self._tl = threading.local()
        self._all = []
        self._reg = threading.Lock()

    def _mine(self):
        d = getattr(self._tl, "d", None)
        if d is None:
            d = self._tl.d = {"n": 0, "total": 0.0, "max": 0.0, "s": []}
            with self._reg:
                self._all.append(d)
        return d

    def add(self, x):
        d = self._mine()
        d["n"] += 1
        d["total"] += x
        if x > d["max"]:
            d["max"] = x
        s = d["s"]
        if len(s) < self.CAP:
            s.append(x)
        else:
            j = random.randrange(d["n"])
            if j < self.CAP:
                s[j] = x

    def summary(self):
        n = sum(d["n"] for d in self._all)
        total = sum(d["total"] for d in self._all)
        samples = sorted(itertools.chain.from_iterable(d["s"] for d in self._all))
        return {
            "n": n, "total": total, "mean": (total / n if n else 0.0),
            "p50": pct(samples, 0.50), "p95": pct(samples, 0.95), "p99": pct(samples, 0.99),
            "max": max((d["max"] for d in self._all), default=0.0),
        }


def dist_summary(xs):
    xs = sorted(xs)
    n = len(xs)
    return {"n": n, "mean": (sum(xs) / n if n else 0.0), "p50": pct(xs, 0.50), "p95": pct(xs, 0.95),
            "p99": pct(xs, 0.99), "max": (xs[-1] if xs else 0.0)}


def table(headers, rows):
    rows = [[str(c) for c in r] for r in rows]
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headers)]
    line = lambda cells: "  ".join(c.ljust(w) if i == 0 else c.rjust(w) for i, (c, w) in enumerate(zip(cells, widths)))
    out = [line(headers), "  ".join("-" * w for w in widths)]
    out += [line(r) for r in rows]
    return "\n".join(out)


def ms(x):
    return f"{x * 1000:.1f}"


def parse_iso(s):
    try:
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return None


# =============================================================================
# SERVER SIDE  (python benchmark.py --serve ...): coordinator + nodes + API
# =============================================================================

class TimedLock:
    """Drop-in for threading.Lock/RLock that records how long threads WAIT to
    get it (contention) and how long it is HELD (the critical section length)."""
    WAIT_CAP = 50000

    def __init__(self, name, inner, group=None):
        self.name = name
        self.group = group or name
        self._inner = inner
        self._tl = threading.local()
        self.acq = 0
        self.contended = 0
        self.wait_total = 0.0
        self.wait_max = 0.0
        self.hold_total = 0.0
        self.hold_max = 0.0
        self.waits = []

    def acquire(self, blocking=True, timeout=-1):
        tl = self._tl
        depth = getattr(tl, "d", 0)
        if depth:                                   # re-entrant: cannot contend with itself
            self._inner.acquire()
            tl.d = depth + 1
            return True
        if self._inner.acquire(False):
            w, cont = 0.0, False
        else:
            if not blocking:
                return False
            t0 = perf()
            if not self._inner.acquire(True, timeout):
                return False
            w, cont = perf() - t0, True
        # we hold the inner lock now, so the stats below are race-free
        self.acq += 1
        if cont:
            self.contended += 1
            self.wait_total += w
            if w > self.wait_max:
                self.wait_max = w
            if len(self.waits) < self.WAIT_CAP:
                self.waits.append(w)
        tl.d = 1
        tl.t = perf()
        return True

    def release(self):
        tl = self._tl
        d = tl.d
        if d == 1:
            h = perf() - tl.t
            self.hold_total += h
            if h > self.hold_max:
                self.hold_max = h
            tl.d = 0
        else:
            tl.d = d - 1
        self._inner.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()

    def locked(self):
        return self._inner.locked() if hasattr(self._inner, "locked") else bool(getattr(self._tl, "d", 0))

    def __getattr__(self, item):
        return getattr(self._inner, item)


def lock_report(locks):
    groups = {}
    for lk in locks:
        g = groups.setdefault(lk.group, {"acq": 0, "contended": 0, "wait_total": 0.0, "wait_max": 0.0,
                                         "hold_total": 0.0, "hold_max": 0.0, "waits": []})
        g["acq"] += lk.acq
        g["contended"] += lk.contended
        g["wait_total"] += lk.wait_total
        g["wait_max"] = max(g["wait_max"], lk.wait_max)
        g["hold_total"] += lk.hold_total
        g["hold_max"] = max(g["hold_max"], lk.hold_max)
        g["waits"].extend(lk.waits)
    out = {}
    for name, g in groups.items():
        w = sorted(g["waits"])
        out[name] = {
            "acquisitions": g["acq"], "contended": g["contended"],
            "contended_pct": (100.0 * g["contended"] / g["acq"] if g["acq"] else 0.0),
            "wait_total_s": g["wait_total"], "wait_mean_ms": (1000 * g["wait_total"] / g["contended"] if g["contended"] else 0.0),
            "wait_p99_ms": 1000 * pct(w, 0.99), "wait_max_ms": 1000 * g["wait_max"],
            "hold_total_s": g["hold_total"], "hold_mean_ms": (1000 * g["hold_total"] / g["acq"] if g["acq"] else 0.0),
            "hold_max_ms": 1000 * g["hold_max"],
        }
    return out


def serve(args):
    """Child process: build the real stack, add stub-execution nodes, serve /api/v1."""
    import signal
    import uvicorn

    sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
    os.makedirs(args.workdir, exist_ok=True)
    os.chdir(args.workdir)
    # The coordinator evicts finished jobs from memory above GCON_MAX_JOBS_IN_MEMORY (default 5000), which would
    # make a big run lose records (same for receipts). Lift both for the measurement and say so in the report.
    os.environ.setdefault("GCON_MAX_JOBS_IN_MEMORY", str(args.max_jobs_in_memory))
    os.environ.setdefault("GCON_MAX_RECEIPTS_IN_MEMORY", str(args.max_jobs_in_memory))
    os.environ.setdefault("GCON_BILLING_AUTO_INVOICE", "0")       # the monthly invoicing thread is not part of what is being measured
    os.environ.setdefault("GCON_OWNER_PASSWORD", "bench-owner-pw-1")   # the staff login the dashboard bots use
    os.environ.setdefault("GCON_STRIPE_WEBHOOK_SECRET", "whsec_benchmark_only")   # so the Stripe webhook answers 400 to a forged call, not 503
    # A GitHub App of its own so the /github-app routes answer as on a configured deployment. Nothing is ever sent to GitHub:
    # the App module's single network function is replaced by one that answers "which App am I" and nothing else.
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from gcon.transport import github_app as _github_app
    _pem = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    for _name, _value in (("GITHUB_APP_ID", "1"), ("GITHUB_APP_SLUG", "gcon-benchmark"), ("GITHUB_APP_CLIENT_ID", "benchmark"),
                          ("GITHUB_APP_CLIENT_SECRET", "benchmark"), ("GITHUB_APP_PRIVATE_KEY", _pem.replace("\n", "\\n"))):
        os.environ[_name] = _value
    _github_app._request = lambda method, url, *a, **k: (200, {"id": 1, "slug": "gcon-benchmark"}) if url.endswith("/app") else (404, {})

    from gcon.cluster.coordinator import GCONCoordinator
    from gcon.dashboard.presentation import PresentationLayer
    from gcon.execution.agent import ExecutionMetrics, GCONAgent
    from gcon.management.management_layer import ManagementLayer
    from gcon.persistence.control_plane import ControlPlane
    from gcon.api import api_v1

    from gcon.transport import tls
    os.makedirs(os.path.join(args.workdir, "keys", "grpc"), exist_ok=True)
    tls.ensure_ca(os.path.join(args.workdir, "keys", "grpc"))      # so GET /enroll/ca has a real CA to serve
    cp = ControlPlane(path=os.path.join(args.workdir, "cp.db"))
    if args.sync != "full":
        cp.db._conn.execute(f"PRAGMA synchronous={args.sync.upper()}")
    co = GCONCoordinator(control_plane=cp)
    mgmt = ManagementLayer(coordinator=co, db_path=os.path.join(args.workdir, "mgmt.db"))
    pres = PresentationLayer(co)
    if args.sync != "full":                      # the management DB (keys, users, audit) has its own connection and its own sync mode
        mgmt.db._conn.execute(f"PRAGMA synchronous={args.sync.upper()}")

    rng = random.Random(args.seed)
    job_times = {}            # job_id -> (node_id, start_wall, end_wall)

    class BenchNode(GCONAgent):
        """A real GCONAgent whose 'execution' is a sleep: everything around the
        subprocess (dispatch, heartbeat, result handling, receipts) is real."""

        # Customer jobs must run on a sandboxed worker; a real one proves it with a
        # signed attestation, which the coordinator only checks for remote (gRPC) nodes.
        sandboxed = True
        agent_version = "1.1.0"             # a real worker reports its version; hosted workers older than this are not leasable

        def __init__(self, node_id):
            super().__init__(node_id)
            self.jobs_done = 0
            self.busy_s = 0.0
            self._rng = random.Random(f"{args.seed}:{node_id}")

        def execute_job(self, job_id, job_script, timeout=None, usage_report_path=None, stage_report_path=None):
            self.status = "busy"
            t0 = time.time()
            dur = max(0.0, args.job_ms / 1000.0 * self._rng.uniform(1 - args.job_jitter, 1 + args.job_jitter))
            time.sleep(dur)
            t1 = time.time()
            failed = self._rng.random() < args.fail_pct / 100.0
            self.jobs_done += 1
            self.busy_s += t1 - t0
            job_times[job_id] = (self.node_id, t0, t1)
            self.status = "idle"
            metrics = ExecutionMetrics(job_id=job_id, gpu_name="bench", gpu_memory_total=0, gpu_memory_used=0,
                                       cpu_percent=0.0, memory_percent=0.0, runtime_seconds=t1 - t0,
                                       timestamp=datetime.utcnow().isoformat()).to_dict()
            return {"job_id": job_id, "status": "failed" if failed else "success", "return_code": 1 if failed else 0,
                    "runtime_seconds": t1 - t0, "stdout": "" if failed else "bench\n",
                    "stderr": "simulated failure" if failed else "", "metrics": metrics, "usage": None,
                    "stages": [], "timestamp": datetime.utcnow().isoformat() + "Z"}

    # ---- tenants and their API keys (real signup path, plan chosen by --plan)
    tenants = []
    for i in range(args.tenants):
        r = mgmt.signup_customer(f"Bench Org {i}", f"Bench {i}", f"bench{i}-{os.getpid()}@bench.test", "bench-password-1", plan=args.plan)
        tenants.append({"org_id": r["organization"]["org_id"], "key": r["api_key"]["secret"], "nodes": []})

    # ---- nodes: owned by tenants round-robin, heartbeating like real workers
    nodes = []
    t_nodes = time.time()
    for i in range(args.nodes):
        node = BenchNode(f"bench-{i:04d}")
        node.org_id = tenants[i % args.tenants]["org_id"]
        co.register_agent(node)
        node.start_heartbeat(co, interval=args.hb_interval)
        tenants[i % args.tenants]["nodes"].append(node.node_id)
        nodes.append(node)
    node_setup_s = time.time() - t_nodes

    # ---- the kinds of worker the customer nodes above are not, so the staff dashboard's worker view has every kind to
    # count: GCON-hosted fleet workers (unleased, so they take no customer jobs) and quarantined workers. They are kept
    # OUT of `nodes`, so per-node job counts, utilisation and capacity stay comparable with earlier reports.
    for i in range(args.fleet_nodes):
        node = BenchNode(f"bench-fleet-{i:02d}")
        cp.fleet_nodes.add(node.node_id, None)
        co.register_agent(node)
        node.start_heartbeat(co, interval=args.hb_interval)
    for i in range(args.quarantined):
        node = BenchNode(f"bench-quarantined-{i:02d}")
        node.org_id = tenants[0]["org_id"]
        co.register_agent(node)
        node.start_heartbeat(co, interval=args.hb_interval)
        co.registry.set_quarantined(node.node_id, True, reason="benchmark: simulated receipt verification failures")

    # ---- instrumentation: lock wait/hold, hot method timings, SQL cost
    locks = []

    def wrap_lock(path, group=None):
        obj = None
        try:
            parts = path.split(".")
            obj = {"coordinator": co, "control_plane": cp, "management": mgmt}[parts[0]]
            for p in parts[1:-1]:
                obj = getattr(obj, p)
            inner = getattr(obj, parts[-1])
            tl = TimedLock(path, inner, group)
            setattr(obj, parts[-1], tl)
            locks.append(tl)
            return True
        except Exception:
            return False

    wanted = ["coordinator.jobs_lock", "coordinator.receipts_lock", "coordinator.replica_receipts_lock",
              "coordinator._quarantine_lock", "coordinator.registry._lock", "coordinator.communication._lock",
              "coordinator.event_bus._lock", "coordinator.telemetry._lock", "control_plane.db._lock",
              "management.db._lock"]
    instrumented = [] if args.no_instrument else [p for p in wanted if wrap_lock(p)]
    for i in range(0 if args.no_instrument else len(api_v1._IDEMPOTENCY_LOCKS)):
        tl = TimedLock(f"api.idempotency[{i}]", api_v1._IDEMPOTENCY_LOCKS[i], group="api.idempotency (64 stripes)")
        api_v1._IDEMPOTENCY_LOCKS[i] = tl
        locks.append(tl)
    if not args.no_instrument:
        instrumented.append("api.idempotency (64 stripes)")

    methods = {}

    def wrap_method(obj, name, label):
        if not hasattr(obj, name):
            return
        orig = getattr(obj, name)
        d = methods.setdefault(label, ThreadDist())

        def timed(*a, **k):
            t = perf()
            try:
                return orig(*a, **k)
            finally:
                d.add(perf() - t)
        setattr(obj, name, timed)

    if not args.no_instrument:
        for name in ("submit_job", "assign_job", "receive_heartbeat", "_commit_receipt_verification"):
            wrap_method(co, name, f"coordinator.{name}")
        for name in ("execute", "executemany", "query", "query_one"):
            wrap_method(cp.db, name, f"sqlite.{name}")

    # ---- the app, plus bench-only control routes (localhost, no auth)
    app = api_v1.create_api_v1_app(mgmt, pres)
    routes = sorted({f"{m} {r.path}" for r in app.routes if hasattr(r, "methods") for m in r.methods
                     if m not in ("HEAD", "OPTIONS") and not r.path.startswith(("/docs", "/redoc", "/openapi"))})

    # ---- the staff dashboard (pages, /management JSON, live websocket) on a second port. It is built over the SAME
    # coordinator and management layer. WebServer makes its own ManagementLayer, and a second one would take over the
    # coordinator's hooks (plan rules, caps) and change what the API run measures, so it is handed this one instead.
    import shutil
    import gcon.dashboard.web_server as web_server_module
    for d in ("templates", "static"):                       # WebServer reads these relative to the working directory
        if not os.path.exists(os.path.join(args.workdir, d)):
            shutil.copytree(os.path.join(REPO_ROOT, d), os.path.join(args.workdir, d))
    real_management_layer = web_server_module.ManagementLayer
    web_server_module.ManagementLayer = lambda *a, **k: mgmt
    try:
        web = web_server_module.WebServer(pres)
    finally:
        web_server_module.ManagementLayer = real_management_layer
    if not args.no_instrument:
        wrap_method(web, "_build_live_payload", "dashboard.live_payload (one viewer, one update)")
        wrap_method(co, "get_worker_overview", "coordinator.get_worker_overview")
        wrap_method(co, "get_cluster_health", "coordinator.get_cluster_health")
        wrap_method(mgmt, "get_org_usage_summary", "management.get_org_usage_summary")
    dash_routes = sorted({r.path for r in web.app.routes if "GET" in (getattr(r, "methods", None) or ())
                          and "{" not in r.path and not r.path.startswith(("/docs", "/redoc", "/openapi"))})
    dash_not_swept = sorted({f"{m} {r.path}" for r in web.app.routes for m in (getattr(r, "methods", None) or ())
                             if m not in ("HEAD", "OPTIONS") and not (m == "GET" and "{" not in r.path)
                             and not r.path.startswith(("/docs", "/redoc", "/openapi"))})
    dash_port = free_port()
    owner_email = next(u.email for u in mgmt.user_registry.users.values() if u.role == "Owner")

    samples = {"t": [], "cpu": [], "rss_mb": [], "threads": [], "busy_nodes": []}
    stop_sampler = threading.Event()
    try:
        import psutil
        proc = psutil.Process()
        proc.cpu_percent()
    except Exception:
        psutil = None
        proc = None

    def sampler():
        while not stop_sampler.wait(0.5):
            samples["t"].append(time.time())
            samples["busy_nodes"].append(sum(1 for n in nodes if n.status == "busy"))
            if proc is not None:
                samples["cpu"].append(proc.cpu_percent())
                samples["rss_mb"].append(proc.memory_info().rss / 1e6)
                samples["threads"].append(proc.num_threads())

    def snapshot_jobs():
        for _ in range(5):
            try:
                return list(co.jobs.items())
            except RuntimeError:           # dict changed size during copy; try again
                time.sleep(0.001)
        return []

    @app.get("/__bench/progress", include_in_schema=False)
    def bench_progress():
        by = {}
        for _jid, j in snapshot_jobs():
            s = j.get("status", "?")
            by[s] = by.get(s, 0) + 1
        terminal = sum(v for k, v in by.items() if k in TERMINAL)
        return {"total": sum(by.values()), "by_status": by, "terminal": terminal,
                "nonterminal": sum(by.values()) - terminal, "executed": len(job_times)}

    @app.get("/__bench/scheduler", include_in_schema=False)
    def bench_scheduler():
        st = co.scheduler_stats
        try:
            data = st.snapshot() if hasattr(st, "snapshot") else {k: str(v)[:300] for k, v in vars(st).items()}
        except Exception as e:
            data = {"error": repr(e)}
        return {"stats": data, "queue": co.job_queue.qsize(), "available_nodes": len(co.registry.available_nodes()),
                "nodes": len(co.registry.nodes), "paused": co.scheduler_paused,
                "scheduler_alive": getattr(getattr(co, "scheduler_thread", None), "is_alive", lambda: None)()}

    @app.get("/__bench/info", include_in_schema=False)
    def bench_info():
        return {"routes": routes, "tenants": tenants, "locks_instrumented": instrumented, "node_setup_s": node_setup_s,
                "pid": os.getpid(),
                "dashboard": {"port": dash_port, "routes": dash_routes, "not_swept": dash_not_swept,
                              "owner_email": owner_email, "owner_password": os.environ["GCON_OWNER_PASSWORD"]},
                # what the dashboard's worker view must add up to, from what this setup registered
                "expected_workers": {"total": len(nodes) + args.fleet_nodes + args.quarantined,
                                     "gcon_fleet": args.fleet_nodes, "customer_hosted": len(nodes) + args.quarantined,
                                     "quarantined": args.quarantined}}

    @app.get("/__bench/stats", include_in_schema=False)
    def bench_stats():
        jobs = snapshot_jobs()
        q_wait, exec_t, e2e = [], [], []
        for jid, j in jobs:
            jt = job_times.get(jid)
            sub, done = parse_iso(j.get("created_at") or ""), parse_iso(j.get("completed_at") or "")
            if jt and sub is not None:
                q_wait.append(max(0.0, jt[1] - sub))
                exec_t.append(jt[2] - jt[1])
                if done is not None:
                    e2e.append(max(0.0, done - sub))
        by = {}
        for _jid, j in jobs:
            by[j.get("status", "?")] = by.get(j.get("status", "?"), 0) + 1
        span = (max((v[2] for v in job_times.values()), default=0) - min((v[1] for v in job_times.values()), default=0)) or 1e-9
        per_node = [{"node": n.node_id, "jobs": n.jobs_done, "busy_s": n.busy_s} for n in nodes]
        receipts = None
        try:
            receipts = len(co.receipts)
        except Exception:
            pass
        return {
            "queue_wait_s": q_wait, "exec_s": exec_t, "e2e_s": e2e, "by_status": by, "receipts": receipts,
            "first_start": min((v[1] for v in job_times.values()), default=None),
            "last_end": max((v[2] for v in job_times.values()), default=None), "exec_span_s": span,
            "nodes": per_node, "locks": lock_report(locks),
            "methods": {k: v.summary() for k, v in methods.items()},
            "samples": samples,
            "inflight_after": getattr(co, "count_inflight_jobs", lambda *_: None)(tenants[0]["org_id"]) if tenants else None,
        }

    @app.on_event("startup")
    async def _tune():
        import anyio.to_thread
        anyio.to_thread.current_default_thread_limiter().total_tokens = args.api_threads

    threading.Thread(target=sampler, daemon=True).start()
    cfg = uvicorn.Config(app, host="127.0.0.1", port=args.port, log_level="warning", backlog=4096,
                         timeout_keep_alive=30, access_log=False)
    server = uvicorn.Server(cfg)
    try:
        signal.signal(signal.SIGTERM, lambda *_: setattr(server, "should_exit", True))
    except Exception:
        pass
    dash_server = uvicorn.Server(uvicorn.Config(web.app, host="127.0.0.1", port=dash_port, log_level="warning",
                                                backlog=1024, access_log=False))
    dash_server.install_signal_handlers = lambda: None            # not the main thread
    threading.Thread(target=dash_server.run, daemon=True).start()
    open(args.ready_file, "w").write("ready")
    server.run()
    dash_server.should_exit = True
    stop_sampler.set()


# =============================================================================
# CLIENT SIDE: bots, phases, report
# =============================================================================

_ID_SEGMENT = {"jobs": "{id}", "nodes": "{id}", "receipts": "{id}", "invoices": "{id}", "api-keys": "{id}", "leases": "{id}", "outputs": "{id}"}


def templ(method, path):
    """'GET /jobs/job_abc/attempts' -> 'GET /jobs/{id}/attempts' so every id lands in one row."""
    path = path.split("?", 1)[0]
    parts = path.split("/")
    for i in range(1, len(parts) - 1):
        if parts[i] in _ID_SEGMENT and parts[i + 1] and parts[i + 1] not in ("clear",):
            parts[i + 1] = "{id}"
    return f"{method} {'/'.join(parts)}"


class Api:
    """One keep-alive HTTP connection per thread; every call is timed and recorded."""

    def __init__(self, port):
        self.port = port
        self.tl = threading.local()
        self.lat = {}                  # label -> ThreadDist
        self.status = {}               # label -> {code: n}   (per-thread merged at the end)
        self._st = []
        self._reg = threading.Lock()
        self.dist_lock = threading.Lock()
        self._bundles = {}             # api key -> hash of the tiny code bundle uploaded for it

    def bundle(self, key):
        """The hash of a tiny code bundle uploaded for this key. A job is a command run inside uploaded code, so
        every job submission names one; each key uploads it once."""
        with self.dist_lock:
            known = self._bundles.get(key)
        if known:
            return known
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("main.py", "print('bench')\n")
        code, raw, _ = self.call("POST", "/code-bundles", key, label="POST /code-bundles", raw=buf.getvalue())
        digest = json.loads(raw.decode()).get("code_bundle") if code == 200 else None
        with self.dist_lock:
            self._bundles[key] = digest
        return digest

    def _conn(self):
        c = getattr(self.tl, "c", None)
        if c is None:
            c = self.tl.c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
        return c

    def _stat(self):
        s = getattr(self.tl, "s", None)
        if s is None:
            s = self.tl.s = {}
            with self._reg:
                self._st.append(s)
        return s

    def _dist(self, label):
        d = self.lat.get(label)
        if d is None:
            with self.dist_lock:
                d = self.lat.setdefault(label, ThreadDist())
        return d

    def call(self, method, path, key=None, body=None, label=None, headers=None, raw=None):
        label = label or templ(method, path)
        h = {"Content-Type": "application/json"}
        if key:
            h["Authorization"] = f"Bearer {key}"
        if headers:
            h.update(headers)
        data = json.dumps(body) if body is not None else None
        if raw is not None:                       # a zip file, not JSON
            data, h["Content-Type"] = raw, "application/octet-stream"
        t0 = perf()
        code, raw = 0, b""
        try:
            c = self._conn()
            c.request(method, path, body=data, headers=h)
            r = c.getresponse()
            raw = r.read()
            code = r.status
        except Exception:
            try:
                self.tl.c.close()
            except Exception:
                pass
            self.tl.c = None
        dt = perf() - t0
        self._dist(label).add(dt)
        st = self._stat().setdefault(label, {})
        st[code] = st.get(code, 0) + 1
        return code, raw, dt

    def json(self, *a, **k):
        code, raw, dt = self.call(*a, **k)
        try:
            return code, json.loads(raw.decode() or "null")
        except Exception:
            return code, None

    def merged_status(self):
        out = {}
        for s in self._st:
            for label, codes in s.items():
                o = out.setdefault(label, {})
                for c, n in codes.items():
                    o[c] = o.get(c, 0) + n
        return out


class Load:
    def __init__(self, args, api, tenants, routes):
        self.args, self.api, self.tenants = args, api, tenants
        self.routes = set(routes)
        self.accepted = []                       # (job_id, tenant_idx)
        self.accepted_lock = threading.Lock()
        self.seq = itertools.count()
        self.seq_lock = threading.Lock()
        self.send_lag = ThreadDist()
        self.stop = threading.Event()
        self.submit_done = threading.Event()
        self.t0 = None
        self.cancel_q = []
        self.cancel_lock = threading.Lock()
        self.rejected = 0
        self.submitted_n = 0
        self.run_id = f"{os.getpid()}-{int(time.time())}"
        self.bot_errors = []
        self.receipt_ids = []
        self.key_of = lambda ti: tenants[ti]["key"]

    def guard(self, fn, *a):
        """Run a bot; a crash is recorded and reported instead of silently shrinking the load."""
        def run():
            try:
                fn(*a)
            except Exception as e:
                import traceback
                self.bot_errors.append(f"{fn.__name__}: {e!r}")
                traceback.print_exc()
        return run

    def has(self, route):
        return route in self.routes

    # ---- bots ----------------------------------------------------------------
    def submitter(self, bot_id):
        a = self.args
        rnd = random.Random(a.seed + bot_id)
        while not self.stop.is_set():
            with self.seq_lock:
                i = next(self.seq)
            if i >= a.jobs:
                break
            if a.rate > 0:
                due = self.t0 + i / a.rate
                now = perf()
                if due > now:
                    time.sleep(due - now)
                    self.send_lag.add(0.0)
                else:
                    self.send_lag.add(now - due)       # the generator itself is behind schedule
            ti = i % len(self.tenants)
            code, doc = self.api.json("POST", "/jobs", self.key_of(ti),
                                          {"command": "echo bench", "client_reference": f"b{i}",
                                           "code_bundle": self.api.bundle(self.key_of(ti))},
                                          label="POST /jobs", headers={"Idempotency-Key": f"bench-{self.run_id}-{i}"})
            if code in (200, 201, 202) and isinstance(doc, dict) and doc.get("job_id"):
                with self.accepted_lock:
                    self.accepted.append((doc["job_id"], ti))
                if a.cancel_pct and rnd.random() < a.cancel_pct / 100.0:
                    with self.cancel_lock:
                        self.cancel_q.append((doc["job_id"], ti, perf() + rnd.uniform(0.0, 0.3)))
            else:
                self.rejected += 1
            self.submitted_n += 1

    def canceller(self):
        while not self.stop.is_set():
            item = None
            with self.cancel_lock:
                if self.cancel_q and self.cancel_q[0][2] <= perf():
                    item = self.cancel_q.pop(0)
            if item is None:
                time.sleep(0.02)
                continue
            self.api.call("POST", f"/jobs/{item[0]}/cancel", self.key_of(item[1]), label="POST /jobs/{id}/cancel")

    def poller(self, bot_id):
        """A customer waiting for a result: polls its own job until it is terminal."""
        rnd = random.Random(self.args.seed + 1000 + bot_id)
        mine = {}
        while not self.stop.is_set():
            with self.accepted_lock:
                n = len(self.accepted)
            if n == 0:
                time.sleep(0.05)
                continue
            while len(mine) < 8:
                with self.accepted_lock:
                    jid, ti = self.accepted[rnd.randrange(len(self.accepted))]
                if rnd.random() * 100 < self.args.poll_pct * 4:
                    mine[jid] = ti
                else:
                    break
            for jid, ti in list(mine.items()):
                code, doc = self.api.json("GET", f"/jobs/{jid}", self.key_of(ti), label="GET /jobs/{id}")
                if code in (404,) or (isinstance(doc, dict) and doc.get("status") in TERMINAL):
                    mine.pop(jid, None)
            time.sleep(0.25)

    def reader(self, bot_id, per_bot_rps):
        rnd = random.Random(self.args.seed + 2000 + bot_id)
        plain = [("GET /cluster", 3), ("GET /health", 3), ("GET /metrics", 2), ("GET /nodes", 3), ("GET /jobs", 5),
                 ("GET /account/plan", 2), ("GET /billing/usage", 1), ("GET /billing/pricing", 1), ("GET /billing/invoices", 1),
                 ("GET /org/shared-pool", 1), ("GET /receipts", 3), ("GET /artifacts", 1), ("GET /workflows", 1),
                 ("GET /whoami", 2), ("GET /auth/api-keys", 1), ("GET /telemetry/events", 1), ("GET /enroll/ca", 1)]
        plain = [(r, w) for r, w in plain if self.has(r)]
        by_id = [("GET /jobs/{id}", 4), ("GET /jobs/{id}/attempts", 1), ("GET /receipts/{id}", 0)]
        node_ids = [n for t in self.tenants for n in t["nodes"]]
        choices, weights = zip(*(plain + [("GET /nodes/{id}", 1), ("GET /nodes/{id}/enrollment-history", 1),
                                          ("GET /jobs/{id}", 3), ("GET /jobs/{id}/attempts", 1),
                                          ("GET /receipts/{id}", 2), ("POST /workflows", 1), ("KEYS", 1)]))
        interval = 1.0 / per_bot_rps if per_bot_rps > 0 else 0
        nxt = perf()
        while not self.stop.is_set():
            if interval:
                nxt += interval
                d = nxt - perf()
                if d > 0:
                    time.sleep(d)
            ti = rnd.randrange(len(self.tenants))
            key = self.key_of(ti)
            ep = rnd.choices(choices, weights)[0]
            if ep == "GET /nodes/{id}" and node_ids:
                nid = rnd.choice(self.tenants[ti]["nodes"] or node_ids)
                self.api.call("GET", f"/nodes/{nid}", key, label=ep)
            elif ep == "GET /nodes/{id}/enrollment-history" and node_ids:
                nid = rnd.choice(self.tenants[ti]["nodes"] or node_ids)
                self.api.call("GET", f"/nodes/{nid}/enrollment-history", key, label=ep)
            elif ep in ("GET /jobs/{id}", "GET /jobs/{id}/attempts"):
                mine = None
                with self.accepted_lock:
                    if self.accepted:
                        mine = self.accepted[rnd.randrange(len(self.accepted))]
                if mine:
                    suffix = "" if ep == "GET /jobs/{id}" else "/attempts"
                    self.api.call("GET", f"/jobs/{mine[0]}{suffix}", self.key_of(mine[1]), label=ep)
            elif ep == "GET /receipts":
                code, doc = self.api.json("GET", "/receipts", key, label=ep)
                if code == 200 and isinstance(doc, list):
                    for r in doc[:20]:
                        if isinstance(r, dict) and r.get("receipt_id") and len(self.receipt_ids) < 2000:
                            self.receipt_ids.append((r["receipt_id"], ti))
            elif ep == "GET /receipts/{id}":
                if self.receipt_ids:
                    rid, rti = self.receipt_ids[rnd.randrange(len(self.receipt_ids))]
                    self.api.call("GET", f"/receipts/{rid}", self.key_of(rti), label=ep)
            elif ep == "POST /workflows":
                n = rnd.randrange(10 ** 9)
                bundle = self.api.bundle(key)
                self.api.call("POST", "/workflows", key, {"name": f"wf{n}", "jobs": [
                    {"job_id": "a", "command": "echo a", "code_bundle": bundle},
                    {"job_id": "b", "command": "echo b", "code_bundle": bundle, "depends_on": ["a"]}]},
                    label=ep)
            elif ep == "KEYS":
                code, doc = self.api.json("POST", "/auth/api-keys", key, {"name": f"bench-{rnd.randrange(10**9)}"}, label="POST /auth/api-keys")
                if code in (200, 201) and isinstance(doc, dict) and doc.get("key_id"):
                    self.api.call("DELETE", f"/auth/api-keys/{doc['key_id']}", key, label="DELETE /auth/api-keys/{id}")
            else:
                path = ep.split(" ", 1)[1]
                self.api.call("GET", path, key if ep != "GET /enroll/ca" else None, label=ep)

    def login_bot(self, per_bot_rps):
        """Password verification is deliberately slow (CPU heavy); include a trickle of it."""
        interval = 1.0 / per_bot_rps
        nxt = perf()
        i = 0
        while not self.stop.is_set():
            nxt += interval
            d = nxt - perf()
            if d > 0:
                time.sleep(d)
            self.api.call("POST", "/auth/login", None, {"email": self.args.login_email, "password": "bench-password-1"}, label="POST /auth/login")
            i += 1


def smoke(api, load, routes, tenants, with_leases=False):
    """One call to every route (so coverage is real, not assumed). Returns {route: status}.

    Every route is called with a harmless request: the password routes with an address that does not exist and a
    token that is not real (so no email is sent), /jobs/clear with a job id that does not exist (so nothing is
    deleted). The worker-lease routes lease a GCON-hosted worker to the first tenant, which would change which jobs
    that worker takes, so they run only when asked (the final sweep, and --smoke), not before the load starts.
    Entries named "check: ..." are behaviours rather than routes: 200 if it held, 599 if it did not."""
    key = tenants[0]["key"]
    seen = {}
    ok, doc = api.json("POST", "/jobs", key,
                       {"command": "echo smoke", "client_reference": "smoke-1", "code_bundle": api.bundle(key)}, label="POST /jobs")
    jid = doc.get("job_id") if isinstance(doc, dict) else None
    code, wf = api.json("POST", "/workflows", key, {"name": "smoke", "jobs": [{"job_id": "a", "command": "echo a", "code_bundle": api.bundle(key)}]}, label="POST /workflows")
    kcode, k = api.json("POST", "/auth/api-keys", key, {"name": "smoke"}, label="POST /auth/api-keys")
    rcode, rec = api.json("GET", "/receipts", key, label="GET /receipts")
    receipt_id = rec[0].get("receipt_id") if isinstance(rec, list) and rec else "rcpt_bench_missing"
    inv_code, invs = api.json("GET", "/billing/invoices", key, label="GET /billing/invoices")
    inv_id = invs[0].get("invoice_id") if isinstance(invs, list) and invs else "inv_bench_missing"      # none issued yet: still hits the route (404)
    nid = tenants[0]["nodes"][0] if tenants[0]["nodes"] else None
    plan = [("GET", "/cluster"), ("GET", "/health"), ("GET", "/metrics"), ("GET", "/nodes"), ("GET", "/jobs"), ("GET", "/workflows"),
            ("GET", "/artifacts"), ("GET", "/telemetry/events"), ("GET", "/account/plan"), ("GET", "/billing/pricing"),
            ("GET", "/billing/usage"), ("GET", "/org/shared-pool"), ("GET", "/whoami"), ("GET", "/auth/api-keys")]
    if nid:
        plan += [("GET", f"/nodes/{nid}"), ("GET", f"/nodes/{nid}/enrollment-history")]
    if jid:
        plan += [("GET", f"/jobs/{jid}"), ("GET", f"/jobs/{jid}/attempts"), ("POST", f"/jobs/{jid}/cancel"), ("POST", f"/jobs/{jid}/retry"),
                 ("GET", f"/jobs/{jid}/outputs"), ("GET", f"/jobs/{jid}/outputs/none.txt")]   # no outputs yet: 404, but the route is called
    if receipt_id:
        plan.append(("GET", f"/receipts/{receipt_id}"))
    if inv_id:
        plan.append(("GET", f"/billing/invoices/{inv_id}"))
    seen["POST /jobs"], seen["POST /workflows"], seen["POST /auth/api-keys"] = ok, code, kcode
    seen["POST /code-bundles"] = 200 if api.bundle(key) else 599       # uploaded (once) for the POST /jobs above
    seen["GET /receipts"], seen["GET /billing/invoices"] = rcode, inv_code
    for method, path in plan:
        c, _, _ = api.call(method, path, key, {} if method == "POST" else None)
        seen[f"{method} {path}"] = c
    seen["GET /enroll/ca"] = api.call("GET", "/enroll/ca")[0]
    if kcode in (200, 201) and isinstance(k, dict) and k.get("key_id"):
        seen["DELETE /auth/api-keys/{id}"] = api.call("DELETE", f"/auth/api-keys/{k['key_id']}", key)[0]
    # the organization's callback signing secret
    seen["GET /callback-secret"] = api.call("GET", "/callback-secret", key)[0]
    sc, sec = api.json("POST", "/callback-secret", key, {})
    seen["POST /callback-secret"] = sc
    # the organization's GitHub token (write-only): check, set a fake one, delete it again
    seen["GET /github-token"] = api.call("GET", "/github-token", key)[0]
    seen["PUT /github-token"] = api.call("PUT", "/github-token", key, {"token": "ghp_benchmark_not_a_real_token_0000"})[0]
    seen["DELETE /github-token"] = api.call("DELETE", "/github-token", key)[0]
    # the GitHub App connection: status, start, a completion that was never started (refused before GitHub is asked), disconnect
    seen["GET /github-app"] = api.call("GET", "/github-app", key)[0]
    seen["POST /github-app/start"] = api.call("POST", "/github-app/start", key, {})[0]
    seen["POST /github-app/complete"] = api.call("POST", "/github-app/complete", key, {"code": "benchmark", "installation_id": 1})[0]
    seen["DELETE /github-app"] = api.call("DELETE", "/github-app", key)[0]
    # AI-agent access: the connections a person has approved, and a consent request that does not exist
    seen["GET /agent/grants"] = api.call("GET", "/agent/grants", key)[0]
    seen["GET /agent/consent/{request_id}"] = api.call("GET", "/agent/consent/benchmark", key)[0]
    seen["POST /agent/consent/{request_id}"] = api.call("POST", "/agent/consent/benchmark", key, {"approve": False})[0]
    seen["DELETE /agent/grants/{grant_id}"] = api.call("DELETE", "/agent/grants/benchmark", key)[0]
    # a retry with the same Idempotency-Key must return the first job / workflow, not make another
    idem = f"smoke-{time.time_ns()}"
    h = {"Idempotency-Key": idem}
    c1, d1 = api.json("POST", "/jobs", key, {"command": "echo idem", "code_bundle": api.bundle(key)},
                         label="POST /jobs (idempotent)", headers=h)
    c2, d2 = api.json("POST", "/jobs", key, {"command": "echo idem", "code_bundle": api.bundle(key)},
                         label="POST /jobs (idempotent)", headers=h)
    seen["check: POST /jobs Idempotency-Key replays the same job"] = 200 if (
        c1 == c2 == 200 and isinstance(d1, dict) and isinstance(d2, dict) and d1.get("job_id") == d2.get("job_id")) else 599
    wf_body = {"name": "smoke-idem", "jobs": [{"job_id": "a", "command": "echo a", "code_bundle": api.bundle(key)}]}
    w1c, w1 = api.json("POST", "/workflows", key, wf_body, label="POST /workflows (idempotent)", headers=h)
    w2c, w2 = api.json("POST", "/workflows", key, wf_body, label="POST /workflows (idempotent)", headers=h)
    seen["check: POST /workflows Idempotency-Key replays the same workflow"] = 200 if (
        w1c == w2c == 200 and isinstance(w1, dict) and isinstance(w2, dict) and w1.get("workflow_id") == w2.get("workflow_id")) else 599
    # routes that would email or delete, called so that they can do neither
    seen["POST /auth/forgot-password"] = api.call("POST", "/auth/forgot-password", None, {"email": "nobody-smoke@bench.test"})[0]
    seen["POST /auth/reset-password"] = api.call("POST", "/auth/reset-password", None, {"token": "not-a-real-token", "new_password": "smoke-password-1"})[0]
    # public and called by Stripe, not by customers: called with a forged signature, which it must refuse (400)
    seen["POST /webhooks/stripe"] = api.call("POST", "/webhooks/stripe", None, {"id": "evt_bench"}, headers={"Stripe-Signature": "t=1,v1=00"})[0]
    seen["POST /jobs/clear"] = api.call("POST", "/jobs/clear", key, {"job_ids": ["job_bench_missing"]})[0]
    if with_leases:
        seen["GET /workers/leases"] = api.call("GET", "/workers/leases", key)[0]
        lc, leases = api.json("POST", "/workers/leases", key, {"count": 1})
        seen["POST /workers/leases"] = lc
        if lc in (200, 201) and isinstance(leases, list) and leases and leases[0].get("lease_id"):
            seen["DELETE /workers/leases/{id}"] = api.call("DELETE", f"/workers/leases/{leases[0]['lease_id']}", key)[0]
    # account lifecycle on a throwaway tenant: signup -> login -> change password -> delete account
    email = f"smoke-{int(time.time())}@bench.test"
    pw = "smoke-password-1"
    c, s = api.json("POST", "/auth/signup", None, {"org_name": "Smoke Org", "name": "Smoke", "email": email, "password": pw})
    seen["POST /auth/signup"] = c
    if c == 200 and isinstance(s, dict):
        c2, l = api.json("POST", "/auth/login", None, {"email": email, "password": pw})
        seen["POST /auth/login"] = c2
        sk = (l or s).get("api_key", {}).get("secret") if isinstance((l or s), dict) else None
        if sk:
            c3, _, _ = api.call("POST", "/auth/change-password", sk, {"current_password": pw, "new_password": pw + "x"})
            seen["POST /auth/change-password"] = c3
            c4, _, _ = api.call("POST", "/auth/delete-account", sk, {"password": pw + "x", "org_name": "Smoke Org"})
            seen["POST /auth/delete-account"] = c4
    return seen


def uncovered_routes(routes, swept, endpoints=()):
    """Routes on /api/v1 that nothing called. A call to GET /jobs/job_abc counts for GET /jobs/{job_id}. No route is
    exempt: one that cannot be called harmlessly has to be called with a harmless request (see smoke())."""
    import re

    def norm(r):
        return re.sub(r"\{[^}]+\}", "{id}", r)
    hit = {norm(templ(k.split(" ", 1)[0], k.split(" ", 1)[1])) for k in swept if not k.startswith("check:")}
    hit |= {norm(k) for k in endpoints}
    return [r for r in routes if norm(r) not in hit]


def staff_login(dash):
    """Log in to the dashboard as the owner and return the session cookie header value."""
    c = http.client.HTTPConnection("127.0.0.1", dash["port"], timeout=60)
    c.request("POST", "/auth/login", body=json.dumps({"email": dash["owner_email"], "password": dash["owner_password"]}),
              headers={"Content-Type": "application/json"})
    r = c.getresponse()
    r.read()
    cookies = [v.split(";", 1)[0] for k, v in r.getheaders() if k.lower() == "set-cookie"]
    c.close()
    if r.status != 200 or not cookies:
        raise RuntimeError(f"dashboard staff login failed: HTTP {r.status}")
    return "; ".join(cookies)


def wait_dashboard(port, seconds=60):
    t0 = time.time()
    while time.time() - t0 < seconds:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c.request("GET", "/login")
            ok = c.getresponse().status == 200
            c.close()
            if ok:
                return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def smoke_dashboard(dash, cookie):
    """Every read-only dashboard route that takes no id (pages and /management JSON), as a logged-in owner.
    Returns {route: status}. The routes that change something, and the ones that need an id, are listed by the
    server (info["dashboard"]["not_swept"]) and reported as not exercised, not hidden."""
    api = Api(dash["port"])
    seen = {}
    for path in dash["routes"]:
        seen[f"GET {path}"] = api.call("GET", path, None, None, label=f"GET {path}", headers={"Cookie": cookie})[0]
    return seen, api


def worker_view_problems(overview, expected):
    """Does the dashboard's worker view add up to what was registered? Returns a list of what does not."""
    if not isinstance(overview, dict):
        return ["no worker_overview in the dashboard payload"]
    out = []
    kinds, states = overview.get("kinds", {}), overview.get("states", {})
    if overview.get("total") != expected["total"]:
        out.append(f"total workers {overview.get('total')} != {expected['total']} registered")
    if sum(states.values()) != overview.get("total"):
        out.append(f"states add up to {sum(states.values())}, not the total {overview.get('total')}")
    if sum(k.get("total", 0) for k in kinds.values()) != overview.get("total"):
        out.append("kinds do not add up to the total")
    if kinds.get("gcon_fleet", {}).get("total") != expected["gcon_fleet"]:
        out.append(f"gcon_fleet {kinds.get('gcon_fleet', {}).get('total')} != {expected['gcon_fleet']}")
    if kinds.get("customer_hosted", {}).get("total") != expected["customer_hosted"]:
        out.append(f"customer_hosted {kinds.get('customer_hosted', {}).get('total')} != {expected['customer_hosted']}")
    if states.get("quarantined") != expected["quarantined"]:
        out.append(f"quarantined {states.get('quarantined')} != {expected['quarantined']}")
    if overview.get("attention_total", 0) < expected["quarantined"]:
        out.append("a quarantined worker is not in the needs-attention list")
    return out


class DashboardViewers:
    """Staff browsers holding the live websocket open: each gets a full dashboard update every ~2s, which is
    built on the server for every viewer separately."""

    def __init__(self, dash, cookie, n, stop):
        self.dash, self.cookie, self.n, self.stop = dash, cookie, n, stop
        self.intervals, self.sizes, self.errors = [], [], []
        self.last_overview = None
        self.updates = 0
        self.lock = threading.Lock()
        self.threads = []

    def _run(self):
        from websockets.sync.client import connect
        try:
            with connect(f"ws://127.0.0.1:{self.dash['port']}/ws", additional_headers={"Cookie": self.cookie},
                         max_size=None, open_timeout=30) as ws:
                prev = None
                while not self.stop.is_set():
                    try:
                        msg = ws.recv(timeout=5)
                    except TimeoutError:
                        continue
                    now = perf()
                    doc = json.loads(msg)
                    with self.lock:
                        self.updates += 1
                        self.sizes.append(len(msg))
                        if prev is not None:
                            self.intervals.append(now - prev)
                        self.last_overview = doc.get("worker_overview")
                    prev = now
        except Exception as e:
            with self.lock:
                self.errors.append(repr(e)[:200])

    def start(self):
        for _ in range(self.n):
            t = threading.Thread(target=self._run, daemon=True)
            t.start()
            self.threads.append(t)

    def finish(self):
        self.stop.set()
        for t in self.threads:
            t.join(timeout=8)
        with self.lock:
            iv = sorted(self.intervals)
            q = lambda p: iv[min(len(iv) - 1, int(p * len(iv)))] if iv else None
            return {"viewers": self.n, "updates": self.updates, "errors": self.errors[:3], "error_count": len(self.errors),
                    "update_interval_s": {"p50": q(0.5), "p95": q(0.95), "max": iv[-1] if iv else None},
                    "payload_kb_mean": (sum(self.sizes) / len(self.sizes) / 1024) if self.sizes else None}


def one_dashboard_update(dash, cookie):
    """A single live update, for the worker view check when no viewers are running (--smoke)."""
    from websockets.sync.client import connect
    with connect(f"ws://127.0.0.1:{dash['port']}/ws", additional_headers={"Cookie": cookie}, max_size=None, open_timeout=30) as ws:
        return json.loads(ws.recv(timeout=30))


def run_client(args, port, info):
    tenants = info["tenants"]
    routes = info["routes"]
    api = Api(port)
    load = Load(args, api, tenants, routes)
    load.args.login_email = f"bench0-{info['pid']}@bench.test"

    print(f"[bench] smoke sweep over {len(routes)} routes ...", flush=True)
    swept = smoke(api, load, routes, tenants, with_leases=args.smoke)
    bad_smoke = {r: c for r, c in swept.items() if c >= 500 or c == 0}

    dash = info.get("dashboard")
    dashboard, cookie = {}, None
    if dash:
        if not wait_dashboard(dash["port"]):
            raise RuntimeError("the dashboard did not come up")
        cookie = staff_login(dash)
        print(f"[bench] dashboard sweep over {len(dash['routes'])} read-only routes (logged in as the owner) ...", flush=True)
        dswept, _ = smoke_dashboard(dash, cookie)
        dashboard.update({"swept": dswept, "bad": {r: c for r, c in dswept.items() if c >= 500 or c == 0},
                          "not_swept": dash["not_swept"]})
    if args.smoke:
        if dash:
            dashboard["worker_problems"] = worker_view_problems(one_dashboard_update(dash, cookie).get("worker_overview"),
                                                                info["expected_workers"])
        return {"smoke": swept, "routes": routes, "bad": bad_smoke, "dashboard": dashboard,
                "uncovered": uncovered_routes(routes, swept)}, load, api

    def progress():
        code, doc = api.json("GET", "/__bench/progress", label="(bench) progress")
        return doc or {"total": 0, "terminal": 0, "by_status": {}}

    base = progress()
    base_executed = base["executed"]
    threads = []
    load.t0 = perf() + 0.2
    wall0 = time.time()
    for i in range(args.submit_bots):
        threads.append(threading.Thread(target=load.guard(load.submitter, i), daemon=True))
    for i in range(args.pollers):
        threads.append(threading.Thread(target=load.guard(load.poller, i), daemon=True))
    if args.cancel_pct:
        threads.append(threading.Thread(target=load.guard(load.canceller), daemon=True))
    per_bot = args.read_rps / max(1, args.reader_bots) if args.read_rps else 0
    for i in range(args.reader_bots):
        threads.append(threading.Thread(target=load.guard(load.reader, i, per_bot), daemon=True))
    if args.login_rps:
        threads.append(threading.Thread(target=load.guard(load.login_bot, args.login_rps), daemon=True))
    for t in threads:
        t.start()
    viewers = None
    if dash and args.dashboard_viewers:
        viewers = DashboardViewers(dash, cookie, args.dashboard_viewers, load.stop)
        viewers.start()

    series = []                                      # (t_rel, accepted, finished-by-nodes, running)
    cpu_me = []
    try:
        import psutil
        me = psutil.Process()
        me.cpu_percent()
    except Exception:
        me = None
    print(f"[bench] load running: {args.jobs} jobs @ {'max' if not args.rate else args.rate} /s, "
          f"{args.nodes} nodes, {args.submit_bots} submit bots, {args.reader_bots} readers ...", flush=True)
    submit_end = None
    deadline = None
    last_print = 0
    while True:
        time.sleep(0.5)
        now = time.time() - wall0
        prog = progress()
        with load.accepted_lock:
            acc = len(load.accepted)
        series.append((now, acc, prog["executed"] - base_executed, prog["by_status"].get("running", 0)))
        cpu_me.append(me.cpu_percent() if me else 0.0)
        submitters_alive = any(t.is_alive() for t in threads[:args.submit_bots])
        if (load.submitted_n >= args.jobs or not submitters_alive) and submit_end is None:
            submit_end = now
            deadline = now + args.drain_timeout
        if now - last_print >= 2:
            last_print = now
            print(f"[bench] t={now:6.1f}s  submitted={load.submitted_n:6d}  accepted={acc:6d}  finished={prog['executed'] - base_executed:6d}  "
                  f"running={prog['by_status'].get('running', 0):4d}", flush=True)
        if submit_end is not None:
            if prog["nonterminal"] == 0:
                break
            if now > deadline:
                print("[bench] drain timeout reached; reporting what finished", flush=True)
                break
        if now > args.max_seconds:
            print("[bench] --max-seconds reached", flush=True)
            break
    load.stop.set()
    for t in threads:
        t.join(timeout=5)
    wall = time.time() - wall0
    if dash:
        if viewers is not None:
            dashboard["viewers"] = viewers.finish()
            last = viewers.last_overview
        else:
            last = one_dashboard_update(dash, cookie).get("worker_overview")
        dashboard["worker_problems"] = worker_view_problems(last, info["expected_workers"])
        dashboard["worker_overview"] = last
    print("[bench] final sweep over every route (receipts exist now) ...", flush=True)
    final = smoke(api, load, routes, tenants, with_leases=True)
    swept.update(final)
    bad = {r: c for r, c in final.items() if c >= 500 or c == 0}
    bad_smoke.update(bad)
    if dash:
        dswept, _ = smoke_dashboard(dash, cookie)
        dashboard["swept"].update(dswept)
        dashboard["bad"] = {r: c for r, c in dashboard["swept"].items() if c >= 500 or c == 0}
    return {"series": series, "wall": wall, "submit_end": submit_end, "swept": swept, "bad_smoke": bad_smoke,
            "client_cpu": cpu_me, "dashboard": dashboard}, load, api


def build_report(args, run, load, api, stats, info):
    series = run["series"]
    wall = run["wall"]
    accepted = len(load.accepted)
    submit_end = run["submit_end"] or wall
    comp = [(t, d) for t, _, d, _ in series]
    done_total = comp[-1][1] if comp else 0

    def rate_between(i0, i1):
        if i1 <= i0:
            return 0.0
        return (comp[i1][1] - comp[i0][1]) / max(1e-9, comp[i1][0] - comp[i0][0])

    peak_done = max((rate_between(max(0, i - 2), i) for i in range(1, len(comp))), default=0.0)
    acc_series = [(t, a) for t, a, _, _ in series]
    peak_acc = max(((acc_series[i][1] - acc_series[max(0, i - 2)][1]) / max(1e-9, acc_series[i][0] - acc_series[max(0, i - 2)][0])
                    for i in range(1, len(acc_series))), default=0.0)
    first_done_t = next((t for t, d in comp if d > 0), None)
    active = max(1e-9, (comp[-1][0] - first_done_t)) if first_done_t is not None and comp else wall

    # throughput while jobs were still being submitted (the steady-state number), apart from the drain tail
    in_window = [(t, d) for t, d in comp if t <= submit_end]
    sustained = ((in_window[-1][1] - in_window[0][1]) / max(1e-9, in_window[-1][0] - in_window[0][0])) if len(in_window) > 1 else 0.0

    endpoints = {}
    sts = api.merged_status()
    for label, d in api.lat.items():
        if label.startswith("(bench)"):
            continue
        s = d.summary()
        codes = sts.get(label, {})
        total = sum(codes.values()) or 1
        endpoints[label] = {**s, "rps": s["n"] / wall, "status": {str(k): v for k, v in sorted(codes.items())},
                            "err5xx_pct": 100.0 * sum(v for k, v in codes.items() if k >= 500) / total,
                            "conn_fail_pct": 100.0 * codes.get(0, 0) / total}

    nodes = stats["nodes"]
    busy = [n["busy_s"] for n in nodes]
    jobs_per = [n["jobs"] for n in nodes]
    window = max(1e-9, stats["exec_span_s"])
    util = [100.0 * b / window for b in busy]
    mean = sum(jobs_per) / len(jobs_per) if jobs_per else 0
    var = (sum((x - mean) ** 2 for x in jobs_per) / len(jobs_per)) ** 0.5 if jobs_per else 0
    smp = stats["samples"]
    srv = {"cpu_mean_pct": (sum(smp["cpu"]) / len(smp["cpu"]) if smp["cpu"] else None), "cpu_peak_pct": max(smp["cpu"], default=None),
           "rss_peak_mb": max(smp["rss_mb"], default=None), "threads_peak": max(smp["threads"], default=None),
           "busy_nodes_peak": max(smp["busy_nodes"], default=0)}

    by = stats["by_status"]
    terminal_n = sum(v for k, v in by.items() if k in TERMINAL)
    stuck = sum(v for k, v in by.items() if k not in TERMINAL)
    lag = load.send_lag.summary()
    notes = []
    ccpu = run.get("client_cpu") or []
    client_cpu = sum(ccpu) / len(ccpu) if ccpu else None
    if args.rate and lag["p95"] > 0.1:
        acc_rate = accepted / max(1e-9, submit_end)
        if client_cpu is not None and client_cpu >= 85:
            notes.append(f"the load generator was CPU-bound ({client_cpu:.0f}% of a core): the offered rate was not sustained "
                         f"({acc_rate:.0f}/s vs {args.rate:.0f}/s target). Add --submit-bots or run the bots on a second machine")
        else:
            notes.append(f"the SERVER could not keep up with the offered rate: it accepted {acc_rate:.0f} jobs/s against a target of "
                         f"{args.rate:.0f}/s (bots spent their time waiting for responses; generator CPU {client_cpu:.0f}% )"
                         if client_cpu is not None else
                         f"the server accepted {acc_rate:.0f} jobs/s against a target of {args.rate:.0f}/s")
    if stuck:
        notes.append(f"{stuck} accepted jobs were still not terminal when the run ended (drain timeout or lost jobs)")
    if run["bad_smoke"]:
        notes.append(f"smoke sweep got 5xx/connection failures on: {sorted(run['bad_smoke'])}")
    five = {k: v["err5xx_pct"] for k, v in endpoints.items() if v["err5xx_pct"] > 0}
    if five:
        notes.append(f"5xx responses on: {five}")
    if load.bot_errors:
        notes.append(f"{len(load.bot_errors)} bot threads crashed, so the offered load was lower than configured: {load.bot_errors[:3]}")
    if load.rejected:
        notes.append(f"{load.rejected} job submissions were not accepted (see POST /jobs status counts)")
    if stats.get("receipts") is not None and stats["receipts"] < by.get("completed", 0):
        notes.append(f"receipts ({stats['receipts']}) < completed jobs ({by.get('completed', 0)})")
    uncovered = uncovered_routes(info["routes"], run["swept"], endpoints)
    dash_run = run.get("dashboard") or {}
    if dash_run.get("bad"):
        notes.append(f"dashboard 5xx/failed: {dash_run['bad']}")
    for problem in dash_run.get("worker_problems") or []:
        notes.append(f"dashboard worker view: {problem}")
    if (dash_run.get("viewers") or {}).get("error_count"):
        notes.append(f"{dash_run['viewers']['error_count']} dashboard websocket viewers failed: {dash_run['viewers']['errors']}")
    if uncovered:
        notes.append(f"routes nothing called: {uncovered}")
    return {
        "config": {k: v for k, v in vars(args).items() if k not in ("serve", "ready_file", "workdir", "compare", "login_email")},
        "env": {"cpus": os.cpu_count(), "python": sys.version.split()[0], "platform": sys.platform},
        "throughput": {"wall_s": wall, "jobs_submitted": load.submitted_n, "jobs_accepted": accepted, "jobs_rejected": load.rejected,
                       "accept_per_s_mean": accepted / max(1e-9, submit_end), "accept_per_s_peak": peak_acc,
                       "complete_per_s_mean": done_total / active, "complete_per_s_peak": peak_done, "complete_per_s_during_submit": sustained,
                       "drain_s_after_last_submit": max(0.0, wall - submit_end), "job_status": by, "max_jobs_in_memory": args.max_jobs_in_memory},
        "job_latency": {"queue_wait": dist_summary(stats["queue_wait_s"]), "execution": dist_summary(stats["exec_s"]),
                        "end_to_end": dist_summary(stats["e2e_s"])},
        "generator": {"send_lag": lag, "submit_bots": args.submit_bots, "reader_bots": args.reader_bots, "cpu_mean_pct": client_cpu},
        "endpoints": endpoints,
        "nodes": {"count": len(nodes), "jobs_per_node": {"min": min(jobs_per, default=0), "max": max(jobs_per, default=0), "mean": mean, "stdev": var},
                  "utilisation_pct": {"mean": (sum(util) / len(util) if util else 0), "min": min(util, default=0), "max": max(util, default=0)}},
        "server": srv,
        "locks": stats["locks"], "methods": stats["methods"], "locks_instrumented": info["locks_instrumented"],
        "integrity": {"stuck_jobs": stuck, "receipts": stats.get("receipts"), "completed": by.get("completed", 0)},
        "coverage": {"routes": len(info["routes"]), "uncovered": uncovered, "smoke": run["swept"],
                     "dashboard_routes_swept": len((info.get("dashboard") or {}).get("routes", [])),
                     "dashboard_not_swept": (info.get("dashboard") or {}).get("not_swept", [])},
        "dashboard": {k: v for k, v in dash_run.items() if k != "swept"},
        "series": [(round(t, 2), a, d, r) for t, a, d, r in series],
        "notes": notes,
    }


def spark(values, width=60):
    if not values:
        return ""
    step = max(1, len(values) // width)
    v = [sum(values[i:i + step]) / len(values[i:i + step]) for i in range(0, len(values), step)]
    hi = max(v) or 1
    bars = " .:-=+*#%@"
    return "".join(bars[min(len(bars) - 1, int(x / hi * (len(bars) - 1)))] for x in v)


def print_report(rep):
    c, t = rep["config"], rep["throughput"]
    print("\n" + "=" * 100)
    print(f"GCON LOAD BENCHMARK  {c['nodes']} nodes | {c['jobs']} jobs | rate {'max' if not c['rate'] else str(c['rate']) + '/s'} | "
          f"job {c['job_ms']} ms | {c['tenants']} tenants | plan {c['plan']} | sync {c['sync']} | api threads {c['api_threads']}")
    print("=" * 100)
    print(f"\nTHROUGHPUT   wall {t['wall_s']:.1f}s | accepted {t['jobs_accepted']}/{t['jobs_submitted']} | status {t['job_status']}")
    print(f"  accepted/s  mean {t['accept_per_s_mean']:.1f}   peak {t['accept_per_s_peak']:.1f}")
    print(f"  finished/s  mean {t['complete_per_s_mean']:.1f}   peak {t['complete_per_s_peak']:.1f}   while submitting {t['complete_per_s_during_submit']:.1f}   "
          f"drain after last submit {t['drain_s_after_last_submit']:.1f}s   (finished = a node ran it to the end)")
    done = [d for _, _, d, _ in rep["series"]]
    acc = [a for _, a, _, _ in rep["series"]]
    print(f"  accepted  {spark(acc)}")
    print(f"  finished  {spark(done)}")

    jl = rep["job_latency"]
    print("\nJOB LATENCY (ms)   n      mean    p50     p95     p99     max")
    for k, label in (("queue_wait", "queue wait (submit->start)"), ("execution", "execution"), ("end_to_end", "end-to-end (submit->completed)")):
        d = jl[k]
        print(f"  {label:32s} {d['n']:5d} {ms(d['mean']):>7} {ms(d['p50']):>7} {ms(d['p95']):>7} {ms(d['p99']):>7} {ms(d['max']):>7}")

    print("\nAPI LATENCY (ms) per endpoint, as a client sees it (includes queueing for a server thread)")
    rows = []
    for label, e in sorted(rep["endpoints"].items(), key=lambda kv: -kv[1]["n"]):
        rows.append([label, e["n"], f"{e['rps']:.1f}", ms(e["mean"]), ms(e["p50"]), ms(e["p95"]), ms(e["p99"]), ms(e["max"]),
                     f"{e['err5xx_pct']:.1f}%", " ".join(f"{k}:{v}" for k, v in e["status"].items())])
    print(table(["endpoint", "n", "rps", "mean", "p50", "p95", "p99", "max", "5xx", "status codes"], rows))

    n, s = rep["nodes"], rep["server"]
    print(f"\nNODES   {n['count']} nodes | jobs/node min {n['jobs_per_node']['min']} max {n['jobs_per_node']['max']} "
          f"mean {n['jobs_per_node']['mean']:.1f} stdev {n['jobs_per_node']['stdev']:.1f} | utilisation mean {n['utilisation_pct']['mean']:.0f}% "
          f"(min {n['utilisation_pct']['min']:.0f}% max {n['utilisation_pct']['max']:.0f}%) | peak busy {s['busy_nodes_peak']}")
    if s["cpu_mean_pct"] is not None:
        print(f"SERVER  cpu mean {s['cpu_mean_pct']:.0f}% peak {s['cpu_peak_pct']:.0f}% (100% = one core) | rss peak {s['rss_peak_mb']:.0f} MB | threads peak {s['threads_peak']}")

    print("\nLOCK CONTENTION  (wait = time a thread blocked to get the lock; hold = time the lock was held)")
    rows = []
    for name, l in sorted(rep["locks"].items(), key=lambda kv: -kv[1]["wait_total_s"]):
        rows.append([name, l["acquisitions"], f"{l['contended_pct']:.1f}%", f"{l['wait_total_s']:.2f}", f"{l['wait_mean_ms']:.2f}",
                     f"{l['wait_p99_ms']:.1f}", f"{l['wait_max_ms']:.1f}", f"{l['hold_total_s']:.2f}", f"{l['hold_mean_ms']:.3f}", f"{l['hold_max_ms']:.1f}"])
    print(table(["lock", "acquires", "contended", "wait tot s", "wait mean ms", "wait p99 ms", "wait max ms", "hold tot s", "hold mean ms", "hold max ms"], rows))
    print("  (wait tot s summed over all threads: it can exceed wall time. contended = share of acquisitions that had to block)")

    print("\nHOT PATHS (server-side, ms)      n       mean    p50     p95     p99     max   total s")
    for label, m in sorted(rep["methods"].items(), key=lambda kv: -kv[1]["total"]):
        print(f"  {label:30s} {m['n']:7d} {ms(m['mean']):>7} {ms(m['p50']):>7} {ms(m['p95']):>7} {ms(m['p99']):>7} {ms(m['max']):>7} {m['total']:>8.2f}")

    cv = rep["coverage"]
    print(f"\nCOVERAGE  {cv['routes']} routes on /api/v1; not exercised: {cv['uncovered'] or 'none'}")
    d = rep.get("dashboard") or {}
    if d or cv.get("dashboard_routes_swept"):
        v = d.get("viewers") or {}
        print(f"DASHBOARD {cv['dashboard_routes_swept']} read-only routes swept as the owner, 5xx/failed: {d.get('bad') or 'none'}; "
              f"{len(cv['dashboard_not_swept'])} that change something or need an id are not exercised")
        if v:
            iv = v["update_interval_s"]
            print(f"          live: {v['viewers']} viewers, {v['updates']} updates, every {ms(iv['p50'])} median / {ms(iv['p95'])} p95 ms "
                  f"(the server pushes every 2000), {v['payload_kb_mean'] or 0:.0f} KB each, failures {v['error_count']}")
        wp = d.get("worker_problems")
        wo = d.get("worker_overview") or {}
        if wp is not None:
            print("WORKERS   " + ("the worker view adds up to what was registered: "
                                  f"{wo.get('total')} workers, {wo.get('states')}" if not wp else "DOES NOT ADD UP: " + "; ".join(wp)))
    ig = rep["integrity"]
    print(f"INTEGRITY stuck jobs {ig['stuck_jobs']} | completed {ig['completed']} | receipts {ig['receipts']}")
    for note in rep["notes"]:
        print("  !! " + note)
    print()


def compare(a_path, b_path):
    a, b = json.load(open(a_path)), json.load(open(b_path))

    def row(name, x, y, higher_is_better, fmt="{:.2f}"):
        if x is None or y is None:
            return [name, "-", "-", "-"]
        d = (y - x) / x * 100 if x else 0.0
        good = (d > 0) == higher_is_better
        flag = "" if abs(d) < 3 else (" better" if good else " WORSE")
        return [name, fmt.format(x), fmt.format(y), f"{d:+.1f}%{flag}"]
    rows = [
        row("accepted/s mean", a["throughput"]["accept_per_s_mean"], b["throughput"]["accept_per_s_mean"], True),
        row("completed/s mean", a["throughput"]["complete_per_s_mean"], b["throughput"]["complete_per_s_mean"], True),
        row("completed/s peak", a["throughput"]["complete_per_s_peak"], b["throughput"]["complete_per_s_peak"], True),
        row("queue wait p95 ms", 1000 * a["job_latency"]["queue_wait"]["p95"], 1000 * b["job_latency"]["queue_wait"]["p95"], False),
        row("end-to-end p95 ms", 1000 * a["job_latency"]["end_to_end"]["p95"], 1000 * b["job_latency"]["end_to_end"]["p95"], False),
        row("end-to-end p99 ms", 1000 * a["job_latency"]["end_to_end"]["p99"], 1000 * b["job_latency"]["end_to_end"]["p99"], False),
    ]
    for ep in ("POST /jobs", "GET /jobs", "GET /jobs/{id}", "GET /cluster"):
        if ep in a["endpoints"] and ep in b["endpoints"]:
            rows.append(row(f"{ep} p95 ms", 1000 * a["endpoints"][ep]["p95"], 1000 * b["endpoints"][ep]["p95"], False))
    for name in sorted(set(a["locks"]) | set(b["locks"]), key=lambda n: -(b["locks"].get(n, {}).get("wait_total_s", 0))):
        la, lb = a["locks"].get(name), b["locks"].get(name)
        if la and lb and max(la["wait_total_s"], lb["wait_total_s"]) > 0.05:
            rows.append(row(f"lock wait total s: {name}", la["wait_total_s"], lb["wait_total_s"], False))
    print(table(["metric", a_path, b_path, "change"], rows))


# =============================================================================
# orchestration
# =============================================================================

def free_port():
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def parser():
    p = argparse.ArgumentParser(description="GCON load benchmark (real server + simulated nodes + traffic bots over HTTP)")
    g = p.add_argument_group("scale")
    g.add_argument("--nodes", type=int, default=200, help="simulated worker nodes (default 200)")
    g.add_argument("--jobs", type=int, default=5000, help="jobs the submitter bots send (default 5000)")
    g.add_argument("--rate", type=float, default=250.0, help="target job submissions per second, open loop; 0 = as fast as the bots can (default 250)")
    g.add_argument("--job-ms", type=float, default=100.0, help="simulated execution time per job (default 100)")
    g.add_argument("--job-jitter", type=float, default=0.3, help="execution time varies by +/- this fraction (default 0.3)")
    g.add_argument("--fail-pct", type=float, default=2.0, help="percent of jobs a node reports as failed (default 2)")
    g.add_argument("--fleet-nodes", type=int, default=4, help="GCON-hosted fleet workers (take no customer jobs; there so the dashboard's worker view counts every kind) (default 4)")
    g.add_argument("--quarantined", type=int, default=1, help="quarantined workers (counted by the dashboard as possibly compromised) (default 1)")
    g.add_argument("--tenants", type=int, default=4, help="customer organizations; nodes and traffic are spread across them (default 4)")
    g.add_argument("--plan", default="Enterprise", choices=["Standard", "Pro", "Enterprise"], help="plan of the tenants; Enterprise keeps plan limits out of the way (default)")
    b = p.add_argument_group("bots")
    b.add_argument("--submit-bots", type=int, default=16, help="concurrent submitter threads (default 16)")
    b.add_argument("--pollers", type=int, default=4, help="threads polling their own jobs until done (default 4)")
    b.add_argument("--poll-pct", type=float, default=10.0, help="rough share of jobs customers poll (default 10)")
    b.add_argument("--reader-bots", type=int, default=8, help="threads sending the mixed read/write API traffic (default 8)")
    b.add_argument("--read-rps", type=float, default=150.0, help="total mixed API requests per second (default 150)")
    b.add_argument("--cancel-pct", type=float, default=2.0, help="percent of jobs cancelled shortly after submit (default 2)")
    b.add_argument("--dashboard-viewers", type=int, default=3, help="staff browsers holding the live dashboard websocket open for the whole run (each gets a full update every 2s) (default 3)")
    b.add_argument("--login-rps", type=float, default=2.0, help="logins per second (slow password hashing: CPU load) (default 2)")
    s = p.add_argument_group("server")
    s.add_argument("--api-threads", type=int, default=40, help="threads the API may use for requests (the framework default is 40)")
    s.add_argument("--sync", default="full", choices=["full", "normal"], help="SQLite synchronous mode for BOTH databases (control plane and management); 'full' is what ships (default). "
                                                                   "'normal' skips most fsyncs: use it to see how much of the time is disk syncs")
    s.add_argument("--hb-interval", type=float, default=2.0, help="seconds between each node's heartbeat (default 2)")
    r = p.add_argument_group("run control")
    r.add_argument("--drain-timeout", type=float, default=180.0, help="seconds to wait for the queue to drain after the last submit")
    r.add_argument("--max-seconds", type=float, default=1800.0, help="hard cap on the whole run")
    r.add_argument("--max-jobs-in-memory", type=int, default=1_000_000,
                   help="GCON_MAX_JOBS_IN_MEMORY for the server (production default 5000 evicts finished jobs, which loses measurements)")
    r.add_argument("--seed", type=int, default=1)
    r.add_argument("--out", default="benchmark_report.json")
    r.add_argument("--smoke", action="store_true", help="only call every route once, then exit")
    r.add_argument("--compare", nargs=2, metavar=("BEFORE", "AFTER"), help="compare two JSON reports and exit")
    r.add_argument("--keep", action="store_true", help="keep the temporary database directory")
    r.add_argument("--no-instrument", action="store_true", help="do not wrap locks/methods (lock and hot-path tables will be empty); use it to see the cost of measuring")
    h = p.add_argument_group("internal")
    h.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    h.add_argument("--port", type=int, default=0, help=argparse.SUPPRESS)
    h.add_argument("--workdir", default="", help=argparse.SUPPRESS)
    h.add_argument("--ready-file", default="", help=argparse.SUPPRESS)
    return p


def main():
    args = parser().parse_args()
    if args.compare:
        compare(*args.compare)
        return 0
    if args.serve:
        serve(args)
        return 0

    workdir = tempfile.mkdtemp(prefix="gcon-bench-")
    port = free_port()
    ready = os.path.join(workdir, "ready")
    cmd = [sys.executable, os.path.abspath(__file__), "--serve", "--port", str(port), "--workdir", workdir, "--ready-file", ready,
           "--nodes", str(args.nodes), "--tenants", str(args.tenants), "--plan", args.plan, "--job-ms", str(args.job_ms),
           "--job-jitter", str(args.job_jitter), "--fail-pct", str(args.fail_pct), "--hb-interval", str(args.hb_interval),
           "--api-threads", str(args.api_threads), "--sync", args.sync, "--seed", str(args.seed),
           "--fleet-nodes", str(args.fleet_nodes), "--quarantined", str(args.quarantined),
           "--max-jobs-in-memory", str(args.max_jobs_in_memory)]
    if args.no_instrument:
        cmd.append("--no-instrument")
    log = open(os.path.join(workdir, "server.log"), "w")
    print(f"[bench] starting server with {args.nodes} nodes ... (workdir {workdir})", flush=True)
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=REPO_ROOT)
    try:
        t0 = time.time()
        while not os.path.exists(ready):
            if proc.poll() is not None:
                print(open(os.path.join(workdir, "server.log")).read()[-3000:])
                print("[bench] server exited during startup", file=sys.stderr)
                return 2
            if time.time() - t0 > 180:
                print("[bench] server did not become ready in 180s", file=sys.stderr)
                return 2
            time.sleep(0.2)
        probe = Api(port)
        for _ in range(100):
            code, info = probe.json("GET", "/__bench/info", label="(bench) info")
            if code == 200:
                break
            time.sleep(0.1)
        print(f"[bench] server ready in {time.time() - t0:.1f}s on port {port}; locks instrumented: {len(info['locks_instrumented'])}", flush=True)

        run, load, api = run_client(args, port, info)
        if args.smoke:
            rows = [[r, run["smoke"].get(r, "-")] for r in sorted(run["smoke"])]
            print(table(["route called", "status"], rows))
            print(f"\nroutes on /api/v1: {len(run['routes'])}; 5xx/failed: {run['bad'] or 'none'}; nothing called: {run['uncovered'] or 'none'}")
            d = run["dashboard"]
            if d:
                print(f"dashboard: {len(d['swept'])} read-only routes swept; 5xx/failed: {d['bad'] or 'none'}; "
                      f"not exercised (change something or need an id): {len(d['not_swept'])}")
                print("dashboard worker view: " + ("adds up to what was registered" if not d["worker_problems"]
                                                    else "DOES NOT ADD UP: " + "; ".join(d["worker_problems"])))
            return 1 if (run["bad"] or run["uncovered"] or (d and (d["bad"] or d["worker_problems"]))) else 0
        code, stats = api.json("GET", "/__bench/stats", label="(bench) stats")
        if code != 200 or not stats:
            print("[bench] could not fetch server stats", file=sys.stderr)
            return 2
        report = build_report(args, run, load, api, stats, info)
        print_report(report)
        with open(args.out, "w") as f:
            json.dump(report, f, indent=1)
        print(f"[bench] full report written to {args.out}")
        d = report.get("dashboard") or {}
        return 1 if (report["integrity"]["stuck_jobs"] or report["coverage"]["uncovered"] or d.get("bad")
                     or d.get("worker_problems") or run["bad_smoke"]) else 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except Exception:
            proc.kill()
        log.close()
        if not args.keep:
            import shutil
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
