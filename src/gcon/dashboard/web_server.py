import json
import logging
import os
import asyncio
import threading
from urllib.parse import urlsplit

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, Response, RedirectResponse, JSONResponse
from fastapi.encoders import jsonable_encoder
from fastapi.templating import Jinja2Templates
from fastapi import Request, Cookie, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import uvicorn

from gcon.management.management_layer import ManagementLayer
from gcon.management.auth import SESSION_COOKIE_NAME
from gcon.management import rbac
from gcon.management.rate_limit import LoginRateLimiter
from gcon.api.api_v1 import create_api_v1_app
from gcon.config import describe_persistence, resolve_tls_cert_dir
from gcon.dashboard.security_headers import SecurityHeadersMiddleware, env_flag

logger = logging.getLogger(__name__)


# Opt-in only: `request.client.host` is the actual TCP peer, which is
# correct and unspoofable when GCON is reached directly, but is
# useless (always the load balancer/proxy's own IP) behind a reverse
# proxy -- every real client would then share one rate-limit bucket.
# Set this to the header your proxy is *configured* to set (and that
# nothing else can reach the app to set), e.g. "X-Forwarded-For" or
# "X-Real-IP". Left unset (the default), header spoofing is not
# possible -- request.client.host is always used instead.
TRUSTED_PROXY_IP_HEADER = os.environ.get("GCON_TRUSTED_PROXY_IP_HEADER")




"""
GCON Web Server

Hosts the GCON Web Dashboard and exposes the Presentation Layer
to external clients.
"""


class StaffLoginIn(BaseModel):
    """What the staff login accepts. Declaring it (instead of reading a raw dict) makes a missing or non-text field a 422"""
    email: str
    password: str


class WebServer:
    """
    Web server for the GCON dashboard.
    """

    def __init__(self, presentation):
        """
        Initialize the web server.

        Args:
        presentation: Active PresentationLayer instance.
        """
        self.presentation = presentation
        self.management = ManagementLayer(coordinator=presentation.coordinator)
        self.login_rate_limiter = LoginRateLimiter(db=self.management.db)
        self._ws_open = {}                       # user_id -> sockets open now, see _ws_acquire
        self._ws_lock = threading.Lock()
        self.app = FastAPI(title="GCON Dashboard")
        self.app.add_middleware(SecurityHeadersMiddleware)

        self.templates = Jinja2Templates(directory="templates")
        # Pages reference /static/... with ?v=<this>. It changes whenever a static file does, so after a deploy a
        # browser (or an edge cache) can't keep running an old dashboard.js against the new page markup.
        self.templates.env.globals["asset_version"] = self._asset_version("static")
        self.app.mount(
            "/static",
            StaticFiles(directory="static"),
            name="static"
        )
        self._register_routes()

        # Versioned, API-key-authenticated public API — independent of
        # the dashboard's cookie-session auth used everywhere else.
        self.api_v1_app = create_api_v1_app(
            self.management, self.presentation,
            rate_limiter=self.login_rate_limiter, client_ip=self._client_ip,
        )
        self.api_v1_app.add_middleware(SecurityHeadersMiddleware)
        cors_origins = [
            o.strip() for o in os.environ.get("GCON_API_CORS_ORIGINS", "").split(",") if o.strip()
        ]
        if cors_origins:
            self.api_v1_app.add_middleware(
                CORSMiddleware,
                allow_origins=cors_origins,
                allow_credentials=False,
                allow_methods=["*"],
                allow_headers=["*"],
                # Without this a browser hides Retry-After from the page's
                # JavaScript on a cross-origin 429 (the status is still visible).
                expose_headers=["Retry-After"],
            )
        self.app.mount("/api/v1", self.api_v1_app)
        self._mount_agent_access()

    def _mount_agent_access(self):
        """The hosted MCP server and its OAuth endpoints (gcon.agent_access). Off unless GCON_PUBLIC_URL and
        GCON_AGENT_CONSENT_URL are set. Only the MCP server's own paths are forwarded to it, so every other path
        (including the 404 for an unknown one) is answered exactly as before."""
        from contextlib import asynccontextmanager
        from starlette.routing import Route
        from gcon.agent_access import server as agent_server

        agent_access = getattr(self.api_v1_app.state, "agent_access", None)
        built = agent_server.build(agent_access, self.api_v1_app) if agent_access is not None else None
        if built is None:
            return
        mcp_app, mcp_server = built

        class _Forward:
            async def __call__(self, scope, receive, send):
                await mcp_app(scope, receive, send)

        for route in mcp_app.routes:
            self.app.router.routes.append(Route(route.path, endpoint=_Forward()))
        original = self.app.router.lifespan_context

        @asynccontextmanager
        async def lifespan(app):
            async with original(app):
                async with mcp_server.session_manager.run():
                    yield

        self.app.router.lifespan_context = lifespan

    @staticmethod
    def _session_cookie_is_secure(request: Request):
        """Mark the session cookie Secure when the browser reached us over HTTPS: either this server is told to serve
        HTTPS itself (GCON_FORCE_HTTPS) or a proxy that ends TLS says so (Railway sends X-Forwarded-Proto: https). Behind
        such a proxy this server sees plain HTTP, so the request's own scheme cannot be used."""
        forwarded = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
        return env_flag("GCON_FORCE_HTTPS") or forwarded == "https"

    # ---- live socket (/ws) helpers ----

    @staticmethod
    def _ws_origin_allowed(origin, host):
        """A socket opened by a browser page carries that page's Origin. Accept the dashboard's own origin
        (same host as the request) and any origin listed in GCON_API_CORS_ORIGINS. No Origin header at
        all means the client is not a browser page, which is accepted (it still needs the login cookie)."""
        if not origin:
            return True
        listed = [o.strip().rstrip("/") for o in os.environ.get("GCON_API_CORS_ORIGINS", "").split(",") if o.strip()]
        if origin.rstrip("/") in listed:
            return True
        return bool(host) and urlsplit(origin).netloc.lower() == host.lower()

    def _ws_acquire(self, user_id):
        """Take one of the user's live-socket slots (GCON_WS_MAX_PER_USER, default 5). False when none is left."""
        try:
            limit = max(1, int(os.environ.get("GCON_WS_MAX_PER_USER", 5)))
        except ValueError:
            limit = 5
        with self._ws_lock:
            if self._ws_open.get(user_id, 0) >= limit:
                return False
            self._ws_open[user_id] = self._ws_open.get(user_id, 0) + 1
            return True

    def _ws_release(self, user_id):
        with self._ws_lock:
            left = self._ws_open.get(user_id, 0) - 1
            if left > 0:
                self._ws_open[user_id] = left
            else:
                self._ws_open.pop(user_id, None)

    def _build_live_payload(self):
        """Everything one live update carries. Synchronous and heavy, so it is run in a worker thread."""
        health = self.presentation.get_cluster_health()
        trust = self.presentation.get_trust_score()
        return {
            "cluster": self.presentation.get_cluster_state(),
            "nodes": self.presentation.get_nodes(),
            "jobs": self.presentation.get_jobs(),
            "events": self.presentation.get_events(),
            "health": health,
            "trust": trust,
            "metrics": self.presentation.get_dashboard_metrics(),
            "hero": self.presentation.get_hero_status(health, trust),
            "system_metrics": self.presentation.get_system_metrics(),
            "global_status": self.presentation.get_global_status(health),
            "node_summary": self.presentation.get_node_summary(),
            "receipts_summary": self.presentation.get_receipts_summary(),
            "storage_summary": self.presentation.get_storage_summary(health),
            "critical_alerts": self.presentation.get_critical_alerts(health),
            "execution_timeline": self.presentation.get_execution_timeline(),
            "companies": self.management.get_org_usage_summary(),
            "worker_overview": self.management.get_worker_overview(),
            "notif_unread_by_severity": self.management.get_unread_notification_count_by_severity(),
        }

    def _client_ip(self, request: Request):
        """
        Resolve the client IP for rate-limiting, honoring
        TRUSTED_PROXY_IP_HEADER only if it was explicitly configured
        (see module docstring above) -- otherwise always
        `request.client.host`, which a client cannot spoof by sending
        a header.
        """
        if TRUSTED_PROXY_IP_HEADER:
            value = request.headers.get(TRUSTED_PROXY_IP_HEADER)
            if value:
                # X-Forwarded-For style headers are a comma-separated
                # chain; the first entry is the original client as
                # seen by the nearest trusted hop.
                return value.split(",")[0].strip()
        return request.client.host if request.client else None

    @staticmethod
    def _asset_version(directory):
        import hashlib
        if not os.path.isdir(directory):
            return "0"
        digest = hashlib.sha1()
        try:
            for root, _dirs, files in sorted(os.walk(directory)):
                for name in sorted(files):
                    path = os.path.join(root, name)
                    digest.update(os.path.relpath(path, directory).encode("utf-8"))
                    with open(path, "rb") as fh:
                        digest.update(fh.read())
        except OSError:
            return "0"
        return digest.hexdigest()[:10]

    def _register_routes(self):
        """
        Register all HTTP routes.
        """

        @self.app.get("/", response_class=HTMLResponse)
        def home(
            request: Request,
            gcon_session: str = Cookie(default=None),
):
            user = self.management.get_current_user(gcon_session)

            if not user:
                return RedirectResponse(url="/login")

            dashboard_data = self.presentation.get_dashboard()
            # Per-client node/job/usage rollup for the Clients panel
            # -- lives in ManagementLayer (not PresentationLayer) since
            # it needs both the coordinator's live node/job state AND
            # the organization registry, and joining those two is
            # exactly ManagementLayer's job elsewhere (see
            # get_user_stats). Merged into the same `dashboard` context
            # dict every other panel already reads from, so
            # companies.html can use `dashboard.companies` like every
            # other panel uses `dashboard.node_summary` etc. (template
            # file/variable names kept as `companies` -- only the
            # user-facing "Client" label changed, not the internal
            # data shape/naming, to keep this change contained.)
            dashboard_data["companies"] = self.management.get_org_usage_summary()
            dashboard_data["worker_overview"] = self.management.get_worker_overview()

            return self.templates.TemplateResponse(
                request=request,
                name="dashboard.html",
                context={
                    "dashboard": dashboard_data,
                     "current_user": user.to_dict(),
        },
    )
       
       
        @self.app.get("/cluster")
        def cluster(user=Depends(self.current_user)):
            return self.presentation.get_cluster_state()    
            
        @self.app.get("/nodes")
        def nodes(user=Depends(self.current_user)):
            return self.presentation.get_nodes()

        @self.app.get("/nodes/{node_id}/enrollment-history")
        def node_enrollment_history(node_id: str, user=Depends(self.current_user)):
            # Internal staff console's own session-authed route for
            # the durable "who/where enrolled this worker" audit
            # trail (see migrations/registry.py version 7 and
            # persistence/repositories/node_enrollment_audit.py).
            # api_v1.py has the equivalent org-scoped customer-facing
            # route; this one has no org filter since staff can see
            # any node, same as this file's own /nodes above.
            return self.presentation.get_node_enrollment_history(node_id)
        
        @self.app.get("/jobs")
        def jobs(
            status: str | None = None,
            limit: int | None = None,
            offset: int = 0,
            search: str | None = None,
            org_id: str | None = None,
            paginate: bool = False,
            user=Depends(self.current_user),
        ):
            # `paginate=true` switches this into real server-side
            # pagination against full history (see PresentationLayer
            # .get_jobs_page) instead of the older get_jobs()'s single
            # bounded-limit shape -- an explicit flag rather than
            # inferring it from which optional params are set, so
            # "org_id filter, no search, page 1" can't accidentally
            # fall through to the old unpaginated path. Default stays
            # off so existing callers that just want "the most recent
            # N jobs" (e.g. the Control Center's own loadJobs()) are
            # completely unaffected: same request, same bare-array
            # response, same behavior.
            if paginate:
                page_limit = limit or 50
                items, total = self.presentation.get_jobs_page(
                    status=status, search=search, org_id=org_id,
                    limit=page_limit, offset=offset,
                )
                return JSONResponse(
                    content=jsonable_encoder(items),
                    headers={"X-Total-Count": str(total)},
                )
            return self.presentation.get_jobs(status=status, limit=limit, org_id=org_id)

        @self.app.get("/jobs/status-counts")
        def jobs_status_counts(user=Depends(self.current_user)):
            return self.presentation.get_job_status_counts()

        @self.app.get("/jobs/{job_id}")
        def job_detail(job_id: str, user=Depends(self.current_user)):
            detail = self.presentation.get_execution_detail(job_id)
            if detail is None:
                raise HTTPException(status_code=404, detail="Execution not found")
            return detail

        @self.app.get("/events")
        def events(user=Depends(self.current_user)):
            return self.presentation.get_events()

        # ---- Workflows ----

        @self.app.get("/workflows")
        def workflows(user=Depends(self.current_user)):
            return self.presentation.get_workflows()

        # ---- Cluster Visualization ----

        @self.app.get("/topology")
        def topology(user=Depends(self.current_user)):
            return self.presentation.get_topology()

        # ---- Explorer views ----

        @self.app.get("/receipts-summary")
        def receipts_summary(user=Depends(self.current_user)):
            return self.presentation.get_receipts_summary()

        @self.app.get("/receipts")
        def receipts(
            verified: str | None = None,
            search: str | None = None,
            limit: int = 50,
            offset: int = 0,
            user=Depends(self.current_user),
        ):
            # `verified` accepts "true"/"false" as query-string text
            # (there's no bool query-param coercion without an
            # explicit Query(...) annotation, and this stays simple
            # rather than pulling that in for one param); anything
            # else (unset, or literally "all") means no filter.
            verified_filter = None
            if verified == "true":
                verified_filter = True
            elif verified == "false":
                verified_filter = False
            items, total = self.presentation.get_receipts_page(
                verified=verified_filter, search=search, limit=limit, offset=offset,
            )
            return JSONResponse(
                content=jsonable_encoder(items),
                headers={"X-Total-Count": str(total)},
            )

        @self.app.get("/receipts/{receipt_id}")
        def receipt_detail(receipt_id: str, user=Depends(self.current_user)):
            detail = self.presentation.get_receipt_detail(receipt_id)
            if detail is None:
                raise HTTPException(status_code=404, detail="Receipt not found")
            return detail

        @self.app.get("/artifacts")
        def artifacts(user=Depends(self.current_user)):
            return self.presentation.get_artifacts()

        # ---- Real-Time Monitoring ----

        @self.app.get("/system-metrics")
        def system_metrics(user=Depends(self.current_user)):
            return self.presentation.get_system_metrics()

        @self.app.get("/health")
        def cluster_health(user=Depends(self.current_user)):
            return self.presentation.get_cluster_health()

        # ---- Trust Center ----

        @self.app.get("/trust-center")
        def trust_center(user=Depends(self.current_user)):
            return self.presentation.get_trust_center()

        @self.app.get("/trust-score")
        def trust_score(user=Depends(self.current_user)):
            return self.presentation.get_trust_score()

        @self.app.get("/trust-history")
        def trust_history(user=Depends(self.current_user)):
            return self.presentation.get_trust_history()

        @self.app.get("/hero-status")
        def hero_status(user=Depends(self.current_user)):
            return self.presentation.get_hero_status()

        # ---- Operations Panel: scheduler control ----

        @self.app.post("/cluster/scheduler/pause")
        def cluster_pause_scheduler(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.pause_scheduler()

        @self.app.post("/cluster/scheduler/resume")
        def cluster_resume_scheduler(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.resume_scheduler()

        # ---- Operations Panel: node lifecycle control ----

        @self.app.post("/cluster/nodes/{node_id}/drain")
        def cluster_drain_node(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.drain_node(node_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/cluster/nodes/{node_id}/clear-quarantine")
        def cluster_clear_quarantine(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.clear_quarantine(node_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/cluster/nodes/{node_id}/restart")
        def cluster_restart_node(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.restart_worker(node_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/cluster/nodes/{node_id}/stop")
        def cluster_stop_node(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.stop_worker(node_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        # ---- Operations Panel: job control ----

        @self.app.post("/jobs/{job_id}/cancel")
        def job_cancel(job_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.cancel_job(job_id)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/cluster/queue/clear")
        def cluster_clear_queue(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.clear_queue()

        @self.app.post("/jobs/retry-failed")
        def jobs_retry_failed(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.retry_failed_jobs()

        @self.app.post("/jobs/{job_id}/retry")
        def job_retry(job_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.retry_job(job_id)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/jobs/clear-failed")
        def jobs_clear_failed(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.clear_failed_jobs()

        # ---- Operations Panel: receipts, snapshots, export, emergency ----

        @self.app.post("/receipts/verify-all")
        def receipts_verify_all(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.verify_all_receipts()

        @self.app.get("/cluster/snapshot")
        def cluster_snapshot(user=Depends(self.require_permission("Manage cluster"))):
            snapshot = self.presentation.get_cluster_snapshot()
            return Response(
                content=json.dumps(jsonable_encoder(snapshot), indent=2),
                media_type="application/json",
                headers={"Content-Disposition": "attachment; filename=cluster-snapshot.json"},
            )

        @self.app.get("/logs/export")
        def logs_export(user=Depends(self.require_permission("Manage cluster"))):
            return Response(
                content=self.presentation.export_logs(),
                media_type="text/plain",
                headers={"Content-Disposition": "attachment; filename=gcon-logs.txt"},
            )

        @self.app.get("/metrics/export")
        def metrics_export(user=Depends(self.require_permission("Manage cluster"))):
            metrics = self.presentation.get_metrics()
            return Response(
                content=json.dumps(jsonable_encoder(metrics), indent=2),
                media_type="application/json",
                headers={"Content-Disposition": "attachment; filename=gcon-metrics.json"},
            )

        @self.app.post("/cluster/emergency-stop")
        def cluster_emergency_stop(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.emergency_stop()

        # ---- Analytics & History ----

        @self.app.get("/analytics")
        def analytics(user=Depends(self.require_permission("Access analytics"))):
            data = self.presentation.get_analytics()
            data["companies"] = self.management.get_org_usage_summary()
            return data

        # ---- Administration ----

        @self.app.get("/admin/config")
        def admin_config(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.get_admin_config()

        @self.app.post("/admin/scale-up")
        def admin_scale_up(
            user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.presentation.scale_up()
            except RuntimeError as e:
                # Real, actionable failure (e.g. no provisioner wired up
                # for the active transport) -- not a bug to swallow, and
                # not something the caller should see as a generic 500.
                raise HTTPException(status_code=501, detail=str(e))

        @self.app.post("/admin/scale-down")
        def admin_scale_down( 
            user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.scale_down()

        @self.app.post("/admin/rediscover-nodes")
        def admin_rediscover_nodes(user=Depends(self.require_permission("Manage cluster"))):
            return self.presentation.rediscover_nodes()

        @self.app.post("/admin/nodes/{node_id}/deregister")
        def admin_deregister_node(
            node_id: str,  user=Depends (self.require_permission("Manage cluster"))):
            self.presentation.deregister_node(node_id)
            return {"success": True,
                "node_id": node_id,
}
            

   
        # ---- Live push (WebSocket) ----
  
        @self.app.websocket("/ws")
        async def ws_live(websocket: WebSocket):
            # A browser sends the visitor's login cookie on a socket opened by ANY page that can reach
            # this host, so the page's origin is checked too. Clients that are not browsers send no
            # Origin; they still need the login cookie.
            if not self._ws_origin_allowed(websocket.headers.get("origin"), websocket.headers.get("host")):
                await websocket.close(code=4403)
                return
            session_token = websocket.cookies.get(
            SESSION_COOKIE_NAME
)
            user = self.management.get_current_user(session_token)
            if not user:
                await websocket.close(code=4401)
                return 
            if not self.management.user_has_permission(user, "View monitoring"):
                await websocket.close(code=4403)
                return
            # Each open socket recomputes and pushes the whole dashboard every 2 seconds, so one login
            # may only hold a few open at once (several tabs are fine).
            slot_user_id = user.user_id
            if not self._ws_acquire(slot_user_id):
                await websocket.close(code=4429)
                return

            try:
                await websocket.accept()
                while True:
                    # The login is re-checked every cycle, not just at connect:
                    # logging out, a force-logout, an expired session, a
                    # suspension or losing "View monitoring" ends the stream.
                    user = self.management.get_current_user(session_token)
                    if not user:
                        await websocket.close(code=4401)
                        return
                    if not self.management.user_has_permission(user, "View monitoring"):
                        await websocket.close(code=4403)
                        return

                    # Building the update reads the whole cluster; it runs in a worker thread so that it
                    # does not hold up every other request while it does.
                    payload = await asyncio.to_thread(self._build_live_payload)
                    await websocket.send_json(jsonable_encoder(payload))
                    await asyncio.sleep(2)
            except WebSocketDisconnect:
                pass
            except Exception:
                logger.exception("live socket for user %s ended by an error", slot_user_id)
                try:
                    await websocket.close(code=1011)
                except Exception:
                    pass
            finally:
                self._ws_release(slot_user_id)

        # ---- Management: Users ----

        @self.app.get("/management/users")
        def mgmt_users(user=Depends(self.require_permission("Manage users"))):
            return self.management.get_users(mask_pii=True)

        @self.app.get("/management/users/{user_id}")
        def mgmt_get_user(user_id: str, user=Depends(self.require_permission("Manage users"))):
            try:
                return self.management.get_user(user_id, mask_pii=True)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
        
        @self.app.post("/management/users")
        def mgmt_create_user(payload:
            dict,user=Depends(self.require_permission("Manage users")), ):
            # NEW
            try:
                return self.management.create_user(
                name=payload["name"],
                email=payload["email"],
                role=payload["role"],
                organization_id=payload.get("organization_id"),
                status=payload.get("status", "Active"),
                password=payload.get("password"),
                username=payload.get("username"),
                actor=user,
    )
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            

        @self.app.put("/management/users/{user_id}")
        def mgmt_update_user(
            user_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),):
            try:
                return self.management.update_user(user_id, actor=user, **payload)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            

        @self.app.delete("/management/users/{user_id}")
        def mgmt_delete_user(
            user_id: str,
            user=Depends(self.require_permission("Manage users")),):
            try:
                self.management.delete_user(user_id, actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            return {"deleted": user_id}

        @self.app.post("/management/users/{user_id}/status")
        def mgmt_set_user_status(
            user_id: str, payload: dict,user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.set_user_status(user_id, payload["status"], actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.get("/management/user-counts")
        def mgmt_user_counts(user=Depends(self.current_user)):
            return self.management.get_user_counts()

        @self.app.post("/management/users/{user_id}/reset-password")
        def mgmt_reset_password(
            user_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                self.management.set_password(user_id, payload["password"], actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except KeyError:
                raise HTTPException(status_code=400, detail="Missing 'password'.")
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            return {"reset": user_id}

        @self.app.get("/management/users/{user_id}/sessions")
        def mgmt_user_sessions(
            user_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.get_user_sessions(user_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/management/users/{user_id}/force-logout")
        def mgmt_force_logout(
            user_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                self.management.force_logout_user(user_id, actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            return {"logged_out": user_id}

        @self.app.get("/management/locked-users")
        def mgmt_locked_users(user=Depends(self.require_permission("Manage users"))):
            # user_ids currently under an active login lockout, so the
            # Users tab can show an "Unlock" action only where needed.
            return [
                u["user_id"] for u in self.management.get_users()
                if self.login_rate_limiter.is_locked_for_email(u["email"])
            ]

        @self.app.post("/management/users/{user_id}/unlock")
        def mgmt_unlock_user(
            user_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                target = self.management.get_user(user_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            self.login_rate_limiter.clear_lockouts_for_email(target["email"])
            self.management.audit_logger.log("Admin", "unlocked account for", target["name"])
            return {"unlocked": user_id}

        # ---- Management: Organizations & Teams ----

        @self.app.get("/management/organizations")
        def mgmt_organizations(user=Depends(self.current_user)):
            return self.management.get_organizations()

        @self.app.get("/management/organizations/{org_id}")
        def mgmt_get_organization(org_id: str, user=Depends(self.current_user)):
            try:
                return self.management.get_organization(org_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.get("/management/organizations/{org_id}/jobs")
        def mgmt_get_organization_jobs(org_id: str, limit: int = 10, user=Depends(self.current_user)):
            # Backs the client detail drawer's "current jobs" list
            # (dashboard.js's openClientDetail) -- see
            # ManagementLayer.get_client_recent_jobs's docstring for
            # the stage derivation. Internal staff console's own
            # session-authed route; api_v1.py has the equivalent
            # org-scoped customer-facing one.
            return self.management.get_client_recent_jobs(org_id, limit=limit)

        @self.app.get("/management/teams")
        def mgmt_teams(user=Depends(self.current_user)):
            return self.management.get_teams()

        @self.app.get("/management/teams/{team_id}")
        def mgmt_get_team(team_id: str, user=Depends(self.current_user)):
            try:
                return self.management.get_team(team_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
        
        @self.app.post("/management/organizations")
        def mgmt_create_organization(
            payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.create_organization(
                name=payload["name"],
                plan=payload.get("plan", "Standard"),
        )
            except (KeyError, ValueError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        # Plans (Standard / Pro / Enterprise): each tier's request-rate and
        # concurrent-job limits. Reading is open to any signed-in staff user;
        # changing a tier is Owner/Administrator only (checked in the
        # management layer too) and audit-logged.
        @self.app.get("/management/plans")
        def mgmt_get_plans(user=Depends(self.current_user)):
            return self.management.get_plans_overview()

        @self.app.put("/management/plans/{plan}")
        def mgmt_set_plan_limits(
            plan: str, payload: dict, user=Depends(self.require_permission("Manage cluster")),
        ):
            try:
                return self.management.set_plan_limits(
                    plan,
                    payload.get("requests_per_minute"),
                    payload.get("max_concurrent_jobs"),
                    payload.get("allowed_programs"),
                    payload.get("max_runtime_seconds"),
                    payload.get("max_workers"),
                    payload.get("max_leased_workers"),
                    payload.get("verification"),
                    payload.get("included_usage_cents"),
                    payload.get("monthly_fee_cents"),
                    actor=user,
                )
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        # Shared worker pool -- Owner/Administrator only, audit-logged. The
        # role is checked in the management layer itself (not just here).
        @self.app.put("/management/organizations/{org_id}/shared-pool")
        def mgmt_set_org_shared_pool(
            org_id: str, payload: dict, user=Depends(self.require_permission("Manage cluster")),
        ):
            try:
                return self.management.set_org_shared_pool_mode(
                    org_id, payload.get("mode"), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.get("/management/shared-pool")
        def mgmt_get_shared_pool(user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.get_shared_pool()
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.put("/management/shared-pool")
        def mgmt_set_shared_pool_switch(payload: dict, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.set_shared_pool_enabled(payload.get("enabled"), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.put("/management/nodes/{node_id}/shared-pool")
        def mgmt_set_node_shared_pool(
            node_id: str, payload: dict, user=Depends(self.require_permission("Manage cluster")),
        ):
            try:
                return self.management.set_node_shared_pool(
                    node_id, bool(payload.get("enabled")), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        # Worker enrollment tokens (one per organization, with a lifetime and a use count) -- Owner/Administrator.
        @self.app.get("/management/enroll-tokens")
        def mgmt_list_enroll_tokens(user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.list_enroll_tokens(actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/enroll-tokens")
        def mgmt_create_enroll_token(payload: dict, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.create_enroll_token(
                    payload.get("org_id"), payload.get("label"),
                    payload.get("expires_in_hours"), payload.get("max_uses"), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/enroll-tokens/{token_id}/revoke")
        def mgmt_revoke_enroll_token(token_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.revoke_enroll_token(token_id, actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        # The GCON-hosted fleet: who is available, who holds which worker, and the controls staff need.
        def _lease_http(e):
            from gcon.cluster.worker_leases import LeaseNotFound, NotAHostedWorker
            status = 404 if isinstance(e, (LeaseNotFound, NotAHostedWorker)) else 400
            return HTTPException(status_code=status, detail=str(e))

        @self.app.get("/management/fleet")
        def mgmt_get_fleet(user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.get_fleet()
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.get("/management/fleet/{node_id}/leases")
        def mgmt_fleet_worker_history(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.get_fleet_worker_history(node_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/management/fleet/tokens")
        def mgmt_create_fleet_token(payload: dict, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.create_fleet_token(
                    payload.get("label"), payload.get("expires_in_hours"), payload.get("max_uses"), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/leases/{lease_id}/release")
        def mgmt_release_lease(lease_id: str, user=Depends(self.require_permission("Manage cluster"))):
            from gcon.cluster.worker_leases import LeaseError
            try:
                return self.management.release_lease_as_staff(lease_id, actor=user)
            except (LeaseError, ValueError) as e:
                raise _lease_http(e)

        @self.app.post("/management/fleet/{node_id}/clean")
        def mgmt_clean_fleet_worker(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            from gcon.cluster.worker_leases import LeaseError
            try:
                return self.management.clean_fleet_worker(node_id, actor=user)
            except (LeaseError, ValueError) as e:
                raise _lease_http(e)

        # Archive workers that are gone (offline or deregistered): off the dashboard, off the plan's worker count.
        @self.app.post("/management/nodes/archive-offline")
        def mgmt_archive_offline_nodes(user=Depends(self.require_permission("Manage cluster"))):
            return self.management.archive_offline_workers(actor=user)

        @self.app.post("/management/nodes/{node_id}/archive")
        def mgmt_archive_node(node_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.archive_worker(node_id, actor=user)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.put("/management/organizations/{org_id}")
        def mgmt_update_organization(
            org_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.update_organization(
                    org_id,
                    name=payload.get("name"),
                    plan=payload.get("plan"),
                )
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.put("/management/organizations/{org_id}/status")
        def mgmt_set_organization_status(
            org_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),
):
            # Disable (or re-enable) every customer user of this organization.
            try:
                return self.management.set_organization_customer_status(org_id, payload.get("status"))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.delete("/management/organizations/{org_id}")
        def mgmt_delete_organization(
            org_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                self.management.delete_organization(org_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            return {"deleted": org_id}

        @self.app.post("/management/teams")
        def mgmt_create_team(
            payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.create_team(
                    org_id=payload["org_id"],
                    name=payload["name"],
                    admin_user_id=payload.get("admin_user_id"),
        )
            except (KeyError, ValueError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.put("/management/teams/{team_id}")
        def mgmt_update_team(
            team_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.update_team(
                    team_id,
                    name=payload.get("name"),
                    admin_user_id=payload.get("admin_user_id"),
                )
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.delete("/management/teams/{team_id}")
        def mgmt_delete_team(
            team_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                self.management.delete_team(team_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            return {"deleted": team_id}

        @self.app.post("/management/teams/{team_id}/members")
        def mgmt_add_team_member(
            team_id: str, payload: dict, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.add_team_member(team_id, payload["user_id"])
            except (KeyError, ValueError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.delete("/management/teams/{team_id}/members/{user_id}")
        def mgmt_remove_team_member(
            team_id: str, user_id: str, user=Depends(self.require_permission("Manage users")),
):
            try:
                return self.management.remove_team_member(team_id, user_id)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        # ---- Management: RBAC ----

        @self.app.get("/management/roles")
        def mgmt_roles(  user=Depends(self.require_permission("Manage users"))):
            return self.management.get_roles()

        @self.app.get("/management/permissions")
        def mgmt_permissions(
            user=Depends(self.require_permission("Manage users"))):
            return self.management.get_permissions()

        @self.app.get("/management/permission-matrix")
        def mgmt_permission_matrix(user=Depends(self.current_user)):
            return self.management.get_permission_matrix()

        # ---- Management: API Keys ----

        @self.app.get("/management/api-keys")
        def mgmt_api_keys(  
            user=Depends(self.require_permission("Manage API keys"))):
            return self.management.get_api_keys()

        @self.app.post("/management/api-keys")
        def mgmt_create_api_key(
            payload: dict,
            request: Request,
            user=Depends(self.require_permission("Manage API keys")),):
            client_ip = self._client_ip(request)
            try:
                self.login_rate_limiter.check(f"apikey:{user.user_id}", client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            self.login_rate_limiter.record_attempt(f"apikey:{user.user_id}", client_ip)
            return self.management.create_api_key(
                name=payload["name"],
                owner_user_id=payload["owner_user_id"],
                scopes=payload.get("scopes"),
                expires_in_days=payload.get("expires_in_days", 90),
            )

        @self.app.post("/management/api-keys/{key_id}/revoke")
        def mgmt_revoke_api_key(key_id: str, user=Depends(self.require_permission("Manage API keys"))):
            return self.management.revoke_api_key(key_id)

        @self.app.post("/management/api-keys/{key_id}/regenerate")
        def mgmt_regenerate_api_key(key_id: str, user=Depends(self.require_permission("Manage API keys"))):
            return self.management.regenerate_api_key(key_id)

        # ---- Management: Key rotation (HMAC + mTLS) ----
        # "Manage cluster" (not a new permission) gates rotation
        # actions -- these are cluster-infra operations, same bar as
        # the existing rediscover-nodes/clear-failed-jobs admin
        # actions in api_v1/presentation.

        @self.app.get("/management/keys")
        def mgmt_key_status(user=Depends(self.require_permission("Manage cluster"))):
            return self.management.get_key_rotation_status()

        @self.app.post("/management/keys/hmac/rotate")
        def mgmt_rotate_hmac(user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.rotate_hmac_key()
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/keys/mtls/rotate-ca")
        def mgmt_rotate_ca(user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.rotate_mtls_ca()
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/keys/mtls/revoke/{node_id}")
        def mgmt_revoke_node_cert(node_id: str, payload: dict = None,
                                   user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.revoke_node_certificate(
                    node_id, reason=(payload or {}).get("reason", "")
                )
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
            except FileNotFoundError as e:
                raise HTTPException(status_code=404, detail=str(e))

        # ---- Management: Staking ----

        @self.app.get("/management/staking")
        def mgmt_staking(user=Depends(self.require_permission("View monitoring"))):
            return {
                "config": self.management.get_staking_config(),
                "stakes": self.management.get_node_stakes(),
            }

        @self.app.get("/management/staking/events")
        def mgmt_staking_events(node_id: str = None,
                                 user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_stake_events(node_id=node_id)

        @self.app.post("/management/staking/{node_id}/bond")
        def mgmt_bond_stake(node_id: str, payload: dict,
                             user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.bond_node_stake(node_id, payload["amount"])
            except (ValueError, KeyError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/staking/{node_id}/unbond")
        def mgmt_unbond_stake(node_id: str, payload: dict,
                               user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.request_unbond_node_stake(node_id, payload["amount"])
            except (ValueError, KeyError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        # ---- Management: Billing ----

        @self.app.get("/management/billing/invoices")
        def mgmt_invoices(org_id: str = None,
                           user=Depends(self.require_permission("Access analytics"))):
            return self.management.get_invoices(org_id=org_id)

        @self.app.get("/management/billing/pricing")
        def mgmt_pricing(user=Depends(self.require_permission("Access analytics"))):
            return self.management.get_pricing()

        @self.app.post("/management/billing/invoices/generate")
        def mgmt_generate_invoice(payload: dict,
                                   user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.generate_invoice_now(
                    payload["org_id"], payload["period_start"], payload["period_end"],
                )
            except (ValueError, KeyError) as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.get("/management/persistence")
        def mgmt_persistence(user=Depends(self.require_permission("Access analytics"))):
            """Where state lives and whether it survives a redeploy (the dashboard warns when it doesn't)."""
            return describe_persistence()

        @self.app.get("/management/billing/status")
        def mgmt_billing_status(user=Depends(self.require_permission("Access analytics"))):
            return self.management.get_billing_status()

        @self.app.post("/management/billing/run")
        def mgmt_billing_run(payload: dict = None,
                              user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.run_billing_now((payload or {}).get("months"))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/billing/pricing")
        def mgmt_set_pricing(payload: dict,
                              user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.set_pricing(payload)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/billing/invoices/finalize-drafts")
        def mgmt_finalize_drafts(payload: dict = None,
                                  user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.finalize_draft_invoices((payload or {}).get("org_id"))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/billing/invoices/{invoice_id}/finalize")
        def mgmt_finalize_invoice(invoice_id: str,
                                   user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.finalize_invoice_now(invoice_id)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/billing/invoices/{invoice_id}/mark-paid")
        def mgmt_mark_invoice_paid(invoice_id: str, payload: dict = None,
                                    user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.record_invoice_payment(invoice_id, (payload or {}).get("reference"))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        # ---- Management: Webhooks ----

        @self.app.get("/management/webhooks")
        def mgmt_webhooks(org_id: str = None,
                           user=Depends(self.require_permission("Manage cluster"))):
            return self.management.get_webhook_subscriptions(org_id=org_id)

        @self.app.post("/management/webhooks")
        def mgmt_create_webhook(payload: dict,
                                 user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.create_webhook_subscription(
                    payload["org_id"], payload["url"], payload["event_types"],
                )
            except KeyError as e:
                raise HTTPException(status_code=400, detail=f"Missing field: {e}")

        @self.app.post("/management/webhooks/{subscription_id}/deactivate")
        def mgmt_deactivate_webhook(subscription_id: str,
                                     user=Depends(self.require_permission("Manage cluster"))):
            self.management.deactivate_webhook_subscription(subscription_id)
            return {"deactivated": subscription_id}

        @self.app.get("/management/webhooks/deliveries")
        def mgmt_webhook_deliveries(subscription_id: str = None,
                                     user=Depends(self.require_permission("Manage cluster"))):
            return self.management.get_webhook_deliveries(subscription_id=subscription_id)

        # ---- Management: HA / leader election status ----

        @self.app.get("/management/ha-status")
        def mgmt_ha_status(user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_ha_status()

        # ---- Management: observability (aggregate only, no per-job rows) ----

        @self.app.get("/management/observability/summary")
        def mgmt_observability_summary(minutes: float = None, region: str = None,
                                       user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_observability_summary(minutes=minutes, region=region)

        @self.app.get("/management/observability/history")
        def mgmt_observability_history(minutes: float = 60,
                                       user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_observability_history(minutes)

        @self.app.get("/management/incidents")
        def mgmt_incidents(user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_incidents()

        @self.app.post("/management/incidents/{incident_id}/claim")
        def mgmt_incident_claim(incident_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                self.management.set_incident_owner(incident_id, user, claim=True)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            return {"ok": True}

        @self.app.post("/management/incidents/{incident_id}/release")
        def mgmt_incident_release(incident_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                self.management.set_incident_owner(incident_id, user, claim=False)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))
            return {"ok": True}

        @self.app.get("/management/scheduler")
        def mgmt_scheduler(user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_scheduler_status()

        @self.app.get("/management/event-groups")
        def mgmt_event_groups(minutes: float = 60, user=Depends(self.require_permission("View monitoring"))):
            return self.management.get_event_groups(minutes)

        # ---- Management: Audit log & notifications ----

        @self.app.get("/management/audit-logs")
        def mgmt_audit_logs(
            user=Depends(self.require_permission("Manage users"))):
            return self.management.get_audit_logs()

        @self.app.get("/management/notifications")
        def mgmt_notifications(user=Depends(self.current_user)):
            return self.management.get_notifications()

        @self.app.get("/management/notifications/unread-by-severity")
        def mgmt_notifications_unread_by_severity(user=Depends(self.current_user)):
            return self.management.get_unread_notification_count_by_severity()

        @self.app.post("/management/notifications/{notification_id}/read")
        def mgmt_mark_notification_read(notification_id: str, user=Depends(self.current_user)):
            return self.management.mark_notification_read(notification_id)

        @self.app.post("/management/notifications/clear-read")
        def mgmt_clear_read_notifications(user=Depends(self.require_permission("Manage cluster"))):
            return self.management.clear_read_notifications(actor=user)

        @self.app.post("/management/notifications/{notification_id}/dismiss")
        def mgmt_dismiss_notification(notification_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.dismiss_notification(notification_id, actor=user)
            except ValueError as e:
                raise HTTPException(status_code=404, detail=str(e))

        @self.app.post("/management/incidents/clear-resolved")
        def mgmt_clear_resolved_incidents(user=Depends(self.require_permission("Manage cluster"))):
            return self.management.clear_resolved_incidents(actor=user)

        @self.app.post("/management/incidents/{incident_id}/dismiss")
        def mgmt_dismiss_incident(incident_id: str, user=Depends(self.require_permission("Manage cluster"))):
            try:
                return self.management.dismiss_resolved_incident(incident_id, actor=user)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/events/clear")
        def mgmt_clear_events(user=Depends(self.require_permission("Manage cluster"))):
            hidden = self.presentation.clear_events()
            self.management.audit_logger.log(user.name, f"cleared {hidden} event(s) from the live feed")
            return {"cleared": hidden}

        @self.app.post("/management/audit-logs/clear")
        def mgmt_clear_audit_logs(payload: dict, user=Depends(self.require_permission("Manage users"))):
            try:
                return self.management.clear_audit_logs(payload.get("older_than_days"), actor=user)
            except PermissionError as e:
                raise HTTPException(status_code=403, detail=str(e))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))

        @self.app.post("/management/notifications/mark-all-read")
        def mgmt_mark_all_notifications_read(user=Depends(self.current_user)):
            return {"marked": len(self.management.mark_all_notifications_read())}

        # ---- Management: dashboard cards & search ----

        @self.app.get("/management/dashboard-cards")
        def mgmt_dashboard_cards(
            user=Depends(self.require_permission("Manage users"))):
            return self.management.get_dashboard_cards()

        @self.app.get("/management/search")
        def mgmt_search(q: str = "", user=Depends(self.current_user)):
            return self.management.search(q)
        
        
        @self.app.get("/health/details")
        def cluster_health_details(user=Depends(self.current_user)):
            return self.presentation.get_health_details()
        
        # ---- Management: export ----

        @self.app.get("/management/export/{entity}")
        def mgmt_export(entity: str, format: str = "json",user=Depends(self.require_permission("Manage users"))):
            content, mime, filename = self.management.export(entity, format, mask_pii=True)
            return Response(
                content=content,
                media_type=mime,
                headers={"Content-Disposition": f"attachment; filename={filename}"},
            )
        @self.app.get("/login", response_class=HTMLResponse)
        def login_page(request: Request):
            return self.templates.TemplateResponse(
                request=request,
                name="login.html",
                context={}
    )


        @self.app.get("/signup", response_class=HTMLResponse)
        def signup_page(request: Request):
            return self.templates.TemplateResponse(
                request=request,
                name="signup.html",
                context={"roles": rbac.ROLES},
    )


        @self.app.post("/auth/signup")
        def auth_signup(payload: dict, request: Request):
            client_ip = self._client_ip(request)
            email = payload.get("email")

            # Reuse the login rate limiter under a distinct key prefix
            # so signup can't be hammered to enumerate emails or spam
            # pending accounts, without sharing a bucket with /auth/login.
            try:
                self.login_rate_limiter.check(f"signup:{email}", client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            try:
                user = self.management.signup(
                    name=payload.get("name"),
                    email=email,
                    role=payload.get("role"),
                    password=payload.get("password"),
                )
            except ValueError as e:
                self.login_rate_limiter.record_failure(f"signup:{email}", client_ip)
                raise HTTPException(status_code=400, detail=str(e))

            self.login_rate_limiter.record_success(f"signup:{email}", client_ip)
            return user


        @self.app.get("/forgot-password", response_class=HTMLResponse)
        def forgot_password_page(request: Request):
            return self.templates.TemplateResponse(
                request=request,
                name="forgot_password.html",
                context={},
    )


        @self.app.post("/auth/forgot-password")
        def auth_forgot_password(payload: dict, request: Request):
            email = payload.get("email")
            client_ip = self._client_ip(request)
            try:
                self.login_rate_limiter.check(f"forgotpw:{email}", client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            self.management.request_password_reset(email)
            self.login_rate_limiter.record_success(f"forgotpw:{email}", client_ip)

            # Deliberately generic regardless of whether the email
            # matched an account -- see request_password_reset()'s
            # docstring, this is what stops email enumeration.
            return {"message": "If that email has an account, a reset link has been sent."}


        @self.app.get("/reset-password", response_class=HTMLResponse)
        def reset_password_page(request: Request, token: str = ""):
            return self.templates.TemplateResponse(
                request=request,
                name="reset_password.html",
                context={"token": token},
    )


        @self.app.post("/auth/reset-password")
        def auth_reset_password(payload: dict, request: Request):
            client_ip = self._client_ip(request)
            token = payload.get("token")
            try:
                self.login_rate_limiter.check(f"resetpw:{token}", client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            try:
                self.management.reset_password(token, payload.get("new_password"))
            except ValueError as e:
                self.login_rate_limiter.record_failure(f"resetpw:{token}", client_ip)
                raise HTTPException(status_code=400, detail=str(e))

            self.login_rate_limiter.record_success(f"resetpw:{token}", client_ip)
            return {"reset": True}


        @self.app.post("/auth/login")
        def auth_login(payload: StaffLoginIn, request: Request, response: Response):
            email = payload.email
            client_ip = self._client_ip(request)

            try:
                self.login_rate_limiter.check(email, client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            try:
                token, user = self.management.login(
                    email,
                    payload.password,
        )
            except ValueError as e:
                self.login_rate_limiter.record_failure(email, client_ip)
                raise HTTPException(status_code=401, detail=str(e))

            self.login_rate_limiter.record_success(email, client_ip)

            response.set_cookie(
                key=SESSION_COOKIE_NAME,
                value=token,
                httponly=True,
                samesite="lax",
                secure=self._session_cookie_is_secure(request),
                max_age=60 * 60 * 24,
    )

            return user


        @self.app.post("/auth/logout")
        def auth_logout(
            response: Response,
            gcon_session: str = Cookie(default=None),
):
            self.management.logout(gcon_session)
            response.delete_cookie(SESSION_COOKIE_NAME)
            return {"logged_out": True}


        @self.app.get("/auth/me")
        def auth_me(user=Depends(self.current_user)):
            return user.to_dict()

        @self.app.post("/auth/profile")
        def auth_profile(payload: dict, user=Depends(self.current_user)):
            """The signed-in user's own display username (empty clears it)."""
            try:
                return self.management.set_own_username(user.user_id, payload.get("username"))
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))


        @self.app.post("/auth/change-password")
        def auth_change_password(
            payload: dict,
            request: Request,
            user=Depends(self.current_user),
):
            client_ip = self._client_ip(request)
            rl_key = f"changepw:{user.user_id}"
            try:
                self.login_rate_limiter.check(rl_key, client_ip)
            except ValueError as e:
                raise HTTPException(status_code=429, detail=str(e))

            try:
                self.management.change_password(
                    user.user_id,
                    payload["current_password"],
                    payload["new_password"],
        )
            except ValueError as e:
                self.login_rate_limiter.record_failure(rl_key, client_ip)
                raise HTTPException(status_code=400, detail=str(e))

            self.login_rate_limiter.record_success(rl_key, client_ip)
            return {"changed": True}    
            
            
            
    def current_user(self, gcon_session: str = Cookie(default=None)):
        user = self.management.get_current_user(gcon_session)
        if not user:
            raise HTTPException(status_code=401, detail="Not authenticated")
        return user


    def require_permission(self,permission):
        def dependency(
            gcon_session: str = Cookie(default=None),
    ):
            user = self.current_user(gcon_session)

            if not self.management.user_has_permission(
                user,
                permission,
        ):
                raise HTTPException(
                    status_code=403,
                    detail=f"'{permission}' permission is required.",
            )
            return user
        return dependency

    def start(self):
        """
        Start the web server.

        Bind address comes from GCON_DASHBOARD_HOST/GCON_DASHBOARD_PORT
        (default 127.0.0.1:8000) rather than being hardcoded, so a
        coordinator process can be configured the same way as the
        gRPC transport (see gcon.transport.config). If GCON_FORCE_HTTPS
        is set, the dashboard/API is served over TLS using a leaf
        certificate issued off the same CA as the coordinator<->agent
        gRPC transport (GCON_TLS_CERT_DIR) -- see
        gcon.transport.tls.issue_dashboard_cert.
        """
        host = os.environ.get("GCON_DASHBOARD_HOST", "127.0.0.1")
        port = int(os.environ.get("GCON_DASHBOARD_PORT", "8000"))

        ssl_certfile = ssl_keyfile = None
        if env_flag("GCON_FORCE_HTTPS"):
            from gcon.transport.tls import issue_dashboard_cert

            cert_dir = resolve_tls_cert_dir()
            cert_hostname = host if host not in ("0.0.0.0", "") else "localhost"
            cert_paths = issue_dashboard_cert(cert_dir, hostname=cert_hostname)
            ssl_certfile = cert_paths.cert_path
            ssl_keyfile = cert_paths.key_path

        uvicorn.run(
            self.app,
            host=host,
            port=port,
            ssl_certfile=ssl_certfile,
            ssl_keyfile=ssl_keyfile,
        )

    def stop(self):
        """
        Stop the web server.
        """
        pass
    
       