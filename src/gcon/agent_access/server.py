"""
Builds the hosted MCP server and the OAuth endpoints it needs, using the official `mcp` package, as one ASGI app the
coordinator mounts at the root (after every other route, so nothing existing is shadowed). Off unless GCON_PUBLIC_URL
(or Railway's public domain) and GCON_AGENT_CONSENT_URL are set.

Stateless and JSON-only on purpose: it works behind a proxy and across restarts or several coordinator instances with
nothing held in memory between requests.
"""
import logging
from typing import Optional
from urllib.parse import urlsplit

from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions, RevocationOptions
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings

from gcon.agent_access import service as svc
from gcon.agent_access.tools import AgentTools

logger = logging.getLogger(__name__)

INSTRUCTIONS = (
    "GCON runs jobs on a distributed compute cluster. Use submit_job to run a command (code from a GitHub repository at "
    "owner/repo@ref, or an uploaded bundle), job_status and list_jobs to follow it, read_job_output to read what it wrote, "
    "and cancel_job to stop it. You act as the signed-in person and can only see their organization's jobs."
)


def build(agent_access: "svc.AgentAccess", api_app):
    """Returns (asgi_app, server) or None when agent access is not configured."""
    base = svc.public_url()
    if not svc.enabled():
        logger.info("AI-agent access is off (set GCON_PUBLIC_URL and GCON_AGENT_CONSENT_URL to turn it on)")
        return None
    host = urlsplit(base).netloc
    server = MCPServer(
        "GCON", instructions=INSTRUCTIONS, auth_server_provider=agent_access,
        auth=AuthSettings(
            issuer_url=base, resource_server_url=f"{base}/mcp", required_scopes=[svc.SCOPE],
            client_registration_options=ClientRegistrationOptions(enabled=True, valid_scopes=[svc.SCOPE], default_scopes=[svc.SCOPE]),
            revocation_options=RevocationOptions(enabled=True),
            validate_token_resource=False,           # tokens are opaque and issued only by this server, for this server
        ),
    )
    tools = AgentTools(agent_access, api_app)
    for fn in (tools.submit_job, tools.job_status, tools.list_jobs, tools.read_job_output, tools.cancel_job):
        server.tool()(fn)
    app = server.streamable_http_app(
        stateless_http=True, json_response=True, host=host.split(":")[0],
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True, allowed_hosts=[host],
            allowed_origins=["https://claude.ai", "https://claude.com", f"https://{host}"],
        ),
    )
    return app, server
