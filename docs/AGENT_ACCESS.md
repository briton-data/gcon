# AI-agent access (hosted MCP server)

Lets an AI assistant such as Claude, connected from claude.ai, submit and watch a GCON user's jobs. It is an interface to the
existing public API, not a second orchestrator: every tool calls `/api/v1` in-process with a dedicated, limited key, so
authorization, tenant isolation, the rate limit, idempotency and the job lifecycle are the API's own.

Off unless `GCON_PUBLIC_URL` (or Railway's public domain) and `GCON_AGENT_CONSENT_URL` are set (`docs/DEPLOYMENT.md`). Built on the
official `mcp` package (pinned `>=2.3,<3`; 2.x is not compatible with 1.x code). Stateless, JSON responses, mounted on the
coordinator at `/mcp` with the OAuth endpoints `/authorize`, `/token`, `/register`, `/revoke` and the two `/.well-known/` documents;
every other path is answered as before.

## Signing in (what claude.ai does)

1. The assistant registers itself (dynamic registration). Only these return addresses are accepted: claude.ai and claude.com
   (`/api/mcp/auth_callback`), ChatGPT (`https://chatgpt.com/connector_platform_oauth_redirect` and
   `https://chatgpt.com/connector/oauth/<id>`, the id being different per connector), and loopback `http://localhost` /
   `http://127.0.0.1` addresses (terminal tools such as Claude Code). Others are added with `GCON_MCP_REDIRECT_URIS`
   (comma separated; an entry ending in `/*` allows one more path part, e.g. `https://host.example/connect/*`). The list is
   closed on purpose: a page that approves any website's request would let a lookalike site obtain access to a person's jobs.
2. `/authorize` (PKCE S256 required) sends the browser to the website consent page, `GCON_AGENT_CONSENT_URL?request=<id>`.
3. The person, signed in to GCON there, sees who is asking and what it can and cannot do (`GET /agent/consent/{id}`) and approves
   or denies (`POST /agent/consent/{id}`). Approval creates a **grant**: a dedicated API key with only "Submit workflows" and "View
   monitoring", owned by that person, expiring after 90 days, kept sealed on the coordinator. The assistant never receives it.
4. The assistant trades the one-time code for an access token (1 hour) and a refresh token (30 days, rotated on use). Both work on
   `/mcp` only: they are not API keys and every `/api/v1` route refuses them.

## Tools (five, and only these)

`submit_job` (command plus `github` owner/repo@ref or an existing `code_bundle`; `idempotency_key`, `confirm_rerun`), `job_status`,
`list_jobs` (at most 50), `read_job_output` (file list, or a file in pieces), `cancel_job` (safe to repeat: a job already finished
or cancelled is reported as it is). **No tool** for API keys, GitHub tokens or the GitHub App, callback secrets, billing, enrollment
or account deletion. Anything large is cut at **64 KB** (`GCON_MCP_MAX_OUTPUT_BYTES` can only lower it); `read_job_output` returns
`next_offset` to continue, and binary files are described, not dumped. Job views leave out internal ids (organization, creator, node).

## Ending access

`GET /agent/grants` lists a person's connections; `DELETE /agent/grants/{id}` ends one at once (its tokens and its key). Revoking the
key from the API key list (`DELETE /auth/api-keys/{id}`) also ends the connection. Neither touches the person's other keys. The
assistant disconnecting itself (`/revoke`) ends the whole grant. Everything (registration, consent, grants, token issue/refresh,
each tool call with its target, revocation) is written to the `agent_audit` table; tokens, codes and keys are stored hashed or sealed.

## Tests and what is not verified

`tests/api/test_agent_access.py` runs the whole flow through the real coordinator app (discovery, registration limits, PKCE, consent,
tokens, refresh rotation, the five tools, tenant isolation, revocation, the output cap). **Not verified:** a real claude.ai connection
(the website consent page and the Railway deployment are untested), and nothing here limits how many connections one person makes.
