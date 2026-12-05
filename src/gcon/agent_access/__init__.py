"""
AI-agent access to GCON: a hosted MCP server (Model Context Protocol) that lets an AI assistant such as Claude, signed in
as a GCON user, submit and watch that user's jobs.

It is an interface to the existing public API and nothing more: every tool calls /api/v1 in-process with a dedicated,
limited API key, so authorization, tenant isolation, rate limits, idempotency and the job lifecycle are the ones the API
already enforces.

  service.py  -- the OAuth server side (clients, consent, grants, tokens) on top of the control-plane database;
  tools.py    -- the five tools and the output size cap;
  server.py   -- wires them into the official `mcp` package and mounts the result on the coordinator.
"""
