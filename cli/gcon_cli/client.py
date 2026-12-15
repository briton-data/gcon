"""Thin HTTP client for the GCON public API. Uses only endpoints the web app already calls."""
import os
import time

import requests

from . import __version__

DEFAULT_URL = "https://gcon-web.vercel.app"


class ApiError(Exception):
    def __init__(self, status, detail, body=None, retry_after=None):
        super().__init__("HTTP %s: %s" % (status, detail))
        self.status, self.detail, self.body, self.retry_after = status, detail, body or {}, retry_after


class NetworkError(Exception):
    pass


class Client:
    def __init__(self, api_key=None, base_url=None, timeout=30):
        self.api_key = api_key or os.environ.get("GCON_API_KEY")
        if not self.api_key:
            raise ApiError(401, "No API key. Set GCON_API_KEY (create one under Developer, API Keys).")
        self.base = (base_url or os.environ.get("GCON_URL") or DEFAULT_URL).rstrip("/") + "/api/v1"
        self.timeout = timeout
        self.s = requests.Session()
        self.s.headers.update({"Authorization": "Bearer " + self.api_key, "Accept": "application/json",
                               "User-Agent": "gcon-cli/" + __version__})

    def _req(self, method, path, retries=2, **kw):
        last = None
        for attempt in range(retries + 1):
            try:
                r = self.s.request(method, self.base + path, timeout=self.timeout, **kw)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last = NetworkError(str(exc))
                time.sleep(1 + attempt)
                continue
            if r.status_code >= 400:
                try:
                    body = r.json()
                except ValueError:
                    body = {}
                detail = body.get("detail") if isinstance(body, dict) else None
                if not isinstance(detail, str):
                    detail = r.reason or "request failed"
                raise ApiError(r.status_code, detail, body if isinstance(body, dict) else {}, r.headers.get("Retry-After"))
            return r.json() if r.content else {}
        raise last

    def submit(self, body, idempotency_key):
        # Retries reuse the same Idempotency-Key, so a lost response can never create a second job.
        return self._req("POST", "/jobs", json=body, headers={"Idempotency-Key": idempotency_key})

    def upload_code(self, data):
        """Upload a zip; returns {"code_bundle": sha256, "size", "files"}. Same bytes, same hash: safe to retry."""
        return self._req("POST", "/code-bundles", data=data, headers={"Content-Type": "application/octet-stream"})   # the website gateway only passes this type

    def github_token_status(self):
        return self._req("GET", "/github-token")

    def set_github_token(self, token):
        # retries=0: the token is sent once per call; a failed attempt is reported, not silently repeated
        return self._req("PUT", "/github-token", retries=0, json={"token": token})

    def delete_github_token(self):
        return self._req("DELETE", "/github-token")

    def output_bytes(self, job_id, path):
        """One output file the job wrote, as bytes."""
        last = None
        for attempt in range(3):
            try:
                r = self.s.get(self.base + "/jobs/%s/outputs/%s" % (job_id, path), timeout=self.timeout * 4)
            except (requests.ConnectionError, requests.Timeout) as exc:
                last = NetworkError(str(exc))
                time.sleep(1 + attempt)
                continue
            if r.status_code >= 400:
                raise ApiError(r.status_code, r.reason or "download failed")
            return r.content
        raise last

    def job(self, job_id):
        return self._req("GET", "/jobs/" + job_id)

    def receipt(self, receipt_id):
        return self._req("GET", "/receipts/" + receipt_id)
