"""Reads gcon.yaml and turns it into the body POST /api/v1/jobs accepts today.

Nothing here talks to the network. Anything the GCON API cannot do yet is refused
loudly instead of being silently ignored, so a spec never claims more than GCON records.
"""
import hashlib
import json
import re

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")  # same rule as the web Submit Job form

SUPPORTED = {"version", "name", "command", "resources", "stages", "verify", "callback_url"}
# In the integration spec but NOT accepted by the API yet.
NOT_YET = {
    "image": "the API rejects 'image' today (api_v1.py)",
    "code": "code by git commit or bundle is not supported yet",
    "inputs": "uploaded inputs are not supported yet (only already registered dataset artifacts exist)",
    "outputs": "collected outputs are not supported yet",
    "env": "environment variables are not supported yet",
    "secrets": "secrets are not supported yet",
    "network": "per-job network policy is not supported yet",
}
RESOURCE_KEYS = {"gpu", "min_vram_gb", "min_cpu_cores"}


class SpecError(Exception):
    pass


def load_file(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            text = fh.read()
    except OSError as exc:
        raise SpecError("Cannot read %s: %s" % (path, exc))
    try:
        if path.lower().endswith(".json"):
            data = json.loads(text)
        else:
            import yaml  # imported here so JSON specs work without PyYAML
            data = yaml.safe_load(text)
    except Exception as exc:  # parser errors vary by library
        raise SpecError("%s is not valid: %s" % (path, exc))
    if not isinstance(data, dict):
        raise SpecError("%s must contain a mapping at the top level." % path)
    return data


def _num(value, label, integer=False, minimum=0):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpecError("%s must be a number." % label)
    if integer and int(value) != value:
        raise SpecError("%s must be a whole number." % label)
    if value < minimum:
        raise SpecError("%s must be at least %s." % (label, minimum))
    return int(value) if integer else value


def build_payload(spec):
    """Validate a spec dict and return the JSON body for POST /jobs."""
    for key, why in NOT_YET.items():
        if key in spec:
            raise SpecError("'%s' is not available yet: %s. Remove it from the spec." % (key, why))
    unknown = sorted(set(spec) - SUPPORTED)
    if unknown:
        raise SpecError("Unknown field(s): %s." % ", ".join(unknown))
    if spec.get("version", 1) != 1:
        raise SpecError("Unsupported spec version %r (this CLI reads version 1)." % spec.get("version"))

    name = spec.get("name")
    if not isinstance(name, str) or not NAME_RE.match(name):
        raise SpecError("'name' is required: letters, numbers, dots, dashes, underscores; start with a letter or number; max 100.")
    command = spec.get("command")
    if not isinstance(command, str) or not command.strip():
        raise SpecError("'command' is required.")

    body = {"client_reference": name, "command": command.strip(), "kind": "command"}

    res = spec.get("resources")
    if res is not None:
        if not isinstance(res, dict):
            raise SpecError("'resources' must be a mapping.")
        if "max_runtime" in res:
            raise SpecError("'resources.max_runtime' is not available yet. Remove it.")
        bad = sorted(set(res) - RESOURCE_KEYS)
        if bad:
            raise SpecError("Unknown resources field(s): %s." % ", ".join(bad))
        requires = {}
        if res.get("gpu") is True:
            requires["gpu"] = True
        if res.get("min_vram_gb") not in (None, 0):
            requires["min_vram_gb"] = _num(res["min_vram_gb"], "resources.min_vram_gb")
        if res.get("min_cpu_cores") not in (None, 0):
            requires["min_cpu_cores"] = _num(res["min_cpu_cores"], "resources.min_cpu_cores", integer=True, minimum=1)
        if requires:
            body["kind"] = "resourced"
            body["requires"] = requires

    stages = spec.get("stages")
    if stages is not None:
        if not isinstance(stages, dict) or "expected" not in stages:
            raise SpecError("'stages' must look like: stages: {expected: 5}.")
        body["kind"] = "staged"  # same precedence as the web form: stages win over resources
        body["stages"] = {"expected": _num(stages["expected"], "stages.expected", integer=True, minimum=1)}
        body.pop("requires", None)

    ver = spec.get("verify")
    if ver is not None:
        if not isinstance(ver, dict):
            raise SpecError("'verify' must be a mapping.")
        if "compare" in ver:
            raise SpecError("'verify.compare' is not available yet. Remove it.")
        replicas = _num(ver.get("replicas", 2), "verify.replicas", integer=True, minimum=2)
        body["verify"] = {"replicas": replicas}
        if "tolerance" in ver:
            tol = _num(ver["tolerance"], "verify.tolerance")
            if not 0 < tol <= 1:
                raise SpecError("verify.tolerance must be greater than 0 and at most 1.")
            body["verify"]["tolerance"] = tol
        # Output comparison for hardware float differences; the server validates the values.
        for key in ("mode", "threshold", "atol"):
            if key in ver:
                body["verify"][key] = ver[key] if key == "mode" else _num(ver[key], f"verify.{key}")

    if spec.get("callback_url") is not None:
        url = spec["callback_url"]
        if not isinstance(url, str) or not url.startswith("https://"):
            raise SpecError("'callback_url' must be an https:// URL.")
        body["callback_url"] = url
    return body


def spec_sha256(body):
    """Stable fingerprint of what will be submitted. Client-side only: GCON does not record it yet."""
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()
