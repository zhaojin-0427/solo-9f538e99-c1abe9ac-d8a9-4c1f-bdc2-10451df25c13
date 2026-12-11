"""Shared constants and small helpers used by both services."""

from __future__ import annotations

import base64
import hashlib
import json
import time
import urllib.error
import urllib.request
from typing import Any, Optional, Tuple

# ---- Task contract limits -------------------------------------------------
KEY_MIN_BYTES = 1
KEY_MAX_BYTES = 128
VALUE_MIN_BYTES = 1
VALUE_MAX_BYTES = 256 * 1024          # 256 KiB
VOLUME_LIMIT_BYTES = 24 * 1024 * 1024  # 24 MiB
RSS_LIMIT_BYTES = 64 * 1024 * 1024     # 64 MiB

NODE_IDS = (0, 1, 2, 3)
POISON_NODE_DEFAULT = 0

LEASE_TTL_MIN_MS = 1
LEASE_TTL_MAX_MS = 600_000
LEASE_TTL_DEFAULT_MS = 5_000

MODE_INITIAL = "initial"
MODE_FIXED = "fixed"
MODES = (MODE_INITIAL, MODE_FIXED)

INTERNAL_TOKEN_DEFAULT = "gsb-internal-dev-token"


class ApiError(Exception):
    """An HTTP-facing protocol error with a stable status code."""

    def __init__(self, status: int, error: str, message: str = "", **extra: Any):
        super().__init__(message or error)
        self.status = status
        self.error = error
        self.message = message or error
        self.extra = extra

    def to_payload(self) -> dict[str, Any]:
        payload = {"error": self.error, "message": self.message}
        payload.update(self.extra)
        return payload


def now_ms() -> int:
    return int(time.time() * 1000)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def b64encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def b64decode(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"), validate=True)


def key_byte_len(key: str) -> int:
    return len(key.encode("utf-8"))


def validate_key(key: Any) -> str:
    if not isinstance(key, str):
        raise ApiError(422, "bad_key", "key must be a string")
    n = key_byte_len(key)
    if n < KEY_MIN_BYTES or n > KEY_MAX_BYTES:
        raise ApiError(
            422,
            "bad_key",
            f"key must be {KEY_MIN_BYTES}..{KEY_MAX_BYTES} UTF-8 bytes, got {n}",
            key_bytes=n,
            key_limit=(KEY_MIN_BYTES, KEY_MAX_BYTES),
        )
    if key in (".", "..") or "/" in key or "\x00" in key:
        raise ApiError(422, "bad_key", "key must not contain '/', NUL or '.'/'..'")
    return key


def validate_value_len(size: int) -> None:
    if size < VALUE_MIN_BYTES or size > VALUE_MAX_BYTES:
        raise ApiError(
            422,
            "bad_value",
            f"object size must be {VALUE_MIN_BYTES}..{VALUE_MAX_BYTES} bytes, got {size}",
            size=size,
            value_limit=(VALUE_MIN_BYTES, VALUE_MAX_BYTES),
        )


def validate_digest(data: bytes, expected: Optional[str]) -> Optional[str]:
    """Return the actual sha256; raise 422 on a supplied mismatch."""
    actual = sha256_hex(data)
    if expected is not None:
        if not isinstance(expected, str) or len(expected) != 64:
            raise ApiError(422, "bad_digest", "X-SHA256 must be 64 hex characters")
        if expected.lower() != actual:
            raise ApiError(
                422,
                "digest_mismatch",
                "supplied SHA-256 does not match object bytes",
                expected_sha256=expected.lower(),
                actual_sha256=actual,
            )
    return actual


def parse_int(value: Any, name: str, minimum: int, maximum: int, default: Optional[int] = None) -> int:
    if value is None:
        if default is not None:
            return default
        raise ApiError(422, "bad_parameter", f"missing integer parameter '{name}'")
    try:
        if isinstance(value, bool):
            raise ValueError
        iv = int(value)
    except (TypeError, ValueError):
        raise ApiError(422, "bad_parameter", f"parameter '{name}' must be an integer")
    if iv < minimum or iv > maximum:
        raise ApiError(
            422,
            "bad_parameter",
            f"parameter '{name}' must be in [{minimum},{maximum}], got {iv}",
        )
    return iv


# ---------------------------------------------------------------------------
# Service-to-service JSON HTTP client (stdlib only)
# ---------------------------------------------------------------------------

def http_json(
    method: str,
    url: str,
    obj: Any = None,
    token: Optional[str] = None,
    timeout: Optional[float] = 5.0,
    headers: Optional[dict[str, str]] = None,
) -> Tuple[int, Any]:
    """Perform a JSON request. Never raises for HTTP error statuses.

    Network failures return ``(0, {"error": "network_error", ...})`` so callers
    can apply their own policy.
    """
    data: Optional[bytes] = None
    hdrs = {"Accept": "application/json"}
    if obj is not None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if token:
        hdrs["X-Internal-Token"] = token
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            if not body:
                return resp.status, {}
            return resp.status, json.loads(body.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read() or b""
        try:
            return exc.code, json.loads(body.decode("utf-8"))
        except Exception:
            return exc.code, {
                "error": "http_error",
                "status": exc.code,
                "detail": body[:300].decode("utf-8", "replace"),
            }
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        return 0, {"error": "network_error", "detail": str(exc)}
    except Exception as exc:  # defensive: never crash a worker thread
        return 0, {"error": "client_error", "detail": repr(exc)}


def read_proc_rss_kb(pid: Optional[int] = None) -> Optional[int]:
    """Current resident set size in KiB from /proc (Linux)."""
    pid = pid or __import__("os").getpid()
    try:
        with open(f"/proc/{pid}/status", "r", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None
