"""Minimal HTTP handler helpers shared by the two services."""

from __future__ import annotations

import json
import traceback
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from gsb.protocol import ApiError


class PooledThreadingHTTPServer(ThreadingHTTPServer):
    """Thread-per-connection by default; optionally a bounded worker pool.

    ``workers=0`` keeps the unbounded ThreadingMixIn behaviour (used in the
    Docker deployment where 350 concurrent requests need no cgroup cap). A
    positive value routes connection handling through a reused pool, which
    keeps the task count bounded in PID-capped sandbox/CI containers.
    """

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 512

    def __init__(self, addr: tuple[str, int], handler: type[BaseHTTPRequestHandler],
                 app: Any = None, workers: int = 0):
        super().__init__(addr, handler)
        self.app = app
        self.workers = int(workers or 0)
        self._pool: Optional[ThreadPoolExecutor] = (
            ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="http-worker")
            if self.workers > 0 else None
        )

    def process_request(self, request, client_address) -> None:  # type: ignore[override]
        if self._pool is None:
            super().process_request(request, client_address)
        else:
            self._pool.submit(self.process_request_thread, request, client_address)

    def server_close(self) -> None:
        try:
            if self._pool is not None:
                self._pool.shutdown(wait=False, cancel_futures=True)
        except Exception:
            pass
        super().server_close()


class JsonHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "GSB/1.0"

    # The app server attaches an ``app`` object with a ``stats`` counter.
    app: Any = None

    def log_message(self, fmt: str, *args: Any) -> None:  # quiet by default
        import os

        if os.environ.get("GSB_HTTP_LOG") == "1":
            super().log_message(fmt, *args)

    # ------------------------------------------------------------- replies
    def _note(self, status: int) -> None:
        stats = getattr(self.app, "stats", None)
        if stats is not None:
            stats.note_response(status)

    def send_json(self, status: int, payload: Any, headers: Optional[Dict[str, str]] = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            self.send_header(k, str(v))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
        self._note(status)

    def send_bytes(
        self,
        status: int,
        body: bytes,
        content_type: str = "application/octet-stream",
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, str(v))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
        self._note(status)

    def send_file_stream(self, status: int, fh, headers: Dict[str, str], chunk: int = 64 * 1024) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/octet-stream")
        # Caller must supply Content-Length.
        for k, v in headers.items():
            self.send_header(k, str(v))
        self.end_headers()
        try:
            if self.command != "HEAD":
                while True:
                    chunk_data = fh.read(chunk)
                    if not chunk_data:
                        break
                    self.wfile.write(chunk_data)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            fh.close()
        self._note(status)

    def send_error_api(self, exc: ApiError) -> None:
        self.send_json(exc.status, exc.to_payload())

    def send_internal_error(self, exc: BaseException) -> None:
        traceback.print_exc()
        self.send_json(500, {"error": "internal_error", "message": str(exc)})

    # ------------------------------------------------------------- parsing
    @property
    def parsed(self):
        # ``self.path`` is the raw request target set by BaseHTTPRequestHandler.
        return urlparse(self.path)

    @property
    def route_path(self) -> str:
        """Path component of the request target (query string stripped)."""
        return self.parsed.path

    def query(self) -> Dict[str, str]:
        qs = parse_qs(self.parsed.query, keep_blank_values=True)
        return {k: v[0] for k, v in qs.items()}

    def read_body(self, max_bytes: int) -> bytes:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length < 0:
            raise ApiError(422, "bad_request", "negative Content-Length")
        if length > max_bytes:
            raise ApiError(
                422,
                "body_too_large",
                f"request body exceeds {max_bytes} bytes",
                size=length,
                limit=max_bytes,
            )
        if length == 0:
            return b""
        return self.rfile.read(length)

    def read_json(self, max_bytes: int = 2 * 1024 * 1024) -> Dict[str, Any]:
        raw = self.read_body(max_bytes)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ApiError(422, "bad_json", f"invalid JSON body: {exc}")
        if not isinstance(data, dict):
            raise ApiError(422, "bad_json", "JSON body must be an object")
        return data

    def bearer_token(self) -> Optional[str]:
        return self.headers.get("X-Internal-Token") or None

    def require_internal_token(self, expected: str) -> None:
        provided = self.bearer_token()
        if not expected or provided != expected:
            raise ApiError(401, "unauthorized", "missing or invalid internal token")
