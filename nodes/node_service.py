"""Node fleet HTTP service (nodes 0..3 cache + reclaim callbacks).

Endpoints
----------
Public/diagnostic:
  GET  /health
  GET  /diagnostics
  GET  /

Node callbacks (internal token):
  POST /node/{node_id}/attach           attach a delegation
  POST /node/{node_id}/cache/put        warm/populate cache
  GET  /node/{node_id}/cache/get        cache read (hit/miss)
  PUT  /node/{node_id}/stage            stage exclusive-write bytes
  POST /node/{node_id}/stage            alias of PUT stage
  POST /node/{node_id}/reclaim          reclaim callback (flush + evict; can hang)
  POST /node/{node_id}/revoke           drop a lease's state

Local admin (driven by the gateway hotfix/rollback/blockage controls):
  POST /admin/mode        {"mode": "initial|fixed"}
  POST /admin/hotfix      release all hung callbacks, mode=fixed
  POST /admin/rollback    mode=initial
  POST /admin/hang        {"node_id", "keys", "hang"}
  POST /admin/suspend     {"node_id", "suspended"}
  POST /admin/invalidate  {"keys": [...]}
"""

from __future__ import annotations

import os
import threading
from typing import Any, Dict, Optional
from urllib.parse import unquote

from gsb.protocol import INTERNAL_TOKEN_DEFAULT, NODE_IDS, ApiError
from gsb.web import JsonHandler, PooledThreadingHTTPServer
from nodes.fleet import NodeFleet


class NodeHandler(JsonHandler):
    server: "NodeHTTPServer"

    @property
    def app(self) -> NodeFleet:  # type: ignore[override]
        return self.server.app

    @property
    def fleet(self) -> NodeFleet:
        return self.server.fleet

    def dispatch(self) -> None:
        try:
            if self.command in ("GET", "HEAD"):
                self.handle_get()
            elif self.command in ("POST", "PUT"):
                self.handle_write()
            else:
                raise ApiError(405, "method_not_allowed", f"method {self.command} not allowed")
        except ApiError as exc:
            try:
                self.send_error_api(exc)
            except (BrokenPipeError, ConnectionResetError):
                pass
        except Exception as exc:  # noqa: BLE001
            try:
                self.send_internal_error(exc)
            except Exception:
                pass

    def do_GET(self) -> None:
        self.dispatch()

    def do_POST(self) -> None:
        self.dispatch()

    def do_PUT(self) -> None:
        self.dispatch()

    def do_HEAD(self) -> None:
        self.dispatch()

    # ------------------------------------------------------------- GET
    def handle_get(self) -> None:
        p = self.route_path
        if p in ("/", "/index"):
            self.send_json(200, {
                "service": "node-fleet",
                "pid": self.fleet.pid,
                "node_ids": list(NODE_IDS),
                "endpoints": [
                    "GET /health", "GET /diagnostics",
                    "GET /node/{id}/cache/get?lease_id=&key=",
                    "POST /node/{id}/reclaim",
                    "POST /admin/hang|hotfix|rollback|suspend|invalidate",
                ],
            })
            return
        if p in ("/health", "/healthz", "/ready"):
            self.send_json(200, self.fleet.health())
            return
        if p in ("/diagnostics", "/admin/diagnostics"):
            self.send_json(200, self.fleet.diagnostics())
            return

        parts = [unquote(x) for x in p.strip("/").split("/")]
        # /node/{nid}/cache/get
        if len(parts) == 4 and parts[0] == "node" and parts[2] == "cache" and parts[3] == "get":
            self.require_internal_token(self.fleet.token or INTERNAL_TOKEN_DEFAULT)
            try:
                nid = int(parts[1])
            except ValueError:
                raise ApiError(422, "bad_node", f"node id must be integer, got {parts[1]!r}")
            q = self.query()
            lease_id = q.get("lease_id", "")
            key = q.get("key", "")
            if not lease_id or not key:
                raise ApiError(422, "bad_parameters", "lease_id and key query params required")
            status, payload = self.fleet.cache_get(nid, lease_id, key)
            self.send_json(status, payload)
            return

        raise ApiError(404, "not_found", f"no route for GET {p}")

    # ------------------------------------------------------------ POST/PUT
    def handle_write(self) -> None:
        p = self.route_path
        parts = [unquote(x) for x in p.strip("/").split("/")]

        # ---- admin endpoints (open: the gateway orchestrates these) ----
        if p == "/admin/mode":
            doc = self.read_json()
            mode = str(doc.get("mode", ""))
            if mode not in ("initial", "fixed"):
                raise ApiError(422, "bad_mode", "mode must be 'initial' or 'fixed'")
            self.fleet.set_mode(mode)
            self.send_json(200, {"ok": True, "mode": self.fleet.mode})
            return

        if p == "/admin/hotfix":
            self.read_body(1 << 20)
            self.send_json(200, self.fleet.hotfix())
            return

        if p == "/admin/rollback":
            self.read_body(1 << 20)
            self.send_json(200, self.fleet.rollback())
            return

        if p == "/admin/hang":
            doc = self.read_json()
            if "node_id" not in doc:
                raise ApiError(422, "bad_node", "node_id required")
            desc = self.fleet.arm_hang(
                int(doc["node_id"]), doc.get("keys"), bool(doc.get("hang", True))
            )
            self.send_json(200, {"ok": True, "node": desc})
            return

        if p == "/admin/suspend":
            doc = self.read_json()
            if "node_id" not in doc or "suspended" not in doc:
                raise ApiError(422, "bad_parameter", "node_id and suspended required")
            desc = self.fleet.suspend(int(doc["node_id"]), bool(doc["suspended"]))
            self.send_json(200, {"ok": True, "node": desc})
            return

        if p == "/admin/invalidate":
            doc = self.read_json()
            result = self.fleet.invalidate(doc.get("keys") or [], doc.get("node_ids"))
            self.send_json(200, result)
            return

        # ---- node callback endpoints (internal token) ----
        if len(parts) >= 2 and parts[0] == "node":
            try:
                nid = int(parts[1])
            except ValueError:
                raise ApiError(422, "bad_node", f"node id must be integer, got {parts[1]!r}")
            self.require_internal_token(self.fleet.token or INTERNAL_TOKEN_DEFAULT)
            action = parts[2] if len(parts) >= 3 else ""

            if action == "attach" and self.command == "POST":
                doc = self.read_json()
                self.send_json(200, self.fleet.attach_lease(nid, doc))
                return

            if action == "cache" and len(parts) == 4 and parts[3] == "put" and self.command == "POST":
                doc = self.read_json(max_bytes=1 << 20)
                result = self.fleet.cache_put(nid, doc)
                if not result.get("ok"):
                    self.send_json(422, result)
                else:
                    self.send_json(200, result)
                return

            if action == "stage" and self.command in ("PUT", "POST"):
                doc = self.read_json(max_bytes=1 << 20)
                result = self.fleet.stage_put(nid, doc)
                status = int(result.get("status", 200)) if not result.get("ok", True) else 200
                self.send_json(status, result)
                return

            if action == "reclaim" and self.command == "POST":
                doc = self.read_json(max_bytes=16 * 1024)
                status, payload = self.fleet.reclaim(nid, doc)
                self.send_json(status, payload)
                return

            if action == "revoke" and self.command == "POST":
                doc = self.read_json()
                self.send_json(200, self.fleet.drop_lease(str(doc.get("lease_id", ""))))
                return

        raise ApiError(404, "not_found", f"no route for {self.command} {p}")


class NodeHTTPServer(PooledThreadingHTTPServer):
    def __init__(self, addr: tuple[str, int], handler: type[NodeHandler],
                 fleet: NodeFleet, workers: int = 0):
        super().__init__(addr, handler, app=fleet, workers=workers)
        self.fleet = fleet


def main() -> None:
    try:
        threading.stack_size(512 * 1024)
    except (ValueError, RuntimeError):
        pass
    host = os.environ.get("NODES_HOST", "0.0.0.0")
    port = int(os.environ.get("NODES_PORT", "8081"))
    gateway_url = os.environ.get("GATEWAY_BASE_URL", "http://gateway:8080")
    token = os.environ.get("INTERNAL_TOKEN", INTERNAL_TOKEN_DEFAULT)
    state_dir = os.environ.get("NODES_STATE_DIR", "/data/nodes")
    fleet = NodeFleet(gateway_base_url=gateway_url, token=token, state_dir=state_dir)
    workers = int(os.environ.get("GSB_SERVER_WORKERS", "0") or "0")
    httpd = NodeHTTPServer((host, port), NodeHandler, fleet, workers=workers)
    print(
        f"[nodes] node-fleet listening on http://{host}:{port} pid={os.getpid()} "
        f"gateway={gateway_url} state={state_dir} workers={workers or 'unbounded'}",
        flush=True,
    )
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
