"""Storage gateway HTTP server (stdlib only).

Primary contract (see README.md for the full specification):

* ``GET/PUT/DELETE /v1/keys/{key}``              raw object bytes + SHA-256 headers
* ``GET/PUT        /v1/objects/{key}``           alias of the above
* ``POST           /v1/objects``                  JSON envelope write
* ``POST           /v1/leases``                   issue ms lease (read=shared/write=exclusive)
* ``GET            /v1/leases/{id}``             lease status
* ``POST           /v1/leases/{id}/renew|revoke|writeback``
* ``POST           /v1/leases/sweep``
* ``GET/PUT        /v1/delegated/{id}/keys/{key}``  node-mediated read / stage
* ``POST           /internal/flush``             node reclaim flush (internal token)
* ``GET            /diagnostics``                read-only diagnostics
* ``POST           /admin/hotfix|rollback|mode|blockage/start|reclaim|suspend-node|cache/invalidate``
"""

from __future__ import annotations

import os
import re
import threading
from typing import Any, Dict, Optional
from urllib.parse import unquote

from gsb.protocol import (
    INTERNAL_TOKEN_DEFAULT,
    VALUE_MAX_BYTES,
    ApiError,
)
from gsb.web import JsonHandler, PooledThreadingHTTPServer
from gateway.engine import GatewayConfig, GatewayEngine, parse_ttl

ROUTE_PARAM = re.compile(r"\{([a-zA-Z_]+)\}")


def compile_route(pattern: str) -> re.Pattern:
    rx = ROUTE_PARAM.sub(lambda m: f"(?P<{m.group(1)}>[^/]+)", pattern)
    return re.compile("^" + rx + "$")


class GatewayHandler(JsonHandler):
    server: "GatewayHTTPServer"

    @property
    def app(self) -> GatewayEngine:  # type: ignore[override]
        return self.server.app

    @property
    def engine(self) -> GatewayEngine:
        return self.server.engine

    # ------------------------------------------------------------- routing
    def match_route(self, patterns: tuple[str, ...]) -> Optional[Dict[str, str]]:
        path = self.route_path
        for pattern in patterns:
            m = compile_route(pattern).match(path)
            if m:
                return {k: unquote(v) for k, v in m.groupdict().items()}
        return None

    def dispatch(self) -> None:
        try:
            if self.command == "GET":
                self.handle_get()
            elif self.command == "PUT":
                self.handle_put()
            elif self.command == "POST":
                self.handle_post()
            elif self.command == "DELETE":
                self.handle_delete()
            elif self.command == "HEAD":
                self.handle_head()
            else:
                raise ApiError(405, "method_not_allowed", f"method {self.command} not allowed")
        except ApiError as exc:
            try:
                self.send_error_api(exc)
            except (BrokenPipeError, ConnectionResetError):
                pass
        except Exception as exc:  # noqa: BLE001 - boundary of the HTTP process
            try:
                self.send_internal_error(exc)
            except Exception:
                pass

    def do_GET(self) -> None:
        self.dispatch()

    def do_PUT(self) -> None:
        self.dispatch()

    def do_POST(self) -> None:
        self.dispatch()

    def do_DELETE(self) -> None:
        self.dispatch()

    def do_HEAD(self) -> None:
        self.dispatch()

    # ------------------------------------------------------------- helpers
    def _digest_header(self) -> Optional[str]:
        q = self.query()
        return self.headers.get("X-SHA256") or q.get("sha256") or q.get("digest")

    def _read_object_body(self) -> tuple[bytes, Optional[str]]:
        ctype = self.headers.get("Content-Type", "")
        expected = self._digest_header()
        if "application/json" in ctype.lower():
            doc = self.read_json(max_bytes=VALUE_MAX_BYTES + 64 * 1024)
            key = doc.get("key")
            if not isinstance(key, str):
                raise ApiError(422, "bad_key", "JSON envelope requires string 'key'")
            if "data_b64" in doc:
                from gsb.protocol import b64decode

                try:
                    data = b64decode(str(doc["data_b64"]))
                except Exception as exc:
                    raise ApiError(422, "bad_data", f"data_b64 is not valid base64: {exc}")
            elif "data" in doc:
                from gsb.protocol import b64decode

                try:
                    data = b64decode(str(doc["data"]))
                except Exception as exc:
                    raise ApiError(422, "bad_data", f"data is not valid base64: {exc}")
            elif "value" in doc:
                data = str(doc["value"]).encode("utf-8")
            else:
                raise ApiError(422, "bad_data", "JSON envelope needs data_b64/data/value")
            expected = doc.get("sha256") or expected
            return data, (expected if isinstance(expected, str) else None)
        data = self.read_body(VALUE_MAX_BYTES)
        return data, expected

    def _key_headers(self, key: str, rec: Dict[str, Any], extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = {
            "X-Version": str(rec.get("version", "")),
            "X-Version-No": str(rec.get("version_no", "")),
            "X-SHA256": str(rec.get("sha256", "")),
            "X-Size": str(rec.get("size", "")),
        }
        try:
            key.encode("latin-1")
            headers["X-Key"] = key
        except UnicodeEncodeError:
            headers["X-Key-Hex"] = key.encode("utf-8").hex()
        if extra:
            headers.update(extra)
        return headers

    # ---------------------------------------------------------------- GET
    def handle_head(self) -> None:
        # Treat HEAD like GET for object routes but bodies are suppressed by helper.
        self.handle_get()

    def handle_get(self) -> None:
        p = self.route_path
        q = self.query()

        if p in ("/", "/index", "/api"):
            self.send_json(200, {
                "service": "storage-gateway",
                "version": "1.0.0",
                "endpoints": [
                    "GET /health", "GET /diagnostics",
                    "GET/PUT/DELETE /v1/keys/{key}",
                    "POST /v1/leases", "GET /v1/leases/{id}",
                    "POST /v1/leases/{id}/renew|revoke|writeback",
                    "GET/PUT /v1/delegated/{lease_id}/keys/{key}",
                    "POST /admin/hotfix", "POST /admin/rollback",
                    "POST /admin/blockage/start", "POST /admin/reclaim",
                ],
            })
            return

        if p in ("/health", "/healthz", "/ready", "/livez"):
            self.send_json(200, {
                "ok": True, "service": "storage-gateway",
                "pid": self.engine.pid, "mode": self.engine.mode,
                "time_ms": __import__("gsb.protocol", fromlist=["now_ms"]).now_ms(),
            })
            return

        if p in ("/diagnostics", "/admin/diagnostics", "/api/diagnostics", "/api/v1/diagnostics", "/status"):
            self.send_json(200, self.engine.diagnostics())
            return

        m = self.match_route(("/v1/keys/{key}", "/v1/objects/{key}", "/api/keys/{key}"))
        if m:
            key = m["key"]
            from gsb.protocol import validate_key
            validate_key(key)
            # Data plane is gated AFTER parameter validation so 422s survive a stall.
            self.engine.data_gate()
            want_json = q.get("format") == "json" or "application/json" in self.headers.get("Accept", "").lower()
            if want_json:
                data, rec, source = self.engine.get_object(key)
                self.send_json(200, {
                    "key": key, "version": rec["version"], "version_no": rec["version_no"],
                    "sha256": rec["sha256"], "size": rec["size"],
                    "source": source, "data_b64": __import__("gsb.protocol", fromlist=["b64encode"]).b64encode(data),
                }, headers=self._key_headers(key, rec))
            else:
                fh, rec = self.engine.stream_object(key)
                headers = self._key_headers(key, rec, {"Content-Length": str(rec["size"]), "X-Served-From": "gateway-volume"})
                self.send_file_stream(200, fh, headers)
            return

        m = self.match_route(("/v1/delegated/{lease_id}/keys/{key}", "/v1/delegations/{lease_id}/keys/{key}"))
        if m:
            self.engine.data_gate()
            data, headers = self.engine.delegated_read(m["lease_id"], m["key"])
            headers["Content-Length"] = str(len(data))
            self.send_bytes(200, data, headers=headers)
            return

        if p == "/v1/leases/sweep" or p == "/v1/delegations/sweep":
            expired = self.engine.sweep()
            self.send_json(200, {"swept": [l.describe() for l in expired], "count": len(expired)})
            return

        m = self.match_route(("/v1/leases/{lease_id}", "/v1/delegations/{lease_id}"))
        if m:
            lease = self.engine.leases.get(m["lease_id"])
            if lease is None:
                raise ApiError(409, "unknown_lease", f"unknown lease {m['lease_id']} (recovery/fencing)")
            self.send_json(200, lease.describe())
            return

        raise ApiError(404, "not_found", f"no route for {self.command} {p}")

    # ---------------------------------------------------------------- PUT
    def handle_put(self) -> None:
        p = self.route_path
        m = self.match_route(("/v1/keys/{key}", "/v1/objects/{key}", "/api/keys/{key}"))
        if m:
            key = m["key"]
            data, expected = self._read_object_body()
            # Validation BEFORE the blockage gate so bad params/digests are 422
            # even while the initial-mode callback stall is active.
            from gsb.protocol import validate_digest, validate_key, validate_value_len
            validate_key(key)
            validate_value_len(len(data))
            digest = validate_digest(data, expected)
            self.engine.data_gate()
            rec, invalidations = self.engine.put_object(key, data, digest)
            self.send_json(201, {
                "ok": True, "key": key, **rec,
                "committed": True,
                "cache_invalidated": [{"status": r["status"]} for r in invalidations],
            }, headers=self._key_headers(key, rec, {"X-Commit": "direct"}))
            return

        m = self.match_route(("/v1/delegated/{lease_id}/keys/{key}", "/v1/delegations/{lease_id}/keys/{key}"))
        if m:
            data, expected = self._read_object_body()
            from gsb.protocol import validate_digest, validate_key, validate_value_len
            validate_key(m["key"])
            validate_value_len(len(data))
            digest = validate_digest(data, expected)
            self.engine.data_gate()
            result = self.engine.delegated_stage(m["lease_id"], m["key"], data, digest)
            self.send_json(200, result)
            return

        raise ApiError(404, "not_found", f"no route for PUT {p}")

    # --------------------------------------------------------------- POST
    def handle_post(self) -> None:
        p = self.route_path

        if p in ("/v1/leases/sweep", "/v1/delegations/sweep"):
            self.read_body(1 << 20)
            expired = self.engine.sweep()
            self.send_json(200, {"swept": [l.describe() for l in expired], "count": len(expired)})
            return

        if p in ("/v1/leases", "/v1/delegations", "/api/leases"):
            doc = self.read_json()
            keys = doc.get("keys")
            mode = doc.get("mode", "read")
            ttl_ms = parse_ttl(doc.get("ttl_ms"))
            node_id = doc.get("node_id")
            if node_id is not None:
                try:
                    node_id = int(node_id)
                except (TypeError, ValueError):
                    raise ApiError(422, "bad_node", "node_id must be an integer 0..3")
            self.engine.data_gate()
            lease = self.engine.create_lease(
                keys=keys if isinstance(keys, list) else [],
                mode=str(mode),
                ttl_ms=ttl_ms,
                node_id=node_id,
                client=str(doc.get("client", "")),
            )
            self.send_json(201, {"ok": True, "lease": lease.describe()}, headers={"Location": f"/v1/leases/{lease.lease_id}"})
            return

        if p == "/v1/objects":
            doc = self.read_json(max_bytes=VALUE_MAX_BYTES + 64 * 1024)
            key = doc.get("key")
            if not isinstance(key, str):
                raise ApiError(422, "bad_key", "JSON envelope requires string 'key'")
            if "data_b64" in doc:
                from gsb.protocol import b64decode
                try:
                    data = b64decode(str(doc["data_b64"]))
                except Exception as exc:
                    raise ApiError(422, "bad_data", f"data_b64 invalid: {exc}")
            elif "data" in doc:
                from gsb.protocol import b64decode
                try:
                    data = b64decode(str(doc["data"]))
                except Exception as exc:
                    raise ApiError(422, "bad_data", f"data invalid: {exc}")
            elif "value" in doc:
                data = str(doc["value"]).encode("utf-8")
            else:
                raise ApiError(422, "bad_data", "JSON envelope needs data_b64/data/value")
            expected = doc.get("sha256")
            from gsb.protocol import validate_digest, validate_key, validate_value_len
            validate_key(key)
            validate_value_len(len(data))
            digest = validate_digest(data, expected if isinstance(expected, str) else None)
            self.engine.data_gate()
            rec, invalidations = self.engine.put_object(key, data, digest)
            self.send_json(201, {"ok": True, "key": key, **rec, "committed": True,
                                 "cache_invalidated": [{"status": r["status"]} for r in invalidations]},
                           headers=self._key_headers(key, rec))
            return

        # POST on a key path is a write alias (e.g. POST /v1/keys/{key})
        m = self.match_route(("/v1/keys/{key}", "/v1/objects/{key}", "/api/keys/{key}"))
        if m:
            self.handle_put()
            return

        m = self.match_route(("/v1/leases/{lease_id}/renew", "/v1/delegations/{lease_id}/renew"))
        if m:
            doc = self.read_json() if self.headers.get("Content-Length", "0") != "0" else {}
            lease = self.engine.renew_lease(m["lease_id"], doc.get("ttl_ms"))
            self.send_json(200, {"ok": True, "lease": lease.describe()})
            return

        m = self.match_route(("/v1/leases/{lease_id}/revoke", "/v1/delegations/{lease_id}/revoke"))
        if m:
            lease = self.engine.revoke_lease(m["lease_id"])
            self.send_json(200, {"ok": True, "lease": lease.describe()})
            return

        m = self.match_route(("/v1/leases/{lease_id}/writeback", "/v1/delegations/{lease_id}/writeback",
                              "/v1/leases/{lease_id}/commit", "/v1/delegations/{lease_id}/commit"))
        if m:
            result = self.engine.writeback_lease(m["lease_id"])
            self.send_json(200, {"ok": True, "writeback": result})
            return

        if p == "/internal/flush":
            self.require_internal_token(self.engine.cfg.token or INTERNAL_TOKEN_DEFAULT)
            doc = self.read_json(max_bytes=VALUE_MAX_BYTES + 256 * 1024)
            result = self.engine.internal_flush(doc)
            self.send_json(200, result)
            return

        if p == "/admin/mode":
            doc = self.read_json()
            mode = doc.get("mode")
            result = self.engine.set_mode(str(mode))
            self.send_json(200, {"ok": True, **result})
            return

        if p == "/admin/hotfix":
            self.read_body(1 << 20)
            result = self.engine.hotfix()
            self.send_json(200, result)
            return

        if p == "/admin/rollback":
            doc = self.read_json() if self.headers.get("Content-Length", "0") != "0" else {}
            result = self.engine.rollback(
                node_id=int(doc.get("node_id", 0)),
                keys=doc.get("keys"),
                lease_ids=doc.get("lease_ids"),
            )
            self.send_json(200, result)
            return

        if p == "/admin/blockage/start":
            doc = self.read_json()
            desc = self.engine.start_blockage(
                node_id=int(doc.get("node_id", 0)),
                keys=doc.get("keys"),
                lease_ids=doc.get("lease_ids"),
            )
            self.send_json(201, {"ok": True, "blockage": desc})
            return

        if p == "/admin/reclaim":
            doc = self.read_json()
            if "node_id" not in doc:
                raise ApiError(422, "bad_node", "node_id required")
            result = self.engine.reclaim_node(
                node_id=int(doc["node_id"]),
                lease_ids=doc.get("lease_ids"),
                keys=doc.get("keys"),
                reason=str(doc.get("reason", "admin-reclaim")),
                callback_id=doc.get("callback_id"),
            )
            self.send_json(200, {"ok": True, "reclaim": result})
            return

        if p == "/admin/suspend-node":
            doc = self.read_json()
            if "node_id" not in doc or "suspended" not in doc:
                raise ApiError(422, "bad_parameter", "node_id and suspended required")
            result = self.engine.suspend_node(int(doc["node_id"]), bool(doc["suspended"]))
            node_desc = result.get("node", result) if isinstance(result, dict) else result
            self.send_json(200, {"ok": True, "node": node_desc})
            return

        if p == "/admin/cache/invalidate":
            doc = self.read_json()
            result = self.engine.invalidate_caches(doc.get("keys") or [])
            self.send_json(200, {"ok": True, "invalidation": result})
            return

        raise ApiError(404, "not_found", f"no route for POST {p}")

    # -------------------------------------------------------------- DELETE
    def handle_delete(self) -> None:
        m = self.match_route(("/v1/keys/{key}", "/v1/objects/{key}", "/api/keys/{key}"))
        if m:
            key = m["key"]
            from gsb.protocol import validate_key
            validate_key(key)
            self.engine.data_gate()
            existed = self.engine.delete_object(key)
            if not existed:
                raise ApiError(404, "not_found", f"key {key!r} does not exist", key=key)
            self.send_json(200, {"ok": True, "deleted": key})
            return
        raise ApiError(404, "not_found", f"no route for DELETE {self.route_path}")


class GatewayHTTPServer(PooledThreadingHTTPServer):
    def __init__(self, addr: tuple[str, int], handler: type[GatewayHandler],
                 engine: GatewayEngine, workers: int = 0):
        super().__init__(addr, handler, app=engine, workers=workers)
        self.engine = engine


def main() -> None:
    try:
        threading.stack_size(512 * 1024)
    except (ValueError, RuntimeError):
        pass
    cfg = GatewayConfig()
    engine = GatewayEngine(cfg)
    workers = int(os.environ.get("GSB_SERVER_WORKERS", "0") or "0")
    httpd = GatewayHTTPServer((cfg.host, cfg.port), GatewayHandler, engine, workers=workers)
    print(
        f"[gateway] storage gateway listening on http://{cfg.host}:{cfg.port} "
        f"pid={os.getpid()} mode={engine.mode} volume={cfg.volume_dir} "
        f"nodes={cfg.nodes_base_url} workers={workers or 'unbounded'}",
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
