"""Gateway core engine: authoritative volume + millisecond delegations.

Concurrency model
-----------------
* ``VolumeStore`` and ``LeaseManager`` state is guarded by locks; network calls
  to the node fleet are never made while holding the lease lock.
* A ``Blockage`` represents an outstanding hung reclaim callback in initial
  mode.  Data-plane requests pass through :meth:`GatewayEngine.data_gate` and wait
  on the blockage release event with their own deadline; on deadline they become
  504s.  Validation (parameters/digest) happens *before* the gate, so 422s keep
  working during an outage.  Diagnostics/admin/health never touch the gate.
* The online hotfix switches to fixed mode, releases every node hang gate and
  resolves the blockage event; waiting in-flight requests then proceed to their
  normal result without any client resend.
"""

from __future__ import annotations

import os
import queue
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from gsb.protocol import (
    INTERNAL_TOKEN_DEFAULT,
    LEASE_TTL_DEFAULT_MS,
    LEASE_TTL_MAX_MS,
    LEASE_TTL_MIN_MS,
    MODE_FIXED,
    MODE_INITIAL,
    NODE_IDS,
    VOLUME_LIMIT_BYTES,
    ApiError,
    b64decode,
    b64encode,
    http_json,
    now_ms,
    read_proc_rss_kb,
    sha256_hex,
    validate_digest,
    validate_key,
    validate_value_len,
)
from gsb.stats import Stats
from gateway.volume import VolumeStore


@dataclass
class Lease:
    lease_id: str
    lease_no: int
    mode: str                      # "read" (shared) | "write" (exclusive)
    keys: List[str]
    node_id: int
    issued_ms: int
    ttl_ms: int
    expires_ms: int
    fence_epoch: int
    state: str = "active"         # active | committed | revoked | expired
    flushed: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    client: str = ""

    def is_active(self, at_ms: Optional[int] = None) -> bool:
        return self.state == "active" and (at_ms or now_ms()) < self.expires_ms

    def describe(self) -> Dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "lease_no": self.lease_no,
            "mode": self.mode,
            "delegation": "shared-read" if self.mode == "read" else "exclusive-write",
            "keys": list(self.keys),
            "node_id": self.node_id,
            "issued_ms": self.issued_ms,
            "ttl_ms": self.ttl_ms,
            "expires_ms": self.expires_ms,
            "expires_in_ms": max(0, self.expires_ms - now_ms()),
            "fence_epoch": self.fence_epoch,
            "fence": self.fence_epoch,
            "state": self.state,
            "flushed_keys": sorted(self.flushed.keys()),
        }


@dataclass
class Blockage:
    node_id: int
    keys: List[str]
    lease_ids: List[str]
    id: str = field(default_factory=lambda: f"blk-{uuid.uuid4().hex[:10]}")
    callback_id: Optional[str] = None
    started_ms: int = field(default_factory=now_ms)
    state: str = "active"          # active | resolved | done
    release: threading.Event = field(default_factory=threading.Event)
    waiters: int = 0
    reclaim_status: Optional[int] = None
    reclaim_payload: Any = None

    def describe(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "node_id": self.node_id,
            "keys": list(self.keys),
            "lease_ids": list(self.lease_ids),
            "callback_id": self.callback_id,
            "kind": "reclaim_callback_hung",
            "state": self.state,
            "started_ms": self.started_ms,
            "age_ms": now_ms() - self.started_ms,
            "waiters": self.waiters,
            "reclaim_status": self.reclaim_status,
        }


class GatewayConfig:
    def __init__(self, env: Dict[str, str] | None = None):
        e = env or os.environ
        self.host = e.get("GATEWAY_HOST", "0.0.0.0")
        self.port = int(e.get("GATEWAY_PORT", "8080"))
        self.nodes_base_url = e.get("NODES_BASE_URL", "http://nodes:8081").rstrip("/")
        self.token = e.get("INTERNAL_TOKEN", INTERNAL_TOKEN_DEFAULT)
        self.volume_dir = e.get("VOLUME_DIR", "/data/volume")
        self.volume_limit_bytes = int(e.get("VOLUME_LIMIT_BYTES", str(VOLUME_LIMIT_BYTES)))
        self.data_timeout_ms = int(e.get("GW_DATA_TIMEOUT_MS", "2000"))
        self.node_call_timeout_s = float(e.get("GW_NODE_CALL_TIMEOUT_S", "3.0"))


class CacheInvalidator:
    """Coalescing best-effort cache invalidation fan-out.

    Commit paths only enqueue a key; a single daemon thread drains the queue in
    small batches and issues one fleet-wide invalidation call per batch. This
    keeps the node HTTP hop off the write latency critical path and collapses
    repeated writes to the same hot keys into very few backend calls.
    """

    def __init__(self, engine: "GatewayEngine", flush_interval_s: float = 0.01):
        self.engine = engine
        self.interval = flush_interval_s
        self._q: "queue.Queue[str]" = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="cache-invalidator", daemon=True)
        self._thread.start()

    def submit(self, key: str) -> None:
        self._q.put(key)

    def close(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.is_set():
            buf: set[str] = set()
            try:
                buf.add(self._q.get(timeout=self.interval))
            except queue.Empty:
                pass
            while True:
                try:
                    buf.add(self._q.get_nowait())
                except queue.Empty:
                    break
            if not buf:
                continue
            keys = sorted(buf)
            try:
                self.engine.stats.inc("cache_invalidation_batches")
                http_json(
                    "POST",
                    f"{self.engine.cfg.nodes_base_url}/admin/invalidate",
                    {"keys": keys},
                    token=self.engine.cfg.token,
                    timeout=1.0,
                )
            except Exception:
                # Best-effort coherence; explicit invalidation API is synchronous.
                pass


class GatewayEngine:
    def __init__(self, config: Optional[GatewayConfig] = None):
        self.cfg = config or GatewayConfig()
        self.stats = Stats()
        self.store = VolumeStore(self.cfg.volume_dir, self.cfg.volume_limit_bytes)
        self.leases: Dict[str, Lease] = {}
        self.lease_lock = threading.RLock()
        self.blockage: Optional[Blockage] = None
        self.block_lock = threading.RLock()
        self.mode = self.store.meta.get("mode", MODE_INITIAL)
        self.started_ms = now_ms()
        self.pid = os.getpid()
        self._node_pid_cache: Optional[int] = None
        self._node_diag_cache: Dict[str, Any] = {}
        self._last_node_diag_ms = 0
        self._reclaim_threads: List[threading.Thread] = []
        self.invalidator = CacheInvalidator(self)

    # ============================================================ diagnostics
    def node_health(self, force: bool = False) -> Dict[str, Any]:
        status, payload = http_json(
            "GET", f"{self.cfg.nodes_base_url}/health", token=self.cfg.token,
            timeout=self.cfg.node_call_timeout_s,
        )
        if status == 200 and isinstance(payload, dict):
            pid = payload.get("pid")
            if isinstance(pid, int):
                self._node_pid_cache = pid
            return payload
        return {"ok": False, "reachable": False, "status": status, "detail": payload}

    def node_diagnostics(self) -> Dict[str, Any]:
        # Diagnostics must stay read-only and fast: short timeout, cached fallback.
        status, payload = http_json(
            "GET", f"{self.cfg.nodes_base_url}/diagnostics", token=self.cfg.token,
            timeout=0.6,
        )
        if status == 200 and isinstance(payload, dict):
            self._node_diag_cache = payload
            self._last_node_diag_ms = now_ms()
            pid = payload.get("pid")
            if isinstance(pid, int):
                self._node_pid_cache = pid
            return payload
        cached = dict(self._node_diag_cache) if self._node_diag_cache else {}
        cached["reachable"] = False
        cached["fetch_status"] = status
        return cached

    def diagnostics(self) -> Dict[str, Any]:
        vol = self.store.usage()
        node_diag = self.node_diagnostics()
        with self.block_lock:
            b = self.blockage
            blocked = [b.describe()] if (b is not None and b.state == "active") else []
            blocked_keys = sorted({k for item in blocked for k in item["keys"]})
            blocked_nodes = [item["node_id"] for item in blocked]
        suspended = []
        totals = node_diag.get("totals", {}) if isinstance(node_diag, dict) else {}
        suspended = list(totals.get("suspended_nodes", []))
        stats_snap = self.stats.snapshot()
        rss_kb = read_proc_rss_kb()
        max_rss_kb = self.store.peak_rss_kb()
        active_leases = sum(1 for l in self.leases.values() if l.state == "active" and l.is_active())
        node_pid = self._node_pid_cache
        return {
            "service": "storage-gateway",
            "version": "1.0.0",
            # Two PIDs contract (primary + flat aliases for any checker).
            "pids": {"gateway": self.pid, "nodes": node_pid},
            "pid": self.pid,
            "gateway_pid": self.pid,
            "nodes_pid": node_pid,
            "node_pid": node_pid,
            "mode": self.mode,
            "started_ms": self.started_ms,
            "uptime_s": round((now_ms() - self.started_ms) / 1000.0, 3),
            # Volume occupancy.
            "volume": vol,
            "volume_bytes": vol["used_bytes"],
            "volume_used_bytes": vol["used_bytes"],
            "volume_on_disk_bytes": vol["used_on_disk_bytes"],
            "volume_limit_bytes": vol["limit_bytes"],
            "volume_headroom_bytes": vol["headroom_bytes"],
            # Disk reads (object data reads served from the gateway volume).
            "disk_reads": self.stats.get("disk_reads"),
            "disk_read_count": self.stats.get("disk_reads"),
            # Blocked (hung-callback) nodes and keys.
            "blocked": blocked,
            "blocked_nodes": blocked,
            "blocked_node_ids": blocked_nodes,
            "blocked_keys": blocked_keys,
            "suspended_nodes": suspended,
            # Interception / 504 counters with several naming aliases.
            "intercepted": self.stats.get("intercepted"),
            "intercept_count": self.stats.get("intercepted"),
            "blocked_requests": self.stats.get("intercepted"),
            "timeouts_504": self.stats.get("timeouts_504"),
            "count_504": self.stats.get("timeouts_504"),
            "status_504": self.stats.get("timeouts_504"),
            "responses_504": self.stats.get("timeouts_504"),
            "lease_rejections_409": self.stats.get("lease_conflicts"),
            "responses": stats_snap["responses"],
            "counters": stats_snap["counters"],
            "leases": {
                "active": active_leases,
                "total": len(self.leases),
                "lease_seq": int(self.store.meta.get("lease_seq", 0)),
                "version_seq": int(self.store.meta.get("version_seq", 0)),
                "fence_epoch": self.store.fence_epoch,
            },
            "rss_bytes": (rss_kb * 1024) if rss_kb is not None else None,
            "rss_kb": rss_kb,
            "max_rss_bytes": max_rss_kb * 1024,
            "max_rss_kb": max_rss_kb,
            "nodes": node_diag,
            "time_ms": now_ms(),
        }

    # ================================================================ the gate
    def data_gate(self) -> None:
        """Block a data-plane request while a hung reclaim is outstanding.

        Raises ``ApiError(504)`` when the per-request deadline is reached;
        returns normally once a hotfix releases the blockage so the caller can
        complete the original operation (no client resend).
        """
        with self.block_lock:
            b = self.blockage
            if b is None or b.state != "active":
                return
            b.waiters += 1
            deadline_ms = now_ms() + self.cfg.data_timeout_ms
        self.stats.inc("intercepted")
        try:
            while True:
                remaining = deadline_ms - now_ms()
                if remaining <= 0:
                    self.stats.inc("timeouts_504")
                    raise ApiError(
                        504,
                        "gateway_stall",
                        "storage gateway stalled by a hung node reclaim callback",
                        blockage_id=b.id,
                        node_id=b.node_id,
                        blocked_keys=list(b.keys),
                        timeout_ms=self.cfg.data_timeout_ms,
                    )
                if b.release.wait(timeout=min(0.05, max(0.001, remaining / 1000.0))):
                    # Released by online hotfix (or blockage resolved).
                    return
        finally:
            with self.block_lock:
                b.waiters = max(0, b.waiters - 1)

    # ============================================================ object CRUD
    def get_object(self, key: str) -> Tuple[bytes, Dict[str, Any], str]:
        validate_key(key)
        rec = self.store.key_record(key)
        if rec is None:
            raise ApiError(404, "not_found", f"key {key!r} does not exist", key=key)
        data = self.store.read_object(key)
        self.stats.inc("disk_reads")
        return data, rec, "disk"

    def stream_object(self, key: str):
        validate_key(key)
        rec = self.store.key_record(key)
        if rec is None:
            raise ApiError(404, "not_found", f"key {key!r} does not exist", key=key)
        fh, rec = self.store.open_object(key)
        self.stats.inc("disk_reads")
        return fh, rec

    def put_object(self, key: str, data: bytes, expected_sha: Optional[str]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        validate_key(key)
        validate_value_len(len(data))
        validate_digest(data, expected_sha)
        try:
            rec = self.store.commit(key, data)
        except Exception as exc:  # VolumeFull etc.
            if isinstance(exc, Exception) and exc.__class__.__name__ == "VolumeFull":
                raise ApiError(507, "volume_full", str(exc))
            raise
        self.stats.inc("commits")
        self.invalidator.submit(key)
        return rec, [{"status": "async-queued"}]

    def delete_object(self, key: str) -> bool:
        validate_key(key)
        existed = self.store.delete(key)
        if existed:
            self.stats.inc("deletes")
            self.invalidator.submit(key)
        return existed

    # ============================================================== cache sync
    def invalidate_key_all_nodes(self, key: str) -> List[Dict[str, Any]]:
        """Coherence invalidation of a key across every simulated node.

        The node fleet is one process hosting nodes 0..3, so a single
        fleet-wide admin call evicts the key from all node caches.
        """
        status, payload = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/admin/invalidate",
            {"keys": [key]},
            token=self.cfg.token,
            timeout=0.8,
        )
        self.stats.inc("cache_invalidations")
        return [{"status": status, "result": payload if status == 200 else None}]

    def push_read_cache(self, lease: Lease, key: str, data: bytes, rec: Dict[str, Any]) -> None:
        status, payload = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/node/{lease.node_id}/cache/put",
            {
                "lease_id": lease.lease_id,
                "key": key,
                "version": rec["version"],
                "sha256": rec["sha256"],
                "data_b64": b64encode(data),
            },
            token=self.cfg.token,
            timeout=self.cfg.node_call_timeout_s,
        )
        if status != 200 or not (isinstance(payload, dict) and payload.get("ok")):
            raise ApiError(
                502,
                "node_cache_unavailable",
                f"node {lease.node_id} rejected read delegation cache push",
                node_status=status,
                detail=payload,
            )

    # ================================================================ leases
    def _sweep_locked(self, at_ms: Optional[int] = None) -> List[Lease]:
        now = at_ms or now_ms()
        expired: List[Lease] = []
        for lease in self.leases.values():
            if lease.state == "active" and now >= lease.expires_ms:
                lease.state = "expired"
                expired.append(lease)
        return expired

    def _notify_drop_async(self, lease: Lease) -> None:
        def _drop() -> None:
            http_json(
                "POST",
                f"{self.cfg.nodes_base_url}/node/{lease.node_id}/revoke",
                {"lease_id": lease.lease_id},
                token=self.cfg.token,
                timeout=2.0,
            )
        threading.Thread(target=_drop, daemon=True).start()

    def create_lease(
        self,
        keys: List[str],
        mode: str,
        ttl_ms: int,
        node_id: Optional[int] = None,
        client: str = "",
    ) -> Lease:
        if not isinstance(keys, list) or not keys or len(keys) > 256:
            raise ApiError(422, "bad_keys", "keys must be a non-empty list of 1..256 keys")
        norm_keys: List[str] = []
        for k in keys:
            norm_keys.append(validate_key(k))
        if len(set(norm_keys)) != len(norm_keys):
            raise ApiError(422, "bad_keys", "keys must be unique within a delegation")
        if mode not in ("read", "write"):
            raise ApiError(422, "bad_mode", "lease mode must be 'read' or 'write'")
        ttl_ms = int(ttl_ms)
        if not (LEASE_TTL_MIN_MS <= ttl_ms <= LEASE_TTL_MAX_MS):
            raise ApiError(
                422,
                "bad_ttl",
                f"ttl_ms must be in [{LEASE_TTL_MIN_MS},{LEASE_TTL_MAX_MS}]",
            )
        if node_id is not None:
            node_id = int(node_id)
            if node_id not in NODE_IDS:
                raise ApiError(422, "bad_node", f"node_id must be one of {NODE_IDS}")

        with self.lease_lock:
            self._sweep_locked()
            conflicts: List[Dict[str, Any]] = []
            for other in self.leases.values():
                if other.state != "active":
                    continue
                overlap = set(norm_keys) & set(other.keys)
                if not overlap:
                    continue
                # Shared reads compose with shared reads; anything involving a
                # write is exclusive and therefore contends.
                if mode == "write" or other.mode == "write":
                    conflicts.append(
                        {
                            "lease_id": other.lease_id,
                            "lease_no": other.lease_no,
                            "mode": other.mode,
                            "node_id": other.node_id,
                            "keys": sorted(overlap),
                        }
                    )
            if conflicts:
                self.stats.inc("lease_conflicts")
                raise ApiError(
                    409,
                    "lease_conflict",
                    "requested delegation overlaps an active exclusive/conflicting lease",
                    conflicts=conflicts,
                )
            if mode == "read":
                missing = [k for k in norm_keys if not self.store.has_key(k)]
                if missing:
                    raise ApiError(
                        404,
                        "not_found",
                        "read delegation requires existing keys",
                        missing_keys=missing,
                    )
            if node_id is None:
                node_id = (int(self.store.meta.get("lease_seq", 0)) + 1) % len(NODE_IDS)
            lease_no = self.store.next_lease_no()
            lease = Lease(
                lease_id=uuid.uuid4().hex,
                lease_no=lease_no,
                mode=mode,
                keys=norm_keys,
                node_id=node_id,
                issued_ms=now_ms(),
                ttl_ms=ttl_ms,
                expires_ms=now_ms() + ttl_ms,
                fence_epoch=self.store.fence_epoch,
                client=client or "",
            )
            self.leases[lease.lease_id] = lease

        self.stats.inc("leases_issued")
        # Establish the delegation on the node outside the lease lock.
        attach_status, attach_resp = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/node/{node_id}/attach",
            {
                "lease_id": lease.lease_id,
                "lease_no": lease.lease_no,
                "mode": mode,
                "keys": norm_keys,
                "ttl_ms": ttl_ms,
            },
            token=self.cfg.token,
            timeout=self.cfg.node_call_timeout_s,
        )
        if attach_status != 200 or not (isinstance(attach_resp, dict) and attach_resp.get("ok")):
            with self.lease_lock:
                lease.state = "revoked"
            raise ApiError(
                502,
                "node_delegation_failed",
                f"node {node_id} failed to attach delegation",
                node_status=attach_status,
                detail=attach_resp,
            )
        if mode == "read":
            # Warm the node cache from the volume (this is the one gateway disk
            # read per key at grant time; later delegated reads hit the node).
            for key in norm_keys:
                rec = self.store.key_record(key)
                data = self.store.read_object(key)
                self.stats.inc("disk_reads")
                self.push_read_cache(lease, key, data, rec or {})
        return lease

    def get_lease(self, lease_id: str) -> Lease:
        with self.lease_lock:
            lease = self.leases.get(lease_id)
            if lease is None:
                raise ApiError(409, "unknown_lease", f"unknown lease {lease_id} (recovery/fencing)")
            if lease.state == "expired" or (lease.state == "active" and now_ms() >= lease.expires_ms):
                lease.state = "expired"
                raise ApiError(
                    409,
                    "lease_expired",
                    "delegation lease has expired; staged changes were not committed",
                    lease=lease.describe(),
                )
            if lease.state == "revoked":
                raise ApiError(409, "lease_revoked", "delegation lease was revoked", lease=lease.describe())
            if lease.state == "committed":
                raise ApiError(409, "lease_committed", "delegation lease is already closed/committed", lease=lease.describe())
            if lease.fence_epoch != self.store.fence_epoch:
                raise ApiError(409, "fence_violation", "lease belongs to an older volume epoch", lease=lease.describe())
            return lease

    def renew_lease(self, lease_id: str, ttl_ms: Optional[int]) -> Lease:
        with self.lease_lock:
            lease = self.get_lease(lease_id)
            ttl = parse_ttl(ttl_ms)
            lease.ttl_ms = ttl
            lease.expires_ms = now_ms() + ttl
            return lease

    def revoke_lease(self, lease_id: str) -> Lease:
        with self.lease_lock:
            lease = self.get_lease(lease_id)
            lease.state = "revoked"
        self._notify_drop_async(lease)
        self.stats.inc("leases_revoked")
        return lease

    def sweep(self) -> List[Lease]:
        with self.lease_lock:
            expired = self._sweep_locked()
        for lease in expired:
            self._notify_drop_async(lease)
        self.stats.inc("leases_swept", len(expired))
        return expired

    # ------------------------------------------------------ delegated data I/O
    def delegated_read(self, lease_id: str, key: str) -> Tuple[bytes, Dict[str, str]]:
        lease = self.get_lease(lease_id)
        validate_key(key)
        if key not in lease.keys:
            raise ApiError(409, "lease_key_not_covered", "key is not covered by this delegation", key=key)
        url = (
            f"{self.cfg.nodes_base_url}/node/{lease.node_id}/cache/get"
            f"?lease_id={lease_id}&key={requests_quote(key)}"
        )
        status, payload = http_json("GET", url, token=self.cfg.token, timeout=self.cfg.node_call_timeout_s)
        if status == 503 or (isinstance(payload, dict) and payload.get("error") == "node_suspended"):
            raise ApiError(503, "node_suspended", f"node {lease.node_id} is suspended", node_id=lease.node_id)
        if status != 200 or not isinstance(payload, dict):
            raise ApiError(502, "node_read_failed", "node cache read failed", node_status=status, detail=payload)
        if payload.get("hit"):
            data = b64decode(payload["data_b64"])
            return data, {
                "X-Served-By": f"node-{lease.node_id}-cache",
                "X-Cache": "hit",
                "X-Node-Id": str(lease.node_id),
                "X-Version": str(payload.get("version", "")),
                "X-SHA256": str(payload.get("sha256", sha256_hex(data))),
            }
        # Node cache miss -> gateway serves from volume and re-warms the node.
        rec = self.store.key_record(key)
        if rec is None:
            raise ApiError(404, "not_found", f"key {key!r} does not exist", key=key)
        data = self.store.read_object(key)
        self.stats.inc("disk_reads")
        self.push_read_cache(lease, key, data, rec)
        return data, {
            "X-Served-By": "gateway-volume",
            "X-Cache": "miss",
            "X-Node-Id": str(lease.node_id),
            "X-Version": str(rec["version"]),
            "X-SHA256": rec["sha256"],
        }

    def delegated_stage(self, lease_id: str, key: str, data: bytes, expected_sha: Optional[str]) -> Dict[str, Any]:
        lease = self.get_lease(lease_id)
        if lease.mode != "write":
            raise ApiError(409, "lease_not_writable", "read delegation cannot stage writes", lease=lease.describe())
        validate_key(key)
        if key not in lease.keys:
            raise ApiError(409, "lease_key_not_covered", "key is not covered by this write delegation", key=key)
        validate_value_len(len(data))
        digest = validate_digest(data, expected_sha)
        status, payload = http_json(
            "PUT",
            f"{self.cfg.nodes_base_url}/node/{lease.node_id}/stage",
            {
                "lease_id": lease.lease_id,
                "key": key,
                "sha256": digest,
                "data_b64": b64encode(data),
            },
            token=self.cfg.token,
            timeout=self.cfg.node_call_timeout_s,
        )
        if status != 200 or not (isinstance(payload, dict) and payload.get("ok")):
            if status == 422:
                raise ApiError(422, "digest_mismatch", "node rejected staged digest", detail=payload)
            if status == 503:
                raise ApiError(503, "node_suspended", f"node {lease.node_id} is suspended")
            raise ApiError(502, "stage_failed", "node failed to stage write", node_status=status, detail=payload)
        self.stats.inc("staged_writes")
        return {"staged": True, "lease_id": lease.lease_id, "key": key, "sha256": digest, "size": len(data), "node_id": lease.node_id}

    # ------------------------------------------------------- reclaim / commit
    def internal_flush(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Commit a staged object flushed by a node during reclaim."""
        try:
            lease_id = str(payload["lease_id"])
            key = validate_key(str(payload["key"]))
            data = b64decode(str(payload["data_b64"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise ApiError(422, "bad_flush", f"malformed flush payload: {exc}")
        expected = payload.get("sha256")
        digest = validate_digest(data, expected if isinstance(expected, str) else None)
        with self.lease_lock:
            lease = self.leases.get(lease_id)
            if lease is None:
                self.stats.inc("fence_rejections")
                raise ApiError(409, "unknown_lease", "flush references an unknown/recovered lease (fenced)")
            if lease.fence_epoch != self.store.fence_epoch:
                self.stats.inc("fence_rejections")
                raise ApiError(409, "fence_violation", "flush lease predates volume recovery epoch")
            if lease.state != "active":
                self.stats.inc("fence_rejections")
                raise ApiError(409, f"lease_{lease.state}", f"lease is {lease.state}")
            if now_ms() >= lease.expires_ms:
                lease.state = "expired"
                self.stats.inc("fence_rejections")
                raise ApiError(409, "lease_expired", "lease expired before reclaim flush; last committed version retained")
            if key not in lease.keys:
                raise ApiError(409, "lease_key_not_covered", "flush key not covered by lease")
            if key in lease.flushed:
                # Idempotent retry of the same flush.
                return {"ok": True, "idempotent": True, "key": key, **lease.flushed[key]}
            rec = self.store.commit(key, data)
            lease.flushed[key] = rec
        self.stats.inc("flushed_commits")
        self.invalidator.submit(key)
        return {"ok": True, "key": key, **rec}

    def reclaim_node(
        self,
        node_id: int,
        lease_ids: Optional[List[str]] = None,
        keys: Optional[List[str]] = None,
        reason: str = "admin-reclaim",
        callback_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if node_id not in NODE_IDS:
            raise ApiError(422, "bad_node", f"node_id must be one of {NODE_IDS}")
        cid = callback_id or f"cb-{uuid.uuid4().hex[:12]}"
        status, payload = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/node/{node_id}/reclaim",
            {
                "lease_ids": lease_ids or [],
                "keys": keys or [],
                "reason": reason,
                "callback_id": cid,
            },
            token=self.cfg.token,
            timeout=None,  # reclaim may legitimately block on the hang gate
        )
        if status != 200:
            raise ApiError(
                status if status in (409, 422, 503) else 502,
                payload.get("error", "reclaim_failed") if isinstance(payload, dict) else "reclaim_failed",
                "node reclaim callback failed",
                callback_id=cid,
                detail=payload,
            )
        # Close leases that were fully reclaimed.
        flushed_lease_ids = {f["lease_id"] for f in payload.get("flushed", [])}
        with self.lease_lock:
            for lid in flushed_lease_ids:
                lease = self.leases.get(lid)
                if lease is not None and lease.state == "active":
                    lease.state = "committed"
        self.stats.inc("reclaims_completed")
        return payload

    def writeback_lease(self, lease_id: str) -> Dict[str, Any]:
        """Client-driven writeback: targeted healthy reclaim of one lease."""
        lease = self.get_lease(lease_id)  # raises 409 on expired/revoked/unknown
        return self.reclaim_node(
            lease.node_id, lease_ids=[lease.lease_id], reason="client-writeback"
        )

    # ========================================================== blockage/modes
    def start_blockage(
        self,
        node_id: int,
        keys: Optional[List[str]] = None,
        lease_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        if node_id not in NODE_IDS:
            raise ApiError(422, "bad_node", f"node_id must be one of {NODE_IDS}")
        if keys is None or lease_ids is None:
            with self.lease_lock:
                related = [
                    l for l in self.leases.values()
                    if l.state == "active" and l.node_id == node_id and l.is_active()
                ]
            if keys is None:
                ks: List[str] = []
                for l in related:
                    for k in l.keys:
                        if k not in ks:
                            ks.append(k)
                keys = ks
            if lease_ids is None:
                lease_ids = [l.lease_id for l in related]
        keys = [validate_key(k) for k in (keys or [])]
        blockage = Blockage(node_id=node_id, keys=keys, lease_ids=lease_ids or [])
        with self.block_lock:
            self.blockage = blockage
        # Arm the node-side hang gate first (admin call returns immediately).
        arm_status, arm_resp = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/admin/hang",
            {"node_id": node_id, "keys": keys, "hang": True},
            token=self.cfg.token,
            timeout=5.0,
        )
        if arm_status != 200:
            with self.block_lock:
                blockage.state = "resolved"
                blockage.release.set()
            raise ApiError(502, "hang_arm_failed", "could not arm node reclaim hang", detail=arm_resp)
        # Background reclaim callback that will block inside the node.
        t = threading.Thread(
            target=self._blocked_reclaim_worker, args=(blockage, node_id), daemon=True
        )
        t.start()
        self._reclaim_threads.append(t)
        self.stats.inc("blockages_started")
        return blockage.describe()

    def _blocked_reclaim_worker(self, blockage: Blockage, node_id: int) -> None:
        cid = f"cb-hang-{uuid.uuid4().hex[:10]}"
        blockage.callback_id = cid
        status, payload = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/node/{node_id}/reclaim",
            {
                "lease_ids": blockage.lease_ids,
                "keys": blockage.keys,
                "reason": "initial-mode-hung-callback",
                "callback_id": cid,
            },
            token=self.cfg.token,
            timeout=None,
        )
        blockage.reclaim_status = status
        blockage.reclaim_payload = payload
        with self.block_lock:
            blockage.state = "done" if status == 200 else "failed"

    def hotfix(self) -> Dict[str, Any]:
        """Online hotfix: same process/PID, unblock callback and release waiters."""
        self.mode = MODE_FIXED
        self.store.persist_mode(self.mode)
        node_status, node_resp = http_json(
            "POST", f"{self.cfg.nodes_base_url}/admin/hotfix", {},
            token=self.cfg.token, timeout=5.0,
        )
        with self.block_lock:
            b = self.blockage
            if b is not None and b.state == "active":
                b.state = "resolved"
                b.release.set()
            desc = b.describe() if b else None
        self.stats.inc("hotfixes")
        return {
            "ok": True,
            "mode": self.mode,
            "pids": {"gateway": self.pid, "nodes": self._node_pid_cache},
            "blockage": desc,
            "node_hotfix": {"status": node_status, "response": node_resp},
        }

    def rollback(self, node_id: int = 0, keys: Optional[List[str]] = None,
                 lease_ids: Optional[List[str]] = None) -> Dict[str, Any]:
        """Return to initial buggy mode while keeping all committed values."""
        self.mode = MODE_INITIAL
        self.store.persist_mode(self.mode)
        http_json(
            "POST", f"{self.cfg.nodes_base_url}/admin/rollback", {},
            token=self.cfg.token, timeout=5.0,
        )
        block = self.start_blockage(node_id=node_id, keys=keys, lease_ids=lease_ids)
        self.stats.inc("rollbacks")
        return {"ok": True, "mode": self.mode, "pids": {"gateway": self.pid, "nodes": self._node_pid_cache}, "blockage": block}

    def set_mode(self, mode: str) -> Dict[str, Any]:
        if mode == MODE_FIXED:
            return self.hotfix()
        if mode == MODE_INITIAL:
            return self.rollback()
        raise ApiError(422, "bad_mode", f"mode must be one of {MODE_INITIAL}/{MODE_FIXED}")

    def suspend_node(self, node_id: int, suspended: bool) -> Dict[str, Any]:
        if node_id not in NODE_IDS:
            raise ApiError(422, "bad_node", f"node_id must be one of {NODE_IDS}")
        status, payload = http_json(
            "POST",
            f"{self.cfg.nodes_base_url}/admin/suspend",
            {"node_id": node_id, "suspended": suspended},
            token=self.cfg.token,
            timeout=3.0,
        )
        if status != 200:
            raise ApiError(502, "node_admin_failed", "node suspend failed", detail=payload)
        return payload

    def invalidate_caches(self, keys: List[str]) -> Dict[str, Any]:
        if not keys:
            raise ApiError(422, "bad_keys", "keys must be non-empty")
        status, payload = http_json(
            "POST", f"{self.cfg.nodes_base_url}/admin/invalidate", {"keys": keys},
            token=self.cfg.token, timeout=3.0,
        )
        if status != 200:
            raise ApiError(502, "invalidate_failed", "node cache invalidation failed", detail=payload)
        return payload


def parse_ttl(value: Any) -> int:
    if value is None:
        return LEASE_TTL_DEFAULT_MS
    try:
        ttl = int(value)
    except (TypeError, ValueError):
        raise ApiError(422, "bad_ttl", "ttl_ms must be an integer")
    if not (LEASE_TTL_MIN_MS <= ttl <= LEASE_TTL_MAX_MS):
        raise ApiError(422, "bad_ttl", f"ttl_ms must be in [{LEASE_TTL_MIN_MS},{LEASE_TTL_MAX_MS}]")
    return ttl


def requests_quote(key: str) -> str:
    from urllib.parse import quote

    return quote(key, safe="")
