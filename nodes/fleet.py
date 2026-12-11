"""Node-side simulator for nodes 0..3.

Each simulated node owns:

* a cache of delegated read objects (pushed by the gateway when a shared-read
  delegation is granted, or repopulated on a miss);
* staged exclusive-write changes that have not been committed to the gateway;
* a reclaim callback endpoint behaviour that can be healthy or hung;
* a suspend flag (frozen node still answers its local admin endpoints).

The reclaim callback is the mechanism described by the task: in ``initial``
mode the poisoned node's reclaim handler blocks on a gate, which (on the
gateway side) stalls the data plane and produces 504s.  The online hotfix
releases that gate; the blocked reclaim then flushes staged changes to the
gateway's internal commit endpoint and evicts its cache.
"""

from __future__ import annotations

import base64
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from gsb.protocol import (
    NODE_IDS,
    b64decode,
    b64encode,
    http_json,
    now_ms,
    sha256_hex,
)


@dataclass
class CacheEntry:
    key: str
    lease_id: str
    version: int
    sha256: str
    data: bytes
    cached_ms: int = field(default_factory=now_ms)

    def to_json(self, include_data: bool = True) -> Dict[str, Any]:
        out = {
            "key": self.key,
            "lease_id": self.lease_id,
            "version": self.version,
            "sha256": self.sha256,
            "size": len(self.data),
            "cached_ms": self.cached_ms,
        }
        if include_data:
            out["data_b64"] = b64encode(self.data)
        return out


@dataclass
class StagedEntry:
    lease_id: str
    key: str
    sha256: str
    data: bytes
    staged_ms: int = field(default_factory=now_ms)


@dataclass
class LeaseAttachment:
    lease_id: str
    lease_no: int
    mode: str
    keys: List[str]
    ttl_ms: int
    attached_ms: int = field(default_factory=now_ms)
    state: str = "active"


class NodeState:
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.lock = threading.RLock()
        self.cache: Dict[Tuple[str, str], CacheEntry] = {}
        self.staged: Dict[Tuple[str, str], StagedEntry] = {}
        self.leases: Dict[str, LeaseAttachment] = {}
        self.hung = False
        # Event is SET when reclaim callbacks may proceed; cleared while armed.
        self.reclaim_gate = threading.Event()
        self.reclaim_gate.set()
        self.suspended = False
        self.reclaim_calls = 0
        self.reclaim_completed = 0
        self.reclaim_failed = 0
        self.cache_hits = 0
        self.cache_misses = 0
        self.evicted_entries = 0
        self.flushed_keys = 0
        self.last_reclaim: Optional[Dict[str, Any]] = None
        self.hang_keys: List[str] = []

    def cache_bytes(self) -> int:
        return sum(len(e.data) for e in self.cache.values()) + sum(
            len(e.data) for e in self.staged.values()
        )

    def describe(self, include_entries: bool = False) -> Dict[str, Any]:
        with self.lock:
            d = {
                "node_id": self.node_id,
                "hung": self.hung,
                "hang_keys": list(self.hang_keys),
                "suspended": self.suspended,
                "cache_entries": len(self.cache),
                "staged_entries": len(self.staged),
                "cache_bytes": self.cache_bytes(),
                "leases": [
                    {
                        "lease_id": a.lease_id,
                        "lease_no": a.lease_no,
                        "mode": a.mode,
                        "keys": list(a.keys),
                        "ttl_ms": a.ttl_ms,
                        "state": a.state,
                    }
                    for a in self.leases.values()
                ],
                "stats": {
                    "reclaim_calls": self.reclaim_calls,
                    "reclaim_completed": self.reclaim_completed,
                    "reclaim_failed": self.reclaim_failed,
                    "cache_hits": self.cache_hits,
                    "cache_misses": self.cache_misses,
                    "evicted_entries": self.evicted_entries,
                    "flushed_keys": self.flushed_keys,
                },
                "last_reclaim": self.last_reclaim,
            }
            if include_entries:
                d["cache_keys"] = sorted({k for (_lid, k) in self.cache})
                d["staged_keys"] = sorted({k for (_lid, k) in self.staged})
            return d


class NodeFleet:
    def __init__(self, gateway_base_url: str, token: str, state_dir: str):
        self.gateway_base_url = gateway_base_url.rstrip("/")
        self.token = token
        self.state_dir = state_dir
        os.makedirs(state_dir, exist_ok=True)
        self.nodes: Dict[int, NodeState] = {nid: NodeState(nid) for nid in NODE_IDS}
        self.global_lock = threading.RLock()
        self.mode = "initial"
        self.started_ms = now_ms()
        self.pid = os.getpid()

    # ------------------------------------------------------------- admin ops
    def set_mode(self, mode: str) -> None:
        with self.global_lock:
            self.mode = mode
            if mode == "fixed":
                self.unhang_all()

    def arm_hang(self, node_id: int, keys: Optional[List[str]], hang: bool) -> Dict[str, Any]:
        node = self._node(node_id)
        with node.lock:
            node.hung = bool(hang)
            if keys is not None:
                node.hang_keys = list(keys)
            if hang:
                node.reclaim_gate.clear()
            else:
                node.reclaim_gate.set()
        return node.describe()

    def unhang_all(self) -> List[Dict[str, Any]]:
        out = []
        for node in self.nodes.values():
            with node.lock:
                node.hung = False
                node.reclaim_gate.set()
            out.append(node.describe())
        return out

    def hotfix(self) -> Dict[str, Any]:
        with self.global_lock:
            self.mode = "fixed"
        nodes = self.unhang_all()
        return {"mode": self.mode, "unhung_nodes": [n["node_id"] for n in nodes]}

    def rollback(self) -> Dict[str, Any]:
        with self.global_lock:
            self.mode = "initial"
        # Gates are re-armed per blocked node by the gateway via arm_hang.
        return {"mode": self.mode}

    def suspend(self, node_id: int, suspended: bool) -> Dict[str, Any]:
        node = self._node(node_id)
        with node.lock:
            node.suspended = bool(suspended)
        return node.describe()

    def _node(self, node_id: int) -> NodeState:
        if node_id not in self.nodes:
            raise ValueError(f"unknown node_id {node_id!r}; expected one of {NODE_IDS}")
        return self.nodes[node_id]

    # ----------------------------------------------------------- cache API
    def attach_lease(self, node_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        node = self._node(int(payload["node_id"]) if "node_id" in payload else node_id)
        lease_id = payload["lease_id"]
        with node.lock:
            node.leases[lease_id] = LeaseAttachment(
                lease_id=lease_id,
                lease_no=int(payload.get("lease_no", 0)),
                mode=str(payload.get("mode", "read")),
                keys=list(payload.get("keys", [])),
                ttl_ms=int(payload.get("ttl_ms", 0)),
            )
        return {"ok": True, "node_id": node_id, "lease_id": lease_id}

    def cache_put(self, node_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        node = self._node(node_id)
        data = b64decode(payload["data_b64"])
        digest = sha256_hex(data)
        if payload.get("sha256") and payload["sha256"].lower() != digest:
            return {"ok": False, "error": "digest_mismatch", "actual_sha256": digest}
        entry = CacheEntry(
            key=str(payload["key"]),
            lease_id=str(payload["lease_id"]),
            version=int(payload.get("version", 0)),
            sha256=digest,
            data=data,
        )
        with node.lock:
            node.cache[(entry.lease_id, entry.key)] = entry
        return {
            "ok": True,
            "node_id": node_id,
            "key": entry.key,
            "cache_bytes": node.cache_bytes(),
        }

    def cache_get(self, node_id: int, lease_id: str, key: str) -> Tuple[int, Dict[str, Any]]:
        node = self._node(node_id)
        with node.lock:
            if node.suspended:
                return 503, {"error": "node_suspended", "node_id": node_id, "key": key}
            entry = node.cache.get((lease_id, key))
            if entry is None:
                node.cache_misses += 1
                return 200, {"hit": False, "node_id": node_id, "key": key}
            node.cache_hits += 1
            return 200, {"hit": True, **entry.to_json(include_data=True)}

    def stage_put(self, node_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        node = self._node(node_id)
        if node.suspended:
            return {"ok": False, "error": "node_suspended", "status": 503}
        data = b64decode(payload["data_b64"])
        digest = sha256_hex(data)
        if payload.get("sha256") and payload["sha256"].lower() != digest:
            return {"ok": False, "error": "digest_mismatch", "actual_sha256": digest, "status": 422}
        entry = StagedEntry(
            lease_id=str(payload["lease_id"]),
            key=str(payload["key"]),
            sha256=digest,
            data=data,
        )
        with node.lock:
            node.staged[(entry.lease_id, entry.key)] = entry
            att = node.leases.get(entry.lease_id)
            if att is None:
                # Stage without explicit attach (defensive): record a minimal attachment.
                node.leases[entry.lease_id] = LeaseAttachment(
                    lease_id=entry.lease_id, lease_no=0, mode="write", keys=[entry.key], ttl_ms=0
                )
        return {"ok": True, "node_id": node_id, "key": entry.key, "staged_bytes": node.cache_bytes()}

    def drop_lease(self, lease_id: str) -> Dict[str, Any]:
        removed_cache = removed_stage = 0
        for node in self.nodes.values():
            with node.lock:
                for k in list(node.cache):
                    if k[0] == lease_id:
                        del node.cache[k]
                        removed_cache += 1
                for k in list(node.staged):
                    if k[0] == lease_id:
                        del node.staged[k]
                        removed_stage += 1
                node.leases.pop(lease_id, None)
        return {"ok": True, "lease_id": lease_id, "evicted_cache": removed_cache, "dropped_staged": removed_stage}

    def invalidate(self, keys: List[str], node_ids: Optional[List[int]] = None) -> Dict[str, Any]:
        key_set = set(keys or [])
        total = 0
        per_node = {}
        targets = [self._node(n) for n in (node_ids or NODE_IDS)]
        for node in targets:
            n = 0
            with node.lock:
                for k in list(node.cache):
                    if not key_set or k[1] in key_set:
                        del node.cache[k]
                        n += 1
                node.evicted_entries += n
            total += n
            per_node[str(node.node_id)] = n
        return {"ok": True, "evicted": total, "per_node": per_node}

    # ------------------------------------------------------------- reclaim
    def reclaim(self, node_id: int, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        """The reclaim callback invoked by the gateway.

        In initial mode with an armed hang this call blocks on the node gate
        until the online hotfix releases it.  Once healthy, staged changes are
        flushed to the gateway's internal commit endpoint (persisted first),
        then the node evicts the reclaimed cache entries.
        """
        node = self._node(node_id)
        lease_ids = set(payload.get("lease_ids") or [])
        keys = set(payload.get("keys") or [])
        reason = payload.get("reason", "reclaim")
        callback_id = payload.get("callback_id") or f"cb-{uuid.uuid4().hex[:12]}"

        with node.lock:
            node.reclaim_calls += 1
            suspended = node.suspended
            hung = node.hung
            gate = node.reclaim_gate

        if suspended:
            with node.lock:
                node.reclaim_failed += 1
            return 503, {"error": "node_suspended", "node_id": node_id, "callback_id": callback_id}

        if hung:
            # The signature hang of the initial mode: the callback never returns
            # until the hotfix releases the gate.
            gate.wait()

        # ---- healthy reclaim: flush staged writes to the gateway first ----
        with node.lock:
            targets = [
                e
                for e in node.staged.values()
                if (not lease_ids or e.lease_id in lease_ids)
                and (not keys or e.key in keys)
            ]

        flushed: List[Dict[str, Any]] = []
        for entry in targets:
            status, resp = http_json(
                "POST",
                f"{self.gateway_base_url}/internal/flush",
                {
                    "lease_id": entry.lease_id,
                    "key": entry.key,
                    "sha256": entry.sha256,
                    "data_b64": b64encode(entry.data),
                    "callback_id": callback_id,
                    "node_id": node_id,
                },
                token=self.token,
                timeout=20.0,
            )
            if status != 200 or not (isinstance(resp, dict) and resp.get("ok")):
                with node.lock:
                    node.reclaim_failed += 1
                    node.last_reclaim = {
                        "callback_id": callback_id,
                        "ok": False,
                        "reason": reason,
                        "error": resp,
                        "at_ms": now_ms(),
                    }
                return 502, {
                    "error": "flush_failed",
                    "node_id": node_id,
                    "callback_id": callback_id,
                    "upstream_status": status,
                    "detail": resp,
                    "flushed": flushed,
                }
            with node.lock:
                node.staged.pop((entry.lease_id, entry.key), None)
                node.flushed_keys += 1
            flushed.append(
                {
                    "lease_id": entry.lease_id,
                    "key": entry.key,
                    "version": resp.get("version"),
                    "version_no": resp.get("version_no"),
                    "sha256": entry.sha256,
                    "size": len(entry.data),
                }
            )

        # ---- then evict cache entries belonging to the reclaimed leases ----
        evicted = 0
        with node.lock:
            lease_scope = {e.lease_id for e in targets} or lease_ids
            for cache_key in list(node.cache.keys()):
                lid, key = cache_key
                if (lease_scope and lid in lease_scope) or (not lease_scope and keys and key in keys):
                    del node.cache[cache_key]
                    evicted += 1
            node.evicted_entries += evicted
            node.reclaim_completed += 1
            node.last_reclaim = {
                "callback_id": callback_id,
                "ok": True,
                "reason": reason,
                "at_ms": now_ms(),
                "flushed": flushed,
                "flushed_count": len(flushed),
                "evicted_cache": evicted,
            }

        return 200, {
            "ok": True,
            "node_id": node_id,
            "callback_id": callback_id,
            "reason": reason,
            "flushed": flushed,
            "flushed_count": len(flushed),
            "evicted_cache": evicted,
        }

    # ----------------------------------------------------------- diagnostics
    def health(self) -> Dict[str, Any]:
        return {
            "ok": True,
            "service": "node-fleet",
            "pid": self.pid,
            "mode": self.mode,
            "node_ids": list(NODE_IDS),
            "time_ms": now_ms(),
        }

    def diagnostics(self) -> Dict[str, Any]:
        nodes = [n.describe(include_entries=True) for n in self.nodes.values()]
        agg = {
            "cache_entries": sum(n["cache_entries"] for n in nodes),
            "staged_entries": sum(n["staged_entries"] for n in nodes),
            "cache_bytes": sum(n["cache_bytes"] for n in nodes),
            "reclaim_calls": sum(n["stats"]["reclaim_calls"] for n in nodes),
            "reclaim_completed": sum(n["stats"]["reclaim_completed"] for n in nodes),
            "cache_hits": sum(n["stats"]["cache_hits"] for n in nodes),
            "cache_misses": sum(n["stats"]["cache_misses"] for n in nodes),
            "evicted_entries": sum(n["stats"]["evicted_entries"] for n in nodes),
            "flushed_keys": sum(n["stats"]["flushed_keys"] for n in nodes),
            "hung_nodes": [n["node_id"] for n in nodes if n["hung"]],
            "suspended_nodes": [n["node_id"] for n in nodes if n["suspended"]],
        }
        return {
            "service": "node-fleet",
            "pid": self.pid,
            "pids": {"nodes": self.pid},
            "mode": self.mode,
            "started_ms": self.started_ms,
            "uptime_s": round((now_ms() - self.started_ms) / 1000.0, 3),
            "nodes": nodes,
            "totals": agg,
            "time_ms": now_ms(),
        }
