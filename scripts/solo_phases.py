"""Acceptance scenario phases for scripts/solo_check.py."""

from __future__ import annotations

import json
import random
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from solo_lib import (
    Client, Report, ProcessSupervisor, percentile, sha256, shannon_entropy, key_path,
    AsyncClient, burst_async,
)

BIG_COUNT = 64
BIG_SIZE = 256 * 1024
LOAD_COUNT = 350
LOAD_TIMEOUT_MS = 100


@dataclass
class Ctx:
    gw: Client
    nd: Client
    rep: Report
    out_dir: Path
    sup: Optional[ProcessSupervisor] = None
    compose: bool = False
    load_timeout_ms: int = LOAD_TIMEOUT_MS
    load_sla_ms: int = LOAD_TIMEOUT_MS
    load_concurrency: int = LOAD_COUNT
    metrics: Dict[str, Any] = field(default_factory=dict)
    expected: Dict[str, bytes] = field(default_factory=dict)
    big_hashes: Dict[str, str] = field(default_factory=dict)
    pids: Dict[str, Any] = field(default_factory=dict)
    standalone: bool = True


# ----------------------------------------------------------------- utilities
def diag(gw: Client, timeout: float = 6.0) -> Dict[str, Any]:
    r = gw.get("/diagnostics", timeout=timeout)
    if r.status != 200:
        raise RuntimeError(f"diagnostics failed: {r.status} {r.body[:300]!r} err={r.error}")
    return r.json()


def wait_diag(gw: Client, pred, timeout: float = 12.0, interval: float = 0.1) -> Dict[str, Any]:
    deadline = time.time() + timeout
    last: Dict[str, Any] = {}
    while time.time() < deadline:
        try:
            last = diag(gw)
        except Exception:
            time.sleep(interval)
            continue
        try:
            satisfied = pred(last)
        except Exception:
            satisfied = False
        if satisfied:
            return last
        time.sleep(interval)
    return last


def put_key(ctx: Ctx, key: str, data: bytes, sha: Optional[str] = None,
            timeout: float = 20.0, headers: Optional[Dict[str, str]] = None):
    return ctx.gw.put_raw(key_path(key), data, sha=sha or sha256(data), timeout=timeout, headers=headers)


def get_key(ctx: Ctx, key: str, timeout: float = 20.0) -> "Response":  # noqa: F821
    return ctx.gw.get(key_path(key), timeout=timeout,
                      headers={"Accept": "application/octet-stream"})


def burst(rep: Report, name: str, n: int, worker, timeout_s: float,
          sla_ms: Optional[float] = None) -> Dict[str, Any]:
    barrier = threading.Barrier(n)
    results: List[Dict[str, Any]] = []
    rlock = threading.Lock()

    def task(i: int) -> None:
        try:
            barrier.wait(timeout=15)
        except threading.BrokenBarrierError:
            pass
        try:
            rec = worker(i)
        except Exception as exc:  # noqa: BLE001
            rec = {"i": i, "status": 0, "ms": 0.0, "err": f"worker-exc:{exc!r}"}
        with rlock:
            results.append(rec)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=n, thread_name_prefix="burst") as ex:
        list(ex.map(task, range(n)))
    wall_ms = (time.perf_counter() - t0) * 1000
    lat = [float(r.get("ms", 0.0)) for r in results]
    failures = [r for r in results if r.get("status") != 200 and r.get("status") != 201]
    timeouts = [r for r in results if r.get("err") and "timeout" in str(r.get("err", "")).lower()]
    stats = {
        "name": name, "count": n, "wall_ms": round(wall_ms, 1),
        "p50_ms": round(percentile(lat, 50), 2), "p95_ms": round(percentile(lat, 95), 2),
        "p99_ms": round(percentile(lat, 99), 2), "max_ms": round(max(lat or [0]), 2),
        "failures": len(failures), "socket_timeouts": len(timeouts),
        "failure_sample": failures[:3],
        "client_deadline_ms": timeout_s * 1000,
    }
    rep.metrics.setdefault("loads", []).append({k: v for k, v in stats.items() if k != "failure_sample"})
    ok = not failures
    rep.check(f"{name}: {n} concurrent ops, zero failures (deadline {int(timeout_s*1000)}ms)",
              ok, f"failures={len(failures)} sample={failures[:2]}",
              latency={k: stats[k] for k in ("p50_ms", "p95_ms", "p99_ms", "max_ms")})
    if sla_ms is not None:
        rep.check(f"{name}: p99 latency <= {sla_ms:.0f}ms", stats["p99_ms"] <= sla_ms,
                  f"p99={stats['p99_ms']} max={stats['max_ms']}")
    return stats


# ============================================================ Phase 1: contract
def phase_contract(ctx: Ctx) -> None:
    rep, gw = ctx.rep, ctx.gw
    rep.check("gateway /health 200", gw.get("/health").status == 200)
    d = diag(gw)
    ctx.pids["initial"] = dict(d["pids"])
    if ctx.standalone and ctx.sup:
        rep.check("diagnostics reports gateway PID == spawned PID",
                  d["pids"]["gateway"] == ctx.sup.gw.pid,
                  f"diag={d['pids']['gateway']} proc={ctx.sup.gw.pid}")
        rep.check("diagnostics reports node PID == spawned PID",
                  d["pids"]["nodes"] == ctx.sup.nd.pid,
                  f"diag={d['pids']['nodes']} proc={ctx.sup.nd.pid}")
    for field_name in ("mode", "volume_bytes", "disk_reads", "blocked", "intercepted", "timeouts_504"):
        rep.check(f"diagnostics contains {field_name}", field_name in d, f"keys={sorted(d.keys())[:20]}")

    # Basic write/read + SHA-256 verification.
    payload = b"hello-gateway-storage"
    r = put_key(ctx, "contract-alpha", payload)
    rep.check("PUT object 201 with sha256", r.status == 201 and r.json().get("sha256") == sha256(payload),
              f"status={r.status} body={r.body[:200]!r} err={r.error}")
    ctx.expected["contract-alpha"] = payload
    r = get_key(ctx, "contract-alpha")
    rep.check("GET object bytes + sha headers",
              r.status == 200 and r.body == payload and r.headers.get("x-sha256") == sha256(payload),
              f"status={r.status}")

    # Key length boundaries 1..128 bytes.
    r = put_key(ctx, "k", b"one-byte-key")
    rep.check("1-byte key accepted", r.status == 201, f"{r.status} {r.body[:160]!r}")
    long_key = "K" * 128
    r = put_key(ctx, long_key, b"long-key")
    rep.check("128-byte key accepted", r.status == 201, f"{r.status} {r.body[:160]!r}")
    r = get_key(ctx, long_key)
    rep.check("128-byte key round-trip", r.status == 200 and r.body == b"long-key")
    r = put_key(ctx, "K" * 129, b"x")
    rep.check("129-byte key -> 422", r.status == 422 and r.json().get("error") == "bad_key",
              f"status={r.status}")
    r = gw.post_json("/v1/objects", {"key": "", "value": "x"})
    rep.check("empty key -> 422", r.status == 422, f"status={r.status} {r.body[:120]!r}")
    r = put_key(ctx, "键-unicode-01", "中文键值".encode())
    rep.check("UTF-8 key round-trip write", r.status == 201, f"{r.status} {r.body[:160]!r}")
    r = get_key(ctx, "键-unicode-01")
    rep.check("UTF-8 key round-trip read", r.status == 200 and r.body == "中文键值".encode())

    # Value boundaries 1B .. 256KiB.
    r = put_key(ctx, "value-1b", b"Z")
    rep.check("1-byte value accepted", r.status == 201)
    big = b"A" * BIG_SIZE
    r = put_key(ctx, "value-256k", big)
    rep.check("256KiB value accepted", r.status == 201 and r.json().get("size") == BIG_SIZE,
              f"status={r.status} body={r.body[:160]!r}")
    r = get_key(ctx, "value-256k", timeout=20)
    rep.check("256KiB value round-trip + digest",
              r.status == 200 and len(r.body) == BIG_SIZE and sha256(r.body) == sha256(big))
    r = put_key(ctx, "value-too-big", b"B" * (BIG_SIZE + 1))
    rep.check("256KiB+1 value -> 422", r.status == 422, f"status={r.status}")

    # Digest mismatch -> 422 and nothing committed.
    r = put_key(ctx, "bad-digest-key", b"abc", sha="0" * 64)
    rep.check("wrong SHA-256 -> 422 digest_mismatch",
              r.status == 422 and r.json().get("error") == "digest_mismatch",
              f"status={r.status} {r.body[:200]!r}")
    r = get_key(ctx, "bad-digest-key")
    rep.check("digest-rejected key is absent -> 404", r.status == 404, f"status={r.status}")

    # Bad JSON / bad TTL -> 422.
    r = gw.request("POST", "/v1/leases", body=b"{not json", headers={"Content-Type": "application/json"})
    rep.check("malformed lease JSON -> 422", r.status == 422, f"status={r.status}")
    r = gw.post_json("/v1/leases", {"keys": ["contract-alpha"], "mode": "read", "ttl_ms": 0})
    rep.check("ttl_ms=0 -> 422", r.status == 422, f"status={r.status} {r.body[:160]!r}")
    r = gw.post_json("/v1/leases", {"keys": ["contract-alpha"], "mode": "stream"})
    rep.check("bad lease mode -> 422", r.status == 422, f"status={r.status}")

    # Missing key -> 404.
    r = get_key(ctx, "does-not-exist-" + uuid.uuid4().hex[:8])
    rep.check("missing key GET -> 404", r.status == 404 and r.json().get("error") == "not_found",
              f"status={r.status}")

    # JSON envelope facade with base64.
    import base64
    env_payload = b"envelope-object"
    r = gw.post_json("/v1/objects", {
        "key": "envelope-1", "data_b64": base64.b64encode(env_payload).decode(),
        "sha256": sha256(env_payload),
    })
    rep.check("JSON envelope write 201", r.status == 201, f"{r.status} {r.body[:160]!r}")
    r = gw.get(key_path("envelope-1") + "?format=json")
    ok = r.status == 200 and base64.b64decode(r.json()["data_b64"]) == env_payload
    rep.check("JSON envelope read round-trip", ok, f"status={r.status}")


# ============================================================ Phase 2: leases
def phase_leases(ctx: Ctx) -> None:
    rep, gw = ctx.rep, ctx.gw
    key = "lease-read-1"
    put_key(ctx, key, b"read-delegation-value-v1")
    ctx.expected[key] = b"read-delegation-value-v1"
    d0 = diag(gw)
    dr0 = int(d0["disk_reads"])

    r = gw.post_json("/v1/leases", {"keys": [key], "mode": "read", "ttl_ms": 30000, "node_id": 1})
    rep.check("shared-read delegation granted on node 1", r.status == 201,
              f"{r.status} {r.body[:240]!r}")
    lease_r1 = r.json()["lease"]
    rep.check("lease numbers monotonic (lease_no>0, fence present)",
              int(lease_r1["lease_no"]) >= 1 and lease_r1["fence_epoch"] >= 1,
              f"lease={lease_r1}")
    d1 = diag(gw)
    rep.check("read lease grant warms node: exactly one gateway disk read per key",
              int(d1["disk_reads"]) - dr0 == 1, f"dr0={dr0} dr1={d1['disk_reads']}")

    lp = f"/v1/delegated/{lease_r1['lease_id']}/keys/{key}"
    r = gw.get(lp)
    rep.check("delegated read via node 200 + node cache hit",
              r.status == 200 and r.body == ctx.expected[key] and r.headers.get("x-cache") == "hit"
              and "node-1" in (r.headers.get("x-served-by") or ""),
              f"status={r.status} cache={r.headers.get('x-cache')} served={r.headers.get('x-served-by')} err={r.error}")
    r = gw.get(lp)
    d2 = diag(gw)
    rep.check("repeated valid delegated reads add ZERO gateway disk reads",
              r.status == 200 and int(d2["disk_reads"]) == int(d1["disk_reads"]),
              f"d1={d1['disk_reads']} d2={d2['disk_reads']}")

    # A second shared read on another node is allowed (共享读).
    r = gw.post_json("/v1/leases", {"keys": [key], "mode": "read", "ttl_ms": 30000, "node_id": 3})
    rep.check("second shared-read delegation on node 3 allowed", r.status == 201,
              f"{r.status} {r.body[:200]!r}")
    lease_r3 = r.json()["lease"]
    r = gw.get(f"/v1/delegated/{lease_r3['lease_id']}/keys/{key}")
    rep.check("node-3 shared cache serves hit", r.status == 200 and r.headers.get("x-cache") == "hit",
              f"status={r.status} cache={r.headers.get('x-cache')}")

    # Exclusive write on a key with active shared reads -> contention 409.
    r = gw.post_json("/v1/leases", {"keys": [key], "mode": "write", "ttl_ms": 30000, "node_id": 1})
    rep.check("exclusive write vs active shared reads -> 409 lease_conflict",
              r.status == 409 and r.json().get("error") == "lease_conflict"
              and len(r.json().get("conflicts", [])) >= 1,
              f"status={r.status} body={r.body[:240]!r}")

    # Explicit cache invalidation ("共持缓存先失效"): both shared copies evicted.
    r = gw.post_json("/admin/cache/invalidate", {"keys": [key]})
    evicted = (r.json().get("invalidation") or {}).get("evicted", 0) if r.status == 200 else 0
    rep.check("fleet cache invalidation evicts jointly-held copies (>=2)",
              r.status == 200 and evicted >= 2, f"status={r.status} evicted={evicted} body={r.body[:200]!r}")
    r = gw.get(lp)
    rep.check("after invalidation delegated read misses node and refills from disk",
              r.status == 200 and r.headers.get("x-cache") == "miss",
              f"status={r.status} cache={r.headers.get('x-cache')}")
    d3 = diag(gw)
    r = gw.get(lp)
    d4 = diag(gw)
    rep.check("re-warmed delegated reads again add no disk reads",
              r.headers.get("x-cache") == "hit" and int(d4["disk_reads"]) == int(d3["disk_reads"]),
              f"d3={d3['disk_reads']} d4={d4['disk_reads']}")

    # Healthy reclaim flushes staged writes to disk first.
    wkey = "write-commit-1"
    base = b"committed-base-v1"
    put_key(ctx, wkey, base)
    ctx.expected[wkey] = base
    r = gw.post_json("/v1/leases", {"keys": [wkey], "mode": "write", "ttl_ms": 30000, "node_id": 1})
    rep.check("write delegation granted", r.status == 201, f"{r.status} {r.body[:200]!r}")
    wl = r.json()["lease"]
    staged = b"staged-flushed-v2-healthy-reclaim"
    r = gw.put_raw(f"/v1/delegated/{wl['lease_id']}/keys/{wkey}", staged, sha=sha256(staged))
    rep.check("write delegation stages change at node", r.status == 200 and r.json().get("staged"),
              f"{r.status} {r.body[:200]!r}")
    r = get_key(ctx, wkey)
    rep.check("staged change is NOT committed yet (old version served)", r.body == base,
              f"body={r.body[:80]!r}")
    r = gw.post_json(f"/v1/leases/{wl['lease_id']}/writeback", {})
    ok = r.status == 200 and (r.json().get("writeback", {}).get("flushed_count") == 1)
    rep.check("healthy writeback/reclaim flushes staged object to disk", ok,
              f"status={r.status} body={r.body[:300]!r}")
    r = get_key(ctx, wkey)
    rep.check("after healthy reclaim new committed value is served",
              r.status == 200 and r.body == staged and r.headers.get("x-version") != "1",
              f"status={r.status} ver={r.headers.get('x-version')}")
    ctx.expected[wkey] = staged

    # Timeout revocation leaves the last committed version.
    ekey = "expire-key"
    ebase = b"base-expire-version"
    put_key(ctx, ekey, ebase)
    ctx.expected[ekey] = ebase
    r = gw.post_json("/v1/leases", {"keys": [ekey], "mode": "write", "ttl_ms": 120, "node_id": 2})
    el = r.json()["lease"]
    r = gw.put_raw(f"/v1/delegated/{el['lease_id']}/keys/{ekey}", b"must-be-discarded", sha=sha256(b"must-be-discarded"))
    rep.check("short-TTL write stages", r.status == 200, f"{r.status}")
    time.sleep(0.3)
    r = gw.post_json("/v1/leases/sweep", {})
    rep.check("lease sweep expires the TTL lease", r.status == 200 and any(x["lease_id"] == el["lease_id"] for x in r.json().get("swept", [])),
              f"{r.status} {r.body[:200]!r}")
    r = gw.post_json(f"/v1/leases/{el['lease_id']}/writeback", {})
    rep.check("writeback with expired lease -> 409", r.status == 409 and r.json().get("error") == "lease_expired",
              f"status={r.status} body={r.body[:200]!r}")
    r = get_key(ctx, ekey)
    rep.check("timeout revocation keeps original committed version", r.body == ebase, f"body={r.body[:80]!r}")

    # Explicit revoke.
    rkey = "revoke-key"
    rbase = b"base-revoke-version"
    put_key(ctx, rkey, rbase)
    ctx.expected[rkey] = rbase
    r = gw.post_json("/v1/leases", {"keys": [rkey], "mode": "write", "ttl_ms": 60000, "node_id": 2})
    vl = r.json()["lease"]
    gw.put_raw(f"/v1/delegated/{vl['lease_id']}/keys/{rkey}", b"revoked-staged", sha=sha256(b"revoked-staged"))
    r = gw.post_json(f"/v1/leases/{vl['lease_id']}/revoke", {})
    rep.check("lease revoke 200", r.status == 200 and r.json()["lease"]["state"] == "revoked", f"{r.status}")
    r = gw.post_json(f"/v1/leases/{vl['lease_id']}/writeback", {})
    rep.check("writeback with revoked lease -> 409", r.status == 409 and r.json().get("error") == "lease_revoked",
              f"status={r.status} {r.body[:200]!r}")
    r = get_key(ctx, rkey)
    rep.check("revoked staging never reaches disk", r.body == rbase)


# ============================================ Phase 3: blockage + online fix
def phase_blockage_hotfix(ctx: Ctx) -> None:
    rep, gw = ctx.rep, ctx.gw
    # Seed the multi-key scenario on poison node 0.
    seeds = {
        "blk-r1": b"block-read-1-value",
        "blk-r2": b"block-read-2-value",
        "blk-w1": b"block-write-base-1",
        "blk-w2": b"block-write-base-2",
    }
    for k, v in seeds.items():
        put_key(ctx, k, v)
        ctx.expected[k] = v

    r = gw.post_json("/v1/leases", {"keys": ["blk-r1", "blk-r2"], "mode": "read", "ttl_ms": 120000, "node_id": 0})
    rep.check("node0 multi-key read delegation", r.status == 201, f"{r.status} {r.body[:200]!r}")
    br = r.json()["lease"]
    r = gw.post_json("/v1/leases", {"keys": ["blk-w1", "blk-w2"], "mode": "write", "ttl_ms": 120000, "node_id": 0})
    rep.check("node0 multi-key write delegation", r.status == 201, f"{r.status} {r.body[:200]!r}")
    bw = r.json()["lease"]
    new_w1 = b"blk-w1-committed-by-hotfix-reclaim"
    new_w2 = b"blk-w2-committed-by-hotfix-reclaim"
    r = gw.put_raw(f"/v1/delegated/{bw['lease_id']}/keys/blk-w1", new_w1, sha=sha256(new_w1))
    rep.check("stage blk-w1 on blocked node", r.status == 200, f"{r.status} {r.body[:160]!r}")
    r = gw.put_raw(f"/v1/delegated/{bw['lease_id']}/keys/blk-w2", new_w2, sha=sha256(new_w2))
    rep.check("stage blk-w2 on blocked node", r.status == 200, f"{r.status} {r.body[:160]!r}")
    ctx.expected["blk-w1"] = new_w1
    ctx.expected["blk-w2"] = new_w2

    pids_before = dict(diag(gw)["pids"])
    ctx.pids["block_before"] = pids_before

    r = gw.post_json("/admin/blockage/start", {
        "node_id": 0,
        "keys": ["blk-r1", "blk-r2", "blk-w1", "blk-w2"],
        "lease_ids": [br["lease_id"], bw["lease_id"]],
    })
    rep.check("blockage armed (hung reclaim callback on node 0)",
              r.status == 201 and r.json()["blockage"]["state"] == "active",
              f"{r.status} {r.body[:240]!r}")
    block = r.json()["blockage"]

    d = wait_diag(gw, lambda x: bool(x.get("blocked")) and x["blocked"][0].get("callback_id"), timeout=6)
    rep.check("diagnostics shows blocked node 0 and its 4 keys",
               d["blocked_node_ids"] == [0] and set(d["blocked_keys"]) == set(seeds),
               f"nodes={d['blocked_node_ids']} keys={d['blocked_keys']}")
    rep.check("diagnostics reports two PIDs during blockage",
              isinstance(d["pids"]["gateway"], int) and isinstance(d["pids"]["nodes"], int),
              f"pids={d['pids']}")

    # Diagnostics is read-only and fast while the data plane is stalled.
    t0 = time.perf_counter()
    for _ in range(5):
        rr = gw.get("/diagnostics", timeout=5)
        assert rr.status == 200
    diag_ms = (time.perf_counter() - t0) * 1000 / 5
    rep.check("diagnostics non-blocking (<1000ms per call)", diag_ms < 1000, f"avg={diag_ms:.1f}ms")
    d = diag(gw)
    t504_0, inter_0 = int(d["timeouts_504"]), int(d["intercepted"])

    # Canonical initial-mode symptoms: conflict write + missing-key read/create -> 504.
    canon = [
        ("missing-read", "GET", key_path("missing-during-block-" + uuid.uuid4().hex[:8]), None),
        ("missing-create", "PUT", key_path("create-during-block-" + uuid.uuid4().hex[:8]),
         b"new-key-during-block"),
        ("conflict-write", "PUT", key_path("blk-w1"), b"conflict-write-under-block"),
    ]

    def canon_call(spec):
        name, method, path, body = spec
        headers = {"X-SHA256": sha256(body)} if body is not None else None
        rr = gw.request(method, path, body=body, headers=headers, timeout=15)
        return name, rr

    with ThreadPoolExecutor(max_workers=3) as ex:
        canon_results = list(ex.map(canon_call, canon))
    for name, rr in canon_results:
        rep.check(f"initial blockage: {name} -> 504", rr.status == 504,
                  f"status={rr.status} body={rr.body[:160]!r} err={rr.error} elapsed={rr.elapsed_ms:.0f}ms")

    # Bad digest still answered 422 before the gate.
    r = put_key(ctx, "blk-r1", b"bad", sha="f" * 64, timeout=5)
    rep.check("validation (digest) still returns 422 during blockage",
              r.status == 422 and r.json().get("error") == "digest_mismatch", f"status={r.status}")

    d = wait_diag(gw, lambda x: int(x["timeouts_504"]) >= t504_0 + 3, timeout=8)
    rep.check("504 counter advanced by the blocked traffic", int(d["timeouts_504"]) >= t504_0 + 3,
              f"from {t504_0} to {d['timeouts_504']}")
    rep.check("interception counter advanced", int(d["intercepted"]) >= inter_0 + 3,
              f"from {inter_0} to {d['intercepted']}")

    # In-flight requests: park 10 GETs at the gate, then hotfix; they must all
    # complete on the original connections/requests (no client resend).
    inflight_n = 10
    inflight_key = "lease-read-1"
    inflight_payload = ctx.expected[inflight_key]
    pool = ThreadPoolExecutor(max_workers=inflight_n)
    futs = [pool.submit(lambda p=key_path(inflight_key): gw.get(
        p, timeout=15.0, headers={"Accept": "application/octet-stream"}))
        for _ in range(inflight_n)]
    d = wait_diag(gw, lambda x: bool(x.get("blocked")) and x["blocked"][0].get("waiters", 0) >= inflight_n, timeout=4)
    waiters = d["blocked"][0]["waiters"] if d.get("blocked") else 0
    rep.check("in-flight requests are parked at the coordination gate", waiters >= inflight_n, f"waiters={waiters}")

    tfix = time.perf_counter()
    r = gw.post_json("/admin/hotfix", {})
    fix_ms = (time.perf_counter() - tfix) * 1000
    rep.check("online hotfix 200, mode=fixed", r.status == 200 and r.json().get("mode") == "fixed",
              f"status={r.status} body={r.body[:240]!r}")
    inflight_res = [f.result(timeout=15) for f in futs]
    pool.shutdown(wait=True)
    ok_inflight = all(x.status == 200 and x.body == inflight_payload for x in inflight_res)
    rep.check(f"{inflight_n} in-flight requests completed after hotfix WITHOUT resend",
              ok_inflight,
              "statuses=" + ",".join(str(x.status) for x in inflight_res) + f" fix_call={fix_ms:.0f}ms")

    # The previously hung reclaim callback must now finish and flush staged bytes.
    d = wait_diag(gw, lambda x: (
        x.get("mode") == "fixed" and not x.get("blocked")
        and (x.get("nodes") or {}).get("totals", {}).get("hung_nodes") == []
        and (((x.get("nodes") or {}).get("nodes") or [{}])[0].get("last_reclaim") or {}).get("ok") is True
        and (((x.get("nodes") or {}).get("nodes") or [{}])[0].get("last_reclaim") or {}).get("flushed_count", 0) >= 2
    ), timeout=12)
    last = (d.get("nodes", {}).get("nodes", [{}])[0].get("last_reclaim") or {})
    flushed_n = int(last.get("flushed_count", len(last.get("flushed", []))))
    rep.check("hung node-0 reclaim completed healthy and flushed 2 staged keys",
              last.get("ok") is True and flushed_n == 2,
              f"last_reclaim={json.dumps(last, ensure_ascii=False)[:400]}")

    for k in ("blk-w1", "blk-w2"):
        r = get_key(ctx, k)
        rep.check(f"hotfix reclaim persisted staged value for {k}",
                  r.status == 200 and r.body == ctx.expected[k],
                  f"status={r.status} body={r.body[:80]!r}")
    for k in ("blk-r1", "blk-r2"):
        r = get_key(ctx, k)
        rep.check(f"blocked read key {k} still served after hotfix", r.status == 200 and r.body == seeds[k])

    d = diag(gw)
    rep.check("hotfix keeps both PIDs unchanged", d["pids"] == pids_before,
              f"before={pids_before} after={d['pids']}")
    ctx.pids["after_hotfix_1"] = dict(d["pids"])
    ctx.metrics["initial_504_total"] = int(d["timeouts_504"])
    ctx.metrics["hotfix_call_ms"] = round(fix_ms, 1)


# ============================================ Phase 4: 64 big objects + load
def phase_workload(ctx: Ctx) -> None:
    rep, gw = ctx.rep, ctx.gw
    d = diag(gw)
    rep.check("system is in fixed mode for the hotfix workload", d["mode"] == "fixed", f"mode={d['mode']}")

    # ---- 64 x 256 KiB high-entropy objects (16 MiB total) ----------------
    rng = random.Random(20261210)
    entropies: List[float] = []
    t0 = time.perf_counter()
    for i in range(BIG_COUNT):
        key = f"big-{i:03d}"
        data = rng.randbytes(BIG_SIZE)
        if i == 0:
            entropies.append(shannon_entropy(data[:65536]))
        h = sha256(data)
        ctx.big_hashes[key] = h
        r = put_key(ctx, key, data, sha=h, timeout=30)
        if r.status != 201 or r.json().get("sha256") != h:
            rep.check(f"store big object {key}", False, f"status={r.status} body={r.body[:160]!r}")
            return
    store_s = time.perf_counter() - t0
    rep.check(f"stored {BIG_COUNT} x {BIG_SIZE//1024}KiB high-entropy objects", True,
              f"{store_s:.2f}s, sample Shannon H={entropies[0]:.3f} bits/byte")
    ctx.metrics["big_store"] = {"count": BIG_COUNT, "size_each": BIG_SIZE, "total_bytes": BIG_COUNT * BIG_SIZE,
                                 "seconds": round(store_s, 2), "sample_entropy_bits_per_byte": round(entropies[0], 4)}

    # Verify every big object through the API (digest + length).
    bad = []
    t0 = time.perf_counter()
    for i in range(BIG_COUNT):
        key = f"big-{i:03d}"
        r = get_key(ctx, key, timeout=30)
        if r.status != 200 or len(r.body) != BIG_SIZE or sha256(r.body) != ctx.big_hashes[key]:
            bad.append(key)
    verify_s = time.perf_counter() - t0
    rep.check("all 64 big objects read back with matching SHA-256", not bad,
              f"bad={bad[:5]} verify={verify_s:.2f}s")

    d = diag(gw)
    used = int(d["volume_bytes"])
    ctx.metrics["volume_after_big"] = d["volume"]
    rep.check("gateway volume occupancy <= 24 MiB after 16 MiB of objects",
              used <= 24 * 1024 * 1024,
              f"used={used} bytes ({used/1024/1024:.2f} MiB), limit=24 MiB")

    # ---- Healthy keys + conflict keys, and a multi-key R/W node ----------
    for i in range(8):
        hk = f"health-{i:02d}"
        hv = f"health-base-{i}".encode()
        put_key(ctx, hk, hv)
        ctx.expected[hk] = hv
        ck = f"conflict-{i:02d}"
        cv = f"conflict-base-{i}".encode()
        put_key(ctx, ck, cv)
        ctx.expected[ck] = cv

    # Node 2 holds ONE read delegation over 8 healthy keys and ONE write
    # delegation over 8 conflict keys -> a node holding multi-key R/W delegations.
    r = gw.post_json("/v1/leases", {"keys": [f"health-{i:02d}" for i in range(8)],
                                     "mode": "read", "ttl_ms": 300000, "node_id": 2})
    rep.check("node2 multi-key READ delegation over 8 healthy keys", r.status == 201,
              f"{r.status} {r.body[:200]!r}")
    h_lease = r.json()["lease"]
    r = gw.post_json("/v1/leases", {"keys": [f"conflict-{i:02d}" for i in range(8)],
                                     "mode": "write", "ttl_ms": 300000, "node_id": 2})
    rep.check("node2 multi-key WRITE delegation over 8 conflict keys", r.status == 201,
              f"{r.status} {r.body[:200]!r}")
    c_lease = r.json()["lease"]
    ctx.metrics["stale_lease_id"] = c_lease["lease_id"]
    staged_c0 = b"conflict-00-staged-on-suspended-node"
    r = gw.put_raw(f"/v1/delegated/{c_lease['lease_id']}/keys/conflict-00", staged_c0, sha=sha256(staged_c0))
    rep.check("node2 write delegation holds staged conflict change", r.status == 200, f"{r.status}")

    # Jointly-held shared caches on nodes 1 and 3 for three shared keys.
    shared_keys = [f"shared-hc-{i}" for i in range(3)]
    for k in shared_keys:
        put_key(ctx, k, f"shared-value-{k}".encode())
    r1 = gw.post_json("/v1/leases", {"keys": shared_keys, "mode": "read", "ttl_ms": 300000, "node_id": 1})
    r3 = gw.post_json("/v1/leases", {"keys": shared_keys, "mode": "read", "ttl_ms": 300000, "node_id": 3})
    rep.check("shared caches jointly held on node1+node3", r1.status == 201 and r3.status == 201,
              f"{r1.status}/{r3.status}")
    sh1 = r1.json()["lease"]

    # "健康共持缓存先失效": invalidate the joint caches BEFORE the load.
    r = gw.post_json("/admin/cache/invalidate", {"keys": shared_keys})
    inv = r.json().get("invalidation", {}) if r.status == 200 else {}
    rep.check("joint healthy shared caches invalidated first (>=6 entries)",
              r.status == 200 and int(inv.get("evicted", 0)) >= 6,
              f"evicted={inv.get('evicted')} per_node={inv.get('per_node')}")
    r = gw.get(f"/v1/delegated/{sh1['lease_id']}/keys/{shared_keys[0]}")
    rep.check("post-invalidation delegated read observes cache miss",
              r.status == 200 and r.headers.get("x-cache") == "miss",
              f"status={r.status} cache={r.headers.get('x-cache')}")

    # Suspend the multi-key R/W node; the gateway data plane must keep serving.
    r = gw.post_json("/admin/suspend-node", {"node_id": 2, "suspended": True})
    rep.check("node 2 suspended", r.status == 200 and r.json()["node"]["suspended"] is True,
              f"{r.status} {r.body[:200]!r}")
    d = wait_diag(gw, lambda x: 2 in x.get("suspended_nodes", []), timeout=5)
    rep.check("diagnostics lists suspended node 2", 2 in d.get("suspended_nodes", []),
              f"suspended={d.get('suspended_nodes')}")
    r = gw.get(f"/v1/delegated/{h_lease['lease_id']}/keys/health-00")
    rep.check("reads through suspended node fail fast with 503 while gateway stays up",
              r.status == 503, f"status={r.status} body={r.body[:160]!r}")
    r = get_key(ctx, "health-00")
    rep.check("direct gateway read of healthy key unaffected by suspended node", r.status == 200)

    # ---- Concurrent load: 350 conflict writes, 350 healthy read/write ----
    # Single-threaded async driver keeps the generator's task footprint at one
    # thread while still opening 350 simultaneous requests.
    timeout_s = ctx.load_timeout_ms / 1000.0
    ac = AsyncClient(ctx.gw.base_url)

    async def conflict_worker(i: int) -> Dict[str, Any]:
        key = f"conflict-{i % 8:02d}"
        payload = f"conflict-write-{i:04d}-".encode() * 8
        rr = await ac.request(
            "PUT", key_path(key), body=payload,
            headers={"X-SHA256": sha256(payload), "Accept": "application/octet-stream"},
            timeout=timeout_s,
        )
        return {"i": i, "status": rr.status, "ms": rr.elapsed_ms, "err": rr.error}

    cstats = burst_async(rep, "conflict-key writes", LOAD_COUNT, conflict_worker, timeout_s,
                         sla_ms=float(ctx.load_sla_ms), concurrency=ctx.load_concurrency)

    async def health_worker(i: int) -> Dict[str, Any]:
        key = f"health-{i % 8:02d}"
        if i % 2 == 0:
            rr = await ac.request(
                "GET", key_path(key),
                headers={"Accept": "application/octet-stream"}, timeout=timeout_s,
            )
            digest_ok = rr.status == 200 and sha256(rr.body) == rr.headers.get("x-sha256")
            return {"i": i, "status": rr.status if digest_ok else 500, "ms": rr.elapsed_ms,
                    "err": rr.error or ("digest" if not digest_ok else None)}
        payload = f"health-write-{i:04d}-".encode() * 6
        rr = await ac.request(
            "PUT", key_path(key), body=payload,
            headers={"X-SHA256": sha256(payload), "Accept": "application/octet-stream"},
            timeout=timeout_s,
        )
        return {"i": i, "status": rr.status, "ms": rr.elapsed_ms, "err": rr.error}

    hstats = burst_async(rep, "healthy-key read/write", LOAD_COUNT, health_worker, timeout_s,
                         sla_ms=float(ctx.load_sla_ms), concurrency=ctx.load_concurrency)

    # Integrity of every hot key after the burst; snapshot final bytes so the
    # post-restart retention check compares against the actual final versions.
    bad = []
    for i in range(8):
        for prefix in ("conflict", "health"):
            key = f"{prefix}-{i:02d}"
            r = get_key(ctx, key, timeout=10)
            if r.status != 200 or sha256(r.body) != r.headers.get("x-sha256"):
                bad.append(key)
            else:
                ctx.expected[key] = r.body
    rep.check("all conflict/healthy keys readable with valid digest after load", not bad, f"bad={bad}")

    # Resource budgets (peak RSS is cumulative for the long-lived gateway).
    d = diag(gw)
    max_rss = int(d.get("max_rss_bytes") or 0)
    cur_rss = int(d.get("rss_bytes") or 0)
    ctx.metrics["gateway_rss"] = {"current_bytes": cur_rss, "peak_bytes": max_rss,
                                  "peak_mib": round(max_rss / 1024 / 1024, 2)}
    rep.check("gateway peak RSS <= 64 MiB", max_rss <= 64 * 1024 * 1024,
              f"peak={max_rss/1024/1024:.2f} MiB current={cur_rss/1024/1024:.2f} MiB")
    used = int(d["volume_bytes"])
    rep.check("volume still <= 24 MiB after 700 load ops", used <= 24 * 1024 * 1024,
              f"used={used/1024/1024:.2f} MiB")
    ctx.metrics["volume_after_load"] = d["volume"]

    # Diagnostics remains responsive after the burst.
    t0 = time.perf_counter()
    rr = gw.get("/diagnostics", timeout=5)
    rep.check("diagnostics responsive after load", rr.status == 200 and (time.perf_counter() - t0) < 2.0)

    # Resume node 2 so the restart phase starts from a clean fleet (state itself
    # is in-memory and is wiped by the restart anyway).
    gw.post_json("/admin/suspend-node", {"node_id": 2, "suspended": False})
    ctx.metrics["load"] = {"conflict": {k: cstats[k] for k in ("count", "p99_ms", "max_ms", "failures")},
                           "healthy": {k: hstats[k] for k in ("count", "p99_ms", "max_ms", "failures")}}


# ============================================ Phase 5: original-volume restart
def phase_restart(ctx: Ctx, restart_fn) -> None:
    rep, gw = ctx.rep, ctx.gw
    d = diag(gw)
    pids_pre = dict(d["pids"])
    ctx.pids["restart_pre"] = pids_pre

    restart_fn()  # supervisor restart OR `docker compose restart` OR skip
    if restart_fn is None:
        rep.skipped("original-volume restart", "external mode without --compose; persistence not restart-verified")
        return

    d = diag(gw)
    ctx.pids["restart_post"] = dict(d["pids"])
    if ctx.standalone and ctx.sup:
        rep.check("restart spawned fresh gateway PID", d["pids"]["gateway"] == ctx.sup.gw.pid
                  and d["pids"]["gateway"] != pids_pre["gateway"],
                  f"pre={pids_pre['gateway']} post={d['pids']['gateway']}")
        rep.check("restart spawned fresh node PID", d["pids"]["nodes"] == ctx.sup.nd.pid
                  and d["pids"]["nodes"] != pids_pre["nodes"],
                  f"pre={pids_pre['nodes']} post={d['pids']['nodes']}")
    else:
        rep.check("stack healthy after compose restart", d["mode"] in ("initial", "fixed"))

    # Data preservation: all 64 big objects + saved small values.
    bad_big = []
    for key, h in ctx.big_hashes.items():
        r = get_key(ctx, key, timeout=30)
        if r.status != 200 or sha256(r.body) != h:
            bad_big.append(key)
    rep.check("64 big objects survive original-volume restart", not bad_big, f"bad={bad_big[:5]}")
    missing = []
    for key, val in ctx.expected.items():
        r = get_key(ctx, key, timeout=10)
        if r.status != 200 or r.body != val:
            missing.append((key, r.status))
    rep.check(f"{len(ctx.expected)} tracked key values survive restart", not missing, f"mismatch={missing[:5]}")

    # Direct volume inspection in standalone mode.
    if ctx.sup:
        vol = ctx.sup.run_dir / "volume"
        meta = json.loads((vol / "meta.json").read_text(encoding="utf-8"))
        files = list((vol / "data").glob("*.bin"))
        total = sum(p.stat().st_size for p in vol.rglob("*") if p.is_file())
        rep.check("volume meta fence epoch persisted and advanced on reboot",
                  int(meta["fence_epoch"]) >= 2, f"fence_epoch={meta['fence_epoch']}")
        missing_big_files = [
            f"big-{i:03d}" for i in range(BIG_COUNT)
            if not (vol / "data" / f"{sha256(f'big-{i:03d}'.encode())[:32]}.bin").exists()
        ]
        rep.check("volume files on disk: all 64 big objects present by key id",
                  not missing_big_files, f"missing={missing_big_files[:5]}")
        rep.check("volume directory on disk <= 24 MiB", total <= 24 * 1024 * 1024,
                  f"bytes={total} ({total/1024/1024:.2f} MiB)")
        ctx.metrics["disk_volume_bytes"] = total

    # Fencing: pre-restart leases must be rejected on writeback/read.
    # Re-create a lease before restart? The blockage-phase lease ids are gone with
    # the old process; use the known ids captured in metrics? We kept none; create
    # a lease now, then... simpler: old lease ids from phase 3 are not stored in
    # ctx; the unknown-lease path is exercised with a random stale id plus the
    # lease created pre-restart is tested via ctx.metrics if available.
    stale_id = ctx.metrics.get("stale_lease_id") or ("old-" + uuid.uuid4().hex)
    r = gw.post_json(f"/v1/leases/{stale_id}/writeback", {})
    rep.check("writeback with post-recovery unknown/stale lease -> 409 (fencing)",
              r.status == 409 and r.json().get("error") in ("unknown_lease", "lease_expired", "lease_revoked", "lease_committed"),
              f"status={r.status} body={r.body[:200]!r}")

    # New delegation works against the persisted, fenced volume.
    r = gw.post_json("/v1/leases", {"keys": ["big-000"], "mode": "read", "ttl_ms": 30000, "node_id": 1})
    rep.check("new read delegation after restart works", r.status == 201, f"{r.status} {r.body[:200]!r}")
    nl = r.json()["lease"]
    r = gw.get(f"/v1/delegated/{nl['lease_id']}/keys/big-000", timeout=30)
    rep.check("post-restart delegated read serves 256KiB object via node",
              r.status == 200 and len(r.body) == BIG_SIZE and sha256(r.body) == ctx.big_hashes["big-000"],
              f"status={r.status} cache={r.headers.get('x-cache')}")
    d = diag(gw)
    rep.check("diagnostics fence epoch persisted and advanced (>=2)",
              int(d["leases"]["fence_epoch"]) >= 2,
              f"fence={d['leases']['fence_epoch']}")


# ============================================ Phase 6: rollback reproduces 504
def phase_rollback(ctx: Ctx) -> None:
    rep, gw = ctx.rep, ctx.gw
    d = diag(gw)
    pids_gen = dict(d["pids"])
    ctx.pids["rollback_before"] = pids_gen

    # Fresh multi-key scenario on node 0 over keys carrying the NEW values.
    rb_w_key, rb_r_key = "rb-conflict", "rb-health"
    rb_new = b"rb-rollback-new-value-" + uuid.uuid4().hex[:8].encode()
    rb_health_val = b"rb-health-retained-value"
    put_key(ctx, rb_w_key, rb_new)
    put_key(ctx, rb_r_key, rb_health_val)
    ctx.expected[rb_w_key] = rb_new
    ctx.expected[rb_r_key] = rb_health_val

    r = gw.post_json("/v1/leases", {"keys": [rb_r_key], "mode": "read", "ttl_ms": 120000, "node_id": 0})
    rb_r = r.json()["lease"]
    r = gw.post_json("/v1/leases", {"keys": [rb_w_key], "mode": "write", "ttl_ms": 120000, "node_id": 0})
    rb_w = r.json()["lease"]
    rb_staged = b"rb-conflict-staged-through-rollback-callback"
    r = gw.put_raw(f"/v1/delegated/{rb_w['lease_id']}/keys/{rb_w_key}", rb_staged, sha=sha256(rb_staged))
    rep.check("rollback scenario: stage on node0 write lease", r.status == 200, f"{r.status}")

    r = gw.post_json("/admin/rollback", {
        "node_id": 0, "keys": [rb_w_key, rb_r_key],
        "lease_ids": [rb_w["lease_id"], rb_r["lease_id"]],
    })
    rep.check("rollback to initial mode 200 and re-arms blockage",
              r.status == 200 and r.json().get("mode") == "initial"
              and r.json()["blockage"]["state"] == "active",
              f"{r.status} {r.body[:240]!r}")

    d = wait_diag(gw, lambda x: x.get("mode") == "initial" and bool(x.get("blocked")), timeout=6)
    rep.check("rollback diagnostics: mode=initial, blocked node0+keys",
              d["mode"] == "initial" and d["blocked_node_ids"] == [0]
              and set(d["blocked_keys"]) == {rb_w_key, rb_r_key},
              f"mode={d['mode']} blocked={d['blocked']}")
    rep.check("rollback does NOT change either PID", d["pids"] == pids_gen,
              f"before={pids_gen} after={d['pids']}")

    t504 = int(d["timeouts_504"])
    r1 = gw.get(key_path("after-rollback-missing-" + uuid.uuid4().hex[:8]), timeout=15)
    r2 = gw.put_raw(key_path("after-rollback-create-" + uuid.uuid4().hex[:8]), b"rb-create",
                    sha=sha256(b"rb-create"), timeout=15)
    rep.check("rollback reproduces 504 on missing-key read", r1.status == 504,
              f"status={r1.status} body={r1.body[:120]!r}")
    rep.check("rollback reproduces 504 on key write", r2.status == 504,
              f"status={r2.status} body={r2.body[:120]!r}")
    d = wait_diag(gw, lambda x: int(x["timeouts_504"]) >= t504 + 2, timeout=8)
    rep.check("504 counter grows again after rollback", int(d["timeouts_504"]) >= t504 + 2,
              f"from {t504} to {d['timeouts_504']}")
    rep.check("PIDs still unchanged after reproduced 504s", d["pids"] == pids_gen, f"pids={d['pids']}")

    # New values are retained on the original volume (disk-level proof).
    if ctx.sup:
        vol = ctx.sup.run_dir / "volume"
        data_dir = vol / "data"

        def disk_bytes(key: str) -> bytes:
            kid = sha256(key.encode())[:32]
            return (data_dir / f"{kid}.bin").read_bytes()

        rep.check("rollback leaves new rb-conflict value committed on disk",
                  disk_bytes(rb_w_key) == rb_new, "disk file differs")
        missing_big = [
            f"big-{i:03d}" for i in range(BIG_COUNT)
            if not (data_dir / f"{sha256(f'big-{i:03d}'.encode())[:32]}.bin").exists()
        ]
        rep.check("rollback leaves all 64 big objects on disk", not missing_big, f"missing={missing_big[:5]}")
        total = sum(p.stat().st_size for p in vol.rglob("*") if p.is_file())
        rep.check("volume remains within 24 MiB after rollback", total <= 24 * 1024 * 1024,
                  f"{total/1024/1024:.2f} MiB")

    # Re-apply hotfix (still same PIDs) and prove rolled-back values are served.
    r = gw.post_json("/admin/hotfix", {})
    rep.check("second hotfix after rollback -> fixed", r.status == 200 and r.json().get("mode") == "fixed",
              f"{r.status}")
    d = wait_diag(gw, lambda x: x.get("mode") == "fixed" and not x.get("blocked")
                  and (((x.get("nodes") or {}).get("nodes") or [{}])[0].get("last_reclaim") or {}).get("ok") is True,
                  timeout=12)
    rep.check("second hotfix keeps both PIDs identical", d["pids"] == pids_gen,
              f"pids={d['pids']} vs {pids_gen}")
    r = get_key(ctx, rb_w_key)
    rep.check("rollback retained new value; hotfix flush landed staged value",
              r.status == 200 and r.body == rb_staged, f"status={r.status} body={r.body[:80]!r}")
    r = get_key(ctx, rb_r_key)
    rep.check("rollback retained healthy key value", r.status == 200 and r.body == rb_health_val)
    r = get_key(ctx, "big-000", timeout=30)
    rep.check("big object still served after rollback/hotfix cycle",
              r.status == 200 and sha256(r.body) == ctx.big_hashes["big-000"])

    d = diag(gw)
    ctx.pids["final"] = dict(d["pids"])
    ctx.metrics["final"] = {
        "mode": d["mode"], "pids": d["pids"],
        "volume_bytes": d["volume_bytes"],
        "disk_reads": d["disk_reads"],
        "intercepted": d["intercepted"],
        "timeouts_504_total": d["timeouts_504"],
        "max_rss_bytes": d.get("max_rss_bytes"),
        "responses": d.get("responses"),
    }

