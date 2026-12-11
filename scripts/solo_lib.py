"""Helpers for the GSB solo acceptance check (HTTP client, report, supervisors)."""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import http.client
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@dataclass
class Response:
    status: int
    headers: Dict[str, str]
    body: bytes
    elapsed_ms: float
    error: Optional[str] = None

    def json(self) -> Any:
        if not self.body:
            return {}
        return json.loads(self.body.decode("utf-8"))


class Client:
    """Thread-safe thin HTTP client (a fresh connection per request)."""

    def __init__(self, base_url: str, token: Optional[str] = None, timeout: float = 15.0):
        u = urlparse(base_url)
        self.host = u.hostname or "127.0.0.1"
        self.port = u.port or (443 if u.scheme == "https" else 80)
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
    ) -> Response:
        hdrs: Dict[str, str] = {"Accept": "application/json"}
        if body is not None:
            hdrs["Content-Length"] = str(len(body))
        if self.token:
            hdrs["X-Internal-Token"] = self.token
        if headers:
            hdrs.update(headers)
        t0 = time.perf_counter()
        try:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout or self.timeout)
            conn.request(method, path, body=body, headers=hdrs)
            r = conn.getresponse()
            data = r.read()
            rh = {k.lower(): v for k, v in r.getheaders()}
            conn.close()
            return Response(r.status, rh, data, (time.perf_counter() - t0) * 1000)
        except Exception as exc:  # noqa: BLE001
            return Response(0, {}, b"", (time.perf_counter() - t0) * 1000, repr(exc))

    def get(self, path: str, timeout: Optional[float] = None, **kw) -> Response:
        return self.request("GET", path, timeout=timeout, **kw)

    def post_json(self, path: str, obj: Any = None, **kw) -> Response:
        body = json.dumps(obj or {}, ensure_ascii=False).encode("utf-8")
        h = {"Content-Type": "application/json"}
        h.update(kw.pop("headers", None) or {})
        return self.request("POST", path, body=body, headers=h, **kw)

    def put_raw(self, path: str, data: bytes, sha: Optional[str] = None, **kw) -> Response:
        h = dict(kw.pop("headers", None) or {})
        if sha:
            h["X-SHA256"] = sha
        return self.request("PUT", path, body=data, headers=h, **kw)


class Report:
    def __init__(self, out_dir: Path):
        self.out_dir = out_dir
        self.cases: List[Dict[str, Any]] = []
        self.metrics: Dict[str, Any] = {}
        self.started = time.time()
        self._lock = threading.Lock()

    def check(self, name: str, ok: bool, detail: str = "", **extra: Any) -> bool:
        rec = {
            "name": name,
            "ok": bool(ok),
            "detail": str(detail)[:2000],
            "at_ms": round((time.time() - self.started) * 1000, 1),
        }
        rec.update(extra)
        with self._lock:
            self.cases.append(rec)
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}" + (f" -- {detail}" if detail and not ok else ""), flush=True)
        return bool(ok)

    def skipped(self, name: str, detail: str = "") -> None:
        with self._lock:
            self.cases.append({"name": name, "ok": True, "skipped": True, "detail": detail})
        print(f"  [SKIP] {name} -- {detail}", flush=True)

    @property
    def failures(self) -> List[Dict[str, Any]]:
        return [c for c in self.cases if not c["ok"]]

    def write(self, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        summary = {
            "total": len(self.cases),
            "passed": sum(1 for c in self.cases if c["ok"] and not c.get("skipped")),
            "failed": len(self.failures),
            "skipped": sum(1 for c in self.cases if c.get("skipped")),
            "duration_s": round(time.time() - self.started, 2),
            "metrics": self.metrics,
            "cases": self.cases,
        }
        if extra:
            summary.update(extra)
        (self.out_dir / "report.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        with open(self.out_dir / "cases.jsonl", "w", encoding="utf-8") as fh:
            for c in self.cases:
                fh.write(json.dumps(c, ensure_ascii=False) + "\n")
        md = self._markdown(summary)
        (self.out_dir / "report.md").write_text(md, encoding="utf-8")
        results_dir = ROOT / "results"
        results_dir.mkdir(exist_ok=True)
        (results_dir / "selfcheck-report.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        (results_dir / "selfcheck-report.md").write_text(md, encoding="utf-8")
        return summary

    def _markdown(self, s: Dict[str, Any]) -> str:
        lines = [
            "# GSB solo acceptance check report",
            "",
            f"- duration: {s['duration_s']}s",
            f"- cases: {s['passed']} passed, {s['failed']} failed, {s['skipped']} skipped (total {s['total']})",
            f"- result: **{'PASS' if s['failed'] == 0 else 'FAIL'}**",
            "",
            "## Metrics",
            "",
            "```json",
            json.dumps(s["metrics"], ensure_ascii=False, indent=2)[:6000],
            "```",
            "",
            "## Cases",
            "",
            "| # | result | case | detail |",
            "|---|--------|------|--------|",
        ]
        for i, c in enumerate(self.cases, 1):
            badge = "SKIP" if c.get("skipped") else ("PASS" if c["ok"] else "FAIL")
            detail = (c.get("detail") or "").replace("|", "\\|").replace("\n", " ")[:160]
            lines.append(f"| {i} | {badge} | {c['name']} | {detail} |")
        lines.append("")
        return "\n".join(lines)


class ProcessSupervisor:
    """Spawn/restart the two services from the workspace source tree."""

    def __init__(self, out_dir: Path, token: str, data_timeout_ms: int = 2500,
                 server_workers: int = 80):
        self.out_dir = out_dir
        self.run_dir = out_dir / "run"
        self.log_dir = out_dir / "logs"
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.token = token
        self.gw_port = free_port()
        self.node_port = free_port()
        self.data_timeout_ms = data_timeout_ms
        self.server_workers = server_workers
        self.gw: Optional[subprocess.Popen] = None
        self.nd: Optional[subprocess.Popen] = None
        self.gw_log = open(self.log_dir / "gateway.log", "wb")
        self.nd_log = open(self.log_dir / "nodes.log", "wb")

    @property
    def gateway_url(self) -> str:
        return f"http://127.0.0.1:{self.gw_port}"

    @property
    def nodes_url(self) -> str:
        return f"http://127.0.0.1:{self.node_port}"

    def _env(self) -> Dict[str, str]:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env.update({
            "PYTHONUNBUFFERED": "1",
            "GATEWAY_HOST": "127.0.0.1",
            "GATEWAY_PORT": str(self.gw_port),
            "NODES_HOST": "127.0.0.1",
            "NODES_PORT": str(self.node_port),
            "NODES_BASE_URL": self.nodes_url,
            "GATEWAY_BASE_URL": self.gateway_url,
            "VOLUME_DIR": str(self.run_dir / "volume"),
            "NODES_STATE_DIR": str(self.run_dir / "nodes"),
            "INTERNAL_TOKEN": self.token,
            "GW_DATA_TIMEOUT_MS": str(self.data_timeout_ms),
            "GSB_SERVER_WORKERS": str(self.server_workers),
            "GSB_HTTP_LOG": "0",
        })
        return env

    def start_nodes(self) -> None:
        self.nd = subprocess.Popen(
            [sys.executable, "-m", "nodes.node_service"],
            cwd=str(ROOT), env=self._env(), stdout=self.nd_log, stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def start_gateway(self) -> None:
        self.gw = subprocess.Popen(
            [sys.executable, "-m", "gateway.server"],
            cwd=str(ROOT), env=self._env(), stdout=self.gw_log, stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def start(self) -> None:
        self.start_nodes()
        wait_health(Client(self.nodes_url, timeout=2), "nodes", 20)
        self.start_gateway()
        wait_health(Client(self.gateway_url, timeout=2), "gateway", 20)

    @staticmethod
    def _stop_one(p: Optional[subprocess.Popen]) -> None:
        if p is None:
            return
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait(timeout=5)

    def stop(self) -> None:
        self._stop_one(self.gw)
        self._stop_one(self.nd)
        try:
            self.gw_log.close()
            self.nd_log.close()
        except Exception:
            pass

    def restart(self) -> None:
        """Original-volume restart: same directories and ports, new processes."""
        self._stop_one(self.gw)
        self._stop_one(self.nd)
        # Reopen log files (they were closed? no, keep handles open; Popen keeps fd).
        self.start_nodes()
        wait_health(Client(self.nodes_url, timeout=2), "nodes", 20)
        self.start_gateway()
        wait_health(Client(self.gateway_url, timeout=2), "gateway", 20)


def wait_health(client: Client, name: str, timeout_s: float = 20.0) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        r = client.get("/health")
        if r.status == 200:
            return
        last = r.error or f"status={r.status}"
        time.sleep(0.15)
    raise RuntimeError(f"service {name} did not become healthy: {last}")


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    k = min(len(xs) - 1, int(round((p / 100.0) * (len(xs) - 1))))
    return xs[k]


def sha256(b: bytes) -> str:
    import hashlib
    return hashlib.sha256(b).hexdigest()


def key_path(key: str) -> str:
    from urllib.parse import quote
    return "/v1/keys/" + quote(key, safe="")


def shannon_entropy(b: bytes) -> float:
    import math
    from collections import Counter
    if not b:
        return 0.0
    c = Counter(b)
    n = len(b)
    return -sum((v / n) * math.log2(v / n) for v in c.values())


# ---------------------------------------------------------------------------
# Single-threaded async load driver: 350 concurrent requests from ONE process
# task, so the generator itself does not exhaust a PID-capped cgroup.
# ---------------------------------------------------------------------------
import asyncio


class AsyncClient:
    """Minimal async HTTP/1.1 client (Connection: close, one request/conn)."""

    def __init__(self, base_url: str):
        u = urlparse(base_url)
        self.host = u.hostname or "127.0.0.1"
        self.port = u.port or 80

    async def request(self, method: str, path: str, body: Optional[bytes] = None,
                      headers: Optional[Dict[str, str]] = None,
                      timeout: float = 0.1) -> Response:
        import asyncio as _aio
        hdrs = {
            "Host": f"{self.host}:{self.port}",
            "Accept": "application/json",
            "Connection": "close",
        }
        if body is not None:
            hdrs["Content-Length"] = str(len(body))
        if headers:
            hdrs.update(headers)
        loop = _aio.get_running_loop()
        t0 = loop.time()
        try:
            async with _aio.timeout(timeout):
                reader, writer = await _aio.open_connection(self.host, self.port)
                try:
                    head = f"{method} {path} HTTP/1.1\r\n".encode("ascii")
                    for k, v in hdrs.items():
                        head += f"{k}: {v}\r\n".encode("ascii")
                    writer.write(head + b"\r\n" + (body or b""))
                    await writer.drain()
                    chunks: List[bytes] = []
                    while True:
                        chunk = await reader.read(65536)
                        if not chunk:
                            break
                        chunks.append(chunk)
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except Exception:
                        pass
            raw = b"".join(chunks)
            elapsed = (loop.time() - t0) * 1000
            head_bytes, _, resp_body = raw.partition(b"\r\n\r\n")
            lines = head_bytes.split(b"\r\n")
            status = int(lines[0].split()[1])
            rh: Dict[str, str] = {}
            for line in lines[1:]:
                if b":" in line:
                    k, v = line.split(b":", 1)
                    rh[k.decode("ascii", "replace").lower()] = v.strip().decode("ascii", "replace")
            return Response(status, rh, resp_body, elapsed, None)
        except _aio.TimeoutError:
            return Response(0, {}, b"", (loop.time() - t0) * 1000, "async-timeout")
        except Exception as exc:  # noqa: BLE001
            return Response(0, {}, b"", (loop.time() - t0) * 1000, repr(exc))


def burst_async(rep: "Report", name: str, n: int, worker, timeout_s: float,
                sla_ms: Optional[float] = None, concurrency: Optional[int] = None) -> Dict[str, Any]:
    """Run ``n`` async workers as one burst; record latency and zero failures.

    ``concurrency`` bounds simultaneous in-flight workers via a semaphore; the
    per-request deadline inside ``worker`` starts after the semaphore is taken,
    so client-side queueing is not counted against the 100ms operation SLA.
    ``concurrency=None`` means all ``n`` fire at once (the spec's full burst).
    """
    limit = concurrency or n
    sem = asyncio.Semaphore(limit)

    async def guarded(i: int):
        async with sem:
            return await worker(i)

    async def _run() -> List[Dict[str, Any]]:
        tasks = [asyncio.create_task(guarded(i)) for i in range(n)]
        return await asyncio.gather(*tasks)

    t0 = time.perf_counter()
    results = asyncio.run(_run())
    wall_ms = (time.perf_counter() - t0) * 1000
    lat = [float(r.get("ms", 0.0)) for r in results]
    failures = [r for r in results if r.get("status") != 200 and r.get("status") != 201]
    stats = {
        "name": name, "count": n, "concurrency": limit, "wall_ms": round(wall_ms, 1),
        "p50_ms": round(percentile(lat, 50), 2), "p95_ms": round(percentile(lat, 95), 2),
        "p99_ms": round(percentile(lat, 99), 2), "max_ms": round(max(lat or [0]), 2),
        "failures": len(failures),
        "socket_timeouts": sum(1 for r in results if "timeout" in str(r.get("err", "")).lower()),
        "failure_sample": failures[:3],
        "client_deadline_ms": timeout_s * 1000,
        "driver": "asyncio-single-thread",
    }
    rep.metrics.setdefault("loads", []).append(
        {k: v for k, v in stats.items() if k != "failure_sample"})
    rep.check(f"{name}: {n} ops (concurrency {limit}), zero failures (deadline {int(timeout_s*1000)}ms)",
              not failures, f"failures={len(failures)} sample={failures[:2]}",
              latency={k: stats[k] for k in ("p50_ms", "p95_ms", "p99_ms", "max_ms")})
    if sla_ms is not None:
        rep.check(f"{name}: p99 latency <= {sla_ms:.0f}ms", stats["p99_ms"] <= sla_ms,
                  f"p99={stats['p99_ms']} max={stats['max_ms']}")
    return stats
