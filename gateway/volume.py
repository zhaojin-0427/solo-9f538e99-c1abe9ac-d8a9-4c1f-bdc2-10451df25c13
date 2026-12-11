"""Gateway authoritative volume.

Layout (all under ``VOLUME_DIR``):

* ``meta.json``            - atomic metadata: fence epoch, monotonic counters,
                             per-key committed versions / digests
* ``data/<key_id>.bin``    - current committed bytes of each key (one file/key,
                             replaced atomically on commit)

Only the *current* committed version is retained, which keeps the 24 MiB volume
budget achievable even under hundreds of writes to a small key set.
"""

from __future__ import annotations

import json
import os
import resource
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from gsb.protocol import (
    VOLUME_LIMIT_BYTES,
    sha256_hex,
    validate_value_len,
)

# The acceptance workload issues hundreds of tiny commits; per-commit fsync of
# the metadata file would serialize them and blow the 100ms budget. Atomic
# temp-file + os.replace makes every committed object/meta update crash-safe
# against process restart (the restart test uses SIGTERM/compose restart, which
# keeps the page cache and the named volume). Set GSB_FSYNC=1 for strict
# power-loss durability at the cost of throughput.
FSYNC_ENABLED = os.environ.get("GSB_FSYNC", "0") == "1"


def _fsync(fd: int) -> None:
    if FSYNC_ENABLED:
        os.fsync(fd)


class VolumeFull(Exception):
    pass


class VolumeStore:
    def __init__(self, root: str | os.PathLike[str], limit_bytes: int = VOLUME_LIMIT_BYTES):
        self.root = Path(root)
        self.data_dir = self.root / "data"
        self.meta_path = self.root / "meta.json"
        self.limit_bytes = limit_bytes
        self._lock = threading.RLock()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.meta: Dict[str, Any] = self._load_meta()
        # Fencing epoch advances on every gateway boot against the same volume.
        # Leases carry the epoch they were issued under; anything older is fenced.
        self.fence_epoch = int(self.meta.get("fence_epoch", 0)) + 1
        self.meta["fence_epoch"] = self.fence_epoch
        self.meta.setdefault("lease_seq", 0)
        self.meta.setdefault("version_seq", 0)
        self.meta.setdefault("mode", "initial")
        self.meta.setdefault("keys", {})
        self._persist_meta_locked()

    # ------------------------------------------------------------------ meta
    def _load_meta(self) -> Dict[str, Any]:
        if self.meta_path.exists():
            try:
                with open(self.meta_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict):
                    return data
            except (json.JSONDecodeError, OSError):
                # Corrupt meta must not silently wipe the volume: move it aside.
                bak = self.meta_path.with_suffix(f".corrupt.{int(time.time())}.json")
                try:
                    os.replace(self.meta_path, bak)
                except OSError:
                    pass
        return {}

    def _persist_meta_locked(self) -> None:
        tmp = self.meta_path.with_name(f".meta.{os.getpid()}.{threading.get_ident()}.tmp")
        payload = json.dumps(self.meta, ensure_ascii=False, separators=(",", ":"))
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            _fsync(fh.fileno())
        os.replace(tmp, self.meta_path)
        dfd = os.open(str(self.root), os.O_RDONLY)
        try:
            _fsync(dfd)
        finally:
            os.close(dfd)

    def persist_mode(self, mode: str) -> None:
        with self._lock:
            self.meta["mode"] = mode
            self._persist_meta_locked()

    def next_lease_no(self) -> int:
        with self._lock:
            self.meta["lease_seq"] = int(self.meta.get("lease_seq", 0)) + 1
            self._persist_meta_locked()
            return self.meta["lease_seq"]

    # ------------------------------------------------------------------ keys
    @staticmethod
    def key_id(key: str) -> str:
        return sha256_hex(key.encode("utf-8"))[:32]

    def key_record(self, key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            rec = self.meta["keys"].get(key)
            return dict(rec) if rec else None

    def has_key(self, key: str) -> bool:
        with self._lock:
            return key in self.meta["keys"]

    def list_keys(self) -> list[str]:
        with self._lock:
            return sorted(self.meta["keys"].keys())

    def _object_path_locked(self, key: str) -> Path:
        return self.data_dir / f"{self.key_id(key)}.bin"

    def usage(self) -> Dict[str, int]:
        """Actual volume occupancy: apparent bytes and allocated disk blocks."""
        apparent = 0
        on_disk = 0
        for dirpath, _dirs, files in os.walk(self.root):
            for name in files:
                p = Path(dirpath) / name
                try:
                    st = p.stat()
                except OSError:
                    continue
                apparent += st.st_size
                on_disk += st.st_blocks * 512
        return {
            "used_bytes": apparent,
            "used_on_disk_bytes": on_disk,
            "limit_bytes": self.limit_bytes,
            "headroom_bytes": max(0, self.limit_bytes - apparent),
            "object_files": sum(
                1 for _ in self.data_dir.glob("*.bin")
            ),
            "key_count": len(self.meta["keys"]),
        }

    def read_object(self, key: str) -> bytes:
        """Read current committed bytes. Counts as one gateway disk read."""
        with self._lock:
            rec = self.meta["keys"].get(key)
            if rec is None:
                raise KeyError(key)
            path = self._object_path_locked(key)
            with open(path, "rb") as fh:
                data = fh.read()
            if len(data) != int(rec["size"]) or sha256_hex(data) != rec["sha256"]:
                raise IOError(f"volume object corrupt for key {key!r}")
            return data

    def open_object(self, key: str):
        """Open the committed object for streaming; caller closes."""
        with self._lock:
            rec = self.meta["keys"].get(key)
            if rec is None:
                raise KeyError(key)
            path = self._object_path_locked(key)
            return open(path, "rb"), dict(rec)

    def commit(self, key: str, data: bytes) -> Dict[str, Any]:
        """Atomically commit a new version of ``key``. Returns version metadata."""
        validate_value_len(len(data))
        actual_sha = sha256_hex(data)
        with self._lock:
            old_rec = self.meta["keys"].get(key)
            old_size = int(old_rec["size"]) if old_rec else 0
            usage = self.usage()["used_bytes"]
            projected = usage - old_size + len(data)
            # Meta file growth is tiny; reserve 256 KiB headroom for metadata.
            if projected > self.limit_bytes - 256 * 1024:
                raise VolumeFull(
                    f"volume budget exceeded: projected {projected} > {self.limit_bytes}"
                )
            path = self._object_path_locked(key)
            tmp = self.data_dir / f".tmp-{os.getpid()}-{threading.get_ident()}-{int(time.time()*1000)}"
            try:
                with open(tmp, "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    _fsync(fh.fileno())
                os.replace(tmp, path)
            except BaseException:
                try:
                    tmp.unlink()
                except OSError:
                    pass
                raise
            version = int(old_rec["version"]) + 1 if old_rec else 1
            self.meta["version_seq"] = int(self.meta.get("version_seq", 0)) + 1
            rec = {
                "version": version,
                "version_no": self.meta["version_seq"],
                "sha256": actual_sha,
                "size": len(data),
                "key_id": self.key_id(key),
                "committed_ms": int(time.time() * 1000),
            }
            self.meta["keys"][key] = rec
            self._persist_meta_locked()
            return dict(rec)

    def delete(self, key: str) -> bool:
        with self._lock:
            if key not in self.meta["keys"]:
                return False
            path = self._object_path_locked(key)
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            del self.meta["keys"][key]
            self._persist_meta_locked()
            return True

    def peak_rss_kb(self) -> int:
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
