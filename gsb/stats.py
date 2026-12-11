"""Small thread-safe cumulative counters used by diagnostics."""

from __future__ import annotations

import threading
from collections import Counter
from typing import Dict, Any


class Stats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counters: Counter = Counter()
        self.responses: Counter = Counter()

    def inc(self, name: str, n: int = 1) -> None:
        with self._lock:
            self.counters[name] += n

    def note_response(self, status: int | str) -> None:
        with self._lock:
            self.responses[str(status)] += 1
            self.counters["requests_total"] += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "counters": dict(self.counters),
                "responses": dict(self.responses),
                "requests_total": self.counters.get("requests_total", 0),
            }

    def get(self, name: str) -> int:
        with self._lock:
            return self.counters.get(name, 0)
