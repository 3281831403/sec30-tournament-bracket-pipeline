"""Store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes``
    Encoding of :meth:`entries`.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 28
HEADER = b"TBC1"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get(value)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        self._items[value] = {"kind": kind, "n": int(stat["n"]),
                              "top": list(stat["top"])}

    def peek(self, kind, value):
        return self._items.get(value)

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], value, slot["n"], slot["top"])
                for value, slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
