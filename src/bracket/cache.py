"""Store in front of the counters: a bounded LRU shelf of cell stats.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  Entries are keyed by the
    composite ``(kind, value)`` pair, so equal values in different families
    never overwrite each other.  The shelf never holds more than
    ``capacity`` live entries; the least-recently-used entry is evicted first.
``lookup(kind, value, meter=None) -> dict | None``
    The stored stat slot, or ``None`` when absent; updates LRU order and the
    hit/miss counters.
``store(kind, value, stat, meter=None) -> None``
    Stores a defensive copy of ``stat`` (``{"n": int, "top": [...]}``).
``peek(kind, value) -> dict | None``
    Reads without touching LRU order or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in LRU order (most-recently-used last).
``dump() -> bytes``
    Deterministic encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 28
HEADER = b"TBC2"


class Cache:
    """Bounded front store of per-cell counters."""

    def __init__(self, index=None, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        # composite key -> {"kind", "value", "n", "top"}
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    @staticmethod
    def _key(kind, value):
        return (kind, value)

    def lookup(self, kind, value, meter=None):
        key = self._key(kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        key = self._key(kind, value)
        self._items[key] = {
            "kind": kind,
            "value": value,
            "n": int(stat["n"]),
            "top": list(stat.get("top", [])),
        }
        # A (re)stored entry is the most recently used.
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)
        return None

    def peek(self, kind, value):
        return self._items.get(self._key(kind, value))

    def clear(self):
        self._items.clear()

    def __len__(self):
        return len(self._items)

    def entries(self):
        return [(slot["kind"], slot["value"], slot["n"], list(slot["top"]))
                for slot in self._items.values()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
