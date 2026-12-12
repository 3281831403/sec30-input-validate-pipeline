"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  Capacity 0 disables the
    store; capacity 1 keeps only the most recent key.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat`` under the composite ``(kind, value)`` key.
``peek(kind, value) -> dict | None``
    Reads without touching LRU order or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in LRU order.
``dump() -> bytes``
    Encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"IPC1"


class Cache:
    """Front store of per-key counters with LRU eviction."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        if self._capacity == 0:
            bump(meter, "cache_misses")
            return None
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        # Refresh recency on a hit.
        self._items.move_to_end((kind, value))
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        payload = {"kind": kind, "n": int(stat["n"]),
                   "top": list(stat["top"])}
        if key in self._items:
            self._items[key] = payload
            self._items.move_to_end(key)
        else:
            self._items[key] = payload
            while len(self._items) > self._capacity:
                self._items.pop(next(iter(self._items)))

    def peek(self, kind, value):
        return self._items.get((kind, value))

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], value, slot["n"], slot["top"])
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")
