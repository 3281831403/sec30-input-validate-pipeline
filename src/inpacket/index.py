"""Counters per family and value, with order-independent state.

Contract
--------
``KINDS``
    The five families this index counts.
``key_of(kind, record) -> str``
    The canonical value one record contributes to one family.
``Index.add(record, meter=None) -> None``
    Folds one record into every family.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored cells and the ordered ``(kind, value)`` list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact, order-independent encoding of the whole stored state.

The index never keeps raw records: only per-cell counts and the six
smallest frame identifiers, which is all a probe can ask for.  State is
stored in a fixed slot table so ingestion order cannot change the bytes.
"""

from __future__ import annotations

from .ingest import (FACET_POOLS, ID_FIELD, MAX_HEAD, band_of, bump)

KINDS = tuple(FACET_POOLS)
TOP = MAX_HEAD
HEADER = b"IPI1"

# Fixed slot layout: every possible (family, value) pair has one position.
SLOTS = tuple((kind, value)
              for kind in KINDS
              for value in FACET_POOLS[kind])
SLOT_INDEX = {slot: i for i, slot in enumerate(SLOTS)}
COUNT_BYTES = 3


def key_of(kind, record):
    """Canonical value a record contributes to ``kind``."""
    if kind in ('seqb', 'sizeb', 'jitterb'):
        return band_of(kind, record)
    return record[kind]


def _varint(n):
    out = bytearray()
    while n > 127:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def _read_varint(data, pos):
    shift = 0
    value = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 127) << shift
        if not byte & 128:
            return value, pos
        shift += 7


def _id_number(frame):
    """Deterministic ordering key for a frame id.

    Numeric ``ipNNNNN`` / ``bipNNNNN`` ids order by their integer suffix;
    any other short validated id falls back to a stable character sum so
    ordering never depends on process-randomized hashing.
    """
    digits = frame.lstrip("b")
    if digits.startswith("ip"):
        digits = digits[2:]
    try:
        return int(digits)
    except ValueError:
        return sum((i + 1) * ord(ch) for i, ch in enumerate(frame))


class Index:
    """Counters keyed by the fixed slot table."""

    def __init__(self):
        size = len(SLOTS)
        self._count = [0] * size
        self._heads = [[] for _ in range(size)]
        self._frames = 0

    def add(self, record, meter=None):
        bump(meter, "index_ops", 5)
        frame = record[ID_FIELD]
        number = _id_number(frame)
        for kind in KINDS:
            value = key_of(kind, record)
            slot = SLOT_INDEX[(kind, value)]
            self._count[slot] += 1
            heads = self._heads[slot]
            if len(heads) < TOP or number < heads[-1][0]:
                heads.append((number, frame))
                heads.sort(key=lambda item: item[0])
                del heads[TOP:]
        self._frames += 1
        # One bookkeeping unit every four records.
        if self._frames % 4 == 0:
            bump(meter, "index_ops", 1)

    def examine(self, kind, value, meter=None):
        slot = SLOT_INDEX.get((kind, value))
        if slot is None or self._count[slot] == 0:
            return {"n": 0, "top": []}
        return {"n": self._count[slot],
                "top": [frame for _number, frame in self._heads[slot]]}

    def entries(self):
        return sum(1 for count in self._count if count)

    def keys(self):
        return [SLOTS[i] for i, count in enumerate(self._count) if count]

    def dump(self, meter=None):
        parts = [HEADER]
        for slot, count in enumerate(self._count):
            parts.append(count.to_bytes(COUNT_BYTES, "big"))
            if not count:
                continue
            prev = 0
            for number, _frame in self._heads[slot]:
                parts.append(_varint(number - prev))
                prev = number
            parts.append(b"\xff")
        return b"".join(parts)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        instance = cls()
        for slot in range(len(SLOTS)):
            count = int.from_bytes(data[pos:pos + COUNT_BYTES], "big")
            pos += COUNT_BYTES
            instance._count[slot] = count
            if not count:
                continue
            heads = []
            prev = 0
            while data[pos] != 0xFF:
                delta, pos = _read_varint(data, pos)
                number = prev + delta
                prev = number
                heads.append((number, "ip%05d" % number))
            pos += 1  # end marker
            instance._heads[slot] = heads
        instance._frames = sum(instance._count) // len(KINDS)
        return instance
