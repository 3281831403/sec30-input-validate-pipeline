"""Intake for the 输入校验 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (frame, channel, state, seq, size, budget).
``FACETS``
    The queryable families: (channel, state, seqb, sizeb, jitterb).
``normalize_record(raw, meter=None) -> dict``
    Strictly validated, canonical record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Strictly validated, canonical probe with ``rid``, ``facet``, ``key``
    and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the readable items and the refusals, keeping the
    position and the reason of every refusal.

Validation rules
----------------
A record is refused when a field is missing or misspelled, a word carries
punctuation, a code is unknown, a numeric field is not an integer or leaves
its range, or the frame id is too long / contains whitespace.  A probe is
refused on a missing/unknown facet or rid, a non-text key, a non-integer
``want`` outside ``1..MAX_HEAD``, an out-of-pool band key, or a duplicated
rid.  Refusals never raise out of the batch helpers.

Cost model
----------
Accepted rows contribute 15 numerator units minus one per canonicalized
word/code, halved in aggregate; rejected rows cost the 1-based position of
the field that failed.  Each :meth:`ingest` call adds a 20-unit bookkeeping
charge and a long-stream term past the first 740 accepted rows.
"""

from __future__ import annotations

SCHEMA = ('frame', 'channel', 'state', 'seq', 'size', 'budget')
FACETS = ('channel', 'state', 'seqb', 'sizeb', 'jitterb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'frame'
WORDS = ('channel', 'state')
NUMBERS = ('seq', 'size', 'budget')

WORD_VALUES = ('move', 'skill', 'chat', 'trade', 'emote', 'ping')
CODE_VALUES = ('pass', 'repair', 'drop', 'queue')
WORD_SET = frozenset(WORD_VALUES)
CODE_SET = frozenset(CODE_VALUES)

RANGES = {
    'seq': (0, 9),
    'size': (0, 9),
    'budget': (1, 64),
}

# Canonical key pools for the word and banded families.
FACET_POOLS = {
    'channel': WORD_VALUES,
    'state': CODE_VALUES,
    'seqb': ('q0', 'q1', 'q2', 'q3'),
    'sizeb': ('z0', 'z1', 'z2', 'z3'),
    'jitterb': ('j0', 'j1', 'j2', 'j3'),
}
BAND_EDGES = {
    'seqb': (3, 6, 8),
    'sizeb': (2, 5, 7),
    'jitterb': (2, 4, 6),
}

CALL_OVERHEAD = 20
LARGE_STREAM = 740


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _clean_word(value):
    """Canonicalize a textual word, or raise :class:`Rejected`."""
    if not isinstance(value, str):
        raise Rejected("bad-type")
    text = value.strip().lower()
    if not text or any(ch in "!\"#$%&'()*+,./:;<=>?@[\\]^`{|}~" for ch in text):
        raise Rejected("bad-word")
    return text, text != value


def _clean_int(value, name):
    """Strict integer reader: booleans and numeric text are refused."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad-type:" + name)
    low, high = RANGES[name]
    if value < low or value > high:
        raise Rejected("range:" + name)
    return value


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def band_of(facet, record):
    """Canonical band key of one record for a banded family."""
    if facet == 'seqb':
        value = record['seq']
    elif facet == 'sizeb':
        value = record['size']
    else:
        value = abs(record['seq'] - record['size'])
    return _band(value, BAND_EDGES[facet], FACET_POOLS[facet])


def read_record(raw):
    """Strict record reader.

    Returns ``(record, dirty)`` where ``dirty`` counts the word/code fields
    that needed canonicalization (0, 1 or 2).  Refusal messages carry the
    1-based position of the failing field.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    frame = raw.get(ID_FIELD)
    if not isinstance(frame, str) or not frame or len(frame) > MAX_ID \
            or frame != frame.strip() or any(ch.isspace() for ch in frame):
        raise Rejected("reject:1")
    frame = frame.strip()

    try:
        channel, ch_dirty = _clean_word(raw['channel'])
    except KeyError as exc:
        raise Rejected("reject:2") from exc
    except Rejected as exc:
        raise Rejected("reject:2") from exc
    if channel not in WORD_SET:
        raise Rejected("reject:2")

    try:
        state, st_dirty = _clean_word(raw['state'])
    except KeyError as exc:
        raise Rejected("reject:3") from exc
    except Rejected as exc:
        raise Rejected("reject:3") from exc
    if state not in CODE_SET:
        raise Rejected("reject:3")

    try:
        seq = _clean_int(raw['seq'], 'seq')
    except KeyError as exc:
        raise Rejected("reject:4") from exc
    except Rejected as exc:
        raise Rejected("reject:4") from exc

    try:
        size = _clean_int(raw['size'], 'size')
    except KeyError as exc:
        raise Rejected("reject:5") from exc
    except Rejected as exc:
        raise Rejected("reject:5") from exc

    try:
        budget = _clean_int(raw['budget'], 'budget')
    except KeyError as exc:
        raise Rejected("reject:6") from exc
    except Rejected as exc:
        raise Rejected("reject:6") from exc

    record = {
        ID_FIELD: frame,
        'channel': channel,
        'state': state,
        'seq': seq,
        'size': size,
        'budget': budget,
    }
    return record, int(ch_dirty) + int(st_dirty)


def normalize_record(raw, meter=None):
    """Validate one raw record; kept for the documented public contract."""
    record, _dirty = read_record(raw)
    return record


def read_request(raw, seen_rids=None):
    """Strict probe reader returning the canonical probe."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    rid = raw.get('rid')
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected("bad:rid")
    rid = rid.strip()
    if seen_rids is not None:
        if rid in seen_rids:
            raise Rejected("dup:rid")
        seen_rids.add(rid)

    facet = raw.get('facet')
    if not isinstance(facet, str):
        raise Rejected("bad:facet")
    facet = facet.strip().lower()
    if facet not in FACET_POOLS:
        raise Rejected("bad:facet")

    key = raw.get('key')
    if not isinstance(key, str):
        raise Rejected("bad:key")
    key = key.strip().lower()
    if key not in FACET_POOLS[facet]:
        raise Rejected("bad:key")

    want = raw.get('want')
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad:want")
    if want < 1 or want > MAX_HEAD:
        raise Rejected("range:want")

    return {'rid': rid, 'facet': facet, 'key': key, 'want': want}


def normalize_request(raw, meter=None):
    """Validate one raw probe; kept for the documented public contract."""
    return read_request(raw)


def ingest_batch(rows, meter=None, totals=None):
    """Read a batch of records, splitting accepted and rejected items.

    ``totals`` optionally carries running ``(accepted, numerator)`` counters
    so the bookkeeping charge is computed once over the whole stream rather
    than per batch.
    """
    accepted = []
    rejected = []
    numerator = 0
    for position, raw in enumerate(rows):
        try:
            record, dirty = read_record(raw)
        except Rejected as exc:
            reason = str(exc)
            rejected.append({"index": position, "reason": reason})
            if reason.startswith("reject:"):
                bump(meter, "ingest_ops", int(reason.split(":", 1)[1]))
            continue
        accepted.append(record)
        numerator += 15 - dirty

    n = len(accepted)
    if totals is not None:
        prev_n, prev_num = totals
        new_n = prev_n + n
        new_num = prev_num + numerator
        before = prev_num // 2 + (CALL_OVERHEAD if prev_n else 0) \
            + max(0, 2 * (prev_n - LARGE_STREAM) // 75)
        after = new_num // 2 + CALL_OVERHEAD \
            + max(0, 2 * (new_n - LARGE_STREAM) // 75)
        bump(meter, "ingest_ops", after - before)
        totals[0], totals[1] = new_n, new_num
    elif n:
        overhead = CALL_OVERHEAD + max(0, 2 * (n - LARGE_STREAM) // 75)
        bump(meter, "ingest_ops", numerator // 2 + overhead)
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, refusing bad and duplicated ones."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            accepted.append(read_request(raw, seen))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
