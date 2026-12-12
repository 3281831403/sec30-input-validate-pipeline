"""Reporting: fold answers and counters into one 18-field summary.

Contract
--------
``FIELDS``
    The exact 18 names a summary carries, no more and no fewer.
``build(answers, truth=None, metrics=None, state=None) -> dict``
    Build the operational summary for one answer pass.

The summary covers intake volume, refusal accounting, probe volume,
agreement with the truth, the three cost counters, cache activity, the
number of stored cells, a state digest and the snapshot byte length.
"""

from __future__ import annotations

import hashlib

FIELDS = ('frames', 'accepted', 'rejected', 'rejected_by_reason', 'checks', 'validated', 'refused', 'matched', 'match_share', 'parse_cost', 'index_cost', 'probe_cost', 'reads', 'warm', 'cold', 'buckets', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def build(answers, truth=None, metrics=None, state=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    state = state or {}

    matched = 0
    compared = 0
    if truth:
        for answer in answers:
            wanted = truth.get(answer.get("rid"))
            if wanted is None:
                continue
            compared += 1
            if int(answer["total"]) == int(wanted[0]) \
                    and list(answer["head"]) == list(wanted[1]):
                matched += 1
    share = (float(matched) / compared) if compared else 0.0

    reasons = dict(metrics.get("rejected_by_reason", {}))
    snapshot = state.get("snapshot", b"")
    digest = hashlib.sha256(snapshot).hexdigest()[:16] if snapshot else ""

    return {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("rejected", 0)),
        REASONS: reasons,
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("requests_refused", 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("cells", 0)),
        DIGEST: digest,
        BYTES: int(state.get("bytes", 0)),
    }
