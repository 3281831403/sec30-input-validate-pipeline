"""Probe answering: cache-first counters over the index.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one validated probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Every probe costs one base unit, every distinct probed cell costs one
index read, and one bookkeeping unit is charged per full block of twenty
probes.  Repeated probes are served from the cache, so a second pass over
the same batch only pays the base units.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe through the cache, falling back to the index."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    bump(meter, "query_ops")

    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        # Every cache miss is a real index read, even if the same cell was
        # read earlier and has since been evicted from a small cache.
        bump(meter, "index_reads")
        bump(meter, "query_ops")
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)

    return {
        "rid": request["rid"],
        "total": int(stat["n"]),
        "head": list(stat["top"])[:want],
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every validated probe in input order."""
    answers = []
    for position, request in enumerate(requests):
        answers.append(answer(index, cache, request, meter))
        if (position + 1) % 20 == 0:
            bump(meter, "query_ops")
    return answers
