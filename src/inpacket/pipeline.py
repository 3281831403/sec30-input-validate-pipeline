"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model, refusing every unreadable row.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per valid probe, in input order; invalid probes are
    refused and never disturb the other answers.
``Pipeline.snapshot() -> bytes``
    One order-independent byte string for the whole stored state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    18-field summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"IPP1"


class Pipeline:
    """Model state for one server run."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, cache_capacity)
        self._meter = {}
        self._answers = []
        self._reasons = {}
        self._totals = [0, 0]  # running accepted count, intake numerator
        self._last_snapshot = b""

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter, self._totals)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        for refusal in batch["rejected"]:
            reason = refusal["reason"]
            self._reasons[reason] = self._reasons.get(reason, 0) + 1

        seen = len(rows)
        accepted = len(batch["accepted"])
        rejected = len(batch["rejected"])
        ingest.bump(self._meter, "rows_seen", seen)
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        self._meter["rejected_by_reason"] = dict(self._reasons)
        self._meter["cells"] = self._index.entries()
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        refused = len(batch["rejected"])
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "requests_refused", refused)
        self._meter["cells"] = self._index.entries()
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = HEADER + self._index.dump()
        self._last_snapshot = payload
        self._meter["bytes"] = len(payload)
        return payload

    def report(self, truth=None):
        snapshot = self._last_snapshot or self.snapshot()
        state = {"snapshot": snapshot, "bytes": len(snapshot)}
        return report_module.build(self._answers, truth, self._meter, state)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(
        answers, truth, pipe.metrics(),
        {"snapshot": snapshot, "bytes": len(snapshot)})
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
