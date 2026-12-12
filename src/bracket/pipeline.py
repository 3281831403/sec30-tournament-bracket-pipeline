"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int, ...}``
    Validates and folds one batch into the model.  Dirty rows are refused and
    never reach the index; refusal reasons are accumulated for the summary.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *valid* probe, in input order.  Malformed probes are
    refused (zero answers) and cannot affect any other answer or the state.
``Pipeline.snapshot() -> bytes``
    The canonical compact encoding of the whole aggregate tree.  It depends
    only on the folded cell state, never on arrival order or batch boundaries.
``Pipeline.metrics() -> dict``
    Numeric work counters (cost meters).
``Pipeline.report(truth=None) -> dict``
    The fixed 18-column summary over the last answers and the whole intake.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module
from . import report as report_module


class Pipeline:
    """Model state for one or more batches."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        # Numeric work meters consumed by the cost allowances.
        self._meter = {}
        self._answers = []

        # Lifetime intake accounting (not part of the per-operation meter).
        self._rows_seen = 0
        self._rows_accepted = 0
        self._rows_rejected = 0
        self._row_reasons = {}

        # Last query batch accounting.
        self._query_seen = 0
        self._query_answered = 0
        self._query_rejected = 0
        self._query_reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    @property
    def meter(self):
        return self._meter

    def ingest(self, rows):
        rows = list(rows)
        accepted_count = 0
        rejected = []
        # Single streaming pass: validate each row once and fold it immediately.
        # Refused rows never reach the index and no accepted-record list is
        # retained, so peak state stays bounded by the cell tree.
        for position, raw in enumerate(rows):
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected as exc:
                rejected.append({"index": position, "reason": exc.reason})
                continue
            self._index.add(record, self._meter)
            accepted_count += 1

        self._rows_seen += len(rows)
        self._rows_accepted += accepted_count
        self._rows_rejected += len(rejected)
        for item in rejected:
            code = item["reason"]
            self._row_reasons[code] = self._row_reasons.get(code, 0) + 1

        # Aggregate counters under the historical meter keys as well.
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted_count)
        ingest.bump(self._meter, "rows_rejected", len(rejected))

        return {
            "accepted": accepted_count,
            "rejected": len(rejected),
            "rejections": rejected,
        }

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        accepted = batch["accepted"]
        rejected = batch["rejected"]

        self._answers = query_module.answer_all(
            self._index, self._cache, accepted, self._meter)

        self._query_seen = len(requests)
        self._query_answered = len(accepted)
        self._query_rejected = len(rejected)
        self._query_reasons = {}
        for item in rejected:
            code = item["reason"]
            self._query_reasons[code] = self._query_reasons.get(code, 0) + 1

        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(accepted))
        ingest.bump(self._meter, "query_rejected", len(rejected))

        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        # The snapshot is the canonical tree self-encoding; the cache is a
        # derived front shelf and is deliberately not part of it.
        return self._index.dump()

    def digest(self, snapshot=None):
        if snapshot is None:
            snapshot = self.snapshot()
        return hashlib.sha256(snapshot).hexdigest()

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        snapshot = self.snapshot()

        # Stateful / derived columns that only the pipeline can supply.
        summary[report_module.SEEN] = self._rows_seen
        summary[report_module.KEPT] = self._rows_accepted
        summary[report_module.DISCARDED] = self._rows_rejected
        summary[report_module.REASONS] = dict(self._row_reasons)
        summary[report_module.PROBES] = self._query_seen
        summary[report_module.ANSWERED] = len(self._answers)
        summary[report_module.REFUSED] = self._query_rejected
        summary[report_module.KEYS_FIELD] = self._index.entries()
        summary[report_module.DIGEST] = self.digest(snapshot)
        summary[report_module.BYTES] = len(snapshot)
        return summary


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    summary = pipe.report(truth)
    snapshot = pipe.snapshot()
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}
