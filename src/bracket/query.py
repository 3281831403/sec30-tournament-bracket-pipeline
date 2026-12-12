"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.  The probe has already passed strict
    validation in :mod:`bracket.ingest` (``facet``/``key`` canonical and
    ``want`` in ``1..5``).  The answer is resolved from the bounded cell
    counters: a warm shelf entry costs no index read; a cold key is read once
    from the index and parked in the shelf.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per valid probe, in input order.

Cost model
----------
A cold cell resolution costs one ``query_ops`` unit and one ``index_reads``
unit; a warm shelf hit only bumps ``cache_hits``.  Repeating a probe batch is
therefore strictly cheaper than the first pass.  Every returned ``head`` is a
fresh list, so callers cannot mutate shelf state through an answer.
"""

from __future__ import annotations

from .ingest import bump, normalize_request


def answer(index, cache, request, meter=None):
    """Answer one probe from the cell counters.

    The Pipeline already validates and canonicalises probes in bulk; calling
    the normaliser again here is idempotent for canonical requests and lets
    direct callers pass the same formatting-dirty raw probes the scene
    generates.  Malformed probes raise :class:`bracket.ingest.Rejected`.
    """
    request = normalize_request(request)
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])

    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)

    if stat is None:
        # Cold path: one O(1) cell read from the tree.
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops", 1)
        if cache is not None:
            cache.store(kind, value, stat, meter)

    total = int(stat["n"])
    # The cell keeps the five lexicographically smallest ids; slicing gives a
    # fresh list bounded by the requested head length.
    head = list(stat["top"])[:want]
    return {"rid": request["rid"], "total": total, "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
