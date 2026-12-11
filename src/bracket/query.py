"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Every scanned record costs one ``query_ops`` unit.
"""

from __future__ import annotations

from .ingest import bump, ID_FIELD


def _field_of(request):
    field = request.get("facet")
    return field if isinstance(field, str) else ""


def _value_of(request):
    return request.get("key")


def _want_of(request):
    want = request.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        return 3
    return min(max(want, 0), 8)


def answer(index, cache, request, meter=None):
    """Answer one probe by walking the kept records and refreshing the store."""
    field = _field_of(request)
    value = _value_of(request)
    want = _want_of(request)
    total = 0
    heads = []
    for record in getattr(index, "records", []):
        bump(meter, "query_ops")
        if record.get(field) == value:
            total += 1
            heads.append(record[ID_FIELD])
    heads.sort()
    if cache is not None:
        cache.store(field, value, {"n": total, "top": heads}, meter)
    return {"rid": request.get("rid"), "total": total, "head": heads[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
