"""Intake for the sec30-tournament-bracket-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (bout, group, result, seed, score, rounds).
``FACETS``
    The queryable families: (group, result, seedb, scoreb, swingb).
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Copied probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the items that carry every field and the ones that do
    not, keeping the position of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit.
"""

from __future__ import annotations

SCHEMA = (('bout', 'group', 'result', 'seed', 'score', 'rounds'))
FACETS = ('group', 'result', 'seedb', 'scoreb', 'swingb')
MAX_HEAD = 5
MAX_ID = 18
ID_FIELD = 'bout'
WORDS = ('alpha', 'bravo', 'delta', 'omega', 'sigma', 'zeta')
CODES = ('up', 'down', 'bye')
NUMBERS = ('seed', 'score', 'rounds')


class Rejected(ValueError):
    """Raised when a raw bracket record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Copy one raw record, keeping its spelled fields textual."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if isinstance(value, str):
            value = value.lower()
        out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe field by field."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    return {
        "rid": raw.get("rid"),
        "facet": raw.get("facet"),
        "key": raw.get("key"),
        "want": raw.get("want"),
    }


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
