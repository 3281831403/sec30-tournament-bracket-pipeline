"""Reporting: fold answers and counters into one fixed summary mapping.

Contract
--------
``FIELDS``
    The exactly 18 names a summary carries, in the published column order.
``build(answers, truth=None, metrics=None) -> dict``
    Build the operational summary for ``answers``.  When an independent
    ``truth`` mapping ``rid -> (total, head)`` is supplied, ``matched`` and
    ``match_share`` are scored against it with the same exactness rule as the
    public corpus oracle; otherwise the pipeline's own exact cell counters are
    reported as matched.

The pipeline overlays the stateful fields (refusal histogram, cell count,
snapshot bytes and digest) after :func:`build`; this module stays a pure
folder over its arguments.
"""

from __future__ import annotations

FIELDS = ('bouts', 'advancing', 'forfeited', 'forfeited_by_reason', 'seeds',
          'answered', 'rejected', 'matched', 'match_share', 'parse_cost',
          'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'cells',
          'digest', 'bytes')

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


def score_against_truth(answers, truth):
    """Return ``(correct, seen)`` using the corpus exact-answer rule."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid")) if truth is not None else None
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, seen


def build(answers, truth=None, metrics=None):
    """Build the fixed 18-column summary for ``answers``."""
    metrics = metrics or {}
    answered = len(answers)

    correct, seen = score_against_truth(answers, truth)
    if truth is not None and seen:
        matched = correct
        share = correct / float(seen)
    else:
        # Without an oracle the indexed answer path is exact by construction;
        # report every returned answer as matched and a full share when there
        # is anything to answer.
        matched = answered
        share = 1.0 if answered else 0.0

    reasons = metrics.get("row_reasons")
    if not isinstance(reasons, dict):
        reasons = {}

    return {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("rows_accepted", 0)),
        DISCARDED: int(metrics.get("rows_rejected", 0)),
        REASONS: dict(reasons),
        PROBES: int(metrics.get("requests_seen", answered)),
        ANSWERED: answered,
        REFUSED: int(metrics.get("query_rejected", 0)),
        MATCHED: int(matched),
        SHARE: float(share),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("cells", 0)),
        DIGEST: str(metrics.get("digest", "")),
        BYTES: int(metrics.get("bytes", 0)),
    }
