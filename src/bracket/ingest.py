"""Intake for the sec30-tournament-bracket-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (bout, group, result, seed, score, rounds).
``FACETS``
    The queryable families: (group, result, seedb, scoreb, swingb).
``normalize_record(raw, meter=None) -> dict``
    Validates one raw record and returns its canonical copy (keys in
    :data:`SCHEMA`).  Formatting dirt (case and surrounding whitespace on the
    textual fields) is normalised away; structurally or semantically dirty
    records raise :class:`Rejected` with a stable reason code.
``normalize_request(raw, meter=None) -> dict``
    Validates one probe and returns its canonical form.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the items that are readable and the refusals,
    keeping the position and reason of every refusal.

Cost model
----------
Reading one record inspects the six schema fields; each inspected field costs
one ``ingest_ops`` unit.  Request validation performs no indexed work and so
does not touch the query cost counters.
"""

from __future__ import annotations

SCHEMA = ('bout', 'group', 'result', 'seed', 'score', 'rounds')
FACETS = ('group', 'result', 'seedb', 'scoreb', 'swingb')
MAX_HEAD = 5
MAX_ID = 18
ID_FIELD = 'bout'
WORD_FIELD = 'group'
CODE_FIELD = 'result'
N1 = 'seed'
N2 = 'score'
N3 = 'rounds'

WORDS = ('alpha', 'bravo', 'delta', 'omega', 'sigma', 'zeta')
CODES = ('up', 'down', 'bye')
NUMBERS = (N1, N2, N3)
RANGES = {N1: (0, 9), N2: (0, 9), N3: (1, 64)}

# Canonical value domain of every queryable family.  Band families expose the
# four bucket codes produced by :func:`bracket.index.key_of`.
BAND_CODES = {
    'seedb': ('h0', 'h1', 'h2', 'h3'),
    'scoreb': ('i0', 'i1', 'i2', 'i3'),
    'swingb': ('j0', 'j1', 'j2', 'j3'),
}
KEY_DOMAINS = {'group': WORDS, 'result': CODES}
KEY_DOMAINS.update(BAND_CODES)

# Stable refusal reason codes.  Every code is a disjoint bucket and the
# histogram of these codes sums to the number of refused items.
R_NOT_MAPPING = 'not_a_mapping'
R_MISSING_FIELD = 'missing_field'
R_BAD_ID = 'bad_bout'
R_BAD_GROUP = 'bad_group'
R_BAD_RESULT = 'bad_result'
R_BAD_NUMBER_TYPE = 'bad_number_type'
R_OUT_OF_RANGE = 'out_of_range'
R_BAD_REQUEST = 'bad_request'
R_MISSING_RID = 'missing_rid'
R_BAD_FACET = 'bad_facet'
R_BAD_KEY = 'bad_key'
R_BAD_WANT = 'bad_want'


class Rejected(ValueError):
    """Raised when a raw bracket record or probe cannot be read.

    ``args[0]`` is the stable reason code used by the refusal histogram.
    """

    def __init__(self, reason, detail=None):
        self.reason = reason
        self.detail = detail
        message = reason if detail is None else "%s:%s" % (reason, detail)
        super().__init__(message)


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_real_int(value):
    # ``bool`` is a subclass of int but never a legitimate numeric cell.
    return isinstance(value, int) and not isinstance(value, bool)


def normalize_record(raw, meter=None):
    """Validate and canonicalise one raw bracket record.

    The returned mapping has exactly the :data:`SCHEMA` keys.  Textual fields
    are stripped and lower-cased where the scene's canonical form does so; the
    bout identifier is stripped but keeps its case.  Numeric fields must be
    genuine ints inside their published ranges.
    """
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected(R_NOT_MAPPING)

    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected(R_MISSING_FIELD, name)
        out[name] = raw[name]

    # bout: non-empty, bounded length, no whitespace (ids are single tokens).
    bout = out[ID_FIELD]
    if not isinstance(bout, str):
        raise Rejected(R_BAD_ID, 'type')
    bout = bout.strip()
    if not bout or len(bout) > MAX_ID or any(ch.isspace() for ch in bout):
        raise Rejected(R_BAD_ID, 'value')
    out[ID_FIELD] = bout

    # group: case/whitespace tolerant, but must name one of the six pools.
    group = out[WORD_FIELD]
    if not isinstance(group, str):
        raise Rejected(R_BAD_GROUP, 'type')
    group = group.strip().lower()
    if group not in WORDS:
        raise Rejected(R_BAD_GROUP, group)
    out[WORD_FIELD] = group

    # result: canonical win/loss/forfeit code.
    result = out[CODE_FIELD]
    if not isinstance(result, str):
        raise Rejected(R_BAD_RESULT, 'type')
    result = result.strip().lower()
    if result not in CODES:
        raise Rejected(R_BAD_RESULT, result)
    out[CODE_FIELD] = result

    # Numeric columns: strict integer type plus the published inclusive range.
    for name in NUMBERS:
        value = out[name]
        if not _is_real_int(value):
            raise Rejected(R_BAD_NUMBER_TYPE, name)
        low, high = RANGES[name]
        if value < low or value > high:
            raise Rejected(R_OUT_OF_RANGE, name)
        out[name] = value

    return out


def normalize_request(raw, meter=None):
    """Validate and canonicalise one probe.

    Canonical form: ``{"rid": str, "facet": facet, "key": code, "want": int}``
    with ``want`` in ``1..MAX_HEAD`` and ``facet`` one of :data:`FACETS`.
    """
    if not isinstance(raw, dict):
        raise Rejected(R_BAD_REQUEST, 'not_a_mapping')

    rid = raw.get('rid')
    if not isinstance(rid, str):
        raise Rejected(R_MISSING_RID, 'rid')
    rid = rid.strip()
    if not rid:
        raise Rejected(R_MISSING_RID, 'rid')

    facet = raw.get('facet')
    if not isinstance(facet, str):
        raise Rejected(R_BAD_FACET, 'type')
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected(R_BAD_FACET, facet)

    key = raw.get('key')
    if not isinstance(key, str):
        raise Rejected(R_BAD_KEY, 'type')
    key = key.strip().lower()
    if not key:
        raise Rejected(R_BAD_KEY, 'empty')
    if key not in KEY_DOMAINS[facet]:
        raise Rejected(R_BAD_KEY, key)

    want = raw.get('want')
    if not _is_real_int(want) or want < 1 or want > MAX_HEAD:
        raise Rejected(R_BAD_WANT, repr(want))

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the readable ones in schema order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": exc.reason})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the valid ones in input order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": exc.reason})
    return {"accepted": accepted, "rejected": rejected}
