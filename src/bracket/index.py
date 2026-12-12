"""A few counters per family and value.

Contract
--------
``KINDS``
    The families this index counts (the five queryable facets).
``key_of(kind, record) -> str``
    The canonical value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps (the answer head bound).
``Index.add(record, meter=None) -> None``
    Folds one canonical record into every family cell.  Only the aggregate
    counter and the five lexicographically smallest identifiers are retained,
    so the stored state stays bounded by the 21-slot schema regardless of how
    many records arrive.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key (fresh copies).
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the deterministic key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact canonical binary encoding of the whole stored state; serialising a
    loaded index reproduces the bytes bit for bit.

Cost model
----------
Every accepted record folds once into each of the five families and costs one
``index_ops`` unit per fold.  An ``examine`` that actually reads a cell costs
one ``index_reads`` unit.
"""

from __future__ import annotations

import bisect
import re

from .ingest import FACETS, ID_FIELD, BAND_CODES, WORDS, CODES, bump

KINDS = FACETS
TOP = 5

# Magic/version for the compact tree encoding.
HEADER = b"TBI2"
_TAG_GENERIC = 255

# Band rules, kept identical to the independent oracle in tests/corpus.py:
# (source, ascending edges, bucket codes).  ``|a-b|`` is a gap, ``a+b`` a sum.
BANDS = {
    'seedb': ('seed', (3, 6, 8), BAND_CODES['seedb']),
    'scoreb': ('|seed-score|', (2, 4, 7), BAND_CODES['scoreb']),
    'swingb': ('score+rounds', (10, 28, 52), BAND_CODES['swingb']),
}

# Every legal (facet, value) slot in stable schema order.  The encoder uses a
# one-byte slot code for these and falls back to length-prefixed strings for
# any out-of-schema key a direct caller may have inserted.
SLOT_DOMAINS = {
    'group': WORDS,
    'result': CODES,
    **BAND_CODES,
}
SLOTS = tuple((facet, key) for facet in FACETS for key in SLOT_DOMAINS[facet])
SLOT_CODE = {slot: code for code, slot in enumerate(SLOTS)}

_ID_NUMERIC_TAIL = re.compile(r'^([A-Za-z]*)([0-9]+)$')


class Index:
    """Counters keyed by ``(family, value)`` with bounded leader lists."""

    def __init__(self):
        # (kind, value) -> [count, [sorted leader ids with multiplicity]]
        self._stats = {}

    def add(self, record, meter=None):
        rid = record[ID_FIELD]
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer_top(cell[1], rid)

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        # Return copies so callers cannot mutate the shelf state.
        return {"n": int(cell[0]), "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    # ------------------------------------------------------------------ codec
    def dump(self, meter=None):
        """Encode the canonical cell state into compact deterministic bytes."""
        return encode_state(self._stats)

    @classmethod
    def load(cls, data):
        """Decode :meth:`dump` bytes back into an :class:`Index`."""
        stats = decode_state(data)
        instance = cls()
        instance._stats = stats
        return instance


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    value = _source_value(source, record)
    return _band(value, edges, codes)


def _band(value, edges, codes):
    """Code of ``value`` in one banded family (first edge ``value < edge``)."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def _source_value(source, record):
    """Read a band source: a field, a gap, or a sum of two fields."""
    if source.startswith("|"):
        left, right = source.strip("|").split("-")
        return abs(int(record[left]) - int(record[right]))
    if "+" in source:
        left, right = source.split("+")
        return int(record[left]) + int(record[right])
    return int(record[source])


def _offer_top(top, rid):
    """Keep the ``TOP`` lexicographically smallest identifiers (with repeats)."""
    bisect.insort(top, rid)
    if len(top) > TOP:
        del top[TOP:]


# ---------------------------------------------------------------------------
# Compact binary codec: unsigned LEB128 varints, one-byte slot codes for the
# fixed 21-slot schema, and a shared letter-prefix/fixed-width numeric-tail
# scheme for leader ids (the scene's bout ids are ``tb00000`` style).
# ---------------------------------------------------------------------------

def _vu(number):
    out = bytearray()
    while number > 127:
        out.append((number & 0x7F) | 0x80)
        number >>= 7
    out.append(number)
    return bytes(out)


def _rvu(data, pos):
    number = 0
    shift = 0
    while True:
        byte = data[pos]
        pos += 1
        number |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return number, pos
        shift += 7


def _detect_id_scheme(cells):
    """Return ``(scheme, info)``.

    Scheme 1 means every leader id is ``prefix + zero-padded digits`` with a
    common letter prefix and digit width; scheme 0 is literal length-prefixed
    UTF-8 for arbitrary identifiers.
    """
    prefix = None
    width = None
    for _key, cell in cells.items():
        for sid in cell[1]:
            match = _ID_NUMERIC_TAIL.fullmatch(sid)
            if match is None:
                return 0, None
            this_prefix, digits = match.group(1), match.group(2)
            this_width = len(digits)
            if prefix is None:
                prefix, width = this_prefix, this_width
            elif prefix != this_prefix or width != this_width:
                return 0, None
    return 1, (prefix or "", width or 0)


def _encode_id(sid, scheme, info, out):
    if scheme == 1:
        match = _ID_NUMERIC_TAIL.fullmatch(sid)
        out += _vu(int(match.group(2)))
    else:
        raw = sid.encode("utf-8")
        out += _vu(len(raw)) + raw


def encode_state(cells):
    """Encode a ``{(kind, value): [n, [ids]]}`` mapping canonically."""
    out = bytearray(HEADER)
    scheme, info = _detect_id_scheme(cells)
    out.append(scheme)
    if scheme == 1:
        prefix, width = info
        raw_prefix = prefix.encode("utf-8")
        out += _vu(len(raw_prefix)) + raw_prefix + _vu(width)

    known = [item for item in cells.items() if item[0] in SLOT_CODE]
    generic = [item for item in cells.items() if item[0] not in SLOT_CODE]
    known.sort(key=lambda item: SLOT_CODE[item[0]])
    generic.sort(key=lambda item: item[0])
    ordered = known + generic

    out += _vu(len(ordered))
    for (kind, value), cell in ordered:
        if (kind, value) in SLOT_CODE:
            out.append(SLOT_CODE[(kind, value)])
        else:
            out.append(_TAG_GENERIC)
            kind_raw = kind.encode("utf-8")
            value_raw = value.encode("utf-8")
            out += _vu(len(kind_raw)) + kind_raw
            out += _vu(len(value_raw)) + value_raw
        count, top = cell[0], cell[1]
        out += _vu(int(count))
        out += _vu(len(top))
        for sid in top:
            _encode_id(sid, scheme, info, out)
    return bytes(out)


def decode_state(data):
    """Inverse of :func:`encode_state`; raises ``ValueError`` on bad data."""
    try:
        return _decode_state(data)
    except ValueError:
        raise
    except (IndexError, KeyError, UnicodeDecodeError) as exc:
        raise ValueError("corrupt index encoding") from exc


def _decode_state(data):
    if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
        raise ValueError("bad index header")
    pos = len(HEADER)
    scheme = data[pos]
    pos += 1
    prefix = ""
    width = 0
    if scheme == 1:
        prefix_len, pos = _rvu(data, pos)
        prefix = data[pos:pos + prefix_len].decode("utf-8")
        pos += prefix_len
        width, pos = _rvu(data, pos)
    elif scheme != 0:
        raise ValueError("unknown id scheme %r" % scheme)

    cell_count, pos = _rvu(data, pos)
    cells = {}
    for _ in range(cell_count):
        tag = data[pos]
        pos += 1
        if tag == _TAG_GENERIC:
            kind_len, pos = _rvu(data, pos)
            kind = data[pos:pos + kind_len].decode("utf-8")
            pos += kind_len
            value_len, pos = _rvu(data, pos)
            value = data[pos:pos + value_len].decode("utf-8")
            pos += value_len
        else:
            if tag >= len(SLOTS):
                raise ValueError("bad slot code %r" % tag)
            kind, value = SLOTS[tag]

        count, pos = _rvu(data, pos)
        top_count, pos = _rvu(data, pos)
        top = []
        for _ in range(top_count):
            if scheme == 1:
                number, pos = _rvu(data, pos)
                top.append(prefix + str(number).zfill(width))
            else:
                sid_len, pos = _rvu(data, pos)
                top.append(data[pos:pos + sid_len].decode("utf-8"))
                pos += sid_len
        cells[(kind, value)] = [count, top]

    if pos != len(data):
        raise ValueError("trailing bytes in index encoding")
    return cells
