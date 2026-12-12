"""Print the current value of every goal next to its allowance.

Run from the repository root::

    python tools/bench.py
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold

The batch is generated here, so a number moves only when the implementation
moves.  The last line of every scale is a machine readable ``METRICS {...}``
line, which is how the published allowances were derived.
"""

import argparse
import json
import random
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (ID_FIELD, broken_requests, broken_rows, cell_count,
                    exact_answers, make_stream, quality)  # noqa: E402

import bracket  # noqa: E402
import bracket.index as index_module  # noqa: E402
from bracket import report as report_module  # noqa: E402

ACC_MIN = 0.95
CACHE_CAPACITY = 28
HEAD = 5
SEED_SMALL = 5741
SEED_LARGE = 5747
SEED_HOT = 5783
SEED_TAIL = 5795
SEED_MIXED = 5798
SEED_DUMP = 5824
SEED_SCALE = 5807
SEED_SECOND_A = 5772
SEED_SECOND_B = 5773

LIMITS = {
    "small": {"probe_cost": 214, "bytes": 710},
    "large": {"probe_cost": 487, "reads": 23,
              "intake_cost": 5969, "index_cost": 4200,
              "bytes": 744, "second_bytes": 744,
              "mixed_intake": 1525},
    "hot": {"probe_cost": 329},
    "tail": {"probe_cost": 739},
    "dump": {"bytes": 357},
    "tenfold": {"probe_cost": 2167, "reads": 23,
                "intake_cost": 58800, "index_cost": 42000,
                "bytes": 763, "peak": 3708},
}
DEFAULT_SCALES = ("small", "large")


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def disagreements(pipe):
    gaps = 0
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    return gaps


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def verdict(value, ceiling):
    # A scale may publish only some allowances (e.g. hot/tail publish just the
    # probe-cost ceiling); a missing ceiling means that line is informational.
    if ceiling is None:
        return True
    return isinstance(value, int) and value <= ceiling


def metric(summary, counters, name, counter, snapshot=b""):
    value = summary.get(name)
    if name == report_module.BYTES:
        if not isinstance(value, int) or value <= 0:
            return len(snapshot or b"")
        return value
    if value is not None:
        return value
    return counters.get(counter)


def run(scale):
    limits = LIMITS[scale]
    if scale == "small":
        seed, rows, probes = SEED_SMALL, 280, 140
    elif scale == "large":
        seed, rows, probes = SEED_LARGE, 800, 400
    elif scale == "hot":
        seed, rows, probes = SEED_HOT, 500, 250
    elif scale == "tail":
        seed, rows, probes = SEED_TAIL, 520, 640
    else:
        seed, rows, probes = SEED_SCALE, 8000, 2000
    focus = 3 if scale == "hot" else None
    feed, probes = make_stream(seed, rows, probes, focus=focus)
    wanted = exact_answers(feed, probes)
    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = safe(lambda: bracket.run(feed, probes, wanted), {})
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original
    if not out:
        out = {"answers": [], "snapshot": b"", "report": {}}
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"] or {}

    pipe = bracket.Pipeline()
    safe(lambda: pipe.ingest(feed))
    safe(lambda: pipe.query(probes))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: disagreements(pipe), "error")
    counters = safe(lambda: pipe.metrics(), {})
    if not isinstance(counters, dict):
        counters = {}

    def probe_cost():
        value = metric(summary, counters, report_module.PROBE_COST, "query_ops")
        return value

    reads = metric(summary, counters, report_module.READS, "index_reads")
    stored = metric(summary, counters, report_module.BYTES, "bytes", out.get("snapshot") or b"")
    intake = metric(summary, counters, report_module.INTAKE, "ingest_ops")
    index_cost = metric(summary, counters, report_module.INDEX_COST, "index_ops")

    bad = broken_rows(60)
    before_keys = safe(lambda: pipe.index.entries(), "error")
    refused = safe(lambda: pipe.ingest(bad).get("rejected", "error"), "error")
    after_keys = safe(lambda: pipe.index.entries(), "error")
    growth = 0
    if isinstance(before_keys, int) and isinstance(after_keys, int):
        growth = after_keys - before_keys

    bad_probes = broken_requests(24)
    answered_before = safe(lambda: len(pipe.query(probes)), "error")
    answered_after = safe(
        lambda: len(pipe.query(probes[:40] + bad_probes + probes[40:])), "error")
    refused_probes = "error"
    if isinstance(answered_after, int):
        refused_probes = len(probes) + len(bad_probes) - answered_after

    repeat = bracket.Pipeline()
    safe(lambda: repeat.ingest(feed))
    safe(lambda: repeat.query(probes))
    first_pass = safe(lambda: repeat.metrics().get("query_ops", 0), 0)
    safe(lambda: repeat.query(probes))
    second_pass = safe(lambda: repeat.metrics().get("query_ops", 0), 0)
    if isinstance(first_pass, int) and isinstance(second_pass, int):
        second_pass = second_pass - first_pass

    shuffled = list(feed)
    random.Random(4242).shuffle(shuffled)
    mixed = safe(lambda: bracket.run(shuffled, probes, wanted), {})
    stable = bool(mixed) and out.get("snapshot") == mixed.get("snapshot")

    growth_pipe = bracket.Pipeline()
    first_rows, first_probes = make_stream(SEED_SECOND_A, 300, 150)
    second_rows, _ = make_stream(SEED_SECOND_B, 300, 0)
    second_rows = [dict(row, **{ID_FIELD: "b" + str(row[ID_FIELD])}) for row in second_rows]
    safe(lambda: growth_pipe.ingest(first_rows))
    safe(lambda: growth_pipe.query(first_probes))
    safe(lambda: growth_pipe.ingest(second_rows))
    safe(lambda: growth_pipe.query(first_probes))
    second_bytes = safe(lambda: len(growth_pipe.snapshot()), "error")

    mix_feed, _ = make_stream(SEED_MIXED, 180, 0)
    mix_broken = broken_rows(60)
    mix_pipe = bracket.Pipeline()
    safe(lambda: mix_pipe.ingest(
        mix_feed[:90] + mix_broken[:30] + mix_feed[90:] + mix_broken[30:]))
    mixed_intake = safe(lambda: mix_pipe.metrics().get("ingest_ops", 0), 0)

    measured = {
        "accuracy": round(accuracy, 6),
        "probe_ops": probe_cost(),
        "reads": reads,
        "bytes": stored,
        "intake_ops": intake,
        "index_ops": index_cost,
        "mixed_intake": mixed_intake,
        "second_bytes": second_bytes,
        "peak_kib": round(peak / 1024.0, 1),
        "cells": safe(lambda: pipe.index.entries(), "error"),
        "expected_cells": cell_count(feed),
        "cache_gaps": gaps,
        "cached": len(cached),
        "refused_rows": refused,
        "refused_probes": refused_probes,
        "entries_growth": growth,
        "second_pass_ops": second_pass,
        "first_pass_ops": first_pass,
        "order_stable": stable,
        "summary_fields": len([name for name in report_module.FIELDS if name in summary]),
        "fields_expected": len(report_module.FIELDS),
        "fields_ok": all(name in summary for name in report_module.FIELDS),
    }

    print("scale=%s seed=%d rows=%d probes=%d" % (scale, seed, rows, len(probes)))
    print("  %-16s current %-8s floor %.2f   ok=%s"
          % (report_module.SHARE, "%.4f" % accuracy, ACC_MIN, accuracy >= ACC_MIN))
    print("  %-16s current %-8s ceil %-6s ok=%s"
          % (report_module.PROBE_COST, probe_cost(), limits.get("probe_cost"),
             verdict(probe_cost(), limits.get("probe_cost"))))
    if "reads" in limits:
        print("  %-16s current %-8s ceil %-6s ok=%s (calls %d)"
              % (report_module.READS, reads, limits["reads"],
                 verdict(reads, limits["reads"]), calls["n"]))
    print("  %-16s current %-8s ceil %-6s ok=%s"
          % (report_module.BYTES, stored, limits.get("bytes"),
             verdict(stored, limits.get("bytes"))))
    if "second_bytes" in limits:
        print("  %-16s current %-8s ceil %-6s ok=%s"
              % (report_module.BYTES + "#2", second_bytes, limits["second_bytes"],
                 verdict(second_bytes, limits["second_bytes"])))
    if "intake_cost" in limits:
        print("  %-16s current %-8s ceil %-6s ok=%s"
              % (report_module.INTAKE, intake, limits["intake_cost"],
                 verdict(intake, limits["intake_cost"])))
        print("  %-16s current %-8s ceil %-6s ok=%s"
              % (report_module.INDEX_COST, index_cost, limits["index_cost"],
                 verdict(index_cost, limits["index_cost"])))
    if "mixed_intake" in limits:
        print("  %-16s current %-8s ceil %-6s ok=%s"
              % ("mixed_intake", mixed_intake, limits["mixed_intake"],
                 verdict(mixed_intake, limits["mixed_intake"])))
    if "peak" in limits:
        peak_kib = peak / 1024.0
        print("  %-16s current %-8.0f KiB ceil %-6s ok=%s"
              % ("peak_memory", peak_kib, limits["peak"], peak_kib <= limits["peak"]))
    print("  %-16s current %-8s ceil 0      ok=%s"
          % ("cache_gaps", gaps, gaps == 0 and bool(cached)))
    print("  %-16s current %-8d ceil %-6d ok=%s"
          % ("cached_entries", len(cached), CACHE_CAPACITY,
             0 < len(cached) <= CACHE_CAPACITY))
    print("  %-16s current %-8s need %-6s ok=%s"
          % (report_module.KEYS_FIELD, safe(lambda: pipe.index.entries(), "error"),
             cell_count(feed),
             safe(lambda: pipe.index.entries(), -1) == cell_count(feed)))
    print("  %-16s current %-8s need %-6d ok=%s"
          % ("refused_rows", refused, len(bad), refused == len(bad)))
    print("  %-16s current %-8s need %-6d ok=%s (answers %s then %s)"
          % ("refused_probes", refused_probes, len(bad_probes),
             refused_probes == len(bad_probes) and answered_after == len(probes),
             answered_before, answered_after))
    print("  %-16s current %-8d need 0      ok=%s" % ("entries_growth", growth, growth == 0))
    print("  %-16s current %-8s below %-6s ok=%s"
          % ("second_pass_ops", second_pass, first_pass,
             isinstance(second_pass, int) and isinstance(first_pass, int)
             and second_pass < first_pass))
    print("  %-16s current %-8s need yes    ok=%s" % ("order_stable", stable, stable))
    print("  %-16s current %-8s need %d    ok=%s"
          % ("summary_fields",
             len([name for name in report_module.FIELDS if name in summary]),
             len(report_module.FIELDS),
             all(name in summary for name in report_module.FIELDS)))
    print("METRICS " + json.dumps(measured, sort_keys=True))
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=("small", "large", "hot", "tail", "dump", "tenfold"),
                        default=None)
    args = parser.parse_args()
    if args.scale == "dump":
        feed, _ = make_stream(SEED_DUMP, 240, 0)
        index = index_module.Index()
        for raw in feed:
            index.add(bracket.ingest.normalize_record(raw))
        blob = safe(lambda: index.dump(), b"")
        print("scale=dump rows=240")
        print("  %-16s current %-8s ceil %-6s ok=%s"
              % ("index_dump", len(blob), LIMITS["dump"]["bytes"],
                 verdict(len(blob), LIMITS["dump"]["bytes"])))
        print("METRICS " + json.dumps(
            {"dump_bytes": len(blob), "cells": safe(lambda: index.entries(), "error")},
            sort_keys=True))
        return
    for scale in ([args.scale] if args.scale else DEFAULT_SCALES):
        run(scale)
        print()


if __name__ == "__main__":
    main()
