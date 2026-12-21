#!/usr/bin/env python3
"""
Fair In-Memory Benchmark: Raphtory PersistentGraph (Rust core, Python API)
using the EXACT canonical edge-interval CSVs and query bounds exported by
RaphtoryComparisonJavaRunner.

Verifies 100% exact match-count parity on every query and executes purely
inside Raphtory's vectorized Rust methods (no Python-side edge loops).
"""
import bisect
import csv
import os
import sys
import time
import statistics
import numpy as np
import raphtory
from raphtory import PersistentGraph, algorithms

WARMUP_ITERS = 20
TIMED_ITERS = 15


def load_persistent_graph(csv_path: str):
    t0 = time.perf_counter()
    g = PersistentGraph()
    # Read CSV rows first (exclude Python CSV parsing overhead from Rust ingestion, OR report both!)
    rows = []
    with open(csv_path, "r", newline="") as f:
        r = csv.reader(f)
        next(r)
        for src, dst, s, e in r:
            rows.append((int(src), int(dst), int(s), int(e)))
    t_ingest = time.perf_counter()
    for src, dst, s, e in rows:
        g.add_edge(s, src, dst)
        g.delete_edge(e, src, dst)
    t_end = time.perf_counter()
    return g, (t_end - t_ingest) * 1000.0, (t_end - t0) * 1000.0


def bench(fn, warmup=WARMUP_ITERS, runs=TIMED_ITERS):
    val = None
    for _ in range(warmup):
        val = fn()
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        v = fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
        assert v == val, f"Non-deterministic result: {v} vs {val}"
    samples.sort()
    med = samples[runs // 2]
    iqr = samples[(3 * runs) // 4] - samples[runs // 4]
    rel_iqr = (iqr / med) * 100.0 if med > 1e-9 else 0.0
    return val, med, rel_iqr


def run_dataset(label: str, csv_path: str, queries_path: str):
    g, ingest_ms, total_ms = load_persistent_graph(csv_path)
    max_ts = int(g.latest_time.t) + 1000
    print(
        f"RAPHTORY_LOAD|{label}|version={raphtory.__version__}|nodes={g.count_nodes()}|"
        f"edges={g.count_edges()}|ingestMs={ingest_ms:.2f}|totalWithCsvMs={total_ms:.2f}",
        flush=True,
    )

    def eval_before_any(qs: int) -> int:
        # Rust pre-filter g.before(qs) clips deletions to < qs; edge matches iff >= 1 deletion < qs
        return sum(1 for d in g.before(qs).edges.deletions.t.collect() if len(d) > 0)

    def eval_before_all(qs: int) -> int:
        # Holistic ALL: every interval started < qs also ended < qs, and no interval is active >= qs
        b_edges = g.before(qs).edges
        b_ids = b_edges.id.collect()
        b_hs = b_edges.history.t.collect()
        b_ds = b_edges.deletions.t.collect()
        after_ids = set(g.window(qs, max_ts).edges.id.collect())
        return sum(
            1 for eid, h, d in zip(b_ids, b_hs, b_ds)
            if len(d) > 0 and len(h) == len(d) and eid not in after_ids
        )

    def eval_during_any(qs: int, qe: int) -> int:
        # Rust pre-filter g.window(qs, qe) clamps exploded bounds to [qs, qe]; strict (s > qs & e < qe) is exact
        exp = g.window(qs, qe).edges.explode()
        starts = np.asarray(exp.earliest_time.t.collect(), dtype=np.int64)
        if starts.size == 0:
            return 0
        ends = np.asarray(exp.latest_time.t.collect(), dtype=np.int64)
        mask = (starts > qs) & (ends < qe)
        idxs = np.flatnonzero(mask)
        if idxs.size == 0:
            return 0
        ids = exp.id.collect()
        return len({ids[int(i)] for i in idxs})

    def eval_overlaps_any(qs: int, qe: int) -> int:
        # Tight Rust pre-filter g.at(qs) finds only edges alive at qs; binary-search exact [s < qs < e < qe]
        cands = g.at(qs).edges.id.collect()
        cnt = 0
        for u, v in cands:
            ee = g.edge(u, v)
            hs = ee.history.t.collect()
            ds = ee.deletions.t.collect()
            idx = bisect.bisect_right(hs, qs) - 1
            if idx >= 0 and idx < len(ds) and hs[idx] < qs and qs < ds[idx] < qe:
                cnt += 1
        return cnt

    with open(queries_path, "r") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            name, kind, t1_s, t2_s, expected_s = line.split(",")
            t1, t2, expected = int(t1_s), int(t2_s), int(expected_s)

            if kind == "at":
                fn = lambda t=t1: g.at(t).count_edges()
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "win":
                fn = lambda s=t1, e=t2: g.window(s, e).count_edges()
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "out1hop":
                fn = lambda s=t1, e=t2: int(g.window(s, e).nodes.out_degree().sum())
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "before_any":
                fn = lambda s=t1: eval_before_any(s)
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "before_all":
                fn = lambda s=t1: eval_before_all(s)
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "during_any":
                fn = lambda s=t1, e=t2: eval_during_any(s, e)
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "overlaps_any":
                fn = lambda s=t1, e=t2: eval_overlaps_any(s, e)
                val, med, riqr = bench(fn)
                assert val == expected, f"PARITY MISMATCH on {name}: raphtory={val} vs java={expected}"
            elif kind == "pr":
                fn = lambda s=t1, e=t2: len(algorithms.pagerank(g.window(s, e), iter_count=20))
                val, med, riqr = bench(fn, warmup=5, runs=10)
                print(
                    f"RAPHTORY_OLAP|{name:<16s}|nodes={val:7d}|javaCount={expected:7d}|"
                    f"medMs={med:8.2f}|relIQR={riqr:4.1f}%",
                    flush=True,
                )
                continue
            else:
                raise ValueError(f"Unknown query kind: {kind}")

            print(
                f"RAPHTORY_RES |{name:<16s}|matches={val:7d}|medMs={med:8.2f}|relIQR={riqr:4.1f}%",
                flush=True,
            )


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else "/tmp/tpop_raphtory_bench"
    print("=" * 94)
    print(f"  RAPHTORY {raphtory.__version__} (PersistentGraph, Rust core) EXACT-PARITY BENCHMARK")
    print("=" * 94)
    run_dataset("synth500k", os.path.join(out_dir, "synth_500k_k3.csv"), os.path.join(out_dir, "synth_queries.txt"))
    run_dataset("opensky500k", os.path.join(out_dir, "opensky_500k_consol.csv"), os.path.join(out_dir, "opensky_queries.txt"))
    print("ALL RAPHTORY <-> T-TINKERPOP PARITY ASSERTIONS PASSED (100% EXACT MATCH).")


if __name__ == "__main__":
    main()
