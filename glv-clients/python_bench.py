#!/usr/bin/env python3
"""
Python GLV (gremlin-python) Cross-Language Temporal Benchmark & Parity Verification.
Connects over WebSocket + GraphBinary v1 to the live T-TinkerPop Gremlin Server and
executes the exact 6 temporal queries (20 warmups + median of 15 timed runs),
asserting 100% result parity against the embedded Java ground truth.
"""
import json
import sys
import time

sys.path.insert(0, "/home/alex/Downloads/Διδακτορικο/T-tinkerpop/gremlin-python/src/main/python")

from gremlin_python.driver.driver_remote_connection import DriverRemoteConnection
from gremlin_python.process.anonymous_traversal import traversal
from gremlin_python.process.graph_traversal import __
from gremlin_python.process.traversal import (
    Lifetime,
    Temporal,
    TemporalP,
    TemporalPathTarget,
)


def main():
    params_path = sys.argv[1] if len(sys.argv) > 1 else "target/glv_params.json"
    with open(params_path) as f:
        cfg = json.load(f)

    url = f"ws://127.0.0.1:{cfg['port']}/gremlin"
    conn_g = DriverRemoteConnection(url, "g", max_msg_size=67_108_864)
    conn_gidx = DriverRemoteConnection(url, "gIdx", max_msg_size=67_108_864)
    try:
        g = traversal().with_remote(conn_g)
        g_idx = traversal().with_remote(conn_gidx)

        ref_lt = Lifetime.from_(cfg["refStart"], cfg["refEnd"])
        win_start = cfg["winStart"]
        win_end = cfg["winEnd"]
        hub = cfg["hubCode"]
        t0 = cfg["t0"]
        warmups = cfg["warmup"]
        iters = cfg["iters"]
        exp = cfg["expected"]

        queries = [
            ("Q1_Before", exp["Q1"], lambda: g.E().has_label("flight").temporal_before(ref_lt).with_("ANY").count().next()),
            ("Q2_IdxOverlaps", exp["Q2"], lambda: g_idx.E().has_label("flight").temporal_overlaps(ref_lt).with_("ANY").count().next()),
            ("Q3_LigozatBetween", exp["Q3"], lambda: g.E().has_label("flight").has("temporalIntervals", TemporalP.between(Temporal.precedes, Temporal.overlaps, ref_lt).any()).count().next()),
            ("Q4_Window", exp["Q4"], lambda: g.V().window(win_start, win_end).out("flight").count().next()),
            ("Q5_SeqPath", exp["Q5"], lambda: g.V().has("Airport", "code", hub).repeat(__.sequential_path("flight")).times(2).limit(1000).path().count().next()),
            ("Q6_tBFS", exp["Q6"], lambda: len(g.V().has("Airport", "code", hub).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0).next())),
        ]

        for name, expected_val, fn in queries:
            actual = fn()
            if actual != expected_val:
                raise AssertionError(f"Python-GLV parity mismatch on {name}: got {actual}, expected {expected_val}")
            for _ in range(warmups):
                fn()
            samples = []
            for _ in range(iters):
                t_start = time.perf_counter_ns()
                fn()
                samples.append((time.perf_counter_ns() - t_start) / 1_000_000.0)
            samples.sort()
            med = samples[iters // 2]
            rel_iqr = (samples[(3 * iters) // 4] - samples[iters // 4]) / max(med, 1e-6) * 100.0
            print(f"GLV|Python-GLV|{name}|count={actual}|median={med:.2f} ms|relIQR={rel_iqr:.1f}%", flush=True)
    finally:
        conn_g.close()
        conn_gidx.close()


if __name__ == "__main__":
    main()
