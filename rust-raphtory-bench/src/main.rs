use raphtory::core::storage::timeindex::AsTime;
use raphtory::prelude::*;
use rayon::prelude::*;
use std::env;
use std::fs::File;
use std::hint::black_box;
use std::io::{BufRead, BufReader};
use std::time::Instant;

const WARMUP_ITERS: usize = 20;
const TIMED_ITERS: usize = 15;

struct QuerySpec {
    name: String,
    op: String,
    q_s: i64,
    q_e: i64,
    expected: usize,
}

fn read_vm_hwm_mb() -> f64 {
    if let Ok(file) = File::open("/proc/self/status") {
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            if let Some(rest) = line.strip_prefix("VmHWM:") {
                if let Some(kb_str) = rest.split_whitespace().next() {
                    if let Ok(kb) = kb_str.parse::<f64>() {
                        return kb / 1024.0;
                    }
                }
            }
        }
    }
    -1.0
}

fn measure<F: Fn() -> usize>(f: F) -> (usize, f64, f64) {
    let mut last = 0usize;
    for _ in 0..WARMUP_ITERS {
        last = black_box(f());
    }
    let mut samples = Vec::with_capacity(TIMED_ITERS);
    for _ in 0..TIMED_ITERS {
        let t0 = Instant::now();
        let c = black_box(f());
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        debug_assert_eq!(c, last);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let med = samples[TIMED_ITERS / 2];
    let q1 = samples[TIMED_ITERS / 4];
    let q3 = samples[(3 * TIMED_ITERS) / 4];
    let rel_iqr = if med > 1e-6 { ((q3 - q1) / med) * 100.0 } else { 0.0 };
    (last, med, rel_iqr)
}

fn load_persistent_graph(csv_path: &str) -> (PersistentGraph, usize, f64) {
    let file = File::open(csv_path).expect("failed to open CSV");
    let mut rows: Vec<(u64, u64, i64, i64)> = Vec::new();
    for (idx, line_res) in BufReader::with_capacity(1 << 20, file).lines().enumerate() {
        let line = line_res.expect("read line");
        if idx == 0 {
            continue; // skip header
        }
        let mut it = line.split(',');
        let u: u64 = it.next().unwrap().parse().unwrap();
        let v: u64 = it.next().unwrap().parse().unwrap();
        let s: i64 = it.next().unwrap().parse().unwrap();
        let e: i64 = it.next().unwrap().parse().unwrap();
        rows.push((u, v, s, e));
    }

    let n_intervals = rows.len();
    let t0 = Instant::now();
    let g = PersistentGraph::new();
    for &(u, v, s, e) in &rows {
        g.add_edge(s, u, v, NO_PROPS, None).expect("add_edge");
        g.delete_edge(e, u, v, None).expect("delete_edge");
    }
    let load_ms = t0.elapsed().as_secs_f64() * 1000.0;
    drop(rows);
    (g, n_intervals, load_ms)
}

fn load_queries(path: &str) -> Vec<QuerySpec> {
    let file = File::open(path).expect("failed to open queries file");
    let mut out = Vec::new();
    for line_res in BufReader::new(file).lines() {
        let line = line_res.expect("read query line");
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let p: Vec<&str> = trimmed.split(',').collect();
        out.push(QuerySpec {
            name: p[0].to_string(),
            op: p[1].to_string(),
            q_s: p[2].parse().unwrap(),
            q_e: p[3].parse().unwrap(),
            expected: p[4].parse().unwrap(),
        });
    }
    out
}

/// Pure native Rust (zero Python/FFI, zero per-edge heap allocation, full 24-thread Rayon parallelism)
/// Allen interval evaluations over Raphtory 0.19.8 PersistentGraph.
/// Uses Raphtory's native pre-filtering (before/window/at) + parallel node-partitioned out_edges()
/// iteration over lazy HistoryTimestamp iterators.
fn eval_before_any(g: &PersistentGraph, q_s: i64) -> usize {
    // Allen precedes(ANY): exists interval [s, e) with e < q_s.
    // Every matching edge has at least one deletion strictly inside g.before(q_s) = (-inf, q_s).
    let view = g.before(q_s);
    view.nodes()
        .par_iter()
        .map(|n| {
            n.out_edges()
                .iter()
                .filter(|e| !e.deletions().is_empty())
                .count()
        })
        .sum()
}

fn eval_before_all(g: &PersistentGraph, q_s: i64) -> usize {
    // Allen precedes(ALL): all intervals [s, e) satisfy e < q_s <=> latest deletion on FULL edge < q_s
    // and latest addition < latest deletion (all intervals closed before q_s).
    let view = g.before(q_s);
    view.nodes()
        .par_iter()
        .map(|n| {
            n.out_edges()
                .iter()
                .filter(|e| {
                    if let Some(full) = g.edge(e.src().id(), e.dst().id()) {
                        match (full.history().last(), full.deletions().last()) {
                            (Some(last_add), Some(last_del)) => {
                                last_del.t() < q_s && last_add.t() < last_del.t()
                            }
                            _ => false,
                        }
                    } else {
                        false
                    }
                })
                .count()
        })
        .sum()
}

fn eval_during_any(g: &PersistentGraph, q_s: i64, q_e: i64) -> usize {
    // Allen during(ANY): exists [s, e) with s > q_s && e < q_e.
    // Every matching edge appears in g.window(q_s, q_e); inspect exact paired (adds, dels) lazily.
    let view = g.window(q_s, q_e);
    view.nodes()
        .par_iter()
        .map(|n| {
            n.out_edges()
                .iter()
                .filter(|e| {
                    if let Some(full) = g.edge(e.src().id(), e.dst().id()) {
                        full.history()
                            .t()
                            .iter()
                            .zip(full.deletions().t().iter())
                            .any(|(s, end_t)| s > q_s && end_t < q_e)
                    } else {
                        false
                    }
                })
                .count()
        })
        .sum()
}

fn eval_overlaps_any(g: &PersistentGraph, q_s: i64, q_e: i64) -> usize {
    // Allen overlaps(ANY): exists [s, e) with s < q_s < e < q_e.
    // Every matching edge is alive at instant q_s, so g.at(q_s) is a sound point candidate pre-filter.
    let view = g.at(q_s);
    view.nodes()
        .par_iter()
        .map(|n| {
            n.out_edges()
                .iter()
                .filter(|e| {
                    if let Some(full) = g.edge(e.src().id(), e.dst().id()) {
                        full.history()
                            .t()
                            .iter()
                            .zip(full.deletions().t().iter())
                            .any(|(s, end_t)| s < q_s && end_t > q_s && end_t < q_e)
                    } else {
                        false
                    }
                })
                .count()
        })
        .sum()
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 4 {
        eprintln!("Usage: raphtory-bench <dataset_tag> <csv_path> <queries_path>");
        std::process::exit(1);
    }
    let tag = &args[1];
    let csv_path = &args[2];
    let queries_path = &args[3];

    let (g, n_intervals, load_ms) = load_persistent_graph(csv_path);
    let rss_after_load = read_vm_hwm_mb();
    println!(
        "RUST_LOAD|{}|nodes={}|edges={}|intervals={}|loadMs={:.2}|peakRssMB={:.1}",
        tag,
        g.count_nodes(),
        g.count_edges(),
        n_intervals,
        load_ms,
        rss_after_load
    );

    let queries = load_queries(queries_path);
    for q in &queries {
        let (cnt, med_ms, rel_iqr) = match q.op.as_str() {
            "at" => measure(|| g.at(q.q_s).count_edges()),
            "win" => measure(|| g.window(q.q_s, q.q_e).count_edges()),
            "before_any" => measure(|| eval_before_any(&g, q.q_s)),
            "before_all" => measure(|| eval_before_all(&g, q.q_s)),
            "during_any" => measure(|| eval_during_any(&g, q.q_s, q.q_e)),
            "overlaps_any" => measure(|| eval_overlaps_any(&g, q.q_s, q.q_e)),
            other => panic!("Unsupported op: {}", other),
        };
        assert_eq!(
            cnt, q.expected,
            "PARITY MISMATCH on {} ({}): rust={} vs java={}",
            q.name, q.op, cnt, q.expected
        );
        println!(
            "RUST_RES|{}|{:<16}|matches={:7}|medMs={:8.2}|relIQR={:4.1}%",
            tag, q.name, cnt, med_ms, rel_iqr
        );
    }
    println!(
        "RUST_RSS_FINAL|{}|peakRssMB={:.1}",
        tag,
        read_vm_hwm_mb()
    );
}
