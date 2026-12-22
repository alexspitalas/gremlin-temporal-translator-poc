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
    seed: u64,
    p1: i64,
    p2: i64,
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

fn measure_custom<F: Fn() -> usize>(f: F, warmup: usize, runs: usize) -> (usize, f64, f64) {
    let mut last = 0usize;
    for _ in 0..warmup {
        last = black_box(f());
    }
    let mut samples = Vec::with_capacity(runs);
    for _ in 0..runs {
        let t0 = Instant::now();
        let c = black_box(f());
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        debug_assert_eq!(c, last);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let med = samples[runs / 2];
    let q1 = samples[runs / 4];
    let q3 = samples[(3 * runs) / 4];
    let rel_iqr = if med > 1e-6 { ((q3 - q1) / med) * 100.0 } else { 0.0 };
    (last, med, rel_iqr)
}

fn load_persistent_graph(csv_path: &str) -> (PersistentGraph, usize, f64) {
    let file = File::open(csv_path).expect("failed to open CSV");
    let mut rows: Vec<(u64, u64, i64, i64)> = Vec::new();
    for (idx, line_res) in BufReader::with_capacity(1 << 20, file).lines().enumerate() {
        let line = line_res.expect("read line");
        if idx == 0 {
            continue;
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
            seed: p[4].parse().unwrap(),
            p1: p[5].parse().unwrap(),
            p2: p[6].parse().unwrap(),
            expected: p[7].parse().unwrap(),
        });
    }
    out
}

/// Core Allen predicates in pure native Rust (zero Python/FFI, zero per-edge heap allocation)
fn eval_before_any(g: &PersistentGraph, q_s: i64) -> usize {
    let view = g.before(q_s);
    view.nodes()
        .par_iter()
        .map(|n| n.out_edges().iter().filter(|e| !e.deletions().is_empty()).count())
        .sum()
}

fn eval_before_all(g: &PersistentGraph, q_s: i64) -> usize {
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

/// Extract scoped [max(s, w_s), min(e, w_e)) intervals of an edge inside [w_s, w_e).
fn scoped_intervals(g: &PersistentGraph, u: u64, v: u64, w_s: i64, w_e: i64) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    if let Some(full) = g.edge(u, v) {
        for (s, e) in full.history().t().iter().zip(full.deletions().t().iter()) {
            let cs = s.max(w_s);
            let ce = e.min(w_e);
            if cs < ce {
                out.push((cs, ce));
            }
        }
    }
    out
}

/// Custom hand-coded Rust DFS for k-hop delay-bounded sequential simple paths with destination criterion (dst % 10 == 0).
/// Raphtory has NO native support for delay-bounded multi-interval sequential paths, so users must implement this manually.
fn eval_seq_path(
    g: &PersistentGraph,
    seed: u64,
    w_s: i64,
    w_e: i64,
    hops: usize,
    min_delay: i64,
    max_delay: i64,
) -> usize {
    let view = g.window(w_s, w_e);
    fn dfs(
        g: &PersistentGraph,
        view: &raphtory::db::graph::views::window_graph::WindowedGraph<PersistentGraph>,
        cur: u64,
        depth: usize,
        hops: usize,
        w_s: i64,
        w_e: i64,
        min_delay: i64,
        max_delay: i64,
        visited: &mut Vec<u64>,
        prev_ivs: &[(i64, i64)],
    ) -> usize {
        let Some(node) = view.node(cur) else {
            return 0;
        };
        let mut total = 0usize;
        for edge in node.out_edges().iter() {
            let nxt = edge.dst().id().as_u64().unwrap();
            if visited.contains(&nxt) {
                continue;
            }
            if depth + 1 == hops && (nxt % 10) != 0 {
                continue;
            }
            let cur_ivs = scoped_intervals(g, cur, nxt, w_s, w_e);
            if cur_ivs.is_empty() {
                continue;
            }
            let next_active: Vec<(i64, i64)> = if depth == 0 {
                cur_ivs
            } else {
                // Two-pointer / window filter: keep cur interval (s2, e2) iff exists prev (s1, e1) with min_delay <= s2 - e1 <= max_delay
                let mut filtered = Vec::new();
                let mut j = 0usize;
                for &(s2, e2) in &cur_ivs {
                    while j < prev_ivs.len() && s2 - prev_ivs[j].1 > max_delay {
                        j += 1;
                    }
                    if j < prev_ivs.len() && s2 - prev_ivs[j].1 >= min_delay {
                        filtered.push((s2, e2));
                    }
                }
                filtered
            };
            if next_active.is_empty() {
                continue;
            }
            if depth + 1 == hops {
                total += 1;
            } else {
                visited.push(nxt);
                total += dfs(
                    g,
                    view,
                    nxt,
                    depth + 1,
                    hops,
                    w_s,
                    w_e,
                    min_delay,
                    max_delay,
                    visited,
                    &next_active,
                );
                visited.pop();
            }
        }
        total
    }

    let mut visited = Vec::with_capacity(hops + 1);
    visited.push(seed);
    dfs(g, &view, seed, 0, hops, w_s, w_e, min_delay, max_delay, &mut visited, &[])
}

/// Custom hand-coded Rust DFS for k-hop continuous simple paths (non-empty cumulative intersection across all hops)
/// with destination criterion (dst % 10 == 0). Not natively supported by Raphtory.
fn eval_cont_path(g: &PersistentGraph, seed: u64, w_s: i64, w_e: i64, hops: usize) -> usize {
    let view = g.window(w_s, w_e);
    fn intersect(a: &[(i64, i64)], b: &[(i64, i64)]) -> Vec<(i64, i64)> {
        let mut out = Vec::new();
        let (mut i, mut j) = (0usize, 0usize);
        while i < a.len() && j < b.len() {
            let s = a[i].0.max(b[j].0);
            let e = a[i].1.min(b[j].1);
            if s < e {
                out.push((s, e));
            }
            if a[i].1 < b[j].1 {
                i += 1;
            } else {
                j += 1;
            }
        }
        out
    }

    fn dfs(
        g: &PersistentGraph,
        view: &raphtory::db::graph::views::window_graph::WindowedGraph<PersistentGraph>,
        cur: u64,
        depth: usize,
        hops: usize,
        w_s: i64,
        w_e: i64,
        visited: &mut Vec<u64>,
        acc: &[(i64, i64)],
    ) -> usize {
        let Some(node) = view.node(cur) else {
            return 0;
        };
        let mut total = 0usize;
        for edge in node.out_edges().iter() {
            let nxt = edge.dst().id().as_u64().unwrap();
            if visited.contains(&nxt) {
                continue;
            }
            if depth + 1 == hops && (nxt % 10) != 0 {
                continue;
            }
            let cur_ivs = scoped_intervals(g, cur, nxt, w_s, w_e);
            if cur_ivs.is_empty() {
                continue;
            }
            let next_acc = if depth == 0 { cur_ivs } else { intersect(acc, &cur_ivs) };
            if next_acc.is_empty() {
                continue;
            }
            if depth + 1 == hops {
                total += 1;
            } else {
                visited.push(nxt);
                total += dfs(g, view, nxt, depth + 1, hops, w_s, w_e, visited, &next_acc);
                visited.pop();
            }
        }
        total
    }

    let mut visited = Vec::with_capacity(hops + 1);
    visited.push(seed);
    dfs(g, &view, seed, 0, hops, w_s, w_e, &mut visited, &[])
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
    let threads = rayon::current_num_threads();

    let (g, n_intervals, load_ms) = load_persistent_graph(csv_path);
    let rss_after_load = read_vm_hwm_mb();
    println!(
        "RUST_LOAD|{}|t={}|nodes={}|edges={}|intervals={}|loadMs={:.2}|peakRssMB={:.1}",
        tag,
        threads,
        g.count_nodes(),
        g.count_edges(),
        n_intervals,
        load_ms,
        rss_after_load
    );

    let queries = load_queries(queries_path);
    for q in &queries {
        let (cnt, med_ms, rel_iqr) = match q.op.as_str() {
            "at" => measure_custom(|| g.at(q.q_s).count_edges(), WARMUP_ITERS, TIMED_ITERS),
            "win" => measure_custom(|| g.window(q.q_s, q.q_e).count_edges(), WARMUP_ITERS, TIMED_ITERS),
            "win_lim100" => measure_custom(
                || g.window(q.q_s, q.q_e).edges().iter().take(100).count(),
                WARMUP_ITERS,
                TIMED_ITERS,
            ),
            "win_mat" => measure_custom(
                || {
                    let view = g.window(q.q_s, q.q_e);
                    let chunks: Vec<Vec<(u64, u64)>> = view
                        .nodes()
                        .par_iter()
                        .fold(Vec::new, |mut acc, n| {
                            for e in n.out_edges().iter() {
                                acc.push((
                                    e.src().id().as_u64().unwrap(),
                                    e.dst().id().as_u64().unwrap(),
                                ));
                            }
                            acc
                        })
                        .collect();
                    let total: usize = chunks.iter().map(|c| c.len()).sum();
                    let mut out = Vec::with_capacity(total);
                    for c in chunks {
                        out.extend(c);
                    }
                    out.len()
                },
                WARMUP_ITERS,
                TIMED_ITERS,
            ),
            "hub_1hop" => measure_custom(
                || {
                    g.window(q.q_s, q.q_e)
                        .node(q.seed)
                        .map(|n| n.out_edges().iter().count())
                        .unwrap_or(0)
                },
                WARMUP_ITERS,
                TIMED_ITERS,
            ),
            "before_any" => measure_custom(|| eval_before_any(&g, q.q_s), WARMUP_ITERS, TIMED_ITERS),
            "before_all" => measure_custom(|| eval_before_all(&g, q.q_s), WARMUP_ITERS, TIMED_ITERS),
            "during_any" => measure_custom(|| eval_during_any(&g, q.q_s, q.q_e), WARMUP_ITERS, TIMED_ITERS),
            "overlaps_any" => measure_custom(|| eval_overlaps_any(&g, q.q_s, q.q_e), WARMUP_ITERS, TIMED_ITERS),
            "path3_seq" => measure_custom(
                || eval_seq_path(&g, q.seed, q.q_s, q.q_e, 3, q.p1, q.p2),
                5,
                10,
            ),
            "path4_seq" => measure_custom(
                || eval_seq_path(&g, q.seed, q.q_s, q.q_e, 4, q.p1, q.p2),
                3,
                7,
            ),
            "path3_cont" => measure_custom(
                || eval_cont_path(&g, q.seed, q.q_s, q.q_e, 3),
                5,
                10,
            ),
            other => panic!("Unsupported op: {}", other),
        };
        assert_eq!(
            cnt, q.expected,
            "PARITY MISMATCH on {} ({}): rust={} vs java={}",
            q.name, q.op, cnt, q.expected
        );
        println!(
            "RUST_RES|{}|t={}|{:<18}|matches={:7}|medMs={:8.2}|relIQR={:4.1}%",
            tag, threads, q.name, cnt, med_ms, rel_iqr
        );
    }
    println!(
        "RUST_RSS_FINAL|{}|t={}|peakRssMB={:.1}",
        tag,
        threads,
        read_vm_hwm_mb()
    );
}
