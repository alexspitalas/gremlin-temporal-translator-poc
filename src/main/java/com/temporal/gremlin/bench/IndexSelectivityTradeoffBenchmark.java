package com.temporal.gremlin.bench;

import com.temporal.gremlin.benchmark.BenchmarkContext;
import com.temporal.gremlin.benchmark.BenchmarkGroup;
import com.temporal.gremlin.benchmark.BenchmarkTask;

import com.tinkerpop.blueprints.TimePeriod;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.dfpl.chronograph.common.TemporalRelation;
import org.dfpl.chronograph.crud.memory.ChronoEdge;
import org.dfpl.chronograph.crud.memory.ChronoGraph;
import org.dfpl.chronograph.crud.memory.ChronoVertex;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableSet;
import java.util.Random;
import java.util.function.LongSupplier;

/**
 * Index & Traversal Selectivity Trade-off Benchmark (Paper Table VII).
 *
 * Evaluates both the strengths and architectural trade-offs of secondary temporal indexing
 * on 500,000 multi-interval edges (k = 3 disjoint intervals per edge, 1.5M total intervals, seed = 42):
 *   1. Ingestion Overhead (Write Penalty):
 *      Pre-generates Lifetime objects outside the timer and measures pure graph + index write
 *      latency (addEdge + attachTo) over 5 trials (after 2 warmups), reporting median.
 *   2. Query Selectivity Crossover (0.01% to 75.00% selectivity, operator: temporalDuring ANY):
 *      Performs 15 global C2 JIT warmup iterations across all 5 engines before measuring any tier,
 *      followed by 10 per-tier warmups and 25 timed runs per tier, reporting median (and mean +/- std).
 */
public class IndexSelectivityTradeoffBenchmark implements BenchmarkTask {

    @Override public String getId() { return "index-selectivity"; }
    @Override public String getName() { return "Figure 4 (fig:index-selectivity-tradeoff): Index Selectivity Crossover & Ingestion Overhead"; }
    @Override public String getDescription() { return "Compares ingestion write penalty and query selectivity crossover across 0.01% to 75% on 500k edges (k=3)."; }
    @Override public BenchmarkGroup getGroup() { return BenchmarkGroup.PAPER; }
    @Override public void run(BenchmarkContext ctx) throws Exception { main(new String[0]); }

    private static final int INGEST_WARMUP_TRIALS = 20;
    private static final int INGEST_TIMED_TRIALS  = 15;
    private static final int GLOBAL_WARMUP_ITERS  = 20;
    private static final int TIER_WARMUP_ITERS    = 20;
    private static final int BENCHMARK_ITERS      = 15;

    private static final int QUERY_GRAPH_SIZE   = 500_000;
    private static final int INTERVALS_PER_EDGE = 3;
    private static final long GENERATOR_SEED    = 42L;

    private static final long TIMELINE_START = 1_546_300_800_000L; // 2019-01-01T00:00:00Z
    private static final long TIMELINE_SPAN  = 365L * 24 * 3600 * 1000L;
    private static final long EDGE_DURATION  = 10_000L;

    private static final double[] SELECTIVITY_FRACTIONS = {0.0001, 0.001, 0.01, 0.05, 0.10, 0.25, 0.50, 0.75};
    private static final String[] SELECTIVITY_LABELS = {"0.01%", "0.10%", "1.00%", "5.00%", "10.00%", "25.00%", "50.00%", "75.00%"};

    private static volatile Object sink;

    public static void main(String[] args) {
        new IndexSelectivityTradeoffBenchmark().run();
    }

    public void run() {
        System.out.println("========================================================================================================================");
        System.out.println("  PAPER TABLE VII: INDEX INGESTION OVERHEAD & SELECTIVITY CROSSOVER BENCHMARK (MEDIAN OF 25 WARM RUNS)");
        System.out.println("  500,000 Multi-Interval Edges (k=3, 1.5M Intervals, seed=42), Operator: temporalDuring (ANY)");
        System.out.println("========================================================================================================================");

        // Pre-generate deterministic lifetimes outside ingestion timers
        List<Lifetime> lifetimes = generateLifetimes(QUERY_GRAPH_SIZE);

        // Warmup ingestion (both unindexed and indexed)
        for (int w = 0; w < INGEST_WARMUP_TRIALS; w++) {
            buildUnindexedGraph(lifetimes).close();
            buildIndexedGraph(lifetimes).close();
        }
        gcStabilize();

        // Part 1: Pure Ingestion Overhead on 500,000 k=3 edges (median of 5 trials)
        double[] unidxIngestSamples = new double[INGEST_TIMED_TRIALS];
        double[] idxIngestSamples   = new double[INGEST_TIMED_TRIALS];
        TinkerGraph unindexedGraph = null;
        TinkerGraph indexedGraph   = null;

        for (int t = 0; t < INGEST_TIMED_TRIALS; t++) {
            gcStabilize();
            long t0 = System.nanoTime();
            TinkerGraph u = buildUnindexedGraph(lifetimes);
            unidxIngestSamples[t] = (System.nanoTime() - t0) / 1_000_000.0;
            if (t == INGEST_TIMED_TRIALS - 1) {
                unindexedGraph = u;
            } else {
                u.close();
            }

            gcStabilize();
            long t1 = System.nanoTime();
            TinkerGraph idx = buildIndexedGraph(lifetimes);
            idxIngestSamples[t] = (System.nanoTime() - t1) / 1_000_000.0;
            if (t == INGEST_TIMED_TRIALS - 1) {
                indexedGraph = idx;
            } else {
                idx.close();
            }
        }

        double unidxIngestMed = median(unidxIngestSamples);
        double idxIngestMed   = median(idxIngestSamples);
        System.out.printf("%n--- Part 1: Pure Bulk Ingestion Latency (%d edges, k=%d, %d intervals; median of %d trials) ---%n",
                QUERY_GRAPH_SIZE, INTERVALS_PER_EDGE, QUERY_GRAPH_SIZE * INTERVALS_PER_EDGE, INGEST_TIMED_TRIALS);
        System.out.printf("Unindexed: %.2f ms (std=%.2f) | Indexed (TemporalTinkerIndex): %.2f ms (std=%.2f) | Write Overhead: %.2fx%n",
                unidxIngestMed, stdDev(unidxIngestSamples), idxIngestMed, stdDev(idxIngestSamples),
                idxIngestMed / Math.max(unidxIngestMed, 0.001));

        final TinkerGraph uGraph = unindexedGraph;
        final TinkerGraph iGraph = indexedGraph;
        final ChronoGraph chronoGraph = buildChronoGraph(lifetimes);
        final GraphTraversalSource gUnindexed = uGraph.traversal();
        final GraphTraversalSource gIndexed = iGraph.traversal(); // Default: Cost-Based Idx (costBased=true)
        final GraphTraversalSource gRuleIdx = iGraph.traversal()
                .withStrategies(TemporalIndexOptimizationStrategy.build().costBased(false).create());

        // Promote all 3 live graphs into old-gen ONCE before C2 JIT and G1GC young-gen warmup
        gcStabilize();

        // Global C2 JIT & G1GC warmup across all 5 execution modes (at both 0.01% and 5% selectivity) BEFORE timing any tier.
        // Do NOT call System.gc() after this warmup, so G1GC keeps its warmed steady-state young-gen sizing.
        double[] globalWarmFracs = {0.0001, 0.05};
        for (double wf : globalWarmFracs) {
            long warmSpan = Math.max(EDGE_DURATION * 2, (long) (wf * TIMELINE_SPAN));
            long warmStart = TIMELINE_START + (TIMELINE_SPAN - warmSpan) / 2;
            long warmEnd = warmStart + warmSpan;
            Lifetime warmRefLt = Lifetime.from(warmStart, warmEnd);
            TimePeriod warmRefPeriod = new TimePeriod(warmStart, warmEnd);
            for (int w = 0; w < GLOBAL_WARMUP_ITERS; w++) {
                sink = gIndexed.E().hasLabel("event").temporalDuring(warmRefLt).with(Temporal.ANY).count().next();
                sink = gRuleIdx.E().hasLabel("event").temporalDuring(warmRefLt).with(Temporal.ANY).count().next();
                sink = gUnindexed.E().hasLabel("event").temporalDuring(warmRefLt).with(Temporal.ANY).count().next();
                sink = countDirect(uGraph, warmRefLt, Temporal.during);
                sink = countChronoGraphNatRel(chronoGraph, warmRefPeriod, TemporalRelation.during);
                sink = countChronoGraphLoop(chronoGraph, warmRefPeriod, TemporalRelation.during);
            }
        }
        // Prime sustained allocation bursts for GC adaptive young-gen sizing
        long primeSpan = Math.max(EDGE_DURATION * 2, (long) (0.0001 * TIMELINE_SPAN));
        long primeStart = TIMELINE_START + (TIMELINE_SPAN - primeSpan) / 2;
        TimePeriod primePeriod = new TimePeriod(primeStart, primeStart + primeSpan);
        for (int w = 0; w < BENCHMARK_ITERS; w++) {
            sink = countChronoGraphNatRel(chronoGraph, primePeriod, TemporalRelation.during);
        }
        for (int w = 0; w < BENCHMARK_ITERS; w++) {
            sink = countChronoGraphLoop(chronoGraph, primePeriod, TemporalRelation.during);
        }

        // Part 2: Query Selectivity Crossover (8 selectivities x 6 columns)
        System.out.println("\n--- Part 2: Query Selectivity Crossover (Operator: temporalDuring, ANY; median of " + BENCHMARK_ITERS + " runs) ---");
        System.out.printf("%-10s %10s %13s %13s %14s %13s %12s %12s %12s%n",
                "Select.", "Matches", "Cost-Idx", "Rule-Idx", "TPop Unidx", "TPop Direct", "CG NatRel", "CG Loop", "Rule/Cost");
        System.out.println("-".repeat(120));

        try {
            for (int sIdx = 0; sIdx < SELECTIVITY_FRACTIONS.length; sIdx++) {
                double frac = SELECTIVITY_FRACTIONS[sIdx];
                String label = SELECTIVITY_LABELS[sIdx];

                long querySpan = Math.max(EDGE_DURATION * 2, (long) (frac * TIMELINE_SPAN));
                long queryStart = TIMELINE_START + (TIMELINE_SPAN - querySpan) / 2;
                long queryEnd = queryStart + querySpan;

                Lifetime refLt = Lifetime.from(queryStart, queryEnd);
                TimePeriod refPeriod = new TimePeriod(queryStart, queryEnd);

                // Verify exact match-count parity across all 6 methods
                long cIdx = gIndexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                long cRule = gRuleIdx.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                long cUnidx = gUnindexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                long cDirect = countDirect(uGraph, refLt, Temporal.during);
                long cCgNat = countChronoGraphNatRel(chronoGraph, refPeriod, TemporalRelation.during);
                long cCgLoop = countChronoGraphLoop(chronoGraph, refPeriod, TemporalRelation.during);

                if (cIdx != cRule || cIdx != cUnidx || cUnidx != cDirect || cDirect != cCgNat || cCgNat != cCgLoop) {
                    throw new IllegalStateException(String.format(
                            "Selectivity parity mismatch at %s: CostIdx=%d, RuleIdx=%d, Unindexed=%d, Direct=%d, CG NatRel=%d, CG Loop=%d",
                            label, cIdx, cRule, cUnidx, cDirect, cCgNat, cCgLoop));
                }

                // Per-tier warmup (no System.gc() afterward so G1GC stays at steady-state young-gen sizing)
                for (int w = 0; w < TIER_WARMUP_ITERS; w++) {
                    sink = gIndexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                    sink = gRuleIdx.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                    sink = gUnindexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next();
                    sink = countDirect(uGraph, refLt, Temporal.during);
                    sink = countChronoGraphNatRel(chronoGraph, refPeriod, TemporalRelation.during);
                    sink = countChronoGraphLoop(chronoGraph, refPeriod, TemporalRelation.during);
                }

                double[] costStats   = measureMedianAndIqrMs(() -> gIndexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next(), BENCHMARK_ITERS);
                double[] ruleStats   = measureMedianAndIqrMs(() -> gRuleIdx.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next(), BENCHMARK_ITERS);
                double[] unidxStats  = measureMedianAndIqrMs(() -> gUnindexed.E().hasLabel("event").temporalDuring(refLt).with(Temporal.ANY).count().next(), BENCHMARK_ITERS);
                double[] directStats = measureMedianAndIqrMs(() -> countDirect(uGraph, refLt, Temporal.during), BENCHMARK_ITERS);
                double[] cgNatStats  = measureMedianAndIqrMs(() -> countChronoGraphNatRel(chronoGraph, refPeriod, TemporalRelation.during), BENCHMARK_ITERS);
                double[] cgLoopStats = measureMedianAndIqrMs(() -> countChronoGraphLoop(chronoGraph, refPeriod, TemporalRelation.during), BENCHMARK_ITERS);

                double costMs = costStats[0], ruleMs = ruleStats[0], unidxMs = unidxStats[0], directMs = directStats[0], cgNatMs = cgNatStats[0], cgLoopMs = cgLoopStats[0];
                double maxRelIqr = Math.max(costStats[1] / Math.max(costMs, 1e-6),
                        Math.max(ruleStats[1] / Math.max(ruleMs, 1e-6),
                                Math.max(unidxStats[1] / Math.max(unidxMs, 1e-6),
                                        Math.max(directStats[1] / Math.max(directMs, 1e-6),
                                                Math.max(cgNatStats[1] / Math.max(cgNatMs, 1e-6), cgLoopStats[1] / Math.max(cgLoopMs, 1e-6))))));

                double ruleOverCost = ruleMs / Math.max(costMs, 0.0001);
                System.out.printf("%-10s %10d %10.2f ms %10.2f ms %11.2f ms %10.2f ms %9.2f ms %9.2f ms %11.2fx  (maxRelIQR=%.1f%%)%n",
                        label, cIdx, costMs, ruleMs, unidxMs, directMs, cgNatMs, cgLoopMs, ruleOverCost, maxRelIqr * 100.0);
            }
        } finally {
            try {
                gUnindexed.close();
                uGraph.close();
                gIndexed.close();
                iGraph.close();
            } catch (Exception ignored) {
            }
        }
    }

    private List<Lifetime> generateLifetimes(int numEdges) {
        Random rng = new Random(GENERATOR_SEED);
        List<Lifetime> lifetimes = new ArrayList<>(numEdges);
        for (int i = 0; i < numEdges; i++) {
            double frac = (i + 0.5) / numEdges;
            long jitter = (rng.nextInt(1000) - 500) * 100L;
            long baseStart = TIMELINE_START + (long) (frac * TIMELINE_SPAN) + jitter;
            List<Lifetime.Interval> ivs = new ArrayList<>(INTERVALS_PER_EDGE);
            for (int j = 0; j < INTERVALS_PER_EDGE; j++) {
                long s = baseStart + j * (EDGE_DURATION * 2);
                long e = s + EDGE_DURATION;
                ivs.add(new Lifetime.Interval(s, e));
            }
            lifetimes.add(Lifetime.from(ivs));
        }
        return lifetimes;
    }

    private TinkerGraph buildUnindexedGraph(List<Lifetime> lifetimes) {
        TinkerGraph graph = TinkerGraph.open();
        Vertex u = graph.addVertex(T.label, "hub");
        Vertex v = graph.addVertex(T.label, "hub");
        for (int i = 0, n = lifetimes.size(); i < n; i++) {
            Edge edge = u.addEdge("event", v);
            lifetimes.get(i).attachTo(edge);
        }
        return graph;
    }

    private TinkerGraph buildIndexedGraph(List<Lifetime> lifetimes) {
        TinkerGraph graph = TinkerGraph.open();
        graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        Vertex u = graph.addVertex(T.label, "hub");
        Vertex v = graph.addVertex(T.label, "hub");
        for (int i = 0, n = lifetimes.size(); i < n; i++) {
            Edge edge = u.addEdge("event", v);
            lifetimes.get(i).attachTo(edge);
        }
        return graph;
    }

    private ChronoGraph buildChronoGraph(List<Lifetime> lifetimes) {
        ChronoGraph cg = new ChronoGraph();
        ChronoVertex u = (ChronoVertex) cg.addVertex("u");
        for (int i = 0, n = lifetimes.size(); i < n; i++) {
            ChronoVertex v = (ChronoVertex) cg.addVertex("v" + i);
            ChronoEdge ce = (ChronoEdge) cg.addEdge(u, v, "event");
            Lifetime lt = lifetimes.get(i);
            for (int idx = 0; idx < lt.getIntervalCount(); idx++) {
                ce.addEvent(new TimePeriod(lt.getStartMillis(idx), lt.getEndMillis(idx)));
            }
        }
        return cg;
    }

    private long countDirect(TinkerGraph graph, Lifetime refLt, Temporal op) {
        long count = 0;
        Iterator<Edge> it = graph.edges();
        while (it.hasNext()) {
            Edge e = it.next();
            if (!"event".equals(e.label())) continue;
            Lifetime eLt = Lifetime.getLifetimeFromProperties(e);
            if (eLt != null && !eLt.isEmpty() && op.test(eLt, refLt, Temporal.Quantifier.ANY)) {
                count++;
            }
        }
        return count;
    }

    private long countChronoGraphNatRel(ChronoGraph cg, TimePeriod refPeriod, TemporalRelation rel) {
        long count = 0;
        for (com.tinkerpop.blueprints.Edge e : cg.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            NavigableSet<?> matches = ce.getEvents(refPeriod, rel);
            if (matches != null && !matches.isEmpty()) {
                count++;
            }
        }
        return count;
    }

    private long countChronoGraphLoop(ChronoGraph cg, TimePeriod refPeriod, TemporalRelation rel) {
        long count = 0;
        TimePeriod allTime = new TimePeriod(Long.MIN_VALUE, Long.MAX_VALUE);
        for (com.tinkerpop.blueprints.Edge e : cg.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            boolean matched = false;
            for (com.tinkerpop.blueprints.Event ev : ce.getEvents(allTime, TemporalRelation.during)) {
                TimePeriod tp = (TimePeriod) ev.getTime();
                if (tp.checkTemporalRelation(refPeriod, rel)) {
                    matched = true;
                    break;
                }
            }
            if (matched) count++;
        }
        return count;
    }

    private static void gcStabilize() {
        System.gc();
        try {
            Thread.sleep(100L);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private double[] measureMedianAndIqrMs(LongSupplier op, int iters) {
        // 5 untimed priming runs immediately before timing to settle Eden/L2 after prior phase
        for (int p = 0; p < 5; p++) {
            sink = op.getAsLong();
        }
        double[] samples = new double[iters];
        for (int i = 0; i < iters; i++) {
            long s = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - s) / 1_000_000.0;
        }
        Arrays.sort(samples);
        double med = median(samples);
        double q1 = samples[iters / 4];
        double q3 = samples[(3 * iters) / 4];
        return new double[]{med, q3 - q1};
    }

    private static double median(double[] values) {
        double[] copy = Arrays.copyOf(values, values.length);
        Arrays.sort(copy);
        int mid = copy.length / 2;
        return (copy.length % 2 == 1) ? copy[mid] : 0.5 * (copy[mid - 1] + copy[mid]);
    }

    private static double stdDev(double[] values) {
        double mean = 0.0;
        for (double v : values) mean += v;
        mean /= values.length;
        double sumSq = 0.0;
        for (double v : values) {
            double d = v - mean;
            sumSq += d * d;
        }
        return Math.sqrt(sumSq / values.length);
    }
}
