package com.temporal.gremlin.bench;

import com.temporal.gremlin.benchmark.BenchmarkContext;
import com.temporal.gremlin.benchmark.BenchmarkGroup;
import com.temporal.gremlin.benchmark.BenchmarkTask;

import org.apache.tinkerpop.gremlin.process.traversal.Operator;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.BufferedReader;
import java.io.FileReader;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Temporal Path Semantics Scalability Benchmark (Paper Figure 5).
 *
 * Evaluates continuousPath("flight"), pairwiseContinuousPath("flight"), and sequentialPath("flight")
 * on the 1.1M-edge OpenSky Flight Single File dataset (flightlist_20190101_20190131.csv) starting
 * from the highest-degree hub airport (KLAX), across path depths d in {2, 3, 4, 5} and result limits
 * L in {100, 1_000, 10_000} under the uniform 16 GB warm-JVM median protocol.
 */
public class TemporalPathSemanticsBenchmark implements BenchmarkTask {

    @Override public String getId() { return "path-semantics"; }
    @Override public String getName() { return "Figure 5 (fig:path-semantics): Temporal Path Semantics (Continuous, Pairwise, Sequential)"; }
    @Override public String getDescription() { return "Evaluates Continuous, Pairwise-Continuous, and Sequential path traversal across depths 2-5 hops and limits 100-10k."; }
    @Override public BenchmarkGroup getGroup() { return BenchmarkGroup.PAPER; }
    @Override public void run(BenchmarkContext ctx) throws Exception { main(new String[0]); }

    private static final String CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int[] DEPTHS = {2, 3, 4, 5};
    private static final int[] LIMITS = {100, 1_000, 10_000};
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        String filterMode = args.length > 0 ? args[0] : "all"; // all | sequential | pairwise | continuous
        System.out.println("==========================================================================================");
        System.out.println("  PAPER FIGURE 5: TEMPORAL PATH SEMANTICS BENCHMARK (16 GB WARM-JVM MEDIAN)");
        System.out.println("  Dataset: OpenSky Flight Single File (1.1M edges), Depths 2..5, Limits 100 / 1k / 10k");
        System.out.println("==========================================================================================");

        TinkerGraph graph = TinkerGraph.open();
        Map<String, Vertex> airports = new HashMap<>();
        int cnt = 0;
        try (BufferedReader br = new BufferedReader(new FileReader(CSV_PATH))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = line.split(",");
                if (p.length < 9) continue;
                String o = p[5].trim(), d = p[6].trim();
                if (o.isEmpty() || d.isEmpty()) continue;
                long s, e;
                try {
                    s = OffsetDateTime.parse(p[7].trim(), CSV_FMT).toInstant().toEpochMilli();
                    e = OffsetDateTime.parse(p[8].trim(), CSV_FMT).toInstant().toEpochMilli();
                } catch (Exception ex) { continue; }
                if (s >= e) continue;
                Vertex u = airports.computeIfAbsent(o, c -> graph.addVertex(T.label, "Airport", "code", c));
                Vertex v = airports.computeIfAbsent(d, c -> graph.addVertex(T.label, "Airport", "code", c));
                Edge edge = u.addEdge("flight", v, "startTime", s, "endTime", e);
                Lifetime.from(s, e).attachTo(edge);
                cnt++;
            }
        }

        GraphTraversalSource g = graph.traversal();
        Vertex hub = g.V().hasLabel("Airport")
                .order().by(__.outE("flight").count(), Order.desc).limit(1).next();
        final Object hubId = hub.id();
        String hubCode = hub.value("code").toString();
        long hubOutDeg = g.V(hubId).outE("flight").count().next();
        System.out.printf("Loaded %,d flight edges across %,d airports. Source hub: %s (out-degree=%,d).%n%n",
                cnt, airports.size(), hubCode, hubOutDeg);

        // Promote live graph to old-gen once before C2 JIT warmup
        System.gc();
        Thread.sleep(100L);

        final int WARMUP_ITERS = 20;
        final int TIMED_ITERS  = 15;

        // Global classloading / Gremlin strategy-pipeline pre-warm before measuring the first point
        for (int w = 0; w < WARMUP_ITERS; w++) {
            sink = runPath(g, hubId, "sequential", 2, 100);
        }

        if ("sack".equals(filterMode)) {
            runSackComparisonInSameHarness(g, hubId, WARMUP_ITERS, TIMED_ITERS);
            g.close();
            graph.close();
            return;
        }

        if ("deep".equals(filterMode)) {
            runDeepPathScaling(g, hubId, WARMUP_ITERS, TIMED_ITERS);
            g.close();
            graph.close();
            return;
        }

        String[] modes = "all".equals(filterMode)
                ? new String[]{"sequential", "pairwise", "continuous"}
                : new String[]{filterMode};

        System.out.printf("%-12s %6s %8s %10s %12s %12s%n",
                "Semantics", "Depth", "Limit", "Paths", "Median(ms)", "RelIQR(%)");
        System.out.println("-".repeat(66));

        for (String mode : modes) {
            for (int limit : LIMITS) {
                for (int depth : DEPTHS) {
                    final String m = mode;
                    final int d = depth;
                    final int l = limit;
                    LongSupplier op = () -> runPath(g, hubId, m, d, l);

                    long paths = 0;
                    for (int w = 0; w < WARMUP_ITERS; w++) {
                        paths = op.getAsLong();
                        sink = paths;
                    }
                    double[] samples = new double[TIMED_ITERS];
                    for (int i = 0; i < TIMED_ITERS; i++) {
                        long t0 = System.nanoTime();
                        sink = op.getAsLong();
                        samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
                    }
                    Arrays.sort(samples);
                    double med = samples[TIMED_ITERS / 2];
                    double q1 = samples[TIMED_ITERS / 4];
                    double q3 = samples[(3 * TIMED_ITERS) / 4];
                    double relIqr = (q3 - q1) / Math.max(med, 1e-6) * 100.0;

                    System.out.printf("%-12s %6d %8d %10d %12.2f %11.1f%%%n",
                            mode, depth, limit, paths, med, relIqr);
                    System.out.flush();
                }
            }
        }
        if ("all".equals(filterMode) || "sequential".equals(filterMode)) {
            runSackComparisonInSameHarness(g, hubId, WARMUP_ITERS, TIMED_ITERS);
        }
        g.close();
        graph.close();
    }

    private static void runSackComparisonInSameHarness(GraphTraversalSource g, Object hubId, int warmupIters, int timedIters) {
        System.out.println("\n--- 2-Hop Sequential Path vs. Vanilla Gremlin sack() / where() (Exact Same Harness, 20/15) ---");
        System.out.printf("%-8s %8s %14s %14s %14s %14s%n",
                "Limit", "Paths", "repeat(seq)", "unrolled seq", "vanilla sack", "fixed where");
        System.out.println("-".repeat(78));
        for (int lim : LIMITS) {
            final int l = lim;
            LongSupplier repeatSeq = () -> g.V(hubId).repeat(__.sequentialPath("flight")).times(2).limit(l).path().count().next();
            LongSupplier unrolledSeq = () -> g.V(hubId).sequentialPath("flight").sequentialPath("flight").limit(l).path().count().next();
            LongSupplier sackOp = () -> g.withSack(Long.MIN_VALUE).V(hubId)
                    .outE("flight").sack(Operator.assign).by("endTime").inV()
                    .outE("flight").as("e2").sack().as("prevEnd").select("e2")
                    .where("e2", P.gte("prevEnd")).by("startTime").by()
                    .sack(Operator.assign).by("endTime").inV()
                    .limit(l).path().count().next();
            LongSupplier whereOp = () -> g.V(hubId)
                    .outE("flight").as("e1").inV()
                    .outE("flight").as("e2").where("e2", P.gte("e1")).by("startTime").by("endTime").inV()
                    .limit(l).path().count().next();

            long c1 = repeatSeq.getAsLong(), c2 = unrolledSeq.getAsLong(), c3 = sackOp.getAsLong(), c4 = whereOp.getAsLong();
            if (c1 != c2 || c1 != c3 || c1 != c4) {
                throw new IllegalStateException("2-hop parity mismatch at limit=" + l + ": " + c1 + "/" + c2 + "/" + c3 + "/" + c4);
            }
            for (int w = 0; w < warmupIters; w++) {
                sink = repeatSeq.getAsLong();
                sink = unrolledSeq.getAsLong();
                sink = sackOp.getAsLong();
                sink = whereOp.getAsLong();
            }
            double[] s1 = new double[timedIters], s2 = new double[timedIters], s3 = new double[timedIters], s4 = new double[timedIters];
            for (int i = 0; i < timedIters; i++) {
                long t0 = System.nanoTime(); sink = repeatSeq.getAsLong(); s1[i] = (System.nanoTime() - t0) / 1_000_000.0;
                t0 = System.nanoTime(); sink = unrolledSeq.getAsLong(); s2[i] = (System.nanoTime() - t0) / 1_000_000.0;
                t0 = System.nanoTime(); sink = sackOp.getAsLong(); s3[i] = (System.nanoTime() - t0) / 1_000_000.0;
                t0 = System.nanoTime(); sink = whereOp.getAsLong(); s4[i] = (System.nanoTime() - t0) / 1_000_000.0;
            }
            Arrays.sort(s1); Arrays.sort(s2); Arrays.sort(s3); Arrays.sort(s4);
            System.out.printf("%-8d %8d %11.2f ms %11.2f ms %11.2f ms %11.2f ms%n",
                    l, c1, s1[timedIters / 2], s2[timedIters / 2], s3[timedIters / 2], s4[timedIters / 2]);
            System.out.flush();
        }
    }

    private static void runDeepPathScaling(GraphTraversalSource g, Object hubId, int warmupIters, int timedIters) {
        final int[] deepDepths = {2, 4, 6, 8, 10};
        final int limit = 1_000;
        System.out.println("\n--- Deep Path Scaling (r in {2, 4, 6, 8, 10}, Limit=1,000): Bounding O(r^2) Path Re-scanning ---");
        System.out.printf("%-12s %6s %8s %12s %12s %12s%n",
                "Mode", "Depth", "Paths", "Median(ms)", "RelIQR(%)", "ms/hop");
        System.out.println("-".repeat(68));
        String[] modes = {"sequential", "pairwise", "continuous"};
        for (String mode : modes) {
            for (int depth : deepDepths) {
                final String m = mode;
                final int d = depth;
                LongSupplier op = () -> runPath(g, hubId, m, d, limit);

                long paths = 0;
                for (int w = 0; w < warmupIters; w++) {
                    paths = op.getAsLong();
                    sink = paths;
                }
                double[] samples = new double[timedIters];
                for (int i = 0; i < timedIters; i++) {
                    long t0 = System.nanoTime();
                    sink = op.getAsLong();
                    samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
                }
                Arrays.sort(samples);
                double med = samples[timedIters / 2];
                double q1 = samples[timedIters / 4];
                double q3 = samples[(3 * timedIters) / 4];
                double relIqr = (q3 - q1) / Math.max(med, 1e-6) * 100.0;
                System.out.printf("DEEP_PATH|mode=%s|depth=%d|paths=%d|medMs=%.2f|relIQR=%.1f%%|msPerHop=%.2f%n",
                        m, d, paths, med, relIqr, med / d);
                System.out.flush();
            }
        }
    }

    private static long runPath(GraphTraversalSource g, Object hubId, String mode, int depth, int limit) {
        switch (mode) {
            case "sequential":
                return g.V(hubId).repeat(__.sequentialPath("flight")).times(depth).limit(limit).path().count().next();
            case "pairwise":
                return g.V(hubId).repeat(__.pairwiseContinuousPath("flight")).times(depth).limit(limit).path().count().next();
            case "continuous":
                return g.V(hubId).repeat(__.continuousPath("flight")).times(depth).limit(limit).path().count().next();
            default:
                throw new IllegalArgumentException("Unknown mode: " + mode);
        }
    }
}
