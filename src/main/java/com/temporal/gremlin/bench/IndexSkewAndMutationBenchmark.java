package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.util.Arrays;
import java.util.Random;
import java.util.TimeZone;

/**
 * Addresses Concerns 2 (Skewed Interval-Duration Index Behavior) & 6e (Mixed Static+Dynamic Index, Mutation Throughput):
 *   Part A: Skewed duration distribution (500K edges: 80% 1-hour events + 20% long-lived background intervals
 *           spanning 90% of the 1-year timeline) across end-anchored (endIndex), start-anchored (AVL),
 *           stabbing/overlap (maxEnd), and containment (during) queries.
 *   Part B: Mixed static (UNBOUNDED) + dynamic graph (500K edges: 50% static UNBOUNDED, 50% 1-hour events)
 *           validating TemporalIndexCore's O(1) unboundedElements separation.
 *   Part C: Dynamic mutation throughput (addInterval, dropInterval under DropMode.SOFT and DropMode.HARD),
 *           both unindexed and with TemporalTinkerIndex enabled.
 *
 * All timing follows the uniform 20-warmup / 15-timed-run median protocol on -Xms16g -Xmx16g -XX:+AlwaysPreTouch.
 */
public class IndexSkewAndMutationBenchmark {

    private static final int WARMUP = 20;
    private static final int RUNS   = 15;
    private static final int NUM_EDGES = 500_000;
    private static final int NUM_VERTICES = 20_000;
    private static final long BASE_MS = 1_577_836_800_000L; // 2020-01-01T00:00:00Z
    private static final long YEAR_MS = 365L * 24L * 3_600_000L;
    private static final long HOUR_MS = 3_600_000L;

    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String mode = args.length > 0 ? args[0].toLowerCase() : "all";
        if ("all".equals(mode) || "skew".equals(mode)) runSkewedDurationBenchmark();
        if ("all".equals(mode) || "mixed".equals(mode)) runMixedStaticDynamicBenchmark();
        if ("all".equals(mode) || "mutation".equals(mode)) runMutationThroughputBenchmark();
    }

    private static void runSkewedDurationBenchmark() throws Exception {
        System.out.println("============================================================================================");
        System.out.println("  PART A: SKEWED DURATION INDEX BENCHMARK (500K edges: 80% 1-hr events + 20% 90%-year spans)");
        System.out.println("============================================================================================");

        TinkerGraph gUnidx = TinkerGraph.open();
        TinkerGraph gIdx   = TinkerGraph.open();
        gIdx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);

        Vertex[] vU = new Vertex[NUM_VERTICES];
        Vertex[] vI = new Vertex[NUM_VERTICES];
        for (int i = 0; i < NUM_VERTICES; i++) {
            vU[i] = gUnidx.addVertex(T.id, i, T.label, "node");
            vI[i] = gIdx.addVertex(T.id, i, T.label, "node");
        }

        Random rnd = new Random(42L);
        long exactMeetTs = -1;
        long exactStartTs = -1;
        long exactFinishEndTs = -1;
        long exactEqStart = -1, exactEqEnd = -1;

        for (int i = 0; i < NUM_EDGES; i++) {
            int u = rnd.nextInt(NUM_VERTICES);
            int v = rnd.nextInt(NUM_VERTICES);
            long s, e;
            if (i < NUM_EDGES * 8 / 10) {
                // 80% short 1-hour events uniformly over 1 year
                s = BASE_MS + (long) (rnd.nextDouble() * (YEAR_MS - HOUR_MS));
                e = s + HOUR_MS;
                if (i == 1000) {
                    exactMeetTs = e;
                    exactStartTs = s;
                    exactFinishEndTs = e;
                    exactEqStart = s;
                    exactEqEnd = e;
                }
            } else {
                // 20% long-lived background intervals spanning 90% of the year
                long jitter = (long) (rnd.nextDouble() * (YEAR_MS * 0.05));
                s = BASE_MS + jitter;
                e = BASE_MS + (long) (YEAR_MS * 0.90) + jitter;
            }
            Lifetime lt = Lifetime.from(s, e);
            Edge eu = vU[u].addEdge("event", vU[v]);
            lt.attachTo(eu);
            Edge ei = vI[u].addEdge("event", vI[v]);
            lt.attachTo(ei);
        }

        GraphTraversalSource gu = gUnidx.traversal();
        GraphTraversalSource gi = gIdx.traversal();
        System.gc();
        Thread.sleep(100L);

        // Queries covering all 4 complexity classes
        Lifetime qEarlyBefore = Lifetime.from(BASE_MS + (long) (YEAR_MS * 0.005), BASE_MS + (long) (YEAR_MS * 0.01));
        Lifetime qLateAfter   = Lifetime.from(BASE_MS + (long) (YEAR_MS * 0.990), BASE_MS + (long) (YEAR_MS * 0.995));
        Lifetime qMeet        = Lifetime.from(exactMeetTs, exactMeetTs + HOUR_MS);
        Lifetime qMetBy       = Lifetime.from(exactStartTs - HOUR_MS, exactStartTs);
        Lifetime qStarts      = Lifetime.from(exactStartTs, exactStartTs + 2 * HOUR_MS);
        Lifetime qFinishes    = Lifetime.from(exactFinishEndTs - 2 * HOUR_MS, exactFinishEndTs);
        Lifetime qEquals      = Lifetime.from(exactEqStart, exactEqEnd);
        Lifetime qMidWindow   = Lifetime.from(BASE_MS + YEAR_MS / 2, BASE_MS + YEAR_MS / 2 + 2 * HOUR_MS);

        System.out.printf("%-26s | %9s | %10s | %10s | %9s | %s%n",
                "Query / Relation", "Matches", "Unidx(ms)", "Idx(ms)", "Speedup", "Index Path");

        benchPair("temporalBefore (0.4%)", () -> gu.E().temporalBefore(qEarlyBefore).count().next(),
                () -> gi.E().temporalBefore(qEarlyBefore).count().next(), "endIndex O(log N + R)");
        benchPair("temporalMeets (exact)", () -> gu.E().temporalMeets(qMeet).count().next(),
                () -> gi.E().temporalMeets(qMeet).count().next(), "endIndex O(log N + R)");
        benchPair("temporalFinishes (exact)", () -> gu.E().temporalFinishes(qFinishes).count().next(),
                () -> gi.E().temporalFinishes(qFinishes).count().next(), "endIndex O(log N + R_end)");
        benchPair("temporalAfter (0.4%)", () -> gu.E().temporalAfter(qLateAfter).count().next(),
                () -> gi.E().temporalAfter(qLateAfter).count().next(), "AVL start O(log N + R)");
        benchPair("temporalMetBy (exact)", () -> gu.E().temporalMetBy(qMetBy).count().next(),
                () -> gi.E().temporalMetBy(qMetBy).count().next(), "AVL start O(log N + R)");
        benchPair("temporalStarts (exact)", () -> gu.E().temporalStarts(qStarts).count().next(),
                () -> gi.E().temporalStarts(qStarts).count().next(), "AVL start O(log N + R_start)");
        benchPair("temporalEquals (exact)", () -> gu.E().temporalEquals(qEquals).count().next(),
                () -> gi.E().temporalEquals(qEquals).count().next(), "AVL start O(log N + R_start)");
        benchPair("temporalIntersects (mid)", () -> gu.E().temporalIntersects(qMidWindow).count().next(),
                () -> gi.E().temporalIntersects(qMidWindow).count().next(), "AVL maxEnd O(log N + R_ovl)");
        benchPair("temporalOverlaps (mid)", () -> gu.E().temporalOverlaps(qMidWindow).count().next(),
                () -> gi.E().temporalOverlaps(qMidWindow).count().next(), "AVL maxEnd O(log N + R_ovl)");
        benchPair("temporalDuring (mid)", () -> gu.E().temporalDuring(qMidWindow).count().next(),
                () -> gi.E().temporalDuring(qMidWindow).count().next(), "AVL maxEnd O(log N + R_ovl)");

        gu.close(); gi.close(); gUnidx.close(); gIdx.close();
    }

    private static void runMixedStaticDynamicBenchmark() throws Exception {
        System.out.println("\n============================================================================================");
        System.out.println("  PART B: MIXED STATIC (UNBOUNDED) + DYNAMIC BENCHMARK (500K edges: 50% static, 50% dynamic)");
        System.out.println("============================================================================================");

        TinkerGraph gUnidx = TinkerGraph.open();
        TinkerGraph gIdx   = TinkerGraph.open();
        gIdx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);

        Vertex[] vU = new Vertex[NUM_VERTICES];
        Vertex[] vI = new Vertex[NUM_VERTICES];
        for (int i = 0; i < NUM_VERTICES; i++) {
            vU[i] = gUnidx.addVertex(T.id, i, T.label, "node");
            vI[i] = gIdx.addVertex(T.id, i, T.label, "node");
        }

        Random rnd = new Random(42L);
        for (int i = 0; i < NUM_EDGES; i++) {
            int u = rnd.nextInt(NUM_VERTICES);
            int v = rnd.nextInt(NUM_VERTICES);
            Edge eu = vU[u].addEdge("event", vU[v]);
            Edge ei = vI[u].addEdge("event", vI[v]);
            if (i % 2 == 0) {
                // 50% Dynamic 1-hour events
                long s = BASE_MS + (long) (rnd.nextDouble() * (YEAR_MS - HOUR_MS));
                Lifetime lt = Lifetime.from(s, s + HOUR_MS);
                lt.attachTo(eu);
                lt.attachTo(ei);
            }
            // 50% Static untimed edges -> Lifetime.UNBOUNDED (placed in O(1) unboundedElements set!)
        }

        GraphTraversalSource gu = gUnidx.traversal();
        GraphTraversalSource gi = gIdx.traversal();
        System.gc();
        Thread.sleep(100L);

        Lifetime qBefore = Lifetime.from(BASE_MS + (long) (YEAR_MS * 0.005), BASE_MS + (long) (YEAR_MS * 0.01));
        Lifetime qDuring = Lifetime.from(BASE_MS + YEAR_MS / 2, BASE_MS + YEAR_MS / 2 + 24 * HOUR_MS);

        System.out.printf("%-26s | %9s | %10s | %10s | %9s | %s%n",
                "Query / Relation", "Matches", "Unidx(ms)", "Idx(ms)", "Speedup", "Static-Set Behavior");

        benchPair("temporalBefore (0.25%)", () -> gu.E().temporalBefore(qBefore).count().next(),
                () -> gi.E().temporalBefore(qBefore).count().next(), "Skips 250K static in O(1)");
        benchPair("temporalDuring (0.14%)", () -> gu.E().temporalDuring(qDuring).count().next(),
                () -> gi.E().temporalDuring(qDuring).count().next(), "Skips 250K static in O(1)");
        benchPair("temporalIntersects (50%)", () -> gu.E().temporalIntersects(qDuring).count().next(),
                () -> gi.E().temporalIntersects(qDuring).count().next(), "Includes 250K static set");

        gu.close(); gi.close(); gUnidx.close(); gIdx.close();
    }

    private static void runMutationThroughputBenchmark() throws Exception {
        System.out.println("\n============================================================================================");
        System.out.println("  PART C: DYNAMIC MUTATION THROUGHPUT (10,000 mutations over 10K vertices / 50K edges)");
        System.out.println("============================================================================================");

        final int V_CNT = 10_000;
        final int E_CNT = 50_000; // avg degree 10 (5 out, 5 in)
        final int OPS   = 10_000;

        for (boolean indexed : new boolean[]{false, true}) {
            double[] addSamples  = new double[RUNS];
            double[] softSamples = new double[RUNS];
            double[] hardSamples = new double[RUNS];
            long softAborts = 0;

            for (int iter = 0; iter < WARMUP + RUNS; iter++) {
                TinkerGraph graph = TinkerGraph.open();
                if (indexed) {
                    graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Vertex.class);
                    graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
                }
                GraphTraversalSource g = graph.traversal();
                Vertex[] vs = new Vertex[V_CNT];
                Lifetime vBase = Lifetime.from(BASE_MS, BASE_MS + 100 * HOUR_MS);
                Lifetime eBase = Lifetime.from(BASE_MS + 10 * HOUR_MS, BASE_MS + 90 * HOUR_MS);
                for (int i = 0; i < V_CNT; i++) {
                    vs[i] = graph.addVertex(T.id, i, T.label, "v");
                    vBase.attachTo(vs[i]);
                }
                Random rnd = new Random(42L);
                for (int i = 0; i < E_CNT; i++) {
                    int u = rnd.nextInt(V_CNT);
                    int v = rnd.nextInt(V_CNT);
                    Edge e = vs[u].addEdge("e", vs[v]);
                    eBase.attachTo(e);
                }

                // 1. addInterval on 10,000 vertices
                long t0 = System.nanoTime();
                for (int i = 0; i < OPS; i++) {
                    g.V(i).addInterval(BASE_MS + 200 * HOUR_MS, BASE_MS + 250 * HOUR_MS).iterate();
                }
                double addMs = (System.nanoTime() - t0) / 1e6;

                // 2. dropInterval with DropMode.SOFT (attempts to drop [0h, 100h) which would empty all incident [10h, 90h) edges -> aborts cleanly leaving graph intact)
                long aborts = 0;
                t0 = System.nanoTime();
                for (int i = 0; i < OPS; i++) {
                    try {
                        g.V(i).dropInterval(BASE_MS, BASE_MS + 100 * HOUR_MS, Lifetime.DropMode.SOFT).iterate();
                    } catch (IllegalArgumentException | IllegalStateException ex) {
                        aborts++;
                    }
                }
                double softMs = (System.nanoTime() - t0) / 1e6;
                softAborts = aborts;
                if (aborts == 0) {
                    throw new IllegalStateException("Expected DropMode.SOFT integrity aborts!");
                }

                // 3. dropInterval with DropMode.HARD (genuinely cascades split/trim [10h,90h) -> [10h,50h) U [60h,90h) across all 50K incident edges!)
                t0 = System.nanoTime();
                for (int i = 0; i < OPS; i++) {
                    g.V(i).dropInterval(BASE_MS + 50 * HOUR_MS, BASE_MS + 60 * HOUR_MS, Lifetime.DropMode.HARD).iterate();
                }
                double hardMs = (System.nanoTime() - t0) / 1e6;
                // Verify cascading trim actually mutated incident edges
                Lifetime sampleEdgeLt = Lifetime.getLifetimeFromProperties(graph.edges().next());
                if (sampleEdgeLt.getIntervalCount() != 2) {
                    throw new IllegalStateException("Expected DropMode.HARD to split incident edges into 2 intervals, got: " + sampleEdgeLt);
                }

                if (iter >= WARMUP) {
                    int idx = iter - WARMUP;
                    addSamples[idx] = addMs;
                    softSamples[idx] = softMs;
                    hardSamples[idx] = hardMs;
                }
                g.close();
                graph.close();
            }

            double mAdd  = median(addSamples);
            double mSoft = median(softSamples);
            double mHard = median(hardSamples);
            System.out.printf("Mode=%-9s | addInterval: %6.2f ms (%,.0f ops/s) | dropSOFT: %6.2f ms (%,.0f ops/s, aborts=%d) | dropHARD: %6.2f ms (%,.0f ops/s)%n",
                    indexed ? "Indexed" : "Unindexed",
                    mAdd, OPS / (mAdd / 1000.0),
                    mSoft, OPS / (mSoft / 1000.0), softAborts,
                    mHard, OPS / (mHard / 1000.0));
        }
    }

    @FunctionalInterface
    private interface LongSupplierEx {
        long get();
    }

    private static void benchPair(String name, LongSupplierEx unidxFn, LongSupplierEx idxFn, String note) {
        long expected = -1;
        for (int w = 0; w < WARMUP; w++) {
            long cu = unidxFn.get();
            long ci = idxFn.get();
            if (cu != ci) {
                throw new IllegalStateException("PARITY MISMATCH on " + name + ": unidx=" + cu + " vs idx=" + ci);
            }
            expected = cu;
            sink = cu;
        }
        double[] uS = new double[RUNS];
        double[] iS = new double[RUNS];
        for (int i = 0; i < RUNS; i++) {
            long t0 = System.nanoTime();
            sink = unidxFn.get();
            uS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            sink = idxFn.get();
            iS[i] = (System.nanoTime() - t0) / 1e6;
        }
        double mu = median(uS);
        double mi = median(iS);
        System.out.printf("%-26s | %,9d | %10.2f | %10.2f | %8.1fx | %s%n",
                name, expected, mu, mi, mu / mi, note);
    }

    private static double median(double[] arr) {
        Arrays.sort(arr);
        int n = arr.length;
        return (n % 2 == 1) ? arr[n / 2] : 0.5 * (arr[n / 2 - 1] + arr[n / 2]);
    }
}
