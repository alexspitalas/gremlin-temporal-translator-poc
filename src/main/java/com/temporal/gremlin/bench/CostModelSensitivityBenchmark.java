package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.step.sideEffect.TinkerGraphStep;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.LongSupplier;

/**
 * Multi-k and Parameter Sensitivity Benchmark for the TinkerGraph cost model:
 *   R_cand * (c_iv + c_step * log2(max(M, 2)) / k) < N_elem
 *
 * Evaluates N = 200,000 edges across interval multiplicities k in {1, 3, 10, 25}
 * (M in {200K, 600K, 2M, 5M} indexed intervals), selectivities 0.1%..75%, and a joint
 * scale factor s in {0.75, 1.00, 1.25} applied to both default constants, comparing Cost-Idx against
 * Unindexed SCAN, Rule-Based Idx, and the per-query oracle min(SCAN, INDEX).
 */
public class CostModelSensitivityBenchmark {

    private static final int NUM_EDGES = 200_000;
    private static final int[] K_VALUES = {1, 3, 10, 25};
    private static final double[] SCALES = {0.75, 1.00, 1.25};
    private static final double[] SELECTIVITIES = {0.001, 0.01, 0.05, 0.10, 0.25, 0.50, 0.75};
    private static final long BASE_MS = 1_546_300_800_000L;
    private static final long SPAN_MS = 365L * 24L * 3_600_000L;
    private static final long IV_DUR  = 10_000L;
    private static final int WARMUP_ITERS = 15;
    private static final int TIMED_ITERS  = 11;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        System.out.println("==============================================================================================================");
        System.out.printf("  COST MODEL MULTI-k & SENSITIVITY BENCHMARK (N=%,d edges, k in {1,3,10,25}, scale in {0.75,1.00,1.25})%n",
                NUM_EDGES);
        System.out.println("==============================================================================================================");

        for (int k : K_VALUES) {
            runForK(k);
        }
    }

    private static void runForK(int k) throws Exception {
        long m = (long) NUM_EDGES * k;
        System.out.printf("%n--- k=%d (N=%,d edges, M=%,d intervals, log2(M)=%.2f, default ratio=%.2f) ---%n",
                k, NUM_EDGES, m, Math.log(m) / Math.log(2.0),
                TinkerGraphStep.computeEffectiveCostRatio(TemporalIndexOptimizationStrategy.DEFAULT_COST_RATIO,
                        TemporalIndexOptimizationStrategy.DEFAULT_INTERVAL_COST, (int) m, k));

        TinkerGraph unidx = TinkerGraph.open();
        TinkerGraph idx = TinkerGraph.open();
        idx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);

        Vertex u1 = unidx.addVertex("n");
        Vertex v1 = unidx.addVertex("n");
        Vertex u2 = idx.addVertex("n");
        Vertex v2 = idx.addVertex("n");

        Random rng = new Random(42L + k);
        for (int i = 0; i < NUM_EDGES; i++) {
            double frac = (i + 0.5) / NUM_EDGES;
            long jitter = (rng.nextInt(1000) - 500) * 100L;
            long baseStart = BASE_MS + (long) (frac * SPAN_MS) + jitter;
            List<Lifetime.Interval> ivs = new ArrayList<>(k);
            for (int j = 0; j < k; j++) {
                long s = baseStart + j * (IV_DUR * 2);
                ivs.add(new Lifetime.Interval(s, s + IV_DUR));
            }
            Lifetime lt = Lifetime.from(ivs);
            lt.attachTo(u1.addEdge("event", v1));
            lt.attachTo(u2.addEdge("event", v2));
        }

        System.gc();
        Thread.sleep(100L);

        GraphTraversalSource gScan = unidx.traversal();
        GraphTraversalSource gRule = idx.traversal().withStrategies(
                TemporalIndexOptimizationStrategy.build().costBased(false).create());
        GraphTraversalSource[] gCosts = new GraphTraversalSource[SCALES.length];
        for (int c = 0; c < SCALES.length; c++) {
            gCosts[c] = idx.traversal().withStrategies(
                    TemporalIndexOptimizationStrategy.build().costBased(true)
                            .costRatio(SCALES[c] * TemporalIndexOptimizationStrategy.DEFAULT_COST_RATIO)
                            .intervalCost(SCALES[c] * TemporalIndexOptimizationStrategy.DEFAULT_INTERVAL_COST)
                            .create());
        }

        System.out.printf("%-7s %9s %9s %9s | %15s | %15s | %15s | %8s%n",
                "Sel.", "Matches", "SCAN(ms)", "RULE(ms)", "s=0.75(ms/plan)", "s=1.00(ms/plan)", "s=1.25(ms/plan)", "vsOrcl");
        System.out.println("-".repeat(108));

        double[] worstVsOracle = new double[SCALES.length];
        Arrays.fill(worstVsOracle, 1.0);

        for (double sel : SELECTIVITIES) {
            long qSpan = Math.max(IV_DUR * 4, (long) (sel * SPAN_MS));
            long qS = BASE_MS + (SPAN_MS - qSpan) / 2;
            long qE = qS + qSpan;
            Lifetime ref = Lifetime.from(qS, qE);

            long cScan = gScan.E().temporalDuring(ref).with(Temporal.ANY).count().next();
            long cRule = gRule.E().temporalDuring(ref).with(Temporal.ANY).count().next();
            if (cScan != cRule) {
                throw new IllegalStateException("Parity mismatch at k=" + k + " sel=" + sel);
            }

            double scanMs = medianMs(() -> gScan.E().temporalDuring(ref).with(Temporal.ANY).count().next());
            double ruleMs = medianMs(() -> gRule.E().temporalDuring(ref).with(Temporal.ANY).count().next());
            double oracleMs = Math.min(scanMs, ruleMs);

            double[] costMs = new double[SCALES.length];
            String[] plans = new String[SCALES.length];
            for (int c = 0; c < SCALES.length; c++) {
                final GraphTraversalSource gc = gCosts[c];
                var probe = gc.E().temporalDuring(ref).with(Temporal.ANY);
                long cnt = probe.count().next();
                if (cnt != cScan) {
                    throw new IllegalStateException("Cost parity mismatch at s=" + SCALES[c]);
                }
                TinkerGraphStep<?, ?> startStep = (TinkerGraphStep<?, ?>) probe.asAdmin().getStartStep();
                plans[c] = startStep.wasLastExecutionTemporalIndexed() ? "IDX" : "SCN";
                costMs[c] = medianMs(() -> gc.E().temporalDuring(ref).with(Temporal.ANY).count().next());
                worstVsOracle[c] = Math.max(worstVsOracle[c], costMs[c] / Math.max(oracleMs, 0.01));
            }

            System.out.printf("SENS|k=%d|M=%d|sel=%.2f%%|matches=%d|scanMs=%.2f|ruleMs=%.2f|s075=%.2f(%s)|s100=%.2f(%s)|s125=%.2f(%s)|defVsOracle=%.2fx%n",
                    k, m, sel * 100.0, cScan, scanMs, ruleMs,
                    costMs[0], plans[0], costMs[1], plans[1], costMs[2], plans[2],
                    costMs[1] / Math.max(oracleMs, 0.01));
            System.out.flush();
        }
        System.out.printf("SUMMARY|k=%d|M=%d|worstVsOracle_s075=%.2fx|worstVsOracle_s100=%.2fx|worstVsOracle_s125=%.2fx%n",
                k, m, worstVsOracle[0], worstVsOracle[1], worstVsOracle[2]);

        unidx.close();
        idx.close();
    }

    private static double medianMs(LongSupplier op) {
        for (int w = 0; w < WARMUP_ITERS; w++) {
            sink = op.getAsLong();
        }
        double[] samples = new double[TIMED_ITERS];
        for (int i = 0; i < TIMED_ITERS; i++) {
            long t0 = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }
        Arrays.sort(samples);
        return samples[TIMED_ITERS / 2];
    }
}
