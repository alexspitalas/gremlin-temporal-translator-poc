package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.TemporalAlgebraicOptimizationStrategy;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.step.sideEffect.TinkerGraphStep;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.util.Arrays;
import java.util.Date;
import java.util.Random;
import java.util.function.LongSupplier;

/**
 * Small-graph validation benchmark (default 50,000 multi-interval edges, k=3 -> 150,000 intervals)
 * verifying exact match-count parity and runtime behavior for Comment 4.1:
 *  (A) Cost-Based Index vs. Rule-Based Index vs. Unindexed Scan across 0.1%..75% selectivity;
 *  (B) Automatic Ligozat Convex .or() Fusion (unindexed & cost-based indexed) vs. Unfused .or() & Manual TemporalP.between;
 *  (C) Compile-Time Unsatisfiability Pruning (NoneStep) vs. Unoptimized Scan.
 */
public class OptimizerSmallGraphValidation {

    private static final int WARMUP = 15;
    private static final int RUNS = 15;
    private static volatile long sink;

    public static void main(String[] args) {
        int numEdges = args.length > 0 ? Integer.parseInt(args[0]) : 50_000;
        int k = 3;
        long baseMs = 1_577_836_800_000L; // 2020-01-01
        long yearMs = 365L * 24L * 3_600_000L;

        System.out.printf("=== 4.1 SMALL-GRAPH OPTIMIZER VALIDATION (%,d edges, k=%d -> %,d intervals) ===%n",
                numEdges, k, numEdges * k);

        TinkerGraph unidxGraph = TinkerGraph.open();
        TinkerGraph idxGraph = TinkerGraph.open();
        idxGraph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);

        Random rnd = new Random(42L);
        int numVerts = 500;
        Vertex[] uV = new Vertex[numVerts];
        Vertex[] iV = new Vertex[numVerts];
        for (int i = 0; i < numVerts; i++) {
            uV[i] = unidxGraph.addVertex("node");
            iV[i] = idxGraph.addVertex("node");
        }
        for (int i = 0; i < numEdges; i++) {
            int src = i % numVerts;
            int dst = (src + 1 + (i / numVerts)) % numVerts;
            long[] raw = new long[k * 2];
            long[] starts = new long[k];
            for (int j = 0; j < k; j++) {
                starts[j] = baseMs + (long) (rnd.nextDouble() * (yearMs - 60_000L));
            }
            Arrays.sort(starts);
            Lifetime lt = Lifetime.from(starts[0], starts[0] + 10_000L);
            for (int j = 1; j < k; j++) {
                if (starts[j] <= starts[j - 1] + 10_000L) {
                    starts[j] = starts[j - 1] + 20_000L;
                }
                lt = lt.addInterval(starts[j], starts[j] + 10_000L);
            }
            Edge e1 = uV[src].addEdge("event", uV[dst]);
            lt.attachTo(e1);
            Edge e2 = iV[src].addEdge("event", iV[dst]);
            lt.attachTo(e2);
        }

        GraphTraversalSource gUnidx = unidxGraph.traversal();
        GraphTraversalSource gCost = idxGraph.traversal(); // Default: Cost-Based Index + Algebraic Fusion
        GraphTraversalSource gRule = idxGraph.traversal().withStrategies(
                TemporalIndexOptimizationStrategy.build().costBased(false).create());

        // --- PART A: Selectivity Sweep (temporalDuring ANY) ---
        System.out.println("\n[Part A] Selectivity Sweep (temporalDuring, ANY): Unindexed vs. Rule-Based Index vs. Cost-Based Index");
        System.out.printf("%-8s | %8s | %10s | %10s | %10s | %-7s | %10s%n",
                "Select.", "Matches", "Unidx(ms)", "Rule(ms)", "Cost(ms)", "Plan", "Rule/Cost");
        System.out.println("-".repeat(82));
        double[] sels = {0.001, 0.01, 0.05, 0.10, 0.25, 0.50, 0.75};
        for (double sel : sels) {
            long span = (long) (yearMs * sel);
            long qS = baseMs + (yearMs - span) / 2;
            Lifetime qLt = Lifetime.from(new Date(qS), new Date(qS + span));

            long cU = gUnidx.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
            long cR = gRule.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
            GraphTraversal<Edge, Edge> probeCheck = gCost.E().temporalDuring(qLt).with(Temporal.ANY);
            long cC = probeCheck.toList().size();
            boolean usedIdx = ((TinkerGraphStep<?, ?>) probeCheck.asAdmin().getStartStep()).wasLastExecutionTemporalIndexed();
            if (cU != cR || cU != cC) {
                throw new IllegalStateException("PARITY MISMATCH at sel=" + sel + ": U=" + cU + " R=" + cR + " C=" + cC);
            }

            double msU = medianMs(() -> gUnidx.E().temporalDuring(qLt).with(Temporal.ANY).count().next());
            double msR = medianMs(() -> gRule.E().temporalDuring(qLt).with(Temporal.ANY).count().next());
            double msC = medianMs(() -> gCost.E().temporalDuring(qLt).with(Temporal.ANY).count().next());

            System.out.printf("%7.2f%% | %8d | %10.3f | %10.3f | %10.3f | %-7s | %9.2fx%n",
                    sel * 100.0, cU, msU, msR, msC, usedIdx ? "INDEX" : "SCAN", msR / Math.max(msC, 0.0001));
        }

        // --- PART B: Automatic Convex .or() Fusion ---
        System.out.println("\n[Part B] Automatic Ligozat Convex .or() Fusion (before | meets | overlaps, ANY)");
        // Test at 1% selectivity (index wins) and 50% selectivity (scan wins)
        for (double sel : new double[]{0.01, 0.50}) {
            long qS = baseMs + (long) (yearMs * sel);
            long qE = qS + 3_600_000L; // 1-hour target at sel% into the year -> before|meets|overlaps matches ~sel% of graph
            Lifetime ref = Lifetime.from(new Date(qS), new Date(qE));

            GraphTraversalSource gUnidxNoAlg = gUnidx.withoutStrategies(TemporalAlgebraicOptimizationStrategy.class);
            long cUnfused = gUnidxNoAlg.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY)).count().next();
            long cFusedUnidx = gUnidx.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY)).count().next();
            long cManual = gUnidx.E().has(Lifetime.TEMPORAL_INTERVALS,
                    TemporalP.between(Temporal.precedes, Temporal.overlaps, ref).any()).count().next();
            GraphTraversal<Edge, Edge> fusedIdxCheck = gCost.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY));
            long cFusedIdx = fusedIdxCheck.toList().size();
            boolean usedIdx = ((TinkerGraphStep<?, ?>) fusedIdxCheck.asAdmin().getStartStep()).wasLastExecutionTemporalIndexed();
            if (cUnfused != cFusedUnidx || cUnfused != cManual || cUnfused != cFusedIdx) {
                throw new IllegalStateException("FUSION PARITY MISMATCH: " + cUnfused + "/" + cFusedUnidx + "/" + cManual + "/" + cFusedIdx);
            }

            double msUnfused = medianMs(() -> gUnidxNoAlg.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY)).count().next());
            double msFusedUnidx = medianMs(() -> gUnidx.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY)).count().next());
            double msManual = medianMs(() -> gUnidx.E().has(Lifetime.TEMPORAL_INTERVALS,
                    TemporalP.between(Temporal.precedes, Temporal.overlaps, ref).any()).count().next());
            double msFusedIdx = medianMs(() -> gCost.E().or(
                    __.temporalBefore(ref).with(Temporal.ANY),
                    __.temporalMeets(ref).with(Temporal.ANY),
                    __.temporalOverlaps(ref).with(Temporal.ANY)).count().next());

            System.out.printf("  sel=%.0f%% (matches=%,d): Unfused .or()=%.3f ms | Auto-Fused(Unidx)=%.3f ms (%.2fx) | Manual between=%.3f ms | Auto-Fused(CostIdx, %s)=%.3f ms (%.2fx)%n",
                    sel * 100.0, cUnfused, msUnfused, msFusedUnidx, msUnfused / msFusedUnidx,
                    msManual, usedIdx ? "INDEX" : "SCAN", msFusedIdx, msUnfused / Math.max(msFusedIdx, 0.0001));
        }

        // --- PART C: Compile-Time Unsatisfiability Pruning ---
        System.out.println("\n[Part C] Compile-Time Unsatisfiability Pruning (ALL: after(late).before(early))");
        Lifetime early = Lifetime.from(new Date(baseMs + yearMs / 4), new Date(baseMs + yearMs / 3));
        Lifetime late = Lifetime.from(new Date(baseMs + yearMs / 2), new Date(baseMs + (2 * yearMs) / 3));
        GraphTraversalSource gUnidxNoAlg = gUnidx.withoutStrategies(TemporalAlgebraicOptimizationStrategy.class);
        long cContraUnopt = gUnidxNoAlg.E().temporalAfter(late).temporalBefore(early).count().next();
        long cContraOpt = gUnidx.E().temporalAfter(late).temporalBefore(early).count().next();
        if (cContraUnopt != 0L || cContraOpt != 0L) {
            throw new IllegalStateException("UNSAT MISMATCH: " + cContraUnopt + " vs " + cContraOpt);
        }
        double msContraUnopt = medianMs(() -> gUnidxNoAlg.E().temporalAfter(late).temporalBefore(early).count().next());
        double msContraOpt = medianMs(() -> gUnidx.E().temporalAfter(late).temporalBefore(early).count().next());
        System.out.printf("  Unoptimized Scan=%.3f ms | Pruned (NoneStep)=%.4f ms (%.1fx speedup)%n",
                msContraUnopt, msContraOpt, msContraUnopt / Math.max(msContraOpt, 0.0001));

        unidxGraph.close();
        idxGraph.close();
        System.out.println("\nALL 4.1 SMALL-GRAPH PARITY CHECKS PASSED (100% EXACT MATCH).");
    }

    private static double medianMs(LongSupplier op) {
        for (int i = 0; i < WARMUP; i++) sink = op.getAsLong();
        double[] samples = new double[RUNS];
        for (int i = 0; i < RUNS; i++) {
            long t0 = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }
        Arrays.sort(samples);
        return samples[RUNS / 2];
    }
}
