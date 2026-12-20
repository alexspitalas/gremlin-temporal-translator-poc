package com.temporal.gremlin.bench;

import com.tinkerpop.blueprints.TimePeriod;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.dfpl.chronograph.common.TemporalRelation;
import org.dfpl.chronograph.crud.memory.ChronoEdge;
import org.dfpl.chronograph.crud.memory.ChronoGraph;
import org.dfpl.chronograph.crud.memory.ChronoVertex;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.TimeZone;

/**
 * Addresses Concern 6d (High-Overlap Dense Multi-Interval Regime for Fig. 6):
 * Evaluates temporalOverlaps across k in {1, 2, 5, 10} when EVERY edge's k disjoint intervals
 * span across the same 10-day timeline, so >75% (in fact ~90% for k>=2) of edges PASS the O(1)
 * outer bounding-box check and genuinely exercise the O(k log k) binary plane sweep vs.
 * Naive O(k^2) Cartesian loops and ChronoGraph's TreeSet scans.
 *
 * Usage:
 *   java -Xms16g -Xmx16g -XX:+AlwaysPreTouch ... DenseMultiIntervalBenchmark <edgeCount> <k>
 */
public class DenseMultiIntervalBenchmark {

    private static final int WARMUP = 20;
    private static final int RUNS   = 15;
    private static final long TIMELINE_MS = 10L * 86_400_000L; // 10 days
    private static final long INTERVAL_WIDTH = 2_000_000L;     // ~33 min each (short, interleaved)

    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        int edgeCount = args.length > 0 ? Integer.parseInt(args[0]) : 500_000;
        int k         = args.length > 1 ? Integer.parseInt(args[1]) : 10;
        boolean skipCg = args.length > 2 && "--no-cg".equalsIgnoreCase(args[2]);
        runConfig(edgeCount, k, skipCg);
    }

    private static void runConfig(int edgeCount, int k, boolean skipCg) throws Exception {
        Random rnd = new Random(42L + k * 31L);
        // Reference edge spans the full timeline with k evenly spaced intervals
        Lifetime refLt = generateInterleavedLifetime(k, rnd, true);

        Lifetime[] edgeLifetimes = new Lifetime[edgeCount];
        long bbPass = 0;
        long refMinS = refLt.getStartMillis();
        long refMaxE = refLt.getEndMillis();
        for (int i = 0; i < edgeCount; i++) {
            Lifetime lt = generateInterleavedLifetime(k, rnd, false);
            edgeLifetimes[i] = lt;
            if (!(lt.getEndMillis() < refMinS || lt.getStartMillis() > refMaxE)) {
                bbPass++;
            }
        }
        double bbPassPct = (bbPass * 100.0) / edgeCount;

        // Build TinkerGraph contiguously (strictly distinct (u, v) pairs so ChronoGraph stores all edgeCount edges)
        TinkerGraph graph = TinkerGraph.open();
        GraphTraversalSource g = graph.traversal();
        int numV = 20_000;
        Vertex[] verts = new Vertex[numV];
        for (int i = 0; i < numV; i++) verts[i] = graph.addVertex(T.id, i, T.label, "entity");
        Edge refEdge = verts[0].addEdge("refEvent", verts[1]);
        refLt.attachTo(refEdge);
        for (int i = 0; i < edgeCount; i++) {
            int u = i % numV;
            int v = (u + 1 + (i / numV)) % numV;
            Edge e = verts[u].addEdge("event", verts[v]);
            edgeLifetimes[i].attachTo(e);
        }

        // Build ChronoGraph contiguously with the exact same distinct (u, v) pairs (optional for very large k)
        ChronoGraph cg = null;
        List<TimePeriod> refPeriods = null;
        if (!skipCg) {
            cg = new ChronoGraph();
            ChronoVertex[] cVerts = new ChronoVertex[numV];
            for (int i = 0; i < numV; i++) cVerts[i] = (ChronoVertex) cg.addVertex("v" + i);
            refPeriods = new ArrayList<>(k);
            for (int idx = 0; idx < refLt.getIntervalCount(); idx++) {
                refPeriods.add(new TimePeriod(refLt.getStartMillis(idx), refLt.getEndMillis(idx)));
            }
            for (int i = 0; i < edgeCount; i++) {
                int u = i % numV;
                int v = (u + 1 + (i / numV)) % numV;
                ChronoEdge ce = (ChronoEdge) cg.addEdge(cVerts[u], cVerts[v], "event");
                Lifetime lt = edgeLifetimes[i];
                for (int idx = 0; idx < lt.getIntervalCount(); idx++) {
                    ce.addEvent(new TimePeriod(lt.getStartMillis(idx), lt.getEndMillis(idx)));
                }
            }
        }

        // Verify 100% parity across all enabled ANY modes
        long cAny = g.E().hasLabel("event").temporalOverlaps(refEdge).with(Temporal.ANY).count().next();
        long cSweep = runDirectSweep(graph, refLt);
        long cNaive = runNaiveCartesian(graph, refLt);
        long cCgNat = skipCg ? cAny : runCgNatRel(cg, refPeriods);
        long cCgLoop = skipCg ? cAny : runCgLoop(cg, refPeriods);
        if (cAny != cSweep || cSweep != cCgNat || cCgNat != cCgLoop || cCgLoop != cNaive) {
            throw new IllegalStateException(String.format(
                    "DENSE PARITY MISMATCH k=%d: any=%d sweep=%d cgNat=%d cgLoop=%d naive=%d",
                    k, cAny, cSweep, cCgNat, cCgLoop, cNaive));
        }

        System.gc();
        Thread.sleep(100L);

        // Warmup
        for (int w = 0; w < WARMUP; w++) {
            sink = g.E().hasLabel("event").temporalOverlaps(refEdge).with(Temporal.ANY).count().next();
            sink = g.E().hasLabel("event").temporalOverlaps(refEdge).with(Temporal.ALL).count().next();
            sink = runDirectSweep(graph, refLt);
            if (!skipCg) {
                sink = runCgNatRel(cg, refPeriods);
                sink = runCgLoop(cg, refPeriods);
            }
            sink = runNaiveCartesian(graph, refLt);
        }

        double[] anyS = new double[RUNS];
        double[] allS = new double[RUNS];
        double[] swpS = new double[RUNS];
        double[] cgnS = new double[RUNS];
        double[] cglS = new double[RUNS];
        double[] navS = new double[RUNS];

        for (int i = 0; i < RUNS; i++) {
            long t0 = System.nanoTime();
            sink = g.E().hasLabel("event").temporalOverlaps(refEdge).with(Temporal.ANY).count().next();
            anyS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            sink = g.E().hasLabel("event").temporalOverlaps(refEdge).with(Temporal.ALL).count().next();
            allS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            sink = runDirectSweep(graph, refLt);
            swpS[i] = (System.nanoTime() - t0) / 1e6;

            if (!skipCg) {
                t0 = System.nanoTime();
                sink = runCgNatRel(cg, refPeriods);
                cgnS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = runCgLoop(cg, refPeriods);
                cglS[i] = (System.nanoTime() - t0) / 1e6;
            }

            t0 = System.nanoTime();
            sink = runNaiveCartesian(graph, refLt);
            navS[i] = (System.nanoTime() - t0) / 1e6;
        }

        System.out.printf("DENSE|E=%d|k=%d|bbPass=%.1f%%|matches=%d|TPopANY=%.2f|TPopALL=%.2f|TPopSweep=%.2f|CGNatRel=%.2f|CGLoop=%.2f|NaiveK2=%.2f%n",
                edgeCount, k, bbPassPct, cAny,
                median(anyS), median(allS), median(swpS),
                skipCg ? -1.0 : median(cgnS), skipCg ? -1.0 : median(cglS), median(navS));

        g.close();
        graph.close();
    }

    /**
     * Generates k strictly disjoint intervals distributed across [0, TIMELINE_MS) by partitioning
     * the timeline into k equal buckets and placing 1 interval inside each bucket with random offset.
     * Consequently, for k>=2, nearly 100% of edges share overlapping outer bounding boxes [minStart, maxEnd)
     * with the reference edge, forcing the O(k log k) binary plane sweep (vs. Naive O(k^2)) to run on every edge!
     */
    private static Lifetime generateInterleavedLifetime(int k, Random rnd, boolean isRef) {
        long bucketSize = TIMELINE_MS / Math.max(k, 1);
        long width = (k <= 10) ? INTERVAL_WIDTH : Math.max(10_000L, bucketSize / 40);
        long maxOffset = Math.max(1L, bucketSize - width - 10_000L);
        List<Lifetime.Interval> list = new ArrayList<>(k);
        for (int j = 0; j < k; j++) {
            long base = j * bucketSize;
            long off = isRef ? (maxOffset / 2) : (long) (rnd.nextDouble() * maxOffset);
            long s = base + off;
            long e = s + width;
            list.add(new Lifetime.Interval(new Date(s), new Date(e)));
        }
        return Lifetime.from(list);
    }

    private static long runDirectSweep(TinkerGraph graph, Lifetime refLt) {
        long matches = 0;
        Iterator<Edge> it = graph.edges();
        while (it.hasNext()) {
            Edge e = it.next();
            if (!"event".equals(e.label())) continue;
            Lifetime lt = Lifetime.getLifetimeFromProperties(e);
            if (Temporal.overlaps.testAny(lt, refLt)) matches++;
        }
        return matches;
    }

    private static long runNaiveCartesian(TinkerGraph graph, Lifetime refLt) {
        long matches = 0;
        long[] rRef = refLt.getRawIntervals();
        int nRef = rRef.length >>> 1;
        Iterator<Edge> it = graph.edges();
        while (it.hasNext()) {
            Edge e = it.next();
            if (!"event".equals(e.label())) continue;
            Lifetime lt = Lifetime.getLifetimeFromProperties(e);
            long[] r = lt.getRawIntervals();
            int n = r.length >>> 1;
            boolean matched = false;
            outer:
            for (int i = 0; i < n; i++) {
                long xs = r[i << 1], xe = r[(i << 1) + 1];
                for (int j = 0; j < nRef; j++) {
                    long ys = rRef[j << 1], ye = rRef[(j << 1) + 1];
                    if (xs < ys && xe > ys && xe < ye) {
                        matched = true;
                        break outer;
                    }
                }
            }
            if (matched) matches++;
        }
        return matches;
    }

    private static long runCgNatRel(ChronoGraph cg, List<TimePeriod> refPeriods) {
        long matches = 0;
        for (com.tinkerpop.blueprints.Edge e : cg.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            for (TimePeriod rp : refPeriods) {
                if (!ce.getEvents(rp, TemporalRelation.overlapsWith).isEmpty()) {
                    matches++;
                    break;
                }
            }
        }
        return matches;
    }

    private static long runCgLoop(ChronoGraph cg, List<TimePeriod> refPeriods) {
        long matches = 0;
        TimePeriod all = new TimePeriod(Long.MIN_VALUE, Long.MAX_VALUE);
        for (com.tinkerpop.blueprints.Edge e : cg.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            boolean matched = false;
            outer:
            for (com.tinkerpop.blueprints.Event ev : ce.getEvents(all, TemporalRelation.during)) {
                TimePeriod tp = (TimePeriod) ev.getTime();
                long xs = tp.getS(), xe = tp.getF();
                for (TimePeriod rp : refPeriods) {
                    if (xs < rp.getS() && xe > rp.getS() && xe < rp.getF()) {
                        matched = true;
                        break outer;
                    }
                }
            }
            if (matched) matches++;
        }
        return matches;
    }

    private static double median(double[] arr) {
        Arrays.sort(arr);
        int n = arr.length;
        return (n % 2 == 1) ? arr[n / 2] : 0.5 * (arr[n / 2 - 1] + arr[n / 2]);
    }
}
