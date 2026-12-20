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

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.*;

/**
 * Addresses Concern 6c (Memory Footprint & GC Pause Overhead):
 * Runs in an isolated JVM fork per representation mode (<lifetime|indexed|string|chronograph>)
 * over 500,000 multi-interval edges (k=3, 1.5M intervals, seed=42) to report:
 *   - Exact post-GC retained heap MB and bytes/edge (subtracting empty-JVM baseline)
 *   - Cumulative GC pause time (ms) and GC overhead % across 15 timed query iterations
 *
 * Usage:
 *   java -Xms16g -Xmx16g -XX:+AlwaysPreTouch ... MemoryAndGcFootprintBenchmark <lifetime|indexed|string|chronograph>
 */
public class MemoryAndGcFootprintBenchmark {

    private static final int NUM_VERTICES = 20_000;
    private static final int NUM_EDGES    = 500_000;
    private static final int K            = 3;
    private static final long BASE_MS     = 1_577_836_800_000L; // 2020-01-01
    private static final long YEAR_MS     = 365L * 24L * 3_600_000L;
    private static final long WIDTH_MS    = 3_600_000L;

    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String mode = args.length > 0 ? args[0].toLowerCase() : "lifetime";
        runMode(mode);
    }

    private static void runMode(String mode) throws Exception {
        long baseBytes = stableUsedBytes();

        // Pre-generate deterministic edge tuples in primitive arrays (freed before final measurement!)
        Random rnd = new Random(42L);
        int[] src = new int[NUM_EDGES];
        int[] dst = new int[NUM_EDGES];
        long[][] starts = new long[NUM_EDGES][K];
        long[][] ends   = new long[NUM_EDGES][K];
        long bucket = YEAR_MS / K;
        for (int i = 0; i < NUM_EDGES; i++) {
            int u = i % NUM_VERTICES;
            src[i] = u;
            dst[i] = (u + 1 + (i / NUM_VERTICES)) % NUM_VERTICES;
            for (int j = 0; j < K; j++) {
                long s = BASE_MS + j * bucket + (long) (rnd.nextDouble() * (bucket - WIDTH_MS - 10_000L));
                starts[i][j] = s;
                ends[i][j]   = s + WIDTH_MS;
            }
        }

        // 1.0% edge selectivity query window (scaled by 1/K so ~5,000 of 500,000 k=3 edges match, matching Fig. 4)
        long qS = BASE_MS + YEAR_MS / 2;
        long qE = qS + (long) ((YEAR_MS * 0.01) / K);
        Lifetime qLt = Lifetime.from(qS, qE);
        TimePeriod qTp = new TimePeriod(qS, qE);

        Object liveGraphRef;
        TinkerGraph tg = null;
        GraphTraversalSource g = null;
        ChronoGraph cg = null;

        if ("chronograph".equals(mode)) {
            cg = new ChronoGraph();
            ChronoVertex[] vs = new ChronoVertex[NUM_VERTICES];
            for (int i = 0; i < NUM_VERTICES; i++) vs[i] = (ChronoVertex) cg.addVertex("v" + i);
            for (int i = 0; i < NUM_EDGES; i++) {
                ChronoEdge ce = (ChronoEdge) cg.addEdge(vs[src[i]], vs[dst[i]], "event");
                for (int j = 0; j < K; j++) {
                    ce.addEvent(new TimePeriod(starts[i][j], ends[i][j]));
                }
            }
            liveGraphRef = cg;
        } else {
            tg = TinkerGraph.open();
            if ("indexed".equals(mode)) {
                tg.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
            }
            Vertex[] vs = new Vertex[NUM_VERTICES];
            for (int i = 0; i < NUM_VERTICES; i++) vs[i] = tg.addVertex(T.id, i, T.label, "node");

            if ("string".equals(mode)) {
                for (int i = 0; i < NUM_EDGES; i++) {
                    StringBuilder sb = new StringBuilder();
                    for (int j = 0; j < K; j++) {
                        if (j > 0) sb.append(';');
                        sb.append('[').append(Instant.ofEpochMilli(starts[i][j]))
                          .append(',').append(Instant.ofEpochMilli(ends[i][j])).append(')');
                    }
                    vs[src[i]].addEdge("event", vs[dst[i]], "isoIntervals", sb.toString());
                }
            } else {
                for (int i = 0; i < NUM_EDGES; i++) {
                    List<Lifetime.Interval> ivs = new ArrayList<>(K);
                    for (int j = 0; j < K; j++) {
                        ivs.add(new Lifetime.Interval(new Date(starts[i][j]), new Date(ends[i][j])));
                    }
                    Edge e = vs[src[i]].addEdge("event", vs[dst[i]]);
                    Lifetime.from(ivs).attachTo(e);
                }
            }
            g = tg.traversal();
            liveGraphRef = tg;
        }

        // Release generator arrays before measuring retained graph footprint
        src = null; dst = null; starts = null; ends = null;
        long retainedBytes = stableUsedBytes() - baseBytes;
        double retainedMb = retainedBytes / (1024.0 * 1024.0);
        double bytesPerEdge = (double) retainedBytes / NUM_EDGES;

        // Warmup 20 runs
        for (int w = 0; w < 20; w++) {
            sink = runQuery(mode, tg, g, cg, qLt, qTp, qS, qE);
        }

        // Measure 15 timed runs + GC pause time during query execution
        long gcBeforeMs = totalGcTimeMs();
        long gcCountBefore = totalGcCount();
        long wallStartNs = System.nanoTime();
        double[] samples = new double[15];
        long matches = 0;
        for (int i = 0; i < 15; i++) {
            long t0 = System.nanoTime();
            matches = runQuery(mode, tg, g, cg, qLt, qTp, qS, qE);
            samples[i] = (System.nanoTime() - t0) / 1e6;
            sink = matches;
        }
        double totalWallMs = (System.nanoTime() - wallStartNs) / 1e6;
        long gcPauseMs = totalGcTimeMs() - gcBeforeMs;
        long gcCount   = totalGcCount() - gcCountBefore;
        double gcPct   = totalWallMs > 0 ? (gcPauseMs * 100.0) / totalWallMs : 0.0;

        Arrays.sort(samples);
        double medMs = samples[samples.length / 2];

        System.out.printf("MEM_GC|mode=%-11s|retainedMB=%.1f|bytesPerEdge=%.1f|queryMedMs=%.2f|matches=%d|gcCount=%d|gcPauseMs=%d|gcPct=%.2f%%|live=%s%n",
                mode, retainedMb, bytesPerEdge, medMs, matches, gcCount, gcPauseMs, gcPct, liveGraphRef.getClass().getSimpleName());

        if (g != null) g.close();
        if (tg != null) tg.close();
    }

    private static long runQuery(String mode, TinkerGraph tg, GraphTraversalSource g, ChronoGraph cg,
                                 Lifetime qLt, TimePeriod qTp, long qS, long qE) {
        if ("chronograph".equals(mode)) {
            long cnt = 0;
            for (com.tinkerpop.blueprints.Edge e : cg.getEdges()) {
                if (!((ChronoEdge) e).getEvents(qTp, TemporalRelation.during).isEmpty()) cnt++;
            }
            return cnt;
        } else if ("string".equals(mode)) {
            long cnt = 0;
            Iterator<Edge> it = tg.edges();
            while (it.hasNext()) {
                String raw = (String) it.next().property("isoIntervals").value();
                String[] parts = raw.split(";");
                for (String p : parts) {
                    int comma = p.indexOf(',');
                    long s = Instant.parse(p.substring(1, comma)).toEpochMilli();
                    long e = Instant.parse(p.substring(comma + 1, p.length() - 1)).toEpochMilli();
                    if (s > qS && e < qE) { cnt++; break; }
                }
            }
            return cnt;
        } else {
            return g.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
        }
    }

    private static long stableUsedBytes() throws Exception {
        for (int i = 0; i < 4; i++) {
            System.gc();
            Thread.sleep(80L);
        }
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    private static long totalGcTimeMs() {
        long sum = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            long t = bean.getCollectionTime();
            if (t > 0) sum += t;
        }
        return sum;
    }

    private static long totalGcCount() {
        long sum = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            long c = bean.getCollectionCount();
            if (c > 0) sum += c;
        }
        return sum;
    }
}
