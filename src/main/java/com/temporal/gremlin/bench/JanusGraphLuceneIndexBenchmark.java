package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.ExternalTemporalRangeIndexStrategy;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.PropertyKey;
import org.janusgraph.core.schema.JanusGraphManagement;

import java.io.File;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Persistent External-Provider Indexing Benchmark:
 * Unmodified JanusGraph 1.1.1-SNAPSHOT over Apache Cassandra 4.1 (CQL) with vs. without
 * an embedded Apache Lucene mixed range index on (startTime, endTime), evaluating the exact
 * Section IV-F external-provider pattern:
 *   coarse Lucene bounding-box pre-filter (startTime < qE && endTime > qS)
 *   + exact AllenFilterStep multi-interval post-filter (temporalDuring(ref).with(ANY)).
 *
 * Follows the uniform paper protocol: isolated 16 GB JVM, fresh OLTP transaction per query,
 * 20 warmups + median of 15 timed runs, 100% exact match-count parity verification.
 */
public class JanusGraphLuceneIndexBenchmark {

    private static final int NUM_VERTICES = 10_000;
    private static final int NUM_EDGES    = 100_000;
    private static final int K            = 3;
    private static final long BASE_MS     = 1_577_836_800_000L; // 2020-01-01
    private static final long YEAR_MS     = 365L * 24L * 3_600_000L;
    private static final long BURST_SPAN  = 3_600_000L;         // 1-hour burst holding k=3 intervals

    private static final double[] SELECTIVITIES = {0.001, 0.01, 0.05, 0.10, 0.25, 0.50, 0.75};
    private static final int WARMUP_ITERS = 20;
    private static final int TIMED_ITERS  = 15;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        int numEdges = args.length > 0 ? Integer.parseInt(args[0]) : NUM_EDGES;
        run(numEdges);
    }

    private static void run(int numEdges) throws Exception {
        System.out.println("========================================================================================================");
        System.out.printf("  JANUSGRAPH + CASSANDRA 4.1 + LUCENE MIXED RANGE INDEX BENCHMARK (%,d multi-interval edges, k=%d)%n",
                numEdges, K);
        System.out.println("========================================================================================================");

        // Deterministically generate localized multi-interval edges (k=3 disjoint 10-min intervals inside a 1-hour burst)
        Random rnd = new Random(42L);
        int[] src = new int[numEdges];
        int[] dst = new int[numEdges];
        Lifetime[] lts = new Lifetime[numEdges];
        for (int i = 0; i < numEdges; i++) {
            int u = i % NUM_VERTICES;
            src[i] = u;
            dst[i] = (u + 1 + (i / NUM_VERTICES)) % NUM_VERTICES;
            long burstStart = BASE_MS + (long) (rnd.nextDouble() * (YEAR_MS - BURST_SPAN));
            List<Lifetime.Interval> ivs = new ArrayList<>(K);
            for (int j = 0; j < K; j++) {
                long s = burstStart + j * 1_200_000L; // 0, 20m, 40m
                ivs.add(new Lifetime.Interval(new Date(s), new Date(s + 600_000L))); // 10m each
            }
            lts[i] = Lifetime.from(ivs);
        }

        String ksUnidx = "tpop_jg_unidx_" + numEdges;
        String ksLucene = "tpop_jg_lucene_" + numEdges;
        File luceneDir = new File("/tmp/tpop_jg_lucene_idx_" + numEdges);
        deleteDir(luceneDir);
        dropCqlKeyspaceIfExists(ksUnidx);
        dropCqlKeyspaceIfExists(ksLucene);

        JanusGraph jgUnidx = openCqlGraph(ksUnidx, null);
        JanusGraph jgLucene = openCqlGraph(ksLucene, luceneDir);

        try {
            // 1. Define schema (Lucene mixed range index on startTime & endTime for jgLucene)
            defineSchema(jgUnidx, false);
            defineSchema(jgLucene, true);

            // 2. Measure bulk load latency (batch commits of 5,000 edges)
            double unidxLoadSec = loadGraph(jgUnidx, src, dst, lts);
            double luceneLoadSec = loadGraph(jgLucene, src, dst, lts);
            System.out.printf("LOAD|edges=%d|k=%d|unidxSec=%.2f|luceneSec=%.2f|writeOverhead=%.2fx%n",
                    numEdges, K, unidxLoadSec, luceneLoadSec, luceneLoadSec / Math.max(unidxLoadSec, 1e-6));

            // Print traversal explain() once to confirm automatic ExternalTemporalRangeIndexStrategy + Lucene mixed index usage
            Date sampleS = new Date(BASE_MS + YEAR_MS / 2);
            Date sampleE = new Date(BASE_MS + YEAR_MS / 2 + (long) (YEAR_MS * 0.01));
            Lifetime sampleLt = Lifetime.from(sampleS, sampleE);
            long maxSpanMs = (long) (YEAR_MS * 0.30);
            ExternalTemporalRangeIndexStrategy extIdxGuarded = ExternalTemporalRangeIndexStrategy.build()
                    .maxQuerySpanMillis(maxSpanMs).create();
            ExternalTemporalRangeIndexStrategy extIdxUnguarded = ExternalTemporalRangeIndexStrategy.build().create();

            GraphTraversalSource gExp = jgLucene.traversal().withStrategies(extIdxGuarded);
            String explainStr = gExp.E()
                    .temporalDuring(sampleLt).with(Temporal.ANY)
                    .count().explain().toString();
            String profileStr = gExp.E()
                    .temporalDuring(sampleLt).with(Temporal.ANY)
                    .count().profile().next().toString();
            // Confirm broad span (50%) cleanly skips Lucene pushdown under the maxQuerySpanMillis safeguard
            Lifetime broadSampleLt = Lifetime.from(BASE_MS + YEAR_MS / 4, BASE_MS + (3 * YEAR_MS) / 4);
            String explainBroadStr = gExp.E()
                    .temporalDuring(broadSampleLt).with(Temporal.ANY)
                    .count().explain().toString();
            jgLucene.tx().rollback();
            System.out.println("EXPLAIN 1% (ExternalTemporalRangeIndexStrategy -> Lucene + AllenFilterStep):\n" + explainStr);
            System.out.println("PROFILE 1% (confirming Lucene temporalBoundsIdx):\n" + profileStr);
            System.out.println("EXPLAIN 50% (maxQuerySpanMillis safeguard -> CQL scan fallback):\n" + explainBroadStr);
            if (!explainStr.contains("JanusGraphStep") || !explainStr.contains(Lifetime.START_TIME)
                    || !profileStr.contains("temporalBoundsIdx")) {
                throw new IllegalStateException("Expected JanusGraph to fold ExternalTemporalRangeIndexStrategy into temporalBoundsIdx");
            }
            if (explainBroadStr.contains(Lifetime.START_TIME)) {
                throw new IllegalStateException("Expected maxQuerySpanMillis safeguard to skip Lucene pushdown at 50% span");
            }

            // Release generator arrays
            src = null; dst = null; lts = null;
            System.gc();
            Thread.sleep(100L);

            System.out.printf("%-10s | %9s | %12s | %8s | %12s | %8s | %10s | %8s%n",
                    "Select.", "Matches", "CQL Scan(ms)", "RelIQR", "Guarded(ms)", "RelIQR", "Speedup", "Path");
            System.out.println("-".repeat(96));

            for (double sel : SELECTIVITIES) {
                long span = (long) (YEAR_MS * sel);
                long qS = BASE_MS + (YEAR_MS - span) / 2;
                long qE = qS + span;
                Lifetime qLt = Lifetime.from(qS, qE);
                String path = span <= maxSpanMs ? "LUCENE" : "SCAN";

                LongSupplier unidxOp = () -> {
                    GraphTraversalSource g = jgUnidx.traversal();
                    try {
                        return g.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
                    } finally {
                        jgUnidx.tx().rollback();
                    }
                };
                LongSupplier luceneGuardedOp = () -> {
                    GraphTraversalSource g = jgLucene.traversal().withStrategies(extIdxGuarded);
                    try {
                        // Automated Section IV-F pushdown with maxQuerySpanMillis safeguard:
                        // narrow spans fold (startTime < qE && endTime > qS) into Lucene;
                        // broad spans (>30% timeline) bypass Lucene to avoid deep-pagination cliffs.
                        return g.E()
                                .temporalDuring(qLt).with(Temporal.ANY)
                                .count().next();
                    } finally {
                        jgLucene.tx().rollback();
                    }
                };

                // Strict 100% match-count parity assertion before timing
                long cUnidx = unidxOp.getAsLong();
                long cLucene = luceneGuardedOp.getAsLong();
                if (cUnidx != cLucene) {
                    throw new IllegalStateException(String.format(
                            "LUCENE PARITY MISMATCH at sel=%.2f%%: unidx=%d vs lucene=%d",
                            sel * 100.0, cUnidx, cLucene));
                }

                double[] sUnidx = measureMedianAndRelIqr(unidxOp, WARMUP_ITERS, TIMED_ITERS);
                double[] sLucene = measureMedianAndRelIqr(luceneGuardedOp, WARMUP_ITERS, TIMED_ITERS);
                System.out.printf("JG_LUCENE|sel=%.2f%%|matches=%d|unidxMs=%.2f|unidxIQR=%.1f%%|guardedMs=%.2f|guardedIQR=%.1f%%|speedup=%.2fx|path=%s%n",
                        sel * 100.0, cUnidx, sUnidx[0], sUnidx[1], sLucene[0], sLucene[1],
                        sUnidx[0] / Math.max(sLucene[0], 0.001), path);

                // Also measure unguarded Lucene on broad spans (>=50%) to quantify the deep-pagination cliff avoided
                if (span > maxSpanMs) {
                    LongSupplier unguardedOp = () -> {
                        GraphTraversalSource g = jgLucene.traversal().withStrategies(extIdxUnguarded);
                        try {
                            return g.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
                        } finally {
                            jgLucene.tx().rollback();
                        }
                    };
                    long cUng = unguardedOp.getAsLong();
                    if (cUng != cUnidx) {
                        throw new IllegalStateException("Unguarded Lucene parity mismatch at sel=" + sel);
                    }
                    double[] sUng = measureMedianAndRelIqr(unguardedOp, 2, 5);
                    System.out.printf("JG_LUCENE_UNGUARDED|sel=%.2f%%|matches=%d|unguardedMs=%.2f|unguardedIQR=%.1f%%|vsScan=%.2fx%n",
                            sel * 100.0, cUng, sUng[0], sUng[1], sUnidx[0] / Math.max(sUng[0], 0.001));
                }
                System.out.flush();
            }
        } finally {
            try { JanusGraphFactory.drop(jgUnidx); } catch (Exception ignored) { jgUnidx.close(); }
            try { JanusGraphFactory.drop(jgLucene); } catch (Exception ignored) { jgLucene.close(); }
            deleteDir(luceneDir);
        }
    }

    private static void defineSchema(JanusGraph jg, boolean withLuceneIndex) {
        JanusGraphManagement mgmt = jg.openManagement();
        mgmt.makeVertexLabel("node").make();
        mgmt.makeEdgeLabel("event").make();
        PropertyKey startKey = mgmt.makePropertyKey(Lifetime.START_TIME).dataType(Date.class).make();
        PropertyKey endKey   = mgmt.makePropertyKey(Lifetime.END_TIME).dataType(Date.class).make();
        mgmt.makePropertyKey(Lifetime.TEMPORAL_INTERVALS).dataType(String.class).make();
        if (withLuceneIndex) {
            mgmt.buildIndex("temporalBoundsIdx", Edge.class)
                    .addKey(startKey)
                    .addKey(endKey)
                    .buildMixedIndex("search");
        }
        mgmt.commit();
    }

    private static double loadGraph(JanusGraph jg, int[] src, int[] dst, Lifetime[] lts) {
        long t0 = System.nanoTime();
        Object[] vids = new Object[NUM_VERTICES];
        for (int i = 0; i < NUM_VERTICES; i++) {
            vids[i] = jg.addVertex("node").id();
            if ((i + 1) % 2_000 == 0) jg.tx().commit();
        }
        jg.tx().commit();

        int batch = 0;
        for (int i = 0; i < src.length; i++) {
            Vertex u = jg.vertices(vids[src[i]]).next();
            Vertex v = jg.vertices(vids[dst[i]]).next();
            Edge e = u.addEdge("event", v);
            lts[i].attachTo(e);
            if (++batch % 5_000 == 0) {
                jg.tx().commit();
            }
        }
        jg.tx().commit();
        return (System.nanoTime() - t0) / 1e9;
    }

    private static JanusGraph openCqlGraph(String keyspace, File luceneDir) {
        JanusGraphFactory.Builder b = JanusGraphFactory.build()
                .set("storage.backend", "cql")
                .set("storage.hostname", "127.0.0.1")
                .set("storage.port", 9042)
                .set("storage.cql.keyspace", keyspace)
                .set("storage.cql.read-consistency-level", "ONE")
                .set("storage.cql.write-consistency-level", "ONE")
                .set("cache.db-cache", true)
                .set("cache.db-cache-size", 0.25);
        if (luceneDir != null) {
            luceneDir.mkdirs();
            b.set("index.search.backend", "lucene")
             .set("index.search.directory", luceneDir.getAbsolutePath());
        }
        return b.open();
    }

    private static void dropCqlKeyspaceIfExists(String keyspace) {
        try {
            JanusGraph tmp = openCqlGraph(keyspace, null);
            JanusGraphFactory.drop(tmp);
        } catch (Exception ignored) {
        }
    }

    private static double[] measureMedianAndRelIqr(LongSupplier op, int warmupIters, int timedIters) {
        for (int w = 0; w < warmupIters; w++) {
            sink = op.getAsLong();
        }
        double[] samples = new double[timedIters];
        for (int i = 0; i < timedIters; i++) {
            long s = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - s) / 1_000_000.0;
        }
        Arrays.sort(samples);
        double median = samples[timedIters / 2];
        double q1 = samples[timedIters / 4];
        double q3 = samples[(3 * timedIters) / 4];
        double relIqr = median > 0 ? ((q3 - q1) / median) * 100.0 : 0.0;
        return new double[]{median, relIqr};
    }

    private static void deleteDir(File f) {
        if (!f.exists()) return;
        File[] children = f.listFiles();
        if (children != null) {
            for (File c : children) deleteDir(c);
        }
        f.delete();
    }
}
