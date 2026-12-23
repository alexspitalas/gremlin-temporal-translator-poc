package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.ExternalTemporalRangeIndexStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.SampledTemporalCardinalityEstimator;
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
    private static int WARMUP_ITERS = 20;
    private static int TIMED_ITERS  = 15;
    private static String[] CQL_HOSTS = new String[]{"127.0.0.1"};
    private static int CQL_PORT = 9042;
    private static int CQL_RF = 1;
    private static String CQL_DC = "datacenter1";
    private static String CQL_READ_CL = null;
    private static String CQL_WRITE_CL = null;
    private static long MAX_EST_HITS = 30_000L;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        int numEdges = NUM_EDGES;
        for (int i = 0; i < args.length; i++) {
            if ("--hosts".equals(args[i]) && i + 1 < args.length) {
                CQL_HOSTS = Arrays.stream(args[++i].split(",")).map(String::trim).filter(s -> !s.isEmpty()).toArray(String[]::new);
            } else if ("--port".equals(args[i]) && i + 1 < args.length) {
                CQL_PORT = Integer.parseInt(args[++i]);
            } else if ("--rf".equals(args[i]) && i + 1 < args.length) {
                CQL_RF = Integer.parseInt(args[++i]);
            } else if ("--dc".equals(args[i]) && i + 1 < args.length) {
                CQL_DC = args[++i];
            } else if ("--read-cl".equals(args[i]) && i + 1 < args.length) {
                CQL_READ_CL = args[++i];
            } else if ("--write-cl".equals(args[i]) && i + 1 < args.length) {
                CQL_WRITE_CL = args[++i];
            } else if ("--warmup".equals(args[i]) && i + 1 < args.length) {
                WARMUP_ITERS = Integer.parseInt(args[++i]);
            } else if ("--runs".equals(args[i]) && i + 1 < args.length) {
                TIMED_ITERS = Integer.parseInt(args[++i]);
            } else if ("--max-est-hits".equals(args[i]) && i + 1 < args.length) {
                MAX_EST_HITS = Long.parseLong(args[++i]);
            } else if ("--edges".equals(args[i]) && i + 1 < args.length) {
                numEdges = Integer.parseInt(args[++i]);
            } else if (!args[i].startsWith("--")) {
                numEdges = Integer.parseInt(args[i]);
            }
        }
        if (CQL_READ_CL == null) CQL_READ_CL = CQL_RF > 1 ? "LOCAL_QUORUM" : "ONE";
        if (CQL_WRITE_CL == null) CQL_WRITE_CL = CQL_RF > 1 ? "LOCAL_QUORUM" : "ONE";
        System.out.printf("CQL Cluster: hosts=%s port=%d dc=%s rf=%d readCL=%s writeCL=%s maxEstHits=%d warmup=%d runs=%d%n",
                Arrays.toString(CQL_HOSTS), CQL_PORT, CQL_DC, CQL_RF, CQL_READ_CL, CQL_WRITE_CL, MAX_EST_HITS, WARMUP_ITERS, TIMED_ITERS);
        try {
            run(numEdges);
            System.exit(0);
        } catch (Throwable t) {
            t.printStackTrace();
            System.exit(1);
        }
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
        dropCqlKeyspaceIfExists(ksUnidx, null);
        dropCqlKeyspaceIfExists(ksLucene, luceneDir);

        JanusGraph jgUnidx = openCqlGraph(ksUnidx, null);
        JanusGraph jgLucene = openCqlGraph(ksLucene, luceneDir);

        try {
            // 1. Define schema (Lucene mixed range index on startTime & endTime for jgLucene)
            defineSchema(jgUnidx, false);
            defineSchema(jgLucene, true);

            // 2. Measure bulk load latency (batch commits of 5,000 edges) and populate 64 KB reservoir sample
            double unidxLoadSec = loadGraph(jgUnidx, src, dst, lts, null);
            SampledTemporalCardinalityEstimator estimator = new SampledTemporalCardinalityEstimator();
            double luceneLoadSec = loadGraph(jgLucene, src, dst, lts, estimator);
            System.out.printf("LOAD|edges=%d|k=%d|unidxSec=%.2f|luceneSec=%.2f|writeOverhead=%.2fx|sampleSize=%d%n",
                    numEdges, K, unidxLoadSec, luceneLoadSec, luceneLoadSec / Math.max(unidxLoadSec, 1e-6),
                    estimator.getSampleCount(Edge.class));

            // Print traversal explain() once to confirm automatic ExternalTemporalRangeIndexStrategy + Lucene mixed index usage
            Date sampleS = new Date(BASE_MS + YEAR_MS / 2);
            Date sampleE = new Date(BASE_MS + YEAR_MS / 2 + (long) (YEAR_MS * 0.01));
            Lifetime sampleLt = Lifetime.from(sampleS, sampleE);
            final long maxEstHits = MAX_EST_HITS;
            ExternalTemporalRangeIndexStrategy extIdxSampled = ExternalTemporalRangeIndexStrategy.build()
                    .cardinalityEstimator(estimator)
                    .maxEstimatedHits(maxEstHits)
                    .create();
            ExternalTemporalRangeIndexStrategy extIdxUnguarded = ExternalTemporalRangeIndexStrategy.build().create();

            // Measure pure microsecond overhead of reservoir cardinality estimation
            List<org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer> probeBounds = Arrays.asList(
                    new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                            Lifetime.START_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.lt(sampleE)),
                    new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                            Lifetime.END_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.gt(sampleS)));
            for (int w = 0; w < 5_000; w++) {
                sink = estimator.estimateCandidates(Edge.class, probeBounds);
            }
            long estStart = System.nanoTime();
            for (int i = 0; i < 10_000; i++) {
                sink = estimator.estimateCandidates(Edge.class, probeBounds);
            }
            double estMicros = (System.nanoTime() - estStart) / 10_000.0 / 1_000.0;
            System.out.printf("ESTIMATOR_OVERHEAD|capacity=%d|avgMicros=%.2f|est1pct=%d%n",
                    estimator.getCapacity(), estMicros, estimator.estimateCandidates(Edge.class, probeBounds));

            GraphTraversalSource gExp = jgLucene.traversal().withStrategies(extIdxSampled);
            String explainStr = gExp.E()
                    .temporalDuring(sampleLt).with(Temporal.ANY)
                    .count().explain().toString();
            String profileStr = gExp.E()
                    .temporalDuring(sampleLt).with(Temporal.ANY)
                    .count().profile().next().toString();
            // Confirm 10% (~50K hits > 30K cutoff) cleanly skips Lucene pushdown under the sampled estimator
            Lifetime tenPctLt = Lifetime.from(BASE_MS + (long) (YEAR_MS * 0.45), BASE_MS + (long) (YEAR_MS * 0.55));
            String explainTenPctStr = gExp.E()
                    .temporalDuring(tenPctLt).with(Temporal.ANY)
                    .count().explain().toString();
            jgLucene.tx().rollback();
            System.out.println("EXPLAIN 1% (Sampled ExternalTemporalRangeIndexStrategy -> Lucene + AllenFilterStep):\n" + explainStr);
            System.out.println("PROFILE 1% (confirming Lucene temporalBoundsIdx):\n" + profileStr);
            System.out.println("EXPLAIN 10% (Sampled estimator >30K hits -> CQL scan fallback):\n" + explainTenPctStr);
            if (!explainStr.contains("JanusGraphStep") || !explainStr.contains(Lifetime.START_TIME)
                    || !profileStr.contains("temporalBoundsIdx")) {
                throw new IllegalStateException("Expected JanusGraph to fold ExternalTemporalRangeIndexStrategy into temporalBoundsIdx");
            }
            if (explainTenPctStr.contains(Lifetime.START_TIME) && (long) (numEdges * 0.10) > maxEstHits * 1.2) {
                throw new IllegalStateException("Expected sampled estimator to skip Lucene pushdown at 10% selectivity");
            }

            // Release generator arrays
            src = null; dst = null; lts = null;
            System.gc();
            Thread.sleep(100L);

            System.out.printf("%-10s | %9s | %9s | %12s | %8s | %12s | %8s | %10s | %8s%n",
                    "Select.", "Matches", "EstHits", "CQL Scan(ms)", "RelIQR", "Sampled(ms)", "RelIQR", "Speedup", "Path");
            System.out.println("-".repeat(108));

            for (double sel : SELECTIVITIES) {
                long span = (long) (YEAR_MS * sel);
                long qS = BASE_MS + (YEAR_MS - span) / 2;
                long qE = qS + span;
                Lifetime qLt = Lifetime.from(qS, qE);
                long estHits = estimator.estimateCandidates(Edge.class, Arrays.asList(
                        new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                                Lifetime.START_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.lt(new Date(qE))),
                        new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                                Lifetime.END_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.gt(new Date(qS)))));
                String path = estHits <= maxEstHits ? "LUCENE" : "SCAN";

                LongSupplier unidxOp = () -> {
                    GraphTraversalSource g = jgUnidx.traversal();
                    try {
                        return g.E().temporalDuring(qLt).with(Temporal.ANY).count().next();
                    } finally {
                        jgUnidx.tx().rollback();
                    }
                };
                LongSupplier luceneSampledOp = () -> {
                    GraphTraversalSource g = jgLucene.traversal().withStrategies(extIdxSampled);
                    try {
                        return g.E()
                                .temporalDuring(qLt).with(Temporal.ANY)
                                .count().next();
                    } finally {
                        jgLucene.tx().rollback();
                    }
                };

                // Strict 100% match-count parity assertion before timing
                long cUnidx = unidxOp.getAsLong();
                long cLucene = luceneSampledOp.getAsLong();
                if (cUnidx != cLucene) {
                    throw new IllegalStateException(String.format(
                            "LUCENE PARITY MISMATCH at sel=%.2f%%: unidx=%d vs lucene=%d",
                            sel * 100.0, cUnidx, cLucene));
                }

                double[] sUnidx = measureMedianAndRelIqr(unidxOp, WARMUP_ITERS, TIMED_ITERS);
                double[] sLucene = measureMedianAndRelIqr(luceneSampledOp, WARMUP_ITERS, TIMED_ITERS);
                System.out.printf("JG_LUCENE|sel=%.2f%%|matches=%d|estHits=%d|unidxMs=%.2f|unidxIQR=%.1f%%|sampledMs=%.2f|sampledIQR=%.1f%%|speedup=%.2fx|path=%s%n",
                        sel * 100.0, cUnidx, estHits, sUnidx[0], sUnidx[1], sLucene[0], sLucene[1],
                        sUnidx[0] / Math.max(sLucene[0], 0.001), path);

                // Also measure unguarded Lucene on high-cardinality tiers (>=10%) to quantify avoided cliffs
                if (estHits > maxEstHits) {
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
            try { jgUnidx.close(); } catch (Exception ignored) {}
            try { jgLucene.close(); } catch (Exception ignored) {}
            dropCqlKeyspaceOnly(ksUnidx);
            dropCqlKeyspaceOnly(ksLucene);
            deleteDir(luceneDir);
        }

        // Part 2: Skewed-Burst Control (40% of edges inside a 1% time window)
        runSkewedBurstControl(numEdges);
    }

    private static void runSkewedBurstControl(int numEdges) throws Exception {
        System.out.println("\n========================================================================================================");
        System.out.printf("  SKEWED-BURST CONTROL (%,d edges: 40%% concentrated in a 1%% time window, 60%% uniform)%n", numEdges);
        System.out.println("========================================================================================================");

        long burstWindowSpan = (long) (YEAR_MS * 0.01);
        long burstWindowStart = BASE_MS + YEAR_MS / 2;
        int burstCount = (int) (numEdges * 0.40);

        Random rnd = new Random(99L);
        int[] src = new int[numEdges];
        int[] dst = new int[numEdges];
        Lifetime[] lts = new Lifetime[numEdges];
        for (int i = 0; i < numEdges; i++) {
            int u = i % NUM_VERTICES;
            src[i] = u;
            dst[i] = (u + 1 + (i / NUM_VERTICES)) % NUM_VERTICES;
            long edgeStart = (i < burstCount)
                    ? burstWindowStart + (long) (rnd.nextDouble() * (burstWindowSpan - BURST_SPAN))
                    : BASE_MS + (long) (rnd.nextDouble() * (YEAR_MS - BURST_SPAN));
            List<Lifetime.Interval> ivs = new ArrayList<>(K);
            for (int j = 0; j < K; j++) {
                long s = edgeStart + j * 1_200_000L;
                ivs.add(new Lifetime.Interval(new Date(s), new Date(s + 600_000L)));
            }
            lts[i] = Lifetime.from(ivs);
        }

        String ksSkew = "tpop_jg_skew_" + numEdges;
        File luceneDir = new File("/tmp/tpop_jg_skew_idx_" + numEdges);
        deleteDir(luceneDir);
        dropCqlKeyspaceIfExists(ksSkew, luceneDir);

        JanusGraph jgSkew = openCqlGraph(ksSkew, luceneDir);
        try {
            defineSchema(jgSkew, true);
            SampledTemporalCardinalityEstimator estimator = new SampledTemporalCardinalityEstimator();
            double loadSec = loadGraph(jgSkew, src, dst, lts, estimator);
            System.out.printf("SKEW_LOAD|edges=%d|loadSec=%.2f|sampleSize=%d%n", numEdges, loadSec, estimator.getSampleCount(Edge.class));
            src = null; dst = null; lts = null;
            System.gc();
            Thread.sleep(100L);

            ExternalTemporalRangeIndexStrategy sampledGuard = ExternalTemporalRangeIndexStrategy.build()
                    .cardinalityEstimator(estimator)
                    .maxEstimatedHits(MAX_EST_HITS)
                    .create();
            ExternalTemporalRangeIndexStrategy staticSpanGuard = ExternalTemporalRangeIndexStrategy.build()
                    .maxQuerySpanMillis((long) (YEAR_MS * 0.05)) // generous 5% duration guard — fooled by 1% burst!
                    .create();

            Lifetime quiet1Pct = Lifetime.from(BASE_MS + (long) (YEAR_MS * 0.10),
                    BASE_MS + (long) (YEAR_MS * 0.10) + burstWindowSpan);
            Lifetime skewedBurst1Pct = Lifetime.from(burstWindowStart, burstWindowStart + burstWindowSpan);

            evalSkewQuery(jgSkew, "Quiet_1pct_Span", quiet1Pct, estimator, sampledGuard, staticSpanGuard);
            evalSkewQuery(jgSkew, "Skewed_1pct_Burst_40pct_Edges", skewedBurst1Pct, estimator, sampledGuard, staticSpanGuard);
        } finally {
            try { jgSkew.close(); } catch (Exception ignored) {}
            dropCqlKeyspaceOnly(ksSkew);
            deleteDir(luceneDir);
        }
    }

    private static void evalSkewQuery(JanusGraph jg, String label, Lifetime qLt,
                                      SampledTemporalCardinalityEstimator estimator,
                                      ExternalTemporalRangeIndexStrategy sampledGuard,
                                      ExternalTemporalRangeIndexStrategy staticSpanGuard) {
        long estHits = estimator.estimateCandidates(Edge.class, Arrays.asList(
                new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                        Lifetime.START_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.lt(new Date(qLt.getEndMillis(0)))),
                new org.apache.tinkerpop.gremlin.process.traversal.step.util.HasContainer(
                        Lifetime.END_TIME, org.apache.tinkerpop.gremlin.process.traversal.P.gt(new Date(qLt.getStartMillis(0))))));

        LongSupplier scanOp = () -> {
            try {
                return jg.traversal().E().temporalDuring(qLt).with(Temporal.ANY).count().next();
            } finally {
                jg.tx().rollback();
            }
        };
        LongSupplier sampledOp = () -> {
            try {
                return jg.traversal().withStrategies(sampledGuard).E().temporalDuring(qLt).with(Temporal.ANY).count().next();
            } finally {
                jg.tx().rollback();
            }
        };
        LongSupplier staticOp = () -> {
            try {
                return jg.traversal().withStrategies(staticSpanGuard).E().temporalDuring(qLt).with(Temporal.ANY).count().next();
            } finally {
                jg.tx().rollback();
            }
        };

        long cScan = scanOp.getAsLong();
        long cSampled = sampledOp.getAsLong();
        long cStatic = staticOp.getAsLong();
        if (cScan != cSampled || cScan != cStatic) {
            throw new IllegalStateException("Skew parity mismatch on " + label + ": " + cScan + "/" + cSampled + "/" + cStatic);
        }
        String sampledPath = estHits <= MAX_EST_HITS ? "LUCENE" : "SCAN";
        double[] sScan = measureMedianAndRelIqr(scanOp, 5, 11);
        double[] sSampled = measureMedianAndRelIqr(sampledOp, 5, 11);
        double[] sStatic = measureMedianAndRelIqr(staticOp, 2, 5);
        System.out.printf("JG_SKEW|query=%s|matches=%d|estHits=%d|scanMs=%.2f|sampledMs=%.2f(%s)|staticSpan5pctMs=%.2f|sampledVsStatic=%.2fx%n",
                label, cScan, estHits, sScan[0], sSampled[0], sampledPath, sStatic[0],
                sStatic[0] / Math.max(sSampled[0], 0.001));
        System.out.flush();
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

    private static double loadGraph(JanusGraph jg, int[] src, int[] dst, Lifetime[] lts,
                                    SampledTemporalCardinalityEstimator estimator) {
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
            if (estimator != null) {
                estimator.observe(Edge.class, lts[i]);
            }
            if (++batch % 5_000 == 0) {
                jg.tx().commit();
            }
        }
        jg.tx().commit();
        return (System.nanoTime() - t0) / 1e9;
    }

    private static JanusGraph openCqlGraph(String keyspace, File luceneDir) {
        return openCqlGraph(keyspace, luceneDir, CQL_HOSTS);
    }

    private static JanusGraph openCqlGraph(String keyspace, File luceneDir, String[] hosts) {
        JanusGraphFactory.Builder b = JanusGraphFactory.build()
                .set("storage.backend", "cql")
                .set("storage.hostname", hosts)
                .set("storage.port", CQL_PORT)
                .set("storage.cql.local-datacenter", CQL_DC)
                .set("storage.cql.keyspace", keyspace)
                .set("storage.cql.read-consistency-level", CQL_READ_CL)
                .set("storage.cql.write-consistency-level", CQL_WRITE_CL)
                .set("storage.cql.net.connection-timeout", "30000 ms")
                .set("storage.cql.read-timeout", "60000 ms")
                .set("cache.db-cache", true)
                .set("cache.db-cache-size", 0.25);
        if (CQL_RF > 1) {
            b.set("storage.cql.replication-strategy-class", "NetworkTopologyStrategy")
             .set("storage.cql.replication-strategy-options", new String[]{CQL_DC, String.valueOf(CQL_RF)});
        } else {
            b.set("storage.cql.replication-factor", CQL_RF);
        }
        if (luceneDir != null) {
            luceneDir.mkdirs();
            b.set("index.search.backend", "lucene")
             .set("index.search.directory", luceneDir.getAbsolutePath());
        }
        for (int attempt = 1; attempt <= 12; attempt++) {
            try {
                return b.open();
            } catch (RuntimeException ex) {
                Throwable cur = ex;
                boolean schemaRace = false;
                while (cur != null) {
                    if (cur.getMessage() != null && cur.getMessage().contains("does not exist")) {
                        schemaRace = true;
                        break;
                    }
                    cur = cur.getCause();
                }
                if (!schemaRace || attempt == 12) {
                    throw ex;
                }
                waitForSchemaAgreement();
                try { Thread.sleep(500L); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
        throw new IllegalStateException("Unreachable");
    }

    private static void waitForSchemaAgreement() {
        com.datastax.oss.driver.api.core.CqlSessionBuilder sb =
                com.datastax.oss.driver.api.core.CqlSession.builder().withLocalDatacenter(CQL_DC);
        for (String h : CQL_HOSTS) {
            sb.addContactPoint(new java.net.InetSocketAddress(h, CQL_PORT));
        }
        try (com.datastax.oss.driver.api.core.CqlSession session = sb.build()) {
            for (int i = 0; i < 60; i++) {
                if (session.checkSchemaAgreement()) return;
                Thread.sleep(250L);
            }
        } catch (Exception ignored) {
        }
    }

    private static com.datastax.oss.driver.api.core.CqlSession buildAdminCqlSession() {
        com.datastax.oss.driver.api.core.config.DriverConfigLoader cfg =
                com.datastax.oss.driver.api.core.config.DriverConfigLoader.programmaticBuilder()
                        .withDuration(com.datastax.oss.driver.api.core.config.DefaultDriverOption.REQUEST_TIMEOUT,
                                java.time.Duration.ofSeconds(30))
                        .withDuration(com.datastax.oss.driver.api.core.config.DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT,
                                java.time.Duration.ofSeconds(30))
                        .build();
        return com.datastax.oss.driver.api.core.CqlSession.builder()
                .withLocalDatacenter(CQL_DC)
                .withConfigLoader(cfg)
                .addContactPoint(new java.net.InetSocketAddress(CQL_HOSTS[0], CQL_PORT))
                .build();
    }

    private static void dropCqlKeyspaceOnly(String keyspace) {
        try (com.datastax.oss.driver.api.core.CqlSession session = buildAdminCqlSession()) {
            session.execute("DROP KEYSPACE IF EXISTS " + keyspace);
            for (int i = 0; i < 60; i++) {
                if (session.checkSchemaAgreement()) break;
                Thread.sleep(250L);
            }
        } catch (Exception ignored) {
        }
    }

    private static final String[] JANUSGRAPH_CQL_TABLES = {
            "janusgraph_ids", "janusgraph_ids_lock_",
            "edgestore", "edgestore_lock_",
            "graphindex", "graphindex_lock_",
            "txlog", "systemlog",
            "system_properties", "system_properties_lock_"
    };

    private static void dropCqlKeyspaceIfExists(String keyspace, File luceneDir) {
        dropCqlKeyspaceOnly(keyspace);
        if (CQL_HOSTS.length > 1) {
            try (com.datastax.oss.driver.api.core.CqlSession session = buildAdminCqlSession()) {
                String repl = CQL_RF > 1
                        ? "{'class': 'NetworkTopologyStrategy', '" + CQL_DC + "': " + CQL_RF + "}"
                        : "{'class': 'SimpleStrategy', 'replication_factor': 1}";
                session.execute("CREATE KEYSPACE IF NOT EXISTS " + keyspace + " WITH replication = " + repl);
                for (String tbl : JANUSGRAPH_CQL_TABLES) {
                    session.execute("CREATE TABLE IF NOT EXISTS " + keyspace + "." + tbl
                            + " (key blob, column1 blob, value blob, PRIMARY KEY (key, column1))");
                }
                for (int i = 0; i < 60; i++) {
                    if (session.checkSchemaAgreement()) break;
                    Thread.sleep(250L);
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to bootstrap multi-node CQL keyspace " + keyspace, e);
            }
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
