package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.server.GremlinServer;
import org.apache.tinkerpop.gremlin.server.Settings;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.apache.tinkerpop.gremlin.util.ser.Serializers;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.LongSupplier;

import static org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource.traversal;

/**
 * Multi-Language GLV Interoperability & Latency Benchmark (Java, Python, JavaScript, .NET).
 *
 * Boots an embedded T-TinkerPop Gremlin Server (GraphBinary v1 + GraphSON v3) backed by
 * 500,000 OpenSky flights consolidated into 82,999 multi-interval route edges (both unindexed `g`
 * and TemporalTinkerIndex-backed `gIdx`), runs 6 representative T-Gremlin queries under the
 * uniform 20-warmup / 15-median protocol from Embedded Java and Remote Java GLV, and writes
 * query parameters + ground-truth expected results to a JSON file so Python, JavaScript, and .NET
 * GLV clients can benchmark and verify 100% result parity against the live server.
 */
public class GlvCrossLanguageBenchmark {

    private static final String CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int FLIGHT_LIMIT = 500_000;
    private static final int PORT = 18182;
    private static final int WARMUP_ITERS = 20;
    private static final int TIMED_ITERS  = 15;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        String paramsOutPath = args.length > 0 ? args[0] : "target/glv_params.json";
        boolean keepAlive    = args.length > 1 && "serve".equalsIgnoreCase(args[1]);

        System.out.println("==========================================================================================");
        System.out.println("  CROSS-GLV BENCHMARK: EMBEDDED JAVA & REMOTE GLV CLIENTS (500K OPENSKY FLIGHTS, 20/15)");
        System.out.println("==========================================================================================");

        // 1. Load 500K OpenSky flights into both unindexed and indexed TinkerGraph instances
        TinkerGraph unindexedGraph = TinkerGraph.open();
        TinkerGraph indexedGraph   = TinkerGraph.open();
        indexedGraph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);

        Map<String, Vertex> uAirports = new HashMap<>();
        Map<String, Vertex> iAirports = new HashMap<>();
        Map<String, List<Lifetime.Interval>> routes = new LinkedHashMap<>();
        Map<String, String> rO = new HashMap<>(), rD = new HashMap<>();

        long minS = Long.MAX_VALUE, maxE = Long.MIN_VALUE;
        int cnt = 0;
        try (BufferedReader br = new BufferedReader(new FileReader(CSV_PATH))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null && cnt < FLIGHT_LIMIT) {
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
                if (s < minS) minS = s;
                if (e > maxE) maxE = e;
                uAirports.computeIfAbsent(o, c -> unindexedGraph.addVertex(T.label, "Airport", "code", c));
                uAirports.computeIfAbsent(d, c -> unindexedGraph.addVertex(T.label, "Airport", "code", c));
                iAirports.computeIfAbsent(o, c -> indexedGraph.addVertex(T.label, "Airport", "code", c));
                iAirports.computeIfAbsent(d, c -> indexedGraph.addVertex(T.label, "Airport", "code", c));
                String key = o + "->" + d;
                routes.computeIfAbsent(key, k -> new ArrayList<>()).add(new Lifetime.Interval(s, e));
                rO.putIfAbsent(key, o);
                rD.putIfAbsent(key, d);
                cnt++;
            }
        }
        for (Map.Entry<String, List<Lifetime.Interval>> en : routes.entrySet()) {
            String key = en.getKey();
            Lifetime lt = Lifetime.from(en.getValue());
            Edge ue = uAirports.get(rO.get(key)).addEdge("flight", uAirports.get(rD.get(key)));
            lt.attachTo(ue);
            Edge ie = iAirports.get(rO.get(key)).addEdge("flight", iAirports.get(rD.get(key)));
            lt.attachTo(ie);
        }

        GraphTraversalSource gLocal    = unindexedGraph.traversal();
        GraphTraversalSource gIdxLocal = indexedGraph.traversal();

        Vertex hub = gLocal.V().hasLabel("Airport")
                .order().by(__.outE("flight").count(), Order.desc).limit(1).next();
        final String hubCode = hub.value("code").toString();

        // Deterministic query windows over the OpenSky 500K timeline
        long span = maxE - minS;
        final long refStart = minS + (long) (span * 0.25);
        final long refEnd   = refStart + 3_600_000L; // 1-hour selective reference window
        final long winStart = minS + (long) (span * 0.20);
        final long winEnd   = winStart + 86_400_000L; // 24-hour historical window
        final long t0       = minS;
        final Lifetime refLt = Lifetime.from(refStart, refEnd);

        System.out.printf("Loaded %,d flights -> %,d routes across %,d airports. Hub=%s%n",
                cnt, routes.size(), uAirports.size(), hubCode);

        // Compute exact ground-truth results on embedded Java
        final long expQ1 = gLocal.E().hasLabel("flight").temporalBefore(refLt).with(Temporal.ANY).count().next();
        final long expQ2 = gIdxLocal.E().hasLabel("flight").temporalOverlaps(refLt).with(Temporal.ANY).count().next();
        final long expQ2Unidx = gLocal.E().hasLabel("flight").temporalOverlaps(refLt).with(Temporal.ANY).count().next();
        if (expQ2 != expQ2Unidx) {
            throw new IllegalStateException("Indexed vs Unindexed Q2 mismatch: " + expQ2 + " vs " + expQ2Unidx);
        }
        final long expQ3 = gLocal.E().hasLabel("flight")
                .has(Lifetime.TEMPORAL_INTERVALS, TemporalP.between(Temporal.precedes, Temporal.overlaps, refLt).any())
                .count().next();
        final long expQ4 = gLocal.V().window(winStart, winEnd).out("flight").count().next();
        final long expQ5 = gLocal.V().has("Airport", "code", hubCode)
                .repeat(__.sequentialPath("flight")).times(2).limit(1000).path().count().next();
        final long expQ6 = gLocal.V().has("Airport", "code", hubCode)
                .tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0).next().size();

        System.out.printf("Ground Truth -> Q1(Before)=%d, Q2(IdxOverlaps)=%d, Q3(LigozatBetween)=%d, Q4(Window)=%d, Q5(SeqPath)=%d, Q6(tBFS)=%d%n",
                expQ1, expQ2, expQ3, expQ4, expQ5, expQ6);

        // Start embedded GremlinServer with GraphBinary v1 + GraphSON v3
        Settings settings = new Settings();
        settings.host = "127.0.0.1";
        settings.port = PORT;
        settings.evaluationTimeout = 60000L;
        settings.maxContentLength = 67_108_864; // 64 MB for large tbfs result maps
        settings.threadPoolWorker = 2;
        settings.gremlinPool = 8;

        Settings.SerializerSettings gb = new Settings.SerializerSettings();
        gb.className = "org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1";
        gb.config = new HashMap<>();
        gb.config.put("serializeResultToString", false);

        Settings.SerializerSettings gs3 = new Settings.SerializerSettings();
        gs3.className = "org.apache.tinkerpop.gremlin.util.ser.GraphSONMessageSerializerV3";
        gs3.config = new HashMap<>();

        settings.serializers = Arrays.asList(gb, gs3);

        GremlinServer server = new GremlinServer(settings);
        server.start().join();
        server.getServerGremlinExecutor().getGraphManager().putGraph("graph", unindexedGraph);
        server.getServerGremlinExecutor().getGraphManager().putGraph("graphIdx", indexedGraph);
        server.getServerGremlinExecutor().getGraphManager().putTraversalSource("g", gLocal);
        server.getServerGremlinExecutor().getGraphManager().putTraversalSource("gIdx", gIdxLocal);

        System.out.println("GremlinServer started on ws://127.0.0.1:" + PORT + "/gremlin");

        // Promote graphs to old-gen once before timing
        System.gc();
        Thread.sleep(100L);

        // Benchmark 1: Embedded Java (in-process baseline)
        double[] embMs = runJavaBench("Embedded-Java", gLocal, gIdxLocal, refLt, winStart, winEnd, hubCode, t0,
                expQ1, expQ2, expQ3, expQ4, expQ5, expQ6);

        // Benchmark 2: Remote Java GLV (WebSocket + GraphBinary v1)
        Cluster cluster = Cluster.build("127.0.0.1")
                .port(PORT)
                .maxContentLength(67_108_864)
                .serializer(Serializers.GRAPHBINARY_V1)
                .create();
        try {
            GraphTraversalSource gRemote    = traversal().withRemote(DriverRemoteConnection.using(cluster, "g"));
            GraphTraversalSource gIdxRemote = traversal().withRemote(DriverRemoteConnection.using(cluster, "gIdx"));
            double[] remMs = runJavaBench("Java-GLV", gRemote, gIdxRemote, refLt, winStart, winEnd, hubCode, t0,
                    expQ1, expQ2, expQ3, expQ4, expQ5, expQ6);
            gRemote.close();
            gIdxRemote.close();
        } finally {
            cluster.close();
        }

        // Write params + expected ground truth JSON for Python / JS / .NET clients
        try (PrintWriter pw = new PrintWriter(new FileWriter(paramsOutPath))) {
            pw.printf(Locale.US,
                    "{\"port\":%d,\"refStart\":%d,\"refEnd\":%d,\"winStart\":%d,\"winEnd\":%d,\"hubCode\":\"%s\",\"t0\":%d," +
                    "\"warmup\":%d,\"iters\":%d," +
                    "\"expected\":{\"Q1\":%d,\"Q2\":%d,\"Q3\":%d,\"Q4\":%d,\"Q5\":%d,\"Q6\":%d}}%n",
                    PORT, refStart, refEnd, winStart, winEnd, hubCode, t0,
                    WARMUP_ITERS, TIMED_ITERS,
                    expQ1, expQ2, expQ3, expQ4, expQ5, expQ6);
        }
        System.out.println("SERVER_READY|" + paramsOutPath);
        System.out.flush();

        if (keepAlive) {
            // Stay alive until terminated by orchestrator
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try { server.stop().join(); } catch (Exception ignored) {}
            }));
            Thread.sleep(3600_000L);
        } else {
            server.stop().join();
        }
    }

    private static double[] runJavaBench(String label,
                                         GraphTraversalSource g,
                                         GraphTraversalSource gIdx,
                                         Lifetime refLt,
                                         long winStart, long winEnd,
                                         String hubCode, long t0,
                                         long expQ1, long expQ2, long expQ3,
                                         long expQ4, long expQ5, long expQ6) {
        LongSupplier[] ops = new LongSupplier[]{
                () -> g.E().hasLabel("flight").temporalBefore(refLt).with(Temporal.ANY).count().next(),
                () -> gIdx.E().hasLabel("flight").temporalOverlaps(refLt).with(Temporal.ANY).count().next(),
                () -> g.E().hasLabel("flight")
                        .has(Lifetime.TEMPORAL_INTERVALS, TemporalP.between(Temporal.precedes, Temporal.overlaps, refLt).any())
                        .count().next(),
                () -> g.V().window(winStart, winEnd).out("flight").count().next(),
                () -> g.V().has("Airport", "code", hubCode)
                        .repeat(__.sequentialPath("flight")).times(2).limit(1000).path().count().next(),
                () -> g.V().has("Airport", "code", hubCode)
                        .tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0).next().size()
        };
        long[] expected = {expQ1, expQ2, expQ3, expQ4, expQ5, expQ6};
        String[] names  = {"Q1_Before", "Q2_IdxOverlaps", "Q3_LigozatBetween", "Q4_Window", "Q5_SeqPath", "Q6_tBFS"};
        double[] meds   = new double[ops.length];

        for (int q = 0; q < ops.length; q++) {
            long actual = ops[q].getAsLong();
            if (actual != expected[q]) {
                throw new IllegalStateException(label + " parity mismatch on " + names[q] + ": got " + actual + ", expected " + expected[q]);
            }
            for (int w = 0; w < WARMUP_ITERS; w++) {
                sink = ops[q].getAsLong();
            }
            double[] samples = new double[TIMED_ITERS];
            for (int i = 0; i < TIMED_ITERS; i++) {
                long s = System.nanoTime();
                sink = ops[q].getAsLong();
                samples[i] = (System.nanoTime() - s) / 1_000_000.0;
            }
            Arrays.sort(samples);
            meds[q] = samples[TIMED_ITERS / 2];
            double relIqr = (samples[(3 * TIMED_ITERS) / 4] - samples[TIMED_ITERS / 4]) / Math.max(meds[q], 1e-6) * 100.0;
            System.out.printf("GLV|%s|%s|count=%d|median=%.2f ms|relIQR=%.1f%%%n",
                    label, names[q], actual, meds[q], relIqr);
        }
        return meds;
    }
}
