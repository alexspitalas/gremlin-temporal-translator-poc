package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TemporalPageRank;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.PropertyKey;
import org.janusgraph.core.schema.JanusGraphManagement;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Experiment 3: Storage-Agnostic Persistent Backend Validation & Latency Benchmark
 * (Unmodified JanusGraph 1.1.1-SNAPSHOT over BerkeleyDB JE vs. In-Memory TinkerGraph).
 *
 * Part A (Functional & Integrity Parity):
 *   1. Verifies lifetime(), addInterval(), dropInterval(SOFT/HARD), and lifetimeProperty()
 *      persisted across transaction commit and database reopen on BerkeleyDB JE.
 *   2. Verifies 100% result parity between unmodified persistent JanusGraph and TinkerGraph
 *      on OpenSky flights across Allen operators (ALL/ANY), Ligozat TemporalP.between,
 *      atTime/window views, sequential/pairwise/continuous paths, tbfs, and temporalPageRank.
 *
 * Part B (Persistent vs. In-Memory Latency, 20 warmups + median of 15 runs):
 *   Measures 8 temporal workloads on 50,000 and 100,000 OpenSky flights (18,673 and 29,150
 *   multi-interval route edges) on both TinkerGraph and persistent disk-backed JanusGraph.
 */
public class JanusGraphPersistentBenchmark {

    private static final String CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static int WARMUP_ITERS = 20;
    private static int TIMED_ITERS  = 15;
    private static String[] CQL_HOSTS = new String[]{"127.0.0.1"};
    private static int CQL_PORT = 9042;
    private static int CQL_RF = 1;
    private static String CQL_DC = "datacenter1";
    private static String CQL_READ_CL = null;
    private static String CQL_WRITE_CL = null;
    private static boolean DB_CACHE = true;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        String backend = "berkeleyje";
        String dbBaseDir = "/tmp/tpop_janusgraph_bench";
        int[] limits = new int[]{50_000, 100_000};
        boolean explainQueries = false;
        boolean skipIntegrity = false;
        boolean compareUnbatchedTbfs = false;

        List<String> pos = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if ("--backend".equals(args[i]) && i + 1 < args.length) {
                backend = args[++i].toLowerCase();
            } else if ("--hosts".equals(args[i]) && i + 1 < args.length) {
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
            } else if ("--db-cache".equals(args[i]) && i + 1 < args.length) {
                DB_CACHE = Boolean.parseBoolean(args[++i]);
            } else if ("--warmup".equals(args[i]) && i + 1 < args.length) {
                WARMUP_ITERS = Integer.parseInt(args[++i]);
            } else if ("--runs".equals(args[i]) && i + 1 < args.length) {
                TIMED_ITERS = Integer.parseInt(args[++i]);
            } else if ("--explain".equals(args[i])) {
                explainQueries = true;
            } else if ("--skip-integrity".equals(args[i])) {
                skipIntegrity = true;
            } else if ("--compare-unbatched-tbfs".equals(args[i])) {
                compareUnbatchedTbfs = true;
            } else {
                pos.add(args[i]);
            }
        }
        if (pos.size() >= 1) dbBaseDir = pos.get(0);
        if (pos.size() >= 2) {
            limits = Arrays.stream(pos.get(1).split(",")).mapToInt(s -> Integer.parseInt(s.trim())).toArray();
        }
        if (CQL_READ_CL == null) CQL_READ_CL = CQL_RF > 1 ? "LOCAL_QUORUM" : "ONE";
        if (CQL_WRITE_CL == null) CQL_WRITE_CL = CQL_RF > 1 ? "LOCAL_QUORUM" : "ONE";

        System.out.println("=====================================================================================================");
        System.out.printf("  EXPERIMENT 3: UNMODIFIED JANUSGRAPH (%s) PERSISTENT BACKEND VALIDATION & BENCHMARK%n",
                backend.toUpperCase());
        if ("cql".equals(backend)) {
            System.out.printf("  CQL Cluster: hosts=%s port=%d dc=%s rf=%d readCL=%s writeCL=%s dbCache=%s warmup=%d runs=%d%n",
                    Arrays.toString(CQL_HOSTS), CQL_PORT, CQL_DC, CQL_RF, CQL_READ_CL, CQL_WRITE_CL, DB_CACHE, WARMUP_ITERS, TIMED_ITERS);
        }
        System.out.println("=====================================================================================================");

        try {
            // Part A1: Persistent mutation, multi-interval coalescing, and DropMode integrity test across reopen
            if (!skipIntegrity) {
                verifyPersistentMutationsAndIntegrity(backend, new File(dbBaseDir, "integrity_db"), "tpop_integrity");
            }

            // Part A2 & B: OpenSky parity + latency benchmarks
            for (int flightLimit : limits) {
                runOpenSkyComparison(backend, flightLimit, new File(dbBaseDir, "opensky_" + flightLimit),
                        "tpop_opensky_" + flightLimit, explainQueries, compareUnbatchedTbfs);
            }
            System.exit(0);
        } catch (Throwable t) {
            t.printStackTrace();
            System.exit(1);
        }
    }

    private static void verifyPersistentMutationsAndIntegrity(String backend, File dbDir, String keyspace) throws Exception {
        if ("berkeleyje".equals(backend)) {
            deleteDir(dbDir);
            dbDir.mkdirs();
        } else {
            dropCqlKeyspaceIfExists(keyspace);
        }

        JanusGraph jg = openGraph(backend, dbDir, keyspace);
        try {
            GraphTraversalSource g = jg.traversal();
            g.addV("person").property("name", "alice").lifetime(1000L, 5000L).addInterval(7000L, 10000L).iterate();
            g.addV("person").property("name", "bob").lifetime(2000L, 9000L).iterate();
            g.V().has("person", "name", "alice")
                    .addE("knows").to(__.V().has("person", "name", "bob"))
                    .lifetime(2500L, 4500L).iterate();
            g.V().has("person", "name", "alice")
                    .lifetimeProperty("role", "engineer", 1500L, 4000L).iterate();
            jg.tx().commit();
        } finally {
            jg.close();
        }

        // Reopen from storage to prove durability of temporal metadata
        jg = openGraph(backend, dbDir, keyspace);
        try {
            GraphTraversalSource g = jg.traversal();
            Lifetime aliceLt = g.V().has("person", "name", "alice").getLifetime().next();
            if (!"1000:5000,7000:10000".equals(aliceLt.toTemporalIntervalsString())) {
                throw new IllegalStateException("Persisted multi-interval Lifetime mismatch: " + aliceLt);
            }
            Lifetime roleLt = g.V().has("person", "name", "alice").properties("role").getLifetime().next();
            if (!"1500:4000".equals(roleLt.toTemporalIntervalsString())) {
                throw new IllegalStateException("Persisted vertex-property Lifetime mismatch: " + roleLt);
            }
            List<Object> roleAt2000 = g.V().has("person", "name", "alice").atTime(2000L).values("role").toList();
            List<Object> roleAt4500 = g.V().has("person", "name", "alice").atTime(4500L).values("role").toList();
            if (!Collections.singletonList("engineer").equals(roleAt2000) || !roleAt4500.isEmpty()) {
                throw new IllegalStateException("Persisted atTime values(role) mismatch: at2000=" + roleAt2000 + ", at4500=" + roleAt4500);
            }
            List<Object> friendAt3000 = g.V().has("person", "name", "alice").atTime(3000L).out("knows").values("name").toList();
            List<Object> friendAt4800 = g.V().has("person", "name", "alice").atTime(4800L).out("knows").values("name").toList();
            if (!Collections.singletonList("bob").equals(friendAt3000) || !friendAt4800.isEmpty()) {
                throw new IllegalStateException("Persisted atTime out(knows) mismatch: at3000=" + friendAt3000 + ", at4800=" + friendAt4800);
            }
            long hasRoleAt2000 = g.V().atTime(2000L).has("role", "engineer").count().next();
            long hasRoleAt4500 = g.V().atTime(4500L).has("role", "engineer").count().next();
            if (hasRoleAt2000 != 1 || hasRoleAt4500 != 0) {
                throw new IllegalStateException("Persisted atTime has(role) mismatch: at2000=" + hasRoleAt2000 + ", at4500=" + hasRoleAt4500);
            }
            List<Object> unionDisjoint = g.V().has("person", "name", "alice")
                    .union(__.window(1000L, 2000L), __.window(3000L, 4000L))
                    .out("knows").values("name").toList();
            if (!Collections.singletonList("bob").equals(unionDisjoint)) {
                throw new IllegalStateException("Persisted union(window) mismatch: " + unionDisjoint);
            }
            long activeAt3000 = g.V().atTime(3000L).count().next();
            long activeAt6000 = g.V().atTime(6000L).count().next(); // alice in gap [5000,7000), only bob alive
            if (activeAt3000 != 2 || activeAt6000 != 1) {
                throw new IllegalStateException("Persisted atTime mismatch: at3000=" + activeAt3000 + ", at6000=" + activeAt6000);
            }
            // Test DropMode.SOFT abort when dropping entire edge support
            boolean softAborted = false;
            try {
                g.V().has("person", "name", "alice").dropInterval(2000L, 5000L, Lifetime.DropMode.SOFT).iterate();
            } catch (IllegalArgumentException | IllegalStateException expected) {
                softAborted = true;
            }
            if (!softAborted) {
                throw new IllegalStateException("DropMode.SOFT failed to abort on JanusGraph!");
            }
            Lifetime intactEdge = g.E().hasLabel("knows").getLifetime().next();
            if (!"2500:4500".equals(intactEdge.toTemporalIntervalsString())) {
                throw new IllegalStateException("DropMode.SOFT mutated edge despite abort: " + intactEdge);
            }
            // Test DropMode.HARD cascading trim/deletion on JanusGraph
            g.V().has("person", "name", "alice").dropInterval(3000L, 5000L, Lifetime.DropMode.HARD).iterate();
            jg.tx().commit();
            Lifetime trimmedEdge = g.E().hasLabel("knows").getLifetime().next();
            if (!"2500:3000".equals(trimmedEdge.toTemporalIntervalsString())) {
                throw new IllegalStateException("Cascading dropInterval trim mismatch on JanusGraph: " + trimmedEdge);
            }
            System.out.printf("[Integrity PASS] Persistent JanusGraph (%s) passed multi-interval persistence, reopen, atTime, and DropMode.SOFT/HARD cascading checks!%n", backend);
        } finally {
            jg.close();
            if ("cql".equals(backend)) {
                dropCqlKeyspaceOnly(keyspace);
            } else {
                deleteDir(dbDir);
            }
        }
    }

    private static void runOpenSkyComparison(String backend, int flightLimit, File dbDir, String keyspace,
                                             boolean explainQueries, boolean compareUnbatchedTbfs) throws Exception {
        if ("berkeleyje".equals(backend)) {
            deleteDir(dbDir);
            dbDir.mkdirs();
        } else {
            dropCqlKeyspaceIfExists(keyspace);
        }

        // Parse OpenSky CSV once
        Map<String, List<Lifetime.Interval>> routes = new LinkedHashMap<>();
        Map<String, String> rO = new HashMap<>(), rD = new HashMap<>();
        Set<String> airportCodes = new LinkedHashSet<>();
        long minS = Long.MAX_VALUE, maxE = Long.MIN_VALUE;
        int cnt = 0;

        // Parse OpenSky CSVs sequentially across monthly files until flightLimit is reached
        File datasetsDir = new File("datasets");
        File[] csvFiles = datasetsDir.listFiles((dir, name) -> name.startsWith("flightlist_") && name.endsWith(".csv"));
        if (csvFiles == null || csvFiles.length == 0) {
            csvFiles = new File[]{new File(CSV_PATH)};
        } else {
            Arrays.sort(csvFiles, Comparator.comparing(File::getName));
        }

        for (File csvFile : csvFiles) {
            if (cnt >= flightLimit) break;
            try (BufferedReader br = new BufferedReader(new FileReader(csvFile))) {
                br.readLine();
                String line;
                while ((line = br.readLine()) != null && cnt < flightLimit) {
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
                    airportCodes.add(o);
                    airportCodes.add(d);
                    String key = o + "->" + d;
                    routes.computeIfAbsent(key, k -> new ArrayList<>()).add(new Lifetime.Interval(s, e));
                    rO.putIfAbsent(key, o);
                    rD.putIfAbsent(key, d);
                    cnt++;
                }
            }
        }

        // 1. Build TinkerGraph (in-memory)
        long t0 = System.nanoTime();
        TinkerGraph tg = TinkerGraph.open();
        Map<String, Vertex> tAirports = new HashMap<>();
        for (String code : airportCodes) {
            tAirports.put(code, tg.addVertex(T.label, "Airport", "code", code));
        }
        for (Map.Entry<String, List<Lifetime.Interval>> en : routes.entrySet()) {
            Edge e = tAirports.get(rO.get(en.getKey())).addEdge("flight", tAirports.get(rD.get(en.getKey())));
            Lifetime.from(en.getValue()).attachTo(e);
        }
        double tgLoadMs = (System.nanoTime() - t0) / 1_000_000.0;

        // 2. Build Persistent JanusGraph (BerkeleyDB JE or Cassandra CQL) with composite index on Airport.code
        long j0 = System.nanoTime();
        JanusGraph jg = openGraph(backend, dbDir, keyspace);
        JanusGraphManagement mgmt = jg.openManagement();
        PropertyKey codeKey = mgmt.makePropertyKey("code").dataType(String.class).make();
        mgmt.buildIndex("byCode", Vertex.class).addKey(codeKey).buildCompositeIndex();
        mgmt.commit();

        Map<String, Object> jAirportIds = new HashMap<>();
        int vBatch = 0;
        for (String code : airportCodes) {
            Vertex v = jg.addVertex(T.label, "Airport", "code", code);
            jAirportIds.put(code, v.id());
            if (++vBatch % 2000 == 0) {
                jg.tx().commit();
            }
        }
        jg.tx().commit();

        Map<String, Vertex> txVertCache = new HashMap<>();
        int batch = 0;
        for (Map.Entry<String, List<Lifetime.Interval>> en : routes.entrySet()) {
            String oCode = rO.get(en.getKey());
            String dCode = rD.get(en.getKey());
            Vertex u = txVertCache.computeIfAbsent(oCode, c -> jg.vertices(jAirportIds.get(c)).next());
            Vertex v = txVertCache.computeIfAbsent(dCode, c -> jg.vertices(jAirportIds.get(c)).next());
            Edge e = u.addEdge("flight", v);
            Lifetime.from(en.getValue()).attachTo(e);
            if (++batch % 5000 == 0) {
                jg.tx().commit();
                txVertCache.clear();
            }
        }
        jg.tx().commit();
        txVertCache.clear();
        double jgLoadMs = (System.nanoTime() - j0) / 1_000_000.0;

        System.out.printf("%n--- Scale: %,d flights -> %,d routes across %,d airports (Load: TinkerGraph=%.1f ms, JanusGraph=%.1f ms) ---%n",
                cnt, routes.size(), airportCodes.size(), tgLoadMs, jgLoadMs);

        try {
            GraphTraversalSource gt = tg.traversal();
            GraphTraversalSource gj = jg.traversal();

            Vertex tHub = gt.V().hasLabel("Airport")
                    .order().by(__.outE("flight").count(), Order.desc).limit(1).next();
            final String hubCode = tHub.value("code").toString();

            long span = maxE - minS;
            final long refStart = minS + (long) (span * 0.25);
            final long refEnd   = refStart + 3_600_000L; // 1h window
            final Lifetime refLt = Lifetime.from(refStart, refEnd);
            final long winStart = minS + (long) (span * 0.20);
            final long winEnd   = winStart + 86_400_000L; // 24h window
            final Lifetime winLt = Lifetime.from(winStart, winEnd);
            final long t0Ms = minS;

            if (explainQueries) {
                System.out.println("\n[Explain JG Q5_WindowView]\n" + gj.V().window(winStart, winEnd).out("flight").count().explain());
                jg.tx().rollback();
                System.out.println("\n[Explain JG Q6_ManualWindow]\n" + gj.V().temporalIntersects(winLt).outE("flight").temporalIntersects(winLt).inV().temporalIntersects(winLt).count().explain());
                jg.tx().rollback();
                System.out.println("\n[Explain OLAP Windowed PR]\n" + tg.traversal().withComputer(org.apache.tinkerpop.gremlin.process.computer.Computer.compute().workers(16)).V().window(winStart, winEnd).pageRank().count().explain());
            }

            // Verify 100% parity across all 8 workloads (plus TemporalPageRank score parity & tBFS timestamp parity)
            String[] names = {
                    "Q1_Before(ANY)",
                    "Q2_Overlaps(ANY)",
                    "Q3_LigozatBetween",
                    "Q4_LigozatOr",
                    "Q5_WindowView",
                    "Q6_ManualWindow",
                    "Q7_SeqPath2Hop",
                    "Q8_tBFS(EA)",
                    "Q9_TemporalPR"
            };
            LongSupplier[] tgOps = new LongSupplier[]{
                    () -> gt.E().hasLabel("flight").temporalBefore(refLt).with(Temporal.ANY).count().next(),
                    () -> gt.E().hasLabel("flight").temporalOverlaps(refLt).with(Temporal.ANY).count().next(),
                    () -> gt.E().hasLabel("flight").has(Lifetime.TEMPORAL_INTERVALS, TemporalP.between(Temporal.precedes, Temporal.overlaps, refLt).any()).count().next(),
                    () -> gt.E().hasLabel("flight").or(__.temporalBefore(refLt).with(Temporal.ANY), __.temporalMeets(refLt).with(Temporal.ANY), __.temporalOverlaps(refLt).with(Temporal.ANY)).count().next(),
                    () -> gt.V().window(winStart, winEnd).out("flight").count().next(),
                    () -> gt.V().temporalIntersects(winLt).outE("flight").temporalIntersects(winLt).inV().temporalIntersects(winLt).count().next(),
                    () -> gt.V().has("Airport", "code", hubCode).repeat(__.sequentialPath("flight")).times(2).limit(1000).path().count().next(),
                    () -> gt.V().has("Airport", "code", hubCode).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0Ms).next().size(),
                    () -> { gt.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d).with(TemporalPageRank.normalize, true).iterate(); return airportCodes.size(); }
            };
            LongSupplier[] jgOps = new LongSupplier[]{
                    () -> { try { return gj.E().hasLabel("flight").temporalBefore(refLt).with(Temporal.ANY).count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.E().hasLabel("flight").temporalOverlaps(refLt).with(Temporal.ANY).count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.E().hasLabel("flight").has(Lifetime.TEMPORAL_INTERVALS, TemporalP.between(Temporal.precedes, Temporal.overlaps, refLt).any()).count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.E().hasLabel("flight").or(__.temporalBefore(refLt).with(Temporal.ANY), __.temporalMeets(refLt).with(Temporal.ANY), __.temporalOverlaps(refLt).with(Temporal.ANY)).count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.V().window(winStart, winEnd).out("flight").count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.V().temporalIntersects(winLt).outE("flight").temporalIntersects(winLt).inV().temporalIntersects(winLt).count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.V().has("Airport", "code", hubCode).repeat(__.sequentialPath("flight")).times(2).limit(1000).path().count().next(); } finally { jg.tx().rollback(); } },
                    () -> { try { return gj.V().has("Airport", "code", hubCode).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0Ms).next().size(); } finally { jg.tx().rollback(); } },
                    () -> { try { gj.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d).with(TemporalPageRank.normalize, true).iterate(); return airportCodes.size(); } finally { jg.tx().rollback(); } }
            };

            // Deep parity checks: exact count match + exact tBFS per-airport timestamps + exact TPR scores
            for (int q = 0; q < names.length; q++) {
                long cTg = tgOps[q].getAsLong();
                long cJg = jgOps[q].getAsLong();
                if (cTg != cJg) {
                    throw new IllegalStateException("JanusGraph vs TinkerGraph count mismatch on " + names[q] + ": TG=" + cTg + ", JG=" + cJg);
                }
            }
            // Verify exact tBFS per-airport earliest-arrival timestamp parity
            Map<Vertex, Long> tBfs = gt.V().has("Airport", "code", hubCode).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0Ms).next();
            Map<Vertex, Long> jBfs = gj.V().has("Airport", "code", hubCode).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0Ms).next();
            Map<String, Long> tByCode = new HashMap<>(), jByCode = new HashMap<>();
            tBfs.forEach((v, ts) -> tByCode.put(v.value("code").toString(), ts));
            jBfs.forEach((v, ts) -> jByCode.put(v.value("code").toString(), ts));
            if (!tByCode.equals(jByCode)) {
                throw new IllegalStateException("tBFS per-airport timestamp mismatch between TinkerGraph and JanusGraph!");
            }
            // Verify TemporalPageRank per-airport score parity.
            // Note: When two flights depart the exact same airport at the exact same millisecond,
            // TemporalPageRankAlgorithm breaks timestamp ties deterministically by backend-assigned edgeId,
            // which may differ between TinkerGraph (sequential Long) and JanusGraph (RelationIdentifier).
            int sameOriginStartTies = countSameOriginTimestampTies(routes, rO);
            Map<String, Double> tPr = new HashMap<>(), jPr = new HashMap<>();
            gt.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true).with(TemporalPageRank.propertyName, "pr")
                    .project("code", "pr").by("code").by("pr")
                    .forEachRemaining(m -> tPr.put(m.get("code").toString(), ((Number) m.get("pr")).doubleValue()));
            gj.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true).with(TemporalPageRank.propertyName, "pr")
                    .project("code", "pr").by("code").by("pr")
                    .forEachRemaining(m -> jPr.put(m.get("code").toString(), ((Number) m.get("pr")).doubleValue()));
            jg.tx().rollback();
            double maxPrDiff = 0.0;
            double sumTg = 0.0, sumJg = 0.0;
            for (Map.Entry<String, Double> en : tPr.entrySet()) {
                double tv = en.getValue();
                double jv = jPr.get(en.getKey());
                sumTg += tv;
                sumJg += jv;
                maxPrDiff = Math.max(maxPrDiff, Math.abs(tv - jv));
            }
            double allowedTol = sameOriginStartTies == 0 ? 1e-12 : 1e-4;
            if (Math.abs(sumTg - 1.0) > 1e-12 || Math.abs(sumJg - 1.0) > 1e-12 || maxPrDiff > allowedTol) {
                throw new IllegalStateException("TemporalPageRank score mismatch TG vs JG: maxDiff=" + maxPrDiff
                        + " (ties=" + sameOriginStartTies + ", sumTg=" + sumTg + ", sumJg=" + sumJg + ")");
            }
            System.out.printf("[Parity PASS] 100%% parity on all 9 workloads + tBFS timestamps (%d airports) + TemporalPageRank (maxDiff=%.2e, sameOriginStartTies=%d)!%n",
                    tByCode.size(), maxPrDiff, sameOriginStartTies);

            // Promote live graphs once before timing
            System.gc();
            Thread.sleep(100L);

            System.out.printf("%-20s %10s %14s %8s %14s %8s %10s%n",
                    "Workload", "Result", "TinkerGraph", "RelIQR", "JanusGraph", "RelIQR", "JG/TG");
            System.out.println("-".repeat(92));
            for (int q = 0; q < names.length; q++) {
                long res = tgOps[q].getAsLong();
                double[] tgStat = measureMedianAndRelIqr(tgOps[q]);
                double[] jgStat = measureMedianAndRelIqr(jgOps[q]);
                System.out.printf("JG|%d|%s|%d|%.2f ms|%.1f%%|%.2f ms|%.1f%%|%.2fx%n",
                        flightLimit, names[q], res, tgStat[0], tgStat[1], jgStat[0], jgStat[1],
                        jgStat[0] / Math.max(tgStat[0], 0.001));
                System.out.flush();
            }

            if (compareUnbatchedTbfs) {
                System.setProperty("tinkerpop.tbfs.batched", "false");
                try {
                    // Verify exact per-airport timestamp parity for unbatched tBFS
                    Map<Vertex, Long> jBfsUnb = gj.V().has("Airport", "code", hubCode).tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, t0Ms).next();
                    jg.tx().rollback();
                    Map<String, Long> unbByCode = new HashMap<>();
                    jBfsUnb.forEach((v, ts) -> unbByCode.put(v.value("code").toString(), ts));
                    if (!tByCode.equals(unbByCode)) {
                        throw new IllegalStateException("Unbatched tBFS timestamp mismatch!");
                    }
                    int unbWarm = Math.min(3, WARMUP_ITERS);
                    int unbRuns = Math.min(5, TIMED_ITERS);
                    double[] unbStat = measureMedianAndRelIqr(jgOps[7], unbWarm, unbRuns);
                    double[] batStat = null;
                    System.clearProperty("tinkerpop.tbfs.batched");
                    batStat = measureMedianAndRelIqr(jgOps[7], Math.min(5, WARMUP_ITERS), TIMED_ITERS);
                    System.out.printf("TBFS_ABLATION|%d|batchedMs=%.2f|batchedIQR=%.1f%%|unbatchedMs=%.2f|unbatchedIQR=%.1f%%|speedup=%.2fx%n",
                            flightLimit, batStat[0], batStat[1], unbStat[0], unbStat[1],
                            unbStat[0] / Math.max(batStat[0], 0.001));
                    System.out.flush();
                } finally {
                    System.clearProperty("tinkerpop.tbfs.batched");
                }
            }
        } finally {
            tg.close();
            jg.close();
            if ("cql".equals(backend)) {
                dropCqlKeyspaceOnly(keyspace);
            } else {
                deleteDir(dbDir);
            }
        }
    }

    private static JanusGraph openGraph(String backend, File dbDir, String keyspace) {
        return openGraph(backend, dbDir, keyspace, CQL_HOSTS);
    }

    private static JanusGraph openGraph(String backend, File dbDir, String keyspace, String[] hosts) {
        if ("cql".equals(backend)) {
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
                    .set("cache.db-cache", DB_CACHE)
                    .set("cache.db-cache-size", 0.25);
            if (CQL_RF > 1) {
                b.set("storage.cql.replication-strategy-class", "NetworkTopologyStrategy")
                 .set("storage.cql.replication-strategy-options", new String[]{CQL_DC, String.valueOf(CQL_RF)});
            } else {
                b.set("storage.cql.replication-factor", CQL_RF);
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
        }
        return JanusGraphFactory.build()
                .set("storage.backend", "berkeleyje")
                .set("storage.directory", dbDir.getAbsolutePath())
                .set("cache.db-cache", DB_CACHE)
                .set("cache.db-cache-size", 0.25)
                .open();
    }

    private static com.datastax.oss.driver.api.core.CqlSession buildAdminCqlSession() {
        com.datastax.oss.driver.api.core.config.DriverConfigLoader cfg =
                com.datastax.oss.driver.api.core.config.DriverConfigLoader.programmaticBuilder()
                        .withDuration(com.datastax.oss.driver.api.core.config.DefaultDriverOption.REQUEST_TIMEOUT,
                                java.time.Duration.ofSeconds(30))
                        .withDuration(com.datastax.oss.driver.api.core.config.DefaultDriverOption.CONTROL_CONNECTION_AGREEMENT_TIMEOUT,
                                java.time.Duration.ofSeconds(30))
                        .build();
        // Route DDL through a single coordinator (CQL_HOSTS[0]) per Cassandra best practice to avoid concurrent schema mutation races.
        return com.datastax.oss.driver.api.core.CqlSession.builder()
                .withLocalDatacenter(CQL_DC)
                .withConfigLoader(cfg)
                .addContactPoint(new java.net.InetSocketAddress(CQL_HOSTS[0], CQL_PORT))
                .build();
    }

    private static void waitForSchemaAgreement() {
        try (com.datastax.oss.driver.api.core.CqlSession session = buildAdminCqlSession()) {
            for (int i = 0; i < 60; i++) {
                if (session.checkSchemaAgreement()) return;
                Thread.sleep(250L);
            }
        } catch (Exception ignored) {
        }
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

    private static void dropCqlKeyspaceIfExists(String keyspace) {
        dropCqlKeyspaceOnly(keyspace);
        // On multi-node rings, pre-create the keyspace and JanusGraph's CQL tables inside a single
        // CqlSession routed to one coordinator with 30s DDL timeout, then wait for cluster-wide
        // schema agreement before opening JanusGraph (zero DDL races and zero leaked sessions).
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

    private static double[] measureMedianAndRelIqr(LongSupplier op) {
        return measureMedianAndRelIqr(op, WARMUP_ITERS, TIMED_ITERS);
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

    private static int countSameOriginTimestampTies(Map<String, List<Lifetime.Interval>> routes, Map<String, String> rO) {
        Map<String, Set<Long>> seenByOrigin = new HashMap<>();
        int ties = 0;
        for (Map.Entry<String, List<Lifetime.Interval>> en : routes.entrySet()) {
            String origin = rO.get(en.getKey());
            Set<Long> seen = seenByOrigin.computeIfAbsent(origin, k -> new HashSet<>());
            Lifetime lt = Lifetime.from(en.getValue());
            for (int i = 0; i < lt.getIntervalCount(); i++) {
                if (!seen.add(lt.getStartMillis(i))) {
                    ties++;
                }
            }
        }
        return ties;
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
