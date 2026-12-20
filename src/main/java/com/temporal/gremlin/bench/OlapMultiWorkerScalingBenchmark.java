package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.Computer;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalShortestPathVertexProgram;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Path;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.PageRank;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TemporalPageRank;
import org.apache.tinkerpop.gremlin.structure.Direction;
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
 * Experiment 2: Multi-Worker OLAP Scalability & Correctness Benchmark on TinkerGraphComputer.
 *
 * Evaluates 1, 2, 4, 8, and 16 worker threads (20 warmups + median of 15 timed runs) on
 * 500,000 OpenSky flights consolidated into 82,999 multi-interval route edges across 8,906 airports:
 *   1. Windowed OLAP PageRank (TemporalGraphViewStrategy GraphFilter pushdown, 20 BSP iterations)
 *   2. Distributed BSP temporalShortestPath (TemporalShortestPathVertexProgram, EARLIEST_ARRIVAL, maxDistance=3)
 *   3. Distributed BSP temporalPageRank (TemporalPageRankVertexProgram, 1-day chronological buckets)
 *
 * Correctness verification prior to timing:
 *   - Exact per-vertex score parity (<= 1e-9) between OLAP TemporalPageRankVertexProgram (bucketMillis=0)
 *     and local OLTP TemporalPageRankStep on a 1,000-flight OpenSky slice across 1, 4, and 8 workers.
 *   - Exact reachable-vertex set parity between OLAP temporalShortestPath(maxDistance=3) and a ground-truth
 *     3-hop earliest-arrival BFS on the full 500,000-flight graph.
 *   - Exact cross-worker determinism across 1, 2, 4, 8, and 16 workers for all three workloads.
 */
public class OlapMultiWorkerScalingBenchmark {

    private static final String CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int[] WORKER_COUNTS = {1, 2, 4, 8, 16};
    private static final int WARMUP_ITERS = 20;
    private static final int TIMED_ITERS  = 15;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        final int[] workersToRun = args.length >= 1
                ? new int[]{Integer.parseInt(args[0])}
                : WORKER_COUNTS;
        final boolean singleWorkerFork = args.length >= 1;

        System.out.println("=====================================================================================================");
        System.out.println("  EXPERIMENT 2: MULTI-WORKER OLAP SCALING & CORRECTNESS PARITY (TinkerGraphComputer: "
                + (singleWorkerFork ? "isolated fork w=" + workersToRun[0] : "1..16 workers") + ")");
        System.out.println("=====================================================================================================");

        // Step A: Exact OLTP-vs-OLAP score parity for TemporalPageRankVertexProgram (bucketMillis=0)
        if (!singleWorkerFork || workersToRun[0] == 1) {
            verifyExactTemporalPageRankOlapVsOltp(1_000);
        }

        // Step B: Load 500,000 OpenSky flights -> 82,999 consolidated multi-interval route edges
        LoadedGraph lg = loadOpenSkyConsolidated(500_000);
        TinkerGraph graph = lg.graph;
        System.out.printf("%nLoaded %,d flights -> %,d consolidated routes across %,d airports. Hub=%s%n",
                lg.flightCount, lg.routeCount, lg.airportCount, lg.hubCode);

        final long initialTime = lg.minS;
        final long mid = lg.minS + (lg.maxE - lg.minS) / 2;
        final Date wStart = new Date(lg.minS);
        final Date wEnd   = new Date(mid);
        final Object hubId = lg.hubId;
        final long dayBucketMs = 86_400_000L; // 1-day chronological BSP epochs (~31 supersteps)

        // Step C: Verify TemporalShortestPathVertexProgram(maxDistance=3) vs ground-truth 3-hop OLTP BFS
        Map<Object, Long> oltp3Hop = computeGroundTruth3HopEarliestArrival(graph, hubId, initialTime);
        int verifyW = singleWorkerFork ? workersToRun[0] : 8;
        GraphTraversalSource gVerify = graph.traversal().withComputer(Computer.compute().workers(verifyW));
        List<Path> olapPaths = gVerify.V(hubId).temporalShortestPath()
                .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                .toList();
        Set<Object> olapReached = new HashSet<>();
        for (Path p : olapPaths) {
            Vertex endV = p.get(p.size() - 1);
            olapReached.add(endV.id());
        }
        System.out.printf("[Parity Check] 3-hop temporalShortestPath: OLTP ground-truth reached=%d, OLAP(%dw) reached=%d (paths=%d)%n",
                oltp3Hop.size(), verifyW, olapReached.size(), olapPaths.size());
        if (!oltp3Hop.keySet().equals(olapReached)) {
            Set<Object> onlyOltp = new HashSet<>(oltp3Hop.keySet());
            onlyOltp.removeAll(olapReached);
            Set<Object> onlyOlap = new HashSet<>(olapReached);
            onlyOlap.removeAll(oltp3Hop.keySet());
            throw new IllegalStateException("OLAP vs OLTP 3-hop temporalShortestPath mismatch! onlyOLTP="
                    + onlyOltp.size() + ", onlyOLAP=" + onlyOlap.size());
        }
        System.out.println("[Parity PASS] OLAP TemporalShortestPathVertexProgram matches OLTP 3-hop earliest-arrival BFS 100%!");

        // Verify determinism on Windowed PR, temporalShortestPath, and bucketed OLAP temporalPageRank
        Map<Object, Double> refWinPr = null;
        long refSpCount = -1;
        Map<Object, Double> refOlapTpr = null;

        for (int w : workersToRun) {
            GraphTraversalSource gw = graph.traversal().withComputer(Computer.compute().workers(w));
            // 1. Windowed PR scores
            Map<Object, Double> winPrMap = new HashMap<>();
            gw.V().window(wStart, wEnd).pageRank().with(PageRank.propertyName, "winPr")
                    .project("id", "score").by(T.id).by("winPr")
                    .forEachRemaining(m -> winPrMap.put(m.get("id"), ((Number) m.get("score")).doubleValue()));
            if (refWinPr == null) {
                refWinPr = winPrMap;
            } else {
                assertScoreMapParity("Windowed-PR w=" + w, refWinPr, winPrMap, 1e-9);
            }

            // 2. temporalShortestPath count
            long spCnt = gw.V(hubId).temporalShortestPath()
                    .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                    .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                    .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                    .count().next();
            if (refSpCount < 0) {
                refSpCount = spCnt;
            } else if (refSpCount != spCnt) {
                throw new IllegalStateException("temporalShortestPath count mismatch at w=" + w + ": " + spCnt + " vs " + refSpCount);
            }

            // 3. Bucketed OLAP temporalPageRank scores
            Map<Object, Double> tprMap = new HashMap<>();
            gw.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, 0.85d)
                    .with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true)
                    .with(TemporalPageRank.bucketMillis, dayBucketMs)
                    .with(TemporalPageRank.propertyName, "olapTpr")
                    .project("id", "score").by(T.id).by("olapTpr")
                    .forEachRemaining(m -> tprMap.put(m.get("id"), ((Number) m.get("score")).doubleValue()));
            if (refOlapTpr == null) {
                refOlapTpr = tprMap;
            } else {
                assertScoreMapParity("OLAP-TPR(1d) w=" + w, refOlapTpr, tprMap, 1e-9);
            }
            if (singleWorkerFork) {
                System.out.printf("[Parity w=%d] Windowed-PR=%d vertices (sum=%.9f), ShortestPath=%d paths, OLAP-TPR=%d vertices (sum=%.9f)%n%n",
                        w,
                        winPrMap.size(), winPrMap.values().stream().mapToDouble(Double::doubleValue).sum(),
                        spCnt,
                        tprMap.size(), tprMap.values().stream().mapToDouble(Double::doubleValue).sum());
            }
        }
        if (!singleWorkerFork) {
            System.out.printf("[Parity PASS] Cross-worker determinism (1..16w): Windowed-PR=%d vertices, ShortestPath=%d paths, OLAP-TPR=%d vertices (max score diff <= 1e-9)%n%n",
                    refWinPr.size(), refSpCount, refOlapTpr.size());
        }

        // Promote graph to old-gen once before timed scaling sweep
        System.gc();
        Thread.sleep(100L);

        System.out.printf("%-8s | %15s %8s %7s | %15s %8s %7s | %15s %8s %7s%n",
                "Workers", "WindowPR(ms)", "Spd", "RelIQR", "TempSP(ms)", "Spd", "RelIQR", "OlapTPR(ms)", "Spd", "RelIQR");
        System.out.println("-".repeat(109));

        double baseWinPr = -1, baseSp = -1, baseTpr = -1;
        for (int w : workersToRun) {
            final GraphTraversalSource gw = graph.traversal().withComputer(Computer.compute().workers(w));
            LongSupplier winPrOp = () -> gw.V().window(wStart, wEnd).pageRank().count().next();
            LongSupplier spOp = () -> gw.V(hubId).temporalShortestPath()
                    .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                    .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                    .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                    .count().next();
            LongSupplier tprOp = () -> gw.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, 0.85d)
                    .with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true)
                    .with(TemporalPageRank.bucketMillis, dayBucketMs)
                    .count().next();

            double[] winPrStats = measure20_15(winPrOp);
            double[] spStats    = measure20_15(spOp);
            double[] tprStats   = measure20_15(tprOp);

            if (baseWinPr < 0) {
                baseWinPr = winPrStats[0];
                baseSp    = spStats[0];
                baseTpr   = tprStats[0];
            }
            System.out.printf("OLAP|%2d|%.2f|%.2fx|%.1f%%|%.2f|%.2fx|%.1f%%|%.2f|%.2fx|%.1f%%%n",
                    w,
                    winPrStats[0], baseWinPr / winPrStats[0], winPrStats[1],
                    spStats[0],    baseSp / spStats[0],       spStats[1],
                    tprStats[0],   baseTpr / tprStats[0],     tprStats[1]);
            System.out.flush();
        }
        graph.close();
    }

    private static void verifyExactTemporalPageRankOlapVsOltp(int flightLimit) throws Exception {
        LoadedGraph lg = loadOpenSkyConsolidated(flightLimit);
        TinkerGraph graph = lg.graph;
        try {
            Map<Object, Double> oltpScores = new HashMap<>();
            graph.traversal().V().temporalPageRank()
                    .with(TemporalPageRank.alpha, 0.85d)
                    .with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true)
                    .with(TemporalPageRank.propertyName, "oltpPr")
                    .project("id", "score").by(T.id).by("oltpPr")
                    .forEachRemaining(m -> oltpScores.put(m.get("id"), ((Number) m.get("score")).doubleValue()));

            for (int w : new int[]{1, 4, 8}) {
                Map<Object, Double> olapScores = new HashMap<>();
                graph.traversal().withComputer(Computer.compute().workers(w)).V().temporalPageRank()
                        .with(TemporalPageRank.alpha, 0.85d)
                        .with(TemporalPageRank.beta, 0.5d)
                        .with(TemporalPageRank.normalize, true)
                        .with(TemporalPageRank.bucketMillis, 0L)
                        .with(TemporalPageRank.propertyName, "olapPr")
                        .project("id", "score").by(T.id).by("olapPr")
                        .forEachRemaining(m -> olapScores.put(m.get("id"), ((Number) m.get("score")).doubleValue()));
                assertScoreMapParity("Exact OLAP(bucket=0, w=" + w + ") vs OLTP TPR", oltpScores, olapScores, 1e-9);
            }
            System.out.printf("[Parity PASS] Exact TemporalPageRankVertexProgram (bucketMillis=0, w=1,4,8) matches OLTP TemporalPageRankStep 100%% across %d airports (tol <= 1e-9)!%n",
                    oltpScores.size());
        } finally {
            graph.close();
        }
    }

    private static void assertScoreMapParity(String label, Map<Object, Double> expected, Map<Object, Double> actual, double tol) {
        if (!expected.keySet().equals(actual.keySet())) {
            throw new IllegalStateException(label + " vertex set mismatch: expected=" + expected.size() + ", actual=" + actual.size());
        }
        double maxDiff = 0.0;
        for (Map.Entry<Object, Double> e : expected.entrySet()) {
            double diff = Math.abs(e.getValue() - actual.get(e.getKey()));
            if (diff > maxDiff) maxDiff = diff;
        }
        if (maxDiff > tol) {
            throw new IllegalStateException(String.format("%s score mismatch! maxDiff=%.3e > tol=%.1e", label, maxDiff, tol));
        }
    }

    private static Map<Object, Long> computeGroundTruth3HopEarliestArrival(TinkerGraph graph, Object srcId, long initialTime) {
        Map<Object, Long> best = new HashMap<>();
        best.put(srcId, initialTime);
        Map<Object, Long> frontier = new HashMap<>();
        frontier.put(srcId, initialTime);

        for (int hop = 0; hop < 3; hop++) {
            Map<Object, Long> next = new HashMap<>();
            for (Map.Entry<Object, Long> entry : frontier.entrySet()) {
                Vertex u = graph.vertices(entry.getKey()).next();
                long curTime = entry.getValue();
                Iterator<Edge> it = u.edges(Direction.OUT);
                while (it.hasNext()) {
                    Edge e = it.next();
                    Lifetime lt = Lifetime.getLifetimeFromProperties(e);
                    if (lt == null || lt.isEmpty()) continue;
                    int idx = lt.getFirstIntervalIndexStartingAfter(curTime);
                    if (idx < 0) continue;
                    long arr = lt.getEndMillis(idx);
                    Object vId = e.inVertex().id();
                    Long prevBest = best.get(vId);
                    if (prevBest == null || arr < prevBest) {
                        best.put(vId, arr);
                        Long prevNext = next.get(vId);
                        if (prevNext == null || arr < prevNext) {
                            next.put(vId, arr);
                        }
                    }
                }
            }
            frontier = next;
            if (frontier.isEmpty()) break;
        }
        return best;
    }

    private static double[] measure20_15(LongSupplier op) {
        for (int w = 0; w < WARMUP_ITERS; w++) {
            sink = op.getAsLong();
        }
        double[] samples = new double[TIMED_ITERS];
        for (int i = 0; i < TIMED_ITERS; i++) {
            long s = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - s) / 1_000_000.0;
        }
        Arrays.sort(samples);
        double med = samples[TIMED_ITERS / 2];
        double relIqr = (samples[(3 * TIMED_ITERS) / 4] - samples[TIMED_ITERS / 4]) / Math.max(med, 1e-6) * 100.0;
        return new double[]{med, relIqr};
    }

    private static LoadedGraph loadOpenSkyConsolidated(int flightLimit) throws Exception {
        TinkerGraph graph = TinkerGraph.open();
        Map<String, Vertex> airports = new HashMap<>();
        Map<String, List<Lifetime.Interval>> routes = new LinkedHashMap<>();
        Map<String, String> rO = new HashMap<>(), rD = new HashMap<>();
        int cnt = 0;
        long minS = Long.MAX_VALUE, maxE = Long.MIN_VALUE;

        try (BufferedReader br = new BufferedReader(new FileReader(CSV_PATH))) {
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
                airports.computeIfAbsent(o, c -> graph.addVertex(T.label, "Airport", "code", c));
                airports.computeIfAbsent(d, c -> graph.addVertex(T.label, "Airport", "code", c));
                String key = o + "->" + d;
                routes.computeIfAbsent(key, k -> new ArrayList<>()).add(new Lifetime.Interval(s, e));
                rO.putIfAbsent(key, o);
                rD.putIfAbsent(key, d);
                cnt++;
            }
        }
        for (Map.Entry<String, List<Lifetime.Interval>> en : routes.entrySet()) {
            Edge e = airports.get(rO.get(en.getKey())).addEdge("flight", airports.get(rD.get(en.getKey())));
            Lifetime.from(en.getValue()).attachTo(e);
        }
        Vertex hub = graph.traversal().V().hasLabel("Airport")
                .order().by(__.outE("flight").count(), Order.desc).limit(1).next();
        return new LoadedGraph(graph, cnt, routes.size(), airports.size(), minS, maxE, hub.id(), hub.value("code").toString());
    }

    private static class LoadedGraph {
        final TinkerGraph graph;
        final int flightCount, routeCount, airportCount;
        final long minS, maxE;
        final Object hubId;
        final String hubCode;

        LoadedGraph(TinkerGraph graph, int flightCount, int routeCount, int airportCount,
                    long minS, long maxE, Object hubId, String hubCode) {
            this.graph = graph;
            this.flightCount = flightCount;
            this.routeCount = routeCount;
            this.airportCount = airportCount;
            this.minS = minS;
            this.maxE = maxE;
            this.hubId = hubId;
            this.hubCode = hubCode;
        }
    }
}
