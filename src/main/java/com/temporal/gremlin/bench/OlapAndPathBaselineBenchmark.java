package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.Computer;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalShortestPathVertexProgram;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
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
 * Complementary Benchmarks for the T-TinkerPop Journal Paper:
 *   Part A: Multi-worker OLAP GraphComputer scaling (1, 2, 4, 8, 16 workers) on TinkerGraphComputer
 *           for (i) windowed PageRank via TemporalGraphViewStrategy GraphFilter pushdown and
 *           (ii) distributed BSP TemporalShortestPathVertexProgram (EARLIEST_ARRIVAL).
 *   Part B: Native sequentialPath() vs. vanilla Gremlin sack() baseline for 2-hop time-respecting
 *           journeys on OpenSky single-interval flights (limits 100, 1,000, 10,000), verifying exact parity.
 */
public class OlapAndPathBaselineBenchmark {

    private static final String CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int[] WORKER_COUNTS = {1, 2, 4, 8, 16};
    private static final int[] PATH_LIMITS   = {100, 1_000, 10_000};
    private static volatile Object sink;

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "all";
        if ("all".equals(mode) || "olap".equals(mode)) {
            runOlapScalingBenchmark(500_000);
        }
        if ("all".equals(mode) || "sack".equals(mode)) {
            runSackVsSequentialPathBenchmark(1_114_885);
        }
    }

    private static void runOlapScalingBenchmark(int flightLimit) throws Exception {
        System.out.println("============================================================================================");
        System.out.println("  PART A: MULTI-WORKER OLAP GRAPHCOMPUTER SCALING (TinkerGraphComputer: 1, 2, 4, 8, 16 workers)");
        System.out.println("============================================================================================");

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
        System.out.printf("Loaded %,d flights -> %,d consolidated routes across %,d airports.%n",
                cnt, routes.size(), airports.size());

        final long initialTime = minS;
        long mid = minS + (maxE - minS) / 2;
        Date wStart = new Date(minS), wEnd = new Date(mid);
        Vertex hub = graph.traversal().V().hasLabel("Airport")
                .order().by(__.outE("flight").count(), Order.desc).limit(1).next();
        Object hubId = hub.id();
        String hubCode = hub.value("code").toString();
        System.out.println("Hub source airport: " + hubCode);

        System.out.printf("%n%-10s | %16s %10s | %22s %10s%n",
                "Workers", "Windowed PR (ms)", "Speedup", "temporalShortestPath", "Speedup");
        System.out.println("-".repeat(78));

        double basePrMs = -1.0, baseSpMs = -1.0;
        for (int w : WORKER_COUNTS) {
            GraphTraversalSource gw = graph.traversal().withComputer(Computer.compute().workers(w));
            // Warmup (3 runs each)
            for (int i = 0; i < 3; i++) {
                sink = gw.V().window(wStart, wEnd).pageRank().count().next();
                sink = gw.V(hubId).temporalShortestPath()
                        .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                        .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                        .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                        .count().next();
            }
            gcStabilize();

            double prMs = measureMedianMs(() -> gw.V().window(wStart, wEnd).pageRank().count().next(), 7);
            double spMs = measureMedianMs(() -> gw.V(hubId).temporalShortestPath()
                    .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                    .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                    .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                    .count().next(), 7);

            if (basePrMs < 0) basePrMs = prMs;
            if (baseSpMs < 0) baseSpMs = spMs;

            System.out.printf("OLAP|%2d|%.2f|%.2fx|%.2f|%.2fx%n",
                    w, prMs, basePrMs / prMs, spMs, baseSpMs / spMs);
        }
        graph.close();
    }

    private static void runSackVsSequentialPathBenchmark(int flightLimit) throws Exception {
        System.out.println("\n============================================================================================");
        System.out.println("  PART B: NATIVE sequentialPath() VS. VANILLA GREMLIN sack() (2-HOP JOURNEYS, OPENSKY 1.1M)");
        System.out.println("============================================================================================");

        TinkerGraph graph = TinkerGraph.open();
        Map<String, Vertex> airports = new HashMap<>();
        int cnt = 0;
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
                Vertex u = airports.computeIfAbsent(o, c -> graph.addVertex(T.label, "Airport", "code", c));
                Vertex v = airports.computeIfAbsent(d, c -> graph.addVertex(T.label, "Airport", "code", c));
                Edge edge = u.addEdge("flight", v, "startTime", s, "endTime", e);
                Lifetime.from(s, e).attachTo(edge);
                cnt++;
            }
        }
        GraphTraversalSource g = graph.traversal();
        Vertex hub = g.V().hasLabel("Airport").order().by(__.outE("flight").count(), Order.desc).limit(1).next();
        Object hubId = hub.id();
        String hubCode = hub.value("code").toString();
        long hubOutDeg = g.V(hubId).outE("flight").count().next();
        System.out.printf("Loaded %,d individual flight edges across %,d airports. Source hub: %s (out-degree=%,d).%n",
                cnt, airports.size(), hubCode, hubOutDeg);

        // Verify exact match-count parity between native 2-hop sequentialPath and vanilla Gremlin sack()
        // For single-interval edges with startTime/endTime:
        //   Native: g.V(hub).sequentialPath("flight").sequentialPath("flight").limit(L).path().count()
        //   Vanilla sack(): g.withSack(Long.MIN_VALUE).V(hub)
        //       .outE("flight").as("e1").sack(assign).by("endTime").inV()
        //       .outE("flight").where(P.gte("e1")).by("startTime").by("endTime").inV()
        //       ... or using sack directly:
        //       .outE("flight").filter(e -> start >= sack) ... wait: pure Gremlin bytecode (no lambda):
        //       g.withSack(Long.MIN_VALUE).V(hub)
        //        .repeat(__.outE("flight").as("e").where(P.gte("s")).by("startTime").by(__.sack())
        //                  .sack(assign).by("endTime").inV()).times(2)
        // Simpler standard vanilla Gremlin using as/where with sack:
        //   g.V(hub).outE("flight").as("e1").inV().outE("flight").as("e2")
        //    .where("e2", P.gte("e1")).by("startTime").by("endTime").inV().limit(L).path().count()
        // And general N-hop sack() pattern (the standard Gremlin state-threading pattern without lambdas):
        //   g.withSack(Long.MIN_VALUE).V(hub)
        //    .outE("flight").sack(Operator.assign).by("endTime").inV()
        //    .outE("flight").as("e2").sack().as("prevEnd").select("e2")
        //    .where("e2", P.gte("prevEnd")).by("startTime").by()
        //    .sack(Operator.assign).by("endTime").inV().limit(L).path().count()
        for (int lim : PATH_LIMITS) {
            long nativeCnt = g.V(hubId).sequentialPath("flight").sequentialPath("flight").limit(lim).path().count().next();
            long sackCnt = g.withSack(Long.MIN_VALUE).V(hubId)
                    .outE("flight").sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                    .outE("flight").as("e2").sack().as("prevEnd").select("e2")
                    .where("e2", P.gte("prevEnd")).by("startTime").by()
                    .sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                    .limit(lim).path().count().next();
            long whereCnt = g.V(hubId)
                    .outE("flight").as("e1").inV()
                    .outE("flight").as("e2").where("e2", P.gte("e1")).by("startTime").by("endTime").inV()
                    .limit(lim).path().count().next();
            if (nativeCnt != sackCnt || nativeCnt != whereCnt) {
                throw new IllegalStateException("2-hop parity mismatch at limit=" + lim
                        + ": native=" + nativeCnt + ", sack=" + sackCnt + ", where=" + whereCnt);
            }

            // Warmup (15 iterations)
            for (int w = 0; w < 15; w++) {
                sink = g.V(hubId).sequentialPath("flight").sequentialPath("flight").limit(lim).path().count().next();
                sink = g.withSack(Long.MIN_VALUE).V(hubId)
                        .outE("flight").sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                        .outE("flight").as("e2").sack().as("prevEnd").select("e2")
                        .where("e2", P.gte("prevEnd")).by("startTime").by()
                        .sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                        .limit(lim).path().count().next();
                sink = g.V(hubId)
                        .outE("flight").as("e1").inV()
                        .outE("flight").as("e2").where("e2", P.gte("e1")).by("startTime").by("endTime").inV()
                        .limit(lim).path().count().next();
            }
            gcStabilize();

            double nativeMs = measureMedianMs(() -> g.V(hubId).sequentialPath("flight").sequentialPath("flight").limit(lim).path().count().next(), 25);
            double sackMs   = measureMedianMs(() -> g.withSack(Long.MIN_VALUE).V(hubId)
                    .outE("flight").sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                    .outE("flight").as("e2").sack().as("prevEnd").select("e2")
                    .where("e2", P.gte("prevEnd")).by("startTime").by()
                    .sack(org.apache.tinkerpop.gremlin.process.traversal.Operator.assign).by("endTime").inV()
                    .limit(lim).path().count().next(), 25);
            double whereMs  = measureMedianMs(() -> g.V(hubId)
                    .outE("flight").as("e1").inV()
                    .outE("flight").as("e2").where("e2", P.gte("e1")).by("startTime").by("endTime").inV()
                    .limit(lim).path().count().next(), 25);

            System.out.printf("SACK|limit=%d|paths=%d|native=%.3fms|sack=%.3fms(%.2fx)|where=%.3fms(%.2fx)%n",
                    lim, nativeCnt, nativeMs, sackMs, sackMs / nativeMs, whereMs, whereMs / nativeMs);
        }
        graph.close();
    }

    private static void gcStabilize() {
        System.gc();
        try { Thread.sleep(100L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
    }

    private static double measureMedianMs(LongSupplier op, int iters) {
        double[] samples = new double[iters];
        for (int i = 0; i < iters; i++) {
            long t0 = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }
        Arrays.sort(samples);
        int mid = samples.length / 2;
        return (samples.length % 2 == 1) ? samples[mid] : 0.5 * (samples[mid - 1] + samples[mid]);
    }
}
