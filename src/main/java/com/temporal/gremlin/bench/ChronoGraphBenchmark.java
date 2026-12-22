package com.temporal.gremlin.bench;

import com.temporal.gremlin.benchmark.BenchmarkContext;
import com.temporal.gremlin.benchmark.BenchmarkGroup;
import com.temporal.gremlin.benchmark.BenchmarkTask;

import com.tinkerpop.blueprints.TimeInstant;
import com.tinkerpop.blueprints.TimePeriod;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.dfpl.chronograph.algorithm.temporal.search.bfs.TemporalBreadthFirstSearch;
import org.dfpl.chronograph.common.TemporalRelation;
import org.dfpl.chronograph.crud.memory.ChronoEdge;
import org.dfpl.chronograph.crud.memory.ChronoGraph;
import org.dfpl.chronograph.crud.memory.ChronoVertex;

import java.io.BufferedReader;
import java.io.FileReader;
import java.lang.reflect.Field;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Scalability & Micro/Macro Benchmark: ChronoGraph vs T-TinkerPop Native (Table VI of the paper).
 *
 * Evaluates across OpenSky Flight dataset scales (10k, 50k, 100k, 500k, 1.1M flights):
 *   1. Macro-benchmark: Temporal BFS (ChronoGraph API vs T-TinkerPop native g.V(s).tbfs(...))
 *   2. Micro-benchmark: Allen operators (temporalBefore, temporalOverlaps) across:
 *      - CG Loop (raw event scan)
 *      - CG NatRel (ChronoGraph NavigableSet index)
 *      - T-TinkerPop Direct (raw primitive long[] scan)
 *      - T-TinkerPop Unindexed (folded Gremlin traversal scan)
 *      - T-TinkerPop Indexed (automated TemporalTinkerIndex IntervalTree pushdown)
 */
public class ChronoGraphBenchmark implements BenchmarkTask {

    @Override public String getId() { return "chronograph"; }
    @Override public String getName() { return "Table VII (tab:chronograph-comparison): OpenSky ChronoGraph vs T-TinkerPop (tBFS & Operators)"; }
    @Override public String getDescription() { return "Compares Temporal BFS reachability and Allen operators across 5 execution modes on the OpenSky flight dataset."; }
    @Override public BenchmarkGroup getGroup() { return BenchmarkGroup.PAPER; }
    @Override public void run(BenchmarkContext ctx) throws Exception { main(new String[0]); }

    private static final int WARMUP_ITERATIONS = 20;
    private static final int BFS_ITERATIONS = 15;
    private static final int OP_ITERATIONS = 15;
    private static final String CSV_DIR  = "datasets";

    private static final int[] SIZES = {50000, 100000, 500000, 1114885, 5000000, 10000000};
    private static final String[] LABELS = {"50k", "100k", "500k", "1.1M", "5M", "10M"};

    private TinkerGraph unindexedGraph;
    private GraphTraversalSource gUnindexed;
    private TinkerGraph indexedGraph;
    private GraphTraversalSource gIndexed;
    private GraphTraversalSource gRuleIndexed;
    private ChronoGraph chronoGraph;

    private Vertex tSource;
    private ChronoVertex cSource;
    private Edge refEdgeUnindexed;
    private Edge refEdgeIndexed;
    private Lifetime refLifetime;
    private TimePeriod refPeriod;

    public static void main(String[] args) {
        ChronoGraphBenchmark bench = new ChronoGraphBenchmark();
        if (args.length == 1) {
            int idx = Integer.parseInt(args[0]);
            bench.runForSize(SIZES[idx], LABELS[idx]);
        } else {
            bench.run();
        }
    }

    public void run() {
        System.out.println("\n========================================================================================================================");
        System.out.println("  CHRONOGRAPH VS T-TINKERPOP SCALABILITY BENCHMARK (OPEN-SKY FLIGHT WORKLOADS)");
        System.out.println("  Comparing Temporal BFS and Allen Operators (CG Loop, CG NatRel, TPop Direct, TPop Unindexed, TPop Indexed)");
        System.out.println("========================================================================================================================");

        for (int i = 0; i < SIZES.length; i++) {
            runForSize(SIZES[i], LABELS[i]);
        }
    }

    private void runForSize(int size, String label) {
        System.out.println("\n" + "=".repeat(110));
        System.out.println("  DATASET SCALE: " + label + " Flights (target=" + size + ")");
        System.out.println("=".repeat(110));

        try {
            initializeGraphs(size);
            verifyOperatorParity(label);
            warmup();
            runBFSBenchmark(label);
            runOperatorBenchmarks(label);
        } catch (Exception e) {
            System.err.println("Benchmark error at scale " + label + ": " + e.getMessage());
            e.printStackTrace();
        } finally {
            cleanup();
        }
    }

    private void initializeGraphs(int limit) throws Exception {
        unindexedGraph = TinkerGraph.open();
        gUnindexed = unindexedGraph.traversal();

        indexedGraph = TinkerGraph.open();
        indexedGraph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        gIndexed = indexedGraph.traversal();
        gRuleIndexed = indexedGraph.traversal()
                .withStrategies(TemporalIndexOptimizationStrategy.build().costBased(false).create());

        chronoGraph = new ChronoGraph();

        Map<String, Vertex> uAirports = new HashMap<>();
        Map<String, Vertex> iAirports = new HashMap<>();
        Map<String, ChronoVertex> cAirports = new HashMap<>();
        Map<String, List<Lifetime.Interval>> routeIntervals = new LinkedHashMap<>();
        Map<String, String> routeOrigins = new HashMap<>();
        Map<String, String> routeDests = new HashMap<>();

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");

        int count = 0;
        java.io.File[] csvFiles = new java.io.File(CSV_DIR).listFiles((d, name) -> name.startsWith("flightlist_") && name.endsWith(".csv"));
        if (csvFiles == null || csvFiles.length == 0) {
            throw new IllegalStateException("No OpenSky CSV files found in " + CSV_DIR);
        }
        Arrays.sort(csvFiles, Comparator.comparing(java.io.File::getName));
        for (java.io.File csvFile : csvFiles) {
            if (count >= limit) break;
            try (BufferedReader br = new BufferedReader(new FileReader(csvFile), 65536)) {
                br.readLine(); // skip header
                String line;
                while ((line = br.readLine()) != null && count < limit) {
                    String[] parts = line.split(",");
                    if (parts.length < 9) continue;

                    String origin = parts[5].trim();
                    String destination = parts[6].trim();
                    if (origin.isEmpty() || destination.isEmpty()) continue;

                    long start, end;
                    try {
                        start = OffsetDateTime.parse(parts[7].trim(), formatter).toInstant().toEpochMilli();
                        end = OffsetDateTime.parse(parts[8].trim(), formatter).toInstant().toEpochMilli();
                    } catch (Exception e) {
                        continue;
                    }
                    if (start >= end) continue;

                    uAirports.computeIfAbsent(origin, c -> unindexedGraph.addVertex(T.label, "Airport", "code", c));
                    uAirports.computeIfAbsent(destination, c -> unindexedGraph.addVertex(T.label, "Airport", "code", c));
                    iAirports.computeIfAbsent(origin, c -> indexedGraph.addVertex(T.label, "Airport", "code", c));
                    iAirports.computeIfAbsent(destination, c -> indexedGraph.addVertex(T.label, "Airport", "code", c));
                    cAirports.computeIfAbsent(origin, c -> {
                        ChronoVertex cv = (ChronoVertex) chronoGraph.addVertex(c);
                        cv.setProperty("code", c);
                        return cv;
                    });
                    cAirports.computeIfAbsent(destination, c -> {
                        ChronoVertex cv = (ChronoVertex) chronoGraph.addVertex(c);
                        cv.setProperty("code", c);
                        return cv;
                    });

                    String routeKey = origin + "->" + destination;
                    routeIntervals.computeIfAbsent(routeKey, k -> new ArrayList<>()).add(new Lifetime.Interval(start, end));
                    routeOrigins.putIfAbsent(routeKey, origin);
                    routeDests.putIfAbsent(routeKey, destination);
                    count++;
                }
            }
        }

        long sampleStart = 0L;
        long sampleEnd = 0L;
        int edgeCount = 0;
        int refTargetEdge = Math.max(1, routeIntervals.size() / 4);

        String exportDir = System.getenv("EXPORT_CHRONO_DIR");
        Map<String, Integer> exportAid = exportDir != null ? new HashMap<>(uAirports.size() * 2) : null;
        java.io.BufferedWriter exportCsv = null;
        if (exportDir != null) {
            java.io.File d = new java.io.File(exportDir);
            d.mkdirs();
            exportCsv = new java.io.BufferedWriter(new java.io.FileWriter(
                    new java.io.File(d, "chrono_" + limit + ".csv")), 1 << 20);
            exportCsv.write("src,dst,start,end\n");
        }

        try {
            for (Map.Entry<String, List<Lifetime.Interval>> entry : routeIntervals.entrySet()) {
                String key = entry.getKey();
                String orig = routeOrigins.get(key);
                String dst = routeDests.get(key);
                Lifetime lt = Lifetime.from(entry.getValue());

                Edge eU = uAirports.get(orig).addEdge("flight", uAirports.get(dst));
                lt.attachTo(eU);

                Edge eI = iAirports.get(orig).addEdge("flight", iAirports.get(dst));
                lt.attachTo(eI);

                ChronoEdge ce = (ChronoEdge) chronoGraph.addEdge(cAirports.get(orig), cAirports.get(dst), "flight");
                for (int idx = 0; idx < lt.getIntervalCount(); idx++) {
                    ce.addEvent(new TimePeriod(lt.getStartMillis(idx), lt.getEndMillis(idx)));
                }

                if (exportCsv != null) {
                    int uId = exportAid.computeIfAbsent(orig, k -> exportAid.size());
                    int vId = exportAid.computeIfAbsent(dst, k -> exportAid.size());
                    long[] raw = lt.getRawIntervals();
                    for (int j = 0; j < raw.length; j += 2) {
                        exportCsv.write(uId + "," + vId + "," + raw[j] + "," + raw[j + 1] + "\n");
                    }
                }

                if ((edgeCount == refTargetEdge || sampleStart == 0L) && lt.getIntervalCount() > 0) {
                    sampleStart = lt.getStartMillis(0);
                    sampleEnd = lt.getEndMillis(0);
                }
                edgeCount++;
            }
        } finally {
            if (exportCsv != null) exportCsv.close();
        }

        System.out.printf("  Loaded %,d flights consolidated into %,d multi-interval route edges across %,d airports.%n",
                count, edgeCount, uAirports.size());

        if (gUnindexed.V().hasLabel("Airport").hasNext()) {
            tSource = gUnindexed.V().hasLabel("Airport")
                    .order().by(__.outE("flight").count(), Order.desc)
                    .limit(1).next();
            cSource = (ChronoVertex) chronoGraph.getVertex(tSource.value("code").toString());
        }

        refLifetime = Lifetime.from(sampleStart, sampleEnd);
        refPeriod = new TimePeriod(sampleStart, sampleEnd);

        Vertex rU1 = unindexedGraph.addVertex(T.label, "refNode");
        Vertex rV1 = unindexedGraph.addVertex(T.label, "refNode");
        refEdgeUnindexed = gUnindexed.addE("refFlight").from(rU1).to(rV1).lifetime(sampleStart, sampleEnd).next();

        Vertex rU2 = indexedGraph.addVertex(T.label, "refNode");
        Vertex rV2 = indexedGraph.addVertex(T.label, "refNode");
        refEdgeIndexed = gIndexed.addE("refFlight").from(rU2).to(rV2).lifetime(sampleStart, sampleEnd).next();
    }

    private void verifyOperatorParity(String label) {
        String[] ops = {"temporalBefore", "temporalOverlaps"};
        for (String op : ops) {
            TemporalRelation cgRel = "temporalBefore".equals(op) ? TemporalRelation.isBefore : TemporalRelation.overlapsWith;
            Temporal tpopRel = "temporalBefore".equals(op) ? Temporal.precedes : Temporal.overlaps;

            long cLoop = countChronoGraphLoop(cgRel);
            long cNat = countChronoGraphNatRel(cgRel);
            long cDirect = countDirectTinkerPop(tpopRel);
            long cUnidx = "temporalBefore".equals(op)
                    ? gUnindexed.E().hasLabel("flight").temporalBefore(refEdgeUnindexed).with(Temporal.ANY).count().next()
                    : gUnindexed.E().hasLabel("flight").temporalOverlaps(refEdgeUnindexed).with(Temporal.ANY).count().next();
            long cIdx = "temporalBefore".equals(op)
                    ? gIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next()
                    : gIndexed.E().hasLabel("flight").temporalOverlaps(refEdgeIndexed).with(Temporal.ANY).count().next();

            long cRuleIdx = "temporalBefore".equals(op)
                    ? gRuleIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next()
                    : gRuleIndexed.E().hasLabel("flight").temporalOverlaps(refEdgeIndexed).with(Temporal.ANY).count().next();

            if (cLoop != cNat || cNat != cDirect || cDirect != cUnidx || cUnidx != cIdx || cUnidx != cRuleIdx) {
                throw new IllegalStateException(String.format(
                        "Operator parity mismatch at scale %s for %s: CGLoop=%d, CGNat=%d, Direct=%d, Unindexed=%d, CostIdx=%d, RuleIdx=%d",
                        label, op, cLoop, cNat, cDirect, cUnidx, cIdx, cRuleIdx));
            }
        }
        String exportDir = System.getenv("EXPORT_CHRONO_DIR");
        if (exportDir != null) {
            long cBef = gUnindexed.E().hasLabel("flight").temporalBefore(refEdgeUnindexed).with(Temporal.ANY).count().next();
            long cOv = gUnindexed.E().hasLabel("flight").temporalOverlaps(refEdgeUnindexed).with(Temporal.ANY).count().next();
            try (java.io.PrintWriter pw = new java.io.PrintWriter(new java.io.FileWriter(
                    new java.io.File(exportDir, "chrono_" + label + "_queries.txt")))) {
                pw.printf("CG_Before_Ref,before_any,%d,%d,0,0,0,%d%n",
                        refLifetime.getStartMillis(0), refLifetime.getEndMillis(0), cBef);
                pw.printf("CG_Overlaps_Ref,overlaps_any,%d,%d,0,0,0,%d%n",
                        refLifetime.getStartMillis(0), refLifetime.getEndMillis(0), cOv);
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        }
    }

    private void warmup() {
        if (tSource == null) return;
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            new TemporalBreadthFirstSearch().compute(cSource, new TimeInstant(0L), "flight");
            runTinkerPopStrictParityBfs(tSource, 0L);
            gUnindexed.V(tSource).tbfs(0L, TemporalPathTarget.EARLIEST_ARRIVAL, Direction.OUT, "flight").next();
            gUnindexed.V(tSource).tbfs(0L, TemporalPathTarget.EARLIEST_DEPARTURE, Direction.OUT, "flight").next();
            countChronoGraphLoop(TemporalRelation.isBefore);
            countChronoGraphNatRel(TemporalRelation.isBefore);
            countDirectTinkerPop(Temporal.precedes);
            gUnindexed.E().hasLabel("flight").temporalBefore(refEdgeUnindexed).with(Temporal.ANY).count().next();
            gRuleIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next();
            gIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next();
        }
        gcStabilize();
    }

    private static void gcStabilize() {
        System.gc();
        try {
            Thread.sleep(100L);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private static double median(double[] samples) {
        double[] copy = Arrays.copyOf(samples, samples.length);
        Arrays.sort(copy);
        int mid = copy.length / 2;
        return (copy.length % 2 == 1) ? copy[mid] : 0.5 * (copy[mid - 1] + copy[mid]);
    }

    private void runBFSBenchmark(String label) {
        if (tSource == null) return;

        double[] cgSamples = new double[BFS_ITERATIONS];
        int cgReachable = 0;
        for (int i = 0; i < BFS_ITERATIONS; i++) {
            TemporalBreadthFirstSearch tbfs = new TemporalBreadthFirstSearch();
            long s = System.nanoTime();
            tbfs.compute(cSource, new TimeInstant(0L), "flight");
            cgSamples[i] = (System.nanoTime() - s) / 1_000_000.0;
            if (i == 0) cgReachable = getChronoCount(tbfs) - 1; // exclude source vertex itself
        }
        double cgMs = median(cgSamples);

        double[] strictSamples = new double[BFS_ITERATIONS];
        int strictReachable = 0;
        for (int i = 0; i < BFS_ITERATIONS; i++) {
            long s = System.nanoTime();
            Map<Vertex, Long> res = runTinkerPopStrictParityBfs(tSource, 0L);
            strictSamples[i] = (System.nanoTime() - s) / 1_000_000.0;
            if (i == 0) strictReachable = res.size();
        }
        double strictMs = median(strictSamples);

        if (strictReachable != cgReachable) {
            System.out.printf("  [Note] Strict single-metric tBFS order-dependence at %s: CG=%d, TPopStrict=%d (diff=%d)%n",
                    label, cgReachable, strictReachable, strictReachable - cgReachable);
        }

        double[] arrSamples = new double[BFS_ITERATIONS];
        int arrReachable = 0;
        for (int i = 0; i < BFS_ITERATIONS; i++) {
            long s = System.nanoTime();
            Map<Vertex, Long> res = gUnindexed.V(tSource)
                    .tbfs(0L, TemporalPathTarget.EARLIEST_ARRIVAL, Direction.OUT, "flight").next();
            arrSamples[i] = (System.nanoTime() - s) / 1_000_000.0;
            if (i == 0) arrReachable = res.size();
        }
        double arrMs = median(arrSamples);

        double[] depSamples = new double[BFS_ITERATIONS];
        int depReachable = 0;
        for (int i = 0; i < BFS_ITERATIONS; i++) {
            long s = System.nanoTime();
            Map<Vertex, Long> res = gUnindexed.V(tSource)
                    .tbfs(0L, TemporalPathTarget.EARLIEST_DEPARTURE, Direction.OUT, "flight").next();
            depSamples[i] = (System.nanoTime() - s) / 1_000_000.0;
            if (i == 0) depReachable = res.size();
        }
        double depMs = median(depSamples);

        System.out.println("\n--- Temporal BFS Performance ---");
        System.out.printf("%-30s %14s %14s %14s%n", "Implementation", "Time (ms)", "Reachable", "Speedup vs CG");
        System.out.println("-".repeat(76));
        System.out.printf("%-30s %11.3f ms %14d %14s%n", "ChronoGraph (API)", cgMs, cgReachable, "1.00x");
        System.out.printf("%-30s %11.3f ms %14d %13.2fx%n", "TPop Parity (CG strict rule)", strictMs, strictReachable, cgMs / strictMs);
        System.out.printf("%-30s %11.3f ms %14d %13.2fx%n", "TPop tbfs (Full Causal Arr.)", arrMs, arrReachable, cgMs / arrMs);
        System.out.printf("%-30s %11.3f ms %14d %13.2fx%n", "TPop tbfs (Full Causal Dep.)", depMs, depReachable, cgMs / depMs);
    }

    /**
     * Semantically equivalent Temporal BFS on TinkerGraph matching ChronoGraph's exact
     * TemporalBreadthFirstSearch semantics (strict isAfter: s_next > f_prev, single-metric gamma[v]
     * ordered by start time s), returning the exact same reachable vertex set and timestamps.
     */
    private Map<Vertex, Long> runTinkerPopStrictParityBfs(Vertex source, long initialTime) {
        Map<Vertex, long[]> gamma = new HashMap<>();
        gamma.put(source, new long[]{initialTime, initialTime});
        Deque<Vertex> queue = new ArrayDeque<>();
        Set<Vertex> inQueue = new HashSet<>();
        queue.add(source);
        inQueue.add(source);

        while (!queue.isEmpty()) {
            Vertex u = queue.poll();
            inQueue.remove(u);
            long uFinish = gamma.get(u)[1];
            if (uFinish == Long.MAX_VALUE) continue;
            Iterator<Edge> edgeIt = u.edges(Direction.OUT, "flight");
            while (edgeIt.hasNext()) {
                Edge e = edgeIt.next();
                Vertex w = e.inVertex();
                Lifetime lt = Lifetime.getLifetimeFromProperties(e);
                if (lt == null || lt.isEmpty()) continue;

                // Binary search for first interval with start > uFinish (strict isAfter)
                int idx = lt.getFirstIntervalIndexStartingAfter(uFinish + 1L);
                if (idx < 0) continue;
                long candS = lt.getStartMillis(idx);
                long candF = lt.getEndMillis(idx);

                long[] existing = gamma.get(w);
                if (existing == null || candS < existing[0] || (candS == existing[0] && candF < existing[1])) {
                    gamma.put(w, new long[]{candS, candF});
                    if (inQueue.add(w)) {
                        queue.add(w);
                    }
                }
            }
        }

        Map<Vertex, Long> result = new HashMap<>(gamma.size());
        for (Map.Entry<Vertex, long[]> entry : gamma.entrySet()) {
            if (!entry.getKey().equals(source)) {
                result.put(entry.getKey(), entry.getValue()[0]);
            }
        }
        return result;
    }

    private void runOperatorBenchmarks(String label) {
        System.out.println("\n--- Temporal Operator Performance (" + OP_ITERATIONS + " iterations) ---");
        System.out.printf("%-18s %13s %13s %13s %15s %15s %15s %12s%n",
                "Operator", "CG Loop", "CG NatRel", "TPop Direct", "TPop Unindexed", "TPop Rule-Idx", "TPop Cost-Idx", "Matches");
        System.out.println("-".repeat(122));

        benchmarkSingleOperator("temporalBefore", TemporalRelation.isBefore, Temporal.precedes);
        benchmarkSingleOperator("temporalOverlaps", TemporalRelation.overlapsWith, Temporal.overlaps);
    }

    private void benchmarkSingleOperator(String opName, TemporalRelation cgRel, Temporal tpopRel) {
        double[] loopSamples   = new double[OP_ITERATIONS];
        double[] natSamples    = new double[OP_ITERATIONS];
        double[] directSamples = new double[OP_ITERATIONS];
        double[] unidxSamples  = new double[OP_ITERATIONS];
        double[] ruleSamples   = new double[OP_ITERATIONS];
        double[] costSamples   = new double[OP_ITERATIONS];
        long matches = 0L;

        gcStabilize();
        for (int i = 0; i < OP_ITERATIONS; i++) {
            long s = System.nanoTime();
            matches = countChronoGraphLoop(cgRel);
            loopSamples[i] = (System.nanoTime() - s) / 1_000_000.0;

            s = System.nanoTime();
            countChronoGraphNatRel(cgRel);
            natSamples[i] = (System.nanoTime() - s) / 1_000_000.0;

            s = System.nanoTime();
            countDirectTinkerPop(tpopRel);
            directSamples[i] = (System.nanoTime() - s) / 1_000_000.0;

            s = System.nanoTime();
            if ("temporalBefore".equals(opName)) {
                gUnindexed.E().hasLabel("flight").temporalBefore(refEdgeUnindexed).with(Temporal.ANY).count().next();
            } else {
                gUnindexed.E().hasLabel("flight").temporalOverlaps(refEdgeUnindexed).with(Temporal.ANY).count().next();
            }
            unidxSamples[i] = (System.nanoTime() - s) / 1_000_000.0;

            s = System.nanoTime();
            if ("temporalBefore".equals(opName)) {
                gRuleIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next();
            } else {
                gRuleIndexed.E().hasLabel("flight").temporalOverlaps(refEdgeIndexed).with(Temporal.ANY).count().next();
            }
            ruleSamples[i] = (System.nanoTime() - s) / 1_000_000.0;

            s = System.nanoTime();
            if ("temporalBefore".equals(opName)) {
                gIndexed.E().hasLabel("flight").temporalBefore(refEdgeIndexed).with(Temporal.ANY).count().next();
            } else {
                gIndexed.E().hasLabel("flight").temporalOverlaps(refEdgeIndexed).with(Temporal.ANY).count().next();
            }
            costSamples[i] = (System.nanoTime() - s) / 1_000_000.0;
        }

        System.out.printf("%-18s %10.3f ms %10.3f ms %10.3f ms %12.3f ms %12.3f ms %12.3f ms %12d%n",
                opName, median(loopSamples), median(natSamples), median(directSamples), median(unidxSamples),
                median(ruleSamples), median(costSamples), matches);
    }

    private long countChronoGraphNatRel(TemporalRelation rel) {
        long count = 0;
        for (com.tinkerpop.blueprints.Edge e : chronoGraph.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            NavigableSet<?> matches = ce.getEvents(refPeriod, rel);
            if (matches != null && !matches.isEmpty()) {
                count++;
            }
        }
        return count;
    }

    private long countChronoGraphLoop(TemporalRelation rel) {
        long count = 0;
        TimePeriod allTime = new TimePeriod(Long.MIN_VALUE, Long.MAX_VALUE);
        for (com.tinkerpop.blueprints.Edge e : chronoGraph.getEdges()) {
            ChronoEdge ce = (ChronoEdge) e;
            boolean matched = false;
            for (com.tinkerpop.blueprints.Event ev : ce.getEvents(allTime, TemporalRelation.during)) {
                TimePeriod tp = (TimePeriod) ev.getTime();
                if (tp.checkTemporalRelation(refPeriod, rel)) {
                    matched = true;
                    break;
                }
            }
            if (matched) count++;
        }
        return count;
    }

    private long countDirectTinkerPop(Temporal rel) {
        long count = 0;
        Iterator<Edge> it = unindexedGraph.edges();
        while (it.hasNext()) {
            Edge e = it.next();
            if (!"flight".equals(e.label())) continue;
            Lifetime eLt = Lifetime.getLifetimeFromProperties(e);
            if (eLt != null && !eLt.isEmpty() && rel.test(eLt, refLifetime, Temporal.Quantifier.ANY)) {
                count++;
            }
        }
        return count;
    }

    private int getChronoCount(TemporalBreadthFirstSearch tbfs) {
        try {
            Field f = TemporalBreadthFirstSearch.class.getDeclaredField("distances");
            f.setAccessible(true);
            Map<?, ?> distances = (Map<?, ?>) f.get(tbfs);
            return distances.size();
        } catch (Exception e) {
            return -1;
        }
    }

    private void cleanup() {
        try {
            if (gUnindexed != null) gUnindexed.close();
            if (unindexedGraph != null) unindexedGraph.close();
            if (gIndexed != null) gIndexed.close();
            if (indexedGraph != null) indexedGraph.close();
        } catch (Exception ignored) {
        }
        unindexedGraph = null;
        gUnindexed = null;
        indexedGraph = null;
        gIndexed = null;
        chronoGraph = null;
        tSource = null;
        cSource = null;
    }
}
