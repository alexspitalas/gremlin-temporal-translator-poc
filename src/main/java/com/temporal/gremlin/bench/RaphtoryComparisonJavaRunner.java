package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.Computer;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.PageRank;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.computer.TinkerGraphComputer;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.*;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Fair In-Memory Comparison Harness: T-TinkerPop (TinkerGraph, JVM) vs. Raphtory PersistentGraph (Rust).
 *
 * Exports exact canonical multi-interval edge lists (half-open [start, end) epoch millis) so both engines
 * load the exact same byte-for-byte graph and verify 100% match-count parity on every overlapping workload:
 *   1. Synthetic 500,000 multi-interval edges (k=3 -> 1.5M intervals, 2,000 vertices, unique (src,dst) pairs):
 *        atTime snapshot + window selectivity sweep (0.01%, 0.1%, 1%, 10%, 50%) — Unindexed vs. Cost-Idx.
 *   2. Real-world OpenSky 500,000 consolidated flights (82,999 routes, 8,906 airports):
 *        atTime snapshot, 1% window, 50% window, 1-hop windowed navigation, and 16w Windowed PageRank.
 *
 * Uniform paper protocol: isolated 16 GB JVM, 20 warmup iterations + median of 15 timed runs.
 */
public class RaphtoryComparisonJavaRunner {

    private static final String OPENSKY_CSV = "datasets/flightlist_20190101_20190131.csv";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int WARMUP_ITERS = 20;
    private static final int TIMED_ITERS = 15;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        File outDir = new File(args.length > 0 ? args[0] : "/tmp/tpop_raphtory_bench");
        outDir.mkdirs();

        runSynthetic500k(outDir);
        runOpenSky500k(outDir);
    }

    private static void runSynthetic500k(File outDir) throws Exception {
        final int numVerts = 2_000;
        final int numEdges = 500_000;
        final int k = 3;
        final long baseMs = 1_577_836_800_000L; // 2020-01-01T00:00:00Z
        final long yearMs = 365L * 24L * 3_600_000L;

        System.out.println("==============================================================================================");
        System.out.printf("  DATASET 1: SYNTHETIC %,d MULTI-INTERVAL EDGES (k=%d -> %,d intervals, %,d vertices)%n",
                numEdges, k, numEdges * k, numVerts);
        System.out.println("==============================================================================================");

        Random rnd = new Random(42L);
        int[] srcArr = new int[numEdges];
        int[] dstArr = new int[numEdges];
        Lifetime[] lts = new Lifetime[numEdges];

        File csvFile = new File(outDir, "synth_500k_k3.csv");
        try (BufferedWriter bw = new BufferedWriter(new FileWriter(csvFile), 1 << 18)) {
            bw.write("src,dst,start,end\n");
            for (int i = 0; i < numEdges; i++) {
                int s = i % numVerts;
                int d = (s + 1 + (i / numVerts)) % numVerts;
                srcArr[i] = s;
                dstArr[i] = d;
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
                lts[i] = lt;
                long[] raw = lt.getRawIntervals();
                for (int j = 0; j < raw.length; j += 2) {
                    bw.write(s + "," + d + "," + raw[j] + "," + raw[j + 1] + "\n");
                }
            }
        }

        // Load unindexed and indexed graphs cleanly
        long t0 = System.nanoTime();
        TinkerGraph gUnidx = TinkerGraph.open();
        Vertex[] uV = new Vertex[numVerts];
        for (int i = 0; i < numVerts; i++) uV[i] = gUnidx.addVertex("node");
        for (int i = 0; i < numEdges; i++) {
            Edge e = uV[srcArr[i]].addEdge("event", uV[dstArr[i]]);
            lts[i].attachTo(e);
        }
        double unidxLoadMs = (System.nanoTime() - t0) / 1e6;

        t0 = System.nanoTime();
        TinkerGraph gIdx = TinkerGraph.open();
        gIdx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        Vertex[] iV = new Vertex[numVerts];
        for (int i = 0; i < numVerts; i++) iV[i] = gIdx.addVertex("node");
        for (int i = 0; i < numEdges; i++) {
            Edge e = iV[srcArr[i]].addEdge("event", iV[dstArr[i]]);
            lts[i].attachTo(e);
        }
        double idxLoadMs = (System.nanoTime() - t0) / 1e6;
        System.out.printf(Locale.US, "JAVA_LOAD|synth500k|unidxMs=%.2f|idxMs=%.2f%n", unidxLoadMs, idxLoadMs);

        srcArr = null; dstArr = null; lts = null;
        gcStabilize();

        GraphTraversalSource tu = gUnidx.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);
        GraphTraversalSource tc = gIdx.traversal(); // Default Cost-Idx

        // Query parameters file for exact sharing with Python/Raphtory
        File qFile = new File(outDir, "synth_queries.txt");
        try (PrintWriter pw = new PrintWriter(new FileWriter(qFile))) {
            long tMid = baseMs + yearMs / 2;
            Date dMid = new Date(tMid);
            runJavaPair("S_AtTime",
                    () -> tu.E().atTime(dMid).count().next(),
                    () -> tc.E().atTime(dMid).count().next(),
                    pw, "at," + tMid + "," + tMid);

            double[] sels = {0.0001, 0.001, 0.01, 0.10, 0.50};
            String[] names = {"S_Win_0.01%", "S_Win_0.1%", "S_Win_1%", "S_Win_10%", "S_Win_50%"};
            for (int idx = 0; idx < sels.length; idx++) {
                long span = (long) (yearMs * sels[idx]);
                long qS = baseMs + (yearMs - span) / 2;
                long qE = qS + span;
                Date dS = new Date(qS), dE = new Date(qE);
                runJavaPair(names[idx],
                        () -> tu.E().window(dS, dE).count().next(),
                        () -> tc.E().window(dS, dE).count().next(),
                        pw, "win," + qS + "," + qE);
            }

            // Core T-TinkerPop Allen interval operators on 500K multi-interval edges (k=3)
            long dur1Span = (long) (yearMs * 0.01);
            long dur1S = baseMs + (yearMs - dur1Span) / 2, dur1E = dur1S + dur1Span;
            Lifetime dur1Lt = Lifetime.from(dur1S, dur1E);
            runJavaPair("S_During_1%_ANY",
                    () -> tu.E().temporalDuring(dur1Lt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalDuring(dur1Lt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + dur1S + "," + dur1E);

            long bef25S = baseMs + (long) (yearMs * 0.10), bef25E = bef25S + 3_600_000L;
            Lifetime bef25Lt = Lifetime.from(bef25S, bef25E);
            runJavaPair("S_Before_ANY",
                    () -> tu.E().temporalBefore(bef25Lt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalBefore(bef25Lt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + bef25S + "," + bef25E);
            runJavaPair("S_Before_ALL",
                    () -> tu.E().temporalBefore(bef25Lt).count().next(),
                    () -> tc.E().temporalBefore(bef25Lt).count().next(),
                    pw, "before_all," + bef25S + "," + bef25E);

            long ovS = baseMs + yearMs / 2, ovE = ovS + (long) (yearMs * 0.01);
            Lifetime ovLt = Lifetime.from(ovS, ovE);
            runJavaPair("S_Overlaps_ANY",
                    () -> tu.E().temporalOverlaps(ovLt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalOverlaps(ovLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + ovS + "," + ovE);
        }
        gUnidx.close();
        gIdx.close();
    }

    private static void runOpenSky500k(File outDir) throws Exception {
        final int flightLimit = 500_000;
        System.out.println("\n==============================================================================================");
        System.out.printf("  DATASET 2: OPENSKY %,d CONSOLIDATED FLIGHTS (REAL-WORLD MULTI-INTERVAL ROUTES)%n", flightLimit);
        System.out.println("==============================================================================================");

        Map<String, List<long[]>> routeIntervals = new LinkedHashMap<>();
        Set<String> airports = new LinkedHashSet<>();
        long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;

        try (BufferedReader br = new BufferedReader(new FileReader(OPENSKY_CSV), 1 << 18)) {
            br.readLine();
            String line;
            int loaded = 0;
            while ((line = br.readLine()) != null && loaded < flightLimit) {
                String[] parts = line.split(",", -1);
                if (parts.length < 10) continue;
                String orig = parts[5].trim();
                String dest = parts[6].trim();
                String firstSeen = parts[7].trim();
                String lastSeen = parts[8].trim();
                if (orig.isEmpty() || dest.isEmpty() || firstSeen.isEmpty() || lastSeen.isEmpty()) continue;
                long s = OffsetDateTime.parse(firstSeen, CSV_FMT).toInstant().toEpochMilli();
                long e = OffsetDateTime.parse(lastSeen, CSV_FMT).toInstant().toEpochMilli();
                if (e <= s) e = s + 1_000L;
                if (s < minTs) minTs = s;
                if (e > maxTs) maxTs = e;
                airports.add(orig);
                airports.add(dest);
                routeIntervals.computeIfAbsent(orig + "|" + dest, k -> new ArrayList<>()).add(new long[]{s, e});
                loaded++;
            }
        }

        // Coalesce intervals identically via Lifetime so Java and Raphtory load the EXACT coalesced intervals
        Map<String, Integer> airportId = new HashMap<>(airports.size() * 2);
        int nextAid = 0;
        for (String a : airports) airportId.put(a, nextAid++);

        List<int[]> routePairs = new ArrayList<>(routeIntervals.size());
        List<Lifetime> routeLts = new ArrayList<>(routeIntervals.size());
        long totalCoalesced = 0;
        File csvFile = new File(outDir, "opensky_500k_consol.csv");
        try (BufferedWriter bw = new BufferedWriter(new FileWriter(csvFile), 1 << 18)) {
            bw.write("src,dst,start,end\n");
            for (Map.Entry<String, List<long[]>> en : routeIntervals.entrySet()) {
                String[] od = en.getKey().split("\\|");
                int u = airportId.get(od[0]);
                int v = airportId.get(od[1]);
                List<long[]> rawList = en.getValue();
                List<Lifetime.Interval> ivs = new ArrayList<>(rawList.size());
                for (long[] pair : rawList) ivs.add(new Lifetime.Interval(new Date(pair[0]), new Date(pair[1])));
                Lifetime lt = Lifetime.from(ivs);
                routePairs.add(new int[]{u, v});
                routeLts.add(lt);
                long[] raw = lt.getRawIntervals();
                totalCoalesced += raw.length / 2;
                for (int j = 0; j < raw.length; j += 2) {
                    bw.write(u + "," + v + "," + raw[j] + "," + raw[j + 1] + "\n");
                }
            }
        }
        routeIntervals.clear();
        System.out.printf("OPENSKY_STATS|airports=%d|routes=%d|coalescedIntervals=%d|minTs=%d|maxTs=%d%n",
                airports.size(), routePairs.size(), totalCoalesced, minTs, maxTs);

        long t0 = System.nanoTime();
        TinkerGraph gUnidx = TinkerGraph.open();
        Vertex[] uV = new Vertex[airports.size()];
        for (int i = 0; i < uV.length; i++) uV[i] = gUnidx.addVertex("airport");
        for (int i = 0; i < routePairs.size(); i++) {
            int[] p = routePairs.get(i);
            Edge e = uV[p[0]].addEdge("flight", uV[p[1]]);
            routeLts.get(i).attachTo(e);
        }
        double unidxLoadMs = (System.nanoTime() - t0) / 1e6;

        t0 = System.nanoTime();
        TinkerGraph gIdx = TinkerGraph.open();
        gIdx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        Vertex[] iV = new Vertex[airports.size()];
        for (int i = 0; i < iV.length; i++) iV[i] = gIdx.addVertex("airport");
        for (int i = 0; i < routePairs.size(); i++) {
            int[] p = routePairs.get(i);
            Edge e = iV[p[0]].addEdge("flight", iV[p[1]]);
            routeLts.get(i).attachTo(e);
        }
        double idxLoadMs = (System.nanoTime() - t0) / 1e6;
        System.out.printf(Locale.US, "JAVA_LOAD|opensky500k|unidxMs=%.2f|idxMs=%.2f%n", unidxLoadMs, idxLoadMs);

        routePairs.clear(); routeLts.clear();
        gcStabilize();

        GraphTraversalSource tu = gUnidx.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);
        GraphTraversalSource tc = gIdx.traversal();

        long spanTotal = maxTs - minTs;
        long tMid = minTs + spanTotal / 2;
        long w1S = minTs + (long) (spanTotal * 0.495);
        long w1E = minTs + (long) (spanTotal * 0.505);
        Date dMid = new Date(tMid), dMin = new Date(minTs), dW1S = new Date(w1S), dW1E = new Date(w1E);

        File qFile = new File(outDir, "opensky_queries.txt");
        try (PrintWriter pw = new PrintWriter(new FileWriter(qFile))) {
            runJavaPair("OS_AtTime",
                    () -> tu.E().atTime(dMid).count().next(),
                    () -> tc.E().atTime(dMid).count().next(),
                    pw, "at," + tMid + "," + tMid);
            runJavaPair("OS_Win_1%",
                    () -> tu.E().window(dW1S, dW1E).count().next(),
                    () -> tc.E().window(dW1S, dW1E).count().next(),
                    pw, "win," + w1S + "," + w1E);
            runJavaPair("OS_Win_50%",
                    () -> tu.E().window(dMin, dMid).count().next(),
                    () -> tc.E().window(dMin, dMid).count().next(),
                    pw, "win," + minTs + "," + tMid);
            runJavaPair("OS_Win_Out1Hop",
                    () -> tu.V().window(dMin, dMid).out("flight").count().next(),
                    () -> tc.V().window(dMin, dMid).out("flight").count().next(),
                    pw, "out1hop," + minTs + "," + tMid);

            // Core T-TinkerPop Allen operators on real-world 500K OpenSky multi-interval routes
            long osBefS = minTs + (long) (spanTotal * 0.25), osBefE = osBefS + 3_600_000L;
            Lifetime osBefLt = Lifetime.from(osBefS, osBefE);
            runJavaPair("OS_Before_ANY",
                    () -> tu.E().temporalBefore(osBefLt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalBefore(osBefLt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + osBefS + "," + osBefE);
            runJavaPair("OS_Before_ALL",
                    () -> tu.E().temporalBefore(osBefLt).count().next(),
                    () -> tc.E().temporalBefore(osBefLt).count().next(),
                    pw, "before_all," + osBefS + "," + osBefE);

            Lifetime osDurLt = Lifetime.from(w1S, w1E);
            runJavaPair("OS_During_1%_ANY",
                    () -> tu.E().temporalDuring(osDurLt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalDuring(osDurLt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + w1S + "," + w1E);
            runJavaPair("OS_Overlaps_ANY",
                    () -> tu.E().temporalOverlaps(osDurLt).with(Temporal.ANY).count().next(),
                    () -> tc.E().temporalOverlaps(osDurLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + w1S + "," + w1E);

            // Windowed PageRank (16 workers on TinkerGraphComputer, 20 iterations)
            LongSupplier pr16Op = () -> gUnidx.traversal()
                    .withComputer(Computer.compute(TinkerGraphComputer.class).workers(16))
                    .V().window(dMin, dMid)
                    .pageRank().with(PageRank.times, 20).with(PageRank.propertyName, "pr")
                    .count().next();
            long prCount = pr16Op.getAsLong();
            double[] prStats = measure(pr16Op, 5, 10); // OLAP warmup=5, timed=10 (matching Fig. 6 protocol)
            System.out.printf(Locale.US, "JAVA_OLAP|OS_WindowedPR_16w|matches=%d|medMs=%.2f|relIQR=%.1f%%%n",
                    prCount, prStats[0], prStats[1]);
            pw.printf("OS_WindowedPR_16w,pr,%d,%d,%d%n", minTs, tMid, prCount);
        }
        gUnidx.close();
        gIdx.close();
    }

    private static void runJavaPair(String name, LongSupplier unidxOp, LongSupplier costOp,
                                    PrintWriter pw, String meta) {
        long cU = unidxOp.getAsLong();
        long cC = costOp.getAsLong();
        if (cU != cC) throw new IllegalStateException("Java parity mismatch on " + name + ": " + cU + " vs " + cC);
        double[] uStats = measure(unidxOp, WARMUP_ITERS, TIMED_ITERS);
        double[] cStats = measure(costOp, WARMUP_ITERS, TIMED_ITERS);
        System.out.printf(Locale.US, "JAVA_RES|%-16s|matches=%7d|unidxMs=%8.2f|unidxIQR=%4.1f%%|costMs=%8.2f|costIQR=%4.1f%%%n",
                name, cU, uStats[0], uStats[1], cStats[0], cStats[1]);
        System.out.flush();
        pw.printf("%s,%s,%d%n", name, meta, cU);
    }

    private static double[] measure(LongSupplier op, int warmup, int runs) {
        for (int i = 0; i < warmup; i++) sink = op.getAsLong();
        double[] s = new double[runs];
        for (int i = 0; i < runs; i++) {
            long t0 = System.nanoTime();
            sink = op.getAsLong();
            s[i] = (System.nanoTime() - t0) / 1e6;
        }
        Arrays.sort(s);
        double med = s[runs / 2];
        double iqr = s[(3 * runs) / 4] - s[runs / 4];
        return new double[]{med, med > 1e-6 ? (iqr / med) * 100.0 : 0.0};
    }

    private static void gcStabilize() {
        for (int i = 0; i < 3; i++) {
            System.gc();
            try { Thread.sleep(100L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }
    }
}
