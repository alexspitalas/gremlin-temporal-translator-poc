package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.*;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Fair In-Memory Comparison Harness: T-TinkerPop (TinkerGraph, JVM) vs. Native Rust Raphtory (PersistentGraph).
 *
 * Exports canonical coalesced multi-interval edge lists (half-open [start, end) epoch millis) and exact query
 * specifications so both engines load the exact same byte-for-byte graph and verify 100% match-count parity.
 *
 * Modes (each run in an isolated JVM so OS Peak RSS VmHWM and GC behavior are measured cleanly):
 *   synth500k-unidx  | synth500k-idx   (500,000 synthetic multi-interval edges, k=3 -> 1.5M intervals)
 *   opensky5m-unidx  | opensky5m-idx   (5,000,000 OpenSky flights consolidated into multi-interval routes)
 *   opensky10m-unidx | opensky10m-idx  (10,000,000 OpenSky flights consolidated into multi-interval routes)
 *
 * Evaluates strictly core temporal view & interval primitives (no trailing static Gremlin / no static PageRank):
 *   - Pure atTime(t) and window(s, e) selectivity sweeps
 *   - Core Allen operators: Before (ANY), Before (ALL), During 1% (ANY), Overlaps (ANY)
 *   - Bulk load latency (ms) and OS Peak RSS (VmHWM MB)
 */
public class RaphtoryComparisonJavaRunner {

    private static final String CSV_DIR = "datasets";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");
    private static final int WARMUP_ITERS = 20;
    private static final int TIMED_ITERS = 15;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String mode = args.length > 0 ? args[0].toLowerCase(Locale.ROOT) : "synth500k-unidx";
        File outDir = new File(args.length > 1 ? args[1] : "/tmp/tpop_raphtory_bench");
        outDir.mkdirs();

        boolean indexed = mode.endsWith("-idx");
        if (mode.startsWith("synth500k")) {
            runSynthetic500k(outDir, indexed);
        } else if (mode.startsWith("opensky5m")) {
            runOpenSky(outDir, 5_000_000, "opensky5m", indexed);
        } else if (mode.startsWith("opensky10m")) {
            runOpenSky(outDir, 10_000_000, "opensky10m", indexed);
        } else {
            throw new IllegalArgumentException("Unknown mode: " + mode);
        }
    }

    private static void runSynthetic500k(File outDir, boolean indexed) throws Exception {
        final int numVerts = 2_000;
        final int numEdges = 500_000;
        final int k = 3;
        final long baseMs = 1_577_836_800_000L; // 2020-01-01T00:00:00Z
        final long yearMs = 365L * 24L * 3_600_000L;
        final String tag = indexed ? "synth500k-idx" : "synth500k-unidx";

        System.out.printf("=== %s (%,d edges, k=%d -> %,d intervals, %,d vertices) ===%n",
                tag, numEdges, k, numEdges * k, numVerts);

        File csvFile = new File(outDir, "synth_500k_k3.csv");
        boolean writeCsv = !csvFile.exists();

        Random rnd = new Random(42L);
        int[] srcArr = new int[numEdges];
        int[] dstArr = new int[numEdges];
        Lifetime[] lts = new Lifetime[numEdges];

        BufferedWriter bw = writeCsv ? new BufferedWriter(new FileWriter(csvFile), 1 << 18) : null;
        try {
            if (bw != null) bw.write("src,dst,start,end\n");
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
                if (bw != null) {
                    long[] raw = lt.getRawIntervals();
                    for (int j = 0; j < raw.length; j += 2) {
                        bw.write(s + "," + d + "," + raw[j] + "," + raw[j + 1] + "\n");
                    }
                }
            }
        } finally {
            if (bw != null) bw.close();
        }

        long t0 = System.nanoTime();
        TinkerGraph graph = TinkerGraph.open();
        if (indexed) {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        }
        Vertex[] verts = new Vertex[numVerts];
        for (int i = 0; i < numVerts; i++) verts[i] = graph.addVertex("node");
        for (int i = 0; i < numEdges; i++) {
            Edge e = verts[srcArr[i]].addEdge("event", verts[dstArr[i]]);
            lts[i].attachTo(e);
        }
        double loadMs = (System.nanoTime() - t0) / 1e6;

        srcArr = null; dstArr = null; lts = null; verts = null;
        gcStabilize();
        double heapMb = usedHeapMb();
        double rssMb = readVmHwmMb();
        System.out.printf(Locale.US, "JAVA_LOAD|%s|edges=%d|intervals=%d|loadMs=%.2f|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, numEdges, numEdges * k, loadMs, heapMb, rssMb);

        GraphTraversalSource g = indexed
                ? graph.traversal()
                : graph.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);

        File qFile = new File(outDir, "synth_500k_queries.txt");
        PrintWriter pw = !indexed ? new PrintWriter(new FileWriter(qFile)) : null;
        try {
            long tMid = baseMs + yearMs / 2;
            Date dMid = new Date(tMid);
            runSingle(tag, "S_AtTime", () -> g.E().atTime(dMid).count().next(), pw, "at," + tMid + "," + tMid);

            double[] sels = {0.0001, 0.001, 0.01, 0.10, 0.50};
            String[] names = {"S_Win_0.01%", "S_Win_0.1%", "S_Win_1%", "S_Win_10%", "S_Win_50%"};
            for (int idx = 0; idx < sels.length; idx++) {
                long span = (long) (yearMs * sels[idx]);
                long qS = baseMs + (yearMs - span) / 2;
                long qE = qS + span;
                Date dS = new Date(qS), dE = new Date(qE);
                runSingle(tag, names[idx], () -> g.E().window(dS, dE).count().next(), pw, "win," + qS + "," + qE);
            }

            long dur1Span = (long) (yearMs * 0.01);
            long dur1S = baseMs + (yearMs - dur1Span) / 2, dur1E = dur1S + dur1Span;
            Lifetime dur1Lt = Lifetime.from(dur1S, dur1E);
            runSingle(tag, "S_During_1%_ANY", () -> g.E().temporalDuring(dur1Lt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + dur1S + "," + dur1E);

            long befS = baseMs + (long) (yearMs * 0.10), befE = befS + 3_600_000L;
            Lifetime befLt = Lifetime.from(befS, befE);
            runSingle(tag, "S_Before_ANY", () -> g.E().temporalBefore(befLt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + befS + "," + befE);
            runSingle(tag, "S_Before_ALL", () -> g.E().temporalBefore(befLt).count().next(),
                    pw, "before_all," + befS + "," + befE);

            long ovS = baseMs + yearMs / 2, ovE = ovS + (long) (yearMs * 0.01);
            Lifetime ovLt = Lifetime.from(ovS, ovE);
            runSingle(tag, "S_Overlaps_ANY", () -> g.E().temporalOverlaps(ovLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + ovS + "," + ovE);
        } finally {
            if (pw != null) pw.close();
        }
        System.out.printf(Locale.US, "JAVA_RSS_FINAL|%s|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, usedHeapMb(), readVmHwmMb());
        graph.close();
    }

    private static void runOpenSky(File outDir, int flightLimit, String datasetName, boolean indexed) throws Exception {
        final String tag = datasetName + (indexed ? "-idx" : "-unidx");
        System.out.printf("=== %s (%,d consolidated OpenSky flights) ===%n", tag, flightLimit);

        File csvFile = new File(outDir, datasetName + "_consol.csv");
        File metaFile = new File(outDir, datasetName + "_meta.txt");

        List<int[]> routePairs;
        List<Lifetime> routeLts;
        int numAirports;
        long totalCoalesced;
        long minTs;
        long maxTs;

        if (csvFile.exists() && metaFile.exists()) {
            // Fast reload from canonical exported CSV so idx run does not re-parse raw flightlist_*.csv
            Properties props = new Properties();
            try (FileReader fr = new FileReader(metaFile)) { props.load(fr); }
            numAirports = Integer.parseInt(props.getProperty("airports"));
            minTs = Long.parseLong(props.getProperty("minTs"));
            maxTs = Long.parseLong(props.getProperty("maxTs"));
            routePairs = new ArrayList<>();
            routeLts = new ArrayList<>();
            totalCoalesced = 0;

            int curU = -1, curV = -1;
            List<Lifetime.Interval> curIvs = new ArrayList<>();
            try (BufferedReader br = new BufferedReader(new FileReader(csvFile), 1 << 20)) {
                br.readLine(); // header
                String line;
                while ((line = br.readLine()) != null) {
                    int c1 = line.indexOf(',');
                    int c2 = line.indexOf(',', c1 + 1);
                    int c3 = line.indexOf(',', c2 + 1);
                    int u = Integer.parseInt(line.substring(0, c1));
                    int v = Integer.parseInt(line.substring(c1 + 1, c2));
                    long s = Long.parseLong(line.substring(c2 + 1, c3));
                    long e = Long.parseLong(line.substring(c3 + 1));
                    if (u != curU || v != curV) {
                        if (!curIvs.isEmpty()) {
                            routePairs.add(new int[]{curU, curV});
                            routeLts.add(Lifetime.from(curIvs));
                            curIvs.clear();
                        }
                        curU = u;
                        curV = v;
                    }
                    curIvs.add(new Lifetime.Interval(s, e));
                    totalCoalesced++;
                }
            }
            if (!curIvs.isEmpty()) {
                routePairs.add(new int[]{curU, curV});
                routeLts.add(Lifetime.from(curIvs));
            }
        } else {
            // Canonical multi-month loader matching ChronoGraphBenchmark.java
            File[] csvFiles = new File(CSV_DIR).listFiles((d, name) -> name.startsWith("flightlist_") && name.endsWith(".csv"));
            if (csvFiles == null || csvFiles.length == 0) {
                throw new IllegalStateException("No OpenSky flightlist_*.csv files found in " + CSV_DIR);
            }
            Arrays.sort(csvFiles, Comparator.comparing(File::getName));

            Map<String, List<Lifetime.Interval>> routeIntervals = new LinkedHashMap<>(256_000);
            Map<String, Integer> airportId = new HashMap<>(16_384);
            minTs = Long.MAX_VALUE;
            maxTs = Long.MIN_VALUE;
            int loaded = 0;

            for (File f : csvFiles) {
                if (loaded >= flightLimit) break;
                try (BufferedReader br = new BufferedReader(new FileReader(f), 1 << 18)) {
                    br.readLine();
                    String line;
                    while ((line = br.readLine()) != null && loaded < flightLimit) {
                        String[] parts = line.split(",", -1);
                        if (parts.length < 9) continue;
                        String orig = parts[5].trim();
                        String dest = parts[6].trim();
                        if (orig.isEmpty() || dest.isEmpty()) continue;
                        long s, e;
                        try {
                            s = OffsetDateTime.parse(parts[7].trim(), CSV_FMT).toInstant().toEpochMilli();
                            e = OffsetDateTime.parse(parts[8].trim(), CSV_FMT).toInstant().toEpochMilli();
                        } catch (Exception ex) {
                            continue;
                        }
                        if (s >= e) continue;
                        if (s < minTs) minTs = s;
                        if (e > maxTs) maxTs = e;
                        airportId.computeIfAbsent(orig, k -> airportId.size());
                        airportId.computeIfAbsent(dest, k -> airportId.size());
                        routeIntervals.computeIfAbsent(orig + "|" + dest, k -> new ArrayList<>(4))
                                .add(new Lifetime.Interval(s, e));
                        loaded++;
                    }
                }
            }
            numAirports = airportId.size();
            routePairs = new ArrayList<>(routeIntervals.size());
            routeLts = new ArrayList<>(routeIntervals.size());
            totalCoalesced = 0;

            try (BufferedWriter bw = new BufferedWriter(new FileWriter(csvFile), 1 << 20)) {
                bw.write("src,dst,start,end\n");
                for (Map.Entry<String, List<Lifetime.Interval>> en : routeIntervals.entrySet()) {
                    int bar = en.getKey().indexOf('|');
                    int u = airportId.get(en.getKey().substring(0, bar));
                    int v = airportId.get(en.getKey().substring(bar + 1));
                    Lifetime lt = Lifetime.from(en.getValue());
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
            try (PrintWriter mpw = new PrintWriter(new FileWriter(metaFile))) {
                mpw.println("airports=" + numAirports);
                mpw.println("routes=" + routePairs.size());
                mpw.println("intervals=" + totalCoalesced);
                mpw.println("minTs=" + minTs);
                mpw.println("maxTs=" + maxTs);
            }
        }

        int numRoutes = routePairs.size();
        System.out.printf("OPENSKY_STATS|%s|airports=%d|routes=%d|coalescedIntervals=%d|minTs=%d|maxTs=%d%n",
                tag, numAirports, numRoutes, totalCoalesced, minTs, maxTs);

        long t0 = System.nanoTime();
        TinkerGraph graph = TinkerGraph.open();
        if (indexed) {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        }
        Vertex[] verts = new Vertex[numAirports];
        for (int i = 0; i < numAirports; i++) verts[i] = graph.addVertex("airport");
        for (int i = 0; i < numRoutes; i++) {
            int[] p = routePairs.get(i);
            Edge e = verts[p[0]].addEdge("flight", verts[p[1]]);
            routeLts.get(i).attachTo(e);
        }
        double loadMs = (System.nanoTime() - t0) / 1e6;

        routePairs.clear(); routeLts.clear(); verts = null;
        gcStabilize();
        System.out.printf(Locale.US, "JAVA_LOAD|%s|routes=%d|intervals=%d|loadMs=%.2f|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, numRoutes, totalCoalesced, loadMs, usedHeapMb(), readVmHwmMb());

        GraphTraversalSource g = indexed
                ? graph.traversal()
                : graph.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);

        long spanTotal = maxTs - minTs;
        long tMid = minTs + spanTotal / 2;
        long w01S = minTs + (long) (spanTotal * 0.4995), w01E = minTs + (long) (spanTotal * 0.5005);
        long w1S = minTs + (long) (spanTotal * 0.495), w1E = minTs + (long) (spanTotal * 0.505);
        Date dMid = new Date(tMid), dMin = new Date(minTs);
        Date dW01S = new Date(w01S), dW01E = new Date(w01E), dW1S = new Date(w1S), dW1E = new Date(w1E);

        File qFile = new File(outDir, datasetName + "_queries.txt");
        PrintWriter pw = !indexed ? new PrintWriter(new FileWriter(qFile)) : null;
        try {
            runSingle(tag, "OS_AtTime", () -> g.E().atTime(dMid).count().next(), pw, "at," + tMid + "," + tMid);
            runSingle(tag, "OS_Win_0.1%", () -> g.E().window(dW01S, dW01E).count().next(), pw, "win," + w01S + "," + w01E);
            runSingle(tag, "OS_Win_1%", () -> g.E().window(dW1S, dW1E).count().next(), pw, "win," + w1S + "," + w1E);
            runSingle(tag, "OS_Win_50%", () -> g.E().window(dMin, dMid).count().next(), pw, "win," + minTs + "," + tMid);

            long befS = minTs + (long) (spanTotal * 0.10), befE = befS + 3_600_000L;
            Lifetime befLt = Lifetime.from(befS, befE);
            runSingle(tag, "OS_Before_ANY", () -> g.E().temporalBefore(befLt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + befS + "," + befE);
            runSingle(tag, "OS_Before_ALL", () -> g.E().temporalBefore(befLt).count().next(),
                    pw, "before_all," + befS + "," + befE);

            Lifetime durLt = Lifetime.from(w1S, w1E);
            runSingle(tag, "OS_During_1%_ANY", () -> g.E().temporalDuring(durLt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + w1S + "," + w1E);
            runSingle(tag, "OS_Overlaps_ANY", () -> g.E().temporalOverlaps(durLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + w1S + "," + w1E);
        } finally {
            if (pw != null) pw.close();
        }
        System.out.printf(Locale.US, "JAVA_RSS_FINAL|%s|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, usedHeapMb(), readVmHwmMb());
        graph.close();
    }

    private static void runSingle(String tag, String name, LongSupplier op, PrintWriter pw, String meta) {
        long count = op.getAsLong();
        double[] stats = measure(op, WARMUP_ITERS, TIMED_ITERS);
        System.out.printf(Locale.US, "JAVA_RES|%s|%-16s|matches=%7d|medMs=%8.2f|relIQR=%4.1f%%%n",
                tag, name, count, stats[0], stats[1]);
        System.out.flush();
        if (pw != null) {
            pw.printf("%s,%s,%d%n", name, meta, count);
        }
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

    private static double usedHeapMb() {
        Runtime rt = Runtime.getRuntime();
        return (rt.totalMemory() - rt.freeMemory()) / (1024.0 * 1024.0);
    }

    private static double readVmHwmMb() {
        try (BufferedReader br = new BufferedReader(new FileReader("/proc/self/status"))) {
            String line;
            while ((line = br.readLine()) != null) {
                if (line.startsWith("VmHWM:")) {
                    String[] parts = line.trim().split("\\s+");
                    return Double.parseDouble(parts[1]) / 1024.0;
                }
            }
        } catch (Exception ignored) {
        }
        return -1.0;
    }

    private static void gcStabilize() {
        for (int i = 0; i < 3; i++) {
            System.gc();
            try { Thread.sleep(100L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }
    }
}
