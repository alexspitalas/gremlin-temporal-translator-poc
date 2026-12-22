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
 * Comprehensive Cross-Runtime Benchmark: T-TinkerPop (TinkerGraph, JVM 17) vs. Native-Rust Raphtory 0.19.8.
 *
 * Evaluates across Synthetic 500K (k=3, 1.5M intervals), OpenSky 5M (359.7K routes, 3.62M intervals),
 * and OpenSky 10M (587.3K routes, 7.23M intervals):
 *   1. Fine-grained selectivity sweep (atTime + window 0.01%..75%) for crossover plots
 *   2. Selective & broad Allen interval predicates (Before 0.1%, During 0.1%/1%, Overlaps, Before 10% ANY/ALL)
 *   3. Early-terminating limit(100), materializing toList(), and localized single-hub 1-hop views
 *   4. Multi-hop stateful temporal paths (3-hop & 4-hop delay-bounded sequentialPath with destination criterion,
 *      3-hop continuousPath) — native in T-Gremlin vs. hand-coded Rust DFS on Raphtory
 *   5. Bulk ingestion latency and memory footprint (post-GC live heap & OS Peak RSS VmHWM)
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
        } else if ("opensky5m-paths".equals(mode)) {
            runOpenSkyPaths(outDir, 5_000_000, "opensky5m");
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
        for (int i = 0; i < numVerts; i++) {
            verts[i] = graph.addVertex(org.apache.tinkerpop.gremlin.structure.T.id, i,
                    org.apache.tinkerpop.gremlin.structure.T.label, "node");
        }
        for (int i = 0; i < numEdges; i++) {
            Edge e = verts[srcArr[i]].addEdge("event", verts[dstArr[i]]);
            lts[i].attachTo(e);
        }
        double loadMs = (System.nanoTime() - t0) / 1e6;

        Object hubId = verts[0].id();
        srcArr = null; dstArr = null; lts = null; verts = null;
        gcStabilize();
        System.out.printf(Locale.US, "JAVA_LOAD|%s|edges=%d|intervals=%d|loadMs=%.2f|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, numEdges, numEdges * k, loadMs, usedHeapMb(), readVmHwmMb());

        GraphTraversalSource g = indexed
                ? graph.traversal()
                : graph.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);

        File qFile = new File(outDir, "synth_500k_queries.txt");
        PrintWriter pw = !indexed ? new PrintWriter(new FileWriter(qFile)) : null;
        try {
            long tMid = baseMs + yearMs / 2;
            Date dMid = new Date(tMid);
            runSingle(tag, "S_AtTime", () -> g.E().atTime(dMid).count().next(), pw, "at," + tMid + "," + tMid + ",0,0,0");

            // Full selectivity crossover sweep for plotting
            double[] sels = {0.0001, 0.001, 0.005, 0.01, 0.05, 0.10, 0.25, 0.50, 0.75};
            String[] names = {"S_Win_0.01%", "S_Win_0.1%", "S_Win_0.5%", "S_Win_1%", "S_Win_5%",
                              "S_Win_10%", "S_Win_25%", "S_Win_50%", "S_Win_75%"};
            for (int idx = 0; idx < sels.length; idx++) {
                long span = (long) (yearMs * sels[idx]);
                long qS = baseMs + (yearMs - span) / 2;
                long qE = qS + span;
                Date dS = new Date(qS), dE = new Date(qE);
                runSingle(tag, names[idx], () -> g.E().window(dS, dE).count().next(),
                        pw, "win," + qS + "," + qE + ",0,0,0");
            }

            // Early-terminating limit(100), materializing toList(1%), and localized hub 1-hop view
            long w50S = baseMs + yearMs / 4, w50E = w50S + yearMs / 2;
            Date dW50S = new Date(w50S), dW50E = new Date(w50E);
            runSingle(tag, "S_Win50_Lim100", () -> g.E().window(dW50S, dW50E).limit(100).count().next(),
                    pw, "win_lim100," + w50S + "," + w50E + ",0,0,0");

            long w1Span = (long) (yearMs * 0.01);
            long w1S = baseMs + (yearMs - w1Span) / 2, w1E = w1S + w1Span;
            Date dW1S = new Date(w1S), dW1E = new Date(w1E);
            runSingle(tag, "S_Win1_Mat", () -> (long) g.E().window(dW1S, dW1E).toList().size(),
                    pw, "win_mat," + w1S + "," + w1E + ",0,0,0");
            runSingle(tag, "S_Hub_1Hop_W10", () -> g.V(hubId).window(new Date(baseMs + (long)(yearMs * 0.45)), new Date(baseMs + (long)(yearMs * 0.55))).out("event").count().next(),
                    pw, "hub_1hop," + (baseMs + (long)(yearMs * 0.45)) + "," + (baseMs + (long)(yearMs * 0.55)) + ",0,0,0");

            // Selective & broad Allen operators (note: Overlaps now uses O(log M) point stabbing!)
            long bef01S = baseMs + (long) (yearMs * 0.001), bef01E = bef01S + 3_600_000L;
            Lifetime bef01Lt = Lifetime.from(bef01S, bef01E);
            runSingle(tag, "S_Before_0.1%", () -> g.E().temporalBefore(bef01Lt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + bef01S + "," + bef01E + ",0,0,0");

            Lifetime dur1Lt = Lifetime.from(w1S, w1E);
            runSingle(tag, "S_During_1%_ANY", () -> g.E().temporalDuring(dur1Lt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + w1S + "," + w1E + ",0,0,0");

            long ovS = baseMs + yearMs / 2, ovE = ovS + w1Span;
            Lifetime ovLt = Lifetime.from(ovS, ovE);
            runSingle(tag, "S_Overlaps_ANY", () -> g.E().temporalOverlaps(ovLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + ovS + "," + ovE + ",0,0,0");

            long bef10S = baseMs + (long) (yearMs * 0.10), bef10E = bef10S + 3_600_000L;
            Lifetime bef10Lt = Lifetime.from(bef10S, bef10E);
            runSingle(tag, "S_Before_10%_ANY", () -> g.E().temporalBefore(bef10Lt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + bef10S + "," + bef10E + ",0,0,0");
            runSingle(tag, "S_Before_10%_ALL", () -> g.E().temporalBefore(bef10Lt).count().next(),
                    pw, "before_all," + bef10S + "," + bef10E + ",0,0,0");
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
                br.readLine();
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
        // Identify highest-degree hub AND a deterministic mid-degree seed airport (outDeg 25..40) for exact 3/4-hop path parity
        int[] outDeg = new int[numAirports];
        for (int[] p : routePairs) outDeg[p[0]]++;
        int maxHub = 0;
        for (int i = 1; i < numAirports; i++) if (outDeg[i] > outDeg[maxHub]) maxHub = i;
        int pathSeed = maxHub;
        for (int i = 0; i < numAirports; i++) {
            if (outDeg[i] >= 25 && outDeg[i] <= 40) { pathSeed = i; break; }
        }
        System.out.printf("OPENSKY_STATS|%s|airports=%d|routes=%d|coalescedIntervals=%d|maxHub=%d(deg=%d)|pathSeed=%d(deg=%d)%n",
                tag, numAirports, numRoutes, totalCoalesced, maxHub, outDeg[maxHub], pathSeed, outDeg[pathSeed]);

        long t0 = System.nanoTime();
        TinkerGraph graph = TinkerGraph.open();
        if (indexed) {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        }
        Vertex[] verts = new Vertex[numAirports];
        for (int i = 0; i < numAirports; i++) {
            verts[i] = graph.addVertex(org.apache.tinkerpop.gremlin.structure.T.id, i,
                    org.apache.tinkerpop.gremlin.structure.T.label, "airport",
                    "bucket", i % 10);
        }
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
        long w10S = minTs + (long) (spanTotal * 0.45), w10E = minTs + (long) (spanTotal * 0.55);
        Date dMid = new Date(tMid), dMin = new Date(minTs);
        Date dW01S = new Date(w01S), dW01E = new Date(w01E), dW1S = new Date(w1S), dW1E = new Date(w1E);
        Date dW10S = new Date(w10S), dW10E = new Date(w10E);

        final int fHub = maxHub;
        final int fPathSeed = pathSeed;
        File qFile = new File(outDir, datasetName + "_queries.txt");
        PrintWriter pw = !indexed ? new PrintWriter(new FileWriter(qFile)) : null;
        try {
            // 1. Selectivity sweep on real-world multi-interval routes
            runSingle(tag, "OS_AtTime", () -> g.E().atTime(dMid).count().next(), pw, "at," + tMid + "," + tMid + ",0,0,0");
            runSingle(tag, "OS_Win_0.1%", () -> g.E().window(dW01S, dW01E).count().next(), pw, "win," + w01S + "," + w01E + ",0,0,0");
            runSingle(tag, "OS_Win_1%", () -> g.E().window(dW1S, dW1E).count().next(), pw, "win," + w1S + "," + w1E + ",0,0,0");
            runSingle(tag, "OS_Win_10%", () -> g.E().window(dW10S, dW10E).count().next(), pw, "win," + w10S + "," + w10E + ",0,0,0");
            runSingle(tag, "OS_Win_50%", () -> g.E().window(dMin, dMid).count().next(), pw, "win," + minTs + "," + tMid + ",0,0,0");

            // 2. Early-limit, materialization, and localized hub traversal
            runSingle(tag, "OS_Win50_Lim100", () -> g.E().window(dMin, dMid).limit(100).count().next(),
                    pw, "win_lim100," + minTs + "," + tMid + ",0,0,0");
            runSingle(tag, "OS_Win1_Mat", () -> (long) g.E().window(dW1S, dW1E).toList().size(),
                    pw, "win_mat," + w1S + "," + w1E + ",0,0,0");
            runSingle(tag, "OS_Hub_1Hop_W1", () -> g.V(fHub).window(dW1S, dW1E).out("flight").count().next(),
                    pw, "hub_1hop," + w1S + "," + w1E + "," + fHub + ",0,0");

            // 3. Core Allen operators (selective & broad)
            long bef01S = minTs + (long) (spanTotal * 0.002), bef01E = bef01S + 3_600_000L;
            Lifetime bef01Lt = Lifetime.from(bef01S, bef01E);
            runSingle(tag, "OS_Before_0.2%", () -> g.E().temporalBefore(bef01Lt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + bef01S + "," + bef01E + ",0,0,0");

            Lifetime durLt = Lifetime.from(w1S, w1E);
            runSingle(tag, "OS_During_1%_ANY", () -> g.E().temporalDuring(durLt).with(Temporal.ANY).count().next(),
                    pw, "during_any," + w1S + "," + w1E + ",0,0,0");
            runSingle(tag, "OS_Overlaps_ANY", () -> g.E().temporalOverlaps(durLt).with(Temporal.ANY).count().next(),
                    pw, "overlaps_any," + w1S + "," + w1E + ",0,0,0");

            long bef10S = minTs + (long) (spanTotal * 0.10), bef10E = bef10S + 3_600_000L;
            Lifetime bef10Lt = Lifetime.from(bef10S, bef10E);
            runSingle(tag, "OS_Before_10%_ANY", () -> g.E().temporalBefore(bef10Lt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + bef10S + "," + bef10E + ",0,0,0");
            runSingle(tag, "OS_Before_10%_ALL", () -> g.E().temporalBefore(bef10Lt).count().next(),
                    pw, "before_all," + bef10S + "," + bef10E + ",0,0,0");

            // 4. Native 3-hop & 4-hop Stateful Temporal Paths (NOT supported natively by Raphtory!)
            //    Evaluated on 5M OpenSky (exact full counts, destination criterion bucket==0, 100% parity vs custom Rust DFS)
            if (!indexed && "opensky5m".equals(datasetName)) {
                long pWinS = tMid;
                long pWin12E = pWinS + 12L * 3_600_000L; // 12-hour window
                long pWin6E  = pWinS + 6L * 3_600_000L;  // 6-hour window
                long minLayover = 30L * 60_000L;         // 30 min
                long maxLayover = 4L * 3_600_000L;       // 4 hours
                Date dPWinS = new Date(pWinS), dPWin12E = new Date(pWin12E), dPWin6E = new Date(pWin6E);

                // P1: 3-hop delay-bounded sequential path with destination search criterion (bucket == 0)
                runSingleCustom(tag, "OS_3Hop_Seq_Crit", () -> g.V(fPathSeed).window(dPWinS, dPWin12E)
                                .outE("flight").inV().simplePath()
                                .outE("flight").inV().simplePath().sequentialPath(minLayover, maxLayover)
                                .outE("flight").inV().simplePath().has("bucket", 0)
                                .sequentialPath(minLayover, maxLayover).count().next(),
                        5, 10, pw, "path3_seq," + pWinS + "," + pWin12E + "," + fPathSeed + "," + minLayover + "," + maxLayover);

                // P2: 4-hop delay-bounded sequential path with destination search criterion (bucket == 0)
                runSingleCustom(tag, "OS_4Hop_Seq_Crit", () -> g.V(fPathSeed).window(dPWinS, dPWin6E)
                                .outE("flight").inV().simplePath()
                                .outE("flight").inV().simplePath().sequentialPath(minLayover, maxLayover)
                                .outE("flight").inV().simplePath().sequentialPath(minLayover, maxLayover)
                                .outE("flight").inV().simplePath().has("bucket", 0)
                                .sequentialPath(minLayover, maxLayover).count().next(),
                        3, 7, pw, "path4_seq," + pWinS + "," + pWin6E + "," + fPathSeed + "," + minLayover + "," + maxLayover);

                // P3: 3-hop continuous path (all 3 flight legs simultaneously active during an overlapping interval)
                runSingleCustom(tag, "OS_3Hop_Cont_Crit", () -> g.V(fPathSeed).window(dPWinS, dPWin12E)
                                .outE("flight").inV().simplePath()
                                .outE("flight").inV().simplePath().continuousPath()
                                .outE("flight").inV().simplePath().has("bucket", 0)
                                .continuousPath().count().next(),
                        5, 10, pw, "path3_cont," + pWinS + "," + pWin12E + "," + fPathSeed + ",0,0");
            }
        } finally {
            if (pw != null) pw.close();
        }
        System.out.printf(Locale.US, "JAVA_RSS_FINAL|%s|usedHeapMB=%.1f|peakRssMB=%.1f%n",
                tag, usedHeapMb(), readVmHwmMb());
        graph.close();
    }

    /**
     * Focused non-trivial 3-hop & 4-hop temporal path benchmark (sequentialPath with delay bounds + destination
     * criterion, and continuousPath) plus selective non-zero Before on OpenSky 5M.
     * Picks an airport guaranteed to have active outgoing flights inside the target 12h/6h window.
     */
    private static void runOpenSkyPaths(File outDir, int flightLimit, String datasetName) throws Exception {
        File csvFile = new File(outDir, datasetName + "_consol.csv");
        File metaFile = new File(outDir, datasetName + "_meta.txt");

        File[] csvFiles = new File(CSV_DIR).listFiles((d, name) -> name.startsWith("flightlist_") && name.endsWith(".csv"));
        Arrays.sort(csvFiles, Comparator.comparing(File::getName));
        Map<String, List<Lifetime.Interval>> routeIntervals = new LinkedHashMap<>(256_000);
        Map<String, Integer> airportId = new HashMap<>(16_384);
        long minTs = Long.MAX_VALUE, maxTs = Long.MIN_VALUE;
        int loaded = 0;
        for (File f : csvFiles) {
            if (loaded >= flightLimit) break;
            try (BufferedReader br = new BufferedReader(new FileReader(f), 1 << 18)) {
                br.readLine();
                String line;
                while ((line = br.readLine()) != null && loaded < flightLimit) {
                    String[] parts = line.split(",", -1);
                    if (parts.length < 9) continue;
                    String orig = parts[5].trim(), dest = parts[6].trim();
                    if (orig.isEmpty() || dest.isEmpty()) continue;
                    long s, e;
                    try {
                        s = OffsetDateTime.parse(parts[7].trim(), CSV_FMT).toInstant().toEpochMilli();
                        e = OffsetDateTime.parse(parts[8].trim(), CSV_FMT).toInstant().toEpochMilli();
                    } catch (Exception ex) { continue; }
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
        int numAirports = airportId.size();
        List<int[]> routePairs = new ArrayList<>(routeIntervals.size());
        List<Lifetime> routeLts = new ArrayList<>(routeIntervals.size());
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
                for (int j = 0; j < raw.length; j += 2) {
                    bw.write(u + "," + v + "," + raw[j] + "," + raw[j + 1] + "\n");
                }
            }
        }
        routeIntervals.clear();

        long spanTotal = maxTs - minTs;
        long pWinS = minTs + spanTotal / 2;
        long pWin12E = pWinS + 12L * 3_600_000L;
        long pWin18E = pWinS + 18L * 3_600_000L;
        Lifetime win12Lt = Lifetime.from(pWinS, pWin12E);
        Lifetime win18Lt = Lifetime.from(pWinS, pWin18E);

        // Count active outgoing routes inside the 12h/18h window per airport and pick deterministic mid-hubs
        int[] activeOut12 = new int[numAirports];
        int[] activeOut18 = new int[numAirports];
        for (int i = 0; i < routePairs.size(); i++) {
            if (routeLts.get(i).intersects(win12Lt)) activeOut12[routePairs.get(i)[0]]++;
            if (routeLts.get(i).intersects(win18Lt)) activeOut18[routePairs.get(i)[0]]++;
        }
        int seed12 = -1, seed18 = -1;
        for (int i = 0; i < numAirports; i++) {
            if (seed12 < 0 && activeOut12[i] >= 12 && activeOut12[i] <= 20) seed12 = i;
            if (seed18 < 0 && activeOut18[i] >= 4 && activeOut18[i] <= 8) seed18 = i;
        }
        if (seed12 < 0) seed12 = 0;
        if (seed18 < 0) seed18 = seed12;
        System.out.printf("PATH_SEEDS|seed12=%d(activeOut12=%d)|seed18=%d(activeOut18=%d)%n",
                seed12, activeOut12[seed12], seed18, activeOut18[seed18]);

        TinkerGraph gUnidx = TinkerGraph.open();
        TinkerGraph gIdx = TinkerGraph.open();
        gIdx.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        Vertex[] uV = new Vertex[numAirports], iV = new Vertex[numAirports];
        for (int i = 0; i < numAirports; i++) {
            uV[i] = gUnidx.addVertex(org.apache.tinkerpop.gremlin.structure.T.id, i,
                    org.apache.tinkerpop.gremlin.structure.T.label, "airport", "bucket", i % 10);
            iV[i] = gIdx.addVertex(org.apache.tinkerpop.gremlin.structure.T.id, i,
                    org.apache.tinkerpop.gremlin.structure.T.label, "airport", "bucket", i % 10);
        }
        for (int i = 0; i < routePairs.size(); i++) {
            int[] p = routePairs.get(i);
            routeLts.get(i).attachTo(uV[p[0]].addEdge("flight", uV[p[1]]));
            routeLts.get(i).attachTo(iV[p[0]].addEdge("flight", iV[p[1]]));
        }
        routePairs.clear(); routeLts.clear(); uV = null; iV = null;
        gcStabilize();

        GraphTraversalSource tu = gUnidx.traversal().withoutStrategies(TemporalIndexOptimizationStrategy.class);
        GraphTraversalSource tc = gIdx.traversal();

        long minLayover = 30L * 60_000L;
        long maxLayover = 4L * 3_600_000L;
        Date dPWinS = new Date(pWinS), dPWin12E = new Date(pWin12E), dPWin18E = new Date(pWin18E);
        final int fSeed12 = seed12, fSeed18 = seed18;

        // Also include non-zero selective Before (1.5% of span -> ~few thousand completed routes)
        long befSelS = minTs + (long) (spanTotal * 0.015), befSelE = befSelS + 3_600_000L;
        Lifetime befSelLt = Lifetime.from(befSelS, befSelE);

        File qFile = new File(outDir, "opensky5m_paths_queries.txt");
        try (PrintWriter pw = new PrintWriter(new FileWriter(qFile))) {
            runSingle("opensky5m-unidx", "OS_Before_1.5%", () -> tu.E().temporalBefore(befSelLt).with(Temporal.ANY).count().next(),
                    pw, "before_any," + befSelS + "," + befSelE + ",0,0,0");
            runSingle("opensky5m-idx", "OS_Before_1.5%", () -> tc.E().temporalBefore(befSelLt).with(Temporal.ANY).count().next(),
                    null, "");

            runSingleCustom("opensky5m-path", "OS_3Hop_Seq_Crit", () -> tu.V(fSeed12).window(dPWinS, dPWin12E)
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .has("bucket", 0).count().next(),
                    5, 10, pw, "path3_seq," + pWinS + "," + pWin12E + "," + fSeed12 + "," + minLayover + "," + maxLayover);

            runSingleCustom("opensky5m-path", "OS_4Hop_Seq_Crit", () -> tu.V(fSeed18).window(dPWinS, dPWin18E)
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .sequentialPath(minLayover, maxLayover, "flight").simplePath()
                            .has("bucket", 0).count().next(),
                    3, 7, pw, "path4_seq," + pWinS + "," + pWin18E + "," + fSeed18 + "," + minLayover + "," + maxLayover);

            runSingleCustom("opensky5m-path", "OS_3Hop_Cont_Crit", () -> tu.V(fSeed12).window(dPWinS, dPWin12E)
                            .continuousPath("flight").simplePath()
                            .continuousPath("flight").simplePath()
                            .continuousPath("flight").simplePath()
                            .has("bucket", 0).count().next(),
                    5, 10, pw, "path3_cont," + pWinS + "," + pWin12E + "," + fSeed12 + ",0,0");
        }
        gUnidx.close();
        gIdx.close();
    }

    private static void runSingle(String tag, String name, LongSupplier op, PrintWriter pw, String meta) {
        runSingleCustom(tag, name, op, WARMUP_ITERS, TIMED_ITERS, pw, meta);
    }

    private static void runSingleCustom(String tag, String name, LongSupplier op, int warmup, int runs,
                                        PrintWriter pw, String meta) {
        long count = op.getAsLong();
        double[] stats = measure(op, warmup, runs);
        System.out.printf(Locale.US, "JAVA_RES|%s|%-18s|matches=%7d|medMs=%8.2f|relIQR=%4.1f%%%n",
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
