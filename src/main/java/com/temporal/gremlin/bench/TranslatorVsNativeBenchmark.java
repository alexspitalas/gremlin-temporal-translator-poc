package com.temporal.gremlin.bench;

import com.temporal.gremlin.benchmark.BenchmarkContext;
import com.temporal.gremlin.benchmark.BenchmarkGroup;
import com.temporal.gremlin.benchmark.BenchmarkTask;

import com.temporal.gremlin.executor.GremlinExecutor;
import com.temporal.gremlin.query.TemporalQuerySpec;
import com.temporal.gremlin.translator.TemporalGremlinTranslator;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TimeZone;

/**
 * Paper Figures 3 & 4 Benchmark: Native T-TinkerPop vs. Translator-Generated Traversals.
 *
 * Follows the uniform isolated-JVM 20-warmup / 15-timed-run median protocol across:
 *   - sf10   (../dataset/SF10, edge label "knows", limits: 1000, 10000, 50000, 100000, -1)
 *   - single (datasets/flightlist_20190101_20190131.csv, edge label "flight", limits: 1000, 10000, 50000, 100000, -1)
 *   - multi  (datasets, edge label "flight", per-file limits: 1000, 10000, 50000, 100000, 500000, -1)
 *
 * Usage:
 *   java -Xms16g -Xmx16g -XX:+AlwaysPreTouch ... TranslatorVsNativeBenchmark <sf10|single|multi> <limit>
 */
public class TranslatorVsNativeBenchmark implements BenchmarkTask {

    @Override public String getId() { return "translator-vs-native"; }
    @Override public String getName() { return "Translator Overhead vs Native T-Gremlin Execution"; }
    @Override public String getDescription() { return "Measures 4-phase translation pipeline latency and compares native vs translated execution."; }
    @Override public BenchmarkGroup getGroup() { return BenchmarkGroup.TRANSLATOR; }
    @Override public void run(BenchmarkContext ctx) throws Exception { main(new String[0]); }

    private static final int WARMUP_ITERATIONS = 20;
    private static final int TIMED_ITERATIONS  = 15;

    private static final String SINGLE_CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final String MULTI_CSV_DIR   = "datasets";
    private static final String SF10_PATH       = "../dataset/SF10";

    private static final DateTimeFormatter CSV_DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");

    private static final DateTimeFormatter ISO_DATE_FORMATTER = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss"))
            .optionalStart().appendPattern(".SSS").optionalEnd()
            .appendPattern("XXX")
            .toFormatter();

    private static final TemporalQuerySpec.AllenOperator[] PLOTTED_OPERATORS = {
            TemporalQuerySpec.AllenOperator.temporalBefore,
            TemporalQuerySpec.AllenOperator.temporalAfter,
            TemporalQuerySpec.AllenOperator.temporalOverlaps,
            TemporalQuerySpec.AllenOperator.temporalDuring
    };

    private static volatile long sink;

    private TinkerGraph graph;
    private GraphTraversalSource g;
    private TemporalGremlinTranslator translator;
    private GremlinExecutor executor;
    private Edge refEdge;
    private String currentLabel;
    private boolean hasLongOnlyMode = false;
    private boolean nativeOnlyMode = false;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        TranslatorVsNativeBenchmark bench = new TranslatorVsNativeBenchmark();

        if (args.length >= 2) {
            String dataset = args[0].toLowerCase();
            int limit = Integer.parseInt(args[1]);
            bench.hasLongOnlyMode = args.length >= 3 && "has-long".equalsIgnoreCase(args[2]);
            bench.nativeOnlyMode  = args.length >= 3 && "native-only".equalsIgnoreCase(args[2]);
            bench.runIsolatedConfig(dataset, limit);
        } else {
            int[] defaultSizes = {1000, 10000, 100000};
            for (int lim : defaultSizes) {
                bench.runIsolatedConfig("single", lim);
            }
        }
    }

    private void runIsolatedConfig(String dataset, int limit) throws Exception {
        System.out.println("=====================================================================================================");
        System.out.printf("  TRANSLATOR VS. NATIVE (20 WARMUP / 15 MEDIAN): dataset=%s, limit=%d%n", dataset, limit);
        System.out.println("=====================================================================================================");

        long loadStart = System.nanoTime();
        graph = TinkerGraph.open();
        g = graph.traversal();

        long[] stats;
        switch (dataset) {
            case "sf10":
                currentLabel = "knows";
                stats = loadSF10Fast(SF10_PATH, limit);
                break;
            case "single":
                currentLabel = "flight";
                stats = loadFlightFast(SINGLE_CSV_PATH, limit, true);
                break;
            case "multi":
                currentLabel = "flight";
                stats = loadFlightFast(MULTI_CSV_DIR, limit, false);
                break;
            default:
                throw new IllegalArgumentException("Unknown dataset: " + dataset + " (expected sf10|single|multi)");
        }
        double loadSec = (System.nanoTime() - loadStart) / 1_000_000_000.0;
        long vertexCount = stats[0];
        long edgeCount   = stats[1];

        refEdge = selectReferenceEdge();
        if (refEdge == null) {
            throw new IllegalStateException("No valid reference edge found for label=" + currentLabel);
        }
        long refStartMs = hasLongOnlyMode ? (Long) refEdge.value("startMs") : Lifetime.getLifetimeFromProperties(refEdge).getStartMillis();
        long refEndMs   = hasLongOnlyMode ? (Long) refEdge.value("endMs")   : Lifetime.getLifetimeFromProperties(refEdge).getEndMillis();

        if (hasLongOnlyMode) {
            System.gc();
            Thread.sleep(100L);
            Runtime rt = Runtime.getRuntime();
            long usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L);
            System.out.printf("Loaded (has-long) %,d vertices, %,d edges in %.2f s (post-GC heap: %,d MB). RefEdge id=%s [%d, %d)%n",
                    vertexCount, edgeCount, loadSec, usedMb, refEdge.id(), refStartMs, refEndMs);
            System.out.flush();
            for (TemporalQuerySpec.AllenOperator op : PLOTTED_OPERATORS) {
                runHasLongOnly(dataset, limit, edgeCount, op, refStartMs, refEndMs);
            }
            cleanup();
            return;
        }

        if (nativeOnlyMode) {
            System.gc();
            Thread.sleep(100L);
            Runtime rt = Runtime.getRuntime();
            long usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L);
            System.out.printf("Loaded (native-only) %,d vertices, %,d edges in %.2f s (post-GC heap: %,d MB). RefEdge id=%s [%d, %d)%n",
                    vertexCount, edgeCount, loadSec, usedMb, refEdge.id(), refStartMs, refEndMs);
            System.out.flush();
            for (TemporalQuerySpec.AllenOperator op : PLOTTED_OPERATORS) {
                runNativeOnly(dataset, limit, edgeCount, op);
            }
            cleanup();
            return;
        }

        Lifetime refLt = Lifetime.getLifetimeFromProperties(refEdge);

        translator = new TemporalGremlinTranslator(g);
        executor   = new GremlinExecutor(g);

        System.gc();
        Thread.sleep(100L);
        Runtime rt = Runtime.getRuntime();
        long usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L);
        System.out.printf("Loaded %,d vertices, %,d edges in %.2f s (post-GC heap: %,d MB). RefEdge id=%s [%d, %d)%n",
                vertexCount, edgeCount, loadSec, usedMb, refEdge.id(), refLt.getStartMillis(), refLt.getEndMillis());
        System.out.flush();

        // 1. Figure 3: Translation phase overhead on temporalOverlaps (20 warmups + median of 15)
        double[] transStats = benchmarkTranslationPhases();
        System.out.printf("FIG3|%s|%d|%d|%d|%.3f|%.1f%%%n",
                dataset, limit, vertexCount, edgeCount, transStats[0], transStats[1]);
        System.out.flush();

        // 2. Figure 4: Native vs. Translator execution for the 4 plotted operators (20 warmups + median of 15)
        for (TemporalQuerySpec.AllenOperator op : PLOTTED_OPERATORS) {
            runOperatorComparison(dataset, limit, edgeCount, op);
        }

        cleanup();
    }

    private Edge selectReferenceEdge() {
        Iterator<Edge> it = g.E().hasLabel(currentLabel);
        while (it.hasNext()) {
            Edge e = it.next();
            if (hasLongOnlyMode) {
                long s = e.value("startMs");
                long en = e.value("endMs");
                if (s < en) return e;
            } else {
                Lifetime lt = Lifetime.getLifetimeFromProperties(e);
                if (lt != null && !lt.isEmpty() && lt.getStartMillis() < lt.getEndMillis()) {
                    return e;
                }
            }
        }
        return null;
    }

    private void runNativeOnly(String dataset, int limit, long edgeCount,
                               TemporalQuerySpec.AllenOperator op) {
        long expected = -1;
        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            long c = executeNativeCount(op);
            if (expected < 0) expected = c;
            else if (expected != c) throw new IllegalStateException("Drift on native-only " + op);
            sink = c;
        }
        double[] samples = new double[TIMED_ITERATIONS];
        for (int i = 0; i < TIMED_ITERATIONS; i++) {
            long t0 = System.nanoTime();
            long c = executeNativeCount(op);
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
            sink = c;
        }
        double[] stat = medianAndRelIqr(samples);
        System.out.printf("FIG4_NATIVEONLY|%s|%d|%d|%s|%d|%.3f|%.1f%%%n",
                dataset, limit, edgeCount, op.name(), expected, stat[0], stat[1]);
        System.out.flush();
    }

    private void runHasLongOnly(String dataset, int limit, long edgeCount,
                                TemporalQuerySpec.AllenOperator op, long refStartMs, long refEndMs) {
        long expected = -1;
        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            long c = executeHasLongCount(op, refStartMs, refEndMs);
            if (expected < 0) expected = c;
            else if (expected != c) throw new IllegalStateException("Drift on has-long " + op);
            sink = c;
        }
        double[] samples = new double[TIMED_ITERATIONS];
        for (int i = 0; i < TIMED_ITERATIONS; i++) {
            long t0 = System.nanoTime();
            long c = executeHasLongCount(op, refStartMs, refEndMs);
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
            sink = c;
        }
        double[] stat = medianAndRelIqr(samples);
        System.out.printf("FIG4_HASLONG|%s|%d|%d|%s|%d|%.3f|%.1f%%%n",
                dataset, limit, edgeCount, op.name(), expected, stat[0], stat[1]);
        System.out.flush();
    }

    private long executeHasLongCount(TemporalQuerySpec.AllenOperator op, long refStartMs, long refEndMs) {
        GraphTraversal<Edge, Edge> t = g.E().hasLabel(currentLabel);
        switch (op) {
            case temporalBefore:
                t = t.has("endMs", P.lt(refStartMs));
                break;
            case temporalAfter:
                t = t.has("startMs", P.gt(refEndMs));
                break;
            case temporalOverlaps:
                t = t.has("startMs", P.lt(refStartMs))
                     .has("endMs", P.gt(refStartMs).and(P.lt(refEndMs)));
                break;
            case temporalDuring:
                t = t.has("startMs", P.gt(refStartMs))
                     .has("endMs", P.lt(refEndMs));
                break;
            default:
                throw new IllegalArgumentException("Unsupported operator: " + op);
        }
        long count = 0;
        while (t.hasNext()) {
            t.next();
            count++;
        }
        return count;
    }

    private double[] benchmarkTranslationPhases() {
        TemporalQuerySpec spec = new TemporalQuerySpec(
                currentLabel, currentLabel, TemporalQuerySpec.AllenOperator.temporalOverlaps)
                .withElementType(TemporalQuerySpec.ElementType.EDGE)
                .withReferenceVertex(refEdge.id());

        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            TemporalGremlinTranslator.TranslationResult r = translator.translate(spec);
            sink = r.bytecode.length();
        }

        double[] samples = new double[TIMED_ITERATIONS];
        for (int i = 0; i < TIMED_ITERATIONS; i++) {
            TemporalGremlinTranslator.TranslationResult r = translator.translate(spec);
            samples[i] = r.metrics.getParsingTime()
                    + r.metrics.getTransformTime()
                    + r.metrics.getOptimizationTime()
                    + r.metrics.getCodegenTime();
            sink = r.bytecode.length();
        }
        return medianAndRelIqr(samples);
    }

    private void runOperatorComparison(String dataset, int limit, long edgeCount,
                                       TemporalQuerySpec.AllenOperator op) {
        TemporalQuerySpec spec = new TemporalQuerySpec(currentLabel, null, op)
                .withElementType(TemporalQuerySpec.ElementType.EDGE)
                .withReferenceVertex(refEdge.id());
        String translatedBytecode = translator.translate(spec).bytecode;

        // 20 warmups of both Native and Translator with strict match-count parity verification
        long expectedMatches = -1;
        for (int w = 0; w < WARMUP_ITERATIONS; w++) {
            long nativeCnt = executeNativeCount(op);
            long transCnt  = executor.executeIterateCount(translatedBytecode);
            if (nativeCnt != transCnt) {
                throw new IllegalStateException(String.format(
                        "PARITY MISMATCH on %s (%s limit=%d): native=%d vs translator=%d (bytecode=%s)",
                        op.name(), dataset, limit, nativeCnt, transCnt, translatedBytecode));
            }
            if (expectedMatches < 0) {
                expectedMatches = nativeCnt;
            } else if (expectedMatches != nativeCnt) {
                throw new IllegalStateException("Non-deterministic match count on " + op.name());
            }
            sink = nativeCnt;
        }

        // 15 timed runs: Native
        double[] nativeSamples = new double[TIMED_ITERATIONS];
        for (int i = 0; i < TIMED_ITERATIONS; i++) {
            long t0 = System.nanoTime();
            long cnt = executeNativeCount(op);
            nativeSamples[i] = (System.nanoTime() - t0) / 1_000_000.0;
            if (cnt != expectedMatches) {
                throw new IllegalStateException("Native count drift on " + op.name());
            }
            sink = cnt;
        }

        // 15 timed runs: Translator execution
        double[] transSamples = new double[TIMED_ITERATIONS];
        for (int i = 0; i < TIMED_ITERATIONS; i++) {
            long t0 = System.nanoTime();
            long cnt = executor.executeIterateCount(translatedBytecode);
            transSamples[i] = (System.nanoTime() - t0) / 1_000_000.0;
            if (cnt != expectedMatches) {
                throw new IllegalStateException("Translator count drift on " + op.name());
            }
            sink = cnt;
        }

        double[] nativeStat = medianAndRelIqr(nativeSamples);
        double[] transStat  = medianAndRelIqr(transSamples);
        double ratio = transStat[0] / Math.max(nativeStat[0], 1e-6);

        System.out.printf("FIG4|%s|%d|%d|%s|%d|%.3f|%.1f%%|%.3f|%.1f%%|%.2fx%n",
                dataset, limit, edgeCount, op.name(), expectedMatches,
                nativeStat[0], nativeStat[1], transStat[0], transStat[1], ratio);
        System.out.flush();
    }

    private long executeNativeCount(TemporalQuerySpec.AllenOperator op) {
        GraphTraversal<Edge, Edge> t = g.E().hasLabel(currentLabel);
        switch (op) {
            case temporalBefore:   t = t.temporalBefore(refEdge); break;
            case temporalAfter:    t = t.temporalAfter(refEdge); break;
            case temporalOverlaps: t = t.temporalOverlaps(refEdge); break;
            case temporalDuring:   t = t.temporalDuring(refEdge); break;
            default: throw new IllegalArgumentException("Unsupported operator: " + op);
        }
        long count = 0;
        while (t.hasNext()) {
            t.next();
            count++;
        }
        return count;
    }

    private static double[] medianAndRelIqr(double[] samples) {
        Arrays.sort(samples);
        int n = samples.length;
        double med = (n % 2 == 1) ? samples[n / 2] : 0.5 * (samples[n / 2 - 1] + samples[n / 2]);
        double q1  = samples[n / 4];
        double q3  = samples[(3 * n) / 4];
        double relIqr = med > 0 ? ((q3 - q1) / med) * 100.0 : 0.0;
        return new double[]{med, relIqr};
    }

    private long[] loadFlightFast(String path, int limit, boolean isGlobalLimit) throws Exception {
        File fileOrDir = new File(path);
        if (!fileOrDir.exists()) {
            throw new IllegalArgumentException("Flight path does not exist: " + path);
        }

        Map<String, Vertex> airports = new HashMap<>(24_000);
        long totalEdges = 0;

        if (fileOrDir.isDirectory()) {
            // Preserve listFiles() order to match Table III dataset splits identically
            File[] files = fileOrDir.listFiles((dir, name) -> name.endsWith(".csv"));
            if (files != null) {
                for (File f : files) {
                    if (isGlobalLimit && limit != -1 && totalEdges >= limit) break;
                    int fileLimit = isGlobalLimit
                            ? (limit == -1 ? -1 : (int) (limit - totalEdges))
                            : limit;
                    totalEdges += loadSingleFlightFileFast(f, fileLimit, airports);
                }
            }
        } else {
            totalEdges = loadSingleFlightFileFast(fileOrDir, limit, airports);
        }
        return new long[]{airports.size(), totalEdges};
    }

    private long loadSingleFlightFileFast(File csvFile, int limit, Map<String, Vertex> airports) throws Exception {
        long count = 0;
        try (BufferedReader br = new BufferedReader(new FileReader(csvFile), 65536)) {
            br.readLine(); // skip header
            String line;
            while ((line = br.readLine()) != null && (limit == -1 || count < limit)) {
                String[] parts = line.split(",");
                if (parts.length < 9) continue;
                String origin = parts[5];
                String dest   = parts[6];
                if (origin.isEmpty() || dest.isEmpty()) continue;

                Instant start = parseInstant(parts[7]);
                Instant end   = parseInstant(parts[8]);
                if (start == null || end == null) continue;
                long startMs = start.toEpochMilli();
                long endMs   = end.toEpochMilli();
                if (endMs < startMs) continue;

                Vertex u = airports.get(origin);
                if (u == null) {
                    u = graph.addVertex(T.label, "Airport");
                    airports.put(origin, u);
                }
                Vertex v = airports.get(dest);
                if (v == null) {
                    v = graph.addVertex(T.label, "Airport");
                    airports.put(dest, v);
                }
                if (hasLongOnlyMode) {
                    u.addEdge("flight", v, "startMs", startMs, "endMs", endMs);
                } else {
                    Edge edge = u.addEdge("flight", v);
                    Lifetime.from(startMs, endMs).attachTo(edge);
                }
                count++;
            }
        }
        return count;
    }

    private long[] loadSF10Fast(String path, int limitE) throws Exception {
        File personDir = new File(path, "Person");
        File knowsDir  = new File(path, "Person_knows_Person");
        if (!personDir.exists() || !knowsDir.exists()) {
            throw new IllegalArgumentException("Invalid SF10 directory: " + path);
        }

        Map<String, Vertex> persons = new HashMap<>(100_000);
        File[] personFiles = personDir.listFiles((d, name) -> name.endsWith(".csv"));
        if (personFiles != null) {
            for (File f : personFiles) {
                try (BufferedReader br = new BufferedReader(new FileReader(f), 65536)) {
                    br.readLine();
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] parts = line.split("\\|");
                        if (parts.length < 4) continue;
                        String csvId = parts[3];
                        persons.put(csvId, graph.addVertex(T.label, "Person"));
                    }
                }
            }
        }

        long edges = 0;
        File[] knowsFiles = knowsDir.listFiles((d, name) -> name.endsWith(".csv"));
        if (knowsFiles != null) {
            for (File f : knowsFiles) {
                if (limitE != -1 && edges >= limitE) break;
                try (BufferedReader br = new BufferedReader(new FileReader(f), 65536)) {
                    br.readLine();
                    String line;
                    while ((line = br.readLine()) != null && (limitE == -1 || edges < limitE)) {
                        String[] parts = line.split("\\|");
                        if (parts.length < 5) continue;
                        Vertex v1 = persons.get(parts[3].trim());
                        Vertex v2 = persons.get(parts[4].trim());
                        if (v1 == null || v2 == null) continue;

                        Instant start = parseInstant(parts[0]);
                        Instant end   = parseInstant(parts[1]);
                        if (start == null || end == null || !start.isBefore(end)) continue;

                        if (hasLongOnlyMode) {
                            v1.addEdge("knows", v2, "startMs", start.toEpochMilli(), "endMs", end.toEpochMilli());
                        } else {
                            Edge edge = v1.addEdge("knows", v2);
                            Lifetime.from(start.toEpochMilli(), end.toEpochMilli()).attachTo(edge);
                        }
                        edges++;
                    }
                }
            }
        }
        return new long[]{persons.size(), edges};
    }

    private static Instant parseInstant(String s) {
        if (s == null || s.isBlank()) return null;
        String trimmed = s.trim();
        try {
            return OffsetDateTime.parse(trimmed, CSV_DATE_FORMATTER).toInstant();
        } catch (Exception ignored) {
        }
        try {
            return OffsetDateTime.parse(trimmed, ISO_DATE_FORMATTER).toInstant();
        } catch (Exception ignored) {
        }
        try {
            return Instant.parse(trimmed);
        } catch (Exception ignored) {
            return null;
        }
    }

    private void cleanup() {
        if (g != null) {
            try { g.close(); } catch (Exception ignored) {}
        }
        if (graph != null) {
            try { graph.close(); } catch (Exception ignored) {}
        }
    }
}
