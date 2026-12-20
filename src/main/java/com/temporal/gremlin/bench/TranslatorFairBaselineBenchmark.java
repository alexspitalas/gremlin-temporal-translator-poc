package com.temporal.gremlin.bench;

import com.temporal.gremlin.executor.GremlinExecutor;
import com.temporal.gremlin.query.TemporalQuerySpec;
import com.temporal.gremlin.translator.TemporalGremlinTranslator;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

/**
 * Addresses Concern 1 (Translator Baseline Validity):
 *   Part A: Constant-reference single-interval queries comparing:
 *     (1) Native T-TinkerPop (TemporalFilterStep folded into TinkerGraphStep)
 *     (2) has()-Optimized Translator (Java Traversal, folded into TinkerGraphStep)
 *     (3) has()-Optimized Translator (Groovy ScriptEngine eval)
 *     (4) where().by() Translator (original TemporalGremlinTranslator bytecode)
 *   Part B: Cross-element variable-binding queries (where("e2", TemporalP.*("e1")))
 *     on 2-hop flight pairs where where().by() is genuinely unavoidable in vanilla Gremlin,
 *     comparing Native Java Traversal vs. Vanilla Java Traversal where().by() (zero Groovy overhead).
 *
 * Usage:
 *   java -Xms16g -Xmx16g -XX:+AlwaysPreTouch ... TranslatorFairBaselineBenchmark <single|sf10>
 */
public class TranslatorFairBaselineBenchmark {

    private static final int WARMUP_ITERATIONS = 20;
    private static final int TIMED_ITERATIONS  = 15;

    private static final String SINGLE_CSV_PATH = "datasets/flightlist_20190101_20190131.csv";
    private static final String SF10_PATH       = "../dataset/SF10";

    private static final DateTimeFormatter CSV_DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");

    private static final DateTimeFormatter ISO_DATE_FORMATTER = new DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss"))
            .optionalStart().appendPattern(".SSS").optionalEnd()
            .appendPattern("XXX")
            .toFormatter();

    private static final TemporalQuerySpec.AllenOperator[] OPS = {
            TemporalQuerySpec.AllenOperator.temporalBefore,
            TemporalQuerySpec.AllenOperator.temporalAfter,
            TemporalQuerySpec.AllenOperator.temporalOverlaps,
            TemporalQuerySpec.AllenOperator.temporalDuring
    };

    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String dataset = args.length > 0 ? args[0].toLowerCase() : "single";
        run(dataset);
    }

    private static void run(String dataset) throws Exception {
        TinkerGraph graph = TinkerGraph.open();
        GraphTraversalSource g = graph.traversal();
        TinkerGraph longGraph = TinkerGraph.open();
        GraphTraversalSource gLong = longGraph.traversal();
        String label;
        long[] stats;

        if ("sf10".equals(dataset)) {
            label = "knows";
            stats = loadSF10(graph, longGraph, SF10_PATH);
        } else {
            label = "flight";
            stats = loadFlights(graph, longGraph, SINGLE_CSV_PATH);
        }

        Edge refEdge = selectReferenceEdge(g, label);
        Lifetime refLt = Lifetime.getLifetimeFromProperties(refEdge);
        long refStartMs = refLt.getStartMillis();
        long refEndMs   = refLt.getEndMillis();
        Date refStart = refLt.getStartDate();
        Date refEnd   = refLt.getEndDate();

        TemporalGremlinTranslator translator = new TemporalGremlinTranslator(g);
        GremlinExecutor executor = new GremlinExecutor(g);

        System.gc();
        Thread.sleep(100L);
        System.out.printf("=== FAIR TRANSLATOR BASELINE (%s): |V|=%,d, |E|=%,d, ref=[%d, %d) ===%n",
                dataset, stats[0], stats[1], refStartMs, refEndMs);

        // Part A: Constant-Reference Queries (Native vs. has()-Long vs. has()-Date vs. where().by())
        System.out.println("\n--- PART A: Constant-Reference Single-Interval Scans (20 warmup / 15 median) ---");
        System.out.printf("%-18s | %10s | %10s | %10s | %10s | %10s | %8s | %8s | %8s%n",
                "Operator", "Matches", "Native(ms)", "has()-Long", "has()-Date", "where()-Tr", "hLng/Nat", "hDat/Nat", "whr/Nat");

        for (TemporalQuerySpec.AllenOperator op : OPS) {
            TemporalQuerySpec spec = new TemporalQuerySpec(label, null, op)
                    .withElementType(TemporalQuerySpec.ElementType.EDGE)
                    .withReferenceVertex(refEdge.id());
            String whereBytecode = translator.translate(spec).bytecode;

            long expected = -1;
            for (int w = 0; w < WARMUP_ITERATIONS; w++) {
                long cNat = countNativeConst(g, label, op, refEdge);
                long cHasLong = countHasLongConst(gLong, label, op, refStartMs, refEndMs);
                long cHasDate = countHasJavaConst(g, label, op, refStart, refEnd);
                long cWhere = executor.executeIterateCount(whereBytecode);
                if (cNat != cHasLong || cNat != cHasDate || cNat != cWhere) {
                    throw new IllegalStateException(String.format(
                            "PARITY MISMATCH %s: nat=%d, hasLong=%d, hasDate=%d, where=%d",
                            op, cNat, cHasLong, cHasDate, cWhere));
                }
                expected = cNat;
                sink = cNat;
            }

            double[] natS = new double[TIMED_ITERATIONS];
            double[] hasLS = new double[TIMED_ITERATIONS];
            double[] hasDS = new double[TIMED_ITERATIONS];
            double[] whrS = new double[TIMED_ITERATIONS];

            for (int i = 0; i < TIMED_ITERATIONS; i++) {
                long t0 = System.nanoTime();
                sink = countNativeConst(g, label, op, refEdge);
                natS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = countHasLongConst(gLong, label, op, refStartMs, refEndMs);
                hasLS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = countHasJavaConst(g, label, op, refStart, refEnd);
                hasDS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = executor.executeIterateCount(whereBytecode);
                whrS[i] = (System.nanoTime() - t0) / 1e6;
            }

            double mNat = median(natS);
            double mHasL = median(hasLS);
            double mHasD = median(hasDS);
            double mWhr = median(whrS);

            System.out.printf("%-18s | %,10d | %10.2f | %10.2f | %10.2f | %10.2f | %7.2fx | %7.2fx | %7.2fx%n",
                    op.name(), expected, mNat, mHasL, mHasD, mWhr, mHasL / mNat, mHasD / mNat, mWhr / mNat);
        }

        // Part B: Cross-Element Variable-Binding Queries (where("e2", TemporalP.*("e1")))
        List<Object> seedIds = selectVariableBindingSeeds(graph, label, 200_000L);
        long total2HopPairs = g.V(seedIds.toArray()).outE(label).inV().outE(label).count().next();
        System.out.printf("%n--- PART B: Cross-Element Variable-Binding (where(\"e2\", op(\"e1\")), %d seeds, %,d 2-hop pairs) ---%n",
                seedIds.size(), total2HopPairs);
        System.out.printf("%-18s | %10s | %12s | %12s | %12s | %9s | %9s%n",
                "Operator", "Matches", "Native(ms)", "whr-Long(ms)", "whr-Date(ms)", "wLng/Nat", "wDat/Nat");

        Object[] seedArr = seedIds.toArray();
        for (TemporalQuerySpec.AllenOperator op : OPS) {
            long expected = -1;
            for (int w = 0; w < WARMUP_ITERATIONS; w++) {
                long cNat = countNativeVarBind(g, seedArr, label, op);
                long cWhrL = countVanillaWhereByVarBindLong(gLong, seedArr, label, op);
                long cWhrD = countVanillaWhereByVarBind(g, seedArr, label, op);
                if (cNat != cWhrL || cNat != cWhrD) {
                    throw new IllegalStateException(String.format(
                            "VAR-BIND PARITY MISMATCH %s: nat=%d vs whereLong=%d vs whereDate=%d", op, cNat, cWhrL, cWhrD));
                }
                expected = cNat;
                sink = cNat;
            }

            double[] natS = new double[TIMED_ITERATIONS];
            double[] whrLS = new double[TIMED_ITERATIONS];
            double[] whrDS = new double[TIMED_ITERATIONS];
            for (int i = 0; i < TIMED_ITERATIONS; i++) {
                long t0 = System.nanoTime();
                sink = countNativeVarBind(g, seedArr, label, op);
                natS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = countVanillaWhereByVarBindLong(gLong, seedArr, label, op);
                whrLS[i] = (System.nanoTime() - t0) / 1e6;

                t0 = System.nanoTime();
                sink = countVanillaWhereByVarBind(g, seedArr, label, op);
                whrDS[i] = (System.nanoTime() - t0) / 1e6;
            }

            double mNat = median(natS);
            double mWhrL = median(whrLS);
            double mWhrD = median(whrDS);
            System.out.printf("%-18s | %,10d | %12.2f | %12.2f | %12.2f | %8.2fx | %8.2fx%n",
                    op.name(), expected, mNat, mWhrL, mWhrD, mWhrL / mNat, mWhrD / mNat);
        }

        gLong.close();
        longGraph.close();
        g.close();
        graph.close();
    }

    private static long countNativeConst(GraphTraversalSource g, String label,
                                         TemporalQuerySpec.AllenOperator op, Edge refEdge) {
        GraphTraversal<Edge, Edge> t = g.E().hasLabel(label);
        switch (op) {
            case temporalBefore:   t = t.temporalBefore(refEdge); break;
            case temporalAfter:    t = t.temporalAfter(refEdge); break;
            case temporalOverlaps: t = t.temporalOverlaps(refEdge); break;
            case temporalDuring:   t = t.temporalDuring(refEdge); break;
            default: throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static long countHasLongConst(GraphTraversalSource g, String label,
                                          TemporalQuerySpec.AllenOperator op, long refStartMs, long refEndMs) {
        GraphTraversal<Edge, Edge> t = g.E().hasLabel(label);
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
                throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static long countHasJavaConst(GraphTraversalSource g, String label,
                                          TemporalQuerySpec.AllenOperator op, Date refStart, Date refEnd) {
        GraphTraversal<Edge, Edge> t = g.E().hasLabel(label);
        switch (op) {
            case temporalBefore:
                t = t.has("endTime", P.lt(refStart));
                break;
            case temporalAfter:
                t = t.has("startTime", P.gt(refEnd));
                break;
            case temporalOverlaps:
                // Exact strict Allen overlaps: s < refStart && e < refEnd && e > refStart
                t = t.has("startTime", P.lt(refStart))
                     .has("endTime", P.gt(refStart).and(P.lt(refEnd)));
                break;
            case temporalDuring:
                // Exact strict Allen during: s > refStart && e < refEnd
                t = t.has("startTime", P.gt(refStart))
                     .has("endTime", P.lt(refEnd));
                break;
            default:
                throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static String buildHasGroovy(String label, TemporalQuerySpec.AllenOperator op,
                                         long refStartMs, long refEndMs) {
        String s = "new java.util.Date(" + refStartMs + "L)";
        String e = "new java.util.Date(" + refEndMs + "L)";
        switch (op) {
            case temporalBefore:
                return String.format("g.E().hasLabel('%s').has('endTime', P.lt(%s))", label, s);
            case temporalAfter:
                return String.format("g.E().hasLabel('%s').has('startTime', P.gt(%s))", label, e);
            case temporalOverlaps:
                return String.format("g.E().hasLabel('%s').has('startTime', P.lt(%s)).has('endTime', P.gt(%s).and(P.lt(%s)))",
                        label, s, s, e);
            case temporalDuring:
                return String.format("g.E().hasLabel('%s').has('startTime', P.gt(%s)).has('endTime', P.lt(%s))",
                        label, s, e);
            default:
                throw new IllegalArgumentException(op.name());
        }
    }

    private static long countNativeVarBind(GraphTraversalSource g, Object[] seedIds, String label,
                                           TemporalQuerySpec.AllenOperator op) {
        GraphTraversal<Vertex, Edge> t = g.V(seedIds).outE(label).as("e1").inV().outE(label).as("e2");
        switch (op) {
            case temporalBefore:   t = t.where("e2", TemporalP.precedes("e1")); break;
            case temporalAfter:    t = t.where("e2", TemporalP.succeeds("e1")); break;
            case temporalOverlaps: t = t.where("e2", TemporalP.overlaps("e1")); break;
            case temporalDuring:   t = t.where("e2", TemporalP.during("e1")); break;
            default: throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static long countVanillaWhereByVarBindLong(GraphTraversalSource g, Object[] seedIds, String label,
                                                       TemporalQuerySpec.AllenOperator op) {
        GraphTraversal<Vertex, Edge> t = g.V(seedIds).outE(label).as("e1").inV().outE(label).as("e2");
        switch (op) {
            case temporalBefore:
                t = t.where("e2", P.lt("e1")).by("endMs").by("startMs");
                break;
            case temporalAfter:
                t = t.where("e2", P.gt("e1")).by("startMs").by("endMs");
                break;
            case temporalOverlaps:
                t = t.where("e2", P.lt("e1")).by("startMs").by("startMs")
                     .where("e2", P.gt("e1")).by("endMs").by("startMs")
                     .where("e2", P.lt("e1")).by("endMs").by("endMs");
                break;
            case temporalDuring:
                t = t.where("e2", P.gt("e1")).by("startMs").by("startMs")
                     .where("e2", P.lt("e1")).by("endMs").by("endMs");
                break;
            default:
                throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static long countVanillaWhereByVarBind(GraphTraversalSource g, Object[] seedIds, String label,
                                                   TemporalQuerySpec.AllenOperator op) {
        GraphTraversal<Vertex, Edge> t = g.V(seedIds).outE(label).as("e1").inV().outE(label).as("e2");
        switch (op) {
            case temporalBefore:
                t = t.where("e2", P.lt("e1")).by("endTime").by("startTime");
                break;
            case temporalAfter:
                t = t.where("e2", P.gt("e1")).by("startTime").by("endTime");
                break;
            case temporalOverlaps:
                t = t.where("e2", P.lt("e1")).by("startTime").by("startTime")
                     .where("e2", P.gt("e1")).by("endTime").by("startTime")
                     .where("e2", P.lt("e1")).by("endTime").by("endTime");
                break;
            case temporalDuring:
                t = t.where("e2", P.gt("e1")).by("startTime").by("startTime")
                     .where("e2", P.lt("e1")).by("endTime").by("endTime");
                break;
            default:
                throw new IllegalArgumentException(op.name());
        }
        long count = 0;
        while (t.hasNext()) { t.next(); count++; }
        return count;
    }

    private static List<Object> selectVariableBindingSeeds(TinkerGraph graph, String label, long targetPairs) {
        // Deterministically pick vertices sorted by out-degree (descending, skipping top ultra-hubs if huge)
        List<Vertex> verts = new ArrayList<>();
        graph.vertices().forEachRemaining(verts::add);
        verts.sort(Comparator.comparing(v -> v.id().toString()));

        List<Object> seeds = new ArrayList<>();
        long accum = 0;
        for (Vertex v : verts) {
            long twoHop = 0;
            Iterator<Edge> e1It = v.edges(org.apache.tinkerpop.gremlin.structure.Direction.OUT, label);
            while (e1It.hasNext()) {
                Vertex mid = e1It.next().inVertex();
                Iterator<Edge> e2It = mid.edges(org.apache.tinkerpop.gremlin.structure.Direction.OUT, label);
                while (e2It.hasNext()) { e2It.next(); twoHop++; }
                if (twoHop > 50_000) break;
            }
            if (twoHop > 0 && twoHop <= 50_000) {
                seeds.add(v.id());
                accum += twoHop;
                if (accum >= targetPairs) break;
            }
        }
        return seeds;
    }

    private static Edge selectReferenceEdge(GraphTraversalSource g, String label) {
        Iterator<Edge> it = g.E().hasLabel(label);
        while (it.hasNext()) {
            Edge e = it.next();
            Lifetime lt = Lifetime.getLifetimeFromProperties(e);
            if (lt != null && !lt.isEmpty() && lt.getStartMillis() < lt.getEndMillis()) {
                return e;
            }
        }
        throw new IllegalStateException("No valid reference edge");
    }

    private static long[] loadFlights(TinkerGraph graph, TinkerGraph longGraph, String path) throws Exception {
        Map<String, Vertex> airports = new HashMap<>(16_000);
        Map<String, Vertex> airportsL = new HashMap<>(16_000);
        long count = 0;
        long nextVid = 0;
        try (BufferedReader br = new BufferedReader(new FileReader(path), 65536)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split(",");
                if (parts.length < 9) continue;
                String origin = parts[5];
                String dest = parts[6];
                if (origin.isEmpty() || dest.isEmpty()) continue;
                Instant start = parseInstant(parts[7]);
                Instant end = parseInstant(parts[8]);
                if (start == null || end == null || end.toEpochMilli() < start.toEpochMilli()) continue;
                long sMs = start.toEpochMilli();
                long eMs = end.toEpochMilli();
                Vertex u = airports.get(origin);
                Vertex uL = airportsL.get(origin);
                if (u == null) {
                    long vid = nextVid++;
                    u = graph.addVertex(T.id, vid, T.label, "Airport");
                    uL = longGraph.addVertex(T.id, vid, T.label, "Airport");
                    airports.put(origin, u);
                    airportsL.put(origin, uL);
                }
                Vertex v = airports.get(dest);
                Vertex vL = airportsL.get(dest);
                if (v == null) {
                    long vid = nextVid++;
                    v = graph.addVertex(T.id, vid, T.label, "Airport");
                    vL = longGraph.addVertex(T.id, vid, T.label, "Airport");
                    airports.put(dest, v);
                    airportsL.put(dest, vL);
                }
                Edge e = u.addEdge("flight", v);
                Lifetime.from(sMs, eMs).attachTo(e);
                uL.addEdge("flight", vL, "startMs", sMs, "endMs", eMs);
                count++;
            }
        }
        return new long[]{airports.size(), count};
    }

    private static long[] loadSF10(TinkerGraph graph, TinkerGraph longGraph, String path) throws Exception {
        Map<String, Vertex> persons = new HashMap<>(100_000);
        Map<String, Vertex> personsL = new HashMap<>(100_000);
        long nextVid = 0;
        File[] personFiles = new File(path, "Person").listFiles((d, n) -> n.endsWith(".csv"));
        if (personFiles != null) {
            for (File f : personFiles) {
                try (BufferedReader br = new BufferedReader(new FileReader(f), 65536)) {
                    br.readLine();
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] parts = line.split("\\|");
                        if (parts.length < 4) continue;
                        long vid = nextVid++;
                        persons.put(parts[3], graph.addVertex(T.id, vid, T.label, "Person"));
                        personsL.put(parts[3], longGraph.addVertex(T.id, vid, T.label, "Person"));
                    }
                }
            }
        }
        long edges = 0;
        File[] knowsFiles = new File(path, "Person_knows_Person").listFiles((d, n) -> n.endsWith(".csv"));
        if (knowsFiles != null) {
            for (File f : knowsFiles) {
                try (BufferedReader br = new BufferedReader(new FileReader(f), 65536)) {
                    br.readLine();
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] parts = line.split("\\|");
                        if (parts.length < 5) continue;
                        String k1 = parts[3].trim();
                        String k2 = parts[4].trim();
                        Vertex v1 = persons.get(k1);
                        Vertex v2 = persons.get(k2);
                        if (v1 == null || v2 == null) continue;
                        Instant start = parseInstant(parts[0]);
                        Instant end = parseInstant(parts[1]);
                        if (start == null || end == null || !start.isBefore(end)) continue;
                        long sMs = start.toEpochMilli();
                        long eMs = end.toEpochMilli();
                        Edge e = v1.addEdge("knows", v2);
                        Lifetime.from(sMs, eMs).attachTo(e);
                        personsL.get(k1).addEdge("knows", personsL.get(k2), "startMs", sMs, "endMs", eMs);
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
        try { return OffsetDateTime.parse(trimmed, CSV_DATE_FORMATTER).toInstant(); } catch (Exception ignored) {}
        try { return OffsetDateTime.parse(trimmed, ISO_DATE_FORMATTER).toInstant(); } catch (Exception ignored) {}
        try { return Instant.parse(trimmed); } catch (Exception ignored) { return null; }
    }

    private static double median(double[] arr) {
        Arrays.sort(arr);
        int n = arr.length;
        return (n % 2 == 1) ? arr[n / 2] : 0.5 * (arr[n / 2 - 1] + arr[n / 2]);
    }
}
