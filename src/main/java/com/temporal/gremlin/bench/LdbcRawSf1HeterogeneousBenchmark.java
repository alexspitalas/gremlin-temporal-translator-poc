package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.Scope;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Column;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.step.sideEffect.TinkerGraphStep;
import org.apache.tinkerpop.gremlin.tinkergraph.process.traversal.strategy.optimization.TemporalIndexOptimizationStrategy;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Full Untrimmed Official LDBC SNB (snb-raw SF1) Heterogeneous Benchmark.
 *
 * Loads ALL 18 official tables from https://datasets.ldbcouncil.org/snb-raw-ducklake/sf1.ducklake:
 *   - 8 Vertex labels (3,727,429 vertices):
 *       Static (UNBOUNDED): Organisation, Place, Tag, TagClass
 *       Dynamic ([creationDate, deletionDate)): Person, Forum, Post, Comment
 *   - 15 Edge labels (~20.2M edges):
 *       Static (UNBOUNDED): isLocatedIn (Org->Place), isPartOf (Place->Place),
 *                           hasType (Tag->TagClass), isSubclassOf (TagClass->TagClass)
 *       Dynamic ([creationDate, deletionDate)):
 *         knows, hasMember, hasTag, hasInterest, likes, studyAt, workAt,
 *         hasModerator, hasCreator, containerOf, replyOf, isLocatedIn (Person/Post/Comment->Place)
 *
 * Modes (run in isolated 48-64 GB JVM forks for zero cross-graph GC interference):
 *   native      : Native T-TinkerPop scans, 2-hop heterogeneous variable-binding, and historical views
 *   has-long    : Clean vanilla TinkerGraph (primitive Long startMs/endMs only) with folded has() & where().by()
 *   where-by    : General translator where().by() lowering on clean vanilla TinkerGraph
 *   indexed     : Full untrimmed SF1 with TemporalTinkerIndex (Cost-Based vs. Rule-Based on real deletion skew)
 */
public class LdbcRawSf1HeterogeneousBenchmark {

    private static final String DEFAULT_DIR = "datasets/ldbc_snb_raw_sf1";
    private static int WARMUP_ITERS = 20;
    private static int TIMED_ITERS  = 15;
    private static volatile long sink;

    // Reference interval: 2011-06-01T00:00:00Z to 2012-06-01T00:00:00Z (non-trivial matches across all 4 ops)
    private static final long REF_START = LocalDateTime.of(2011, 6, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
    private static final long REF_END   = LocalDateTime.of(2012, 6, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
    private static final long EARLY_CUTOFF = LocalDateTime.of(2011, 3, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
    private static final long SNAP_TIME = LocalDateTime.of(2011, 9, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();

    private static final DateTimeFormatter TS_FMT = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart().appendFraction(ChronoField.MILLI_OF_SECOND, 1, 3, true).optionalEnd()
            .toFormatter();

    private static final String START_MS = "startMs";
    private static final String END_MS   = "endMs";

    private static class LoadedGraph {
        final TinkerGraph graph;
        final Object[] samplePersonIds; // deterministic 150-Person seeds for ~200K-300K heterogeneous 2-hop pairs
        final long vertexCount;
        final long edgeCount;
        final double loadSec;

        LoadedGraph(TinkerGraph graph, Object[] samplePersonIds, long vertexCount, long edgeCount, double loadSec) {
            this.graph = graph;
            this.samplePersonIds = samplePersonIds;
            this.vertexCount = vertexCount;
            this.edgeCount = edgeCount;
            this.loadSec = loadSec;
        }
    }

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        String mode = args.length >= 1 ? args[0].toLowerCase(Locale.ROOT) : "native";
        String dir  = DEFAULT_DIR;
        for (int i = 1; i < args.length; i++) {
            if ("--parity-only".equalsIgnoreCase(args[i])) {
                WARMUP_ITERS = 1;
                TIMED_ITERS = 1;
            } else {
                dir = args[i];
            }
        }

        boolean nativeMode = "native".equals(mode) || "indexed".equals(mode) || "multihop-native".equals(mode);
        boolean createIndex = "indexed".equals(mode);

        System.out.printf("====================================================================================================%n");
        System.out.printf("  FULL UNTRIMMED LDBC SNB RAW SF1 HETEROGENEOUS BENCHMARK (mode=%s)%n", mode);
        System.out.printf("====================================================================================================%n");

        LoadedGraph lg = loadFullSf1(dir, nativeMode, createIndex);
        System.out.printf("LOADED|mode=%s|vertices=%d|edges=%d|loadSec=%.2f|seedPersons=%d%n",
                mode, lg.vertexCount, lg.edgeCount, lg.loadSec, lg.samplePersonIds.length);

        gcStabilize();
        GraphTraversalSource g = lg.graph.traversal();

        if ("native".equals(mode)) {
            runNativeSuite(g, lg.samplePersonIds);
        } else if ("has-long".equals(mode)) {
            runHasLongSuite(g, lg.samplePersonIds);
        } else if ("where-by".equals(mode)) {
            runWhereBySuite(g);
        } else if ("indexed".equals(mode)) {
            runIndexedSuite(lg.graph, g);
        } else if ("multihop-native".equals(mode)) {
            runMultiHopNativeSuite(g, lg.samplePersonIds);
        } else if ("multihop-has-long".equals(mode)) {
            runMultiHopHasLongSuite(g, lg.samplePersonIds);
        } else {
            throw new IllegalArgumentException("Unknown mode: " + mode);
        }

        g.close();
        lg.graph.close();
    }

    private static void runNativeSuite(GraphTraversalSource g, Object[] seedPersons) {
        Lifetime refLt = Lifetime.from(REF_START, REF_END);

        // (A) Label-filtered constant-reference scans on hasMember (3.26M edges inside 20.2M heterogeneous graph)
        bench("A_hasMember_Before",   () -> g.E().hasLabel("hasMember").temporalBefore(refLt).count().next());
        bench("A_hasMember_After",    () -> g.E().hasLabel("hasMember").temporalAfter(refLt).count().next());
        bench("A_hasMember_Overlaps", () -> g.E().hasLabel("hasMember").temporalOverlaps(refLt).count().next());
        bench("A_hasMember_During",   () -> g.E().hasLabel("hasMember").temporalDuring(refLt).count().next());

        // (B) Heterogeneous multi-label 2-hop variable binding: Person -knows-> Person -likes-> Post/Comment
        bench("B_2Hop_Before",   () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2").where("e2", TemporalP.precedes("e1")).count().next());
        bench("B_2Hop_After",    () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2").where("e2", TemporalP.succeeds("e1")).count().next());
        bench("B_2Hop_Overlaps", () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2").where("e2", TemporalP.overlaps("e1")).count().next());
        bench("B_2Hop_During",   () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2").where("e2", TemporalP.during("e1")).count().next());

        // (C) Mixed Static + Dynamic Historical Views (window / atTime vs. manual filter chains)
        Date wS = new Date(REF_START), wE = new Date(REF_END), snap = new Date(SNAP_TIME);
        Lifetime wLt = Lifetime.from(REF_START, REF_END);

        long cMixWin = g.V().hasLabel("Person").window(wS, wE).out("isLocatedIn").count().next();
        long cMixMan = g.V().hasLabel("Person").temporalIntersects(wLt).outE("isLocatedIn").temporalIntersects(wLt).inV().temporalIntersects(wLt).count().next();
        if (cMixWin != cMixMan) throw new IllegalStateException("Mixed static/dynamic view parity mismatch: " + cMixWin + " vs " + cMixMan);

        long cDynWin = g.V().hasLabel("Forum").window(wS, wE).out("hasMember").count().next();
        long cDynMan = g.V().hasLabel("Forum").temporalIntersects(wLt).outE("hasMember").temporalIntersects(wLt).inV().temporalIntersects(wLt).count().next();
        if (cDynWin != cDynMan) throw new IllegalStateException("Dynamic view parity mismatch: " + cDynWin + " vs " + cDynMan);

        bench("C_MixStaticView_Win",    () -> g.V().hasLabel("Person").window(wS, wE).out("isLocatedIn").count().next());
        bench("C_MixStaticView_Manual", () -> g.V().hasLabel("Person").temporalIntersects(wLt).outE("isLocatedIn").temporalIntersects(wLt).inV().temporalIntersects(wLt).count().next());
        bench("C_DynForumMember_Win",   () -> g.V().hasLabel("Forum").window(wS, wE).out("hasMember").count().next());
        bench("C_DynForumMember_Manual",() -> g.V().hasLabel("Forum").temporalIntersects(wLt).outE("hasMember").temporalIntersects(wLt).inV().temporalIntersects(wLt).count().next());
        bench("C_SnapPersonKnows",      () -> g.V().hasLabel("Person").atTime(snap).out("knows").count().next());
    }

    private static void runHasLongSuite(GraphTraversalSource g, Object[] seedPersons) {
        // (A) Folded primitive-Long has() scans on clean vanilla TinkerGraph
        bench("A_hasMember_Before",   () -> g.E().hasLabel("hasMember").has(END_MS, P.lt(REF_START)).count().next());
        bench("A_hasMember_After",    () -> g.E().hasLabel("hasMember").has(START_MS, P.gt(REF_END)).count().next());
        bench("A_hasMember_Overlaps", () -> g.E().hasLabel("hasMember").has(START_MS, P.lt(REF_START)).has(END_MS, P.gt(REF_START)).has(END_MS, P.lt(REF_END)).count().next());
        bench("A_hasMember_During",   () -> g.E().hasLabel("hasMember").has(START_MS, P.gt(REF_START)).has(END_MS, P.lt(REF_END)).count().next());

        // (B) Unavoidable where().by() cross-element variable binding on primitive Long properties
        bench("B_2Hop_Before",   () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2")
                .where("e2", P.lt("e1")).by(END_MS).by(START_MS).count().next());
        bench("B_2Hop_After",    () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2")
                .where("e2", P.gt("e1")).by(START_MS).by(END_MS).count().next());
        bench("B_2Hop_Overlaps", () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2")
                .where("e2", P.lt("e1")).by(START_MS).by(START_MS)
                .where("e2", P.gt("e1")).by(END_MS).by(START_MS)
                .where("e2", P.lt("e1")).by(END_MS).by(END_MS).count().next());
        bench("B_2Hop_During",   () -> g.V(seedPersons).outE("knows").as("e1").inV().outE("likes").as("e2")
                .where("e2", P.gt("e1")).by(START_MS).by(START_MS)
                .where("e2", P.lt("e1")).by(END_MS).by(END_MS).count().next());
    }

    private static void runWhereBySuite(GraphTraversalSource g) {
        // General where().by() lowering with a reference edge carrying REF_START/REF_END
        Vertex ru = g.getGraph().addVertex(T.label, "RefNode");
        Vertex rv = g.getGraph().addVertex(T.label, "RefNode");
        Edge ref = ru.addEdge("ref", rv, START_MS, REF_START, END_MS, REF_END);

        bench("A_hasMember_Before",   () -> g.E(ref.id()).as("r").E().hasLabel("hasMember").as("e")
                .where("e", P.lt("r")).by(END_MS).by(START_MS).count().next());
        bench("A_hasMember_After",    () -> g.E(ref.id()).as("r").E().hasLabel("hasMember").as("e")
                .where("e", P.gt("r")).by(START_MS).by(END_MS).count().next());
        bench("A_hasMember_Overlaps", () -> g.E(ref.id()).as("r").E().hasLabel("hasMember").as("e")
                .where("e", P.lt("r")).by(START_MS).by(START_MS)
                .where("e", P.gt("r")).by(END_MS).by(START_MS)
                .where("e", P.lt("r")).by(END_MS).by(END_MS).count().next());
        bench("A_hasMember_During",   () -> g.E(ref.id()).as("r").E().hasLabel("hasMember").as("e")
                .where("e", P.gt("r")).by(START_MS).by(START_MS)
                .where("e", P.lt("r")).by(END_MS).by(END_MS).count().next());
    }

    private static void runIndexedSuite(TinkerGraph graph, GraphTraversalSource gCost) {
        GraphTraversalSource gRule = graph.traversal()
                .withStrategies(TemporalIndexOptimizationStrategy.build().costBased(false).create());
        GraphTraversalSource gNoIdx = graph.traversal()
                .withoutStrategies(TemporalIndexOptimizationStrategy.class);

        Lifetime earlyRef = Lifetime.from(EARLY_CUTOFF, REF_END);
        Lifetime broadRef = Lifetime.from(REF_START, REF_END);

        // 1. Selective early-deletion end-anchored probe: temporalBefore(2011-03-01) across ALL 21.14M edges
        GraphTraversal<Edge, Long> t1 = gCost.E().temporalBefore(earlyRef).count();
        long c1Cost = t1.next();
        boolean p1Indexed = ((TinkerGraphStep<?, ?>) t1.asAdmin().getStartStep()).wasLastExecutionTemporalIndexed();
        long c1Rule = gRule.E().temporalBefore(earlyRef).count().next();
        long c1Scan = gNoIdx.E().temporalBefore(earlyRef).count().next();
        if (c1Cost != c1Rule || c1Cost != c1Scan) throw new IllegalStateException("Idx parity mismatch (earlyBefore)");
        System.out.printf("PLAN|D_Idx_EarlyBefore_Cost|path=%s|matches=%d%n", p1Indexed ? "INDEX" : "SCAN", c1Cost);

        bench("D_Idx_EarlyBefore_Cost", () -> gCost.E().temporalBefore(earlyRef).count().next());
        bench("D_Idx_EarlyBefore_Rule", () -> gRule.E().temporalBefore(earlyRef).count().next());
        bench("D_Idx_EarlyBefore_Scan", () -> gNoIdx.E().temporalBefore(earlyRef).count().next());

        // 2. High-selectivity broad temporalIntersects(2011-06..2012-06) across ALL 21.14M edges (incl. static UNBOUNDED!)
        GraphTraversal<Edge, Long> t2 = gCost.E().temporalIntersects(broadRef).count();
        long c2Cost = t2.next();
        boolean p2Indexed = ((TinkerGraphStep<?, ?>) t2.asAdmin().getStartStep()).wasLastExecutionTemporalIndexed();
        long c2Rule = gRule.E().temporalIntersects(broadRef).count().next();
        long c2Scan = gNoIdx.E().temporalIntersects(broadRef).count().next();
        if (c2Cost != c2Rule || c2Cost != c2Scan) throw new IllegalStateException("Idx parity mismatch (broadIntersects)");
        System.out.printf("PLAN|D_Idx_BroadIntersects_Cost|path=%s|matches=%d%n", p2Indexed ? "INDEX" : "SCAN", c2Cost);

        bench("D_Idx_BroadIntersects_Cost", () -> gCost.E().temporalIntersects(broadRef).count().next());
        bench("D_Idx_BroadIntersects_Rule", () -> gRule.E().temporalIntersects(broadRef).count().next());
        bench("D_Idx_BroadIntersects_Scan", () -> gNoIdx.E().temporalIntersects(broadRef).count().next());
    }

    @SuppressWarnings("unchecked")
    private static void runMultiHopNativeSuite(GraphTraversalSource g, Object[] seedPersons) {
        Date wS = new Date(REF_START), wE = new Date(REF_END), snap = new Date(SNAP_TIME);

        // Q1: 3-hop windowed social-interest aggregation across dynamic knows/likes and static Tag
        bench("E_Q1_3HopWinTagAgg", () -> sumMapValues((Map<Object, Long>) g.V(seedPersons)
                .window(wS, wE)
                .out("knows").out("likes").out("hasTag")
                .groupCount().next()));

        // Q2: 3-hop cross-element Allen TemporalP.during(knows) + Tag groupCount + Top-10 ranking
        bench("E_Q2_2HopDuringTopK", () -> sumMapValues((Map<Object, Long>) g.V(seedPersons)
                .outE("knows").as("k").inV()
                .outE("likes").as("l").where("l", TemporalP.during("k"))
                .inV().out("hasTag")
                .groupCount().order(Scope.local).by(Column.values, Order.desc).limit(Scope.local, 10).next()));

        // Q3: Full-graph point-in-time snapshot mixing dynamic Forum/Person with static Place + Top-10 ranking
        bench("E_Q3_SnapForumPlaceTopK", () -> sumMapValues((Map<Object, Long>) g.V().hasLabel("Forum")
                .atTime(snap)
                .out("hasMember").out("isLocatedIn")
                .groupCount().order(Scope.local).by(Column.values, Order.desc).limit(Scope.local, 10).next()));
    }

    @SuppressWarnings("unchecked")
    private static void runMultiHopHasLongSuite(GraphTraversalSource g, Object[] seedPersons) {
        // Fair primitive-Long translator equivalents (explicit per-hop boundary predicates)
        bench("E_Q1_3HopWinTagAgg", () -> sumMapValues((Map<Object, Long>) g.V(seedPersons)
                .has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START))
                .outE("knows").has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START)).inV()
                .has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START))
                .outE("likes").has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START)).inV()
                .has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START))
                .outE("hasTag").has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START)).inV()
                .has(START_MS, P.lt(REF_END)).has(END_MS, P.gt(REF_START))
                .groupCount().next()));

        bench("E_Q2_2HopDuringTopK", () -> sumMapValues((Map<Object, Long>) g.V(seedPersons)
                .outE("knows").as("k").inV()
                .outE("likes").as("l")
                .where("l", P.gt("k")).by(START_MS).by(START_MS)
                .where("l", P.lt("k")).by(END_MS).by(END_MS)
                .inV().out("hasTag")
                .groupCount().order(Scope.local).by(Column.values, Order.desc).limit(Scope.local, 10).next()));

        bench("E_Q3_SnapForumPlaceTopK", () -> sumMapValues((Map<Object, Long>) g.V().hasLabel("Forum")
                .has(START_MS, P.lte(SNAP_TIME)).has(END_MS, P.gt(SNAP_TIME))
                .outE("hasMember").has(START_MS, P.lte(SNAP_TIME)).has(END_MS, P.gt(SNAP_TIME)).inV()
                .has(START_MS, P.lte(SNAP_TIME)).has(END_MS, P.gt(SNAP_TIME))
                .outE("isLocatedIn").has(START_MS, P.lte(SNAP_TIME)).has(END_MS, P.gt(SNAP_TIME)).inV()
                .has(START_MS, P.lte(SNAP_TIME)).has(END_MS, P.gt(SNAP_TIME))
                .groupCount().order(Scope.local).by(Column.values, Order.desc).limit(Scope.local, 10).next()));
    }

    private static long sumMapValues(Map<Object, Long> m) {
        long s = 0L;
        for (Long v : m.values()) s += v;
        return s;
    }

    private static void bench(String name, LongSupplier op) {
        long check = 0;
        for (int w = 0; w < WARMUP_ITERS; w++) {
            check = op.getAsLong();
            sink = check;
        }
        double[] samples = new double[TIMED_ITERS];
        for (int i = 0; i < TIMED_ITERS; i++) {
            long t0 = System.nanoTime();
            long r = op.getAsLong();
            samples[i] = (System.nanoTime() - t0) / 1e6;
            if (r != check) throw new IllegalStateException("Non-deterministic count on " + name);
            sink = r;
        }
        Arrays.sort(samples);
        double med = samples[TIMED_ITERS / 2];
        double iqr = samples[(TIMED_ITERS * 3) / 4] - samples[TIMED_ITERS / 4];
        double relIqr = med > 1e-6 ? (iqr / med) * 100.0 : 0.0;
        System.out.printf(Locale.US, "RES|%-26s|matches=%10d|medMs=%9.2f|relIQR=%4.1f%%%n", name, check, med, relIqr);
        System.out.flush();
    }

    private static LoadedGraph loadFullSf1(String dir, boolean nativeMode, boolean createIndex) throws Exception {
        long t0 = System.nanoTime();
        TinkerGraph graph = TinkerGraph.open();
        if (createIndex) {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
        }

        // Static vertices (UNBOUNDED)
        Map<Long, Vertex> places   = new HashMap<>(2_048);
        Map<Long, Vertex> orgs     = new HashMap<>(12_000);
        Map<Long, Vertex> tagCls   = new HashMap<>(128);
        Map<Long, Vertex> tags     = new HashMap<>(24_000);

        // Dynamic vertices ([creationMs, deletionMs))
        Map<Long, Vertex> persons  = new HashMap<>(16_384);
        Map<Long, Vertex> forums   = new HashMap<>(150_000);
        Map<Long, Vertex> posts    = new HashMap<>(1_600_000);
        Map<Long, Vertex> comments = new HashMap<>(3_200_000);

        List<long[]> placePartOf = new ArrayList<>(2_048);
        List<long[]> orgLoc      = new ArrayList<>(10_000);
        List<long[]> tcSub       = new ArrayList<>(128);
        List<long[]> tagType     = new ArrayList<>(20_000);

        long vCount = 0, eCount = 0;

        // 1. Place (id|name|type|PartOfPlaceId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Place.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 4);
                long id = Long.parseLong(p[0]);
                Vertex v = addStaticVertex(graph, "Place", nativeMode);
                places.put(id, v);
                vCount++;
                if (!p[3].isEmpty()) placePartOf.add(new long[]{id, Long.parseLong(p[3])});
            }
        }
        for (long[] pair : placePartOf) {
            Vertex u = places.get(pair[0]), w = places.get(pair[1]);
            if (u != null && w != null) { addStaticEdge(u, "isPartOf", w, nativeMode); eCount++; }
        }
        placePartOf.clear();

        // 2. Organisation (id|type|name|LocationPlaceId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Organisation.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 4);
                long id = Long.parseLong(p[0]);
                Vertex v = addStaticVertex(graph, "Organisation", nativeMode);
                orgs.put(id, v);
                vCount++;
                if (!p[3].isEmpty()) orgLoc.add(new long[]{id, Long.parseLong(p[3])});
            }
        }
        for (long[] pair : orgLoc) {
            Vertex u = orgs.get(pair[0]), w = places.get(pair[1]);
            if (u != null && w != null) { addStaticEdge(u, "isLocatedIn", w, nativeMode); eCount++; }
        }
        orgLoc.clear();

        // 3. TagClass (id|name|SubclassOfTagClassId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "TagClass.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 3);
                long id = Long.parseLong(p[0]);
                Vertex v = addStaticVertex(graph, "TagClass", nativeMode);
                tagCls.put(id, v);
                vCount++;
                if (!p[2].isEmpty()) tcSub.add(new long[]{id, Long.parseLong(p[2])});
            }
        }
        for (long[] pair : tcSub) {
            Vertex u = tagCls.get(pair[0]), w = tagCls.get(pair[1]);
            if (u != null && w != null) { addStaticEdge(u, "isSubclassOf", w, nativeMode); eCount++; }
        }
        tcSub.clear();

        // 4. Tag (id|name|TypeTagClassId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Tag.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 3);
                long id = Long.parseLong(p[0]);
                Vertex v = addStaticVertex(graph, "Tag", nativeMode);
                tags.put(id, v);
                vCount++;
                if (!p[2].isEmpty()) tagType.add(new long[]{id, Long.parseLong(p[2])});
            }
        }
        for (long[] pair : tagType) {
            Vertex u = tags.get(pair[0]), w = tagCls.get(pair[1]);
            if (u != null && w != null) { addStaticEdge(u, "hasType", w, nativeMode); eCount++; }
        }
        tagType.clear();

        // 5. Person (creationMs|deletionMs|explicitlyDeleted|id|LocationCityId)
        List<Object> personIdList = new ArrayList<>(12_000);
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Person.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 5);
                long s = parseTs(p[0]), e = fixEnd(s, parseTs(p[1]));
                long id = Long.parseLong(p[3]);
                Vertex v = addDynamicVertex(graph, "Person", s, e, nativeMode);
                persons.put(id, v);
                personIdList.add(v.id());
                vCount++;
                if (!p[4].isEmpty()) {
                    Vertex city = places.get(Long.parseLong(p[4]));
                    if (city != null) { addDynamicEdge(v, "isLocatedIn", city, s, e, nativeMode); eCount++; }
                }
            }
        }

        // 6. Forum (creationMs|deletionMs|explicitlyDeleted|id|ModeratorPersonId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Forum.csv")), 1 << 16)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 5);
                long s = parseTs(p[0]), e = fixEnd(s, parseTs(p[1]));
                long id = Long.parseLong(p[3]);
                Vertex v = addDynamicVertex(graph, "Forum", s, e, nativeMode);
                forums.put(id, v);
                vCount++;
                if (!p[4].isEmpty()) {
                    Vertex mod = persons.get(Long.parseLong(p[4]));
                    if (mod != null) { addDynamicEdge(v, "hasModerator", mod, s, e, nativeMode); eCount++; }
                }
            }
        }

        // 7. Post (creationMs|deletionMs|explicitlyDeleted|id|CreatorPersonId|ContainerForumId|LocationCountryId)
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Post.csv")), 1 << 18)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 7);
                long s = parseTs(p[0]), e = fixEnd(s, parseTs(p[1]));
                long id = Long.parseLong(p[3]);
                Vertex v = addDynamicVertex(graph, "Post", s, e, nativeMode);
                posts.put(id, v);
                vCount++;
                if (!p[4].isEmpty()) {
                    Vertex cr = persons.get(Long.parseLong(p[4]));
                    if (cr != null) { addDynamicEdge(v, "hasCreator", cr, s, e, nativeMode); eCount++; }
                }
                if (!p[5].isEmpty()) {
                    Vertex fm = forums.get(Long.parseLong(p[5]));
                    if (fm != null) { addDynamicEdge(fm, "containerOf", v, s, e, nativeMode); eCount++; }
                }
                if (!p[6].isEmpty()) {
                    Vertex co = places.get(Long.parseLong(p[6]));
                    if (co != null) { addDynamicEdge(v, "isLocatedIn", co, s, e, nativeMode); eCount++; }
                }
            }
        }

        // 8. Comment (creationMs|deletionMs|explicitlyDeleted|id|CreatorPersonId|LocationCountryId|ParentPostId|ParentCommentId)
        List<long[]> replyToComment = new ArrayList<>(1_300_000);
        try (BufferedReader br = new BufferedReader(new FileReader(new File(dir, "Comment.csv")), 1 << 18)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, 8);
                long s = parseTs(p[0]), e = fixEnd(s, parseTs(p[1]));
                long id = Long.parseLong(p[3]);
                Vertex v = addDynamicVertex(graph, "Comment", s, e, nativeMode);
                comments.put(id, v);
                vCount++;
                if (!p[4].isEmpty()) {
                    Vertex cr = persons.get(Long.parseLong(p[4]));
                    if (cr != null) { addDynamicEdge(v, "hasCreator", cr, s, e, nativeMode); eCount++; }
                }
                if (!p[5].isEmpty()) {
                    Vertex co = places.get(Long.parseLong(p[5]));
                    if (co != null) { addDynamicEdge(v, "isLocatedIn", co, s, e, nativeMode); eCount++; }
                }
                if (!p[6].isEmpty()) {
                    Vertex pp = posts.get(Long.parseLong(p[6]));
                    if (pp != null) { addDynamicEdge(v, "replyOf", pp, s, e, nativeMode); eCount++; }
                } else if (!p[7].isEmpty()) {
                    replyToComment.add(new long[]{id, Long.parseLong(p[7]), s, e});
                }
            }
        }
        for (long[] r : replyToComment) {
            Vertex u = comments.get(r[0]), w = comments.get(r[1]);
            if (u != null && w != null) { addDynamicEdge(u, "replyOf", w, r[2], r[3], nativeMode); eCount++; }
        }
        replyToComment.clear();

        // 9..18 Explicit edge tables
        eCount += loadDynamicEdges(new File(dir, "Person_knows_Person.csv"), "knows", persons, persons, 3, 4, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Forum_hasMember_Person.csv"), "hasMember", forums, persons, 3, 4, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Forum_hasTag_Tag.csv"), "hasTag", forums, tags, 2, 3, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Person_hasInterest_Tag.csv"), "hasInterest", persons, tags, 2, 3, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Person_likes_Post.csv"), "likes", persons, posts, 3, 4, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Person_likes_Comment.csv"), "likes", persons, comments, 3, 4, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Person_studyAt_University.csv"), "studyAt", persons, orgs, 2, 3, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Person_workAt_Company.csv"), "workAt", persons, orgs, 2, 3, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Post_hasTag_Tag.csv"), "hasTag", posts, tags, 2, 3, nativeMode);
        eCount += loadDynamicEdges(new File(dir, "Comment_hasTag_Tag.csv"), "hasTag", comments, tags, 2, 3, nativeMode);

        // Deterministic first 100 Person vertices for heterogeneous 2-hop variable binding
        int seedCount = Math.min(100, personIdList.size());
        Object[] samplePersonIds = new Object[seedCount];
        for (int i = 0; i < seedCount; i++) samplePersonIds[i] = personIdList.get(i);

        double loadSec = (System.nanoTime() - t0) / 1e9;
        return new LoadedGraph(graph, samplePersonIds, vCount, eCount, loadSec);
    }

    private static long loadDynamicEdges(File f, String label, Map<Long, Vertex> srcMap, Map<Long, Vertex> dstMap,
                                         int srcCol, int dstCol, boolean nativeMode) throws Exception {
        long cnt = 0;
        int need = Math.max(srcCol, dstCol) + 1;
        try (BufferedReader br = new BufferedReader(new FileReader(f), 1 << 18)) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                String[] p = splitPipe(line, need);
                Vertex u = srcMap.get(Long.parseLong(p[srcCol]));
                Vertex v = dstMap.get(Long.parseLong(p[dstCol]));
                if (u == null || v == null) continue;
                long s = parseTs(p[0]), e = fixEnd(s, parseTs(p[1]));
                addDynamicEdge(u, label, v, s, e, nativeMode);
                cnt++;
            }
        }
        return cnt;
    }

    private static Vertex addStaticVertex(TinkerGraph graph, String label, boolean nativeMode) {
        return nativeMode
                ? graph.addVertex(T.label, label)
                : graph.addVertex(T.label, label, START_MS, Long.MIN_VALUE, END_MS, Long.MAX_VALUE);
    }

    private static void addStaticEdge(Vertex u, String label, Vertex v, boolean nativeMode) {
        if (nativeMode) {
            u.addEdge(label, v);
        } else {
            u.addEdge(label, v, START_MS, Long.MIN_VALUE, END_MS, Long.MAX_VALUE);
        }
    }

    private static Vertex addDynamicVertex(TinkerGraph graph, String label, long s, long e, boolean nativeMode) {
        if (nativeMode) {
            Vertex v = graph.addVertex(T.label, label);
            Lifetime.from(s, e).attachTo(v);
            return v;
        } else {
            return graph.addVertex(T.label, label, START_MS, s, END_MS, e);
        }
    }

    private static void addDynamicEdge(Vertex u, String label, Vertex v, long s, long e, boolean nativeMode) {
        if (nativeMode) {
            Edge edge = u.addEdge(label, v);
            Lifetime.from(s, e).attachTo(edge);
        } else {
            u.addEdge(label, v, START_MS, s, END_MS, e);
        }
    }

    private static long fixEnd(long s, long e) {
        return e > s ? e : (s + 1L);
    }

    private static long parseTs(String s) {
        return LocalDateTime.parse(s, TS_FMT).toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    private static String[] splitPipe(String line, int maxCols) {
        String[] out = new String[maxCols];
        int col = 0, start = 0, len = line.length();
        for (int i = 0; i < len && col < maxCols; i++) {
            if (line.charAt(i) == '|') {
                out[col++] = line.substring(start, i);
                start = i + 1;
            }
        }
        if (col < maxCols) {
            out[col++] = start <= len ? line.substring(start) : "";
        }
        for (int i = col; i < maxCols; i++) out[i] = "";
        return out;
    }

    private static void gcStabilize() {
        for (int i = 0; i < 3; i++) {
            System.gc();
            try { Thread.sleep(100L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }
    }
}
