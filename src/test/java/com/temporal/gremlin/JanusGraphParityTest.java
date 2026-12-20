package com.temporal.gremlin;

import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.traversal.Temporal;
import org.apache.tinkerpop.gremlin.process.traversal.TemporalP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TemporalPageRank;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.optimization.ExternalTemporalRangeIndexStrategy;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Verifies end-to-end storage-agnostic correctness on unmodified persistent JanusGraph (BerkeleyDB JE),
 * including multi-interval persistence across reopen, DropMode.SOFT/HARD cascades, Allen/Ligozat predicates,
 * temporal views (atTime/window over out, values, has, union, where), tBFS, and TemporalPageRank.
 */
public class JanusGraphParityTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private static JanusGraph openBerkeley(File dir) {
        return JanusGraphFactory.build()
                .set("storage.backend", "berkeleyje")
                .set("storage.directory", dir.getAbsolutePath())
                .open();
    }

    @Test
    public void testPersistentJanusGraphTemporalSemanticsAndTinkerGraphParity() throws Exception {
        File dbDir = tmp.newFolder("jg_parity_db");

        // 1. Write multi-interval vertices, edges, and vertex properties, then commit and close
        JanusGraph jg = openBerkeley(dbDir);
        try {
            GraphTraversalSource g = jg.traversal();
            g.addV("person").property("name", "a").lifetime(100L, 1000L)
                    .lifetimeProperty("role", "engineer", 150L, 400L).iterate();
            g.addV("person").property("name", "b").lifetime(100L, 1000L)
                    .lifetimeProperty("role", "lead", 120L, 300L).iterate();
            g.addV("person").property("name", "c").lifetime(100L, 1000L).iterate();
            g.addV("person").property("name", "d").lifetime(100L, 1000L).iterate();
            g.V().has("person", "name", "a").addE("contact").to(__.V().has("person", "name", "b"))
                    .lifetime(120L, 220L).addInterval(600L, 700L).iterate();
            g.V().has("person", "name", "b").addE("contact").to(__.V().has("person", "name", "c"))
                    .lifetime(500L, 620L).iterate();
            g.V().has("person", "name", "a").addE("contact").to(__.V().has("person", "name", "d"))
                    .lifetime(750L, 850L).iterate();
            jg.tx().commit();
        } finally {
            jg.close();
        }

        // Mirror identical graph in TinkerGraph for exact parity checks
        TinkerGraph tg = TinkerGraph.open();
        GraphTraversalSource gt = tg.traversal();
        Vertex ta = gt.addV("person").property("name", "a").lifetime(100L, 1000L)
                .lifetimeProperty("role", "engineer", 150L, 400L).next();
        Vertex tb = gt.addV("person").property("name", "b").lifetime(100L, 1000L)
                .lifetimeProperty("role", "lead", 120L, 300L).next();
        Vertex tc = gt.addV("person").property("name", "c").lifetime(100L, 1000L).next();
        Vertex td = gt.addV("person").property("name", "d").lifetime(100L, 1000L).next();
        gt.addE("contact").from(ta).to(tb).lifetime(120L, 220L).addInterval(600L, 700L).iterate();
        gt.addE("contact").from(tb).to(tc).lifetime(500L, 620L).iterate();
        gt.addE("contact").from(ta).to(td).lifetime(750L, 850L).iterate();

        // 2. Reopen JanusGraph from disk and verify full parity
        jg = openBerkeley(dbDir);
        try {
            GraphTraversalSource gj = jg.traversal();

            // Persisted multi-interval edge lifetime
            Lifetime abLt = gj.V().has("person", "name", "a").outE("contact")
                    .where(__.inV().has("name", "b")).getLifetime().next();
            assertEquals("120:220,600:700", abLt.toTemporalIntervalsString());

            // Allen & Ligozat queries (TemporalGraphStepStrategy must NOT drop filters on JanusGraphStep)
            Lifetime ref = Lifetime.from(450L, 550L);
            assertEquals(
                    gt.E().hasLabel("contact").temporalBefore(ref).with(Temporal.ANY).count().next(),
                    gj.E().hasLabel("contact").temporalBefore(ref).with(Temporal.ANY).count().next());
            assertEquals(
                    gt.E().hasLabel("contact").has(Lifetime.TEMPORAL_INTERVALS,
                            TemporalP.between(Temporal.precedes, Temporal.overlaps, ref).any()).count().next(),
                    gj.E().hasLabel("contact").has(Lifetime.TEMPORAL_INTERVALS,
                            TemporalP.between(Temporal.precedes, Temporal.overlaps, ref).any()).count().next());

            // Temporal views: atTime / window over out(), values(), has(), where()
            assertEquals(Collections.singletonList("engineer"),
                    gj.V().has("person", "name", "a").atTime(200L).values("role").toList());
            assertTrue(gj.V().has("person", "name", "a").atTime(450L).values("role").toList().isEmpty());
            assertEquals(Long.valueOf(1L), gj.V().atTime(200L).has("role", "engineer").count().next());
            assertEquals(Long.valueOf(0L), gj.V().atTime(450L).has("role", "engineer").count().next());
            assertEquals(Collections.singletonList("b"),
                    gj.V().has("person", "name", "a").atTime(150L).out("contact").has("role", "lead").values("name").toList());
            assertTrue(gj.V().has("person", "name", "a").atTime(650L).out("contact").has("role", "lead").values("name").toList().isEmpty());

            // Disjoint union branch windows must NOT bleed across hops on JanusGraph
            assertEquals(Collections.emptyList(),
                    gj.V().has("person", "name", "a")
                            .union(__.window(100L, 250L), __.window(500L, 580L))
                            .out("contact").out("contact").values("name").toList());

            // Mixed scoped + unscoped union branches preserve per-branch scope
            List<Object> mixedJg = gj.V().has("person", "name", "a")
                    .union(__.window(100L, 250L), __.identity())
                    .out("contact").values("name").toList();
            Collections.sort(mixedJg, (x, y) -> String.valueOf(x).compareTo(String.valueOf(y)));
            assertEquals(Arrays.asList("b", "b", "d"), mixedJg);

            // where() child traversal inherits active window
            assertEquals(Collections.singletonList("a"),
                    gj.V().has("person", "name", "a").window(100L, 250L)
                            .where(__.out("contact").has("name", "b")).values("name").toList());
            assertTrue(gj.V().has("person", "name", "a").window(100L, 250L)
                    .where(__.out("contact").has("name", "d")).values("name").toList().isEmpty());

            // Path parity: out().path().by("name") and values().path() must match TinkerGraph length & elements
            assertEquals(
                    gt.V().has("person", "name", "a").atTime(150L).out("contact").path().by("name").toList(),
                    gj.V().has("person", "name", "a").atTime(150L).out("contact").path().by("name").toList());
            List<Object> tgValPath = gt.V().has("person", "name", "a").atTime(200L).values("role").path().next().objects();
            List<Object> jgValPath = gj.V().has("person", "name", "a").atTime(200L).values("role").path().next().objects();
            assertEquals(2, jgValPath.size());
            assertEquals(tgValPath.size(), jgValPath.size());
            assertEquals("engineer", jgValPath.get(1));

            // tBFS exact per-vertex timestamp parity
            Map<String, Long> tBfs = new HashMap<>(), jBfs = new HashMap<>();
            gt.V().has("person", "name", "a").tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, 0L).next()
                    .forEach((v, ts) -> tBfs.put(v.value("name").toString(), ts));
            gj.V().has("person", "name", "a").tbfs(TemporalPathTarget.EARLIEST_ARRIVAL, 0L).next()
                    .forEach((v, ts) -> jBfs.put(v.value("name").toString(), ts));
            assertEquals(tBfs, jBfs);

            // TemporalPageRank exact score parity (all timestamps distinct -> tol <= 1e-12)
            Map<String, Double> tPr = new HashMap<>(), jPr = new HashMap<>();
            gt.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true).with(TemporalPageRank.propertyName, "pr")
                    .project("name", "pr").by("name").by("pr")
                    .forEachRemaining(m -> tPr.put(m.get("name").toString(), ((Number) m.get("pr")).doubleValue()));
            gj.V().temporalPageRank().with(TemporalPageRank.alpha, 0.85d).with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true).with(TemporalPageRank.propertyName, "pr")
                    .project("name", "pr").by("name").by("pr")
                    .forEachRemaining(m -> jPr.put(m.get("name").toString(), ((Number) m.get("pr")).doubleValue()));
            jg.tx().rollback();
            assertEquals(tPr.keySet(), jPr.keySet());
            for (String name : tPr.keySet()) {
                assertEquals("TPR mismatch on " + name, tPr.get(name), jPr.get(name), 1e-12);
            }

            // DropMode.SOFT abort & DropMode.HARD cascading trim on JanusGraph
            boolean softAborted = false;
            try {
                gj.V().has("person", "name", "a").dropInterval(700L, 900L, Lifetime.DropMode.SOFT).iterate();
            } catch (IllegalArgumentException expected) {
                softAborted = true;
            }
            assertTrue("DropMode.SOFT must abort when emptying a->d", softAborted);
            gj.V().has("person", "name", "a").dropInterval(800L, 900L, Lifetime.DropMode.HARD).iterate();
            jg.tx().commit();
            Edge trimmed = gj.V().has("person", "name", "a").outE("contact").where(__.inV().has("name", "d")).next();
            assertEquals("750:800", Lifetime.fromProperties(trimmed).toTemporalIntervalsString());
        } finally {
            jg.close();
            tg.close();
        }
    }

    @Test
    public void testExternalTemporalRangeIndexStrategyOnJanusGraph() throws Exception {
        File dbDir = tmp.newFolder("jg_ext_idx_db");
        JanusGraph jg = openBerkeley(dbDir);
        TinkerGraph tg = TinkerGraph.open();
        try {
            GraphTraversalSource gjRaw = jg.traversal();
            GraphTraversalSource gt = tg.traversal();

            Vertex ja = gjRaw.addV("person").property("name", "a").lifetime(100L, 1000L).next();
            Vertex jb = gjRaw.addV("person").property("name", "b").lifetime(100L, 1000L).next();
            Vertex jc = gjRaw.addV("person").property("name", "c").lifetime(100L, 1000L).next();
            gjRaw.addE("contact").from(ja).to(jb).lifetime(120L, 220L).addInterval(600L, 700L).iterate();
            gjRaw.addE("contact").from(jb).to(jc).lifetime(500L, 620L).iterate();
            gjRaw.addE("contact").from(ja).to(jc).lifetime(750L, 850L).iterate();
            jg.tx().commit();

            Vertex ta = gt.addV("person").property("name", "a").lifetime(100L, 1000L).next();
            Vertex tb = gt.addV("person").property("name", "b").lifetime(100L, 1000L).next();
            Vertex tc = gt.addV("person").property("name", "c").lifetime(100L, 1000L).next();
            gt.addE("contact").from(ta).to(tb).lifetime(120L, 220L).addInterval(600L, 700L).iterate();
            gt.addE("contact").from(tb).to(tc).lifetime(500L, 620L).iterate();
            gt.addE("contact").from(ta).to(tc).lifetime(750L, 850L).iterate();

            GraphTraversalSource gjOpt = jg.traversal().withStrategies(
                    ExternalTemporalRangeIndexStrategy.build().create());

            Lifetime ref = Lifetime.from(450L, 650L);
            // 1. Verify exact parity on temporalDuring(ANY), temporalBefore(ALL), and fused .or()
            assertEquals(
                    gt.E().temporalDuring(ref).with(Temporal.ANY).count().next(),
                    gjOpt.E().temporalDuring(ref).with(Temporal.ANY).count().next());
            assertEquals(
                    gt.E().temporalBefore(ref).count().next(),
                    gjOpt.E().temporalBefore(ref).count().next());
            assertEquals(
                    gt.E().or(
                            __.temporalBefore(ref).with(Temporal.ANY),
                            __.temporalMeets(ref).with(Temporal.ANY),
                            __.temporalOverlaps(ref).with(Temporal.ANY)
                    ).count().next(),
                    gjOpt.E().or(
                            __.temporalBefore(ref).with(Temporal.ANY),
                            __.temporalMeets(ref).with(Temporal.ANY),
                            __.temporalOverlaps(ref).with(Temporal.ANY)
                    ).count().next());

            // 2. Verify JanusGraphStepStrategy automatically absorbed injected startTime/endTime bounds
            String plan = gjOpt.E().temporalDuring(ref).with(Temporal.ANY).explain().toString();
            assertTrue("Expected ExternalTemporalRangeIndexStrategy to inject startTime into JanusGraphStep:\n" + plan,
                    plan.contains("JanusGraphStep") && plan.contains(Lifetime.START_TIME) && plan.contains(Lifetime.END_TIME));
        } finally {
            jg.close();
            tg.close();
        }
    }
}
