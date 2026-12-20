# T-TinkerPop Journal Benchmarks & Cross-Engine Correctness Verification

This document provides the complete reproducibility guide, empirical results, and **cross-engine correctness/parity verification** for all evaluation figures and tables reported in the T-TinkerPop journal paper (*Figures 3–7* and *Tables VI–XII*).

---

## 1. Automated Correctness & Cross-Engine Parity Suite (`mvn test`)

Every benchmark table and column in the journal paper is backed by automated JUnit correctness tests in `src/test/java/com/temporal/gremlin/` that verify **exact result-set, match-count, and score parity** across execution modes (and formally validate expected semantic differences where columns implement distinct mathematical definitions).

Run the entire verification suite with:

```bash
mvn test
```

### Test Classes Overview (18 Tests, 0 Failures, 0 Errors)

| Test Suite | Tests | Purpose |
| :--- | :---: | :--- |
| [`PaperBenchmarksCorrectnessTest.java`](src/test/java/com/temporal/gremlin/PaperBenchmarksCorrectnessTest.java) | 6 | End-to-end parity verification for **Table VII, Figure 4, Table VIII, Figure 6, Table IX, and Table X**. |
| [`ChronoGraphParityTest.java`](src/test/java/com/temporal/gremlin/ChronoGraphParityTest.java) | 5 | Validates all 13 Allen interval relations (`ANY` and `ALL`), multi-interval consolidation, OpenSky `temporalBefore` parity across all 5 execution modes, and `tbfs` parity against ChronoGraph (`TemporalBreadthFirstSearch`). |
| [`TemporalPageRankTest.java`](src/test/java/com/temporal/gremlin/TemporalPageRankTest.java) | 2 | Validates causal vs. anti-causal rank propagation and exact per-vertex score parity (`1e-12` tolerance) between T-TinkerPop (`g.V().temporalPageRank()`) and ChronoGraph event extraction (`ChronoEdge.getEvents()`). |
| [`MultiIntervalStressTest.java`](src/test/java/com/temporal/gremlin/MultiIntervalStressTest.java) | 2 | Validates $O(1)$ bounding-box fast-reject + $O(k \log k)$ binary plane-sweep (`ANY` and `ALL` quantifiers) against ChronoGraph (`CG NatRel`, `CG Loop`) and naive $O(k^2)$ Cartesian evaluation for $k \in \{1, 2, 5, 10\}$. |
| [`RepresentationAblationTest.java`](src/test/java/com/temporal/gremlin/RepresentationAblationTest.java) | 2 | Validates 100% match-count parity across Dynamic ISO-8601 String Parsing, ChronoGraph `TimePeriod` Event Trees, T-TinkerPop Gremlin Traversal, and T-TinkerPop Direct `long[]` Sweep. |
| [`JanusGraphParityTest.java`](src/test/java/com/temporal/gremlin/JanusGraphParityTest.java) | 1 | Validates durable multi-interval persistence across reopen, `DropMode.SOFT`/`HARD` cascades, Allen/Ligozat queries, temporal views (`atTime`/`window` over `out`, `values`, `has`, disjoint/mixed `union`, `where`, and `path`), `tbfs`, and `temporalPageRank` parity against TinkerGraph (**Table XII**). |

---

## 2. Parity & Semantic Analysis by Paper Figure / Table

### Table VI: Fair Translator Baseline Ablation (`TranslatorFairBaselineBenchmark.java`)
- **Part A (Constant-Reference Single-Interval Global Scans)**: Compares `Native T-TinkerPop`, `has()-Optimized` (Java & Groovy, folded into `TinkerGraphStep`), and `where().by()` Translator across full Flight Single (1.1M edges) and SF10 (2.3M edges) with **100% exact match-count parity** across all 4 execution modes.
- **Part B (Cross-Element Variable-Binding)**: Compares pure Java Traversal `where("e2", TemporalP.*("e1"))` against unavoidable vanilla `where("e2", P.*("e1")).by(...).by(...)` over ~205K 2-hop pairs with **100% exact match-count parity**.

---

### Table VII: Comparison with ChronoGraph on OpenSky (`ChronoGraphBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableVI_ChronoGraphBenchmarkAllColumnsParity` & `ChronoGraphParityTest`
- **A. Primitive Operator Scan (`temporalBefore`, 5 Columns)**:
  - Columns: `CG Loop`, `CG NatRel`, `TPop Direct`, `TPop Unindexed` (`TemporalGraphStepStrategy`), `TPop Indexed` (`TemporalIndexOptimizationStrategy` + `TemporalTinkerIndex`).
  - **Verification**: All **5 columns** return the **exact same edge match count** (`cgLoopCount == cgNatRelCount == tpopDirectCount == tpopUnindexedCount == tpopIndexedCount`) on the OpenSky flight network.
- **B. Macro-Benchmark (`tbfs` Earliest-Departure Reachability, 3 Execution Columns)**:
  - Columns: `CG (API)` (`TemporalBreadthFirstSearch`), `TPop Parity` (T-TinkerPop under ChronoGraph's exact single-metric strict-`isAfter` rule), and `TPop Causal` (T-TinkerPop's full causal `g.V(s).tbfs(EARLIEST_DEPARTURE, t0)`).
  - **Expected Semantic Difference & Exact Rule Parity**:
    1. **Boundary & Multi-Metric Semantics**: Inspection of ChronoGraph's bytecode (`TemporalBreadthFirstSearch.class` and `TimePeriod.class`) reveals two restrictions in ChronoGraph:
       - ChronoGraph invokes `edge.getEvents(gamma[u], TemporalRelation.isAfter, cotemporal)` where `isAfter` enforces a **strict inequality** ($s_{\text{next}} > f_{\text{prev}}$), excluding zero-delay `meets` transfers ($s_{\text{next}} = f_{\text{prev}}$).
       - ChronoGraph stores a single `TimePeriod(s, f)` per vertex in `gamma[v]` with `orderByStart = true`, updating `gamma[v]` only when a flight has an earlier departure ($s_{\text{new}} < s_{\text{old}}$). If a faster flight departs slightly later ($s_2 > s_1$) but arrives earlier ($f_2 < f_1$), ChronoGraph discards $(s_2, f_2)$ and misses downstream connections at $v$ in $[f_2, f_1)$.
       - By contrast, T-TinkerPop's `TemporalBfsStep` permits zero-delay `meets` connections ($s_{\text{next}} \ge f_{\text{prev}}$) and tracks `causalTime[v] = min(bestEnd)` separately from `gamma[v] = min(bestStart)`.
    2. **Verified Superset & Timestamp Dominance on OpenSky**: Every airport reached by ChronoGraph is reached by T-TinkerPop (`tpopReachedCodes.containsAll(cgReachedCodes)`), and for every reached airport $v$, T-TinkerPop's earliest departure satisfies $\text{tpop}(v) \le \text{cg}(v)$ (strictly earlier when a 2-hop fast/meets path beats a 1-hop flight).
    3. **100% Vertex & Timestamp Equality under ChronoGraph's Restricted Rule**: When T-TinkerPop's `TinkerGraph` is evaluated using ChronoGraph's exact single-metric strict `isAfter` rule (`runTinkerPopWithChronoGraphStrictSingleMetricRule`), both engines produce **100% identical vertex sets and timestamps** across all hops (`assertEquals(cgTimestampMap, tpopUnderCgRule)`). Moreover, on causal DAGs without `meets` boundary ties or overtaking flights (`ChronoGraphParityTest#testTemporalBfsParityWithChronoGraphOnCausalChainAndDAG`), both engines produce 100% identical maps out-of-the-box.

---

### Figure 4: Index Selectivity Crossover, Skewed Durations, Memory/GC & Mutation Throughput (`IndexSelectivityTradeoffBenchmark.java`, `IndexSkewAndMutationBenchmark.java`, `MemoryAndGcFootprintBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableVII_IndexSelectivityTradeoffAllColumnsParity` and pre-timing parity assertions in `IndexSkewAndMutationBenchmark`
- **Columns Validated (5 Columns across 8 Selectivities: `0.01%`, `0.10%`, `1.00%`, `5.00%`, `10.00%`, `25.00%`, `50.00%`, `75.00%`)**:
  - `TPop Indexed` (dual-key AVL `IntervalTree` + `endIndex`), `TPop Unindexed`, `TPop Direct`, `CG NatRel`, `CG Loop`.
- **Verification**: Across all 8 query selectivities under `temporalDuring` (`ANY`), all 10 skewed-duration queries (80% 1-hr + 20% 90%-year spans), and all 3 mixed static (`UNBOUNDED`) + dynamic queries, indexed and unindexed execution return **100% identical match counts**.

---

### Table VIII: Representation Ablation (`RepresentationAblationBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableVIII_RepresentationAblationAllColumnsParity` & `RepresentationAblationTest`
- **Columns Validated (4 Columns across 3 Operators: `temporalBefore`, `temporalOverlaps`, `temporalDuring`)**:
  - `String (ms)` (Dynamic ISO-8601 String Parsing), `CG (ms)` (ChronoGraph `TreeSet<ChronoEdgeEvent>`), `TPop Trav. (ms)` (Gremlin Traversal over normalized `long[]`), `TPop Direct (ms)` (Direct sweep over normalized `long[]`).
- **Verification**: All **4 columns** return **100% identical match counts** for every operator (`temporalBefore`, `temporalOverlaps`, and `temporalDuring`).

---

### Figure 6: Multi-Interval Traversal Scalability (`MultiIntervalStressBenchmark.java` & `DenseMultiIntervalBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableIX_MultiIntervalStressAllColumnsParity` & `MultiIntervalStressTest`
- **Columns Validated (6 Columns across $k \in \{1, 2, 5, 10\}$ Disjoint Sub-Intervals per Edge)**:
  - Existential (`ANY`) columns (5): `TPop ANY`, `TPop Sweep`, `CG NatRel`, `CG Loop`, `Naive O(k^2)`.
  - Holistic (`ALL`) column (1): `TPop ALL`.
- **Verification & Expected `ALL` vs. `ANY` Relationship**:
  1. **100% Parity Across All 5 `ANY` Columns**: For every $k \in \{1, 2, 5, 10\}$, `TPop ANY`, `TPop Sweep`, `CG NatRel`, `CG Loop`, and `Naive O(k^2)` return the **exact same match count**.
  2. **100% Parity for `TPop ALL` vs. Direct Holistic Evaluation**: `TPop ALL` matches direct holistic evaluation (`Temporal.overlaps.test(lt, refLt, Quantifier.ALL)`) 100%.
  3. **Expected Difference Between `TPop ALL` and `TPop ANY` for $k > 1$**:
     - When $k = 1$, a lifetime has a single interval, so holistic (`ALL`) and existential (`ANY`) semantics coincide (`tpopAll == tpopAny`).
     - When $k > 1$, `ANY` checks whether *there exists* a sub-interval pair $(x_i \in X, y_j \in Y)$ satisfying `overlaps(x_i, y_j)` ($s_{x_i} < s_{y_j} < e_{x_i} < e_{y_j}$), whereas `ALL` evaluates holistic whole-lifetime bounds ($\min(X) < \min(Y) \land \max(X) < \max(Y) \land \tau(X) \cap \tau(Y) \neq \emptyset$). Consequently, for $k > 1$, `TPop ALL` and `TPop ANY` intentionally return different match counts.

---

### Table IX: Temporal PageRank Ablation (`PageRankAblationBenchmark.java` & `TemporalPageRankBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableX_TemporalPageRankAllColumnsParity`, `TemporalPageRankTest`, and pre-timing `1e-12` score parity in `PageRankAblationBenchmark`
- **Columns Validated**:
  - Paper Table IX columns (4): `Ref Java TPR` (standalone primitive-array Rozenshtein & Gionis), `TPop OLTP TPR` (`g.V().temporalPageRank()`), `OLAP TPR (16w)` (1-day epoch `TemporalPageRankVertexProgram`), and `Static PR (16w)` (20-iteration `PageRankVertexProgram`).
  - Additional cross-engine parity oracle in test suite (1): `CG Extract+TPR` (`ChronoEdge.getEvents()` + Rozenshtein & Gionis streaming TPR).
- **Verification & Expected Score Difference**:
  1. **100% Vertex Count Parity**: All implementations rank the exact same set of $|V|$ airports.
  2. **100% Exact Per-Vertex Score Parity (`0.00e+00` max diff for Ref Java vs. TPop OLTP; `<= 1e-12` for CG Extract+TPR)**.
  3. **Expected Score Difference with `Static PR`**: Static PageRank collapses the temporal flight stream into a time-aggregated graph and iterates 20 synchronous matrix-vector multiplications, ignoring causal time ordering among flights.

---

### Table X: Ablation and Scalability of Advanced T-Gremlin Constructs (`TTinkerPopCapabilitiesScalingBenchmark.java`)
- **Validated by**: `PaperBenchmarksCorrectnessTest#testTableXI_TTinkerPopUniqueCapabilitiesAllColumnsParity`
- **Suite A — Ligozat Generalized $(p, q)$-Calculus (4 Columns)**:
  - `Convex [precedes, overlaps]` (`TemporalP.between(precedes, overlaps, ref).any()`) returns the **exact same count** as `Multi-Branch .or(__.temporalBefore(ref), __.temporalMeets(ref), __.temporalOverlaps(ref))`.
  - `Atomic` (`temporalOverlaps`) is verified to be a subset of `Convex [precedes, overlaps]`.
  - `Pi(4,4)` (`TemporalP.generalized(refMulti2, rel44)`) returns the **exact same count** as direct `GeneralizedRelation.between(e, refMulti2)` evaluation.
- **Suite B — Historical Subgraph Views (4 Columns)**:
  - `window(t1, t2).out("event")` returns the **exact same hop count** as the 3-step `Manual` filter chain (`g.V().temporalIntersects(w).outE("event").temporalIntersects(w).inV().temporalIntersects(w)`).
  - `atTime(t).out("event")` returns the **exact same hop count** as the manual instant filter chain, and satisfies `atTime(t) <= window(t1, t2)` for $t \in [t_1, t_2)$.
  - `tProp` (`g.V().window(t1, t2).values("status")`) returns all active property versions in $[t_1, t_2)$ (`100%` of `"status"`) while filtering out future property versions (`0` for `"alert"`).
- **Suite C — Temporal Path Optimality Criteria (5 Columns)**:
  - Forward reachability targets `EARLIEST_ARRIVAL` (`EA`) and `EARLIEST_DEPARTURE` (`ED`) reach the **exact same vertex set**, with $\text{ED}(v) < \text{EA}(v)$ for every reachable vertex $v$.
  - Backward deadline targets `LATEST_DEPARTURE` (`LD`) and `LATEST_ARRIVAL` (`LA`) reach the **exact same vertex set**, with $\text{LD}(v) < \text{LA}(v)$ for every backward-reachable vertex $v$.
  - Bounded-delay 2-hop `sequentialPath(0L, 86_400_000L, "event")` returns the **exact same path count** as a direct 2-hop adjacency loop verifying $0 \le s_2 - e_1 \le 86{,}400{,}000\text{ ms}$.

---

### Table XI: Cross-Language GLV Portability & Latency (`GlvCrossLanguageBenchmark.java` + `glv-clients/`)
- **Clients Validated (5 Modes over 500,000 OpenSky Flights / 82,999 Consolidated Routes, GraphBinary v1 + Gremlin Server)**:
  - `Embedded Java`, `Java GLV`, `Python GLV` (`glv-clients/python_bench.py`), `JS GLV` (`glv-clients/js_bench.js`), and `.NET GLV` (`glv-clients/dotnet/Program.cs`).
- **Verification**: All **5 modes** return **100% identical counts and map sizes** across all 6 queries (`Q1_Before=30,755`, `Q2_IdxOverlaps=657`, `Q3_LigozatBetween=30,891`, `Q4_Window=17,928`, `Q5_SeqPath=1,000`, `Q6_tBFS=7,707`).

---

### Figure 7: Multi-Threaded `GraphComputer` (OLAP) Scalability (`OlapMultiWorkerScalingBenchmark.java`)
- **Workloads Validated (`TinkerGraphComputer`, $w \in \{1, 2, 4, 8, 16\}$ Workers on 500,000 OpenSky Flights / 82,999 Routes)**:
  - `Windowed PR` (`TemporalGraphViewStrategy` `GraphFilter` pushdown), `TempSP` (3-hop `TemporalShortestPathVertexProgram`), and `OLAP TPR` (1-day epoch `TemporalPageRankVertexProgram`).
- **Verification**:
  1. Exact OLTP-vs-OLAP score parity (`<= 1e-9`) between `TemporalPageRankVertexProgram` (`bucketMillis=0`, $w \in \{1, 4, 8\}$) and `TemporalPageRankStep`.
  2. Exact reachable-vertex parity (`7,082` airports) between OLAP 3-hop `temporalShortestPath` and ground-truth 3-hop OLTP BFS.
  3. Exact cross-worker determinism across all $w \in \{1, 2, 4, 8, 16\}$ (`8,906` ranked vertices within `1e-9` and identical `8,236`-path set for `TempSP`).

---

### Table XII: Persistent Storage-Agnostic Backend Validation on Apache Cassandra (`JanusGraphPersistentBenchmark.java`)
- **Validated by**: `JanusGraphParityTest` (`mvn test`) and pre-timing assertions in `JanusGraphPersistentBenchmark.java` (`--backend cql` on Apache Cassandra 4.1 across 50K, 100K, 500K, and 1M flights; `--backend berkeleyje` also supported).
- **Verification**:
  1. Durable multi-interval persistence across commit/reopen on unmodified JanusGraph 1.1.1-SNAPSHOT + Apache Cassandra 4.1 (CQL), `atTime().values()`, `atTime().has()`, `atTime().out()`, `atTime().out().path()`, disjoint/mixed `union(window)`, `DropMode.SOFT` abort, and `DropMode.HARD` cascade.
  2. 100% exact count parity across all 9 OpenSky workloads at 50K, 100K, 500K, and 1M flights (each executed in an isolated JVM fork and Cassandra keyspace), exact `tBFS` arrival timestamps (`2,103` to `9,342` airports), and `TemporalPageRank` parity (`maxDiff = 1.80e-6 .. 1.28e-5` due solely to backend-assigned `edgeId` tie-breaking on identical-millisecond departures from the same airport).

---

## 3. Running All Paper Benchmarks

Each benchmark class in `src/main/java/com/temporal/gremlin/bench/` can be executed directly via Maven (using `-Xms16g -Xmx16g -XX:+AlwaysPreTouch` to match the paper's protocol):

```bash
# 1. Table VI: Fair Translator Baseline (has()-optimized constant-ref & cross-element variable-binding)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorFairBaselineBenchmark" -Dexec.args="single"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorFairBaselineBenchmark" -Dexec.args="sf10"

# 2. Table VII: OpenSky ChronoGraph vs. T-TinkerPop (tBFS & temporalBefore across 5 execution modes)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.ChronoGraphBenchmark"

# 3. Figure 4 + Stress Controls: Index Selectivity Crossover, Skewed Durations, Mixed Static+Dynamic, Memory/GC & Mutations
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.IndexSelectivityTradeoffBenchmark"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.IndexSkewAndMutationBenchmark"
for m in unindexed indexed string chronograph; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.MemoryAndGcFootprintBenchmark" -Dexec.args="$m"
done

# 4. Table VIII: Representation Ablation (Dynamic String Parsing vs. ChronoGraph vs. Normalized long[])
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.RepresentationAblationBenchmark"

# 5. Figure 6: Multi-Interval Stress Benchmark (sparse & dense 100%-BB-pass regimes, k = 1, 2, 5, 10)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.MultiIntervalStressBenchmark"
for k in 1 2 5 10; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.DenseMultiIntervalBenchmark" -Dexec.args="500000 $k"
done

# 6. Table IX: Temporal PageRank Ablation (Ref Java TPR vs. TPop OLTP TPR vs. OLAP TPR 16w vs. Static PR 16w)
for n in 50000 100000 250000 500000 1000000; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.PageRankAblationBenchmark" -Dexec.args="$n"
done

# 7. Table X: Ablation and Scalability of Advanced T-Gremlin Constructs (Ligozat Calculus, Historical Views, Path Targets)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TTinkerPopCapabilitiesScalingBenchmark"

# 8. Table XI: Cross-Language GLV Benchmark (starts Gremlin Server + runs Embedded/Java GLV; then run Python/JS/.NET clients in glv-clients/)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.GlvCrossLanguageBenchmark"

# 9. Figure 7: Multi-Threaded GraphComputer (OLAP) Scaling (TinkerGraphComputer: 1..16 workers, isolated JVM per worker count)
for w in 1 2 4 8 16; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.OlapMultiWorkerScalingBenchmark" -Dexec.args="$w"
done

# 10. Tables XII & XIII: Unmodified Persistent JanusGraph on Apache Cassandra 4.1 (CQL) & Embedded Lucene Mixed Range Index
for n in 50000 100000 500000 1000000; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.JanusGraphPersistentBenchmark" -Dexec.args="--backend cql /tmp/tpop_jg_cql $n"
done
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.JanusGraphLuceneIndexBenchmark" -Dexec.args="100000"

# 11. Figure 3: Native T-TinkerPop vs. Translator-Generated Traversals (isolated JVM per dataset/scale, 20 warmups + median of 15 runs; 30g/82g heap for multi 500000/-1)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="sf10 -1"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="single -1"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="multi -1"

# 12. Figure 5: Temporal Path Semantics (Continuous, Pairwise-Continuous, Sequential paths, depths 2–5) & 2-Hop sack() Baseline
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TemporalPathSemanticsBenchmark"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.OlapAndPathBaselineBenchmark"
```
