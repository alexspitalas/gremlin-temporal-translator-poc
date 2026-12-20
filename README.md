# Gremlin Temporal Translator POC - Java Project

A comprehensive proof-of-concept demonstrating translation overhead measurement for temporal graph queries. This Java Maven project implements a 4-phase translator on top of Apache TinkerPop Gremlin, with both programmatic and string-based APIs for temporal query translation.

## Table of Contents

- [Features](#features)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
- [String-Based Transformer](#string-based-transformer)
- [Programmatic API](#programmatic-api)
- [Allen Temporal Algebra](#allen-temporal-algebra)
- [Translation Pipeline](#translation-pipeline)
- [Performance & Optimization](#performance--optimization)
- [Examples](#examples)
- [Benchmarks (Journal Paper Tables VI–XI)](#benchmarks)
- [Correctness & Cross-Engine Parity Verification (`mvn test`)](#testing--cross-engine-parity-verification)

## Features

### 🎯 Dual Interface
- **String-Based Transformer**: Parse temporal query strings directly
- **Programmatic API**: Build queries using fluent Java API

### ⏱️ Complete Temporal Support
- All 13 Allen temporal operators
- Vertex and edge lifetime constraints
- Property-level temporal metadata
- Reference vertex queries

### 🚀 4-Phase Translation Pipeline
1. **Parser** - Query string/spec → AST (~0.5ms)
2. **Transformer** - AST → Gremlin steps (~0.3ms)
3. **Optimizer** - Step optimization (~0.4ms)
4. **Codegen** - Bytecode generation (~0.2ms)

### 📊 Performance Metrics
- Microsecond-precision timing
- Phase-by-phase breakdown
- Overhead ratio analysis
- Bytecode size tracking

## Project Structure

```
gremlin-temporal-translator-poc/
├── pom.xml                              # Maven build configuration
├── README.md                            # This file
│
└── src/main/java/com/temporal/gremlin/
    ├── query/
    │   ├── TemporalQuerySpec.java      # Query specification + Allen operators
    │   └── TemporalTransaction.java    # Mutation specification (add vertex/edge)
    │
    ├── translator/
    │   ├── QueryParser.java             # Phase 1: Parse → AST
    │   ├── QueryAST.java                # Abstract Syntax Tree representation
    │   ├── GremlinTransformer.java      # Phase 2: Transform → Gremlin steps
    │   ├── StepOptimizer.java           # Phase 3: Optimize step sequences
    │   ├── BytecodeGenerator.java       # Phase 4: Codegen → bytecode
    │   ├── TranslationMetrics.java      # Metrics collection & reporting
    │   ├── TemporalGremlinTranslator.java # Main coordinator
    │   ├── TemporalQueryParser.java     # String query parser
    │   └── TemporalQueryStringTransformer.java # String-based transformer
    │
    ├── demo/
    │   ├── TranslatorDemo.java          # Interactive demo with examples
    │   └── StringTransformerDemo.java   # String transformer demo
    │
    ├── executor/
    │   └── GremlinExecutor.java         # Query execution engine
    │
    └── bench/
        ├── TranslatorVsNativeBenchmark.java            # Figure 3: Native vs. Translator (SF10, Flight Single/Multi up to 67.5M edges)
        ├── TranslatorFairBaselineBenchmark.java        # Table VI: has()-optimized constant-ref & variable-binding ablation
        ├── ChronoGraphBenchmark.java                   # Table VII: OpenSky tBFS & temporalBefore (5 modes)
        ├── IndexSelectivityTradeoffBenchmark.java      # Figure 4: Index selectivity crossover (0.01%–75%) & write cost
        ├── IndexSkewAndMutationBenchmark.java          # Section V-D: Skewed durations, mixed static+dynamic & mutations
        ├── MemoryAndGcFootprintBenchmark.java          # Section V-D: Post-GC heap bytes/edge & GC pause overhead
        ├── RepresentationAblationBenchmark.java        # Table VIII: Dynamic String vs ChronoGraph vs Normalized long[] (k=8)
        ├── MultiIntervalStressBenchmark.java           # Figure 6: Multi-interval scaling (k=1,2,5,10 up to 1M edges)
        ├── DenseMultiIntervalBenchmark.java            # Section V-G: High-overlap dense regime (100% BB pass rate)
        ├── PageRankAblationBenchmark.java              # Table IX: Ref Java TPR vs TPop OLTP vs OLAP TPR (16w) vs Static PR (16w)
        ├── TemporalPageRankBenchmark.java              # Table IX helper: Uncompressed Static PR & CG Extract+TPR parity
        ├── TTinkerPopCapabilitiesScalingBenchmark.java # Table X: Ligozat (p,q)-calculus, Historical Views, Path Targets
        ├── GlvCrossLanguageBenchmark.java              # Table XI: Gremlin Server + Embedded/Java GLV benchmark
        ├── OlapMultiWorkerScalingBenchmark.java        # Figure 7: Multi-threaded GraphComputer (OLAP) scaling (1..16 workers)
        ├── JanusGraphPersistentBenchmark.java          # Table XII: Unmodified JanusGraph (Cassandra 4.1 CQL / BDB JE) vs TinkerGraph
        ├── TemporalPathSemanticsBenchmark.java         # Figure 5: Continuous, Pairwise-Continuous, Sequential paths (depths 2–5)
        ├── OlapAndPathBaselineBenchmark.java           # Additional: 2-hop sack() baseline
        ├── OlapLargeGraphScalingBenchmark.java         # Table: Large-vertex SF30 OLAP scaling (165K V, 1M E)
        ├── LdbcRawSf1HeterogeneousBenchmark.java       # Full untrimmed LDBC SNB raw SF1 (3.73M V, 21.14M E, 8 V / 15 E labels)
        └── TemporalLifetimeStorageBenchmark.java       # lifetime() storage read/write comparison
├── glv-clients/
│   ├── python_bench.py                     # Table XI: Python 3.12 GLV client (GraphBinary v1)
│   ├── js_bench.js                         # Table XI: Node.js 18 JavaScript GLV client (GraphBinary v1)
│   └── dotnet/                             # Table XI: .NET 8 C# GLV client (GraphBinary v1)
└── src/test/java/com/temporal/gremlin/
    ├── PaperBenchmarksCorrectnessTest.java # Parity suite for Table VII, Fig. 4, Table VIII, Fig. 6, Table IX & Table X
    ├── ChronoGraphParityTest.java          # Allen 13 relations, multi-interval & tBFS parity with ChronoGraph
    ├── TemporalPageRankTest.java           # Causal rank propagation & exact 1e-12 score parity with ChronoGraph
    ├── MultiIntervalStressTest.java        # O(1) bounding-box + O(k log k) sweep parity across ANY and ALL
    ├── RepresentationAblationTest.java     # Parity across String, ChronoGraph, Traversal, and Direct modes
    └── JanusGraphParityTest.java           # Persistent BerkeleyDB JE JanusGraph reopen, views, paths, tBFS & TPR parity
```

## Quick Start

### Downloading Official Datasets (With Intervals)

1. **Full Untrimmed LDBC SNB `snb-raw` (SF1 / SF3 / SF10) with `[creationDate, deletionDate)` intervals:**
   The Graph Data Council (LDBC) hosts official `ldbc_snb_datagen_spark` **`raw`-mode** datasets—containing all 18 tables (8 vertex labels, 15 edge labels) with explicit `creationDate` and `deletionDate` timestamps on all dynamic entities and edges—on Cloudflare R2 (`https://ldbcouncil.org/datasets/`):
   - SF1 (~3.73M vertices, ~21.14M edges): `https://datasets.ldbcouncil.org/snb-raw-ducklake/sf1.ducklake`
   - SF3 (~11M vertices, ~63M edges): `https://datasets.ldbcouncil.org/snb-raw-ducklake/sf3.ducklake`
   - SF10 (~37M vertices, ~210M edges): `https://datasets.ldbcouncil.org/snb-raw-ducklake/sf10.ducklake`

   Export all 18 tables to pipe-delimited CSVs under `datasets/ldbc_snb_raw_sf1/` using [DuckDB](https://duckdb.org/) (`v1.4+`):
   ```bash
   mkdir -p datasets/ldbc_snb_raw_sf1
   duckdb -c "
     INSTALL ducklake; LOAD ducklake;
     ATTACH 'ducklake:https://datasets.ldbcouncil.org/snb-raw-ducklake/sf1.ducklake' AS sf1 (READ_ONLY);
     USE sf1;
     COPY (SELECT id, type, name, LocationPlaceId FROM Organisation) TO 'datasets/ldbc_snb_raw_sf1/Organisation.csv' (HEADER, DELIMITER '|');
     COPY (SELECT id, name, type, PartOfPlaceId FROM Place) TO 'datasets/ldbc_snb_raw_sf1/Place.csv' (HEADER, DELIMITER '|');
     COPY (SELECT id, name, TypeTagClassId FROM Tag) TO 'datasets/ldbc_snb_raw_sf1/Tag.csv' (HEADER, DELIMITER '|');
     COPY (SELECT id, name, SubclassOfTagClassId FROM TagClass) TO 'datasets/ldbc_snb_raw_sf1/TagClass.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, id, LocationCityId FROM Person) TO 'datasets/ldbc_snb_raw_sf1/Person.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, id, ModeratorPersonId FROM Forum) TO 'datasets/ldbc_snb_raw_sf1/Forum.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, id, CreatorPersonId, ContainerForumId, LocationCountryId FROM Post) TO 'datasets/ldbc_snb_raw_sf1/Post.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, id, CreatorPersonId, LocationCountryId, ParentPostId, ParentCommentId FROM Comment) TO 'datasets/ldbc_snb_raw_sf1/Comment.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, Person1Id, Person2Id FROM Person_knows_Person) TO 'datasets/ldbc_snb_raw_sf1/Person_knows_Person.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, ForumId, PersonId FROM Forum_hasMember_Person) TO 'datasets/ldbc_snb_raw_sf1/Forum_hasMember_Person.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, ForumId, TagId FROM Forum_hasTag_Tag) TO 'datasets/ldbc_snb_raw_sf1/Forum_hasTag_Tag.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, personId, interestId FROM Person_hasInterest_Tag) TO 'datasets/ldbc_snb_raw_sf1/Person_hasInterest_Tag.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, PersonId, PostId FROM Person_likes_Post) TO 'datasets/ldbc_snb_raw_sf1/Person_likes_Post.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, explicitlyDeleted, PersonId, CommentId FROM Person_likes_Comment) TO 'datasets/ldbc_snb_raw_sf1/Person_likes_Comment.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, PersonId, UniversityId, classYear FROM Person_studyAt_University) TO 'datasets/ldbc_snb_raw_sf1/Person_studyAt_University.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, PersonId, CompanyId, workFrom FROM Person_workAt_Company) TO 'datasets/ldbc_snb_raw_sf1/Person_workAt_Company.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, PostId, TagId FROM Post_hasTag_Tag) TO 'datasets/ldbc_snb_raw_sf1/Post_hasTag_Tag.csv' (HEADER, DELIMITER '|');
     COPY (SELECT epoch_ms(creationDate) AS creationMs, epoch_ms(deletionDate) AS deletionMs, CommentId, TagId FROM Comment_hasTag_Tag) TO 'datasets/ldbc_snb_raw_sf1/Comment_hasTag_Tag.csv' (HEADER, DELIMITER '|');
   "
   ```
2. **OpenSky Flight Corpus (46 monthly CSVs, 2019–2022):** Available on Zenodo ([DOI: 10.5281/zenodo.7323875](https://zenodo.org/records/7323875) / Strohmeier et al., 2021); unpack `flightlist_*.csv` into `datasets/`.

### Prerequisites

- Java 11+
- Maven 3.6+
- Apache TinkerPop 3.6.4
- **chronograph-practice** (Must be installed locally before building)
- **T-tinkerpop** (Must be installed locally before building)

### Installing Core Dependencies

Before building this project, install the required research dependencies locally into your Maven repository:

1. **chronograph-practice**:
```bash
git clone https://github.com/dfpl/chronograph-practice
cd chronograph-practice/chronograph
mvn clean install
```

2. **t-tinkerpop**:
```bash
git clone https://github.com/alexspitalas/T-tinkerpop
cd T-tinkerpop
mvn clean install
```

### Build

```bash
mvn clean package
```

### Run Demos

```bash
# Programmatic API demo
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.demo.TranslatorDemo"

# String transformer demo
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.demo.StringTransformerDemo"
```

## String-Based Transformer

### Overview

The string-based transformer allows you to write temporal queries as strings and automatically translates them to Gremlin bytecode. It supports both queries and mutations.

### Supported Query Formats

#### 1. Label-Based Queries
Find relationships between two vertex types:
```java
String query = "g.V().hasLabel('Conference').temporalBefore('Meeting')";
TranslationResult result = transformer.transform(query);
```

#### 2. Reference Vertex Queries
Find vertices related to a specific vertex:
```java
String query = "g.V(123).temporalOverlaps('Meeting')";  // Find Meetings overlapping with vertex 123
String query = "g.V(456).temporalBefore()";             // Find any vertices before vertex 456
```

#### 3. Lifetime Constraints
Add temporal bounds to queries:
```java
String query = "g.V().hasLabel('Event').lifetime(1234567890000, 1234567900000).temporalOverlaps('Meeting')";
```

#### 4. Add Vertex Mutations
Create vertices with properties and lifetime:
```java
String mutation = "g.addV('Person').property('name', 'John').property('age', 30).lifetime(start, end)";
```

#### 5. Add Edge Mutations
Create edges with properties and lifetime:
```java
String mutation = "g.addE('knows').from(v1).to(v2).property('since', 2020).lifetime(start, end)";
```

### Usage Example

```java
import com.temporal.gremlin.translator.TemporalQueryStringTransformer;

// Create transformer
GraphTraversalSource g = graph.traversal();
TemporalQueryStringTransformer transformer = new TemporalQueryStringTransformer(g);

// Transform a query
String query = "g.V().hasLabel('Conference').temporalBefore('Meeting')";
TranslationResult result = transformer.transform(query);

// Access results
System.out.println("Bytecode: " + result.bytecode);
System.out.println("Translation time: " + result.metrics.getTotalTime() + " ms");
System.out.println("Steps: " + result.optimizedSteps.size());

// Transform a mutation
String mutation = "g.addV('Person').property('name', 'Alice').lifetime(1234567890000, 1234567900000)";
TranslationResult mutationResult = transformer.transform(mutation);
```

### Command-Line Interface

The transformer is robust against shell quote-stripping, so you can pass queries directly via Maven:

```bash
# Standard execution (works even if shell strips quotes)
mvn exec:java \
  -Dexec.mainClass="com.temporal.gremlin.translator.TemporalQueryStringTransformer" \
  -Dexec.args="g.V().hasLabel('Conference').temporalBefore('Meeting')"
```

> **Note**: If you encounter issues with complex characters, you can run the demo which has built-in test queries:
> `mvn exec:java -Dexec.mainClass="com.temporal.gremlin.demo.StringTransformerDemo"`

## Programmatic API

### Basic Temporal Query

```java
import com.temporal.gremlin.query.TemporalQuerySpec;
import com.temporal.gremlin.translator.TemporalGremlinTranslator;

// Initialize
Graph graph = TinkerGraph.open();
GraphTraversalSource g = graph.traversal();
TemporalGremlinTranslator translator = new TemporalGremlinTranslator(g);

// Create query
TemporalQuerySpec query = new TemporalQuerySpec(
    "Conference", 
    "Meeting",
    TemporalQuerySpec.AllenOperator.temporalBefore
);

// Translate
TranslationResult result = translator.translate(query);

// Examine results
System.out.println(result.metrics.printReport());
System.out.println(result.bytecode);
```

### Query with Lifetime Constraints

```java
TemporalQuerySpec query = new TemporalQuerySpec(
    "Person", 
    "Event",
    TemporalQuerySpec.AllenOperator.temporalDuring
)
.withLifetime(
    Instant.parse("2024-01-01T00:00:00Z"),
    Instant.parse("2024-12-31T23:59:59Z")
)
.withConstraints("it.get().get('v1').value('status') == 'active'");

TranslationResult result = translator.translate(query);
```

### Reference Vertex Query

```java
// Find all vertices that overlap with a specific vertex
Object vertexId = g.V().has("name", "Planning").id().next();

TemporalQuerySpec query = new TemporalQuerySpec(
    null,  // Any type
    null,
    TemporalQuerySpec.AllenOperator.temporalOverlaps
).withReferenceVertex(vertexId);

TranslationResult result = translator.translate(query);
```

### Temporal Mutations

```java
import com.temporal.gremlin.query.TemporalTransaction;

// Create transaction
TemporalTransaction tx = new TemporalTransaction();

// Add vertex with lifetime
tx.addVertex("Person")
  .property("name", "John")
  .property("age", 30)
  .lifetime(Instant.now(), Instant.now().plus(365, ChronoUnit.DAYS));

// Add edge with lifetime
tx.addEdge("knows", "v1", "v2")
  .property("since", 2020)
  .lifetime(Instant.now(), Instant.now().plus(365, ChronoUnit.DAYS));

// Translate and execute
TranslationResult result = translator.translate(tx);
```

## Allen Temporal Algebra

All 13 Allen temporal relationships are fully supported:

| Operator | Description | Example |
|----------|-------------|---------|
| `temporalBefore` | i1 ends before i2 starts | Meeting before Conference |
| `temporalAfter` | i1 starts after i2 ends | Conference after Meeting |
| `temporalOverlaps` | i1 partially overlaps with i2 | Event overlaps Meeting |
| `temporalOverlappedBy` | i2 partially overlaps with i1 | Meeting overlapped by Event |
| `temporalDuring` | i1 completely contained within i2 | Meeting during Workshop |
| `temporalContains` | i1 completely contains i2 | Workshop contains Meeting |
| `temporalStarts` | i1 starts same as i2 but ends first | Task starts Project |
| `temporalStartedBy` | i2 starts same as i1 but ends first | Project started by Task |
| `temporalEnds` | i1 ends same as i2 but starts later | Task ends Project |
| `temporalEndedBy` | i2 ends same as i1 but starts later | Project ended by Task |
| `temporalMeets` | i1 ends exactly when i2 starts | Task A meets Task B |
| `temporalMetBy` | i2 ends exactly when i1 starts | Task B met by Task A |
| `temporalEqual` | i1 and i2 have identical lifetimes | Event equals Meeting |

### Temporal Constraint Examples

```java
// temporalBefore: Conference ends before Meeting starts
"g.V().hasLabel('Conference').temporalBefore('Meeting')"

// temporalOverlaps: Event overlaps with Meeting
"g.V().hasLabel('Event').temporalOverlaps('Meeting')"

// temporalDuring: Meeting occurs during Workshop
"g.V().hasLabel('Meeting').temporalDuring('Workshop')"

// temporalMeets: Task A immediately precedes Task B
"g.V().hasLabel('A').temporalMeets('B')"
```

## Translation Pipeline

### Phase 1: Parser
Converts query strings or specs to Abstract Syntax Tree (AST)
- Validates syntax
- Extracts temporal semantics
- **Overhead**: ~0.5ms

### Phase 2: Transformer
Maps temporal constraints to Gremlin traversal steps
- Decomposes Allen operators
- Generates filter steps
- **Overhead**: ~0.3ms

### Phase 3: Optimizer
Optimizes step sequences
- Fuses adjacent filters
- Eliminates redundancy
- Reorders for efficiency
- **Overhead**: ~0.4ms

### Phase 4: Codegen
Generates final Gremlin bytecode
- Multiple output strategies
- Bytecode formatting
- **Overhead**: ~0.2ms

**Total Translator Overhead**: ~1.4ms vs **Native T-Gremlin**: ~0.15ms (9.3x)

## Performance & Optimization

### Optimization Levels

Three configurable optimization strategies:

```java
// No optimization - fastest translation
translator.setOptimizationLevel(StepOptimizer.OptimizationLevel.NONE);

// Basic optimization - balanced approach (default)
translator.setOptimizationLevel(StepOptimizer.OptimizationLevel.BASIC);

// Advanced optimization - maximum performance
translator.setOptimizationLevel(StepOptimizer.OptimizationLevel.ADVANCED);
```

| Level | Translation Time | Bytecode Reduction | Use Case |
|-------|-----------------|-------------------|----------|
| NONE | ~1.8ms | 0% | Development, debugging |
| BASIC | ~1.4ms | 20-30% | Production (default) |
| ADVANCED | ~1.2ms | 30-50% | Performance-critical |

### Translation Strategies

Three bytecode generation strategies:

```java
// Literal - step-by-step mapping
translator.setStrategy(BytecodeGenerator.TranslationStrategy.LITERAL);

// Fusion - combine related steps (default)
translator.setStrategy(BytecodeGenerator.TranslationStrategy.FUSION);

// Direct - bypass AST for maximum speed
translator.setStrategy(BytecodeGenerator.TranslationStrategy.BYTECODE_DIRECT);
```

| Strategy | Bytecode Size | Speed | Use Case |
|----------|--------------|-------|----------|
| LITERAL | 100-150 bytes | Slower | Debugging, readability |
| FUSION | 60-100 bytes | Fast | Production (default) |
| BYTECODE_DIRECT | 40-60 bytes | Fastest | High-frequency queries |

### Metrics Collection

Each translation produces detailed metrics:

```java
TranslationMetrics metrics = result.metrics;

System.out.printf("Parsing:      %.3f ms\n", metrics.getParsingTime());
System.out.printf("Transform:    %.3f ms\n", metrics.getTransformTime());
System.out.printf("Optimization: %.3f ms\n", metrics.getOptimizationTime());
System.out.printf("Codegen:      %.3f ms\n", metrics.getCodegenTime());
System.out.printf("Total:        %.3f ms\n", metrics.getTotalTime());
System.out.printf("Bytecode:     %d bytes\n", metrics.getBytecodeSize());
System.out.printf("Steps:        %d\n", metrics.getStepCount());
```

## Examples

### Example 1: Find Conferences Before Meetings

```java
// String-based
String query = "g.V().hasLabel('Conference').temporalBefore('Meeting')";
TranslationResult result = transformer.transform(query);

// Programmatic
TemporalQuerySpec spec = new TemporalQuerySpec(
    "Conference", "Meeting", AllenOperator.temporalBefore
);
TranslationResult result = translator.translate(spec);
```

**Generated Bytecode**:
```gremlin
g.V().hasLabel('Conference').as('v1')
  .V().hasLabel('Meeting').as('v2')
  .where('v1', P.lt('v2')).by('lifetime_end').by('lifetime_start')
  .order(Scope.global).by('lifetime_end')
  .select('v1', 'v2')
```

### Example 2: Events Overlapping with Specific Meeting

```java
// Get meeting ID
Object meetingId = g.V().has("name", "Planning").id().next();

// String-based
String query = "g.V(" + meetingId + ").temporalOverlaps('Event')";
TranslationResult result = transformer.transform(query);

// Programmatic
TemporalQuerySpec spec = new TemporalQuerySpec(
    "Event", null, AllenOperator.temporalOverlaps
).withReferenceVertex(meetingId);
TranslationResult result = translator.translate(spec);
```

### Example 3: Add Person with Temporal Properties

```java
Instant now = Instant.now();
Instant end = now.plus(365, ChronoUnit.DAYS);

// String-based
String mutation = "g.addV('Person')" +
    ".property('name', 'Alice')" +
    ".property('age', 30)" +
    ".lifetime(" + now.toEpochMilli() + ", " + end.toEpochMilli() + ")";
TranslationResult result = transformer.transform(mutation);

// Programmatic
TemporalTransaction tx = new TemporalTransaction();
tx.addVertex("Person")
  .property("name", "Alice")
  .property("age", 30)
  .lifetime(now, end);
TranslationResult result = translator.translate(tx);
```

## Benchmarks

See [**BENCHMARKS_AND_CORRECTNESS.md**](BENCHMARKS_AND_CORRECTNESS.md) for the complete reproducibility guide and cross-engine parity analysis corresponding to **Figures 3–7** and **Tables VI–XII** of the T-TinkerPop journal paper.

### 1. OpenSky Scalability & Primitive Operator Benchmark (`ChronoGraphBenchmark` — Paper Table VII)
Compares T-TinkerPop against ChronoGraph on the OpenSky flight dataset (consolidated multi-interval route edges) for both macro-benchmark (`tbfs` earliest-departure reachability) and micro-benchmark (`temporalBefore` across 5 execution modes: `CG Loop`, `CG NatRel`, `TPop Direct`, `TPop Unindexed`, `TPop Indexed`):
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.ChronoGraphBenchmark"
```

| Dataset Size | CG `tBFS` (ms) | TPop Parity (ms) | Parity Speedup | TPop Causal (ms) | Causal Speedup | CG Loop (ms) | CG NatRel (ms) | TPop Direct (ms) | TPop Unidx. (ms) | TPop Idx. (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **50k** (18,673 routes) | 18.86 | **1.26** | **15.0x** | 5.30 | 3.6x | 2.06 | **0.74** | 1.30 | 2.69 | 1.34 |
| **100k** (29,150 routes) | 46.61 | **2.39** | **19.5x** | 12.51 | 3.7x | 6.09 | 2.93 | 4.21 | 6.71 | **2.71** |
| **500k** (82,999 routes) | 282.98 | **17.21** | **16.5x** | 57.20 | 4.9x | 27.06 | 14.68 | **13.30** | 23.23 | 13.73 |
| **1.1M** (136,897 routes) | 572.62 | **34.42** | **16.6x** | 106.57 | 5.4x | 59.34 | 30.77 | **23.30** | 41.65 | 30.42 |

### 2. Index Selectivity Crossover, Skewed Durations, Memory/GC & Mutations (`IndexSelectivityTradeoffBenchmark`, `IndexSkewAndMutationBenchmark`, `MemoryAndGcFootprintBenchmark` — Paper Figure 4 & Section V-D)
Evaluates `temporalDuring` across query selectivities from `0.01%` to `75.00%` on 500,000 multi-interval edges ($k=3$, 1.5M intervals, seed=42; 20 warmups + median of 15 runs on `-Xms16g -Xmx16g`), alongside dual-key bulk ingestion write overhead (`182.49 ms` unindexed vs. `1,449.07 ms` dual-indexed, **7.94x write overhead**):
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.IndexSelectivityTradeoffBenchmark"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.IndexSkewAndMutationBenchmark"
for m in unindexed indexed string chronograph; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.MemoryAndGcFootprintBenchmark" -Dexec.args="$m"
done
```
- **Selective queries (`0.01%`–`1%`)**: `TemporalIndexOptimizationStrategy` accelerates selective queries by up to three orders of magnitude (`0.07 ms` vs. `92.89 ms` / **1,301x** at `0.01%`, `0.18 ms` vs. `92.12 ms` / **502x** at `0.1%`, and `1.43 ms` vs. `93.05 ms` / **64.9x** at `1%`, outperforming ChronoGraph's `101.39–103.31 ms`).
- **High-selectivity crossover (`~40%`)**: Above ~40% selectivity (`134.22 ms` vs. `112.94 ms` at 50%), sequential primitive scanning (`TPop Unindexed` and `TPop Direct`) outperforms interval-tree probing (`126.40 ms` and `57.32 ms` vs. `197.56 ms` at `75%` selectivity).
- **Skewed durations, mixed static/dynamic, memory/GC & mutations**: On 500K skewed edges (`80%` 1-hr + `20%` 90%-year spans), `endIndex` yields **61.0x–425x** on end-anchored queries and AVL yields **88.6x–779x** on start-anchored queries, while interior `overlaps`/`during` achieve **1.6x** (confirming $O(\log N + R_{\text{overlap}})$). On 50% static (`UNBOUNDED`) + 50% dynamic graphs, selective queries skip the 250K static set in $O(1)$ (**87.1x–164.4x**). At exact `1.0%` edge selectivity (`4,816` matches), unindexed `Lifetime` uses `819.2 B/edge` (`390.6 MB`, `100.10 ms`, **0 GC pauses**), compact dual-indexed uses `2,121.3 B/edge` (`1,011.5 MB`, `2.59x`, `1.67 ms` / **59.9x**, **0 GC pauses**), and dynamic mutations sustain `84.8K ops/s` (`addInterval`), `111.5K ops/s` (`SOFT` aborts), and `69.2K ops/s` (`HARD` cascading splits) unindexed (`65.6K` / `108.3K` / `36.0K ops/s` dual-indexed).

### 3. Representation Ablation (`RepresentationAblationBenchmark` — Paper Table VIII)
Isolates the performance impact of T-TinkerPop's normalized primitive `long[]` representation against dynamic ISO-8601 string parsing and ChronoGraph's `TreeSet<ChronoEdgeEvent>` objects across 50K to 1M events on a synthetic $k=8$ multi-interval graph (`6,250–125,000` consolidated edges):
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.RepresentationAblationBenchmark"
```
- Delivers a **47.6x–78.0x mean speedup** (**44.5x–82.8x** across individual operators) over dynamic ISO-8601 string parsing (`18.14 ms` Direct and `29.07 ms` Traversal vs. `1,383.09 ms` String mean at 1M events) and outperforms ChronoGraph (`49.04 ms` mean, **1.69x–2.70x faster** at 1M).

### 4. Multi-Interval Stress Benchmark (`MultiIntervalStressBenchmark` & `DenseMultiIntervalBenchmark` — Paper Figure 6)
Evaluates `temporalOverlaps` scaling across sub-interval multiplicity $k \in \{1, 2, 5, 10\}$ on 100K, 500K, and 1,000,000 distinct edges (both sparse burst and 100%-bounding-box-pass dense interleaved regimes):
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.MultiIntervalStressBenchmark"
for k in 1 2 5 10; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.DenseMultiIntervalBenchmark" -Dexec.args="500000 $k"
done
```
- **Sparse burst (1M edges)**: As $k$ increases $10\times$ ($1 \to 10$), `TPop ANY` (`213.35–230.71 ms`, within `8.1%`), `TPop ALL` (`211.12–227.95 ms`, within `8.0%`), and `TPop Sweep` (`140.08–149.80 ms`, within `6.9%`) remain nearly flat, outperforming `CG NatRel` (`887.03 ms`) by **3.84x–5.92x** and `Naive O(k^2)` (`303.28 ms`) by **1.31x–2.02x**.
- **Dense high-overlap (100% BB pass for $k \ge 2$)**: On 500K edges at $k=10$, `TPop Sweep` (`142.34 ms`) and `TPop ANY` (`202.06 ms`) outperform `CG NatRel` (`425.41 ms`) by **2.10x–2.99x** and `CG Loop` (`342.46 ms`) by **1.69x–2.41x** while tracking L1-resident `Naive O(k^2)` (`135.94 ms`). Scaling to $k \in \{50, 100, 200\}$ (`100K` edges, `100%` BB pass), $O(k \log k)$ `TPop Sweep` pulls ahead of `Naive O(k^2)` by **1.33x** (`37.29` vs. `49.51 ms`), **1.81x** (`59.90` vs. `108.14 ms`), and **2.80x** (`68.45` vs. `191.39 ms`, `2.22x` for Gremlin `TPop ANY`).

### 5. Temporal PageRank Ablation (`PageRankAblationBenchmark` & `TemporalPageRankBenchmark` — Paper Table IX)
Compares standalone primitive-array Reference Java TPR (`0.00e+00` max score diff vs. TPop OLTP), native streaming `g.V().temporalPageRank()`, 16-worker 1-day epoch `OLAP TPR`, and 16-worker 20-iteration `Static PR` on OpenSky (50K to 1M flights):
```bash
for n in 50000 100000 250000 500000 1000000; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.PageRankAblationBenchmark" -Dexec.args="$n"
done
```
- At 1M flights (128,748 routes, 10,310 airports), `TPop OLTP TPR` (`224.01 ms`) adds only **1.46x** overhead over raw primitive-array `Ref Java TPR` (`153.25 ms`, down from `2.10x` at 50K), outperforms 16-worker compressed `Static PR` (`386.91 ms`, **1.73x–7.08x**) and uncompressed 1M-edge `Static PR` (`2,939.39 ms`, **13.1x**), while 16-worker `OLAP TPR` completes $\sim 31$ chronological epochs in `626.43 ms`.

### 6. Ablation and Scalability of Advanced T-Gremlin Constructs (`TTinkerPopCapabilitiesScalingBenchmark` — Paper Table X)
Benchmarks higher-level T-Gremlin constructs from 10K to 1M multi-interval edges:
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TTinkerPopCapabilitiesScalingBenchmark"
```
- **Suite A (Ligozat $(p,q)$-Calculus)**: Single-pass `TemporalP.between(precedes, overlaps, ref)` (`295.70 ms` at 1M edges) is **2.34x–3.94x faster** than multi-branch `.or(before, meets, overlaps)` (`704.94 ms`), and $\Pi(4,4)$ generalized zone-vector evaluation runs in `235.66 ms`.
- **Suite B (Historical Subgraph Views)**: Decorator-propagated `window(t1, t2).out("event")` (`215.75 ms` at 1M edges) is **1.57x faster** than manual 3-step `temporalIntersects` chains (`339.05 ms`), while `atTime(t)` runs in `125.15 ms` and `lifetimeProperty` lookup (`tProp`) in `34.02 ms`.
- **Suite C (Temporal Path Targets)**: All 4 `tbfs` targets (`EARLIEST_ARRIVAL`, `EARLIEST_DEPARTURE`, `LATEST_DEPARTURE`, `LATEST_ARRIVAL`) scale symmetrically within ~5% (`1,823.73–1,912.39 ms` at 1M edges), and 2-hop bounded-delay `sequentialPath` runs in `3.87–4.47 ms`.

### 7. Cross-Language GLV Portability & Latency (`GlvCrossLanguageBenchmark` + `glv-clients/` — Paper Table XI)
Evaluates 6 temporal queries on 500,000 OpenSky flights (82,999 routes, 8,906 airports, Hub=`KORD`) across Embedded Java and four remote GraphBinary v1 GLVs (Java, Python 3.12, Node.js 18, .NET 8) against Gremlin Server:
```bash
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.GlvCrossLanguageBenchmark"
```
- **100% exact parity** across all 5 clients on every query (`Q1_Before=30,755`, `Q2_IdxOverlaps=657`, `Q3_LigozatBetween=30,891`, `Q4_Window=17,928`, `Q5_SeqPath=1,000`, `Q6_tBFS=7,707`).
- Scalar queries (`Q1`–`Q5`) track embedded Java within `0.4–4.1 ms` (`Q1`: `21.25–27.44 ms` vs. `23.34 ms`; `Q2`: `1.30–2.29 ms` vs. `0.91 ms`); `Q6_tBFS` (7,707-entry `Vertex -> Long` map) reflects client GraphBinary decoding (`83.06 ms` Java, `86.53 ms` JS, `103.52 ms` .NET, `144.19 ms` Python vs. `67.03 ms` embedded).

### 8. Multi-Threaded `GraphComputer` (OLAP) Scalability (`OlapMultiWorkerScalingBenchmark` — Paper Figure 7)
Evaluates shared-memory `TinkerGraphComputer` across `1, 2, 4, 8, 16` worker threads on 500,000 OpenSky flights (82,999 routes, 8,906 airports):
```bash
for w in 1 2 4 8 16; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.OlapMultiWorkerScalingBenchmark" -Dexec.args="$w"
done
```
- **Monotonic scaling (`1 -> 16` workers in isolated JVM forks)**: Windowed OLAP `pageRank()` scales **2.65x** (`2,630.69 -> 991.97 ms`), BSP `temporalShortestPath` scales **1.54x** (`583.71 -> 379.56 ms`, deterministic `8,236` paths across all worker counts matching `7,082` OLTP-reachable airports), and 1-day epoch BSP `temporalPageRank` scales **2.29x** (`881.08 -> 384.66 ms`, exact `<= 1e-9` OLTP parity at `bucketMillis=0`).

### 9. Persistent Storage Backend Validation: Unmodified JanusGraph on Apache Cassandra 4.1 + Lucene Mixed Range Index (`JanusGraphPersistentBenchmark` & `JanusGraphLuceneIndexBenchmark` — Paper Tables XII & XIII)
Validates unmodified persistent JanusGraph 1.1.1-SNAPSHOT over **Apache Cassandra 4.1 (CQL)** (fresh transaction per query; BerkeleyDB JE also supported via `--backend berkeleyje`) vs. in-memory TinkerGraph across 50K, 100K, 500K, and 1,000,000 OpenSky flights across 9 temporal workloads (isolated JVM fork & keyspace per scale), plus a persistent **Apache Lucene mixed range index** selectivity sweep (`0.1%`–`75%`) over `(startTime, endTime)` composed with exact `AllenFilterStep` multi-interval post-filtering:
```bash
for n in 50000 100000 500000 1000000; do
  mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.JanusGraphPersistentBenchmark" -Dexec.args="--backend cql /tmp/tpop_jg_cql $n"
done
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.JanusGraphLuceneIndexBenchmark" -Dexec.args="100000"
```
- **100% result parity** on all 9 workloads, durable reopen, `DropMode.SOFT`/`HARD`, exact `tBFS` timestamps (`2,103` to `9,342` airports), and `TemporalPageRank` (`maxDiff = 1.80e-6..1.28e-5`). Load time scales monotonically (`50K`: TG `48.4 ms` / JG `11.2 s`; `100K`: `65.0 ms` / `13.3 s`; `500K`: `136.1 ms` / `25.2 s`; `1M`: `203.9 ms` / `39.7 s`). At 1M flights (`128,748` routes), full-scan predicates (`Q1`–`Q3`) narrow to **10.5x–12.3x** (`340.42–380.39 ms`), `Q3_LigozatBetween` beats `Q4_LigozatOr` by **1.31x**, `Q5_WindowView` tracks manual `Q6_ManualWindow` within **6.4%–11.9%** across all scales (`381.74` vs. `341.72 ms` at 1M), and streaming `Q9_TemporalPR` (`644.19 ms`) incurs only a **2.98x** backend ratio.
- **Persistent Lucene mixed range index (`100K` localized $k=3$ edges, `300K` intervals, Table XIII)**: Adding a standard Lucene mixed index over `(startTime, endTime)` adds only **1.03x** bulk load overhead (`24.17 s` vs. `23.38 s`) while accelerating `temporalDuring(ANY)` by **45.15x** at `0.1%` (`5.85` vs. `264.10 ms`) and **23.00x** at `1%` (`10.91` vs. `251.02 ms`), with 100% match-count parity, a `~32%` warm-cache crossover (`177.94` vs. `256.44 ms` at `25%`; `407.90` vs. `236.79 ms` at `50%`), and a Lucene pagination cliff (`12.16 s`, `0.02x`) at `75%`.

### 10. Translator vs. Native (Paper Figure 3 & Table VI), Temporal Path Semantics (Paper Figure 5), 2-Hop `sack()` Baseline & Lifetime Storage Benchmarks
`TranslatorVsNativeBenchmark` (Figure 3) and `TranslatorFairBaselineBenchmark` (Table VI) run each configuration in an isolated JVM fork under the uniform 20-warmup / 15-timed-run median protocol (`-Xms16g -Xmx16g -XX:+AlwaysPreTouch`; `30 GB` for `23M` and `82 GB` for `67.5M` edges) with strict match-count parity assertions:
```bash
# Figure 3: isolated-JVM forks for sf10 | single | multi
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="sf10 -1"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="single -1"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorVsNativeBenchmark" -Dexec.args="multi -1"

# Table VI: Fair Translator Baseline (has()-optimized & cross-element variable-binding)
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorFairBaselineBenchmark" -Dexec.args="single"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TranslatorFairBaselineBenchmark" -Dexec.args="sf10"

# Figure 5: Temporal Path Semantics (depths 2–5) & 2-Hop sack() Baseline
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TemporalPathSemanticsBenchmark"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.OlapAndPathBaselineBenchmark"
mvn exec:java -Dexec.mainClass="com.temporal.gremlin.bench.TemporalLifetimeStorageBenchmark"
```
- **Results (20/15 median)**: Client-side translation remains `< 0.1 ms` (`0.049–0.074 ms`) across all scales. Against a clean primitive-`Long` (`startMs`/`endMs`-only) `has()`-optimized constant-reference translator folded into `TinkerGraphStep`, native T-TinkerPop remains **1.01x–1.30x faster** (`Flight 1.1M` & `SF10 2.3M`, `1.28x–1.53x` at `67.5M` edges); against general `where().by()` lowerings, native execution is **2.1x–4.1x faster** (`3.08x–3.70x` at `67.5M` edges); and on cross-element variable-binding queries over primitive `Long` (`where("e2", TemporalP.*("e1"))`, pure Java vs. pure Java), native `TemporalP` is **1.37x–1.85x faster** on multi-inequality `overlaps`/`during`.

---

## Testing & Cross-Engine Parity Verification

Run the complete JUnit correctness and cross-engine parity verification suite (**18 tests across 6 test classes**):

```bash
mvn test
```

### Summary of Verified Parity & Expected Semantic Differences

Full details are documented in [**BENCHMARKS_AND_CORRECTNESS.md**](BENCHMARKS_AND_CORRECTNESS.md) and verified by [`PaperBenchmarksCorrectnessTest.java`](src/test/java/com/temporal/gremlin/PaperBenchmarksCorrectnessTest.java) and [`JanusGraphParityTest.java`](src/test/java/com/temporal/gremlin/JanusGraphParityTest.java):

| Paper Figure / Table | Benchmark Suite | Verified Parity & Expected Semantic Differences |
| :--- | :--- | :--- |
| **Table VI** | `TranslatorFairBaselineBenchmark` | **100% Exact Match-Count Parity**: Native, `has()`-optimized (Java & Groovy), and `where().by()` return identical counts on Flight 1.1M and SF10 2.3M; cross-element variable-binding `where("e2", TemporalP.*("e1"))` matches vanilla `where().by()` 100% across ~205K 2-hop pairs. |
| **Table VII** | `ChronoGraphBenchmark` | **`temporalBefore` (5 cols)**: 100% identical match counts across `CG Loop`, `CG NatRel`, `TPop Direct`, `TPop Unindexed`, and `TPop Indexed`.<br>**`tbfs` (3 exec cols)**: `TPop Parity (Direct API)` evaluates T-TinkerPop under ChronoGraph's exact single-metric strict-`isAfter` ($s_{\text{next}} > f_{\text{prev}}$) rule, matching ChronoGraph vertex-for-vertex and timestamp-for-timestamp (noting a 1-vertex edge-order race at 50k caused by non-confluence in ChronoGraph's single-metric `gamma[v]`). `TPop Causal (Gremlin)` (`g.V(s).tbfs(EARLIEST_DEPARTURE, t0)`) allows zero-delay `meets` ($s_{\text{next}} \ge f_{\text{prev}}$) and tracks `causalTime[v] = min(bestEnd)` separately from `gamma[v] = min(bestStart)`, reaching an order-independent causal superset of ChronoGraph's vertices with $\le$ departure timestamps. |
| **Figure 4** | `IndexSelectivityTradeoffBenchmark` / `IndexSkewAndMutationBenchmark` | **100% Exact Parity**: All 5 modes return identical counts across all 8 selectivities (`0.01%–75%`), all 10 skewed-duration queries (80% short + 20% long-lived), and all 3 mixed 50%-static+dynamic queries. |
| **Table VIII** | `RepresentationAblationBenchmark` | **100% Exact Parity**: All 4 representations (`String`, `CG`, `TPop Traversal`, `TPop Direct`) return identical match counts across `temporalBefore`, `temporalOverlaps`, and `temporalDuring`. |
| **Figure 6** | `MultiIntervalStressBenchmark` / `DenseMultiIntervalBenchmark` | **100% Exact Parity on `ANY` (5 modes)**: `TPop ANY`, `TPop Sweep`, `CG NatRel`, `CG Loop`, and `Naive O(k^2)` return identical counts for all $k \in \{1, 2, 5, 10\}$ across both sparse burst and 100%-BB-pass dense regimes.<br>**Expected `ALL` vs. `ANY` Difference**: `TPop ALL` matches direct holistic evaluation 100%, equals `TPop ANY` when $k=1$, and intentionally differs when $k>1$. |
| **Table IX** | `PageRankAblationBenchmark` / `TemporalPageRankBenchmark` | **100% Score & Vertex Parity**: `Ref Java TPR` matches `TPop OLTP TPR` to `0.00e+00` max diff (`CG Extract+TPR` within `1e-12`). `Static PR` ranks the same $|V|$ airports with different scores because static PageRank ignores causal time ordering. |
| **Table X** | `TTinkerPopCapabilitiesScalingBenchmark` | **100% Exact Parity Across All Sub-Suites**:<br>- **Ligozat**: `Convex [precedes, overlaps]` matches `.or(before, meets, overlaps)` 100%; `Pi(4,4)` matches direct `GeneralizedRelation.between` 100%.<br>- **Views**: `window(t1, t2)` and `atTime(t)` match manual 3-step `temporalIntersects` filter chains 100%; `tProp` returns all active properties in window and filters out future properties.<br>- **Paths**: Forward (`EA`, `ED`) and backward (`LD`, `LA`) target pairs reach identical vertex sets with $\text{ED}(v) < \text{EA}(v)$ and $\text{LD}(v) < \text{LA}(v)$; 2-hop bounded-delay `sequentialPath` matches direct 2-hop delay check 100%. |
| **Table XI** | `GlvCrossLanguageBenchmark` | **100% Exact Cross-Language Parity**: Embedded Java and remote Java, Python, JavaScript, and .NET GLVs over GraphBinary v1 return identical counts and map sizes across all 6 temporal queries. |
| **Figure 7** | `OlapMultiWorkerScalingBenchmark` | **100% OLTP/OLAP & Cross-Worker Determinism**: Exact `<= 1e-9` OLTP parity for `TemporalPageRankVertexProgram` (`bucketMillis=0`), exact 3-hop reachable set (`7,082`) and strictly deterministic `8,236`-path set for `TempSP`, and identical `Windowed PR`/`OLAP TPR` scores across `1..16` workers. |
| **Table XII** | `JanusGraphPersistentBenchmark` / `JanusGraphParityTest` | **100% Storage-Agnostic Parity (Cassandra 4.1 CQL & BerkeleyDB JE)**: Durable reopen, `DropMode.SOFT`/`HARD`, `atTime`/`window` views (`out`, `values`, `has`, `union`, `where`, `path`), all 9 OpenSky workloads up to 1M flights, exact `tBFS` timestamps, and `TemporalPageRank` scores match TinkerGraph. |

## Performance Insights

### Phase Contribution to Overhead

- **Parser**: ~36% (AST construction)
- **Transform**: ~21% (step generation)
- **Optimizer**: ~29% (refinement)
- **Codegen**: ~14% (bytecode formatting)

### When to Use Each Approach

| Approach | Latency | Use Case |
|----------|---------|----------|
| **String Transformer** | ~1.4ms | Development, ad-hoc queries, CLI tools |
| **Programmatic API** | ~1.4ms | Application integration, type safety |
| **Native T-Gremlin** | ~0.15ms | High-frequency, latency-critical queries |

### Optimization Impact

- NONE → BASIC: **22% reduction** in translation time
- BASIC → ADVANCED: **14% additional reduction**
- Total: **36% reduction** from NONE baseline

## API Reference

### TemporalQueryStringTransformer

```java
// Constructors
TemporalQueryStringTransformer()  // Creates with internal TinkerGraph
TemporalQueryStringTransformer(GraphTraversalSource g)  // Uses provided graph

// Methods
TranslationResult transform(String temporalQuery)  // Transform query/mutation
String transformToString(String temporalQuery)     // Returns bytecode string
void close()                                       // Close internal graph
```

### TemporalGremlinTranslator

```java
// Constructors
TemporalGremlinTranslator(GraphTraversalSource g)

// Methods
TranslationResult translate(TemporalQuerySpec spec)
TranslationResult translate(TemporalTransaction tx)
void setOptimizationLevel(OptimizationLevel level)
void setStrategy(TranslationStrategy strategy)
```

### TemporalQuerySpec

```java
// Constructor
TemporalQuerySpec(String v1, String v2, AllenOperator operator)

// Fluent API
withLifetime(Instant start, Instant end)
withConstraints(String constraints)
withReferenceVertex(Object id)
withQueryType(QueryType type)
withMetadata(String key, Object value)
```

### TemporalTransaction

```java
// Methods
VertexRequest addVertex(String label)
EdgeRequest addEdge(String label, String fromId, String toId)

// VertexRequest methods
property(String key, Object value)
property(String key, Object value, Instant start, Instant end)
lifetime(Instant start, Instant end)

// EdgeRequest methods
property(String key, Object value)
property(String key, Object value, Instant start, Instant end)
lifetime(Instant start, Instant end)
```

## References

- [Allen Temporal Algebra](https://en.wikipedia.org/wiki/Allen's_interval_algebra)
- [Apache TinkerPop](https://tinkerpop.apache.org/)
- [Gremlin Query Language](https://tinkerpop.apache.org/gremlin.html)

## License

MIT License - See LICENSE file

## Contributing

Contributions welcome! Areas for improvement:

- Additional optimization passes
- Extended temporal semantics
- Performance micro-tuning
- Better error messages
- Documentation improvements

---

**Created for overhead analysis of temporal graph query translation approaches.**  
**Demonstrates trade-offs between translator-based flexibility and native implementation performance.**
