package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.Computer;
import org.apache.tinkerpop.gremlin.process.computer.ComputerResult;
import org.apache.tinkerpop.gremlin.process.computer.ranking.pagerank.PageRankVertexProgram;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TemporalPageRank;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.BufferedReader;
import java.io.FileReader;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Addresses Concern 6a (Apples-to-Apples Temporal PageRank Evaluation):
 * Compares on OpenSky flights (50K..1M, consolidated multi-interval routes):
 *   1. Ref Java TPR: Standalone Rozenshtein & Gionis implementation over flat primitive arrays
 *      (isolates Gremlin traversal-engine overhead; verified <= 1e-12 score parity with TPop OLTP TPR).
 *   2. TPop OLTP TPR: Native streaming g.V().temporalPageRank() (single-threaded).
 *   3. TPop OLAP TPR (16w): Multi-threaded BSP TemporalPageRankVertexProgram (1-day epochs, 16 workers).
 *   4. Static PR (16w): 20-iteration PageRankVertexProgram on TinkerGraphComputer (16 workers).
 *
 * Usage:
 *   java -Xms16g -Xmx16g -XX:+AlwaysPreTouch ... PageRankAblationBenchmark <flightLimit>
 */
public class PageRankAblationBenchmark {

    private static final int WARMUP = 20;
    private static final int RUNS   = 15;
    private static final int STATIC_PR_ITERS = 20;
    private static final int OLAP_WORKERS = 16;
    private static final long DAY_BUCKET_MS = 86_400_000L;
    private static final double ALPHA = 0.85d;
    private static final double BETA  = 0.5d;
    private static final String CSV_DIR = "datasets";
    private static final DateTimeFormatter CSV_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ssXXX");

    private static volatile double sink;

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        int limit = args.length > 0 ? Integer.parseInt(args[0]) : 500_000;
        runScale(limit);
    }

    private static void runScale(int limit) throws Exception {
        TinkerGraph graph = TinkerGraph.open();
        Map<String, Vertex> airportMap = new LinkedHashMap<>();
        Map<String, List<Lifetime.Interval>> routeIntervals = new LinkedHashMap<>();
        Map<String, String> routeOrigins = new HashMap<>();
        Map<String, String> routeDests = new HashMap<>();

        int flightCount = 0;
        java.io.File[] csvFiles = new java.io.File(CSV_DIR).listFiles((d, name) -> name.startsWith("flightlist_") && name.endsWith(".csv"));
        if (csvFiles == null || csvFiles.length == 0) {
            throw new IllegalStateException("No OpenSky CSV files found in " + CSV_DIR);
        }
        Arrays.sort(csvFiles, Comparator.comparing(java.io.File::getName));
        for (java.io.File csvFile : csvFiles) {
            if (flightCount >= limit) break;
            try (BufferedReader br = new BufferedReader(new FileReader(csvFile), 65536)) {
                br.readLine();
                String line;
                while ((line = br.readLine()) != null && flightCount < limit) {
                    String[] parts = line.split(",");
                    if (parts.length < 9) continue;
                    String origin = parts[5].trim();
                    String dest   = parts[6].trim();
                    if (origin.isEmpty() || dest.isEmpty()) continue;
                    long s, e;
                    try {
                        s = OffsetDateTime.parse(parts[7].trim(), CSV_FMT).toInstant().toEpochMilli();
                        e = OffsetDateTime.parse(parts[8].trim(), CSV_FMT).toInstant().toEpochMilli();
                    } catch (Exception ex) {
                        continue;
                    }
                    if (s >= e) continue;
                    airportMap.computeIfAbsent(origin, c -> graph.addVertex(T.label, "Airport", "code", c));
                    airportMap.computeIfAbsent(dest,   c -> graph.addVertex(T.label, "Airport", "code", c));
                    String rk = origin + "->" + dest;
                    routeIntervals.computeIfAbsent(rk, k -> new ArrayList<>())
                            .add(new Lifetime.Interval(new Date(s), new Date(e)));
                    routeOrigins.putIfAbsent(rk, origin);
                    routeDests.putIfAbsent(rk, dest);
                    flightCount++;
                }
            }
        }

        // Build consolidated multi-interval route edges and standalone primitive arrays
        int numVertices = airportMap.size();
        Map<Object, Integer> vidToIdx = new HashMap<>(numVertices * 2);
        Object[] idxToVid = new Object[numVertices];
        int vi = 0;
        for (Vertex v : airportMap.values()) {
            vidToIdx.put(v.id(), vi);
            idxToVid[vi] = v.id();
            vi++;
        }

        List<long[]> rawTransitions = new ArrayList<>(flightCount);
        int routeCount = 0;
        for (Map.Entry<String, List<Lifetime.Interval>> entry : routeIntervals.entrySet()) {
            String rk = entry.getKey();
            Vertex u = airportMap.get(routeOrigins.get(rk));
            Vertex v = airportMap.get(routeDests.get(rk));
            Edge edge = u.addEdge("flight", v);
            Lifetime lt = Lifetime.from(entry.getValue());
            lt.attachTo(edge);
            routeCount++;

            int uIdx = vidToIdx.get(u.id());
            int vIdx = vidToIdx.get(v.id());
            long edgeIdNum = ((Number) edge.id()).longValue();
            int cnt = lt.getIntervalCount();
            for (int i = 0; i < cnt; i++) {
                rawTransitions.add(new long[]{lt.getStartMillis(i), lt.getEndMillis(i), edgeIdNum, uIdx, vIdx});
            }
        }

        final int m = rawTransitions.size();
        final long[] tStart = new long[m];
        final long[] tEnd   = new long[m];
        final long[] tEid   = new long[m];
        final int[]  tU     = new int[m];
        final int[]  tV     = new int[m];
        for (int i = 0; i < m; i++) {
            long[] row = rawTransitions.get(i);
            tStart[i] = row[0];
            tEnd[i]   = row[1];
            tEid[i]   = row[2];
            tU[i]     = (int) row[3];
            tV[i]     = (int) row[4];
        }

        GraphTraversalSource g = graph.traversal();
        GraphTraversalSource gOlap = graph.traversal().withComputer(Computer.compute().workers(OLAP_WORKERS));

        // Verify exact <= 1e-12 score parity between Reference Java TPR and TPop OLTP TPR
        double[] refScores = runReferenceJavaTpr(numVertices, tStart, tEnd, tEid, tU, tV);
        Map<Object, Double> oltpScores = new HashMap<>();
        g.V().temporalPageRank()
                .with(TemporalPageRank.alpha, ALPHA)
                .with(TemporalPageRank.beta, BETA)
                .with(TemporalPageRank.normalize, true)
                .with(TemporalPageRank.propertyName, "tpr")
                .valueMap(true, "tpr")
                .forEachRemaining(map -> {
                    Object id = map.get(T.id);
                    Object vals = map.get("tpr");
                    double score = vals instanceof List ? ((Number) ((List<?>) vals).get(0)).doubleValue() : 0.0;
                    oltpScores.put(id, score);
                });
        double maxDiff = 0.0;
        for (int i = 0; i < numVertices; i++) {
            double sRef = refScores[i];
            double sOltp = oltpScores.getOrDefault(idxToVid[i], 0.0);
            maxDiff = Math.max(maxDiff, Math.abs(sRef - sOltp));
        }
        if (maxDiff > 1e-12) {
            throw new IllegalStateException("Reference Java TPR parity mismatch! maxDiff=" + maxDiff);
        }

        System.gc();
        Thread.sleep(100L);

        // Warmup all 4 modes
        for (int w = 0; w < WARMUP; w++) {
            sink = runReferenceJavaTpr(numVertices, tStart, tEnd, tEid, tU, tV)[0];
            g.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, ALPHA)
                    .with(TemporalPageRank.beta, BETA)
                    .with(TemporalPageRank.normalize, true)
                    .iterate();
            gOlap.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, ALPHA)
                    .with(TemporalPageRank.beta, BETA)
                    .with(TemporalPageRank.bucketMillis, DAY_BUCKET_MS)
                    .with(TemporalPageRank.normalize, true)
                    .count().next();
            ComputerResult cr = graph.compute().workers(OLAP_WORKERS)
                    .program(PageRankVertexProgram.build().iterations(STATIC_PR_ITERS).create(graph))
                    .submit().get();
            sink = cr.graph().traversal().V().count().next();
        }

        // 15 timed runs
        double[] refS = new double[RUNS];
        double[] oltpS = new double[RUNS];
        double[] olapS = new double[RUNS];
        double[] statS = new double[RUNS];
        for (int i = 0; i < RUNS; i++) {
            long t0 = System.nanoTime();
            sink = runReferenceJavaTpr(numVertices, tStart, tEnd, tEid, tU, tV)[0];
            refS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            g.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, ALPHA)
                    .with(TemporalPageRank.beta, BETA)
                    .with(TemporalPageRank.normalize, true)
                    .iterate();
            oltpS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            sink = gOlap.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, ALPHA)
                    .with(TemporalPageRank.beta, BETA)
                    .with(TemporalPageRank.bucketMillis, DAY_BUCKET_MS)
                    .with(TemporalPageRank.normalize, true)
                    .count().next();
            olapS[i] = (System.nanoTime() - t0) / 1e6;

            t0 = System.nanoTime();
            ComputerResult cr = graph.compute().workers(OLAP_WORKERS)
                    .program(PageRankVertexProgram.build().iterations(STATIC_PR_ITERS).create(graph))
                    .submit().get();
            sink = cr.graph().traversal().V().count().next();
            statS[i] = (System.nanoTime() - t0) / 1e6;
        }

        double mRef  = median(refS);
        double mOltp = median(oltpS);
        double mOlap = median(olapS);
        double mStat = median(statS);

        System.out.printf("PR_ABLATION|flights=%d|routes=%d|airports=%d|refJava=%.2f|oltpTpr=%.2f|olapTpr16w=%.2f|staticPr16w=%.2f|gremlinOverhead=%.2fx|vsStatic=%.2fx|maxDiff=%.2e%n",
                flightCount, routeCount, numVertices, mRef, mOltp, mOlap, mStat, mOltp / mRef, mStat / mOltp, maxDiff);

        g.close();
        gOlap.close();
        graph.close();
    }

    /**
     * Standalone reference Java implementation of Rozenshtein & Gionis (2016) Temporal PageRank
     * over pre-extracted primitive arrays, with zero Gremlin step/Element overhead.
     */
    private static double[] runReferenceJavaTpr(int numVertices, long[] starts, long[] ends,
                                                long[] eids, int[] us, int[] vs) {
        final int m = starts.length;
        // Build index array sorted by (start, edgeId) matching TemporalPageRankAlgorithm
        Integer[] order = new Integer[m];
        for (int i = 0; i < m; i++) order[i] = i;
        Arrays.sort(order, (a, b) -> {
            int c = Long.compare(starts[a], starts[b]);
            return c != 0 ? c : Long.compare(eids[a], eids[b]);
        });

        double[] r = new double[numVertices];
        double[] s = new double[numVertices];
        // Per-vertex primitive min-heap for delayed arrivals
        long[][] heapT = new long[numVertices][];
        double[][] heapM = new double[numVertices][];
        int[] heapSz = new int[numVertices];

        final double injected = 1.0d - ALPHA;
        final double oneMinusBetaAlpha = (1.0d - BETA) * ALPHA;

        int epochStart = 0;
        while (epochStart < m) {
            long curStart = starts[order[epochStart]];
            int epochEnd = epochStart + 1;
            while (epochEnd < m && starts[order[epochEnd]] == curStart) {
                epochEnd++;
            }

            double[] scheduled = new double[epochEnd - epochStart];
            for (int k = epochStart; k < epochEnd; k++) {
                int idx = order[k];
                int u = us[idx];
                int v = vs[idx];

                // Release available delayed mass at u (availableAt <= curStart)
                int sz = heapSz[u];
                if (sz > 0) {
                    long[] ht = heapT[u];
                    double[] hm = heapM[u];
                    while (sz > 0 && ht[0] <= curStart) {
                        s[u] += hm[0];
                        sz--;
                        if (sz > 0) {
                            long lt = ht[sz];
                            double lm = hm[sz];
                            int pos = 0;
                            while (true) {
                                int left = (pos << 1) + 1;
                                if (left >= sz) break;
                                int smallest = left;
                                int right = left + 1;
                                if (right < sz && ht[right] < ht[left]) smallest = right;
                                if (lt <= ht[smallest]) break;
                                ht[pos] = ht[smallest];
                                hm[pos] = hm[smallest];
                                pos = smallest;
                            }
                            ht[pos] = lt;
                            hm[pos] = lm;
                        }
                    }
                    heapSz[u] = sz;
                }

                r[u] += injected;
                s[u] += injected;
                double active = s[u];
                r[v] += active * ALPHA;
                scheduled[k - epochStart] = active * oneMinusBetaAlpha;
                s[u] = active * BETA;
            }

            for (int k = epochStart; k < epochEnd; k++) {
                double mass = scheduled[k - epochStart];
                if (mass == 0.0d) continue;
                int idx = order[k];
                int v = vs[idx];
                long arr = ends[idx];
                int sz = heapSz[v];
                long[] ht = heapT[v];
                double[] hm = heapM[v];
                if (ht == null) {
                    ht = new long[8];
                    hm = new double[8];
                    heapT[v] = ht;
                    heapM[v] = hm;
                } else if (sz == ht.length) {
                    ht = Arrays.copyOf(ht, ht.length << 1);
                    hm = Arrays.copyOf(hm, hm.length << 1);
                    heapT[v] = ht;
                    heapM[v] = hm;
                }
                int pos = sz;
                while (pos > 0) {
                    int parent = (pos - 1) >>> 1;
                    if (ht[parent] <= arr) break;
                    ht[pos] = ht[parent];
                    hm[pos] = hm[parent];
                    pos = parent;
                }
                ht[pos] = arr;
                hm[pos] = mass;
                heapSz[v] = sz + 1;
            }
            epochStart = epochEnd;
        }

        double total = 0.0d;
        for (int i = 0; i < numVertices; i++) total += r[i];
        if (total != 0.0d) {
            double inv = 1.0d / total;
            for (int i = 0; i < numVertices; i++) r[i] *= inv;
        }
        return r;
    }

    private static double median(double[] arr) {
        Arrays.sort(arr);
        int n = arr.length;
        return (n % 2 == 1) ? arr[n / 2] : 0.5 * (arr[n / 2 - 1] + arr[n / 2]);
    }
}
