package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.computer.Computer;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalPathTarget;
import org.apache.tinkerpop.gremlin.process.computer.search.path.TemporalShortestPathVertexProgram;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.PageRank;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.step.map.TemporalPageRank;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;

import java.io.BufferedReader;
import java.io.FileReader;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * Large-Vertex-Count Multi-Worker OLAP Scaling Benchmark (Comment 4.3) on LDBC SNB SF30
 * (165,430 Person vertices, up to 6.02M knows edges — 18.6x more vertices than the 8,906-airport OpenSky graph).
 *
 * Evaluates 1, 2, 4, 8, and 16 worker threads on TinkerGraphComputer across:
 *   1. Windowed OLAP PageRank (TemporalGraphViewStrategy GraphFilter pushdown)
 *   2. OLAP TemporalPageRankVertexProgram (30-day chronological BSP epochs)
 *   3. OLAP TemporalShortestPathVertexProgram (3-hop EARLIEST_ARRIVAL from highest-degree Person)
 * with cross-worker determinism checks before timing.
 */
public class OlapLargeGraphScalingBenchmark {

    private static final String PERSON_CSV = "datasets/social_network-sf30-CsvBasic-LongDateFormatter/dynamic/person_0_0.csv";
    private static final String KNOWS_CSV  = "datasets/social_network-sf30-CsvBasic-LongDateFormatter/dynamic/person_knows_person_0_0.csv";
    private static final long THIRTY_DAYS_MS = 30L * 86_400_000L;
    private static final int WARMUP_ITERS = 3;
    private static final int TIMED_ITERS  = 5;
    private static volatile long sink;

    public static void main(String[] args) throws Exception {
        int edgeLimit = args.length >= 1 ? Integer.parseInt(args[0]) : 1_000_000;
        boolean parityOnly = args.length >= 3 && "--parity-only".equalsIgnoreCase(args[2]);
        int[] workerCounts;
        if (args.length >= 2) {
            String[] parts = args[1].split(",");
            workerCounts = new int[parts.length];
            for (int i = 0; i < parts.length; i++) workerCounts[i] = Integer.parseInt(parts[i].trim());
        } else {
            workerCounts = new int[]{1, 2, 4, 8, 16};
        }

        System.out.printf("=== LARGE-VERTEX-COUNT OLAP SCALING (LDBC SF30, edgeLimit=%,d) ===%n", edgeLimit);
        TinkerGraph graph = TinkerGraph.open();
        Map<String, Vertex> vertices = new HashMap<>(200_000);
        Map<Object, Integer> outDeg = new HashMap<>(200_000);

        long tLoad0 = System.nanoTime();
        try (BufferedReader br = new BufferedReader(new FileReader(PERSON_CSV))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null) {
                int p1 = line.indexOf('|');
                if (p1 <= 0) continue;
                String id = line.substring(0, p1);
                vertices.put(id, graph.addVertex(T.label, "Person", "pid", id));
            }
        }
        int loadedEdges = 0;
        long minS = Long.MAX_VALUE, maxE = Long.MIN_VALUE;
        try (BufferedReader br = new BufferedReader(new FileReader(KNOWS_CSV))) {
            br.readLine();
            String line;
            while ((line = br.readLine()) != null && loadedEdges < edgeLimit) {
                int p1 = line.indexOf('|');
                int p2 = line.indexOf('|', p1 + 1);
                if (p1 <= 0 || p2 <= p1) continue;
                String sId = line.substring(0, p1);
                String dId = line.substring(p1 + 1, p2);
                long ts = Long.parseLong(line.substring(p2 + 1).trim());
                Vertex u = vertices.get(sId);
                Vertex v = vertices.get(dId);
                if (u == null || v == null) continue;
                long end = ts + THIRTY_DAYS_MS;
                Lifetime.from(ts, end).attachTo(u.addEdge("knows", v));
                outDeg.merge(u.id(), 1, Integer::sum);
                if (ts < minS) minS = ts;
                if (end > maxE) maxE = end;
                loadedEdges++;
            }
        }
        Object hubId = outDeg.entrySet().stream().max(Map.Entry.comparingByValue()).get().getKey();
        int hubDeg = outDeg.get(hubId);
        double loadSec = (System.nanoTime() - tLoad0) / 1e9;
        System.out.printf("Loaded %,d Person vertices and %,d knows edges in %.2fs (hub out-degree=%d)%n",
                vertices.size(), loadedEdges, loadSec, hubDeg);
        vertices.clear();
        outDeg.clear();
        System.gc();
        Thread.sleep(100L);

        long mid = minS + (maxE - minS) / 2;
        Date wStart = new Date(minS);
        Date wEnd = new Date(mid);
        long initialTime = minS;
        long epochBucketMs = 60L * 86_400_000L; // 60-day chronological epochs (~18 supersteps)

        // Determinism reference on first worker count
        double refWinPrSum = -1.0;
        long refSpCnt = -1L;
        double refTprSum = -1.0;

        System.out.printf("%-8s | %14s | %14s | %14s | %12s%n",
                "Workers", "WinPR (ms)", "OLAP-TPR (ms)", "TempSP3 (ms)", "Parity");
        System.out.println("-".repeat(76));

        double baseWinPr = -1, baseTpr = -1, baseSp = -1;
        for (int w : workerCounts) {
            GraphTraversalSource gw = graph.traversal().withComputer(Computer.compute().workers(w));

            // Parity check
            double winSum = gw.V().window(wStart, wEnd).pageRank().with(PageRank.propertyName, "wpr")
                    .values("wpr").sum().next().doubleValue();
            long spCnt = gw.V(hubId).temporalShortestPath()
                    .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                    .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                    .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3)
                    .count().next();
            double tprSum = gw.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, 0.85d)
                    .with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true)
                    .with(TemporalPageRank.bucketMillis, epochBucketMs)
                    .with(TemporalPageRank.propertyName, "otpr")
                    .values("otpr").sum().next().doubleValue();

            if (refWinPrSum < 0) {
                refWinPrSum = winSum;
                refSpCnt = spCnt;
                refTprSum = tprSum;
            } else {
                if (Math.abs(refWinPrSum - winSum) > 1e-6 || refSpCnt != spCnt || Math.abs(refTprSum - tprSum) > 1e-6) {
                    throw new IllegalStateException(String.format(
                            "OLAP SF30 PARITY MISMATCH at w=%d: winPr=%.9f vs %.9f, sp=%d vs %d, tpr=%.9f vs %.9f",
                            w, winSum, refWinPrSum, spCnt, refSpCnt, tprSum, refTprSum));
                }
            }

            if (parityOnly) {
                System.out.printf("SF30_OLAP_PARITY|w=%-2d|winPrSum=%.6f|olapTprSum=%.6f|spPaths=%d|PASS%n",
                        w, winSum, tprSum, spCnt);
                System.out.flush();
                continue;
            }

            double msWinPr = medianMs(() -> gw.V().window(wStart, wEnd).pageRank()
                    .with(PageRank.propertyName, "wpr").count().next());
            double msTpr = medianMs(() -> gw.V().temporalPageRank()
                    .with(TemporalPageRank.alpha, 0.85d)
                    .with(TemporalPageRank.beta, 0.5d)
                    .with(TemporalPageRank.normalize, true)
                    .with(TemporalPageRank.bucketMillis, epochBucketMs)
                    .with(TemporalPageRank.propertyName, "otpr").count().next());
            double msSp = medianMs(() -> gw.V(hubId).temporalShortestPath()
                    .with(TemporalShortestPathVertexProgram.TARGET, TemporalPathTarget.EARLIEST_ARRIVAL)
                    .with(TemporalShortestPathVertexProgram.INITIAL_TIME, initialTime)
                    .with(TemporalShortestPathVertexProgram.MAX_DISTANCE, 3).count().next());

            if (baseWinPr < 0) { baseWinPr = msWinPr; baseTpr = msTpr; baseSp = msSp; }

            System.out.printf("SF30_OLAP|w=%-2d|winPr=%.2fms(%.2fx)|olapTpr=%.2fms(%.2fx)|tempSp3=%.2fms(%.2fx)|spPaths=%d|PASS%n",
                    w, msWinPr, baseWinPr / msWinPr, msTpr, baseTpr / msTpr, msSp, baseSp / msSp, spCnt);
            System.out.flush();
        }
        graph.close();
    }

    private static double medianMs(LongSupplier op) {
        for (int i = 0; i < WARMUP_ITERS; i++) sink = op.getAsLong();
        double[] samples = new double[TIMED_ITERS];
        for (int i = 0; i < TIMED_ITERS; i++) {
            long t0 = System.nanoTime();
            sink = op.getAsLong();
            samples[i] = (System.nanoTime() - t0) / 1_000_000.0;
        }
        Arrays.sort(samples);
        return samples[TIMED_ITERS / 2];
    }
}
