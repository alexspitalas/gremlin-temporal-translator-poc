package com.temporal.gremlin.bench;

import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.temporal.Lifetime;
import org.apache.tinkerpop.gremlin.structure.util.TransactionException;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerTransactionGraph;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Small-graph concurrent OLTP validation for Comment 4.5 on {@link TinkerTransactionGraph}:
 *  (1) Referential write-skew contention: concurrent vertex lifetime shrinks vs. incident edge inserts/widens;
 *  (2) Temporal phantom write-skew contention: concurrent temporal range-read + conditional edge insert.
 * Verifies ZERO Eq. (1) temporal integrity violations across all committed states.
 */
public class TransactionConcurrencySmallValidation {

    public static void main(String[] args) throws Exception {
        System.out.println("=== 4.5 CONCURRENT OLTP TEMPORAL ISOLATION VALIDATION (TinkerTransactionGraph) ===");

        int[] threadCounts = {1, 2, 4, 8};
        int opsPerThread = 250;

        System.out.println("\n[Workload 1] Referential Write-Skew Contention (Vertex Shrink vs. Incident Edge Insert, 32 Hot Pairs)");
        System.out.printf("%-8s | %10s | %10s | %10s | %12s | %10s%n",
                "Threads", "Committed", "Aborted", "Time(ms)", "Commit tx/s", "Violations");
        System.out.println("-".repeat(74));

        for (int threads : threadCounts) {
            runReferentialWriteSkew(threads, opsPerThread, 32);
        }

        System.out.println("\n[Workload 2] Temporal Phantom Write-Skew Guard (Concurrent Range Read + Conditional Insert into Window)");
        System.out.printf("%-8s | %10s | %10s | %10s | %10s%n",
                "Threads", "Rounds", "Committed", "Aborted", "DoubleIns");
        System.out.println("-".repeat(62));
        for (int threads : new int[]{2, 4, 8}) {
            runPhantomWriteSkew(threads, 40);
        }

        System.out.println("\n[Workload 3] High-Degree Hub Cascade Contention (d=1,000 Timed Edges, dropInterval(HARD) vs. Concurrent addE)");
        System.out.printf("%-8s | %10s | %10s | %10s | %12s | %10s | %10s%n",
                "Threads", "Committed", "Aborted", "Time(ms)", "Commit tx/s", "FinalEdges", "Violations");
        System.out.println("-".repeat(86));
        for (int threads : threadCounts) {
            runHubCascadeContention(threads, 1_000, 20);
        }

        System.out.println("\nALL 4.5 CONCURRENT ISOLATION CHECKS PASSED (0 INTEGRITY VIOLATIONS, 0 PHANTOMS).");
    }

    private static void runReferentialWriteSkew(int threads, int opsPerThread, int numPairs) throws Exception {
        TinkerTransactionGraph graph = TinkerTransactionGraph.open();
        try {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Vertex.class);
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
            GraphTraversalSource g = graph.traversal();

            Object[] leftIds = new Object[numPairs];
            Object[] rightIds = new Object[numPairs];
            for (int i = 0; i < numPairs; i++) {
                leftIds[i] = g.addV("node").property("idx", i).lifetime(0L, 1000L).next().id();
                rightIds[i] = g.addV("node").property("idx", i + numPairs).lifetime(0L, 1000L).next().id();
            }
            graph.tx().commit();

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch startGate = new CountDownLatch(1);
            AtomicInteger committed = new AtomicInteger();
            AtomicInteger aborted = new AtomicInteger();
            List<Callable<Void>> tasks = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                final int tid = t;
                tasks.add(() -> {
                    startGate.await();
                    for (int op = 0; op < opsPerThread; op++) {
                        int pair = (tid * 13 + op) % numPairs;
                        boolean isShrinker = (threads == 1) ? (op % 2 == 1) : (tid % 2 == 0);
                        GraphTraversalSource txG = graph.tx().begin();
                        try {
                            if (isShrinker) {
                                // Narrow or restore vertex lifetime with DropMode.HARD / replace
                                if (op % 2 == 0) {
                                    txG.V(leftIds[pair]).lifetime(0L, 500L).iterate();
                                } else {
                                    txG.V(leftIds[pair]).lifetime(0L, 1000L).iterate();
                                }
                            } else {
                                // Insert edge valid on [400, 900) -> violates Eq. (1) if left vertex shrank to [0, 500)
                                txG.V(leftIds[pair]).as("u")
                                        .V(rightIds[pair]).as("v")
                                        .addE("link").from("u").to("v")
                                        .lifetime(400L, 900L).iterate();
                            }
                            txG.tx().commit();
                            committed.incrementAndGet();
                        } catch (TransactionException | IllegalArgumentException | IllegalStateException ex) {
                            try { txG.tx().rollback(); } catch (Exception ignored) {}
                            aborted.incrementAndGet();
                        }
                    }
                    return null;
                });
            }

            long t0 = System.nanoTime();
            startGate.countDown();
            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) f.get();
            double elapsedMs = (System.nanoTime() - t0) / 1_000_000.0;
            pool.shutdown();

            // Verify Eq. (1): for EVERY committed edge e=(u,v), tau(e) subseteq tau(u) cap tau(v)
            int violations = 0;
            GraphTraversalSource checkG = graph.tx().begin();
            Iterator<Edge> it = graph.edges();
            while (it.hasNext()) {
                Edge e = it.next();
                Lifetime eLt = Lifetime.getLifetimeFromProperties(e);
                Lifetime uLt = Lifetime.getLifetimeFromProperties(e.outVertex());
                Lifetime vLt = Lifetime.getLifetimeFromProperties(e.inVertex());
                if (!uLt.intersection(vLt).contains(eLt)) {
                    violations++;
                }
            }
            checkG.tx().rollback();

            if (violations > 0) {
                throw new IllegalStateException("Eq. (1) VIOLATIONS DETECTED: " + violations);
            }
            double tps = committed.get() / Math.max(elapsedMs / 1000.0, 1e-6);
            System.out.printf("%-8d | %10d | %10d | %10.2f | %12.0f | %10d%n",
                    threads, committed.get(), aborted.get(), elapsedMs, tps, violations);
        } finally {
            graph.close();
        }
    }

    private static void runPhantomWriteSkew(int threads, int rounds) throws Exception {
        TinkerTransactionGraph graph = TinkerTransactionGraph.open();
        try {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
            GraphTraversalSource g = graph.traversal();
            Object uId = g.addV("room").lifetime(0L, 1_000_000L).next().id();
            Object vId = g.addV("host").lifetime(0L, 1_000_000L).next().id();
            graph.tx().commit();

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            int totalCommitted = 0;
            int totalAborted = 0;
            int doubleInserts = 0;

            for (int r = 0; r < rounds; r++) {
                long slotStart = r * 1000L;
                long slotEnd = slotStart + 500L;
                Lifetime slot = Lifetime.from(slotStart, slotEnd);

                CountDownLatch ready = new CountDownLatch(threads);
                CountDownLatch go = new CountDownLatch(1);
                AtomicInteger roundCommitted = new AtomicInteger();
                AtomicInteger roundAborted = new AtomicInteger();

                List<Callable<Void>> tasks = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    tasks.add(() -> {
                        GraphTraversalSource txG = graph.tx().begin();
                        try {
                            // All threads concurrently observe 0 overlapping bookings in [slotStart, slotEnd)
                            long existing = txG.E().temporalIntersects(slot).count().next();
                            ready.countDown();
                            go.await();
                            if (existing == 0L) {
                                txG.V(uId).as("u").V(vId).as("v")
                                        .addE("booking").from("u").to("v")
                                        .lifetime(slotStart, slotEnd).iterate();
                            }
                            txG.tx().commit();
                            roundCommitted.incrementAndGet();
                        } catch (TransactionException ex) {
                            try { txG.tx().rollback(); } catch (Exception ignored) {}
                            roundAborted.incrementAndGet();
                        }
                        return null;
                    });
                }

                List<Future<Void>> futs = new ArrayList<>();
                for (Callable<Void> c : tasks) futs.add(pool.submit(c));
                ready.await();
                go.countDown();
                for (Future<Void> f : futs) f.get();

                GraphTraversalSource chk = graph.tx().begin();
                long bookedCount = chk.E().temporalIntersects(slot).count().next();
                chk.tx().rollback();
                if (bookedCount > 1L) {
                    doubleInserts++;
                }
                totalCommitted += roundCommitted.get();
                totalAborted += roundAborted.get();
            }

            pool.shutdown();
            if (doubleInserts > 0) {
                throw new IllegalStateException("PHANTOM DOUBLE-BOOKING DETECTED: " + doubleInserts);
            }
            System.out.printf("%-8d | %10d | %10d | %10d | %10d%n",
                    threads, rounds, totalCommitted, totalAborted, doubleInserts);
        } finally {
            graph.close();
        }
    }

    private static void runHubCascadeContention(int threads, int hubDegree, int opsPerThread) throws Exception {
        TinkerTransactionGraph graph = TinkerTransactionGraph.open();
        try {
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Vertex.class);
            graph.createIndex(Lifetime.TEMPORAL_INTERVALS, Edge.class);
            GraphTraversalSource g = graph.traversal();

            Object hubId = g.addV("hub").lifetime(0L, 100_000L).next().id();
            Object[] neighborIds = new Object[hubDegree];
            for (int i = 0; i < hubDegree; i++) {
                neighborIds[i] = g.addV("leaf").property("idx", i).lifetime(0L, 100_000L).next().id();
                g.V(hubId).as("h").V(neighborIds[i]).as("n")
                        .addE("link").from("h").to("n").lifetime(0L, 100_000L).iterate();
            }
            graph.tx().commit();

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch startGate = new CountDownLatch(1);
            AtomicInteger committed = new AtomicInteger();
            AtomicInteger aborted = new AtomicInteger();
            List<Callable<Void>> tasks = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                final int tid = t;
                tasks.add(() -> {
                    startGate.await();
                    for (int op = 0; op < opsPerThread; op++) {
                        boolean isCascader = (threads == 1) ? (op % 2 == 0) : (tid == 0);
                        long sliceStart = (op % 20) * 2_000L + 500L;
                        long sliceEnd = sliceStart + 500L;
                        GraphTraversalSource txG = graph.tx().begin();
                        try {
                            if (isCascader) {
                                // Carve [sliceStart, sliceEnd) from hub and cascade HARD across all d=1,000 incident edges
                                txG.V(hubId).dropInterval(sliceStart, sliceEnd, Lifetime.DropMode.HARD).iterate();
                            } else {
                                int nbr = (tid * 37 + op * 17) % hubDegree;
                                // Insert edge spanning [sliceStart - 100, sliceEnd + 100): conflicts with cascade on same hub
                                txG.V(hubId).as("h").V(neighborIds[nbr]).as("n")
                                        .addE("link").from("h").to("n")
                                        .lifetime(sliceStart - 100L, sliceEnd + 100L).iterate();
                            }
                            txG.tx().commit();
                            committed.incrementAndGet();
                        } catch (TransactionException | IllegalArgumentException | IllegalStateException ex) {
                            try { txG.tx().rollback(); } catch (Exception ignored) {}
                            aborted.incrementAndGet();
                        }
                    }
                    return null;
                });
            }

            long t0 = System.nanoTime();
            startGate.countDown();
            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) f.get();
            double elapsedMs = (System.nanoTime() - t0) / 1_000_000.0;
            pool.shutdown();

            // Verify Eq. (1) across every surviving edge on the hub
            int violations = 0;
            long finalEdges = 0;
            GraphTraversalSource checkG = graph.tx().begin();
            Iterator<Edge> it = graph.edges();
            while (it.hasNext()) {
                Edge e = it.next();
                finalEdges++;
                Lifetime eLt = Lifetime.getLifetimeFromProperties(e);
                Lifetime uLt = Lifetime.getLifetimeFromProperties(e.outVertex());
                Lifetime vLt = Lifetime.getLifetimeFromProperties(e.inVertex());
                if (!uLt.intersection(vLt).contains(eLt)) {
                    violations++;
                }
            }
            checkG.tx().rollback();

            if (violations > 0) {
                throw new IllegalStateException("Hub cascade Eq. (1) VIOLATIONS DETECTED: " + violations);
            }
            double tps = committed.get() / Math.max(elapsedMs / 1000.0, 1e-6);
            System.out.printf("%-8d | %10d | %10d | %10.2f | %12.0f | %10d | %10d%n",
                    threads, committed.get(), aborted.get(), elapsedMs, tps, finalEdges, violations);
        } finally {
            graph.close();
        }
    }
}
