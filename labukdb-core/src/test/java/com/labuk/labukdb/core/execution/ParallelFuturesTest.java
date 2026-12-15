package com.labuk.labukdb.core.execution;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Direct coverage of {@link ParallelFutures} itself, now that it has two
 * real callers ({@code CombinedQueryExecutor}'s #42 file-level decode and
 * {@code QueryCommand}'s #70 table-level join materialization) sharing
 * one failure-cleanup contract: every result this method ever produced —
 * whether returned to the caller or discarded because a sibling task
 * failed — gets passed to {@code closer} exactly once, and nothing is
 * left running by the time the method returns.
 */
class ParallelFuturesTest {

    private ExecutorService pool;

    @AfterEach
    void shutDownPool() {
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    private static final class Resource {
        final int id;
        final AtomicBoolean closed = new AtomicBoolean();

        Resource(int id) {
            this.id = id;
        }
    }

    @Test
    void allTasksSucceed_collectsResultsInSubmissionOrderRegardlessOfCompletionOrder() throws Exception {
        pool = Executors.newFixedThreadPool(4);
        List<Callable<Integer>> tasks = List.of(
                () -> { Thread.sleep(30); return 0; },
                () -> { Thread.sleep(10); return 1; },
                () -> { Thread.sleep(20); return 2; });

        List<Integer> results = ParallelFutures.submitAllAndCollect(pool, tasks, r -> { });

        assertEquals(List.of(0, 1, 2), results);
    }

    @Test
    void oneTaskFails_everyOtherProducedResultIsClosedAndOriginalIOExceptionPropagates() {
        pool = Executors.newFixedThreadPool(4);
        CopyOnWriteArrayList<Resource> closedOrder = new CopyOnWriteArrayList<>();

        List<Callable<Resource>> tasks = List.of(
                () -> new Resource(0),
                () -> { throw new IOException("task 1 failed"); },
                () -> {
                    // Started concurrently with the failing task, finishes
                    // after it -- proves this method genuinely blocks on a
                    // still-running task rather than treating it as
                    // "nothing to clean up" the way a cancel(false)-based
                    // approach incorrectly would (the real bug #42's own
                    // tests caught).
                    Thread.sleep(100);
                    return new Resource(2);
                });

        IOException thrown = assertThrows(IOException.class,
                () -> ParallelFutures.submitAllAndCollect(pool, tasks, r -> {
                    r.closed.set(true);
                    closedOrder.add(r);
                }));

        assertEquals("task 1 failed", thrown.getMessage());
        assertEquals(2, closedOrder.size(), "both the already-collected resource and the slow one finishing after the failure should be closed");
        assertTrue(closedOrder.stream().anyMatch(r -> r.id == 0));
        assertTrue(closedOrder.stream().anyMatch(r -> r.id == 2));
    }

    @Test
    void nonIOExceptionFailure_isWrappedInIOException() {
        pool = Executors.newFixedThreadPool(2);
        List<Callable<String>> tasks = List.of(
                () -> "ok",
                () -> { throw new IllegalStateException("boom"); });

        IOException thrown = assertThrows(IOException.class,
                () -> ParallelFutures.submitAllAndCollect(pool, tasks, r -> { }));
        assertInstanceOf(IllegalStateException.class, thrown.getCause());
    }
}
