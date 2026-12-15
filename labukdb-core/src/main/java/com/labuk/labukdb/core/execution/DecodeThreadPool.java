package com.labuk.labukdb.core.execution;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Status-table item #42 (Phase C step 1): the shared thread pool {@link
 * CombinedQueryExecutor} uses to decode a table scan's files in parallel
 * instead of one at a time. One process-wide pool, not one per query —
 * {@code core.cli.QueryCommand}/{@code labukdb-flight} issue queries
 * one after another in practice, so a per-query pool would mean
 * constantly spinning threads up and down for no benefit.
 *
 * Sized to {@link Runtime#availableProcessors()}: Parquet decode
 * (decompression + value decoding) is CPU-bound, not I/O-bound, so there's
 * no benefit to oversubscribing past core count the way an I/O-bound pool
 * would want. Daemon threads, deliberately — the CLI is a one-shot process
 * that should exit the moment its query finishes printing, not hang
 * waiting for an explicit pool shutdown that nothing currently calls.
 *
 * <b>Deliberately reusable beyond this item</b> — status-table item #70
 * ("parallel resolution of joined tables") is a named, not-yet-built
 * follow-up that reuses this exact pool for a different unit of
 * parallelism (whole joined tables, not one table's files); #71 (operator-
 * internal parallelism) is a further one after that. Exposed as a plain
 * {@link ExecutorService} rather than something narrower so neither
 * follow-up needs a second pool.
 */
public final class DecodeThreadPool {

    private static final ExecutorService INSTANCE = Executors.newFixedThreadPool(
            Math.max(1, Runtime.getRuntime().availableProcessors()), new DaemonThreadFactory());

    private DecodeThreadPool() {
    }

    public static ExecutorService get() {
        return INSTANCE;
    }

    private static final class DaemonThreadFactory implements ThreadFactory {
        private final AtomicInteger counter = new AtomicInteger();

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, "labukdb-decode-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
