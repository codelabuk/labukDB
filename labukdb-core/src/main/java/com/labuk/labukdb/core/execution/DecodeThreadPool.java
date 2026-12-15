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
 * <b>Status-table item #70</b> ("parallel resolution of joined tables")
 * reuses this exact pool for a second, coarser unit of parallelism —
 * whole joined tables, not one table's files — instead of a second pool.
 * That makes this pool's worker threads re-entrant: a table-level task
 * (#70) runs on a pool thread and then, while materializing its own
 * table, reaches #42's file-level decode again for that table's own
 * files. A fixed-size {@link ExecutorService} where a worker thread
 * submits more work to the <em>same</em> pool and then blocks waiting
 * for it is a textbook thread-starvation deadlock — enough concurrently-
 * running outer tasks can fill every worker thread, leaving none free to
 * ever run the inner tasks they're each waiting on. {@link
 * #isPoolThread()} exists so a caller can detect that it's already
 * running on one of this pool's own threads and fall back to running
 * its own sub-work sequentially instead of submitting it here too —
 * whichever level of parallelism (table or file) starts first keeps it
 * for that call chain; a nested level never compounds on top of it. See
 * {@code CombinedQueryExecutor.decodeAllFiles} and {@code
 * QueryCommand.materializeJoinTablesInParallel} for the two call sites
 * that actually apply this guard.
 *
 * #71 (operator-internal parallelism) is a further follow-up after #70.
 * Exposed as a plain {@link ExecutorService} rather than something
 * narrower so it doesn't need a second pool either.
 */
public final class DecodeThreadPool {

    private static final String THREAD_NAME_PREFIX = "labukdb-decode-";

    private static final ExecutorService INSTANCE = Executors.newFixedThreadPool(
            Math.max(1, Runtime.getRuntime().availableProcessors()), new DaemonThreadFactory());

    private DecodeThreadPool() {
    }

    public static ExecutorService get() {
        return INSTANCE;
    }

    /** True when called from one of this pool's own worker threads — see this class's own javadoc for why that matters. */
    public static boolean isPoolThread() {
        return Thread.currentThread().getName().startsWith(THREAD_NAME_PREFIX);
    }

    private static final class DaemonThreadFactory implements ThreadFactory {
        private final AtomicInteger counter = new AtomicInteger();

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, THREAD_NAME_PREFIX + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
