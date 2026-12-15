package com.labuk.labukdb.core.execution;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Consumer;

/**
 * Shared "submit every task, collect every result, and if any one of them
 * fails, safely close whatever the others already produced" pattern used
 * by both {@link CombinedQueryExecutor} (status-table #42 -- one table's
 * files, decoded in parallel) and {@code core.cli.QueryCommand} (#70 --
 * every joined table's own scan, materialized in parallel). Pulled out
 * once it had a second real caller, same threshold this project already
 * uses elsewhere ({@link JoinCostModel}, {@code PredicateMatcher}-shaped
 * extractions).
 *
 * <b>Never calls {@link Future#cancel}.</b> {@code cancel(false)} on a
 * task that's already running returns {@code true} (cancellation
 * considered to have "succeeded") without actually stopping it — treating
 * that as "nothing left to clean up" lets the task keep running on the
 * shared pool after this method has already returned, which #42's own
 * tests caught concretely as a still-open file handle on Windows. Every
 * remaining future is instead blocked on directly, guaranteeing nothing
 * submitted here is still running by the time this method returns, one
 * way or the other.
 */
public final class ParallelFutures {

    private ParallelFutures() {
    }

    /**
     * @param closer releases whatever a successfully-completed task
     *               produced — called on every result this method
     *               collected, whether it's being returned to the caller
     *               (the whole-batch success case) or discarded because a
     *               <em>different</em> task failed (the failure-cleanup
     *               case below).
     */
    public static <T> List<T> submitAllAndCollect(ExecutorService pool, List<? extends Callable<T>> tasks,
                                                     Consumer<T> closer) throws IOException {
        List<Future<T>> futures = new ArrayList<>(tasks.size());
        for (Callable<T> task : tasks) {
            futures.add(pool.submit(task));
        }

        List<T> collected = new ArrayList<>(tasks.size());
        try {
            for (Future<T> future : futures) {
                collected.add(future.get());
            }
            return collected;
        } catch (ExecutionException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            for (T result : collected) {
                closer.accept(result);
            }
            // futures[collected.size()] is the one whose get() just threw
            // (so it produced nothing to close); every index after it is
            // blocked on here too, even though this method is already
            // failing -- see this class's own javadoc for why that's not
            // optional.
            for (int i = collected.size() + 1; i < futures.size(); i++) {
                try {
                    closer.accept(futures.get(i).get());
                } catch (Exception ignored) {
                    // Already failed, or was interrupted while we waited for it -- nothing to close.
                }
            }

            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            if (cause instanceof IOException io) {
                throw io;
            }
            throw new IOException("A parallel task failed", cause);
        }
    }
}
