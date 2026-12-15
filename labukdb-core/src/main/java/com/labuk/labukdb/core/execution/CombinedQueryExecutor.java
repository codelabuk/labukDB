package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * The "answer a query that can't be served file-by-file independently"
 * executor — any query with {@code GROUP BY}/aggregates/{@code ORDER BY}/
 * {@code LIMIT} needs to see rows across every surviving file before
 * producing a result, unlike a plain scan. Shared by {@code labukdb-flight}
 * (one combined {@code DoGet} endpoint) and {@code labukdb-cli} (SQL
 * queries via {@code QueryCommand}) so both call one real implementation
 * instead of two copies that could drift — extracted from
 * {@code LabukDbFlightProducer}'s original inline combine-mode logic
 * verbatim, not rewritten.
 *
 * <b>Status-table item #42 (Phase C step 1):</b> every surviving file's
 * decode is independent of every other file's (confirmed by reading
 * {@link ParquetToArrowReader} — its only piece of instance state, the
 * schema footer cache, is a {@code ConcurrentHashMap} keyed by path and
 * not even touched by {@link ParquetToArrowReader#read}, only by the
 * separate schema-inference path), so they're decoded in parallel on
 * {@link DecodeThreadPool}'s shared pool, in file order, and then
 * combined into one root <em>sequentially</em> — {@link
 * VectorSchemaRootAppender#append} mutates the shared destination root
 * and was never meant to run from more than one thread at a time, but
 * appending an already-decoded batch is cheap compared to decoding it, so
 * there's nothing to gain by parallelizing that part too.
 *
 * <b>Named trade-off, not hidden:</b> every file's batch now exists in
 * memory <em>simultaneously</em> before being appended and closed,
 * instead of one at a time as the original sequential loop combined and
 * freed each batch before opening the next. Peak memory during the
 * decode phase scales with the number of files actually in flight at
 * once (bounded by {@link DecodeThreadPool}'s fixed size), not with the
 * total file count — a real cost in exchange for wall-clock parallelism,
 * worth a table with genuinely many files more than one with few.
 *
 * Combines decoded batches into one root (same {@link
 * VectorSchemaRootAppender} pattern {@code Compactor}/{@code TableMerger}
 * already use, including the {@code allocateNew()} gotcha — a bare
 * {@code create()} alone leaves zero-capacity buffers and fails on the
 * first variable-width column appended into it), then optionally
 * {@link AggregateOperator#aggregate}, then optionally
 * {@link SortLimitOperator#sortAndLimit}. Callers own the returned root
 * and must close it.
 */
public final class CombinedQueryExecutor {

    private final ParquetToArrowReader parquetReader = new ParquetToArrowReader();

    public VectorSchemaRoot execute(List<FileScan> files, List<String> projectedColumns,
                                     List<String> groupByColumns, List<AggregateSpec> aggregates,
                                     List<SortKey> sortKeys, long limit,
                                     BufferAllocator allocator) throws IOException {
        return execute(files, projectedColumns, groupByColumns, List.of(), aggregates, List.of(),
                sortKeys, limit, allocator);
    }

    /**
     * {@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP} (SQL engine
     * increment): same decode-and-combine loop as the plain overload
     * above, except when {@code groupingSets} is non-empty the combined
     * root is aggregated via {@link AggregateOperator#aggregateWithGroupingSets}
     * instead of the single-grouping-set {@link AggregateOperator#aggregate}
     * -- every other caller (every existing call site, which only ever
     * passes an empty {@code groupingSets}/{@code groupingFunctions} via
     * the plain overload) keeps running the exact original code path,
     * unchanged.
     */
    public VectorSchemaRoot execute(List<FileScan> files, List<String> projectedColumns,
                                     List<String> groupByColumns, List<List<String>> groupingSets,
                                     List<AggregateSpec> aggregates, List<GroupingSpec> groupingFunctions,
                                     List<SortKey> sortKeys, long limit,
                                     BufferAllocator allocator) throws IOException {
        VectorSchemaRoot current = null;
        try {
            List<VectorSchemaRoot> decoded = decodeAllFiles(files, projectedColumns, allocator);
            try {
                for (VectorSchemaRoot batch : decoded) {
                    if (current == null) {
                        current = VectorSchemaRoot.create(batch.getSchema(), allocator);
                        current.allocateNew();
                    }
                    VectorSchemaRootAppender.append(current, batch);
                }
            } finally {
                for (VectorSchemaRoot batch : decoded) {
                    batch.close();
                }
            }

            if (!groupByColumns.isEmpty() || !aggregates.isEmpty() || !groupingSets.isEmpty()) {
                VectorSchemaRoot aggregated = groupingSets.isEmpty()
                        ? new AggregateOperator().aggregate(List.of(current), groupByColumns, aggregates, allocator)
                        : new AggregateOperator().aggregateWithGroupingSets(
                                List.of(current), groupByColumns, groupingSets, aggregates, groupingFunctions, allocator);
                current.close();
                current = aggregated;
            }
            if (!sortKeys.isEmpty() || limit >= 0) {
                VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(
                        current, sortKeys, limit, allocator);
                current.close();
                current = sorted;
            }

            VectorSchemaRoot result = current;
            current = null; // ownership transferred to the caller
            return result;
        } finally {
            if (current != null) {
                current.close();
            }
        }
    }

    /**
     * Decodes every file independently, in parallel on {@link
     * DecodeThreadPool#get()}, returning the results in the same order
     * {@code files} was given — callers rely on that order to keep output
     * row order deterministic (same order a sequential loop would have
     * produced). A single file (or zero) skips the thread pool entirely —
     * nothing to parallelize, and avoids submit/{@code Future} overhead on
     * the common single-file case.
     *
     * On any file's decode failing, cancels every other still-pending
     * future, closes every batch already produced (both the ones this
     * method had already collected and any later one that happened to
     * finish before its cancellation took effect), and rethrows the
     * original {@link IOException} — never leaks a successfully-decoded
     * later file's Arrow buffers just because an earlier file in the list
     * failed.
     */
    private List<VectorSchemaRoot> decodeAllFiles(List<FileScan> files, List<String> projectedColumns,
                                                     BufferAllocator allocator) throws IOException {
        if (files.size() <= 1) {
            List<VectorSchemaRoot> result = new ArrayList<>(files.size());
            for (FileScan file : files) {
                result.add(parquetReader.read(file.dataFile(), allocator, projectedColumns,
                        file.residualPredicate(), file.partitionValues()));
            }
            return result;
        }

        ExecutorService pool = DecodeThreadPool.get();
        List<Future<VectorSchemaRoot>> futures = new ArrayList<>(files.size());
        for (FileScan file : files) {
            futures.add(pool.submit(() -> parquetReader.read(file.dataFile(), allocator, projectedColumns,
                    file.residualPredicate(), file.partitionValues())));
        }

        List<VectorSchemaRoot> decoded = new ArrayList<>(files.size());
        try {
            for (Future<VectorSchemaRoot> future : futures) {
                decoded.add(future.get());
            }
            return decoded;
        } catch (ExecutionException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            for (VectorSchemaRoot batch : decoded) {
                batch.close();
            }
            closeWhateverTheRemainingFuturesProduced(futures, decoded.size());

            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            if (cause instanceof IOException io) {
                throw io;
            }
            throw new IOException("Parallel file decode failed", cause);
        }
    }

    /**
     * {@code futures[alreadyCollected]} is the one whose {@code get()} just
     * threw (so it produced no batch to close); every index after it is
     * blocked on here too, even though this method is already failing —
     * deliberately, not a {@code cancel()} fire-and-forget. {@link
     * Future#cancel(boolean) cancel(false)} on a task that's already
     * running returns {@code true} (cancellation is considered to have
     * "succeeded") without actually stopping it, so treating a {@code
     * true} result as "nothing left to clean up" would let that task keep
     * running on {@link DecodeThreadPool}'s shared pool after this method
     * returns — on Windows, concretely observed as a still-open file
     * handle on the very table-scan file this query just finished
     * "failing" on. Blocking here instead guarantees every task this
     * method submitted has genuinely finished, one way or another, before
     * it returns.
     */
    private static void closeWhateverTheRemainingFuturesProduced(List<Future<VectorSchemaRoot>> futures, int alreadyCollected) {
        for (int i = alreadyCollected + 1; i < futures.size(); i++) {
            try {
                futures.get(i).get().close();
            } catch (Exception ignored) {
                // Already failed, or was interrupted while we waited for it -- nothing to close.
            }
        }
    }
}
