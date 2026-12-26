package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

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
 *
 * <b>Status-table item #53:</b> this "combine everything, then sort"
 * default is itself a memory-unbounded path — for a plain {@code ORDER
 * BY} (no {@code GROUP BY}/aggregate) over enough files, {@link #execute}
 * routes to {@link SpillableSortExecutor} instead, which never holds more
 * than one file's decoded batch (or one bounded merge pass's worth of
 * already-shrunk spill runs) in memory at once. See that class's own
 * javadoc for the mechanism and its named boundaries.
 */
public final class CombinedQueryExecutor {

    private final ParquetToArrowReader parquetReader = new ParquetToArrowReader();

    public VectorSchemaRoot execute(List<FileScan> files, List<String> projectedColumns,
                                     List<String> groupByColumns, List<AggregateSpec> aggregates,
                                     List<SortKey> sortKeys, long limit,
                                     BufferAllocator allocator) throws IOException {
        return execute(files, projectedColumns, groupByColumns, List.of(), aggregates, List.of(),
                sortKeys, limit, 0, allocator);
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
        return execute(files, projectedColumns, groupByColumns, groupingSets, aggregates, groupingFunctions,
                sortKeys, limit, 0, allocator);
    }

    /**
     * {@code offset} -- found via differential testing against SQLite:
     * {@code LIMIT n OFFSET m} was parsed but {@code OFFSET} silently
     * dropped, since neither this method nor anything it called ever
     * received the value at all. {@code SqlQueryTranslator} only ever
     * passes a non-zero {@code offset} alongside a real {@code sortKeys}/
     * {@code limit} (see {@code SqlQuery#offset}'s own javadoc); every
     * other existing caller keeps calling one of the overloads above,
     * which delegate here with {@code offset == 0} and are completely
     * unaffected.
     */
    public VectorSchemaRoot execute(List<FileScan> files, List<String> projectedColumns,
                                     List<String> groupByColumns, List<List<String>> groupingSets,
                                     List<AggregateSpec> aggregates, List<GroupingSpec> groupingFunctions,
                                     List<SortKey> sortKeys, long limit, long offset,
                                     BufferAllocator allocator) throws IOException {
        // Status-table item #53: a plain (no GROUP BY/aggregate) ORDER BY
        // over enough files to risk not fitting in memory at once skips
        // this method's own "combine everything, then sort" path entirely
        // -- see SpillableSortExecutor's own javadoc for the mechanism and
        // why GROUP BY/aggregate queries are explicitly excluded here.
        if (groupByColumns.isEmpty() && aggregates.isEmpty() && groupingSets.isEmpty()
                && !sortKeys.isEmpty() && files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL) {
            return new SpillableSortExecutor().sortSpillingToDisk(files, projectedColumns, sortKeys, limit, offset, allocator);
        }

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
            if (!sortKeys.isEmpty() || limit >= 0 || offset > 0) {
                VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(
                        current, sortKeys, limit, offset, allocator);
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
     * produced). Error handling (safely closing whatever the other files
     * already produced if one fails) is {@link ParallelFutures}'s job, not
     * duplicated here.
     *
     * Skips the thread pool entirely — decodes sequentially instead — in
     * two cases: a single file (or zero; nothing to parallelize, and it
     * avoids submit/{@code Future} overhead on the common single-file
     * case) or {@link DecodeThreadPool#isPoolThread()} being true (this
     * call is already nested inside a #70 table-level task running on the
     * pool's own thread — submitting more work to the same bounded pool
     * and blocking on it from inside the pool is exactly the thread-
     * starvation deadlock {@link DecodeThreadPool}'s own javadoc names;
     * see that javadoc for the full reasoning).
     */
    private List<VectorSchemaRoot> decodeAllFiles(List<FileScan> files, List<String> projectedColumns,
                                                     BufferAllocator allocator) throws IOException {
        if (files.size() <= 1 || DecodeThreadPool.isPoolThread()) {
            List<VectorSchemaRoot> result = new ArrayList<>(files.size());
            for (FileScan file : files) {
                result.add(parquetReader.read(file.dataFile(), allocator, projectedColumns,
                        file.residualPredicate(), file.partitionValues()));
            }
            return result;
        }

        List<Callable<VectorSchemaRoot>> tasks = new ArrayList<>(files.size());
        for (FileScan file : files) {
            tasks.add(() -> parquetReader.read(file.dataFile(), allocator, projectedColumns,
                    file.residualPredicate(), file.partitionValues()));
        }
        return ParallelFutures.submitAllAndCollect(DecodeThreadPool.get(), tasks, VectorSchemaRoot::close);
    }
}
