package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.execution.LongEncoding.CompositeLongKey;
import com.labuk.labukdb.core.execution.VarCharEncoding.CompositeVarCharKey;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * {@code GROUP BY} + {@code SUM}/{@code COUNT}/{@code MIN}/{@code MAX}/
 * {@code AVG} over one or more already-decoded, already-filtered Arrow
 * batches — see this class's package javadoc-equivalent in
 * {@code docs/ARCHITECTURE.md} for why it's scoped this way:
 * assumes all input fits in memory on one process (same assumption
 * {@code WriteBuffer.flush()} already makes combining buffered batches),
 * and is deliberately not wired into {@code flight}'s per-file-endpoint
 * serving model yet — that needs a real protocol decision this class
 * doesn't make for you.
 *
 * {@code MIN}/{@code MAX} compare the row values this class already
 * extracts as boxed Java objects (String/Integer/Long/Double/Boolean —
 * all natively {@link Comparable}) rather than reaching for
 * {@code arrow-algorithm}'s vector-index comparators, which are built for
 * comparing rows *within* a still-attached vector, not already-detached
 * scalar values — simpler and equally correct for this case.
 */
public final class AggregateOperator {

    public VectorSchemaRoot aggregate(
            List<VectorSchemaRoot> inputBatches,
            List<String> groupByColumns,
            List<AggregateSpec> aggregates,
            BufferAllocator allocator) {

        if (inputBatches.isEmpty()) {
            throw new IllegalArgumentException("At least one input batch is required");
        }

        // One primitive-typed group-by column -> hash as a raw long, no
        // boxed List<Object> key at all. One or more primitive-typed
        // columns (any count) -> hash as a CompositeLongKey, same no-
        // per-row-boxing idea generalized across columns (see
        // aggregateMultiColumnFast's own javadoc for the null-handling
        // nuance that generalization needs). One or more VARCHAR columns
        // (and nothing else mixed in) -> hash/compare raw UTF-8 bytes
        // directly against each vector's buffer via CompositeVarCharKey,
        // avoiding getValue's new String(...) copy+decode entirely (see
        // VarCharEncoding's own javadoc). A GROUP BY mixing long-encodable
        // and VARCHAR columns still falls through to the boxed path below
        // unchanged -- these two fast paths are parallel and separate, not
        // a unified mixed-type composite key.
        boolean allGroupColumnsLongEncodable = !groupByColumns.isEmpty() && groupByColumns.stream()
                .allMatch(c -> LongEncoding.isLongEncodable(inputBatches.get(0).getVector(c)));
        boolean allGroupColumnsVarChar = !groupByColumns.isEmpty() && groupByColumns.stream()
                .allMatch(c -> VarCharEncoding.isVarChar(inputBatches.get(0).getVector(c)));

        if (allGroupColumnsLongEncodable && groupByColumns.size() == 1) {
            return aggregateSingleColumnFast(inputBatches, groupByColumns.get(0), aggregates, allocator);
        }
        if (allGroupColumnsLongEncodable) {
            return aggregateMultiColumnFast(inputBatches, groupByColumns, aggregates, allocator);
        }
        if (allGroupColumnsVarChar) {
            return aggregateVarCharFast(inputBatches, groupByColumns, aggregates, allocator);
        }

        Map<List<Object>, Map<AggregateSpec, Accumulator>> groups = new LinkedHashMap<>();

        for (VectorSchemaRoot batch : inputBatches) {
            List<FieldVector> groupVectors = groupByColumns.stream().map(batch::getVector).toList();
            List<FieldVector> aggVectors = aggregates.stream().map(spec -> batch.getVector(spec.column())).toList();

            for (int row = 0; row < batch.getRowCount(); row++) {
                List<Object> key = new ArrayList<>(groupVectors.size());
                for (FieldVector v : groupVectors) {
                    key.add(getValue(v, row));
                }

                Map<AggregateSpec, Accumulator> accumulators =
                        groups.computeIfAbsent(key, k -> newAccumulators(aggregates));

                for (int i = 0; i < aggregates.size(); i++) {
                    AggregateSpec spec = aggregates.get(i);
                    Object value = getValue(aggVectors.get(i), row);
                    accumulators.get(spec).accept(value);
                }
            }
        }

        return buildResult(groups, groupByColumns, aggregates, inputBatches.get(0).getSchema(), allocator);
    }

    /**
     * {@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP} (SQL engine
     * increment): runs the ordinary, completely unchanged {@link
     * #aggregate} once per entry of {@code groupingSets} -- each entry is
     * its own flat {@code GROUP BY}, so every one of the four existing
     * fast/boxed paths above applies exactly as it already does for a
     * plain query -- then widens every sub-result to the full {@code
     * allGroupByColumns} shape (padding any column that particular set
     * omitted with {@code NULL}, exactly how real {@code CUBE}/{@code
     * ROLLUP} "super-aggregate" rows are supposed to read), fills in any
     * {@code groupingFunctions} column as a constant for that whole
     * sub-result (see {@link GroupingSpec}'s own javadoc for why a
     * constant, not a per-row computation, is correct here), and
     * concatenates every widened sub-result together via {@link
     * VectorSchemaRootAppender} -- the same concatenation primitive a
     * {@code UNION ALL} of N independent queries already uses in {@code
     * QueryCommand}, applied here to N grouping-set passes over the same
     * input instead.
     *
     * An empty entry in {@code groupingSets} (the grand-total row, from an
     * explicit {@code ()} or the empty end of a {@code CUBE}/{@code
     * ROLLUP} expansion) is just {@link #aggregate} called with an empty
     * {@code groupByColumns} list -- every row already falls into that
     * one implicit group, the same as a plain whole-table aggregate with
     * no {@code GROUP BY} at all; this inherits that path's existing
     * behavior for zero matching rows unchanged (not a new edge case this
     * method introduces).
     */
    public VectorSchemaRoot aggregateWithGroupingSets(
            List<VectorSchemaRoot> inputBatches,
            List<String> allGroupByColumns,
            List<List<String>> groupingSets,
            List<AggregateSpec> aggregates,
            List<GroupingSpec> groupingFunctions,
            BufferAllocator allocator) {

        Schema inputSchema = inputBatches.get(0).getSchema();
        List<Field> outputFields = new ArrayList<>();
        for (String column : allGroupByColumns) {
            outputFields.add(inputSchema.findField(column));
        }
        for (AggregateSpec spec : aggregates) {
            outputFields.add(outputFieldFor(spec, inputSchema));
        }
        for (GroupingSpec spec : groupingFunctions) {
            outputFields.add(new Field(spec.outputName(), FieldType.nullable(new ArrowType.Int(32, true)), null));
        }
        Schema outputSchema = new Schema(outputFields);

        VectorSchemaRoot combined = VectorSchemaRoot.create(outputSchema, allocator);
        combined.allocateNew();
        try {
            for (List<String> groupingSet : groupingSets) {
                try (VectorSchemaRoot subResult = aggregate(inputBatches, groupingSet, aggregates, allocator);
                     VectorSchemaRoot widened = widenToFullSchema(subResult, groupingSet, allGroupByColumns,
                             aggregates, groupingFunctions, outputSchema, allocator)) {
                    VectorSchemaRootAppender.append(combined, widened);
                }
            }
            return combined;
        } catch (RuntimeException e) {
            combined.close();
            throw e;
        }
    }

    /**
     * One grouping set's own narrow {@code (groupingSet ++ aggregates)}
     * result, re-shaped into the query's full {@code (allGroupByColumns ++
     * aggregates ++ groupingFunctions)} output shape: a column this set
     * doesn't group by reads as {@code NULL} in every row (the
     * "super-aggregate" {@code NULL} {@code CUBE}/{@code ROLLUP} rows are
     * defined to produce), and each {@code groupingFunctions} column is
     * the same constant bitmask for every row, since membership in {@code
     * groupingSet} doesn't vary row to row within one sub-result.
     */
    private VectorSchemaRoot widenToFullSchema(
            VectorSchemaRoot subResult, List<String> groupingSet, List<String> allGroupByColumns,
            List<AggregateSpec> aggregates, List<GroupingSpec> groupingFunctions,
            Schema outputSchema, BufferAllocator allocator) {

        VectorSchemaRoot widened = VectorSchemaRoot.create(outputSchema, allocator);
        widened.allocateNew();
        int rowCount = subResult.getRowCount();

        int col = 0;
        for (String column : allGroupByColumns) {
            FieldVector dest = widened.getVector(col++);
            int sourceIndex = groupingSet.indexOf(column);
            if (sourceIndex < 0) {
                for (int row = 0; row < rowCount; row++) {
                    dest.setNull(row);
                }
            } else {
                FieldVector src = subResult.getVector(sourceIndex);
                for (int row = 0; row < rowCount; row++) {
                    if (src.isNull(row)) {
                        dest.setNull(row);
                    } else {
                        dest.copyFromSafe(row, row, src);
                    }
                }
            }
        }
        int aggregateStartInSubResult = groupingSet.size();
        for (int i = 0; i < aggregates.size(); i++) {
            FieldVector dest = widened.getVector(col++);
            FieldVector src = subResult.getVector(aggregateStartInSubResult + i);
            for (int row = 0; row < rowCount; row++) {
                if (src.isNull(row)) {
                    dest.setNull(row);
                } else {
                    dest.copyFromSafe(row, row, src);
                }
            }
        }
        for (GroupingSpec spec : groupingFunctions) {
            int bitmask = 0;
            for (String column : spec.columns()) {
                bitmask = (bitmask << 1) | (groupingSet.contains(column) ? 0 : 1);
            }
            IntVector dest = (IntVector) widened.getVector(col++);
            for (int row = 0; row < rowCount; row++) {
                dest.setSafe(row, bitmask);
            }
        }
        widened.setRowCount(rowCount);
        return widened;
    }

    /**
     * Same grouping logic as the boxed path above, specialized for one
     * primitive-typed {@code GROUP BY} column: rows are bucketed by raw
     * {@code long} key, with no per-row boxing -- the only boxing left is
     * one {@code Long} per <em>distinct group</em> (as {@code keyToSlot}'s
     * key), not one per row, which is the actual win when groups are
     * smaller than the input (the common case). SQL groups every {@code
     * NULL} key value into one shared group (unlike a join key, which
     * never matches null to anything) -- there's no safe {@code long}
     * sentinel for null, so null-keyed rows are tracked in one separate
     * accumulator instead, bypassing {@code keyToSlot} entirely.
     */
    static final int MIN_ROWS_FOR_PARALLEL_AGGREGATE = 50_000;

    /** One partition's own partial groups plus its own null-group accumulators (if it saw any null-keyed row) -- see {@link #computeSingleColumnPartials} for how these merge. */
    record SingleColumnPartial(Map<Long, Map<AggregateSpec, Accumulator>> groups,
                                         Map<AggregateSpec, Accumulator> nullGroup) {}

    /**
     * Status-table item #71 (Phase C step 3): scoped to this one fast
     * path only (single long-encodable {@code GROUP BY} column) -- the
     * common case, and the one whose per-partition state (a key-to-
     * accumulators map plus a separate null-group) is simple and uniform
     * enough to partition and merge cleanly. The boxed, multi-column
     * composite, and VARCHAR composite {@code GROUP BY} paths each track
     * additional per-slot "representative value" state in a shape that's
     * specific to that path, so generalizing this same partition-then-
     * merge approach to all four would cost meaningfully more change
     * surface for less common cases -- a named scope boundary, not a
     * silently dropped one, same precedent as #49/#50's own scope
     * decisions; revisit if one of those paths shows up as a real
     * bottleneck.
     *
     * Below {@link #MIN_ROWS_FOR_PARALLEL_AGGREGATE} total rows, or
     * already running on one of {@link DecodeThreadPool}'s own worker
     * threads (same nesting-deadlock concern #70/#71's {@code
     * HashJoinOperator} counterpart already names), scans every batch on
     * the calling thread exactly as before this item. Otherwise splits
     * each batch's own row range into contiguous partitions (one per
     * available processor), computes one independent partial result per
     * partition in parallel on {@link DecodeThreadPool#get()} -- each
     * partition's own key-to-accumulator map and null-group accumulator,
     * completely independent of every other partition's -- then merges
     * every partition's accumulators into one final result sequentially,
     * via {@link Accumulator#mergeFrom}. {@code SUM}/{@code COUNT} merge
     * by addition, {@code MIN}/{@code MAX} by taking the min/max of the
     * partial mins/maxes, and {@code AVG} is still derived from the
     * merged sum/count at read time -- the same per-spec logic {@link
     * Accumulator#accept} already encodes, just applied partition-to-
     * partition instead of row-to-accumulator.
     */
    private VectorSchemaRoot aggregateSingleColumnFast(
            List<VectorSchemaRoot> inputBatches, String groupByColumn,
            List<AggregateSpec> aggregates, BufferAllocator allocator) {

        List<SingleColumnPartial> partials = computeSingleColumnPartials(inputBatches, groupByColumn, aggregates);

        Map<Long, Map<AggregateSpec, Accumulator>> mergedGroups = new LinkedHashMap<>();
        Map<AggregateSpec, Accumulator> mergedNullGroup = null;
        for (SingleColumnPartial partial : partials) {
            for (Map.Entry<Long, Map<AggregateSpec, Accumulator>> entry : partial.groups().entrySet()) {
                Map<AggregateSpec, Accumulator> target =
                        mergedGroups.computeIfAbsent(entry.getKey(), k -> newAccumulators(aggregates));
                mergeAccumulators(target, entry.getValue(), aggregates);
            }
            if (partial.nullGroup() != null) {
                if (mergedNullGroup == null) {
                    mergedNullGroup = newAccumulators(aggregates);
                }
                mergeAccumulators(mergedNullGroup, partial.nullGroup(), aggregates);
            }
        }

        FieldVector representativeGroupVector = inputBatches.get(0).getVector(groupByColumn);
        List<Field> outputFields = new ArrayList<>();
        outputFields.add(inputBatches.get(0).getSchema().findField(groupByColumn));
        for (AggregateSpec spec : aggregates) {
            outputFields.add(outputFieldFor(spec, inputBatches.get(0).getSchema()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(outputFields), allocator);
        result.allocateNew();

        int row = 0;
        for (Map.Entry<Long, Map<AggregateSpec, Accumulator>> entry : mergedGroups.entrySet()) {
            LongEncoding.setLongKey(result.getVector(0), row, representativeGroupVector, entry.getKey());
            writeAccumulators(result, row, 1, entry.getValue(), aggregates);
            row++;
        }
        if (mergedNullGroup != null) {
            result.getVector(0).setNull(row);
            writeAccumulators(result, row, 1, mergedNullGroup, aggregates);
            row++;
        }
        result.setRowCount(row);
        return result;
    }

    List<SingleColumnPartial> computeSingleColumnPartials(
            List<VectorSchemaRoot> inputBatches, String groupByColumn, List<AggregateSpec> aggregates) {

        long totalRows = inputBatches.stream().mapToLong(VectorSchemaRoot::getRowCount).sum();
        if (totalRows < MIN_ROWS_FOR_PARALLEL_AGGREGATE || DecodeThreadPool.isPoolThread()) {
            List<SingleColumnPartial> result = new ArrayList<>(inputBatches.size());
            for (VectorSchemaRoot batch : inputBatches) {
                result.add(singleColumnPartialOverRange(batch, 0, batch.getRowCount(), groupByColumn, aggregates));
            }
            return result;
        }

        int processors = Runtime.getRuntime().availableProcessors();
        List<Callable<SingleColumnPartial>> tasks = new ArrayList<>();
        for (VectorSchemaRoot batch : inputBatches) {
            int rowCount = batch.getRowCount();
            int partitionCount = Math.max(1, Math.min(processors, rowCount / MIN_ROWS_FOR_PARALLEL_AGGREGATE));
            int chunkSize = (rowCount + partitionCount - 1) / partitionCount;
            for (int p = 0; p < partitionCount; p++) {
                int start = p * chunkSize;
                int end = Math.min(rowCount, start + chunkSize);
                if (start >= end) {
                    continue;
                }
                tasks.add(() -> singleColumnPartialOverRange(batch, start, end, groupByColumn, aggregates));
            }
        }
        try {
            return ParallelFutures.submitAllAndCollect(DecodeThreadPool.get(), tasks, r -> { });
        } catch (IOException e) {
            // Pure in-memory computation over already-decoded vectors --
            // this should never actually happen, but the checked
            // signature ParallelFutures shares with its I/O-bound callers
            // (#42/#70) still has to be handled here too.
            throw new RuntimeException("Parallel partial-aggregate partition failed", e);
        }
    }

    SingleColumnPartial singleColumnPartialOverRange(
            VectorSchemaRoot batch, int start, int end, String groupByColumn, List<AggregateSpec> aggregates) {

        FieldVector groupVector = batch.getVector(groupByColumn);
        List<FieldVector> aggVectors = aggregates.stream().map(spec -> batch.getVector(spec.column())).toList();

        Map<Long, Map<AggregateSpec, Accumulator>> groups = new LinkedHashMap<>();
        Map<AggregateSpec, Accumulator> nullGroup = null;

        for (int row = start; row < end; row++) {
            Map<AggregateSpec, Accumulator> accumulators;
            if (groupVector.isNull(row)) {
                if (nullGroup == null) {
                    nullGroup = newAccumulators(aggregates);
                }
                accumulators = nullGroup;
            } else {
                long key = LongEncoding.encodeLong(groupVector, row);
                accumulators = groups.computeIfAbsent(key, k -> newAccumulators(aggregates));
            }

            for (int i = 0; i < aggregates.size(); i++) {
                AggregateSpec spec = aggregates.get(i);
                Object value = getValue(aggVectors.get(i), row);
                accumulators.get(spec).accept(value);
            }
        }
        return new SingleColumnPartial(groups, nullGroup);
    }

    private static void mergeAccumulators(Map<AggregateSpec, Accumulator> target,
                                           Map<AggregateSpec, Accumulator> source, List<AggregateSpec> aggregates) {
        for (AggregateSpec spec : aggregates) {
            target.get(spec).mergeFrom(source.get(spec));
        }
    }

    /**
     * Same idea as {@link #aggregateSingleColumnFast}, generalized to more
     * than one long-encodable group-by column via {@link CompositeLongKey}.
     * Unlike the single-column case, there is no single shared "null
     * group": {@code GROUP BY (a,b)} with {@code a=NULL,b=1} and {@code
     * a=NULL,b=2} must stay separate groups, so null-ness is tracked per
     * column in the key's {@code nullMask} instead of diverted to a
     * separate accumulator -- every row still participates in exactly one
     * composite-key bucket, matching {@code GROUP BY}'s standard
     * "NULLs in the same combination of positions group together" rule.
     */
    private VectorSchemaRoot aggregateMultiColumnFast(
            List<VectorSchemaRoot> inputBatches, List<String> groupByColumns,
            List<AggregateSpec> aggregates, BufferAllocator allocator) {

        Map<CompositeLongKey, Integer> keyToSlot = new LinkedHashMap<>();
        List<long[]> representativeValuesBySlot = new ArrayList<>();
        List<Map<AggregateSpec, Accumulator>> accumulatorsBySlot = new ArrayList<>();

        for (VectorSchemaRoot batch : inputBatches) {
            List<FieldVector> groupVectors = groupByColumns.stream().map(batch::getVector).toList();
            List<FieldVector> aggVectors = aggregates.stream().map(spec -> batch.getVector(spec.column())).toList();

            for (int row = 0; row < batch.getRowCount(); row++) {
                long[] values = new long[groupVectors.size()];
                long nullMask = 0L;
                for (int c = 0; c < groupVectors.size(); c++) {
                    FieldVector v = groupVectors.get(c);
                    if (v.isNull(row)) {
                        nullMask |= 1L << c;
                    } else {
                        values[c] = LongEncoding.encodeLong(v, row);
                    }
                }
                CompositeLongKey key = new CompositeLongKey(values, nullMask);

                Integer slot = keyToSlot.get(key);
                if (slot == null) {
                    slot = accumulatorsBySlot.size();
                    keyToSlot.put(key, slot);
                    representativeValuesBySlot.add(values);
                    accumulatorsBySlot.add(newAccumulators(aggregates));
                }
                Map<AggregateSpec, Accumulator> accumulators = accumulatorsBySlot.get(slot);

                for (int i = 0; i < aggregates.size(); i++) {
                    AggregateSpec spec = aggregates.get(i);
                    Object value = getValue(aggVectors.get(i), row);
                    accumulators.get(spec).accept(value);
                }
            }
        }

        List<FieldVector> representativeGroupVectors =
                groupByColumns.stream().map(inputBatches.get(0)::getVector).toList();
        List<Field> outputFields = new ArrayList<>();
        for (String column : groupByColumns) {
            outputFields.add(inputBatches.get(0).getSchema().findField(column));
        }
        for (AggregateSpec spec : aggregates) {
            outputFields.add(outputFieldFor(spec, inputBatches.get(0).getSchema()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(outputFields), allocator);
        result.allocateNew();

        int row = 0;
        for (Map.Entry<CompositeLongKey, Integer> entry : keyToSlot.entrySet()) {
            long[] values = representativeValuesBySlot.get(entry.getValue());
            for (int c = 0; c < groupByColumns.size(); c++) {
                FieldVector dest = result.getVector(c);
                if (isNullColumn(entry.getKey(), c)) {
                    dest.setNull(row);
                } else {
                    LongEncoding.setLongKey(dest, row, representativeGroupVectors.get(c), values[c]);
                }
            }
            writeAccumulators(result, row, groupByColumns.size(), accumulatorsBySlot.get(entry.getValue()), aggregates);
            row++;
        }
        result.setRowCount(row);
        return result;
    }

    private static boolean isNullColumn(CompositeLongKey key, int column) {
        return (key.nullMask() & (1L << column)) != 0;
    }

    /**
     * Phase B of the boxed-path audit: same slot-bucketing idea as {@link
     * #aggregateMultiColumnFast}, specialized for VARCHAR group-by columns
     * via {@link CompositeVarCharKey} instead of {@link CompositeLongKey}
     * -- no {@code new String(...)} allocation per row at all, since the
     * key compares/hashes raw bytes directly against each vector's buffer.
     * Representative output rows are copied out with {@code
     * copyFromSafe}, the same primitive-to-primitive-style copy {@link
     * HashJoinOperator#copyValue} already uses, rather than through any
     * boxed value.
     */
    private VectorSchemaRoot aggregateVarCharFast(
            List<VectorSchemaRoot> inputBatches, List<String> groupByColumns,
            List<AggregateSpec> aggregates, BufferAllocator allocator) {

        Map<CompositeVarCharKey, Integer> keyToSlot = new LinkedHashMap<>();
        List<VarCharVector[]> representativeVectorsBySlot = new ArrayList<>();
        List<int[]> representativeRowsBySlot = new ArrayList<>();
        List<Map<AggregateSpec, Accumulator>> accumulatorsBySlot = new ArrayList<>();

        for (VectorSchemaRoot batch : inputBatches) {
            VarCharVector[] groupVectors = groupByColumns.stream()
                    .map(c -> (VarCharVector) batch.getVector(c)).toArray(VarCharVector[]::new);
            List<FieldVector> aggVectors = aggregates.stream().map(spec -> batch.getVector(spec.column())).toList();

            for (int row = 0; row < batch.getRowCount(); row++) {
                int[] rows = new int[groupVectors.length];
                long nullMask = 0L;
                for (int c = 0; c < groupVectors.length; c++) {
                    rows[c] = row;
                    if (groupVectors[c].isNull(row)) {
                        nullMask |= 1L << c;
                    }
                }
                CompositeVarCharKey key = new CompositeVarCharKey(groupVectors, rows, nullMask);

                Integer slot = keyToSlot.get(key);
                if (slot == null) {
                    slot = accumulatorsBySlot.size();
                    keyToSlot.put(key, slot);
                    representativeVectorsBySlot.add(groupVectors);
                    representativeRowsBySlot.add(rows);
                    accumulatorsBySlot.add(newAccumulators(aggregates));
                }
                Map<AggregateSpec, Accumulator> accumulators = accumulatorsBySlot.get(slot);

                for (int i = 0; i < aggregates.size(); i++) {
                    AggregateSpec spec = aggregates.get(i);
                    Object value = getValue(aggVectors.get(i), row);
                    accumulators.get(spec).accept(value);
                }
            }
        }

        List<Field> outputFields = new ArrayList<>();
        for (String column : groupByColumns) {
            outputFields.add(inputBatches.get(0).getSchema().findField(column));
        }
        for (AggregateSpec spec : aggregates) {
            outputFields.add(outputFieldFor(spec, inputBatches.get(0).getSchema()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(outputFields), allocator);
        result.allocateNew();

        int row = 0;
        for (Map.Entry<CompositeVarCharKey, Integer> entry : keyToSlot.entrySet()) {
            VarCharVector[] vectors = representativeVectorsBySlot.get(entry.getValue());
            int[] rows = representativeRowsBySlot.get(entry.getValue());
            for (int c = 0; c < groupByColumns.size(); c++) {
                FieldVector dest = result.getVector(c);
                if (vectors[c].isNull(rows[c])) {
                    dest.setNull(row);
                } else {
                    dest.copyFromSafe(rows[c], row, vectors[c]);
                }
            }
            writeAccumulators(result, row, groupByColumns.size(), accumulatorsBySlot.get(entry.getValue()), aggregates);
            row++;
        }
        result.setRowCount(row);
        return result;
    }

    private void writeAccumulators(VectorSchemaRoot result, int row, int startCol,
                                    Map<AggregateSpec, Accumulator> accumulators, List<AggregateSpec> aggregates) {
        int col = startCol;
        for (AggregateSpec spec : aggregates) {
            setValue(result.getVector(col++), row, accumulators.get(spec).result(spec.function()));
        }
    }

    private Map<AggregateSpec, Accumulator> newAccumulators(List<AggregateSpec> aggregates) {
        Map<AggregateSpec, Accumulator> map = new LinkedHashMap<>();
        for (AggregateSpec spec : aggregates) {
            map.put(spec, new Accumulator());
        }
        return map;
    }

    @SuppressWarnings("unchecked")
    private VectorSchemaRoot buildResult(
            Map<List<Object>, Map<AggregateSpec, Accumulator>> groups,
            List<String> groupByColumns,
            List<AggregateSpec> aggregates,
            Schema inputSchema,
            BufferAllocator allocator) {

        List<Field> outputFields = new ArrayList<>();
        for (String column : groupByColumns) {
            outputFields.add(inputSchema.findField(column));
        }
        for (AggregateSpec spec : aggregates) {
            outputFields.add(outputFieldFor(spec, inputSchema));
        }

        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(outputFields), allocator);
        result.allocateNew();

        int row = 0;
        for (Map.Entry<List<Object>, Map<AggregateSpec, Accumulator>> entry : groups.entrySet()) {
            int col = 0;
            for (Object groupValue : entry.getKey()) {
                setValue(result.getVector(col++), row, groupValue);
            }
            for (AggregateSpec spec : aggregates) {
                Accumulator acc = entry.getValue().get(spec);
                setValue(result.getVector(col++), row, acc.result(spec.function()));
            }
            row++;
        }
        result.setRowCount(row);
        return result;
    }

    /**
     * Pure function of {@code (spec, inputSchema)}, no instance state —
     * also used by {@code flight/} to compute an aggregate query's output
     * schema at {@code GetFlightInfo} time, without running the
     * aggregation itself.
     */
    public static Field outputFieldFor(AggregateSpec spec, Schema inputSchema) {
        return switch (spec.function()) {
            case COUNT -> new Field(spec.outputName(), FieldType.nullable(new ArrowType.Int(64, true)), null);
            case SUM, AVG -> new Field(spec.outputName(),
                    FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            case MIN, MAX -> {
                Field sourceField = inputSchema.findField(spec.column());
                yield new Field(spec.outputName(), sourceField.getFieldType(), null);
            }
        };
    }

    private Object getValue(FieldVector vector, int index) {
        if (vector.isNull(index)) {
            return null;
        }
        if (vector instanceof IntVector v) return v.get(index);
        if (vector instanceof BigIntVector v) return v.get(index);
        if (vector instanceof Float4Vector v) return v.get(index);
        if (vector instanceof Float8Vector v) return v.get(index);
        if (vector instanceof BitVector v) return v.get(index) != 0;
        if (vector instanceof VarCharVector v) return new String(v.get(index), StandardCharsets.UTF_8);
        if (vector instanceof TimeStampMicroVector v) return v.get(index);
        throw new UnsupportedOperationException("Unsupported vector type in execution/: " + vector.getClass());
    }

    @SuppressWarnings("unchecked")
    private void setValue(FieldVector vector, int index, Object value) {
        if (value == null) {
            vector.setNull(index);
            return;
        }
        if (vector instanceof IntVector v) v.setSafe(index, (Integer) value);
        else if (vector instanceof BigIntVector v) v.setSafe(index, ((Number) value).longValue());
        else if (vector instanceof Float4Vector v) v.setSafe(index, (Float) value);
        else if (vector instanceof Float8Vector v) v.setSafe(index, ((Number) value).doubleValue());
        else if (vector instanceof BitVector v) v.setSafe(index, ((Boolean) value) ? 1 : 0);
        else if (vector instanceof VarCharVector v) v.setSafe(index, value.toString().getBytes(StandardCharsets.UTF_8));
        else if (vector instanceof TimeStampMicroVector v) v.setSafe(index, ((Number) value).longValue());
        else throw new UnsupportedOperationException("Unsupported vector type in execution/: " + vector.getClass());
    }

    /** Running state for one group's one {@link AggregateSpec}. */
    private static final class Accumulator {
        private double sum = 0;
        private long count = 0;
        private Object min;
        private Object max;

        @SuppressWarnings("unchecked")
        void accept(Object value) {
            if (value == null) {
                return; // SQL-style: aggregates skip nulls rather than propagating them
            }
            count++;
            if (value instanceof Number n) {
                sum += n.doubleValue();
            }
            Comparable<Object> comparable = (Comparable<Object>) value;
            if (min == null || comparable.compareTo(min) < 0) {
                min = value;
            }
            if (max == null || comparable.compareTo(max) > 0) {
                max = value;
            }
        }

        Object result(AggregateFunction function) {
            return switch (function) {
                case SUM -> sum;
                case COUNT -> count;
                case AVG -> count == 0 ? null : sum / count;
                case MIN -> min;
                case MAX -> max;
            };
        }

        /**
         * Folds another partition's own accumulator for the same {@code
         * AggregateSpec} into this one -- {@link #aggregateSingleColumnFast}'s
         * parallel partial-aggregate step. {@code sum}/{@code count} merge
         * by addition (so {@code AVG}, derived from both at {@link #result}
         * time, comes out correct without needing its own merge rule);
         * {@code min}/{@code max} merge by taking the min/max of the two
         * partitions' own min/max -- correct because a partition's minimum
         * is never smaller than the true overall minimum could be ruled out
         * by, and likewise for maximum. A partition that saw zero rows for
         * this group (its own {@code count == 0}) contributes nothing --
         * {@code min == null}/{@code max == null} at that point, so there's
         * nothing valid to compare against this accumulator's own value.
         */
        @SuppressWarnings("unchecked")
        void mergeFrom(Accumulator other) {
            if (other.count == 0) {
                return;
            }
            sum += other.sum;
            count += other.count;
            if (min == null || (other.min != null && ((Comparable<Object>) other.min).compareTo(min) < 0)) {
                min = other.min;
            }
            if (max == null || (other.max != null && ((Comparable<Object>) other.max).compareTo(max) > 0)) {
                max = other.max;
            }
        }
    }
}
