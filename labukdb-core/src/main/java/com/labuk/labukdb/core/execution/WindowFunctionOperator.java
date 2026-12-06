package com.labuk.labukdb.core.execution;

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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Window functions, increment 1 — {@code ROW_NUMBER}/{@code RANK}/{@code
 * DENSE_RANK} and {@code SUM}/{@code COUNT}/{@code AVG}/{@code MIN}/{@code
 * MAX} as aggregate-window functions, each with its own {@code PARTITION
 * BY}/{@code ORDER BY} (see {@link WindowFunctionSpec}). Unlike {@link
 * AggregateOperator} (collapses rows), this is passthrough-shaped like
 * {@link ComputedColumnOperator}: every input row survives, in its
 * original order, plus one new column per spec — a window function needs
 * visibility into its whole partition, but the result is still one value
 * per original row, not one value per group.
 *
 * Implicit ANSI frame defaults only (no explicit {@code ROWS}/{@code RANGE
 * BETWEEN}): an aggregate-window spec with an empty {@link
 * WindowFunctionSpec#orderBy()} gets a whole-partition value (same number
 * repeated for every row in that partition); a non-empty {@code orderBy}
 * gets a running/cumulative value in that order ({@code UNBOUNDED
 * PRECEDING} to {@code CURRENT ROW}). Reuses {@link
 * SortLimitOperator#sortedIndices} for the per-spec {@code PARTITION BY}+
 * {@code ORDER BY} sort rather than re-deriving comparator composition.
 */
public final class WindowFunctionOperator {

    /**
     * {@code source} may carry more columns than the final output wants —
     * a spec's {@code PARTITION BY}/{@code ORDER BY}/aggregate-argument
     * column pulled in by {@code WindowFunctionOperator.operandColumns}
     * without being in the plain {@code SELECT} list — so, same convention
     * as {@link ComputedColumnOperator#project}, {@code passthroughColumns}
     * (the query's own {@code columns()}) is the authoritative final
     * column list, not every column {@code source} happens to carry.
     */
    public VectorSchemaRoot apply(VectorSchemaRoot source, List<String> passthroughColumns,
                                    List<WindowFunctionSpec> specs, BufferAllocator allocator) {
        int rowCount = source.getRowCount();
        List<Object[]> valuesBySpec = new ArrayList<>(specs.size());
        for (WindowFunctionSpec spec : specs) {
            valuesBySpec.add(computeValues(source, spec, allocator));
        }

        List<Field> outputFields = new ArrayList<>();
        for (String name : passthroughColumns) {
            outputFields.add(source.getVector(name).getField());
        }
        for (WindowFunctionSpec spec : specs) {
            outputFields.add(outputFieldFor(spec, source.getSchema()));
        }

        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(outputFields), allocator);
        result.allocateNew();

        int col = 0;
        for (String name : passthroughColumns) {
            FieldVector sourceVector = source.getVector(name);
            FieldVector dest = result.getVector(col++);
            for (int row = 0; row < rowCount; row++) {
                dest.copyFromSafe(row, row, sourceVector);
            }
        }
        for (int s = 0; s < specs.size(); s++) {
            FieldVector dest = result.getVector(col++);
            Object[] values = valuesBySpec.get(s);
            for (int row = 0; row < rowCount; row++) {
                setValue(dest, row, values[row]);
            }
        }
        result.setRowCount(rowCount);
        return result;
    }

    /**
     * Every column name a {@link WindowFunctionSpec} references —
     * {@code PARTITION BY}, the {@code OVER}'s own {@code ORDER BY}, and
     * the aggregate-window argument column — needed by {@code
     * core.logical.LogicalPlanBuilder} to widen column pruning so these
     * get decoded even when none is otherwise in the plain SELECT list.
     * Mirrors {@link ComputedColumnOperator#operandColumns} exactly.
     */
    public static Set<String> operandColumns(List<WindowFunctionSpec> specs) {
        Set<String> columns = new LinkedHashSet<>();
        for (WindowFunctionSpec spec : specs) {
            columns.addAll(spec.partitionBy());
            for (SortKey key : spec.orderBy()) {
                columns.add(key.column());
            }
            if (spec.column() != null) {
                columns.add(spec.column());
            }
        }
        return columns;
    }

    /** One spec's result, indexed by the *original* row position (not sorted order). */
    private Object[] computeValues(VectorSchemaRoot input, WindowFunctionSpec spec, BufferAllocator allocator) {
        int rowCount = input.getRowCount();
        Object[] output = new Object[rowCount];
        if (rowCount == 0) {
            return output;
        }

        List<SortKey> sortKeys = new ArrayList<>();
        for (String column : spec.partitionBy()) {
            sortKeys.add(new SortKey(column, true));
        }
        sortKeys.addAll(spec.orderBy());

        List<FieldVector> partitionVectors = spec.partitionBy().stream().map(input::getVector).toList();
        List<FieldVector> orderVectors = spec.orderBy().stream().map(k -> input.getVector(k.column())).toList();
        FieldVector valueVector = spec.column() != null ? input.getVector(spec.column()) : null;

        // Exactly one long-encodable PARTITION BY column -> compare two
        // sorted rows' raw encoded values directly, no List<Object>
        // allocation at all (there's nothing to combine; it's always one
        // value). Exactly one VARCHAR PARTITION BY column (Phase B of the
        // boxed-path audit) -> same idea, comparing raw bytes directly
        // against the vector's buffer instead (see VarCharEncoding).
        // More than one partition column, or a column that's neither,
        // falls back to extractKey's boxed comparison unchanged -- same
        // all-or-nothing discipline as AggregateOperator's/
        // HashJoinOperator's fast paths.
        boolean partitionLongFastPath = partitionVectors.size() == 1
                && LongEncoding.isLongEncodable(partitionVectors.get(0));
        boolean partitionVarCharFastPath = !partitionLongFastPath && partitionVectors.size() == 1
                && VarCharEncoding.isVarChar(partitionVectors.get(0));

        try (IntVector sortedIndices = new SortLimitOperator().sortedIndices(input, sortKeys, allocator)) {
            int pos = 0;
            while (pos < rowCount) {
                int start = pos;
                pos++;
                if (partitionLongFastPath) {
                    FieldVector partitionVector = partitionVectors.get(0);
                    int firstRow = sortedIndices.get(start);
                    boolean firstNull = partitionVector.isNull(firstRow);
                    long firstKey = firstNull ? 0L : LongEncoding.encodeLong(partitionVector, firstRow);
                    while (pos < rowCount && samePartitionKey(partitionVector, sortedIndices.get(pos), firstNull, firstKey)) {
                        pos++;
                    }
                } else if (partitionVarCharFastPath) {
                    VarCharVector partitionVector = (VarCharVector) partitionVectors.get(0);
                    int firstRow = sortedIndices.get(start);
                    boolean firstNull = partitionVector.isNull(firstRow);
                    while (pos < rowCount) {
                        int row = sortedIndices.get(pos);
                        if (!VarCharEncoding.sameValue(partitionVector, firstRow, firstNull, row, partitionVector.isNull(row))) {
                            break;
                        }
                        pos++;
                    }
                } else {
                    List<Object> partitionKey = extractKey(partitionVectors, sortedIndices.get(start));
                    while (pos < rowCount && extractKey(partitionVectors, sortedIndices.get(pos)).equals(partitionKey)) {
                        pos++;
                    }
                }
                processPartition(sortedIndices, start, pos, spec, valueVector, orderVectors, output);
            }
        }
        return output;
    }

    private static boolean samePartitionKey(FieldVector vector, int row, boolean firstNull, long firstKey) {
        boolean rowNull = vector.isNull(row);
        if (rowNull != firstNull) {
            return false;
        }
        return rowNull || LongEncoding.encodeLong(vector, row) == firstKey;
    }

    /** Fills {@code output} for one partition's sorted-position range {@code [start, end)}. */
    private void processPartition(IntVector sortedIndices, int start, int end, WindowFunctionSpec spec,
                                    FieldVector valueVector, List<FieldVector> orderVectors, Object[] output) {
        if (spec.function().isRanking()) {
            // Same idea as the PARTITION BY fast path in computeValues:
            // exactly one long-encodable or VARCHAR ORDER BY column needs
            // only a raw value comparison for tie detection, no
            // List<Object> per row. More than one order column, or a
            // column that's neither, falls back to extractKey's boxed
            // comparison unchanged.
            boolean orderFastPath = orderVectors.size() == 1 && LongEncoding.isLongEncodable(orderVectors.get(0));
            boolean orderVarCharFastPath = !orderFastPath && orderVectors.size() == 1
                    && VarCharEncoding.isVarChar(orderVectors.get(0));

            long rowNumber = 0;
            long rank = 0;
            long denseRank = 0;
            List<Object> prevOrderKey = null;
            boolean havePrev = false;
            boolean prevNull = false;
            long prevKey = 0L;
            int prevRow = -1;
            for (int pos = start; pos < end; pos++) {
                int originalRow = sortedIndices.get(pos);
                rowNumber++;

                boolean tiedWithPrev;
                if (orderFastPath) {
                    FieldVector orderVector = orderVectors.get(0);
                    boolean rowNull = orderVector.isNull(originalRow);
                    long rowKey = rowNull ? 0L : LongEncoding.encodeLong(orderVector, originalRow);
                    tiedWithPrev = havePrev && rowNull == prevNull && (rowNull || rowKey == prevKey);
                    prevNull = rowNull;
                    prevKey = rowKey;
                } else if (orderVarCharFastPath) {
                    VarCharVector orderVector = (VarCharVector) orderVectors.get(0);
                    boolean rowNull = orderVector.isNull(originalRow);
                    tiedWithPrev = havePrev && VarCharEncoding.sameValue(orderVector, originalRow, rowNull, prevRow, prevNull);
                    prevNull = rowNull;
                    prevRow = originalRow;
                } else {
                    List<Object> orderKey = extractKey(orderVectors, originalRow);
                    tiedWithPrev = havePrev && orderKey.equals(prevOrderKey);
                    prevOrderKey = orderKey;
                }

                if (!havePrev) {
                    rank = 1;
                    denseRank = 1;
                    havePrev = true;
                } else if (!tiedWithPrev) {
                    rank = rowNumber; // standard RANK: next distinct value's rank is its row number, leaving a gap over any tied run
                    denseRank++;
                }
                output[originalRow] = switch (spec.function()) {
                    case ROW_NUMBER -> rowNumber;
                    case RANK -> rank;
                    case DENSE_RANK -> denseRank;
                    default -> throw new IllegalStateException("Not a ranking function: " + spec.function());
                };
            }
            return;
        }

        Accumulator acc = new Accumulator();
        if (spec.orderBy().isEmpty()) {
            // Whole-partition: one pass to accumulate, then the same single result for every row.
            for (int pos = start; pos < end; pos++) {
                acc.accept(getValue(valueVector, sortedIndices.get(pos)));
            }
            Object value = acc.result(spec.function());
            for (int pos = start; pos < end; pos++) {
                output[sortedIndices.get(pos)] = value;
            }
        } else {
            // Running/cumulative: accumulate and assign in the same forward pass, in ORDER BY order.
            for (int pos = start; pos < end; pos++) {
                int originalRow = sortedIndices.get(pos);
                acc.accept(getValue(valueVector, originalRow));
                output[originalRow] = acc.result(spec.function());
            }
        }
    }

    private List<Object> extractKey(List<FieldVector> vectors, int row) {
        List<Object> key = new ArrayList<>(vectors.size());
        for (FieldVector vector : vectors) {
            key.add(getValue(vector, row));
        }
        return key;
    }

    /**
     * Mirrors {@link AggregateOperator.outputFieldFor} exactly (same
     * supported-functions shape, aggregate half) plus the three ranking
     * functions, which always produce a non-negative {@code Int64}.
     */
    static Field outputFieldFor(WindowFunctionSpec spec, Schema inputSchema) {
        return switch (spec.function()) {
            case ROW_NUMBER, RANK, DENSE_RANK, COUNT ->
                    new Field(spec.outputName(), FieldType.nullable(new ArrowType.Int(64, true)), null);
            case SUM, AVG -> new Field(spec.outputName(),
                    FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
            case MIN, MAX -> {
                Field sourceField = inputSchema.findField(spec.column());
                yield new Field(spec.outputName(), sourceField.getFieldType(), null);
            }
        };
    }

    /** Same primitive set and boxed-value convention as {@code AggregateOperator}'s own copy -- see that class's javadoc for why this isn't a shared utility. */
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

    /** Same accumulate/result logic as {@code AggregateOperator}'s own private {@code Accumulator} -- a deliberate small duplicate, not a shared utility (see that class's javadoc). */
    private static final class Accumulator {
        private double sum = 0;
        private long count = 0;
        private Object min;
        private Object max;

        @SuppressWarnings("unchecked")
        void accept(Object value) {
            if (value == null) {
                return;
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

        Object result(WindowFunction function) {
            return switch (function) {
                case SUM -> sum;
                case COUNT -> count;
                case AVG -> count == 0 ? null : sum / count;
                case MIN -> min;
                case MAX -> max;
                default -> throw new IllegalStateException("Not an aggregate-window function: " + function);
            };
        }
    }
}
