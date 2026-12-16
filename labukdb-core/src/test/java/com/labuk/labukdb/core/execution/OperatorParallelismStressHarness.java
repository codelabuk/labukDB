package com.labuk.labukdb.core.execution;

import org.apache.arrow.algorithm.sort.DefaultVectorComparators;
import org.apache.arrow.algorithm.sort.IndexSorter;
import org.apache.arrow.algorithm.sort.VectorValueComparator;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.List;
import java.util.Random;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same
 * convention as {@link ParallelDecodeStressHarness}/{@code
 * GcPauseStressHarness}. Status-table item #71's real payoff is wall-
 * clock latency for its two operator-internal parallel paths that
 * actually shipped -- {@code AggregateOperator}'s parallel partial-
 * aggregate-then-merge, and {@code SortLimitOperator}'s parallel merge
 * sort -- each measured here against the exact production sequential
 * code path it falls back to below its own size threshold (not a hand-
 * reimplemented baseline, so there's no risk of the baseline accidentally
 * doing less work than the real thing). A third candidate, a partitioned
 * {@code HashJoinOperator} build, was attempted, measured with an earlier
 * version of this same harness, found to be a net regression for the
 * common mostly-unique-key case, and reverted -- see that class's own
 * javadoc at the point its build loop used to call into this for the
 * full writeup; no benchmark for it remains here since the code it would
 * measure no longer exists.
 *
 * Not part of {@code mvn test}. Run directly, e.g.:
 * {@code mvn -pl labukdb-core test-compile exec:java -Dexec.mainClass=com.labuk.labukdb.core.execution.OperatorParallelismStressHarness -Dexec.classpathScope=test}
 */
public final class OperatorParallelismStressHarness {

    private static final int ROW_COUNT = 1_000_000;
    private static final int ITERATIONS = 10;

    public static void main(String[] args) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            benchmarkAggregate(allocator);
            benchmarkSort(allocator);
        }
    }

    // ---- AggregateOperator: parallel partial-aggregate-then-merge (#71) vs. the original sequential single pass ----

    /**
     * Times {@link AggregateOperator#singleColumnPartialOverRange}/{@code
     * computeSingleColumnPartials} directly (both package-visible for
     * this harness) instead of the whole {@code aggregate()} call, since
     * the merge-into-final-result and output-row-construction steps
     * after this are unchanged by this item either way. (#72's own
     * {@code HashJoinOperator} parallel-probe benchmark lives in its own
     * {@code HashJoinParallelProbeStressHarness}, not here -- this class's
     * own top-level javadoc already explains why no hash-join benchmark
     * remains in this particular harness.)
     */
    private static void benchmarkAggregate(BufferAllocator allocator) {
        long[] groupIds = new long[ROW_COUNT];
        long[] amounts = new long[ROW_COUNT];
        for (int i = 0; i < ROW_COUNT; i++) {
            groupIds[i] = i % 1000;
            amounts[i] = i;
        }

        Field groupField = new Field("group_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(new Schema(List.of(groupField, amountField)), allocator)) {
            batch.allocateNew();
            BigIntVector groupVector = (BigIntVector) batch.getVector("group_id");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < ROW_COUNT; i++) {
                groupVector.setSafe(i, groupIds[i]);
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(ROW_COUNT);

            List<AggregateSpec> aggregates = List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total"));
            AggregateOperator operator = new AggregateOperator();

            long sequentialTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                long start = System.nanoTime();
                operator.singleColumnPartialOverRange(batch, 0, ROW_COUNT, "group_id", aggregates);
                sequentialTotalNanos += System.nanoTime() - start;
            }

            long parallelTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                long start = System.nanoTime();
                operator.computeSingleColumnPartials(List.of(batch), "group_id", aggregates);
                parallelTotalNanos += System.nanoTime() - start;
            }

            report("AggregateOperator partial-aggregate pass (" + ROW_COUNT + " rows / 1000 groups)",
                    sequentialTotalNanos, parallelTotalNanos);
        }
    }

    // ---- SortLimitOperator: parallel merge sort (#71) vs. the original sequential IndexSorter call ----

    private static void benchmarkSort(BufferAllocator allocator) {
        long[] values = new long[ROW_COUNT];
        Random random = new Random(2);
        for (int i = 0; i < ROW_COUNT; i++) {
            values[i] = random.nextLong();
        }

        try (VectorSchemaRoot batch = longColumnBatch(allocator, "sort_key", values)) {
            long sequentialTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                try (IntVector indices = new IntVector("indices", allocator)) {
                    indices.allocateNew(ROW_COUNT);
                    for (int r = 0; r < ROW_COUNT; r++) {
                        indices.set(r, r);
                    }
                    indices.setValueCount(ROW_COUNT);

                    long start = System.nanoTime();
                    @SuppressWarnings("rawtypes")
                    VectorValueComparator comparator = DefaultVectorComparators.createDefaultComparator(batch.getVector("sort_key"));
                    comparator.attachVector(batch.getVector("sort_key"));
                    @SuppressWarnings("unchecked")
                    IndexSorter<ValueVector> sorter = new IndexSorter<>();
                    sorter.sort(batch.getVector("sort_key"), indices, comparator);
                    sequentialTotalNanos += System.nanoTime() - start;
                }
            }

            List<SortKey> sortKeys = List.of(new SortKey("sort_key", true));
            long parallelTotalNanos = 0;
            for (int i = 0; i < ITERATIONS; i++) {
                long start = System.nanoTime();
                try (IntVector indices = new SortLimitOperator().sortedIndices(batch, sortKeys, allocator)) {
                    parallelTotalNanos += System.nanoTime() - start;
                }
            }

            report("SortLimitOperator.sortedIndices (ORDER BY, " + ROW_COUNT + " rows)", sequentialTotalNanos, parallelTotalNanos);
        }
    }

    private static VectorSchemaRoot longColumnBatch(BufferAllocator allocator, String columnName, long[] values) {
        Field field = new Field(columnName, FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator);
        root.allocateNew();
        BigIntVector vector = (BigIntVector) root.getVector(columnName);
        for (int i = 0; i < values.length; i++) {
            vector.setSafe(i, values[i]);
        }
        root.setRowCount(values.length);
        return root;
    }

    private static void report(String label, long sequentialTotalNanos, long parallelTotalNanos) {
        double sequentialMsPerCall = sequentialTotalNanos / 1_000_000.0 / ITERATIONS;
        double parallelMsPerCall = parallelTotalNanos / 1_000_000.0 / ITERATIONS;
        System.out.printf("%s: sequential %.2f ms/call, parallel %.2f ms/call, speedup %.2fx%n",
                label, sequentialMsPerCall, parallelMsPerCall, sequentialMsPerCall / parallelMsPerCall);
    }
}
