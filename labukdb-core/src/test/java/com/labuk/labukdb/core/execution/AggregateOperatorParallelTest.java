package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #71 (Phase C step 3): {@link AggregateOperator}'s
 * single-long-column {@code GROUP BY} fast path now computes partial
 * per-partition accumulators in parallel and merges them -- every
 * existing {@code AggregateOperatorTest} case is well under {@code
 * MIN_ROWS_FOR_PARALLEL_AGGREGATE} (50,000 rows), so none of them
 * actually exercise the new partitioned-then-merged path. This test uses
 * 200,000 rows cycling through 5 groups (so every group's rows are spread
 * across every partition on this machine, exactly the merge case that
 * matters), with ground truth for SUM/COUNT/MIN/MAX/AVG computed
 * independently in plain Java rather than trusting the operator's own
 * arithmetic.
 */
class AggregateOperatorParallelTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, long[] customerIds, long[] amounts) {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(customerId, amount)), allocator);
        root.allocateNew();
        BigIntVector idVector = (BigIntVector) root.getVector("customer_id");
        BigIntVector amountVector = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < customerIds.length; i++) {
            idVector.setSafe(i, customerIds[i]);
            amountVector.setSafe(i, amounts[i]);
        }
        root.setRowCount(customerIds.length);
        return root;
    }

    @Test
    void manyRowsCyclingThroughFewGroups_sumCountMinMaxAvgAllMatchIndependentlyComputedGroundTruth() {
        int rowCount = 200_000;
        int groupCount = 5;
        long[] customerIds = new long[rowCount];
        long[] amounts = new long[rowCount];

        Map<Long, Long> expectedSum = new HashMap<>();
        Map<Long, Long> expectedCount = new HashMap<>();
        Map<Long, Long> expectedMin = new HashMap<>();
        Map<Long, Long> expectedMax = new HashMap<>();

        for (int i = 0; i < rowCount; i++) {
            long group = i % groupCount;
            long amount = i;
            customerIds[i] = group;
            amounts[i] = amount;

            expectedSum.merge(group, amount, Long::sum);
            expectedCount.merge(group, 1L, Long::sum);
            expectedMin.merge(group, amount, Math::min);
            expectedMax.merge(group, amount, Math::max);
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator, customerIds, amounts);
             VectorSchemaRoot result = new AggregateOperator().aggregate(
                     List.of(batch), List.of("customer_id"),
                     List.of(
                             new AggregateSpec("amount", AggregateFunction.SUM, "sum_amount"),
                             new AggregateSpec("amount", AggregateFunction.COUNT, "count_amount"),
                             new AggregateSpec("amount", AggregateFunction.MIN, "min_amount"),
                             new AggregateSpec("amount", AggregateFunction.MAX, "max_amount"),
                             new AggregateSpec("amount", AggregateFunction.AVG, "avg_amount")),
                     allocator)) {

            assertEquals(groupCount, result.getRowCount());
            BigIntVector groupVector = (BigIntVector) result.getVector("customer_id");
            Float8Vector sumVector = (Float8Vector) result.getVector("sum_amount");
            BigIntVector countVector = (BigIntVector) result.getVector("count_amount");
            BigIntVector minVector = (BigIntVector) result.getVector("min_amount");
            BigIntVector maxVector = (BigIntVector) result.getVector("max_amount");
            Float8Vector avgVector = (Float8Vector) result.getVector("avg_amount");

            for (int row = 0; row < groupCount; row++) {
                long group = groupVector.get(row);
                assertEquals(expectedSum.get(group).doubleValue(), sumVector.get(row), 1e-9, "SUM for group " + group);
                assertEquals(expectedCount.get(group).longValue(), countVector.get(row), "COUNT for group " + group);
                assertEquals(expectedMin.get(group).longValue(), minVector.get(row), "MIN for group " + group);
                assertEquals(expectedMax.get(group).longValue(), maxVector.get(row), "MAX for group " + group);
                double expectedAvg = expectedSum.get(group).doubleValue() / expectedCount.get(group);
                assertEquals(expectedAvg, avgVector.get(row), 1e-9, "AVG for group " + group);
            }
        }
    }

    @Test
    void manyRowsWithSomeNullGroupKeys_nullGroupMergesCorrectlyAcrossPartitions() {
        int rowCount = 200_000;
        long[] customerIds = new long[rowCount];
        long[] amounts = new long[rowCount];
        long expectedNullGroupSum = 0;
        long expectedNullGroupCount = 0;

        for (int i = 0; i < rowCount; i++) {
            amounts[i] = i;
            if (i % 7 == 0) {
                customerIds[i] = Long.MIN_VALUE; // sentinel overwritten to null below via a nullable vector pass
                expectedNullGroupSum += i;
                expectedNullGroupCount++;
            } else {
                customerIds[i] = 1L; // everything else in one ordinary group
            }
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
            Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
            try (VectorSchemaRoot batch = VectorSchemaRoot.create(new Schema(List.of(customerId, amount)), allocator)) {
                batch.allocateNew();
                BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
                BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
                for (int i = 0; i < rowCount; i++) {
                    if (i % 7 == 0) {
                        idVector.setNull(i);
                    } else {
                        idVector.setSafe(i, customerIds[i]);
                    }
                    amountVector.setSafe(i, amounts[i]);
                }
                batch.setRowCount(rowCount);

                try (VectorSchemaRoot result = new AggregateOperator().aggregate(
                        List.of(batch), List.of("customer_id"),
                        List.of(new AggregateSpec("amount", AggregateFunction.SUM, "sum_amount"),
                                new AggregateSpec("amount", AggregateFunction.COUNT, "count_amount")),
                        allocator)) {

                    BigIntVector groupVector = (BigIntVector) result.getVector("customer_id");
                    Float8Vector sumVector = (Float8Vector) result.getVector("sum_amount");
                    BigIntVector countVector = (BigIntVector) result.getVector("count_amount");

                    int nullRow = -1;
                    for (int row = 0; row < result.getRowCount(); row++) {
                        if (groupVector.isNull(row)) {
                            nullRow = row;
                        }
                    }
                    assertTrue(nullRow >= 0, "a null-keyed group should be present in the result");
                    assertEquals((double) expectedNullGroupSum, sumVector.get(nullRow), 1e-9);
                    assertEquals(expectedNullGroupCount, countVector.get(nullRow));
                }
            }
        }
    }
}
