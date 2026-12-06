package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class WindowFunctionOperatorTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, String[] depts, Long[] amounts) {
        Field deptField = new Field("dept", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(deptField, amountField)), allocator);
        root.allocateNew();
        VarCharVector dv = (VarCharVector) root.getVector("dept");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < depts.length; i++) {
            dv.setSafe(i, depts[i].getBytes(StandardCharsets.UTF_8));
            if (amounts[i] == null) {
                av.setNull(i);
            } else {
                av.setSafe(i, amounts[i]);
            }
        }
        root.setRowCount(depts.length);
        return root;
    }

    /** BigIntVector partition/order columns -- for exercising the long-encodable fast path instead of the boxed VARCHAR path above. */
    private VectorSchemaRoot buildNumericBatch(BufferAllocator allocator, Long[] deptIds, Long[] amounts) {
        Field deptField = new Field("dept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(deptField, amountField)), allocator);
        root.allocateNew();
        BigIntVector dv = (BigIntVector) root.getVector("dept_id");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < deptIds.length; i++) {
            if (deptIds[i] == null) dv.setNull(i); else dv.setSafe(i, deptIds[i]);
            if (amounts[i] == null) av.setNull(i); else av.setSafe(i, amounts[i]);
        }
        root.setRowCount(deptIds.length);
        return root;
    }

    private Map<String, Object> rowAsMap(VectorSchemaRoot result, int row) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (var vector : result.getFieldVectors()) {
            map.put(vector.getField().getName(), vector.getObject(row));
        }
        return map;
    }

    @Test
    void rowNumber_resetsPerPartition_incrementsInOrderByOrder() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "a", "a", "b", "b"},
                     new Long[] {30L, 10L, 20L, 200L, 100L})) {

            WindowFunctionSpec spec = new WindowFunctionSpec(WindowFunction.ROW_NUMBER, null,
                    List.of("dept"), List.of(new SortKey("amount", true)), "rn");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept", "amount"), List.of(spec), allocator)) {
                assertEquals(5, result.getRowCount());
                assertEquals(3L, rowAsMap(result, 0).get("rn")); // dept a, amount 30 -> largest
                assertEquals(1L, rowAsMap(result, 1).get("rn")); // dept a, amount 10 -> smallest
                assertEquals(2L, rowAsMap(result, 2).get("rn")); // dept a, amount 20 -> middle
                assertEquals(2L, rowAsMap(result, 3).get("rn")); // dept b, amount 200 -> largest
                assertEquals(1L, rowAsMap(result, 4).get("rn")); // dept b, amount 100 -> smallest
            }
        }
    }

    @Test
    void rankAndDenseRank_tiedValues_standardGapBehavior() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "a", "a", "a", "a", "a", "a"},
                     new Long[] {10L, 10L, 20L, 30L, 30L, 30L, 40L})) {

            WindowFunctionSpec rankSpec = new WindowFunctionSpec(WindowFunction.RANK, null,
                    List.of(), List.of(new SortKey("amount", true)), "r");
            WindowFunctionSpec denseSpec = new WindowFunctionSpec(WindowFunction.DENSE_RANK, null,
                    List.of(), List.of(new SortKey("amount", true)), "dr");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("amount"), List.of(rankSpec, denseSpec), allocator)) {
                long[] expectedRank = {1, 1, 3, 4, 4, 4, 7};
                long[] expectedDense = {1, 1, 2, 3, 3, 3, 4};
                for (int row = 0; row < 7; row++) {
                    Map<String, Object> values = rowAsMap(result, row);
                    assertEquals(expectedRank[row], values.get("r"), "RANK at row " + row);
                    assertEquals(expectedDense[row], values.get("dr"), "DENSE_RANK at row " + row);
                }
            }
        }
    }

    @Test
    void wholePartitionAggregate_noOrderBy_sameValueRepeatedAcrossPartition_nullsSkipped() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "a", "b", "b", "b"},
                     new Long[] {10L, 20L, 100L, null, 200L})) {

            WindowFunctionSpec sumSpec = new WindowFunctionSpec(WindowFunction.SUM, "amount",
                    List.of("dept"), List.of(), "total");
            WindowFunctionSpec countSpec = new WindowFunctionSpec(WindowFunction.COUNT, "amount",
                    List.of("dept"), List.of(), "cnt");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept", "amount"), List.of(sumSpec, countSpec), allocator)) {
                assertEquals(30.0, rowAsMap(result, 0).get("total"));
                assertEquals(30.0, rowAsMap(result, 1).get("total"));
                assertEquals(2L, rowAsMap(result, 0).get("cnt"));
                // dept b's null-amount row still gets dept b's whole-partition
                // value -- the partition aggregate doesn't depend on that
                // row's own value, only on which partition it belongs to.
                assertEquals(300.0, rowAsMap(result, 2).get("total"));
                assertEquals(300.0, rowAsMap(result, 3).get("total"));
                assertEquals(300.0, rowAsMap(result, 4).get("total"));
                assertEquals(2L, rowAsMap(result, 3).get("cnt"), "COUNT must skip the null amount");
            }
        }
    }

    @Test
    void runningAggregate_orderByPresent_cumulativeInOrderByOrder() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "a", "a"},
                     new Long[] {10L, 20L, 5L})) {

            WindowFunctionSpec spec = new WindowFunctionSpec(WindowFunction.SUM, "amount",
                    List.of("dept"), List.of(new SortKey("amount", true)), "running");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept", "amount"), List.of(spec), allocator)) {
                // Sorted ascending by amount: 5, 10, 20 -> running sums 5, 15, 35.
                assertEquals(15.0, rowAsMap(result, 0).get("running")); // amount 10 is the 2nd smallest
                assertEquals(35.0, rowAsMap(result, 1).get("running")); // amount 20 is the largest
                assertEquals(5.0, rowAsMap(result, 2).get("running"));  // amount 5 is the smallest
            }
        }
    }

    /** BigIntVector PARTITION BY + ORDER BY columns -- exercises the fast path in computeValues/processPartition, not extractKey's boxed List&lt;Object&gt;. */
    @Test
    void rowNumberAndRank_withNumericPartitionAndOrderColumns_usesFastPathAndComputesCorrectly() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildNumericBatch(allocator,
                     new Long[] {1L, 1L, 1L, 2L, 2L},
                     new Long[] {30L, 10L, 10L, 200L, 100L})) {

            WindowFunctionSpec rnSpec = new WindowFunctionSpec(WindowFunction.ROW_NUMBER, null,
                    List.of("dept_id"), List.of(new SortKey("amount", true)), "rn");
            WindowFunctionSpec rankSpec = new WindowFunctionSpec(WindowFunction.RANK, null,
                    List.of("dept_id"), List.of(new SortKey("amount", true)), "r");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept_id", "amount"), List.of(rnSpec, rankSpec), allocator)) {
                assertEquals(5, result.getRowCount());
                // ROW_NUMBER is a strict 1..n permutation within a partition even
                // across ties -- only RANK/DENSE_RANK treat the tied pair alike.
                assertEquals(3L, rowAsMap(result, 0).get("rn")); // dept 1, amount 30 -> largest
                assertEquals(Set.of(1L, 2L), Set.of(rowAsMap(result, 1).get("rn"), rowAsMap(result, 2).get("rn")),
                        "dept 1's tied amount=10 rows get distinct row numbers 1 and 2, in some order");
                assertEquals(1L, rowAsMap(result, 1).get("r"));
                assertEquals(1L, rowAsMap(result, 2).get("r"), "tied amounts in dept 1 share RANK 1");
                assertEquals(3L, rowAsMap(result, 0).get("r"), "RANK leaves a gap over the tied pair");
                assertEquals(2L, rowAsMap(result, 3).get("rn")); // dept 2, amount 200 -> largest
                assertEquals(1L, rowAsMap(result, 4).get("rn")); // dept 2, amount 100 -> smallest
            }
        }
    }

    /** Fast-path partition-boundary detection must stay per-null-position, matching extractKey's existing "null equals null" row-ordering behavior exactly. */
    @Test
    void wholePartitionAggregate_withNullPartitionColumn_fastPathGroupsNullsTogetherSeparateFromNonNull() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildNumericBatch(allocator,
                     new Long[] {1L, null, null},
                     new Long[] {10L, 100L, 200L})) {

            WindowFunctionSpec sumSpec = new WindowFunctionSpec(WindowFunction.SUM, "amount",
                    List.of("dept_id"), List.of(), "total");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept_id", "amount"), List.of(sumSpec), allocator)) {
                assertEquals(3, result.getRowCount());
                for (int row = 0; row < 3; row++) {
                    Map<String, Object> values = rowAsMap(result, row);
                    if (values.get("dept_id") == null) {
                        assertEquals(300.0, values.get("total"), "both null-dept_id rows (100+200) share one partition");
                    } else {
                        assertEquals(10.0, values.get("total"));
                    }
                }
            }
        }
    }

    @Test
    void passthroughColumns_narrowerThanSource_onlyRequestedColumnsAndWindowOutputsSurvive() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "b"},
                     new Long[] {10L, 20L})) {

            // "amount" is needed only as the SUM's own operand column, not
            // in the final SELECT list -- same "source may carry more
            // columns than the final output wants" shape ComputedColumnOperator
            // already handles, confirmed here with "dept" as the only
            // passthrough column.
            WindowFunctionSpec spec = new WindowFunctionSpec(WindowFunction.SUM, "amount",
                    List.of("dept"), List.of(), "total");

            try (VectorSchemaRoot result = new WindowFunctionOperator()
                    .apply(input, List.of("dept"), List.of(spec), allocator)) {
                assertEquals(2, result.getSchema().getFields().size());
                assertEquals("dept", result.getSchema().getFields().get(0).getName());
                assertEquals("total", result.getSchema().getFields().get(1).getName());
                assertEquals(10.0, rowAsMap(result, 0).get("total"));
                assertEquals(20.0, rowAsMap(result, 1).get("total"));
            }
        }
    }
}
