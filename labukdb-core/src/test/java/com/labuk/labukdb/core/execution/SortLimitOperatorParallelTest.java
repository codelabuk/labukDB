package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #71 (Phase C step 3): {@link SortLimitOperator} now
 * runs a real parallel merge sort once {@code rowCount} reaches {@code
 * MIN_ROWS_FOR_PARALLEL_SORT} (50,000), instead of calling {@code
 * arrow-algorithm}'s sequential {@link
 * org.apache.arrow.algorithm.sort.IndexSorter}. Every existing {@code
 * SortLimitOperatorTest} case is well under that threshold, so these
 * tests use 200,000+ rows of randomized data specifically to exercise the
 * new partition-sort-then-merge path, checking both that the output is a
 * correct permutation (same multiset of values, nothing dropped or
 * duplicated by the merge) and that it's fully, genuinely sorted —
 * including with {@code LIMIT} applied afterward, and with the same
 * multi-key ascending/descending composite comparator the sequential
 * path already supported.
 */
class SortLimitOperatorParallelTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, long[] primary, long[] secondary) {
        Field primaryField = new Field("primary_key", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field secondaryField = new Field("secondary_key", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(primaryField, secondaryField)), allocator);
        root.allocateNew();
        BigIntVector pv = (BigIntVector) root.getVector("primary_key");
        BigIntVector sv = (BigIntVector) root.getVector("secondary_key");
        for (int i = 0; i < primary.length; i++) {
            pv.setSafe(i, primary[i]);
            sv.setSafe(i, secondary[i]);
        }
        root.setRowCount(primary.length);
        return root;
    }

    @Test
    void largeRandomInput_singleAscendingKey_isFullyAndCorrectlySorted() {
        int rowCount = 200_000;
        Random random = new Random(42);
        long[] values = new long[rowCount];
        for (int i = 0; i < rowCount; i++) {
            values[i] = random.nextLong(100_000); // deliberately narrow range -- guarantees many duplicate keys, spread across partitions
        }
        long[] expectedSorted = values.clone();
        java.util.Arrays.sort(expectedSorted);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator, values, values);
             VectorSchemaRoot result = new SortLimitOperator().sortAndLimit(
                     batch, List.of(new SortKey("primary_key", true)), -1, allocator)) {

            assertEquals(rowCount, result.getRowCount());
            BigIntVector resultVector = (BigIntVector) result.getVector("primary_key");
            for (int i = 0; i < rowCount; i++) {
                assertEquals(expectedSorted[i], resultVector.get(i), "row " + i + " out of order");
            }
        }
    }

    @Test
    void largeRandomInput_withLimit_returnsCorrectTopNAfterParallelSort() {
        int rowCount = 200_000;
        Random random = new Random(7);
        long[] values = new long[rowCount];
        for (int i = 0; i < rowCount; i++) {
            values[i] = random.nextLong();
        }
        long[] expectedSorted = values.clone();
        java.util.Arrays.sort(expectedSorted); // ascending; ORDER BY DESC below reverses

        int limit = 25;

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator, values, values);
             VectorSchemaRoot result = new SortLimitOperator().sortAndLimit(
                     batch, List.of(new SortKey("primary_key", false)), limit, allocator)) {

            assertEquals(limit, result.getRowCount());
            BigIntVector resultVector = (BigIntVector) result.getVector("primary_key");
            for (int i = 0; i < limit; i++) {
                long expected = expectedSorted[rowCount - 1 - i];
                assertEquals(expected, resultVector.get(i), "top-" + limit + " row " + i + " incorrect");
            }
        }
    }

    @Test
    void largeRandomInput_twoKeysAscendingThenDescending_ordersBothKeysCorrectly() {
        int rowCount = 200_000;
        Random random = new Random(99);
        long[] primary = new long[rowCount];
        long[] secondary = new long[rowCount];
        for (int i = 0; i < rowCount; i++) {
            primary[i] = random.nextLong(50); // narrow range -- forces many ties on the primary key, broken by secondary
            secondary[i] = random.nextLong();
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = buildBatch(allocator, primary, secondary);
             VectorSchemaRoot result = new SortLimitOperator().sortAndLimit(
                     batch, List.of(new SortKey("primary_key", true), new SortKey("secondary_key", false)), -1, allocator)) {

            assertEquals(rowCount, result.getRowCount());
            BigIntVector primaryResult = (BigIntVector) result.getVector("primary_key");
            BigIntVector secondaryResult = (BigIntVector) result.getVector("secondary_key");
            for (int i = 1; i < rowCount; i++) {
                long prevPrimary = primaryResult.get(i - 1);
                long curPrimary = primaryResult.get(i);
                assertTrue(prevPrimary <= curPrimary, "primary key out of order at row " + i);
                if (prevPrimary == curPrimary) {
                    long prevSecondary = secondaryResult.get(i - 1);
                    long curSecondary = secondaryResult.get(i);
                    assertTrue(prevSecondary >= curSecondary, "secondary key (DESC) out of order at row " + i + " within tied primary key " + curPrimary);
                }
            }
        }
    }
}
