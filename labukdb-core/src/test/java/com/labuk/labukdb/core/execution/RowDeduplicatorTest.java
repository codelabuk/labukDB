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
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RowDeduplicatorTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, String[] services, Long[] amounts) {
        Field serviceField = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(serviceField, amountField)), allocator);
        root.allocateNew();
        VarCharVector sv = (VarCharVector) root.getVector("service");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < services.length; i++) {
            if (services[i] == null) {
                sv.setNull(i);
            } else {
                sv.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            }
            if (amounts[i] == null) {
                av.setNull(i);
            } else {
                av.setSafe(i, amounts[i]);
            }
        }
        root.setRowCount(services.length);
        return root;
    }

    /** All-BigIntVector columns -- for exercising the long-encodable fast path instead of the boxed getObject() path above. */
    private VectorSchemaRoot buildNumericBatch(BufferAllocator allocator, Long[] colA, Long[] colB) {
        Field fieldA = new Field("a", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field fieldB = new Field("b", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(fieldA, fieldB)), allocator);
        root.allocateNew();
        BigIntVector av = (BigIntVector) root.getVector("a");
        BigIntVector bv = (BigIntVector) root.getVector("b");
        for (int i = 0; i < colA.length; i++) {
            if (colA[i] == null) av.setNull(i); else av.setSafe(i, colA[i]);
            if (colB[i] == null) bv.setNull(i); else bv.setSafe(i, colB[i]);
        }
        root.setRowCount(colA.length);
        return root;
    }

    private List<Long> columnOf(VectorSchemaRoot result, String name) {
        BigIntVector v = (BigIntVector) result.getVector(name);
        List<Long> out = new ArrayList<>();
        for (int i = 0; i < result.getRowCount(); i++) {
            out.add(v.isNull(i) ? null : v.get(i));
        }
        return out;
    }

    private List<String> servicesOf(VectorSchemaRoot result) {
        VarCharVector v = (VarCharVector) result.getVector("service");
        List<String> out = new ArrayList<>();
        for (int i = 0; i < result.getRowCount(); i++) {
            out.add(v.isNull(i) ? null : new String(v.get(i), StandardCharsets.UTF_8));
        }
        return out;
    }

    private List<Long> amountsOf(VectorSchemaRoot result) {
        BigIntVector v = (BigIntVector) result.getVector("amount");
        List<Long> out = new ArrayList<>();
        for (int i = 0; i < result.getRowCount(); i++) {
            out.add(v.isNull(i) ? null : v.get(i));
        }
        return out;
    }

    @Test
    void duplicateRows_onlyFirstOccurrenceSurvives_originalOrderPreserved() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", "b", "a", "c", "b"},
                     new Long[] {1L, 2L, 1L, 3L, 2L});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(3, result.getRowCount());
            assertEquals(List.of("a", "b", "c"), servicesOf(result));
            assertEquals(List.of(1L, 2L, 3L), amountsOf(result));
        }
    }

    @Test
    void noDuplicates_everyRowSurvivesUnchanged() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b"}, new Long[] {1L, 2L});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(2, result.getRowCount());
            assertEquals(List.of("a", "b"), servicesOf(result));
        }
    }

    @Test
    void sameValuesDifferentColumn_notTreatedAsDuplicate() {
        // "a"/2 and "b"/1 share values but not as a whole row -- must both survive.
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b"}, new Long[] {2L, 1L});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(2, result.getRowCount());
        }
    }

    @Test
    void nullCells_treatedAsEqualToEachOther_dedupedCorrectly() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator,
                     new String[] {"a", null, "a", null},
                     new Long[] {1L, null, 1L, null});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(2, result.getRowCount());
            assertEquals(java.util.Arrays.asList("a", null), servicesOf(result));
            assertEquals(java.util.Arrays.asList(1L, null), amountsOf(result));
        }
    }

    /** Two all-long-encodable columns -- exercises the composite long-key fast path, not the boxed getObject() path. */
    @Test
    void allColumnsLongEncodable_duplicateRows_usesFastPathAndKeepsOnlyFirstOccurrence() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildNumericBatch(allocator,
                     new Long[] {1L, 2L, 1L, 3L, 2L},
                     new Long[] {10L, 20L, 10L, 30L, 20L});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(3, result.getRowCount());
            assertEquals(List.of(1L, 2L, 3L), columnOf(result, "a"));
            assertEquals(List.of(10L, 20L, 30L), columnOf(result, "b"));
        }
    }

    /**
     * Fast path's null handling must stay per-combination, not a single
     * shared bucket: (a=NULL,b=1) and (a=NULL,b=2) are different rows, not
     * duplicates of each other, while two rows with NULL in the exact same
     * column stay duplicates (mirrors AggregateOperator's composite-key
     * null-bitmask test).
     */
    @Test
    void allColumnsLongEncodable_nullsInDifferentCombinations_notTreatedAsDuplicates() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildNumericBatch(allocator,
                     new Long[] {null, null, null},
                     new Long[] {1L, 2L, 1L});
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(2, result.getRowCount(), "(NULL,1) and (NULL,2) are distinct; the second (NULL,1) is the duplicate");
            assertEquals(java.util.Arrays.asList(null, null), columnOf(result, "a"));
            assertEquals(List.of(1L, 2L), columnOf(result, "b"));
        }
    }

    /** Two VarCharVector columns -- exercises Phase B's composite VARCHAR fast path, not the boxed getObject() path. */
    @Test
    void allColumnsVarChar_duplicateRows_usesVarCharFastPathAndKeepsOnlyFirstOccurrence() {
        Field colA = new Field("a", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field colB = new Field("b", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = VectorSchemaRoot.create(new Schema(List.of(colA, colB)), allocator)) {
            input.allocateNew();
            VarCharVector av = (VarCharVector) input.getVector("a");
            VarCharVector bv = (VarCharVector) input.getVector("b");
            String[] as = {"x", "y", "x", "z", "y"};
            String[] bs = {"1", "2", "1", "3", "2"};
            for (int i = 0; i < as.length; i++) {
                av.setSafe(i, as[i].getBytes(StandardCharsets.UTF_8));
                bv.setSafe(i, bs[i].getBytes(StandardCharsets.UTF_8));
            }
            input.setRowCount(as.length);

            try (VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
                assertEquals(3, result.getRowCount(), "only the first occurrence of (x,1), (y,2), (z,3) survives");
                VarCharVector aOut = (VarCharVector) result.getVector("a");
                VarCharVector bOut = (VarCharVector) result.getVector("b");
                String[] expectedA = {"x", "y", "z"};
                String[] expectedB = {"1", "2", "3"};
                for (int i = 0; i < result.getRowCount(); i++) {
                    assertEquals(expectedA[i], new String(aOut.get(i), StandardCharsets.UTF_8));
                    assertEquals(expectedB[i], new String(bOut.get(i), StandardCharsets.UTF_8));
                }
            }
        }
    }

    @Test
    void emptyInput_producesEmptyResult() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[0], new Long[0]);
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(input, allocator)) {
            assertEquals(0, result.getRowCount());
        }
    }
}
