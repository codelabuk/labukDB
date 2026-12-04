package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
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

class PredicateFilterOperatorTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, String[] services, Long[] amounts) {
        Field serviceField = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(serviceField, amountField)), allocator);
        root.allocateNew();
        VarCharVector sv = (VarCharVector) root.getVector("service");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < services.length; i++) {
            sv.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            if (amounts[i] == null) {
                av.setNull(i);
            } else {
                av.setSafe(i, amounts[i]);
            }
        }
        root.setRowCount(services.length);
        return root;
    }

    private List<String> servicesOf(VectorSchemaRoot result) {
        VarCharVector v = (VarCharVector) result.getVector("service");
        List<String> out = new ArrayList<>();
        for (int i = 0; i < result.getRowCount(); i++) {
            out.add(new String(v.get(i), StandardCharsets.UTF_8));
        }
        return out;
    }

    @Test
    void comparison_keepsOnlyMatchingRows() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b", "c"}, new Long[] {1L, 5L, 10L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(
                     input, Predicate.compare("amount", ComparisonOp.GT, 2L), allocator)) {
            assertEquals(List.of("b", "c"), servicesOf(result));
        }
    }

    @Test
    void andPredicate_bothSidesMustMatch() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b", "c"}, new Long[] {1L, 5L, 10L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(input,
                     Predicate.and(Predicate.compare("amount", ComparisonOp.GT, 2L),
                             Predicate.compare("amount", ComparisonOp.LT, 10L)),
                     allocator)) {
            assertEquals(List.of("b"), servicesOf(result));
        }
    }

    @Test
    void orPredicate_eitherSideMatches() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b", "c"}, new Long[] {1L, 5L, 10L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(input,
                     Predicate.or(Predicate.compare("amount", ComparisonOp.EQ, 1L),
                             Predicate.compare("amount", ComparisonOp.EQ, 10L)),
                     allocator)) {
            assertEquals(List.of("a", "c"), servicesOf(result));
        }
    }

    @Test
    void nullActualValue_neverSatisfiesComparison() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b"}, new Long[] {null, 5L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(
                     input, Predicate.compare("amount", ComparisonOp.GTE, 0L), allocator)) {
            assertEquals(List.of("b"), servicesOf(result),
                    "a NULL amount must never satisfy amount >= 0, SQL semantics");
        }
    }

    @Test
    void likePredicate_onAStringColumn_matchesCorrectly() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"auth-svc", "payments-svc"}, new Long[] {1L, 2L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(
                     input, Predicate.like("service", "auth%"), allocator)) {
            assertEquals(List.of("auth-svc"), servicesOf(result));
        }
    }

    @Test
    void inPredicate_matchesAnyLiteral() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b", "c"}, new Long[] {1L, 2L, 3L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(
                     input, Predicate.in("amount", List.of(1L, 3L)), allocator)) {
            assertEquals(List.of("a", "c"), servicesOf(result));
        }
    }

    @Test
    void nullPredicate_keepsEveryRow() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b"}, new Long[] {1L, 2L});
             VectorSchemaRoot result = new PredicateFilterOperator().filter(input, null, allocator)) {
            assertEquals(2, result.getRowCount());
        }
    }
}
