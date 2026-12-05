package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ComputedColumnOperatorTest {

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, String[] services, Long[] amounts, Long[] taxes) {
        Field serviceField = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field taxField = new Field("tax", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(serviceField, amountField, taxField)), allocator);
        root.allocateNew();
        VarCharVector sv = (VarCharVector) root.getVector("service");
        BigIntVector av = (BigIntVector) root.getVector("amount");
        BigIntVector tv = (BigIntVector) root.getVector("tax");
        for (int i = 0; i < services.length; i++) {
            sv.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            if (amounts[i] == null) av.setNull(i); else av.setSafe(i, amounts[i]);
            if (taxes[i] == null) tv.setNull(i); else tv.setSafe(i, taxes[i]);
        }
        root.setRowCount(services.length);
        return root;
    }

    private List<Double> doublesOf(VectorSchemaRoot result, String column) {
        Float8Vector v = (Float8Vector) result.getVector(column);
        List<Double> out = new ArrayList<>();
        for (int i = 0; i < result.getRowCount(); i++) {
            out.add(v.isNull(i) ? null : v.get(i));
        }
        return out;
    }

    @Test
    void addition_computesSumOfTwoColumns() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a", "b"}, new Long[] {10L, 20L}, new Long[] {1L, 2L})) {

            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD, new ComputedExpr.ColumnRef("tax"));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of("service"), List.of(new ComputedColumnSpec(expr, "total")), allocator)) {
                assertEquals(List.of("service", "total"), result.getSchema().getFields().stream().map(Field::getName).toList());
                assertEquals(List.of(11.0, 22.0), doublesOf(result, "total"));
            }
        }
    }

    @Test
    void nestedExpression_respectsOperatorPrecedenceAsParsedTree() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a"}, new Long[] {10L}, new Long[] {2L})) {

            // (amount + tax) * 3
            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.BinaryOp(new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD, new ComputedExpr.ColumnRef("tax")),
                    ArithmeticOp.MULTIPLY, new ComputedExpr.NumberLiteral(3));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator)) {
                assertEquals(List.of(36.0), doublesOf(result, "x"));
            }
        }
    }

    @Test
    void nullOperand_propagatesToNullResult() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a"}, new Long[] {null}, new Long[] {2L})) {

            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD, new ComputedExpr.ColumnRef("tax"));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator)) {
                assertEquals(Collections.singletonList(null), doublesOf(result, "x"));
            }
        }
    }

    @Test
    void divisionByNonNullZero_throwsRatherThanProducingInfinityOrNaN() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a"}, new Long[] {10L}, new Long[] {0L})) {

            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.ColumnRef("amount"), ArithmeticOp.DIVIDE, new ComputedExpr.ColumnRef("tax"));
            assertThrows(ArithmeticException.class, () -> new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator));
        }
    }

    @Test
    void divisionByNullDoesNotThrow_nullPropagationWinsFirst() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new String[] {"a"}, new Long[] {10L}, new Long[] {null})) {

            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.ColumnRef("amount"), ArithmeticOp.DIVIDE, new ComputedExpr.ColumnRef("tax"));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator)) {
                assertEquals(Collections.singletonList(null), doublesOf(result, "x"));
            }
        }
    }

    @Test
    void operandColumns_collectsEveryColumnReferencedAcrossAllSpecs() {
        ComputedExpr first = new ComputedExpr.BinaryOp(
                new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD, new ComputedExpr.ColumnRef("tax"));
        ComputedExpr second = new ComputedExpr.BinaryOp(
                new ComputedExpr.ColumnRef("discount"), ArithmeticOp.SUBTRACT, new ComputedExpr.NumberLiteral(1));
        Set<String> columns = ComputedColumnOperator.operandColumns(
                List.of(new ComputedColumnSpec(first, "total"), new ComputedColumnSpec(second, "net")));
        assertEquals(Set.of("amount", "tax", "discount"), columns);
    }
}
