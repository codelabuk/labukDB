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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@link ComputedExpr.FunctionCall} evaluation (status-table #52) --
 * {@link UdfRegistry}'s own test covers registration/arity/reserved-name
 * rules; this covers {@link ComputedColumnOperator}'s actual per-row
 * evaluation: NULL propagation into/out of a UDF call, composition with
 * plain arithmetic, and nested UDF calls.
 */
class ComputedColumnOperatorUdfTest {

    @BeforeEach
    void registerTestUdfs() {
        UdfRegistry.register("double_it", 1, args -> args[0] * 2);
        UdfRegistry.register("add_two", 2, args -> args[0] + args[1]);
    }

    @AfterEach
    void clearUdfs() {
        UdfRegistry.clear();
    }

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, Long[] amounts) {
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(amountField)), allocator);
        root.allocateNew();
        BigIntVector av = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < amounts.length; i++) {
            if (amounts[i] == null) av.setNull(i); else av.setSafe(i, amounts[i]);
        }
        root.setRowCount(amounts.length);
        return root;
    }

    @Test
    void functionCall_evaluatesRegisteredUdfPerRow() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new Long[] {10L, 20L})) {

            ComputedExpr expr = new ComputedExpr.FunctionCall("DOUBLE_IT", List.of(new ComputedExpr.ColumnRef("amount")));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "doubled")), allocator)) {
                Float8Vector v = (Float8Vector) result.getVector("doubled");
                assertEquals(20.0, v.get(0));
                assertEquals(40.0, v.get(1));
            }
        }
    }

    @Test
    void functionCall_nullArgument_propagatesNullWithoutCallingTheFunction() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new Long[] {null, 5L})) {

            ComputedExpr expr = new ComputedExpr.FunctionCall("DOUBLE_IT", List.of(new ComputedExpr.ColumnRef("amount")));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "doubled")), allocator)) {
                Float8Vector v = (Float8Vector) result.getVector("doubled");
                assertTrue(v.isNull(0));
                assertEquals(10.0, v.get(1));
            }
        }
    }

    @Test
    void functionCall_composesWithArithmetic() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new Long[] {10L})) {

            // DOUBLE_IT(amount) + 1
            ComputedExpr expr = new ComputedExpr.BinaryOp(
                    new ComputedExpr.FunctionCall("DOUBLE_IT", List.of(new ComputedExpr.ColumnRef("amount"))),
                    ArithmeticOp.ADD, new ComputedExpr.NumberLiteral(1));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator)) {
                assertEquals(21.0, ((Float8Vector) result.getVector("x")).get(0));
            }
        }
    }

    @Test
    void nestedFunctionCall_evaluatesInnerCallFirst() {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot input = buildBatch(allocator, new Long[] {3L})) {

            // ADD_TWO(DOUBLE_IT(amount), amount) = (3*2) + 3 = 9
            ComputedExpr inner = new ComputedExpr.FunctionCall("DOUBLE_IT", List.of(new ComputedExpr.ColumnRef("amount")));
            ComputedExpr expr = new ComputedExpr.FunctionCall("ADD_TWO", List.of(inner, new ComputedExpr.ColumnRef("amount")));
            try (VectorSchemaRoot result = new ComputedColumnOperator().project(
                    input, List.of(), List.of(new ComputedColumnSpec(expr, "x")), allocator)) {
                assertEquals(9.0, ((Float8Vector) result.getVector("x")).get(0));
            }
        }
    }

    @Test
    void operandColumns_collectsColumnsInsideFunctionCallArguments() {
        ComputedExpr expr = new ComputedExpr.FunctionCall("ADD_TWO",
                List.of(new ComputedExpr.ColumnRef("a"), new ComputedExpr.ColumnRef("b")));
        assertEquals(java.util.Set.of("a", "b"),
                ComputedColumnOperator.operandColumns(List.of(new ComputedColumnSpec(expr, "x"))));
    }
}
