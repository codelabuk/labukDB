package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Evaluates {@link ComputedExpr}/{@link ComputedColumnSpec} against an
 * already-materialized {@link VectorSchemaRoot} — SQL engine, computed
 * {@code SELECT} expressions increment 1. Produces one brand-new root:
 * {@code passthroughColumns} copied verbatim (genuine copy, same {@code
 * copyFromSafe} pattern {@code QueryCommand.projectColumns} already uses —
 * needed because {@code source} may have more columns than the final
 * output wants, e.g. a computed expression's own operand columns that
 * weren't separately selected), followed by each computed column, always
 * typed {@code DOUBLE} regardless of its operands' own types (see {@link
 * ComputedExpr}'s own javadoc for why). Null propagates through any
 * arithmetic operation (either operand {@code NULL} makes the whole
 * expression {@code NULL}, standard SQL semantics); a division by a
 * non-null zero is a genuine runtime error, not silently {@code
 * Infinity}/{@code NaN} — this project's house rule of never producing a
 * value no SQL engine would stand behind.
 */
public final class ComputedColumnOperator {

    public VectorSchemaRoot project(VectorSchemaRoot source, List<String> passthroughColumns,
                                      List<ComputedColumnSpec> computedColumns, BufferAllocator allocator) {
        List<Field> fields = new ArrayList<>();
        for (String name : passthroughColumns) {
            fields.add(source.getVector(name).getField());
        }
        for (ComputedColumnSpec spec : computedColumns) {
            fields.add(new Field(spec.outputName(),
                    FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null));
        }

        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(fields), allocator);
        result.allocateNew();
        try {
            int rowCount = source.getRowCount();
            List<FieldVector> resultVectors = result.getFieldVectors();

            int col = 0;
            for (String name : passthroughColumns) {
                FieldVector sourceVector = source.getVector(name);
                FieldVector resultVector = resultVectors.get(col++);
                for (int r = 0; r < rowCount; r++) {
                    resultVector.copyFromSafe(r, r, sourceVector);
                }
            }
            for (ComputedColumnSpec spec : computedColumns) {
                Float8Vector resultVector = (Float8Vector) resultVectors.get(col++);
                for (int r = 0; r < rowCount; r++) {
                    Double value = evaluate(spec.expr(), source, r);
                    if (value == null) {
                        resultVector.setNull(r);
                    } else {
                        resultVector.setSafe(r, value);
                    }
                }
            }
            result.setRowCount(rowCount);
            return result;
        } catch (RuntimeException e) {
            // A division-by-zero (or any other evaluation failure) must not
            // leak the already-allocated result -- this method never
            // returns a partially-filled root for the caller to clean up.
            result.close();
            throw e;
        }
    }

    /** {@code null} propagates through any operation -- either operand {@code null} (or any UDF argument) makes the whole (sub)expression {@code null}, standard SQL arithmetic-with-NULL semantics. */
    private Double evaluate(ComputedExpr expr, VectorSchemaRoot source, int row) {
        if (expr instanceof ComputedExpr.NumberLiteral literal) {
            return literal.value();
        }
        if (expr instanceof ComputedExpr.ColumnRef ref) {
            FieldVector vector = source.getVector(ref.columnName());
            if (vector.isNull(row)) {
                return null;
            }
            return readAsDouble(vector, row);
        }
        if (expr instanceof ComputedExpr.FunctionCall call) {
            double[] args = new double[call.args().size()];
            for (int i = 0; i < args.length; i++) {
                Double arg = evaluate(call.args().get(i), source, row);
                if (arg == null) {
                    return null;
                }
                args[i] = arg;
            }
            return UdfRegistry.call(call.name(), args);
        }
        ComputedExpr.BinaryOp binary = (ComputedExpr.BinaryOp) expr;
        Double left = evaluate(binary.left(), source, row);
        Double right = evaluate(binary.right(), source, row);
        if (left == null || right == null) {
            return null;
        }
        return switch (binary.op()) {
            case ADD -> left + right;
            case SUBTRACT -> left - right;
            case MULTIPLY -> left * right;
            case DIVIDE -> {
                if (right == 0.0) {
                    throw new ArithmeticException(
                            "Division by zero evaluating a computed SELECT expression at row " + row);
                }
                yield left / right;
            }
        };
    }

    private double readAsDouble(FieldVector vector, int row) {
        if (vector instanceof IntVector v) return v.get(row);
        if (vector instanceof BigIntVector v) return v.get(row);
        if (vector instanceof Float4Vector v) return v.get(row);
        if (vector instanceof Float8Vector v) return v.get(row);
        throw new IllegalArgumentException(
                "Computed SELECT expressions only support numeric columns, not " + vector.getClass() + ": " + vector.getField().getName());
    }

    /** Every column name a tree of {@link ComputedColumnSpec}s references -- needed by {@code core.logical.LogicalPlanBuilder} to widen column pruning so these operands actually get decoded, even when none of them is otherwise in the plain SELECT list. */
    public static Set<String> operandColumns(List<ComputedColumnSpec> specs) {
        Set<String> columns = new LinkedHashSet<>();
        for (ComputedColumnSpec spec : specs) {
            collectColumns(spec.expr(), columns);
        }
        return columns;
    }

    private static void collectColumns(ComputedExpr expr, Set<String> out) {
        if (expr instanceof ComputedExpr.ColumnRef ref) {
            out.add(ref.columnName());
        } else if (expr instanceof ComputedExpr.BinaryOp binary) {
            collectColumns(binary.left(), out);
            collectColumns(binary.right(), out);
        } else if (expr instanceof ComputedExpr.FunctionCall call) {
            for (ComputedExpr arg : call.args()) {
                collectColumns(arg, out);
            }
        }
    }
}
