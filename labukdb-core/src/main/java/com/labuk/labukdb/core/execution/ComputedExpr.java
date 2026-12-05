package com.labuk.labukdb.core.execution;

/**
 * A computed {@code SELECT} expression tree (SQL engine, computed SELECT
 * expressions increment 1) — arithmetic only: a column reference, a
 * numeric literal, or a binary {@code +}/{@code -}/{@code *}/{@code /}
 * combination of two of these, recursively (so {@code a + b * 2} is a
 * real tree, not flattened). Deliberately NOT a general expression type:
 * no {@code CASE}, no scalar functions, no string concatenation — see
 * {@code SqlQueryTranslator}'s own javadoc for the named scope boundary.
 * Evaluated by {@link ComputedColumnOperator}, always promoting to
 * {@code double} regardless of the operands' own declared types (one
 * simple encoding path, matching {@code DecimalCodec}'s own precedent for
 * why this project prefers a single correct path over a
 * minimal-precision-loss optimization at this stage).
 */
public sealed interface ComputedExpr {

    /** {@code columnName} is bare for a single-table query, alias-qualified (e.g. {@code "a.amount"}) for a join — same convention every other column reference in this engine already uses. */
    record ColumnRef(String columnName) implements ComputedExpr {
    }

    record NumberLiteral(double value) implements ComputedExpr {
    }

    record BinaryOp(ComputedExpr left, ArithmeticOp op, ComputedExpr right) implements ComputedExpr {
    }
}
