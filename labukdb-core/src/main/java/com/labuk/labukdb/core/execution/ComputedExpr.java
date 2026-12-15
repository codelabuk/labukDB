package com.labuk.labukdb.core.execution;

import java.util.List;

/**
 * A computed {@code SELECT} expression tree (SQL engine, computed SELECT
 * expressions increment 1) — a column reference, a numeric literal, a
 * binary {@code +}/{@code -}/{@code *}/{@code /} combination of two of
 * these, or a call to a {@link UdfRegistry}-registered scalar function
 * (status-table #52), recursively (so {@code a + my_func(b, 2) * c} is a
 * real tree, not flattened). Deliberately NOT a general expression type:
 * no {@code CASE}, no built-in scalar functions, no string concatenation —
 * see {@code SqlQueryTranslator}'s own javadoc for the named scope
 * boundary. Evaluated by {@link ComputedColumnOperator}, always promoting
 * to {@code double} regardless of the operands' own declared types (one
 * simple encoding path, matching {@code DecimalCodec}'s own precedent for
 * why this project prefers a single correct path over a
 * minimal-precision-loss optimization at this stage) — the same
 * convention {@link UdfRegistry} itself uses for every argument/return
 * value, so a UDF composes with plain arithmetic for free.
 */
public sealed interface ComputedExpr {

    /** {@code columnName} is bare for a single-table query, alias-qualified (e.g. {@code "a.amount"}) for a join — same convention every other column reference in this engine already uses. */
    record ColumnRef(String columnName) implements ComputedExpr {
    }

    record NumberLiteral(double value) implements ComputedExpr {
    }

    record BinaryOp(ComputedExpr left, ArithmeticOp op, ComputedExpr right) implements ComputedExpr {
    }

    /** {@code name} is always upper-cased, matching {@link UdfRegistry}'s own case-insensitive lookup. {@code args.size()} always equals {@code UdfRegistry.arityOf(name)} at the time this was built — enforced at translation time, not here. */
    record FunctionCall(String name, List<ComputedExpr> args) implements ComputedExpr {
    }
}
