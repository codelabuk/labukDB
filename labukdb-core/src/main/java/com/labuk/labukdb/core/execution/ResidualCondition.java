package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.planner.ComparisonOp;

/**
 * One {@code leftColumn OP rightColumn} comparison evaluated against an
 * already hash-matched candidate pair, inside {@link HashJoinOperator} —
 * SQL engine Phase 3's non-equi {@code JOIN ... ON} support. {@code
 * leftColumn}/{@code rightColumn} are already-resolved physical column
 * names on {@code HashJoinOperator.join}'s own {@code left}/{@code right}
 * {@link org.apache.arrow.vector.VectorSchemaRoot} parameters — bare for
 * the chain's first step, alias-qualified for every later one, the exact
 * same convention {@code leftKeys}/{@code rightKeys} already use (see
 * {@code core.logical.LogicalPlanBuilder}'s own javadoc).
 *
 * Deliberately NOT pushed into file-stats pruning: a non-equi condition
 * compares two columns, not a column against a constant, so none of the
 * existing range-pruning machinery (built for {@code Predicate}'s
 * column-vs-literal shape) applies to it — it is only ever evaluated here,
 * after both sides are already fully decoded.
 */
public record ResidualCondition(String leftColumn, ComparisonOp op, String rightColumn) {
}
