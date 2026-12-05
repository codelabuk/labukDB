package com.labuk.labukdb.core.logical;

import java.util.List;

/**
 * The final {@code SELECT} column list. {@link LogicalPlanBuilder} always
 * wraps the whole tree in exactly one of these. {@link PushProjectIntoScan}
 * eliminates it entirely once it has pushed the real needed-column set
 * down into the {@link TableScan} — for a single-table query this is
 * always a no-op, since there is no remaining physical work once the
 * reader only decodes the needed columns.
 *
 * @param extraColumnsNeeded SQL engine, computed {@code SELECT}
 *              expressions increment 1: every column a computed
 *              expression's own operand tree references (via {@code
 *              execution.ComputedColumnOperator.operandColumns}) that
 *              isn't already in {@code columns} itself -- {@code
 *              query.columns()} alone only ever lists the plain SELECT
 *              columns, never a computed expression's operands, so
 *              without this the reader would never decode the columns a
 *              computed expression actually needs. {@link
 *              PushProjectIntoScan} unions this into the same {@code
 *              needed} set {@code columns} itself already contributes;
 *              it's never part of the final printed output on its own.
 *              Empty for every query with no computed columns.
 */
public record Project(LogicalPlan input, List<String> columns, List<String> extraColumnsNeeded) implements LogicalPlan {
}
