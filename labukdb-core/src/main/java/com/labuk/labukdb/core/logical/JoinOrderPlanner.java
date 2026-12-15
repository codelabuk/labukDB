package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.planner.RowCountEstimator;
import com.labuk.labukdb.core.query.SqlQuery;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Status-table item #54: reorders a left-deep {@link SqlQuery.JoinStep}
 * chain so cheaper tables are introduced earlier, instead of always
 * executing joins in the order the SQL text happened to write them.
 * {@link JoinCostModel} (#41) already picks which side of an
 * <em>already-fixed</em> join step builds the hash table — this picks the
 * fixed order itself, using the same real row-count-else-byte-size
 * precedence.
 *
 * <b>Scope: pure INNER join chains only.</b> The caller ({@code
 * core.cli.QueryCommand}) is expected to skip calling this entirely (and
 * keep the SQL-text order) the moment any step in the chain is a {@code
 * LEFT}/{@code RIGHT}/{@code FULL}/{@code SEMI}/{@code ANTI}/{@code
 * NOT_IN} step — reordering an outer/semi/anti join relative to others
 * can change which rows survive (outer-join reordering needs real
 * join-algebra associativity reasoning this engine doesn't attempt),
 * while reordering a chain of pure equi/non-equi INNER joins never
 * changes the result, only how quickly it's produced. A query that mixes
 * an INNER step with a non-INNER one keeps its entire chain unreordered
 * rather than trying to reorder "just the INNER subset" — untangling
 * which steps are safe to move around a non-INNER barrier is its own
 * hard problem, not attempted here.
 *
 * <b>Heuristic, not an exhaustive search.</b> This is a greedy
 * "cheapest-ready-table-next" heuristic (repeatedly introduce the
 * smallest not-yet-introduced table whose join keys/residual conditions
 * only reference tables already introduced), not a System-R-style
 * dynamic-programming search over every permutation. For the 2-4 table
 * joins this engine realistically sees this reaches the same answer a
 * full search would in the common case (every table connected directly
 * to a small "hub" table) while staying linear in the number of joins
 * instead of exponential.
 *
 * The original SQL-text order is always a valid schedule (the translator
 * already guarantees every step's dependencies were already introduced
 * by that point), so the greedy walk below can never get stuck with no
 * ready step.
 */
public final class JoinOrderPlanner {

    private JoinOrderPlanner() {
    }

    /** A single table's estimated size, same row-count-else-bytes precedence {@link JoinCostModel} already uses. */
    public record SizeEstimate(long rows, long bytes) {
    }

    /**
     * @param estimateByAlias one entry per table in the chain, keyed by
     *                        {@code baseAlias} and each step's own {@link
     *                        SqlQuery.JoinStep#rightAlias()} — the
     *                        caller's job (it alone can open a {@code
     *                        TableFormat} and list files; see {@code
     *                        LogicalPlanExecutor}'s own javadoc for why
     *                        this module can't).
     */
    public static List<SqlQuery.JoinStep> reorder(String baseAlias, List<SqlQuery.JoinStep> steps,
                                                    Map<String, SizeEstimate> estimateByAlias) {
        if (steps.size() < 2) {
            return steps;
        }

        Set<String> frontier = new HashSet<>();
        frontier.add(baseAlias);
        List<SqlQuery.JoinStep> remaining = new ArrayList<>(steps);
        List<SqlQuery.JoinStep> result = new ArrayList<>(steps.size());

        while (!remaining.isEmpty()) {
            List<SqlQuery.JoinStep> ready = new ArrayList<>();
            for (SqlQuery.JoinStep step : remaining) {
                if (frontier.containsAll(dependenciesOf(step))) {
                    ready.add(step);
                }
            }
            if (ready.isEmpty()) {
                // Shouldn't happen -- the original order is itself a valid
                // schedule, so some step is always ready. Defensive: keep
                // whatever's left in its original relative order rather
                // than risk a stuck loop over what's only a cost heuristic.
                result.addAll(remaining);
                break;
            }

            SqlQuery.JoinStep cheapest = ready.get(0);
            for (int i = 1; i < ready.size(); i++) {
                SqlQuery.JoinStep candidate = ready.get(i);
                if (compare(estimateOf(candidate, estimateByAlias), estimateOf(cheapest, estimateByAlias)) < 0) {
                    cheapest = candidate;
                }
            }

            result.add(cheapest);
            frontier.add(cheapest.rightAlias());
            remaining.remove(cheapest);
        }
        return result;
    }

    private static Set<String> dependenciesOf(SqlQuery.JoinStep step) {
        Set<String> deps = new HashSet<>();
        for (SqlQuery.JoinKeyPair key : step.keys()) {
            deps.add(key.leftTableAlias());
        }
        for (SqlQuery.JoinResidualCondition residual : step.residualConditions()) {
            deps.add(residual.leftTableAlias());
        }
        return deps;
    }

    private static SizeEstimate estimateOf(SqlQuery.JoinStep step, Map<String, SizeEstimate> estimateByAlias) {
        SizeEstimate estimate = estimateByAlias.get(step.rightAlias());
        if (estimate == null) {
            // The caller is expected to supply one entry per table in the
            // chain -- a missing one means the caller built the map wrong,
            // not a legitimate "unknown size" (that's what SizeEstimate's
            // own UNKNOWN row-count sentinel is for).
            throw new IllegalStateException("No size estimate supplied for join alias '" + step.rightAlias() + "'");
        }
        return estimate;
    }

    /** Real row counts when both sides know theirs, else total bytes -- same precedence {@link JoinCostModel} uses. */
    private static int compare(SizeEstimate a, SizeEstimate b) {
        if (a.rows() != RowCountEstimator.UNKNOWN && b.rows() != RowCountEstimator.UNKNOWN) {
            return Long.compare(a.rows(), b.rows());
        }
        return Long.compare(a.bytes(), b.bytes());
    }
}
