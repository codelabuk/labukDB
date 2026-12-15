package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.execution.JoinType;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.RowCountEstimator;
import com.labuk.labukdb.core.query.SqlQuery;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JoinOrderPlannerTest {

    private SqlQuery.JoinStep innerStep(String leftAlias, String leftColumn, String rightTable, String rightAlias, String rightColumn) {
        return new SqlQuery.JoinStep(JoinType.INNER, rightTable, rightAlias,
                List.of(new SqlQuery.JoinKeyPair(leftAlias, leftColumn, rightColumn)), null, List.of(), List.of());
    }

    @Test
    void fewerThanTwoSteps_returnedUnchanged() {
        List<SqlQuery.JoinStep> steps = List.of(innerStep("a", "id", "b", "b", "id"));
        assertSame(steps, JoinOrderPlanner.reorder("a", steps, Map.of("b", new JoinOrderPlanner.SizeEstimate(1, 1))));
    }

    @Test
    void bothStepsDependOnlyOnBase_cheaperTableIntroducedFirst() {
        // a JOIN b, a JOIN c -- b and c are both independently joinable to
        // a, b is huge, c is tiny -- c should be scheduled first.
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        SqlQuery.JoinStep joinC = innerStep("a", "id", "c", "c", "a_id");

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "b", new JoinOrderPlanner.SizeEstimate(1_000_000, 1_000_000_000),
                "c", new JoinOrderPlanner.SizeEstimate(10, 100));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinB, joinC), estimates);

        assertEquals(List.of(joinC, joinB), reordered);
    }

    @Test
    void connectivityConstraint_overridesCost_evenWhenDependentTableIsCheaper() {
        // a JOIN b, b JOIN c (c depends on b, not a) -- c is cheaper than
        // b, but c can't run before b exists, so written order must survive.
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        SqlQuery.JoinStep joinC = innerStep("b", "id", "c", "c", "b_id");

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "b", new JoinOrderPlanner.SizeEstimate(1_000_000, 1_000_000_000),
                "c", new JoinOrderPlanner.SizeEstimate(10, 100));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinB, joinC), estimates);

        assertEquals(List.of(joinB, joinC), reordered);
    }

    @Test
    void threeTablesAllHangingOffBase_orderedCheapestFirst() {
        SqlQuery.JoinStep joinBig = innerStep("a", "id", "big", "big", "a_id");
        SqlQuery.JoinStep joinMedium = innerStep("a", "id", "medium", "medium", "a_id");
        SqlQuery.JoinStep joinSmall = innerStep("a", "id", "small", "small", "a_id");

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "big", new JoinOrderPlanner.SizeEstimate(1_000_000, 1),
                "medium", new JoinOrderPlanner.SizeEstimate(1_000, 1),
                "small", new JoinOrderPlanner.SizeEstimate(10, 1));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinBig, joinMedium, joinSmall), estimates);

        assertEquals(List.of(joinSmall, joinMedium, joinBig), reordered);
    }

    @Test
    void unknownRowCount_fallsBackToBytes_sameAsJoinCostModel() {
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        SqlQuery.JoinStep joinC = innerStep("a", "id", "c", "c", "a_id");

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "b", new JoinOrderPlanner.SizeEstimate(RowCountEstimator.UNKNOWN, 1_000_000),
                "c", new JoinOrderPlanner.SizeEstimate(RowCountEstimator.UNKNOWN, 100));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinB, joinC), estimates);

        assertEquals(List.of(joinC, joinB), reordered);
    }

    @Test
    void residualConditionDependency_respectedSameAsKeyDependency() {
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        // c depends on b only through a residual (non-equi) condition, no JoinKeyPair at all referencing b.
        SqlQuery.JoinStep joinC = new SqlQuery.JoinStep(JoinType.INNER, "c", "c",
                List.of(new SqlQuery.JoinKeyPair("a", "id", "a_id")), null, List.of(),
                List.of(new SqlQuery.JoinResidualCondition("b", "threshold", ComparisonOp.LT, "value")));

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "b", new JoinOrderPlanner.SizeEstimate(10, 10),
                "c", new JoinOrderPlanner.SizeEstimate(1, 1));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinC, joinB), estimates);

        // Even though c is written first and is cheaper, its residual
        // condition depends on b -- b must still come first.
        assertEquals(List.of(joinB, joinC), reordered);
    }

    @Test
    void tie_keepsOriginalRelativeOrder() {
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        SqlQuery.JoinStep joinC = innerStep("a", "id", "c", "c", "a_id");

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = Map.of(
                "b", new JoinOrderPlanner.SizeEstimate(10, 10),
                "c", new JoinOrderPlanner.SizeEstimate(10, 10));

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder("a", List.of(joinB, joinC), estimates);

        assertEquals(List.of(joinB, joinC), reordered);
    }

    @Test
    void missingEstimate_throwsClearError() {
        SqlQuery.JoinStep joinB = innerStep("a", "id", "b", "b", "a_id");
        SqlQuery.JoinStep joinC = innerStep("a", "id", "c", "c", "a_id");

        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> JoinOrderPlanner.reorder("a", List.of(joinB, joinC), Map.of("b", new JoinOrderPlanner.SizeEstimate(1, 1))));
        assertTrue(e.getMessage().contains("'c'"), e.getMessage());
    }
}
