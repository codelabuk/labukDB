package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.AggregateFunction;
import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.GroupingSpec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code GROUP BY GROUPING SETS/CUBE/ROLLUP} and {@code GROUPING}/{@code
 * GROUPING_ID} SELECT items (status-table #49) -- {@link
 * SqlQueryTranslator}'s parse-time expansion into {@link
 * SqlQuery#groupingSets()}/{@link SqlQuery#groupingFunctions()}.
 * {@code AggregateOperatorGroupingSetsTest} covers the execution side.
 */
class SqlQueryTranslatorGroupingSetsTest {

    @Test
    void explicitGroupingSets_parsedInWrittenOrder_groupByColumnsIsTheUnion() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT region, service, SUM(amount) AS total FROM logs "
                        + "GROUP BY GROUPING SETS ((region, service), (region), ())");

        assertEquals(List.of(
                List.of("region", "service"), List.of("region"), List.of()
        ), query.groupingSets());
        assertEquals(Set.of("region", "service"), Set.copyOf(query.groupByColumns()));
    }

    @Test
    void cube_expandsToFullPowersetLargestFirst() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT region, service, SUM(amount) AS total FROM logs GROUP BY CUBE(region, service)");

        assertEquals(List.of(
                List.of("region", "service"), List.of("service"), List.of("region"), List.of()
        ), query.groupingSets());
    }

    @Test
    void cube_threeColumns_expandsToEightSubsets() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a, b, c, SUM(amount) AS total FROM logs GROUP BY CUBE(a, b, c)");

        assertEquals(8, query.groupingSets().size());
        assertTrue(query.groupingSets().contains(List.of("a", "b", "c")));
        assertTrue(query.groupingSets().contains(List.of()));
        // Every non-empty subset of {a,b,c} should appear exactly once.
        assertEquals(Set.of(
                Set.of("a", "b", "c"), Set.of("a", "b"), Set.of("a", "c"), Set.of("b", "c"),
                Set.of("a"), Set.of("b"), Set.of("c"), Set.of()
        ), query.groupingSets().stream().map(Set::copyOf).collect(java.util.stream.Collectors.toSet()));
    }

    @Test
    void rollup_expandsToHierarchicalPrefixes() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT region, service, SUM(amount) AS total FROM logs GROUP BY ROLLUP(region, service)");

        assertEquals(List.of(
                List.of("region", "service"), List.of("region"), List.of()
        ), query.groupingSets());
    }

    @Test
    void groupingFunction_withCube_parsesIntoGroupingFunctions() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT region, service, SUM(amount) AS total, GROUPING(region) AS grp FROM logs "
                        + "GROUP BY CUBE(region, service)");

        assertEquals(List.of(new GroupingSpec(List.of("region"), "grp")), query.groupingFunctions());
        assertEquals(List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")), query.aggregates());
    }

    @Test
    void groupingIdFunction_withMultipleColumns_parsesIntoOneGroupingSpec() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT region, service, SUM(amount) AS total, GROUPING_ID(region, service) AS gid FROM logs "
                        + "GROUP BY CUBE(region, service)");

        assertEquals(List.of(new GroupingSpec(List.of("region", "service"), "gid")), query.groupingFunctions());
    }

    @Test
    void groupingFunction_withoutGroupingSets_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT region, SUM(amount) AS total, GROUPING(region) AS grp FROM logs GROUP BY region"));
        assertTrue(thrown.getMessage().contains("GROUPING SETS/CUBE/ROLLUP"), thrown.getMessage());
    }

    @Test
    void groupingFunction_referencingNonGroupByColumn_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT region, SUM(amount) AS total, GROUPING(service) AS grp FROM logs GROUP BY CUBE(region)"));
        assertTrue(thrown.getMessage().contains("GROUP BY columns"), thrown.getMessage());
    }

    @Test
    void groupingFunction_noAlias_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT region, GROUPING(region) FROM logs GROUP BY CUBE(region)"));
        assertTrue(thrown.getMessage().contains("requires an alias"), thrown.getMessage());
    }

    @Test
    void groupingSets_withNonColumnMember_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT region, SUM(amount) AS total FROM logs GROUP BY GROUPING SETS ((region + 1))"));
        assertTrue(thrown.getMessage().contains("plain columns"), thrown.getMessage());
    }

    @Test
    void cube_withNoArguments_rejectedWithClearError() {
        assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT amount FROM logs GROUP BY CUBE()"));
    }

    // --- Combined with JOIN (SQL engine, GROUPING SETS/CUBE/ROLLUP increment) ---

    @Test
    void joinWithCube_qualifiedColumns_expandsCorrectly() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.region, b.tier, SUM(a.amount) AS total FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id GROUP BY CUBE(a.region, b.tier)");

        assertEquals(1, query.joins().size());
        assertEquals(List.of(
                List.of("a.region", "b.tier"), List.of("b.tier"), List.of("a.region"), List.of()
        ), query.groupingSets());
        assertEquals(Set.of("a.region", "b.tier"), Set.copyOf(query.groupByColumns()));
    }

    @Test
    void joinWithGroupingSets_groupingFunction_qualifiedColumn() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.region, b.tier, SUM(a.amount) AS total, GROUPING(a.region) AS grp FROM orders a "
                        + "JOIN customers b ON a.customer_id = b.id GROUP BY CUBE(a.region, b.tier)");

        assertEquals(List.of(new GroupingSpec(List.of("a.region"), "grp")), query.groupingFunctions());
    }

    @Test
    void joinWithGroupingSets_unqualifiedColumn_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT a.region, SUM(a.amount) AS total FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id GROUP BY CUBE(region)"));
        assertTrue(thrown.getMessage().contains("qualified"), thrown.getMessage());
    }

    // --- Deliberately out of scope: derived table outer query, scalar subquery ---

    @Test
    void groupingSets_onDerivedTableOuterQuery_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT region, SUM(amount) AS total FROM (SELECT region, amount FROM logs) AS t "
                        + "GROUP BY CUBE(region)"));
        assertTrue(thrown.getMessage().contains("derived table"), thrown.getMessage());
    }

    @Test
    void groupingSets_insideScalarSubquery_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE a.y = (SELECT SUM(b.z) AS total FROM b GROUP BY CUBE(b.w))"));
        assertTrue(thrown.getMessage().contains("scalar subquery"), thrown.getMessage());
    }

    @Test
    void groupingSets_insideUnionBranch_stillAllowed() {
        // Unlike derived tables/scalar subqueries, a UNION branch is fully
        // materialized independently regardless (QueryCommand.materializeForUnion),
        // so this isn't rejected -- see that method's own dispatch.
        SqlStatement statement = SqlQueryTranslator.translateAny(
                "SELECT region, SUM(amount) AS total FROM logs GROUP BY CUBE(region) "
                        + "UNION ALL SELECT region, SUM(amount) AS total FROM logs2 GROUP BY region");
        SqlStatement.Union union = (SqlStatement.Union) statement;
        assertEquals(2, union.branches().get(0).groupingSets().size());
        assertTrue(union.branches().get(1).groupingSets().isEmpty());
    }
}
