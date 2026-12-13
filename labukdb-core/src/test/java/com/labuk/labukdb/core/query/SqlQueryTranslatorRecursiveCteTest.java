package com.labuk.labukdb.core.query;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code WITH RECURSIVE} (status-table #51) -- parsing/translation side.
 * Scoped to hierarchy/graph traversal (anchor is a real single table; the
 * recursive branch is exactly one equi-{@code JOIN} against a real table,
 * with the CTE on either side) -- see {@link SqlQuery.RecursiveCte}'s own
 * javadoc for why a self-reference-only recursive branch (e.g. the classic
 * {@code n + 1 AS n} counting idiom) is out of scope, and {@link
 * SqlQueryTranslator#translateRecursiveCte}'s own javadoc for the exact
 * boundaries this class asserts.
 */
class SqlQueryTranslatorRecursiveCteTest {

    private static final String HIERARCHY_SQL =
            "WITH RECURSIVE cte AS ("
                    + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                    + "UNION ALL "
                    + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                    + ") SELECT id, manager_id FROM cte WHERE id > 0 ORDER BY id LIMIT 100";

    @Test
    void hierarchyTraversal_parsesAnchorAndJoinedRecursiveBranchCorrectly() {
        SqlQuery query = SqlQueryTranslator.translate(HIERARCHY_SQL);

        SqlQuery.RecursiveCte cte = query.recursiveCte();
        assertNotNull(cte);
        assertEquals("cte", cte.cteAlias());
        SqlQuery anchor = cte.anchorTableQuery();
        assertEquals("employees", anchor.table());
        assertEquals(List.of("id", "manager_id"), anchor.columns());
        assertNotNull(anchor.predicate());
        assertEquals(List.of("id", "manager_id"), cte.outputColumns());

        SqlQuery recursive = cte.recursiveQuery();
        assertEquals("employees", recursive.table());
        assertEquals("e", recursive.baseAlias());
        assertEquals(1, recursive.joins().size());
        SqlQuery.JoinStep step = recursive.joins().get(0);
        assertEquals("cte", step.rightTable());
        assertEquals("c", step.rightAlias());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("e", "manager_id", "id")), step.keys());
        assertEquals(List.of("e.id", "e.manager_id"), recursive.columns());

        // Outer query applies on top of the fully-resolved CTE result.
        assertEquals("cte", query.baseAlias());
        assertNull(query.table());
        assertNotNull(query.predicate());
        assertEquals(List.of(new com.labuk.labukdb.core.execution.SortKey("id", true)), query.orderBy());
        assertEquals(100, query.limit());
    }

    @Test
    void cteAsLeftSideOfJoin_recognizedTheSameAsRightSide() {
        SqlQuery query = SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM cte c JOIN employees e ON c.id = e.manager_id"
                        + ") SELECT id, manager_id FROM cte");

        SqlQuery recursive = query.recursiveCte().recursiveQuery();
        assertEquals("cte", recursive.table());
        assertEquals("c", recursive.baseAlias());
        assertEquals(1, recursive.joins().size());
        assertEquals("employees", recursive.joins().get(0).rightTable());
    }

    @Test
    void explicitColumnAliasList_renamesAnchorAndRecursiveBranchOutput() {
        SqlQuery query = SqlQueryTranslator.translate(
                "WITH RECURSIVE cte(emp_id, mgr_id) AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.emp_id"
                        + ") SELECT id, manager_id FROM cte");

        assertEquals(List.of("emp_id", "mgr_id"), query.recursiveCte().outputColumns());
    }

    @Test
    void columnAliasListSizeMismatch_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte(a, b, c) AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.a"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("column alias list size"), e.getMessage());
    }

    @Test
    void multipleWithItems_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE a AS (SELECT id FROM employees), b AS (SELECT id FROM employees) SELECT id FROM a"));
        assertTrue(e.getMessage().contains("Multiple CTEs"), e.getMessage());
    }

    @Test
    void nonRecursiveWith_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH cte AS (SELECT id FROM employees) SELECT id FROM cte"));
        assertTrue(e.getMessage().contains("non-recursive"), e.getMessage());
    }

    @Test
    void plainUnion_notUnionAll_rejectedWithClearError() {
        String sql = HIERARCHY_SQL.replaceFirst("UNION ALL", "UNION");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(sql));
        assertTrue(e.getMessage().contains("UNION ALL"), e.getMessage());
    }

    @Test
    void fromLessAnchor_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT e.id FROM employees e JOIN cte c ON e.id = c.n) "
                        + "SELECT n FROM cte"));
        assertTrue(e.getMessage().contains("must have a FROM table"), e.getMessage());
    }

    @Test
    void anchorReferencingCte_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS (SELECT id, manager_id FROM cte UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id) SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("anchor branch must not reference"), e.getMessage());
    }

    @Test
    void recursiveBranchWithoutJoin_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS (SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL SELECT id, manager_id FROM cte) SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("without a JOIN against a real table"), e.getMessage());
    }

    @Test
    void recursiveBranchWithComputedColumn_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id + 1 AS manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("computed SELECT expression"), e.getMessage());
    }

    @Test
    void recursiveBranchWithTwoJoins_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id "
                        + "JOIN departments d ON e.id = d.id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("more than one JOIN"), e.getMessage());
    }

    @Test
    void recursiveBranchReferencingCteOnBothSides_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT c1.id, c2.manager_id FROM cte c1 JOIN cte c2 ON c1.manager_id = c2.id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("both sides of its JOIN"), e.getMessage());
    }

    @Test
    void recursiveBranchNotReferencingCte_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN departments d ON e.id = d.id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("must reference the CTE's own name"), e.getMessage());
    }

    @Test
    void outerQueryWithJoin_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte JOIN departments d ON cte.id = d.id"));
        assertTrue(e.getMessage().contains("outer query combined with a JOIN"), e.getMessage());
    }

    @Test
    void anchorWithGroupBy_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT manager_id, COUNT(id) AS c FROM employees GROUP BY manager_id "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.manager_id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("GROUP BY/aggregates"), e.getMessage());
    }

    @Test
    void nonEquiJoinCondition_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id AND e.id > c.id"
                        + ") SELECT id, manager_id FROM cte"));
        assertTrue(e.getMessage().contains("non-equi JOIN condition"), e.getMessage());
    }
}
