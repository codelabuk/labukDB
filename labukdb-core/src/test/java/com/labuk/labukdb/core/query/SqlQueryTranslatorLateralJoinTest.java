package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.SortKey;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code LATERAL} joins (status-table #50) -- parsing/translation side.
 * See {@link SqlQuery.LateralJoin}'s own javadoc for the execution-side
 * design and {@link SqlQueryTranslator#translateLateralJoin}'s own
 * javadoc for the exact scope boundaries this class asserts.
 */
class SqlQueryTranslatorLateralJoinTest {

    @Test
    void commaStyleLateral_parsesCorrelationAndOwnFilterSeparately() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id AND o.amount > 0 "
                        + "ORDER BY o.amount DESC LIMIT 3) o");

        assertEquals("customers", query.table());
        assertEquals("c", query.baseAlias());
        assertEquals(List.of("c.name", "o.amount"), query.columns());
        assertTrue(query.joins().isEmpty());
        assertNull(query.derivedFrom());

        SqlQuery.LateralJoin lateral = query.lateralJoin();
        assertNotNull(lateral);
        assertEquals("c", lateral.outerAlias());
        assertFalse(lateral.preserveOuterRows());
        assertEquals(1, lateral.correlationKeys().size());
        assertEquals(new SqlQuery.JoinKeyPair("c", "id", "customer_id"), lateral.correlationKeys().get(0));

        SqlQuery inner = lateral.innerQuery();
        assertEquals("orders", inner.table());
        assertEquals("o", inner.baseAlias());
        assertEquals(List.of("amount"), inner.columns());
        assertEquals(List.of(new SortKey("amount", false)), inner.orderBy());
        assertEquals(3, inner.limit());

        Predicate.Comparison ownFilter = (Predicate.Comparison) inner.predicate();
        assertEquals("amount", ownFilter.column);
        assertEquals(ComparisonOp.GT, ownFilter.op);
        assertEquals(0L, ownFilter.literal);
    }

    @Test
    void crossJoinLateral_sameShapeAsCommaForm() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c CROSS JOIN LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o");

        assertFalse(query.lateralJoin().preserveOuterRows());
        assertEquals(1, query.lateralJoin().correlationKeys().size());
    }

    @Test
    void leftJoinLateral_onTrue_preservesOuterRows() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c LEFT JOIN LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o ON true");

        assertTrue(query.lateralJoin().preserveOuterRows());
    }

    @Test
    void lateralWithNoCorrelation_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL (SELECT amount FROM orders o WHERE o.amount > 0) o"));
        assertTrue(ex.getMessage().contains("no correlation"), ex.getMessage());
    }

    @Test
    void lateralSubqueryWithOwnJoin_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT o.amount FROM orders o JOIN items i ON i.order_id = o.id WHERE o.customer_id = c.id) o"));
        assertTrue(ex.getMessage().contains("own JOIN"), ex.getMessage());
    }

    @Test
    void lateralSubqueryWithGroupBy_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.total FROM customers c, LATERAL "
                        + "(SELECT SUM(amount) AS total FROM orders o WHERE o.customer_id = c.id GROUP BY o.customer_id) o"));
        assertTrue(ex.getMessage().contains("GROUP BY"), ex.getMessage());
    }

    @Test
    void outerWhereReferencingLateralAlias_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o WHERE o.amount > 10"));
        assertTrue(ex.getMessage().contains("LATERAL subquery's own alias"), ex.getMessage());
    }

    @Test
    void outerWhereReferencingOuterAlias_appliedAsBasePredicate() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o WHERE c.region = 'us'");

        Predicate.Comparison cmp = (Predicate.Comparison) query.predicate();
        assertEquals("region", cmp.column);
    }

    @Test
    void lateralCombinedWithAnotherJoin_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c JOIN regions r ON r.id = c.region_id, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o"));
        assertTrue(ex.getMessage().contains("LATERAL combined with another JOIN"), ex.getMessage());
    }

    @Test
    void lateralSubqueryWithNoAlias_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name FROM customers c, LATERAL (SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3)"));
        assertTrue(ex.getMessage().contains("requires an alias"), ex.getMessage());
    }

    @Test
    void aliasCollision_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name FROM customers c, LATERAL (SELECT amount FROM orders c WHERE c.customer_id = c.id LIMIT 3) c"));
        assertTrue(ex.getMessage().contains("collides"), ex.getMessage());
    }

    @Test
    void offsetInsideLateralSubqueryOwnLimit_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id ORDER BY o.amount LIMIT 3 OFFSET 1) o"));
        assertTrue(ex.getMessage().contains("OFFSET inside a LATERAL subquery"), ex.getMessage());
    }

    @Test
    void offsetOnOuterQueryCombinedWithLateral_rejectedWithClearError() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o "
                        + "ORDER BY o.amount DESC LIMIT 5 OFFSET 1"));
        assertTrue(ex.getMessage().contains("OFFSET combined with a LATERAL join"), ex.getMessage());
    }

    @Test
    void outerOrderByAndLimit_appliedAfterLateralExpansion() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id LIMIT 3) o "
                        + "ORDER BY o.amount DESC LIMIT 5");

        assertEquals(List.of(new SortKey("o.amount", false)), query.orderBy());
        assertEquals(5, query.limit());
    }
}
