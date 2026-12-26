package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.AggregateFunction;
import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.ArithmeticOp;
import com.labuk.labukdb.core.execution.ComputedColumnSpec;
import com.labuk.labukdb.core.execution.ComputedExpr;
import com.labuk.labukdb.core.execution.JoinType;
import com.labuk.labukdb.core.execution.SortKey;
import com.labuk.labukdb.core.execution.WindowFunction;
import com.labuk.labukdb.core.execution.WindowFunctionSpec;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Proves {@link SqlQueryTranslator} maps real SQL text onto exactly the
 * structures the engine already executes correctly, and rejects every
 * construct outside the documented subset with a clear, specific error
 * rather than a confusing failure or a silent misinterpretation.
 */
class SqlQueryTranslatorTest {

    @Test
    void simpleSelect_withWhere() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT service, amount FROM logs WHERE level = 'ERROR' AND amount > 2");

        assertEquals("logs", query.table());
        assertEquals(List.of("service", "amount"), query.columns());
        assertTrue(query.groupByColumns().isEmpty());
        assertTrue(query.aggregates().isEmpty());
        assertEquals(-1, query.limit());

        Predicate.And and = (Predicate.And) query.predicate();
        assertEquals(2, and.children.size());
        Predicate.Comparison left = (Predicate.Comparison) and.children.get(0);
        assertEquals("level", left.column);
        assertEquals(ComparisonOp.EQ, left.op);
        assertEquals("ERROR", left.literal);
        Predicate.Comparison right = (Predicate.Comparison) and.children.get(1);
        assertEquals("amount", right.column);
        assertEquals(ComparisonOp.GT, right.op);
        assertEquals(2L, right.literal);
    }

    @Test
    void groupBy_withMultipleAggregatesAndAliases() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT level, COUNT(amount) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt "
                        + "FROM logs GROUP BY level");

        assertEquals(List.of("level"), query.groupByColumns());
        assertEquals(List.of(
                new AggregateSpec("amount", AggregateFunction.COUNT, "cnt"),
                new AggregateSpec("amount", AggregateFunction.SUM, "total"),
                new AggregateSpec("amount", AggregateFunction.AVG, "avg_amt")
        ), query.aggregates());
        assertTrue(query.columns().isEmpty(), "no separate projection list once aggregating");
    }

    /**
     * {@code MIN}/{@code MAX} are fully implemented ({@code
     * AggregateFunction}/{@code AggregateOperator}) but had zero coverage
     * through actual SQL text until this session's SQL engine Phase 1
     * research found the gap — closing it here.
     */
    @Test
    void groupBy_withMinAndMax() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT level, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM logs GROUP BY level");

        assertEquals(List.of("level"), query.groupByColumns());
        assertEquals(List.of(
                new AggregateSpec("amount", AggregateFunction.MIN, "min_amt"),
                new AggregateSpec("amount", AggregateFunction.MAX, "max_amt")
        ), query.aggregates());
    }

    @Test
    void orderByLimit_withNoGroupBy() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT amount FROM logs ORDER BY amount DESC LIMIT 3");

        assertTrue(query.groupByColumns().isEmpty());
        assertEquals(List.of(new SortKey("amount", false)), query.orderBy());
        assertEquals(3, query.limit());
    }

    /**
     * {@code OFFSET} -- found via differential testing against SQLite:
     * {@code LIMIT n OFFSET m} was parsed but {@code OFFSET} silently
     * dropped, returning the first {@code n} rows instead of skipping
     * {@code m} of them first.
     */
    @Test
    void orderByLimitOffset_parsesOffset() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT amount FROM logs ORDER BY amount DESC LIMIT 3 OFFSET 2");

        assertEquals(3, query.limit());
        assertEquals(2, query.offset());
    }

    @Test
    void orderByLimit_noOffsetClause_offsetDefaultsToZero() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT amount FROM logs ORDER BY amount DESC LIMIT 3");

        assertEquals(0, query.offset());
    }

    @Test
    void offsetWithoutOrderBy_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT amount FROM logs LIMIT 3 OFFSET 2"));
        assertTrue(e.getMessage().contains("OFFSET without ORDER BY"), e.getMessage());
    }

    @Test
    void offsetWithoutLimit_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT amount FROM logs ORDER BY amount OFFSET 2"));
        assertTrue(e.getMessage().contains("OFFSET without LIMIT"), e.getMessage());
    }

    @Test
    void groupByOrderByLimit_allTogether() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT level, SUM(amount) AS total FROM logs GROUP BY level ORDER BY total DESC LIMIT 1");

        assertEquals(List.of("level"), query.groupByColumns());
        assertEquals(1, query.aggregates().size());
        assertEquals(List.of(new SortKey("total", false)), query.orderBy());
        assertEquals(1, query.limit());
    }

    @Test
    void inAndLikePredicates() {
        // Explicit parentheses are required here: jsqlparser's IN grammar production
        // greedily consumes a trailing OR/AND as its right-hand expression instead of
        // binding tighter than OR (confirmed via a real parse of the unparenthesized
        // form), so "level IN (...) OR service LIKE ..." without parens is genuinely
        // ambiguous and is covered separately by inWithoutParensBeforeOr_rejectedWithClearError.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT service FROM logs WHERE (level IN ('ERROR', 'WARN')) OR (service LIKE 'auth%')");

        Predicate.Or or = (Predicate.Or) query.predicate();
        assertEquals(2, or.children.size());
        assertInstanceOf(Predicate.In.class, or.children.get(0));
        assertInstanceOf(Predicate.Like.class, or.children.get(1));
    }

    @Test
    void inWithoutParensBeforeOr_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT service FROM logs WHERE level IN ('ERROR', 'WARN') OR service LIKE 'auth%'"));
        assertTrue(thrown.getMessage().contains("parenthes"), thrown.getMessage());
    }

    @Test
    void noWhereClause_predicateIsNull() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT service FROM logs");
        assertNull(query.predicate());
    }

    @Test
    void not_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT service FROM logs WHERE NOT level = 'ERROR'"));
        assertTrue(thrown.getMessage().toLowerCase().contains("not") || thrown.getMessage().contains("Unsupported"),
                thrown.getMessage());
    }

    @Test
    void notIn_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT service FROM logs WHERE level NOT IN ('ERROR')"));
        assertTrue(thrown.getMessage().contains("NOT IN"), thrown.getMessage());
    }

    @Test
    void countStar_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT COUNT(*) AS cnt FROM logs"));
        assertTrue(thrown.getMessage().contains("COUNT(column)"), thrown.getMessage());
    }

    @Test
    void aggregateWithoutAlias_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT level, COUNT(amount) FROM logs GROUP BY level"));
        assertTrue(thrown.getMessage().contains("alias"), thrown.getMessage());
    }

    @Test
    void innerEquiJoin_parsesIntoJoinStep() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.service, b.region FROM orders a JOIN customers b ON a.customer_id = b.id");

        assertEquals("orders", query.table());
        assertEquals("a", query.baseAlias());
        assertEquals(List.of("a.service", "b.region"), query.columns());
        assertEquals(1, query.joins().size());
        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(JoinType.INNER, step.type());
        assertEquals("customers", step.rightTable());
        assertEquals("b", step.rightAlias());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "customer_id", "id")), step.keys());
        assertNull(query.predicate());
        assertNull(step.rightPredicate());
    }

    @Test
    void innerEquiJoin_withMultiKeyAndPerSideWhere_splitsCorrectly() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.service FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id AND a.region = b.region "
                        + "WHERE a.amount > 10 AND b.active = 'Y'");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "customer_id", "id"),
                new SqlQuery.JoinKeyPair("a", "region", "region")), step.keys());
        assertNotNull(query.predicate(), "a.amount > 10 must route to the base table");
        assertNotNull(step.rightPredicate(), "b.active = 'Y' must route to the new table");
    }

    @Test
    void leftRightFullJoin_allParseWithTheirOwnType() {
        assertEquals(JoinType.LEFT, SqlQueryTranslator.translate(
                "SELECT a.x FROM a LEFT JOIN b ON a.id = b.id").joins().get(0).type());
        assertEquals(JoinType.RIGHT, SqlQueryTranslator.translate(
                "SELECT a.x FROM a RIGHT JOIN b ON a.id = b.id").joins().get(0).type());
        assertEquals(JoinType.FULL, SqlQueryTranslator.translate(
                "SELECT a.x FROM a FULL JOIN b ON a.id = b.id").joins().get(0).type());
        assertEquals(JoinType.FULL, SqlQueryTranslator.translate(
                "SELECT a.x FROM a FULL OUTER JOIN b ON a.id = b.id").joins().get(0).type());
    }

    @Test
    void crossJoin_stillRejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a.x FROM a CROSS JOIN b"));
        assertTrue(thrown.getMessage().contains("CROSS"), thrown.getMessage());
    }

    @Test
    void threeWayJoin_parsesAsALeftDeepChain() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x, b.y, c.z FROM a JOIN b ON a.id = b.a_id JOIN c ON c.b_id = b.id");

        assertEquals(2, query.joins().size());
        SqlQuery.JoinStep first = query.joins().get(0);
        assertEquals("b", first.rightAlias());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "id", "a_id")), first.keys());

        SqlQuery.JoinStep second = query.joins().get(1);
        assertEquals("c", second.rightAlias());
        // ON c.b_id = b.id -- b was introduced by the FIRST step, not the base
        // table, so this proves a later step can key against any earlier one.
        assertEquals(List.of(new SqlQuery.JoinKeyPair("b", "id", "b_id")), second.keys());
    }

    @Test
    void leftJoin_whereOnNonPreservedSide_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a LEFT JOIN b ON a.id = b.id WHERE b.active = 'Y'"));
        assertTrue(thrown.getMessage().contains("null-padded") || thrown.getMessage().contains("safely"), thrown.getMessage());
    }

    @Test
    void leftJoin_whereOnPreservedSide_isAccepted() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a LEFT JOIN b ON a.id = b.id WHERE a.active = 'Y'");
        assertNotNull(query.predicate(), "a WHERE condition on the preserved (left) side is always safe to push");
    }

    @Test
    void fullJoin_whereOnEitherSide_rejectedWithClearError() {
        assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT a.x FROM a FULL JOIN b ON a.id = b.id WHERE a.active = 'Y'"));
        assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT a.x FROM a FULL JOIN b ON a.id = b.id WHERE b.active = 'Y'"));
    }

    @Test
    void rightJoin_taintsTheAccumulatedSideForALaterStepToo() {
        // a RIGHT JOIN b makes 'a' (accumulated-so-far) the non-preserved
        // side; a WHERE on 'a' must be rejected even though 'a' is the base table.
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a RIGHT JOIN b ON a.id = b.id WHERE a.active = 'Y'"));
        assertTrue(thrown.getMessage().contains("null-padded") || thrown.getMessage().contains("safely"), thrown.getMessage());
    }

    /** SQL engine Phase 3, non-equi increment: a purely non-equi ON (zero equi keys) is still rejected -- HashJoinOperator has no nested-loop fallback. */
    @Test
    void purelyNonEquiJoinCondition_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a JOIN b ON a.id > b.id"));
        assertTrue(thrown.getMessage().contains("equality"), thrown.getMessage());
    }

    @Test
    void nonEquiJoinCondition_andCombinedWithAnEquiKey_parsesIntoResidualCondition() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN b ON a.id = b.id AND a.amount > b.threshold");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "id", "id")), step.keys());
        assertEquals(List.of(new SqlQuery.JoinResidualCondition("a", "amount", ComparisonOp.GT, "threshold")),
                step.residualConditions());
    }

    @Test
    void nonEquiJoinCondition_writtenNewTableFirst_isCanonicalizedAndOperatorFlipped() {
        // Written as "b.threshold < a.amount" -- the new table's column
        // first -- must still resolve to the same canonical (prior-table-
        // first) shape as the other-order test above, with the operator
        // flipped to match (b.threshold < a.amount means a.amount > b.threshold).
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN b ON a.id = b.id AND b.threshold < a.amount");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(List.of(new SqlQuery.JoinResidualCondition("a", "amount", ComparisonOp.GT, "threshold")),
                step.residualConditions());
    }

    @Test
    void multipleNonEquiJoinConditions_allCollectedAlongsideTheEquiKey() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN b ON a.id = b.id AND a.lo < b.hi AND a.hi >= b.lo");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "id", "id")), step.keys());
        assertEquals(List.of(
                new SqlQuery.JoinResidualCondition("a", "lo", ComparisonOp.LT, "hi"),
                new SqlQuery.JoinResidualCondition("a", "hi", ComparisonOp.GTE, "lo")
        ), step.residualConditions());
    }

    @Test
    void nonEquiNotEqualsJoinCondition_parsesIntoResidualCondition() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN b ON a.id = b.id AND a.region != b.region");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(List.of(new SqlQuery.JoinResidualCondition("a", "region", ComparisonOp.NEQ, "region")),
                step.residualConditions());
    }

    @Test
    void nonEquiJoinCondition_onAThreeWayChainsSecondStep_keysAgainstAnEarlierTable() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN b ON a.id = b.a_id "
                        + "JOIN c ON c.b_id = b.id AND a.lo < c.hi");

        SqlQuery.JoinStep second = query.joins().get(1);
        assertEquals(List.of(new SqlQuery.JoinResidualCondition("a", "lo", ComparisonOp.LT, "hi")),
                second.residualConditions());
    }

    @Test
    void unqualifiedSelectColumnWithJoin_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT x FROM a JOIN b ON a.id = b.id"));
        assertTrue(thrown.getMessage().contains("qualified"), thrown.getMessage());
    }

    @Test
    void crossTableWhereCondition_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a JOIN b ON a.id = b.id WHERE a.x = b.y"));
        assertTrue(thrown.getMessage().contains("ON"), thrown.getMessage());
    }

    /** SQL engine Phase 3, increment 2: GROUP BY/aggregates combined with a JOIN is now supported. */
    @Test
    void joinWithGroupByAndAggregate_parsesCorrectlyWithQualifiedColumns() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.region, SUM(b.amount) AS total FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id GROUP BY a.region");

        assertEquals(1, query.joins().size());
        assertEquals(List.of(), query.columns(), "plain SELECT columns are irrelevant once GROUP BY is present");
        assertEquals(List.of("a.region"), query.groupByColumns());
        assertEquals(List.of(new AggregateSpec("b.amount", AggregateFunction.SUM, "total")), query.aggregates());
    }

    /** SQL engine Phase 3, increment 2: ORDER BY/LIMIT combined with a JOIN (no GROUP BY) is now supported. */
    @Test
    void joinWithOrderByAndLimit_parsesCorrectlyWithQualifiedColumns() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.service, b.region FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id ORDER BY b.region DESC LIMIT 5");

        assertEquals(1, query.joins().size());
        assertEquals(List.of("a.service", "b.region"), query.columns());
        assertEquals(List.of(new SortKey("b.region", false)), query.orderBy());
        assertEquals(5L, query.limit());
    }

    /** {@code OFFSET} combined with a JOIN -- found via differential testing against SQLite (two of the Lab's own repro shapes: "left join, limit n, offset, order by" and "join, limit n, offset, order by"). */
    @Test
    void joinWithOrderByLimitOffset_parsesOffset() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.service, b.region FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id ORDER BY b.region DESC LIMIT 5 OFFSET 2");

        assertEquals(5L, query.limit());
        assertEquals(2L, query.offset());
    }

    @Test
    void unqualifiedGroupByColumnWithJoin_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.region, SUM(a.x) AS total FROM a JOIN b ON a.id = b.id GROUP BY region"));
        assertTrue(thrown.getMessage().contains("qualified"), thrown.getMessage());
    }

    @Test
    void unqualifiedOrderByColumnWithJoin_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a JOIN b ON a.id = b.id ORDER BY x"));
        assertTrue(thrown.getMessage().contains("qualified"), thrown.getMessage());
    }

    @Test
    void unparseableSql_rejectedWithClearError() {
        assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate("not even sql"));
    }

    // --- SQL engine Phase 4, increment 1: IN/NOT IN/EXISTS/NOT EXISTS subqueries ---

    @Test
    void uncorrelatedInSubquery_noExplicitJoin_decorrelatesIntoASemiStep() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE a.y IN (SELECT b.z FROM b)");

        assertEquals("a", query.baseAlias(), "a subquery condition routes through the join-shaped path even with no explicit JOIN");
        assertEquals(1, query.joins().size());
        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(JoinType.SEMI, step.type());
        assertEquals("b", step.rightTable());
        assertEquals("b", step.rightAlias());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "y", "z")), step.keys());
        assertNull(step.rightPredicate(), "no extra filter inside the subquery beyond the IN's own match");
    }

    @Test
    void negatedInSubquery_decorrelatesIntoANotInStep() {
        // NOT IN gets its own JoinType (not ANTI) -- see JoinType's own
        // javadoc for why its NULL-poisoning rule genuinely differs from
        // NOT EXISTS's plain ANTI semantics.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE a.y NOT IN (SELECT b.z FROM b)");
        assertEquals(JoinType.NOT_IN, query.joins().get(0).type());
    }

    @Test
    void correlatedExistsSubquery_decorrelatesIntoASemiStepWithCorrelationKeyAndOwnFilter() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.aid = a.id AND b.active = 'Y')");

        SqlQuery.JoinStep step = query.joins().get(0);
        assertEquals(JoinType.SEMI, step.type());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "id", "aid")), step.keys(),
                "the correlation equality (b.aid = a.id) becomes the step's join key");
        assertNotNull(step.rightPredicate(), "b.active = 'Y' is the subquery's own filter, not a correlation");
    }

    @Test
    void negatedExistsSubquery_decorrelatesIntoAnAntiStep() {
        // Confirmed via a real parse this session: "NOT EXISTS (...)" is a
        // NotExpression wrapping an ExistsExpression, NOT ExistsExpression's
        // own isNot() flag -- the thing this test actually proves.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.aid = a.id)");
        assertEquals(JoinType.ANTI, query.joins().get(0).type());
    }

    @Test
    void existsSubquery_withNoCorrelationAtAll_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.active = 'Y')"));
        assertTrue(thrown.getMessage().contains("correlation"), thrown.getMessage());
    }

    @Test
    void existsSubquery_nonEqualityConditionOnly_treatedAsOwnFilterNotCorrelation_thenRejectedForNoCorrelation() {
        // b.x > a.y is not a plain equality -- splitSubqueryWhere must not
        // mistake it for a correlation key; with nothing else, this EXISTS
        // ends up with zero correlation keys and must hit the same
        // key-less rejection as a wholly uncorrelated EXISTS.
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.x > a.y)"));
        assertTrue(thrown.getMessage().contains("correlation"), thrown.getMessage());
    }

    @Test
    void inSubquery_selectingMoreThanOneColumn_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE a.y IN (SELECT b.z, b.w FROM b)"));
        assertTrue(thrown.getMessage().contains("exactly one"), thrown.getMessage());
    }

    @Test
    void existsSubquery_withItsOwnJoinInside_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM b JOIN c ON b.id = c.id WHERE b.aid = a.id)"));
        assertTrue(thrown.getMessage().contains("JOIN"), thrown.getMessage());
    }

    @Test
    void scalarSubqueryAsComparisonOperand_nowSupported_parsesIntoAScalarSubquery() {
        // SQL engine Phase 4 increment 2: this used to be rejected; now it
        // parses into SqlQuery.ScalarSubquery -- QueryCommand runs it.
        SqlQuery query = SqlQueryTranslator.translate("SELECT a.x FROM a WHERE a.y = (SELECT b.z FROM b)");

        assertEquals(1, query.scalarSubqueries().size());
        SqlQuery.ScalarSubquery sub = query.scalarSubqueries().get(0);
        assertEquals("a", sub.outerTableAlias());
        assertEquals("y", sub.outerColumn());
        assertEquals(ComparisonOp.EQ, sub.op());
        assertEquals("b", sub.innerQuery().table());
        assertEquals(List.of("z"), sub.innerQuery().columns());
        assertTrue(query.joins().isEmpty(), "a scalar subquery alone doesn't produce a JoinStep, unlike IN/EXISTS");
    }

    @Test
    void scalarSubqueryComparison_subqueryOnTheLeftSide_flipsOrderedOperators() {
        // (SELECT ...) > a.y means a.y < (SELECT ...), not a.y > (SELECT ...).
        SqlQuery query = SqlQueryTranslator.translate("SELECT a.x FROM a WHERE (SELECT b.z FROM b) > a.y");
        assertEquals(ComparisonOp.LT, query.scalarSubqueries().get(0).op());
    }

    @Test
    void scalarSubqueryWithAggregate_parsesTheInnerQueryWithItsAggregateIntact() {
        // The single most common real-world scalar subquery shape -- SELECT
        // MAX(y) FROM b, no GROUP BY -- always produces exactly one row,
        // which is exactly what a scalar context needs; translateStatement
        // handles this with zero new validation, reused unchanged.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE a.y = (SELECT MAX(b.z) AS m FROM b)");

        SqlQuery inner = query.scalarSubqueries().get(0).innerQuery();
        assertTrue(inner.columns().isEmpty());
        assertEquals(1, inner.aggregates().size());
        assertEquals(AggregateFunction.MAX, inner.aggregates().get(0).function());
    }

    @Test
    void scalarSubquery_correlatedReference_rejectedByItsOwnIndependentTranslation() {
        // No special-casing needed: the inner query is translated with zero
        // outer-alias awareness, via the plain single-table path, whose
        // comparison() always expects a literal on the right -- "a.w" is a
        // Column, not one, so this fails exactly the way "WHERE b.w = c.z"
        // would in a real top-level query, not via any subquery-specific check.
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a.x FROM a WHERE a.y = (SELECT b.z FROM b WHERE b.w = a.w)"));
        assertTrue(thrown.getMessage().contains("Unsupported literal"), thrown.getMessage());
    }

    @Test
    void scalarSubquery_insideOr_fallsThroughToTheDedicatedOrNotSupportedError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE a.y = (SELECT b.z FROM b) OR a.w = 1"));
        assertTrue(thrown.getMessage().contains("Scalar subquer"), thrown.getMessage());
    }

    @Test
    void existsSubquery_afterAnExplicitJoin_canCorrelateAgainstTheExplicitJoinsOwnTable() {
        // The subquery step must append AFTER the explicit join, so "c" (the
        // explicit join's own alias) is already in scope for correlation.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a JOIN c ON a.id = c.aid "
                        + "WHERE EXISTS (SELECT 1 FROM b WHERE b.cid = c.id)");

        assertEquals(2, query.joins().size());
        assertEquals(JoinType.INNER, query.joins().get(0).type());
        SqlQuery.JoinStep subqueryStep = query.joins().get(1);
        assertEquals(JoinType.SEMI, subqueryStep.type());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("c", "id", "cid")), subqueryStep.keys());
    }

    @Test
    void existsSubquery_withAScalarSubqueryInsideItsOwnFilter_parsesIntoTheJoinStepsOwnScalarSubqueries() {
        // Named gap, now fixed: a scalar subquery nested inside an IN/EXISTS
        // subquery's own filter -- scoped to the subquery's own alias ("b"),
        // not the top-level outer query's.
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.id "
                        + "AND b.y = (SELECT MAX(c.z) AS m FROM c))");

        assertEquals(1, query.joins().size());
        SqlQuery.JoinStep subqueryStep = query.joins().get(0);
        assertEquals(JoinType.SEMI, subqueryStep.type());
        assertEquals(List.of(new SqlQuery.JoinKeyPair("a", "id", "id")), subqueryStep.keys());
        assertEquals(1, subqueryStep.scalarSubqueries().size());
        SqlQuery.ScalarSubquery nested = subqueryStep.scalarSubqueries().get(0);
        assertEquals("b", nested.outerTableAlias());
        assertEquals("y", nested.outerColumn());
        assertEquals("c", nested.innerQuery().table());
    }

    @Test
    void inSubquery_withAScalarSubqueryInsideItsOwnFilter_parsesIntoTheJoinStepsOwnScalarSubqueries() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.x FROM a WHERE a.id IN "
                        + "(SELECT b.id FROM b WHERE b.y = (SELECT MAX(c.z) AS m FROM c))");

        assertEquals(1, query.joins().size());
        SqlQuery.JoinStep subqueryStep = query.joins().get(0);
        assertEquals(JoinType.SEMI, subqueryStep.type());
        assertEquals(1, subqueryStep.scalarSubqueries().size());
        assertEquals("b", subqueryStep.scalarSubqueries().get(0).outerTableAlias());
    }

    @Test
    void subqueryAlias_collidingWithAnOuterTable_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM a WHERE a.y = a.z)"));
        assertTrue(thrown.getMessage().contains("alias"), thrown.getMessage());
    }

    // -- UNION / UNION ALL (translateAny) --

    @Test
    void translate_stillRejectsUnion_unchanged() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a FROM x UNION SELECT a FROM y"));
        assertTrue(thrown.getMessage().contains("UNION"), thrown.getMessage());
    }

    @Test
    void translateAny_plainSelect_returnsSingle() {
        SqlStatement statement = SqlQueryTranslator.translateAny("SELECT service FROM logs");
        assertInstanceOf(SqlStatement.Single.class, statement);
        assertEquals("logs", ((SqlStatement.Single) statement).query().table());
    }

    @Test
    void translateAny_unionAll_twoBranches_parsesEachIndependently() {
        SqlStatement statement = SqlQueryTranslator.translateAny(
                "SELECT service, amount FROM errors UNION ALL SELECT service, amount FROM infos");
        assertInstanceOf(SqlStatement.Union.class, statement);
        SqlStatement.Union union = (SqlStatement.Union) statement;
        assertTrue(union.all());
        assertEquals(2, union.branches().size());
        assertEquals("errors", union.branches().get(0).table());
        assertEquals("infos", union.branches().get(1).table());
        assertEquals(List.of("service", "amount"), union.branches().get(0).columns());
    }

    @Test
    void translateAny_plainUnion_notAll() {
        SqlStatement.Union union = (SqlStatement.Union) SqlQueryTranslator.translateAny(
                "SELECT service FROM errors UNION SELECT service FROM infos");
        assertFalse(union.all());
    }

    @Test
    void translateAny_threeWayUnion_flattensIntoThreeBranches() {
        SqlStatement.Union union = (SqlStatement.Union) SqlQueryTranslator.translateAny(
                "SELECT service FROM a UNION ALL SELECT service FROM b UNION ALL SELECT service FROM c");
        assertEquals(3, union.branches().size());
        assertEquals(List.of("a", "b", "c"),
                union.branches().stream().map(SqlQuery::table).toList());
    }

    @Test
    void translateAny_eachBranchKeepsItsOwnWhereAndCanBeAJoin() {
        SqlStatement.Union union = (SqlStatement.Union) SqlQueryTranslator.translateAny(
                "SELECT service FROM errors WHERE amount > 5 "
                        + "UNION ALL "
                        + "SELECT a.service FROM infos a JOIN extra b ON a.id = b.id");
        SqlQuery first = union.branches().get(0);
        assertNotNull(first.predicate());
        SqlQuery second = union.branches().get(1);
        assertEquals(1, second.joins().size());
    }

    @Test
    void translateAny_mixedUnionAndUnionAll_rejected() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translateAny(
                        "SELECT a FROM x UNION SELECT a FROM y UNION ALL SELECT a FROM z"));
        assertTrue(thrown.getMessage().contains("mix"), thrown.getMessage());
    }

    @Test
    void translateAny_intersect_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translateAny("SELECT a FROM x INTERSECT SELECT a FROM y"));
        assertTrue(thrown.getMessage().contains("INTERSECT") || thrown.getMessage().contains("UNION"),
                thrown.getMessage());
    }

    @Test
    void translateAny_orderByOnTheCombinedUnion_rejected() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translateAny(
                        "SELECT a FROM x UNION SELECT a FROM y ORDER BY a"));
        assertTrue(thrown.getMessage().contains("ORDER BY"), thrown.getMessage());
    }

    @Test
    void translateAny_perBranchOrderByAndLimit_stillAllowed() {
        SqlStatement.Union union = (SqlStatement.Union) SqlQueryTranslator.translateAny(
                "(SELECT a FROM x ORDER BY a LIMIT 5) UNION ALL (SELECT a FROM y)");
        assertEquals(2, union.branches().size());
        assertEquals(5, union.branches().get(0).limit());
    }

    @Test
    void translateAny_nestedUnionAsABranch_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translateAny(
                        "SELECT a FROM x UNION ((SELECT a FROM y) UNION (SELECT a FROM z))"));
        assertNotNull(thrown.getMessage());
    }

    // -- Derived table in FROM --

    @Test
    void derivedTable_plainFilter_parsesIntoDerivedFromWithOuterShape() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT x FROM (SELECT a AS x, b FROM t WHERE b > 1) AS sub WHERE x > 5");

        assertNull(query.table());
        assertEquals("sub", query.baseAlias());
        assertNotNull(query.derivedFrom());
        assertEquals("t", query.derivedFrom().table());
        assertEquals(List.of("x"), query.columns());
        assertNotNull(query.predicate());
    }

    @Test
    void derivedTable_innerQueryIsFullyOrdinary_canHaveItsOwnJoin() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT y FROM (SELECT a.z AS y FROM a JOIN b ON a.id = b.id) AS sub");

        assertEquals(1, query.derivedFrom().joins().size());
    }

    @Test
    void derivedTable_withGroupByAndAggregate_onTheOuterQuery() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT level, COUNT(amount) AS cnt FROM (SELECT level, amount FROM logs) AS sub GROUP BY level");

        assertEquals(List.of("level"), query.groupByColumns());
        assertEquals(1, query.aggregates().size());
        assertEquals("cnt", query.aggregates().get(0).outputName());
    }

    @Test
    void derivedTable_withOrderByAndLimit_onTheOuterQuery() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT x FROM (SELECT a AS x FROM t) AS sub ORDER BY x DESC LIMIT 3");

        assertEquals(1, query.orderBy().size());
        assertFalse(query.orderBy().get(0).ascending());
        assertEquals(3, query.limit());
    }

    @Test
    void derivedTable_noAlias_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT x FROM (SELECT a AS x FROM t)"));
        assertTrue(thrown.getMessage().contains("alias"), thrown.getMessage());
    }

    @Test
    void derivedTable_combinedWithExplicitJoin_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.y FROM (SELECT z FROM t) a JOIN b ON a.y = b.y"));
        assertTrue(thrown.getMessage().contains("JOIN"), thrown.getMessage());
    }

    @Test
    void derivedTable_combinedWithOuterExistsSubquery_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT x FROM (SELECT a AS x FROM t) AS sub WHERE EXISTS (SELECT 1 FROM u WHERE u.id = sub.x)"));
        assertNotNull(thrown.getMessage());
    }

    @Test
    void derivedTable_asAJoinRightSide_stillRejectedByExistingJoinCheck() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x FROM t a JOIN (SELECT y FROM u) b ON a.x = b.y"));
        assertTrue(thrown.getMessage().contains("subquery"), thrown.getMessage());
    }

    // SQL engine, computed SELECT expressions increment 1.

    @Test
    void computedExpression_plainAddition_parsesIntoComputedColumns() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT service, amount + tax AS total FROM logs");

        assertEquals(List.of("service"), query.columns());
        assertEquals(1, query.computedColumns().size());
        ComputedColumnSpec spec = query.computedColumns().get(0);
        assertEquals("total", spec.outputName());
        assertEquals(new ComputedExpr.BinaryOp(new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD,
                new ComputedExpr.ColumnRef("tax")), spec.expr());
    }

    @Test
    void computedExpression_nestedArithmetic_buildsARealTreeNotFlattened() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT (amount + tax) * 2 AS doubled FROM logs");

        ComputedColumnSpec spec = query.computedColumns().get(0);
        ComputedExpr expected = new ComputedExpr.BinaryOp(
                new ComputedExpr.BinaryOp(new ComputedExpr.ColumnRef("amount"), ArithmeticOp.ADD, new ComputedExpr.ColumnRef("tax")),
                ArithmeticOp.MULTIPLY, new ComputedExpr.NumberLiteral(2));
        assertEquals(expected, spec.expr());
    }

    @Test
    void computedExpression_withoutAlias_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT amount + tax FROM logs"));
        assertTrue(thrown.getMessage().contains("alias"), thrown.getMessage());
    }

    @Test
    void computedExpression_combinedWithGroupBy_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT level, SUM(amount) AS total, amount + 1 AS x FROM logs GROUP BY level"));
        assertTrue(thrown.getMessage().contains("GROUP BY") || thrown.getMessage().contains("aggregate"), thrown.getMessage());
    }

    @Test
    void computedExpression_inJoin_qualifiesOperandColumnsLikeAnyOtherColumnReference() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a.service, a.amount + b.tax AS total FROM orders a JOIN customers b ON a.customer_id = b.id");

        assertEquals(List.of("a.service"), query.columns());
        ComputedColumnSpec spec = query.computedColumns().get(0);
        assertEquals(new ComputedExpr.BinaryOp(new ComputedExpr.ColumnRef("a.amount"), ArithmeticOp.ADD,
                new ComputedExpr.ColumnRef("b.tax")), spec.expr());
    }

    @Test
    void computedExpression_unqualifiedColumnInJoin_rejectedByExistingQualificationCheck() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.service, amount + b.tax AS total FROM orders a JOIN customers b ON a.customer_id = b.id"));
        assertNotNull(thrown.getMessage());
    }

    @Test
    void computedExpression_unsupportedShape_scalarFunctionInsideArithmetic_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT ABS(amount) + 1 AS x FROM logs"));
        assertNotNull(thrown.getMessage());
    }

    // Window functions increment 1.

    @Test
    void windowFunction_rankingWithPartitionAndOrderBy_parsesIntoWindowFunctions() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a, RANK() OVER (PARTITION BY dept ORDER BY salary DESC) AS r FROM t");

        assertEquals(List.of("a"), query.columns());
        assertEquals(1, query.windowFunctions().size());
        WindowFunctionSpec spec = query.windowFunctions().get(0);
        assertEquals(WindowFunction.RANK, spec.function());
        assertNull(spec.column());
        assertEquals(List.of("dept"), spec.partitionBy());
        assertEquals(List.of(new SortKey("salary", false)), spec.orderBy());
        assertEquals("r", spec.outputName());
    }

    @Test
    void windowFunction_aggregateWindowWithColumnArgument_parsesIntoWindowFunctions() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a, SUM(amount) OVER (PARTITION BY dept) AS total FROM t");

        WindowFunctionSpec spec = query.windowFunctions().get(0);
        assertEquals(WindowFunction.SUM, spec.function());
        assertEquals("amount", spec.column());
        assertEquals(List.of("dept"), spec.partitionBy());
        assertEquals(List.of(), spec.orderBy());
        assertEquals("total", spec.outputName());
    }

    @Test
    void windowFunction_noPartitionBy_parsesAsEmptyPartitionList() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT a, RANK() OVER (ORDER BY salary) AS r FROM t");

        assertEquals(List.of(), query.windowFunctions().get(0).partitionBy());
    }

    @Test
    void windowFunction_multipleInOneSelect_bothParsed() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT a, ROW_NUMBER() OVER (ORDER BY x) AS rn, SUM(amount) OVER (PARTITION BY dept) AS total FROM t");

        assertEquals(2, query.windowFunctions().size());
        assertEquals(WindowFunction.ROW_NUMBER, query.windowFunctions().get(0).function());
        assertEquals(WindowFunction.SUM, query.windowFunctions().get(1).function());
    }

    @Test
    void windowFunction_rankingWithoutOrderBy_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a, RANK() OVER (PARTITION BY dept) AS r FROM t"));
        assertTrue(thrown.getMessage().contains("ORDER BY"), thrown.getMessage());
    }

    @Test
    void windowFunction_rankingWithArgument_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a, ROW_NUMBER(amount) OVER (ORDER BY x) AS rn FROM t"));
        assertTrue(thrown.getMessage().contains("argument"), thrown.getMessage());
    }

    @Test
    void windowFunction_explicitFrameClause_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a, SUM(amount) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total FROM t"));
        assertTrue(thrown.getMessage().contains("frame"), thrown.getMessage());
    }

    @Test
    void windowFunction_namedWindowReference_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a, SUM(amount) OVER w AS total FROM t WINDOW w AS (PARTITION BY dept)"));
        assertTrue(thrown.getMessage().contains("named window"), thrown.getMessage());
    }

    @Test
    void windowFunction_unsupportedFunctionName_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a, LAG(amount) OVER (ORDER BY x) AS lagged FROM t"));
        assertTrue(thrown.getMessage().contains("Unsupported window function"), thrown.getMessage());
    }

    @Test
    void windowFunction_withoutAlias_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate("SELECT a, RANK() OVER (ORDER BY x) FROM t"));
        assertTrue(thrown.getMessage().contains("alias"), thrown.getMessage());
    }

    @Test
    void windowFunction_combinedWithGroupBy_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT dept, RANK() OVER (ORDER BY x) AS r FROM t GROUP BY dept"));
        assertTrue(thrown.getMessage().contains("GROUP BY"), thrown.getMessage());
    }

    @Test
    void windowFunction_combinedWithComputedColumn_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a + 1 AS x, RANK() OVER (ORDER BY a) AS r FROM t"));
        assertTrue(thrown.getMessage().contains("computed"), thrown.getMessage());
    }

    @Test
    void windowFunction_inJoin_rejectedWithClearError() {
        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
                () -> SqlQueryTranslator.translate(
                        "SELECT a.x, RANK() OVER (ORDER BY a.x) AS r FROM orders a JOIN customers b ON a.customer_id = b.id"));
        assertTrue(thrown.getMessage().contains("JOIN"), thrown.getMessage());
    }
}
