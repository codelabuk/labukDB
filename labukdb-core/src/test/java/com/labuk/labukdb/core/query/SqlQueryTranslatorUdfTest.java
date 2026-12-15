package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.ComputedExpr;
import com.labuk.labukdb.core.execution.UdfRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code UdfRegistry}-backed computed SELECT expressions (status-table
 * #52) -- parsing/translation side. See {@link UdfRegistry}'s own javadoc
 * for the registration contract and scope boundaries (computed SELECT
 * expressions only, no WHERE support).
 */
class SqlQueryTranslatorUdfTest {

    @BeforeEach
    void registerTestUdfs() {
        UdfRegistry.register("double_it", 1, args -> args[0] * 2);
        UdfRegistry.register("add_two", 2, args -> args[0] + args[1]);
    }

    @AfterEach
    void clearUdfs() {
        UdfRegistry.clear();
    }

    @Test
    void bareUdfCall_translatesToFunctionCall() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT double_it(amount) AS x FROM orders");
        assertEquals(List.of(), query.columns());
        assertEquals(1, query.computedColumns().size());
        ComputedColumnSpec_assertFunctionCall(query, "DOUBLE_IT", List.of(new ComputedExpr.ColumnRef("amount")));
    }

    @Test
    void udfCall_nestedInsideArithmetic_translatesCorrectly() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT double_it(amount) + 1 AS x FROM orders");
        ComputedExpr expr = query.computedColumns().get(0).expr();
        assertInstanceOf(ComputedExpr.BinaryOp.class, expr);
        ComputedExpr.BinaryOp binary = (ComputedExpr.BinaryOp) expr;
        assertInstanceOf(ComputedExpr.FunctionCall.class, binary.left());
    }

    @Test
    void nestedUdfCalls_translateCorrectly() {
        SqlQuery query = SqlQueryTranslator.translate("SELECT add_two(double_it(amount), tax) AS x FROM orders");
        ComputedExpr expr = query.computedColumns().get(0).expr();
        ComputedExpr.FunctionCall call = (ComputedExpr.FunctionCall) expr;
        assertEquals("ADD_TWO", call.name());
        assertInstanceOf(ComputedExpr.FunctionCall.class, call.args().get(0));
        assertEquals(new ComputedExpr.ColumnRef("tax"), call.args().get(1));
    }

    @Test
    void unregisteredFunction_atTopLevel_fallsBackToUnsupportedAggregateErrorMentioningUdfRegistration() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT not_a_real_function(amount) AS x FROM orders"));
        assertTrue(e.getMessage().contains("Unsupported aggregate function"), e.getMessage());
        assertTrue(e.getMessage().contains("UdfRegistry"), e.getMessage());
    }

    @Test
    void unregisteredFunction_nestedInsideArithmetic_rejectedWithClearUnknownFunctionError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT not_a_real_function(amount) + 1 AS x FROM orders"));
        assertTrue(e.getMessage().contains("Unknown function"), e.getMessage());
    }

    @Test
    void wrongArity_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT double_it(amount, tax) AS x FROM orders"));
        assertTrue(e.getMessage().contains("expects 1 argument"), e.getMessage());
    }

    @Test
    void missingAlias_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT double_it(amount) FROM orders"));
        assertTrue(e.getMessage().contains("requires an alias"), e.getMessage());
    }

    @Test
    void udfCombinedWithGroupBy_rejectedWithClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT double_it(amount) AS x FROM orders GROUP BY amount"));
        assertTrue(e.getMessage().contains("computed SELECT expression combined with GROUP BY"), e.getMessage());
    }

    @Test
    void udfCall_inJoinQuery_qualifiesColumnReferences() {
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT double_it(a.amount) AS x FROM orders a JOIN customers b ON a.customer_id = b.id");
        ComputedExpr.FunctionCall call = (ComputedExpr.FunctionCall) query.computedColumns().get(0).expr();
        assertEquals(new ComputedExpr.ColumnRef("a.amount"), call.args().get(0));
    }

    @Test
    void udfCall_insideWhere_fallsThroughToExistingUnsupportedWhereError() {
        assertThrows(IllegalArgumentException.class, () -> SqlQueryTranslator.translate(
                "SELECT amount FROM orders WHERE double_it(amount) > 10"));
    }

    private void ComputedColumnSpec_assertFunctionCall(SqlQuery query, String expectedName, List<ComputedExpr> expectedArgs) {
        ComputedExpr expr = query.computedColumns().get(0).expr();
        assertInstanceOf(ComputedExpr.FunctionCall.class, expr);
        ComputedExpr.FunctionCall call = (ComputedExpr.FunctionCall) expr;
        assertEquals(expectedName, call.name());
        assertEquals(expectedArgs, call.args());
    }
}
