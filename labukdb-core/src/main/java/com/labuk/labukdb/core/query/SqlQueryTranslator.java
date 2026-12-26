package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.AggregateFunction;
import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.ArithmeticOp;
import com.labuk.labukdb.core.execution.ComputedColumnSpec;
import com.labuk.labukdb.core.execution.ComputedExpr;
import com.labuk.labukdb.core.execution.GroupingSpec;
import com.labuk.labukdb.core.execution.JoinType;
import com.labuk.labukdb.core.execution.SortKey;
import com.labuk.labukdb.core.execution.UdfRegistry;
import com.labuk.labukdb.core.execution.WindowFunction;
import com.labuk.labukdb.core.execution.WindowFunctionSpec;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NotExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.ComparisonOperator;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.GreaterThan;
import net.sf.jsqlparser.expression.operators.relational.GreaterThanEquals;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.MinorThan;
import net.sf.jsqlparser.expression.operators.relational.MinorThanEquals;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.GroupByElement;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.LateralSubSelect;
import net.sf.jsqlparser.statement.select.OrderByElement;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectItem;
import net.sf.jsqlparser.statement.select.SetOperation;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.UnionOp;
import net.sf.jsqlparser.statement.select.WithItem;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * SQL {@code SELECT} text → the exact {@link Predicate}/{@link AggregateSpec}/
 * {@link SortKey} structures the engine already executes correctly (see
 * {@link SqlQuery}'s own javadoc). Built on {@code jsqlparser} — a real
 * SQL grammar is a well-understood, solved problem this project gains
 * nothing from re-deriving, unlike the Delta/Parquet/pruning/execution
 * mechanics the rest of the engine is deliberately built from scratch to
 * understand.
 *
 * <b>Subset supported, stated plainly:</b> {@code [WITH RECURSIVE
 * <alias> AS (<anchor> UNION ALL <recursive>)] SELECT <col> |
 * <AGGFUNC>(<col>) AS <alias> | <arithmetic/UDF expr> AS <alias> |
 * <window function> OVER (...) AS <alias> FROM <table> | (<SELECT ...>)
 * AS <alias> [, LATERAL (<SELECT ...>) AS <alias> | CROSS JOIN LATERAL
 * (...) | LEFT JOIN LATERAL (...) ON true] [JOIN <table> ON <col> <op>
 * <col> [AND ...]] [WHERE <predicate>] [GROUP BY <col>,... | GROUPING
 * SETS(...) | CUBE(...) | ROLLUP(...)] [ORDER BY <col> [ASC|DESC],...]
 * [LIMIT <n>] [UNION | UNION ALL <another SELECT ...>]}. Predicate:
 * {@code =}/{@code !=}/{@code <}/{@code <=}/{@code >}/{@code >=},
 * {@code AND}/{@code OR}, {@code IN (...)}, {@code LIKE} — exactly
 * {@link Predicate}'s own capability, no more (it deliberately has no
 * generic {@code NOT}, see its javadoc). Aggregate functions:
 * {@code COUNT}/{@code SUM}/{@code AVG}/{@code MIN}/{@code MAX} —
 * exactly {@link AggregateFunction}'s set; an aggregate {@code SELECT}
 * item requires an alias. Every piece above this grammar sketch beyond
 * a single-table {@code SELECT}/{@code WHERE}/{@code GROUP
 * BY}/{@code ORDER BY}/{@code LIMIT} is a later, independently added
 * increment, each covered in its own paragraph below or pointed at from
 * one — not a separate, bolted-on code path, just this same grammar
 * extended one piece at a time.
 *
 * <b>Rejected with a clear error, not silently mishandled:</b>
 * {@code NOT}/{@code NOT LIKE} ({@link Predicate} has no generic
 * negation outside {@code NOT IN}/{@code NOT EXISTS}'s own dedicated
 * handling below), {@code IS NULL}, {@code CROSS}/{@code NATURAL}/
 * {@code SEMI} joins, a {@code JOIN ... ON} with no equality comparison
 * at all (see the non-equi paragraph below), a user-defined function
 * call inside {@code WHERE} (only a {@code SELECT} expression may call
 * one — {@link Predicate} has no function-call concept), and
 * {@code COUNT(*)} — matches {@code AggregateOperator}'s existing,
 * pre-existing {@code COUNT(column)}-only semantics (counts non-null
 * values of a named column), not a new limitation introduced here.
 *
 * <b>{@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP}:</b> {@code
 * GROUP BY}'s richer forms for subtotal rows, resolved by {@link
 * #extractGroupingSets} (that method's own javadoc has the exact
 * expansion rules) into the same {@code List<List<String>>} shape
 * {@code AggregateOperator} already executes one grouping set at a
 * time; {@code GROUPING(col)}/{@code GROUPING_ID(col1, ...)} read back
 * which columns were actually grouped versus rolled up into a given
 * output row. Works with a plain query or a {@code JOIN}; rejected
 * inside a derived table's outer query or a scalar subquery (seeing a
 * single flattened value there, not several grouping-set rows, would be
 * ambiguous).
 *
 * <b>Window functions</b> ({@code ROW_NUMBER}/{@code RANK}/{@code
 * DENSE_RANK}, and {@code SUM}/{@code COUNT}/{@code AVG}/{@code MIN}/
 * {@code MAX} used as a window function instead of a {@code GROUP BY}
 * aggregate): see {@link #toWindowFunctionSpec} and {@code
 * execution.WindowFunctionOperator}'s own javadoc for the exact
 * {@code OVER (PARTITION BY ... ORDER BY ...)} grammar and running-vs-
 * whole-partition semantics. Every input row survives (unlike {@code
 * GROUP BY}, which collapses rows); can't combine with an aggregate,
 * a computed {@code SELECT} expression, or {@code GROUP BY} in the same
 * query, and single-table queries only for now.
 *
 * <b>User-defined functions:</b> see {@link UdfRegistry}'s own javadoc
 * for registration and scope — in short, a plain-{@code double}
 * scalar function the embedding Java program registers by name before a
 * query runs, callable inside a computed {@code SELECT} expression
 * (composed freely with arithmetic and other calls, nested calls
 * included) and nowhere else yet.
 *
 * <b>A derived table in {@code FROM} ({@code FROM (SELECT ...) AS t}):</b>
 * see {@link #translateDerivedTable}'s own javadoc for the exact scope
 * — the inner query reuses this same single-query translation
 * (so most things a top-level query can do, it can do too), but a
 * derived table can't itself be combined with a {@code JOIN}, another
 * subquery, or {@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP} on the
 * outer query wrapped around it.
 *
 * <b>Lateral joins</b> ({@code FROM a, LATERAL (SELECT ...) AS b}, or
 * {@code CROSS JOIN LATERAL (...)}, or {@code LEFT JOIN LATERAL (...)
 * ON true}): see {@link #translateLateralJoin}'s own javadoc for the
 * exact scope — exactly one lateral step, no other explicit {@code
 * JOIN} alongside it, the lateral subquery itself a single plain table
 * correlated back to the outer row by at least one {@code inner.col =
 * outer.col} condition in its own {@code WHERE}.
 *
 * <b>{@code WITH RECURSIVE}</b> ({@code WITH RECURSIVE alias AS (anchor
 * UNION ALL recursive) SELECT ... FROM alias}): see {@link
 * #translateRecursiveCte} and {@link SqlQuery.RecursiveCte}'s own
 * javadoc — scoped to hierarchy/graph-style traversal, not
 * general-purpose recursion: the anchor must be a plain real table (no
 * {@code JOIN}/{@code GROUP BY}/window function/computed expression),
 * the recursive branch must be exactly one equi-{@code JOIN} between a
 * real table and the CTE's own name on one side only, iterated to a
 * fixed point with a 10,000-iteration safety cap. The classic
 * no-{@code JOIN}, {@code n + 1}-style counting idiom is out of scope —
 * nothing to join against means nothing to make that shape advance.
 *
 * <b>Cost-based join reordering:</b> a separate, later step —
 * {@code core.logical.JoinOrderPlanner} (status-table #54) — reorders a
 * chain of three or more plain {@code INNER} steps (real row-count-else-
 * byte-size estimates, cheapest table first) <em>after</em> this class
 * has already produced the {@link SqlQuery}; this translator itself
 * always preserves SQL-text join order. Any {@code LEFT}/{@code
 * RIGHT}/{@code FULL}/{@code SEMI}/{@code ANTI}/{@code NOT_IN} step
 * anywhere in the chain disables reordering for the whole query, since
 * reordering those (unlike a chain of {@code INNER} joins) can change
 * the result.
 *
 * <b>Scalar subqueries, SQL engine Phase 4 increment 2:</b> {@code WHERE
 * x OP (SELECT ...)} is parsed into a {@link SqlQuery.ScalarSubquery} —
 * see {@link #buildScalarSubquery} — but this translator never *runs*
 * one; it has no {@code TableFormat}/{@code TableLocation} access.
 * {@code core.cli.QueryCommand.resolveScalarSubqueries} does that, once,
 * before the outer plan is built, substituting the single resulting
 * value into an ordinary {@code Predicate.Comparison}. The subquery
 * itself is translated by recursing straight back into {@link
 * #translateStatement} — the exact same logic a top-level query uses,
 * so a group-by-less aggregate (<code>(SELECT MAX(y) FROM b)</code>)
 * works for free, with zero extra validation here. Correlation to the
 * outer query is rejected as a side effect of that reuse: the inner
 * translation has no awareness of outer aliases at all, so a column
 * that doesn't belong to the subquery's own table hits the same
 * "doesn't match any known table" error every other path already
 * throws. A scalar subquery nested inside an {@code OR} isn't detected
 * by {@link #extractSubqueryConditions} (same {@code AND}-only scope
 * every subquery form in this class shares) and falls through to
 * {@link #literal}'s own dedicated rejection instead — still a clear
 * error, just a narrower one than the top-level case gets.
 *
 * <b>{@code IN}/{@code NOT IN}/{@code EXISTS}/{@code NOT EXISTS}
 * subqueries, SQL engine Phase 4 increment 1:</b> decorrelated into an
 * ordinary {@code JoinType.SEMI}/{@code ANTI}/{@code NOT_IN} step
 * appended after every explicit {@code JOIN} — see {@link
 * #extractSubqueryConditions}, {@link #buildInSubqueryStep}, {@link
 * #buildExistsSubqueryStep}. The subquery itself must be a single plain
 * table (no {@code JOIN}, {@code GROUP BY}, {@code ORDER BY}, or
 * {@code LIMIT} inside it, no further nested {@code IN}/{@code EXISTS}
 * — a scalar subquery inside its own filter *is* supported, see {@link
 * #splitSubqueryWhere}); correlation to an outer table must be a plain
 * {@code AND}-combined {@code inner.col = outer.col} equality, same
 * shape discipline a real {@code JOIN ... ON} already enforces — a
 * non-equality correlation, or one inside an {@code OR}, falls through
 * to this class's ordinary (generic) rejection. A key-less, wholly
 * uncorrelated {@code EXISTS}/{@code NOT EXISTS} (no shared column with
 * any outer table at all) is rejected with a clear error — {@code
 * HashJoinOperator} always needs at least one key; {@code IN}/
 * {@code NOT IN} never hit this, since the {@code IN} comparison's own
 * column match is always itself a key. Once any such subquery (or an
 * explicit {@code JOIN}) is present, every column anywhere in the query
 * must be table-qualified, same as a real multi-table join already
 * requires — a deliberate consistency choice, not a new restriction
 * specific to subqueries. {@code NOT IN (SELECT ...)} correctly
 * replicates standard SQL's NULL-poisoning rule (a {@code NULL} in the
 * subquery's result column makes the whole {@code NOT IN} unknown —
 * excluded, not included — for every outer row that matches nothing
 * else) via the dedicated {@code JoinType.NOT_IN} — see that enum's own
 * javadoc and {@code HashJoinOperator}'s for exactly where this is
 * checked.
 *
 * <b>{@code JOIN}, SQL engine Phase 3 — {@code INNER}/{@code LEFT}/
 * {@code RIGHT}/{@code FULL}, any number of tables:</b> {@code ON} must
 * be one or more {@code AND}-combined column-to-column comparisons
 * relating the step's new table to some already-joined one; every column
 * referenced anywhere ({@code SELECT}/{@code WHERE}/{@code ON}/
 * {@code GROUP BY}/{@code ORDER BY}/an aggregate's column argument) must
 * be table-qualified. {@code GROUP BY}/aggregates/{@code ORDER BY}/
 * {@code LIMIT} combined with a join run exactly like the single-table
 * path — {@code AggregateOperator}/{@code SortLimitOperator} on the
 * join's combined output, unchanged. Still no {@code CROSS}/
 * {@code NATURAL}/{@code SEMI} joins. This translator itself always
 * preserves SQL-text join order — cost-based reordering of a pure
 * {@code INNER} chain happens as a separate, later step against the
 * {@link SqlQuery} this class produces (see the "Cost-based join
 * reordering" paragraph above), and build/probe *side* selection within
 * an already-fixed {@code INNER} step is a separate, already-implemented
 * thing too (see {@code HashJoinOperator}).
 * <p>
 * <b>Non-equi {@code ON} conditions (SQL engine Phase 3, non-equi
 * increment):</b> {@code ON} may AND-combine any mix of {@code =} and
 * {@code !=}/{@code <}/{@code <=}/{@code >}/{@code >=} column-to-column
 * comparisons — see {@link #splitOnClause}. At least one {@code =}
 * (equi) comparison is still required in every step's {@code ON}: a
 * purely non-equi {@code ON} (e.g. {@code ON a.lo < b.hi} alone, no
 * equi key at all) is rejected with a clear error, since {@code
 * HashJoinOperator} always needs a hash key to build its index from —
 * it has no nested-loop join algorithm to fall back to. A non-equi
 * condition is evaluated against each equi-matched candidate pair by
 * {@code HashJoinOperator} itself (see that class's own javadoc), never
 * pushed into file-stats pruning.
 * <p>
 * {@code WHERE} must be per-table-splittable — each top-level {@code
 * AND}-ed condition must reference columns from exactly one joined
 * table; a condition spanning multiple tables belongs in {@code JOIN
 * ... ON}, not {@code WHERE} (rejected with a clear error: evaluating a
 * cross-table {@code WHERE} condition after the join would need a
 * "{@code Predicate} against an already-decoded Arrow row" evaluator
 * that doesn't exist yet). A condition on a single table is also
 * rejected, separately, if that table can't be safely pre-filtered
 * before its own join — see {@link SqlQuery.JoinStep}'s javadoc and
 * {@link #classifyPredicateSafety}: the non-preserved side of a
 * {@code LEFT}/{@code RIGHT} join, or either side of a {@code FULL}
 * join, would silently change which rows get null-padded if filtered
 * first. This is a deliberate, named scope boundary, not a silent gap —
 * the fix (evaluating such a predicate after the join, against the
 * null-padded result) is deferred, not attempted incorrectly.
 *
 * <b>{@code IN} must be parenthesized when combined with {@code AND}/
 * {@code OR}:</b> confirmed against a real parse, {@code jsqlparser}'s
 * grammar lets a bare {@code col IN (...)} greedily consume a trailing
 * {@code OR}/{@code AND} as part of its own right-hand expression instead
 * of binding tighter than {@code OR} as standard SQL precedence would —
 * e.g. {@code level IN ('a') OR x LIKE 'b'} does not parse the way it
 * reads. This is rejected with a specific error naming the fix (wrap the
 * {@code IN} predicate in parentheses) rather than silently misinterpreted.
 *
 * <b>{@code UNION}/{@code UNION ALL}:</b> {@link #translate(String)} itself
 * still rejects it, unchanged -- {@link #translateAny} is the dedicated
 * UNION-aware entry point ({@code core.cli.QueryCommand} is its only
 * caller), returning a {@link SqlStatement} rather than a bare
 * {@link SqlQuery}. Each branch is translated independently via {@link
 * #translateStatement} -- the exact same single-query validation a
 * top-level {@code SELECT} gets, so a branch may itself be a join, have
 * its own {@code WHERE}/{@code GROUP BY}/aggregates/{@code ORDER BY}/
 * {@code LIMIT}, or its own scalar/{@code IN}/{@code EXISTS} subqueries,
 * all for free, with zero new validation here. Every operation in the
 * chain must be the same kind -- all {@code UNION}, or all
 * {@code UNION ALL}, not mixed -- and must be {@code UNION} specifically,
 * not {@code INTERSECT}/{@code EXCEPT} (jsqlparser parses all four into
 * the identical {@code SetOperationList} shape, so these are rejected
 * explicitly, not silently misinterpreted as {@code UNION}). An
 * {@code ORDER BY} trailing the whole chain (applying to the combined
 * result, outside any one branch's own parentheses) is rejected too --
 * a named boundary, not attempted incorrectly; a per-branch
 * {@code ORDER BY}/{@code LIMIT} inside one branch's own parentheses is
 * unaffected, since that's just an ordinary part of that branch's own
 * {@link SqlQuery}.
 */
public final class SqlQueryTranslator {

    private SqlQueryTranslator() {
    }

    public static SqlQuery translate(String sql) {
        Statement statement = parse(sql);
        if (!(statement instanceof PlainSelect plainSelect)) {
            throw new IllegalArgumentException(
                    "Only a plain SELECT statement is supported (no UNION, INSERT, UPDATE, etc.): " + sql);
        }
        return translateStatement(plainSelect);
    }

    /** UNION-aware counterpart of {@link #translate(String)} -- see this class's own javadoc. */
    public static SqlStatement translateAny(String sql) {
        Statement statement = parse(sql);
        if (statement instanceof SetOperationList setOps) {
            return translateUnion(setOps, sql);
        }
        if (!(statement instanceof PlainSelect plainSelect)) {
            throw new IllegalArgumentException(
                    "Only a plain SELECT statement, or SELECTs combined with UNION/UNION ALL, is supported: " + sql);
        }
        return new SqlStatement.Single(translateStatement(plainSelect));
    }

    private static Statement parse(String sql) {
        try {
            return CCJSqlParserUtil.parse(sql);
        } catch (JSQLParserException e) {
            throw new IllegalArgumentException("Could not parse SQL: " + e.getMessage(), e);
        }
    }

    private static SqlStatement.Union translateUnion(SetOperationList setOps, String sql) {
        if (!emptyOrNull(setOps.getOrderByElements())) {
            throw new IllegalArgumentException("ORDER BY on the combined result of a UNION is not supported yet "
                    + "(a per-branch ORDER BY inside its own SELECT is fine): " + sql);
        }

        Boolean all = null;
        for (SetOperation op : setOps.getOperations()) {
            if (!(op instanceof UnionOp unionOp)) {
                throw new IllegalArgumentException("Only UNION/UNION ALL is supported (no INTERSECT/EXCEPT): " + sql);
            }
            if (all == null) {
                all = unionOp.isAll();
            } else if (all != unionOp.isAll()) {
                throw new IllegalArgumentException(
                        "A single UNION chain must be all UNION or all UNION ALL, not a mix: " + sql);
            }
        }

        List<SqlQuery> branches = new ArrayList<>();
        for (Select select : setOps.getSelects()) {
            branches.add(translateStatement(unionBranch(select, sql)));
        }
        return new SqlStatement.Union(branches, all != null && all);
    }

    /** Unwraps one UNION branch's {@code Select} into its {@code PlainSelect} -- a branch may or may not be its own {@code ParenthesedSelect}, confirmed via a real parse. */
    private static PlainSelect unionBranch(Select select, String sql) {
        if (select instanceof PlainSelect plain) {
            return plain;
        }
        if (select instanceof ParenthesedSelect parenthesed) {
            try {
                return parenthesed.getPlainSelect();
            } catch (ClassCastException e) {
                throw new IllegalArgumentException("Each UNION branch must be a plain SELECT, not a nested UNION: " + sql);
            }
        }
        throw new IllegalArgumentException("Each UNION branch must be a plain SELECT: " + sql);
    }

    /**
     * The body {@link #translate} always ran, extracted so a scalar
     * subquery's own already-parsed {@code PlainSelect} (see {@link
     * #buildScalarSubquery}) can be translated by recursing straight back
     * into this same logic — the exact same validation a top-level query
     * gets, zero new code — instead of re-serializing it to text and
     * re-parsing.
     */
    private static SqlQuery translateStatement(PlainSelect plainSelect) {
        List<WithItem<?>> withItems = plainSelect.getWithItemsList();
        if (withItems != null && !withItems.isEmpty()) {
            return translateRecursiveCte(plainSelect, withItems);
        }

        FromItem fromItem = plainSelect.getFromItem();
        if (fromItem instanceof ParenthesedSelect derivedTable) {
            return translateDerivedTable(plainSelect, derivedTable);
        }
        if (!(fromItem instanceof Table table)) {
            throw new IllegalArgumentException("FROM must be a plain table reference, not a subquery: " + fromItem);
        }

        List<Join> joins = plainSelect.getJoins();
        boolean hasExplicitJoins = joins != null && !joins.isEmpty();
        // LATERAL (SQL engine increment): detected before the general JOIN
        // path below, since it's a genuinely different execution shape (see
        // SqlQuery.LateralJoin's own javadoc) -- scoped to exactly one
        // lateral step, with no other explicit JOIN alongside it.
        if (hasExplicitJoins) {
            long lateralCount = joins.stream().filter(j -> j.getRightItem() instanceof LateralSubSelect).count();
            if (lateralCount > 0) {
                if (joins.size() > 1 || lateralCount > 1) {
                    throw new IllegalArgumentException(
                            "LATERAL combined with another JOIN in the same query is not supported yet: " + plainSelect);
                }
                return translateLateralJoin(plainSelect, table, joins.get(0));
            }
        }
        // A WHERE-clause IN/EXISTS/NOT IN/NOT EXISTS subquery decorrelates
        // into a SEMI/ANTI join step even when there's no explicit JOIN
        // keyword at all -- route it through the same join-shaped path,
        // with an empty explicit-joins list, rather than duplicating that
        // path's alias/qualification machinery here.
        boolean hasSubqueryCondition = plainSelect.getWhere() != null && containsSubqueryCondition(plainSelect.getWhere());
        if (hasExplicitJoins || hasSubqueryCondition) {
            return translateJoin(plainSelect, table, hasExplicitJoins ? joins : List.of());
        }

        FlatQueryShape shape = buildFlatShape(plainSelect);
        // When aggregating, "columns" isn't a separate projection concept --
        // the output is groupByColumns ++ aggregate outputs (AggregateOperator's
        // own shape); plain SELECT items collected above are not otherwise used.
        boolean isAggregating = !(shape.groupByColumns().isEmpty() && shape.aggregates().isEmpty());
        List<String> effectiveColumns = isAggregating ? List.of() : shape.columns();
        List<String> effectiveColumnAliases = isAggregating ? List.of() : shape.columnAliases();

        return new SqlQuery(table.getName(), null, effectiveColumns, shape.predicate(), shape.groupByColumns(),
                shape.aggregates(), shape.orderBy(), shape.limit(), shape.offset(), List.of(), List.of(), null,
                shape.computedColumns(), shape.windowFunctions(), shape.groupingSets(), shape.groupingFunctions(),
                null, null, shape.distinct(), shape.having(), effectiveColumnAliases);
    }

    /**
     * {@code FROM (SELECT ...) AS alias}. The derived table's own inner
     * query is translated independently via {@link #translateStatement} --
     * the exact same single-query validation a top-level {@code SELECT}
     * gets, so it may itself have a {@code JOIN}, its own {@code WHERE}/
     * {@code GROUP BY}/aggregates/{@code ORDER BY}/{@code LIMIT}, or its
     * own subqueries, all for free, zero new validation here. The outer
     * query's own shape (columns/predicate/groupBy/aggregates/orderBy/limit)
     * is built by the exact same {@link #buildFlatShape} the plain,
     * non-join path above uses -- bare, unqualified column names, since a
     * derived table is always the only thing in scope here (see the scope
     * boundary below). {@code core.cli.QueryCommand} resolves {@code
     * derivedFrom} first (the exact same machinery a {@code UNION} branch
     * already gets), then applies this outer shape on top.
     *
     * <b>Scope, stated plainly:</b> a derived table combined with an
     * explicit {@code JOIN} (on either side — jsqlparser accepts
     * {@code (SELECT ...) a JOIN b ON ...} as a valid parse, confirmed via
     * a real parse) or with an outer {@code IN}/{@code EXISTS}/scalar
     * subquery condition is rejected with a clear error, not attempted:
     * {@code QueryCommand} would need to materialize the derived table
     * AND resolve a real table's files, then join one already-in-memory
     * side against one file-backed side -- a shape nothing here wires up
     * yet. An alias is required ({@code FROM (SELECT ...)} with no
     * {@code AS alias} parses, confirmed via a real parse, but is
     * rejected here) -- real SQL requires one too.
     */
    private static SqlQuery translateDerivedTable(PlainSelect outer, ParenthesedSelect derivedTable) {
        if (derivedTable.getAlias() == null) {
            throw new IllegalArgumentException(
                    "A derived table in FROM requires an alias, e.g. FROM (SELECT ...) AS t: " + outer);
        }
        List<Join> joins = outer.getJoins();
        if (joins != null && !joins.isEmpty()) {
            throw new IllegalArgumentException("A derived table in FROM combined with JOIN is not supported yet: " + outer);
        }
        if (outer.getWhere() != null && containsSubqueryCondition(outer.getWhere())) {
            throw new IllegalArgumentException("A derived table in FROM combined with an IN/EXISTS/scalar "
                    + "subquery in the outer WHERE is not supported yet: " + outer);
        }

        PlainSelect innerPlainSelect;
        try {
            innerPlainSelect = derivedTable.getPlainSelect();
        } catch (ClassCastException e) {
            throw new IllegalArgumentException("A derived table in FROM must be a plain SELECT, not UNION/etc.: " + outer);
        }
        SqlQuery innerQuery = translateStatement(innerPlainSelect);

        FlatQueryShape shape = buildFlatShape(outer);
        if (!shape.groupingSets().isEmpty()) {
            throw new IllegalArgumentException("GROUPING SETS/CUBE/ROLLUP on a derived table's outer query "
                    + "is not supported yet: " + outer);
        }
        if (shape.distinct()) {
            throw new IllegalArgumentException("DISTINCT on a derived table's outer query is not supported yet: " + outer);
        }
        if (shape.having() != null) {
            throw new IllegalArgumentException("HAVING on a derived table's outer query is not supported yet: " + outer);
        }
        boolean isAggregating = !(shape.groupByColumns().isEmpty() && shape.aggregates().isEmpty());
        List<String> effectiveColumns = isAggregating ? List.of() : shape.columns();
        List<String> effectiveColumnAliases = isAggregating ? List.of() : shape.columnAliases();

        return new SqlQuery(null, derivedTable.getAlias().getName(), effectiveColumns, shape.predicate(),
                shape.groupByColumns(), shape.aggregates(), shape.orderBy(), shape.limit(), shape.offset(), List.of(),
                List.of(), innerQuery, shape.computedColumns(), shape.windowFunctions(), List.of(), List.of(), null,
                null, false, null, effectiveColumnAliases);
    }

    /**
     * {@code FROM base, LATERAL (SELECT ...) AS alias} / {@code CROSS JOIN
     * LATERAL (...)} / {@code LEFT JOIN LATERAL (...) ON true} -- see
     * {@link SqlQuery.LateralJoin}'s own javadoc for the execution side.
     *
     * <b>Scope, stated plainly:</b>
     * <ul>
     *   <li>Exactly one lateral step, immediately following the base
     *       table -- {@link #translateStatement} never calls this method
     *       when more than one {@code Join} is present.</li>
     *   <li>The lateral subquery itself: a plain, single-table {@code
     *       SELECT <bare columns> FROM <table> [alias] [WHERE ...]
     *       [ORDER BY ...] [LIMIT n]} -- no {@code JOIN}, {@code GROUP
     *       BY}, aggregate, computed expression, or window function
     *       inside it.</li>
     *   <li>Its {@code WHERE} must contain at least one top-level {@code
     *       AND}-combined {@code inner.col = outer.col} equality (same
     *       rule {@code EXISTS} already enforces), found via {@link
     *       #splitSubqueryWhere}, reused unchanged.</li>
     *   <li>Only the comma-join form, {@code CROSS JOIN LATERAL}, and
     *       {@code LEFT JOIN LATERAL ... ON <anything>} are accepted --
     *       the {@code ON} expression itself is never evaluated;
     *       correlation must live entirely inside the subquery's own
     *       {@code WHERE} (matching the common {@code ON true} idiom).</li>
     *   <li>The outer query's own {@code WHERE} may only reference the
     *       outer table's alias (a conjunct naming the lateral alias is
     *       rejected -- move it inside the lateral subquery's own {@code
     *       WHERE} instead); {@code GROUP BY}/aggregates/computed
     *       expressions/window functions combined with a lateral join
     *       are all rejected too. The outer query's own {@code ORDER BY}/
     *       {@code LIMIT} (applied after the full lateral expansion) are
     *       allowed.</li>
     * </ul>
     */
    private static SqlQuery translateLateralJoin(PlainSelect outer, Table baseTable, Join lateralJoinNode) {
        if (!(lateralJoinNode.getRightItem() instanceof LateralSubSelect lateral)) {
            throw new IllegalArgumentException("Expected a LATERAL subquery: " + lateralJoinNode);
        }
        if (!lateralJoinNode.isSimple() && !lateralJoinNode.isCross() && !lateralJoinNode.isLeft()) {
            throw new IllegalArgumentException("LATERAL join type is not supported yet -- use the comma-join "
                    + "form, CROSS JOIN LATERAL, or LEFT JOIN LATERAL ... ON true: " + lateralJoinNode);
        }
        if (lateral.getAlias() == null) {
            throw new IllegalArgumentException(
                    "A LATERAL subquery requires an alias, e.g. LATERAL (SELECT ...) AS t: " + lateralJoinNode);
        }
        boolean preserveOuterRows = lateralJoinNode.isLeft();

        PlainSelect inner;
        try {
            inner = lateral.getPlainSelect();
        } catch (ClassCastException e) {
            throw new IllegalArgumentException("A LATERAL subquery must be a plain SELECT, not UNION/etc.: " + lateralJoinNode);
        }
        if (inner.getJoins() != null && !inner.getJoins().isEmpty()) {
            throw new IllegalArgumentException("A LATERAL subquery with its own JOIN is not supported yet: " + lateralJoinNode);
        }
        if (!(inner.getFromItem() instanceof Table innerTable)) {
            throw new IllegalArgumentException(
                    "A LATERAL subquery's FROM must be a plain table, not a nested subquery: " + lateralJoinNode);
        }
        if (inner.getGroupBy() != null) {
            throw new IllegalArgumentException("A LATERAL subquery with GROUP BY is not supported yet: " + lateralJoinNode);
        }
        if (inner.getDistinct() != null) {
            throw new IllegalArgumentException("DISTINCT inside a LATERAL subquery is not supported yet: " + lateralJoinNode);
        }
        if (inner.getHaving() != null) {
            throw new IllegalArgumentException("HAVING inside a LATERAL subquery is not supported yet: " + lateralJoinNode);
        }

        String outerAlias = aliasOrName(baseTable);
        String innerAlias = lateral.getAlias().getName();
        if (outerAlias.equals(innerAlias)) {
            throw new IllegalArgumentException("The LATERAL subquery's alias collides with the outer table's alias: " + lateralJoinNode);
        }

        List<String> innerColumns = new ArrayList<>();
        for (SelectItem<?> item : inner.getSelectItems()) {
            if (!(item.getExpression() instanceof Column column)) {
                throw new IllegalArgumentException("A LATERAL subquery's SELECT only supports plain columns: " + item);
            }
            if (item.getAlias() != null) {
                throw new IllegalArgumentException("An AS alias on a LATERAL subquery's own SELECT column is not "
                        + "supported yet (bug table #16's named gap, not a silent drop): " + item);
            }
            innerColumns.add(column.getColumnName());
        }

        List<SqlQuery.JoinKeyPair> correlationKeys = new ArrayList<>();
        List<Expression> ownFilterConjuncts = new ArrayList<>();
        List<SqlQuery.ScalarSubquery> ownScalars = new ArrayList<>();
        if (inner.getWhere() != null) {
            splitSubqueryWhere(inner.getWhere(), innerAlias, Set.of(outerAlias), correlationKeys, ownFilterConjuncts, ownScalars);
        }
        if (correlationKeys.isEmpty()) {
            throw new IllegalArgumentException("A LATERAL subquery with no correlation to the outer table is not "
                    + "supported yet -- needs at least one 'inner.col = outer.col' condition in its WHERE: " + lateralJoinNode);
        }
        if (!ownScalars.isEmpty()) {
            throw new IllegalArgumentException(
                    "A scalar subquery inside a LATERAL subquery's own WHERE is not supported yet: " + lateralJoinNode);
        }

        List<SortKey> innerOrderBy = new ArrayList<>();
        if (inner.getOrderByElements() != null) {
            for (OrderByElement element : inner.getOrderByElements()) {
                if (!(element.getExpression() instanceof Column column)) {
                    throw new IllegalArgumentException("A LATERAL subquery's ORDER BY only supports plain columns: " + element);
                }
                innerOrderBy.add(new SortKey(column.getColumnName(), element.isAsc()));
            }
        }
        long innerLimit = -1;
        if (inner.getLimit() != null && inner.getLimit().getRowCount() != null) {
            innerLimit = longLiteral(inner.getLimit().getRowCount());
        }
        if (inner.getOffset() != null) {
            throw new IllegalArgumentException(
                    "OFFSET inside a LATERAL subquery's own LIMIT is not supported yet: " + lateralJoinNode);
        }

        SqlQuery innerQuery = new SqlQuery(innerTable.getName(), innerAlias, innerColumns,
                buildConjunctionPredicate(ownFilterConjuncts), List.of(), List.of(), innerOrderBy, innerLimit, 0,
                List.of(), List.of(), null, List.of(), List.of(), List.of(), List.of(), null, null, false, null, null);

        Set<String> allAliases = Set.of(outerAlias, innerAlias);
        List<String> outerColumns = new ArrayList<>();
        for (SelectItem<?> item : outer.getSelectItems()) {
            if (!(item.getExpression() instanceof Column column)) {
                throw new IllegalArgumentException("A LATERAL join's SELECT only supports plain columns: " + item);
            }
            if (item.getAlias() != null) {
                throw new IllegalArgumentException("An AS alias on a LATERAL join's own SELECT column is not "
                        + "supported yet (bug table #16's named gap, not a silent drop): " + item);
            }
            String qualified = requireQualifiedColumnName(column, allAliases);
            if (qualified.startsWith(innerAlias + ".") && !innerColumns.contains(column.getColumnName())) {
                throw new IllegalArgumentException("Column '" + qualified + "' isn't in the LATERAL subquery's "
                        + "own SELECT list " + innerColumns + ": " + item);
            }
            outerColumns.add(qualified);
        }
        if (outer.getGroupBy() != null) {
            throw new IllegalArgumentException("GROUP BY combined with a LATERAL join is not supported yet: " + outer);
        }
        if (outer.getDistinct() != null) {
            throw new IllegalArgumentException("DISTINCT combined with a LATERAL join is not supported yet: " + outer);
        }
        if (outer.getHaving() != null) {
            throw new IllegalArgumentException("HAVING combined with a LATERAL join is not supported yet: " + outer);
        }

        Predicate outerPredicate = null;
        if (outer.getWhere() != null) {
            List<Expression> outerConjuncts = new ArrayList<>();
            flattenAndConjuncts(outer.getWhere(), outerConjuncts);
            for (Expression conjunct : outerConjuncts) {
                Set<String> tables = new LinkedHashSet<>();
                collectColumnTables(conjunct, tables);
                if (tables.contains(innerAlias) || !tables.equals(Set.of(outerAlias))) {
                    throw new IllegalArgumentException("WHERE referencing the LATERAL subquery's own alias is "
                            + "not supported yet -- move the condition inside the LATERAL subquery's own WHERE "
                            + "instead: " + conjunct);
                }
                Predicate p = toPredicate(conjunct);
                outerPredicate = outerPredicate == null ? p : Predicate.and(outerPredicate, p);
            }
        }

        List<SortKey> outerOrderBy = new ArrayList<>();
        if (outer.getOrderByElements() != null) {
            for (OrderByElement element : outer.getOrderByElements()) {
                if (!(element.getExpression() instanceof Column column)) {
                    throw new IllegalArgumentException("ORDER BY only supports plain columns, not expressions: " + element);
                }
                String qualified = requireQualifiedColumnName(column, allAliases);
                if (qualified.startsWith(innerAlias + ".") && !innerColumns.contains(column.getColumnName())) {
                    throw new IllegalArgumentException("Column '" + qualified + "' isn't in the LATERAL subquery's "
                            + "own SELECT list " + innerColumns + ": " + element);
                }
                outerOrderBy.add(new SortKey(qualified, element.isAsc()));
            }
        }
        long outerLimit = -1;
        if (outer.getLimit() != null && outer.getLimit().getRowCount() != null) {
            outerLimit = longLiteral(outer.getLimit().getRowCount());
        }
        if (outer.getOffset() != null) {
            throw new IllegalArgumentException("OFFSET combined with a LATERAL join is not supported yet: " + outer);
        }

        SqlQuery.LateralJoin lateralJoinSpec = new SqlQuery.LateralJoin(outerAlias, innerQuery, correlationKeys, preserveOuterRows);
        return new SqlQuery(baseTable.getName(), outerAlias, outerColumns, outerPredicate, List.of(), List.of(),
                outerOrderBy, outerLimit, 0, List.of(), List.of(), null, List.of(), List.of(), List.of(), List.of(),
                lateralJoinSpec, null, false, null, null);
    }

    /** AND-flattens {@code expr} into {@code out}, same top-level-AND-only scope every other WHERE-splitting helper in this class shares. */
    private static void flattenAndConjuncts(Expression expr, List<Expression> out) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            flattenAndConjuncts(grouped.get(0), out);
        } else if (expr instanceof AndExpression and) {
            flattenAndConjuncts(and.getLeftExpression(), out);
            flattenAndConjuncts(and.getRightExpression(), out);
        } else {
            out.add(expr);
        }
    }

    /** The columns/predicate/groupBy/aggregates/orderBy/limit/computedColumns/windowFunctions/groupingSets/groupingFunctions shape shared by the plain non-join path and a derived table's outer query -- see {@link #translateDerivedTable}'s own javadoc for why these can't be qualified/joined. */
    private record FlatQueryShape(List<String> columns, Predicate predicate, List<String> groupByColumns,
                                   List<AggregateSpec> aggregates, List<SortKey> orderBy, long limit, long offset,
                                   List<ComputedColumnSpec> computedColumns, List<WindowFunctionSpec> windowFunctions,
                                   List<List<String>> groupingSets, List<GroupingSpec> groupingFunctions,
                                   boolean distinct, Predicate having, List<String> columnAliases) {
    }

    private static FlatQueryShape buildFlatShape(PlainSelect plainSelect) {
        List<String> columns = new ArrayList<>();
        List<String> columnAliases = new ArrayList<>();
        List<AggregateSpec> aggregates = new ArrayList<>();
        List<ComputedColumnSpec> computedColumns = new ArrayList<>();
        List<WindowFunctionSpec> windowFunctions = new ArrayList<>();
        List<GroupingSpec> groupingFunctions = new ArrayList<>();
        for (SelectItem<?> item : plainSelect.getSelectItems()) {
            Expression expr = item.getExpression();
            if (expr instanceof Column column) {
                columns.add(column.getColumnName());
                columnAliases.add(item.getUnquotedAliasName());
            } else if (expr instanceof AnalyticExpression analytic) {
                windowFunctions.add(toWindowFunctionSpec(analytic, item));
            } else if (expr instanceof Function function) {
                GroupingSpec groupingSpec = toGroupingSpec(function, item, null);
                if (groupingSpec != null) {
                    groupingFunctions.add(groupingSpec);
                } else if (UdfRegistry.isRegistered(function.getName())) {
                    computedColumns.add(toComputedColumnSpec(function, item, null));
                } else {
                    aggregates.add(toAggregateSpec(function, item));
                }
            } else if (isArithmeticExpression(expr)) {
                computedColumns.add(toComputedColumnSpec(expr, item, null));
            } else {
                throw new IllegalArgumentException("Unsupported SELECT item (only plain columns, aggregate "
                        + "functions, window functions, and computed arithmetic/UDF expressions are supported): " + expr);
            }
        }
        if (!computedColumns.isEmpty() && !aggregates.isEmpty()) {
            throw new IllegalArgumentException("A computed SELECT expression combined with an aggregate "
                    + "function is not supported yet: " + plainSelect);
        }
        if (!windowFunctions.isEmpty() && (!aggregates.isEmpty() || !computedColumns.isEmpty())) {
            throw new IllegalArgumentException("A window function combined with an aggregate function or a "
                    + "computed SELECT expression in the same query is not supported yet: " + plainSelect);
        }

        Predicate predicate = plainSelect.getWhere() == null ? null : toPredicate(plainSelect.getWhere());

        List<List<String>> groupingSets = extractGroupingSets(plainSelect.getGroupBy(), null);
        List<String> groupByColumns = new ArrayList<>();
        if (!groupingSets.isEmpty()) {
            Set<String> union = new LinkedHashSet<>();
            groupingSets.forEach(union::addAll);
            groupByColumns.addAll(union);
        } else if (plainSelect.getGroupBy() != null) {
            // getGroupByExpressions() returns a raw ExpressionList (no <T>
            // carried through at this call site) -- cast each element
            // explicitly rather than relying on an unchecked foreach.
            for (Object raw : plainSelect.getGroupBy().getGroupByExpressions()) {
                if (!(raw instanceof Column column)) {
                    throw new IllegalArgumentException("GROUP BY only supports plain columns: " + raw);
                }
                groupByColumns.add(column.getColumnName());
            }
        }
        if (!groupingFunctions.isEmpty() && groupingSets.isEmpty()) {
            throw new IllegalArgumentException("GROUPING()/GROUPING_ID() requires GROUPING SETS/CUBE/ROLLUP "
                    + "in the same query's GROUP BY: " + plainSelect);
        }
        for (GroupingSpec spec : groupingFunctions) {
            for (String column : spec.columns()) {
                if (!groupByColumns.contains(column)) {
                    throw new IllegalArgumentException("GROUPING()/GROUPING_ID() column '" + column
                            + "' must be one of the query's GROUP BY columns: " + plainSelect);
                }
            }
        }
        if (!computedColumns.isEmpty() && !groupByColumns.isEmpty()) {
            throw new IllegalArgumentException("A computed SELECT expression combined with GROUP BY "
                    + "is not supported yet: " + plainSelect);
        }
        if (!windowFunctions.isEmpty() && !groupByColumns.isEmpty()) {
            throw new IllegalArgumentException("A window function combined with GROUP BY is not supported yet: " + plainSelect);
        }

        Predicate having = plainSelect.getHaving() == null ? null
                : toHavingPredicate(plainSelect.getHaving(), aggregates, groupByColumns, null);

        List<SortKey> orderBy = new ArrayList<>();
        if (plainSelect.getOrderByElements() != null) {
            for (OrderByElement element : plainSelect.getOrderByElements()) {
                Expression expr = element.getExpression();
                if (!(expr instanceof Column column)) {
                    throw new IllegalArgumentException("ORDER BY only supports plain columns, not expressions: " + expr);
                }
                orderBy.add(new SortKey(column.getColumnName(), element.isAsc()));
            }
        }

        long limit = -1;
        if (plainSelect.getLimit() != null && plainSelect.getLimit().getRowCount() != null) {
            limit = longLiteral(plainSelect.getLimit().getRowCount());
        }
        long offset = parseOffset(plainSelect, limit, orderBy);

        return new FlatQueryShape(columns, predicate, groupByColumns, aggregates, orderBy, limit, offset,
                computedColumns, windowFunctions, groupingSets, groupingFunctions, plainSelect.getDistinct() != null,
                having, columnAliases);
    }

    /**
     * {@code LIMIT n OFFSET m} -- found via differential testing against
     * SQLite: {@code OFFSET} was parsed but then silently ignored,
     * returning the first {@code n} rows instead of skipping {@code m}
     * first. Scoped deliberately narrower than parsing: a real {@code
     * OFFSET} is only ever accepted alongside both a real {@code ORDER BY}
     * (this engine has no stable default row order to skip into without
     * one -- standard SQL doesn't guarantee one either) and a real {@code
     * LIMIT} (so every downstream consumer of a non-zero offset -- {@code
     * LogicalPlanBuilder}'s {@code Limit} node, {@code SortLimitOperator},
     * {@code CombinedQueryExecutor}, {@code SpillableSortExecutor} -- can
     * assume a {@code Limit} node always exists whenever an offset needs
     * applying, rather than threading offset through a second, separate
     * "no Limit node at all" path too). Both missing-ORDER-BY and
     * missing-LIMIT are rejected with a clear error here, not silently
     * dropped.
     */
    private static long parseOffset(PlainSelect plainSelect, long limit, List<SortKey> orderBy) {
        // jsqlparser represents "LIMIT n OFFSET m" as two independent
        // clauses -- PlainSelect.getOffset() (a standalone Offset node,
        // confirmed via a real parse), not Limit.getOffset() (which stays
        // null for this syntax; that accessor belongs to the unrelated
        // MySQL "LIMIT offset, rowCount" comma form this translator
        // doesn't support either way).
        if (plainSelect.getOffset() == null) {
            return 0;
        }
        if (orderBy.isEmpty()) {
            throw new IllegalArgumentException(
                    "OFFSET without ORDER BY is not supported yet (row order is undefined without it): " + plainSelect);
        }
        if (limit < 0) {
            throw new IllegalArgumentException("OFFSET without LIMIT is not supported yet: " + plainSelect);
        }
        return longLiteral(plainSelect.getOffset().getOffset());
    }

    /** SQL engine, computed SELECT expressions increment 1: {@code +}/{@code -}/{@code *}/{@code /} only -- no scalar functions, no {@code CASE}, no string concatenation. */
    private static boolean isArithmeticExpression(Expression expr) {
        if (expr instanceof ParenthesedExpressionList<?> parens && parens.size() == 1) {
            return isArithmeticExpression(parens.get(0));
        }
        return expr instanceof Addition || expr instanceof Subtraction
                || expr instanceof Multiplication || expr instanceof Division;
    }

    /** Requires an alias, same discipline {@link #toAggregateSpec} already enforces -- a computed expression has no natural name. */
    private static ComputedColumnSpec toComputedColumnSpec(Expression expr, SelectItem<?> item, Set<String> allAliases) {
        if (item.getAlias() == null) {
            throw new IllegalArgumentException(
                    "A computed SELECT expression requires an alias, e.g. a + b AS sum: " + expr);
        }
        return new ComputedColumnSpec(toComputedExpr(expr, allAliases), item.getUnquotedAliasName());
    }

    /**
     * Recursively walks an arithmetic expression tree into a {@link
     * ComputedExpr}. {@code allAliases} is {@code null} for the plain,
     * non-join path (bare column names, matching {@link #buildFlatShape}'s
     * own convention everywhere else); non-null for a join, reusing {@link
     * #requireQualifiedColumnName} so a computed expression's column
     * references follow the exact same table-qualification rule every
     * other column reference in a joined query already enforces.
     */
    private static ComputedExpr toComputedExpr(Expression expr, Set<String> allAliases) {
        if (expr instanceof ParenthesedExpressionList<?> parens && parens.size() == 1) {
            return toComputedExpr(parens.get(0), allAliases);
        }
        if (expr instanceof Column column) {
            String name = allAliases == null ? column.getColumnName() : requireQualifiedColumnName(column, allAliases);
            return new ComputedExpr.ColumnRef(name);
        }
        if (expr instanceof LongValue longValue) {
            return new ComputedExpr.NumberLiteral(longValue.getValue());
        }
        if (expr instanceof DoubleValue doubleValue) {
            return new ComputedExpr.NumberLiteral(doubleValue.getValue());
        }
        if (expr instanceof Addition addition) {
            return new ComputedExpr.BinaryOp(toComputedExpr(addition.getLeftExpression(), allAliases),
                    ArithmeticOp.ADD, toComputedExpr(addition.getRightExpression(), allAliases));
        }
        if (expr instanceof Subtraction subtraction) {
            return new ComputedExpr.BinaryOp(toComputedExpr(subtraction.getLeftExpression(), allAliases),
                    ArithmeticOp.SUBTRACT, toComputedExpr(subtraction.getRightExpression(), allAliases));
        }
        if (expr instanceof Multiplication multiplication) {
            return new ComputedExpr.BinaryOp(toComputedExpr(multiplication.getLeftExpression(), allAliases),
                    ArithmeticOp.MULTIPLY, toComputedExpr(multiplication.getRightExpression(), allAliases));
        }
        if (expr instanceof Division division) {
            return new ComputedExpr.BinaryOp(toComputedExpr(division.getLeftExpression(), allAliases),
                    ArithmeticOp.DIVIDE, toComputedExpr(division.getRightExpression(), allAliases));
        }
        if (expr instanceof Function function) {
            if (!UdfRegistry.isRegistered(function.getName())) {
                throw new IllegalArgumentException("Unknown function '" + function.getName() + "' inside a "
                        + "computed SELECT expression -- register it via UdfRegistry.register(...) first: " + expr);
            }
            ExpressionList<?> params = function.getParameters();
            int actualArity = params == null ? 0 : params.size();
            int expectedArity = UdfRegistry.arityOf(function.getName());
            if (actualArity != expectedArity) {
                throw new IllegalArgumentException("Function '" + function.getName() + "' expects " + expectedArity
                        + " argument(s), got " + actualArity + ": " + expr);
            }
            List<ComputedExpr> args = new ArrayList<>();
            if (params != null) {
                for (Object param : params) {
                    args.add(toComputedExpr((Expression) param, allAliases));
                }
            }
            return new ComputedExpr.FunctionCall(function.getName().toUpperCase(), args);
        }
        throw new IllegalArgumentException("Computed SELECT expressions only support +, -, *, / over plain "
                + "columns, numeric literals, and registered UDF calls: " + expr);
    }

    /**
     * {@code WITH RECURSIVE alias [(cols)] AS (anchor UNION ALL recursive)
     * SELECT ...} -- see {@link SqlQuery.RecursiveCte}'s own javadoc for
     * the full scope. Reached before every other {@code FROM}/{@code JOIN}
     * dispatch in {@link #translateStatement}, since the outer query's own
     * {@code FROM alias} would otherwise look like an ordinary single-table
     * query referencing a table that happens to share the CTE's name.
     */
    private static SqlQuery translateRecursiveCte(PlainSelect outer, List<WithItem<?>> withItems) {
        if (withItems.size() > 1) {
            throw new IllegalArgumentException("Multiple CTEs in one WITH clause are not supported yet: " + outer);
        }
        WithItem<?> item = withItems.get(0);
        if (!item.isRecursive()) {
            throw new IllegalArgumentException("A non-recursive WITH is not supported yet (only WITH RECURSIVE): " + outer);
        }
        String cteAlias = item.getAliasName();

        Select cteBody;
        try {
            cteBody = item.getSelect().getSelect();
        } catch (ClassCastException e) {
            throw new IllegalArgumentException("WITH RECURSIVE's body must be a SELECT: " + outer);
        }
        if (!(cteBody instanceof SetOperationList setOps) || setOps.getSelects().size() != 2
                || setOps.getOperations().size() != 1) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE requires exactly 'anchor UNION ALL recursive' in its body: " + outer);
        }
        if (!(setOps.getOperations().get(0) instanceof UnionOp unionOp) || !unionOp.isAll()) {
            throw new IllegalArgumentException("WITH RECURSIVE requires UNION ALL (not UNION/INTERSECT/EXCEPT) "
                    + "between its anchor and recursive branch: " + outer);
        }
        if (!(setOps.getSelects().get(0) instanceof PlainSelect anchorPlain)
                || !(setOps.getSelects().get(1) instanceof PlainSelect recursivePlain)) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's anchor and recursive branches must each be a plain SELECT: " + outer);
        }
        if (referencesTableName(anchorPlain, cteAlias)) {
            throw new IllegalArgumentException("WITH RECURSIVE's anchor branch must not reference the CTE itself: " + outer);
        }

        if (anchorPlain.getFromItem() == null) {
            throw new IllegalArgumentException("WITH RECURSIVE's anchor branch must have a FROM table -- a "
                    + "FROM-less anchor would need a computed SELECT expression to make the recursion advance, "
                    + "which the recursive branch doesn't support (see this class's own javadoc for why): " + outer);
        }
        SqlQuery anchorTableQuery = translateStatement(anchorPlain);
        if (anchorTableQuery.derivedFrom() != null || anchorTableQuery.lateralJoin() != null) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's anchor branch with a subquery/LATERAL FROM is not supported yet: " + outer);
        }
        if (!anchorTableQuery.joins().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's anchor branch with a JOIN is not supported yet: " + outer);
        }
        if (!anchorTableQuery.groupByColumns().isEmpty() || !anchorTableQuery.aggregates().isEmpty()) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's anchor branch with GROUP BY/aggregates is not supported yet: " + outer);
        }
        if (!anchorTableQuery.windowFunctions().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's anchor branch with a window function is not supported yet: " + outer);
        }
        if (!anchorTableQuery.computedColumns().isEmpty()) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's anchor branch with a computed SELECT expression is not supported yet: " + outer);
        }
        if (anchorTableQuery.columns().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's anchor branch SELECT only supports plain columns: " + outer);
        }
        List<String> anchorOutputColumns = anchorTableQuery.columns();

        List<String> explicitOutputColumns = explicitColumnAliasList(item);
        List<String> outputColumns;
        if (explicitOutputColumns != null) {
            if (explicitOutputColumns.size() != anchorOutputColumns.size()) {
                throw new IllegalArgumentException("WITH RECURSIVE's column alias list size doesn't match the "
                        + "anchor branch's own SELECT list: " + outer);
            }
            outputColumns = explicitOutputColumns;
        } else {
            outputColumns = anchorOutputColumns;
        }

        SqlQuery recursiveQuery = translateStatement(recursivePlain);
        validateRecursiveBranchShape(recursiveQuery, cteAlias, outputColumns.size(), outer);

        SqlQuery.RecursiveCte recursiveCte =
                new SqlQuery.RecursiveCte(cteAlias, outputColumns, anchorTableQuery, recursiveQuery);

        if (!(outer.getFromItem() instanceof Table outerFromTable) || !outerFromTable.getName().equals(cteAlias)) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's outer query must select FROM the CTE's own name '" + cteAlias + "': " + outer);
        }
        if (outer.getJoins() != null && !outer.getJoins().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's outer query combined with a JOIN is not supported yet: " + outer);
        }

        FlatQueryShape shape = buildFlatShape(outer);
        if (shape.distinct()) {
            throw new IllegalArgumentException("DISTINCT on WITH RECURSIVE's outer query is not supported yet: " + outer);
        }
        if (shape.having() != null) {
            throw new IllegalArgumentException("HAVING on WITH RECURSIVE's outer query is not supported yet: " + outer);
        }
        boolean isAggregating = !(shape.groupByColumns().isEmpty() && shape.aggregates().isEmpty());
        List<String> effectiveColumns = isAggregating ? List.of() : shape.columns();
        List<String> effectiveColumnAliases = isAggregating ? List.of() : shape.columnAliases();

        return new SqlQuery(null, cteAlias, effectiveColumns, shape.predicate(), shape.groupByColumns(),
                shape.aggregates(), shape.orderBy(), shape.limit(), shape.offset(), List.of(), List.of(), null,
                shape.computedColumns(), shape.windowFunctions(), shape.groupingSets(), shape.groupingFunctions(),
                null, recursiveCte, false, null, effectiveColumnAliases);
    }

    /** {@code true} iff {@code plainSelect}'s own FROM or any JOIN's right side names {@code tableName}. */
    private static boolean referencesTableName(PlainSelect plainSelect, String tableName) {
        if (plainSelect.getFromItem() instanceof Table t && t.getName().equals(tableName)) {
            return true;
        }
        if (plainSelect.getJoins() != null) {
            for (Join j : plainSelect.getJoins()) {
                if (j.getRightItem() instanceof Table t && t.getName().equals(tableName)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** {@code null} when the CTE declares no {@code alias(col1, col2, ...)} list of its own. */
    private static List<String> explicitColumnAliasList(WithItem<?> item) {
        List<SelectItem<?>> colItems = item.getWithItemList();
        if (colItems == null || colItems.isEmpty()) {
            return null;
        }
        List<String> names = new ArrayList<>();
        for (SelectItem<?> colItem : colItems) {
            if (!(colItem.getExpression() instanceof Column col)) {
                throw new IllegalArgumentException("WITH RECURSIVE's column alias list only supports plain names: " + item);
            }
            names.add(col.getColumnName());
        }
        return names;
    }

    /**
     * Validates the recursive branch's shape against {@link
     * SqlQuery.RecursiveCte}'s scope: bare columns only, matching the
     * anchor's column count; exactly one equi-{@code JOIN}; {@code
     * cteAlias} named on exactly one side (base table or the join's new
     * table), not both, not neither.
     */
    private static void validateRecursiveBranchShape(SqlQuery recursiveQuery, String cteAlias, int expectedColumnCount, PlainSelect outer) {
        if (recursiveQuery.derivedFrom() != null || recursiveQuery.lateralJoin() != null) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch must be a single JOIN against "
                    + "the CTE, not a subquery/LATERAL: " + outer);
        }
        if (!recursiveQuery.groupByColumns().isEmpty() || !recursiveQuery.aggregates().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch with GROUP BY/aggregates is not supported yet: " + outer);
        }
        if (!recursiveQuery.windowFunctions().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch with a window function is not supported yet: " + outer);
        }
        if (!recursiveQuery.computedColumns().isEmpty()) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's recursive branch with a computed SELECT expression is not supported yet: " + outer);
        }
        if (recursiveQuery.columns().size() != expectedColumnCount) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch SELECT list must match the "
                    + "anchor branch's column count (" + expectedColumnCount + "): " + outer);
        }
        if (recursiveQuery.joins().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch without a JOIN against a real "
                    + "table is not supported yet (see this class's own javadoc for why a self-reference-only "
                    + "branch can't recurse meaningfully without a computed SELECT expression): " + outer);
        }
        if (recursiveQuery.joins().size() > 1) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch with more than one JOIN is not supported yet: " + outer);
        }
        if (!recursiveQuery.joins().get(0).residualConditions().isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch with a non-equi JOIN condition is not supported yet: " + outer);
        }
        if (!recursiveQuery.scalarSubqueries().isEmpty()
                || recursiveQuery.joins().stream().anyMatch(j -> !j.scalarSubqueries().isEmpty())) {
            throw new IllegalArgumentException("A scalar subquery inside WITH RECURSIVE's recursive branch is not supported yet: " + outer);
        }
        boolean baseIsCte = cteAlias.equals(recursiveQuery.table());
        boolean joinedIsCte = cteAlias.equals(recursiveQuery.joins().get(0).rightTable());
        if (baseIsCte && joinedIsCte) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch referencing the CTE on both "
                    + "sides of its JOIN is not supported yet: " + outer);
        }
        if (!baseIsCte && !joinedIsCte) {
            throw new IllegalArgumentException(
                    "WITH RECURSIVE's recursive branch must reference the CTE's own name '" + cteAlias + "': " + outer);
        }
    }

    /**
     * SQL engine Phase 3 — see this class's own javadoc for the exact
     * scope boundaries. Reached only once {@code translate} has already
     * confirmed a non-empty {@code JOIN} list. Builds a left-deep chain:
     * {@code baseTable} joins {@code joins.get(0)}'s table, that
     * combined result joins {@code joins.get(1)}'s table, and so on —
     * matching exactly how {@code core.logical.LogicalPlanBuilder} folds
     * {@link SqlQuery#joins()} into nested {@code Join} nodes.
     */
    private static SqlQuery translateJoin(PlainSelect plainSelect, Table baseTable, List<Join> joins) {
        String baseAlias = aliasOrName(baseTable);

        // The order tables are introduced in -- base first, then each
        // step's new table -- is exactly the left-deep chain's own
        // "already accumulated" sequence.
        List<String> aliasesInOrder = new ArrayList<>();
        aliasesInOrder.add(baseAlias);

        List<JoinType> types = new ArrayList<>();
        List<Table> rightTables = new ArrayList<>();
        List<String> rightAliases = new ArrayList<>();
        for (Join join : joins) {
            JoinType type = joinType(join);
            if (!(join.getRightItem() instanceof Table rightTable)) {
                throw new IllegalArgumentException(
                        "JOIN's right side must be a plain table reference, not a subquery: " + join.getRightItem());
            }
            String rightAlias = aliasOrName(rightTable);
            types.add(type);
            rightTables.add(rightTable);
            rightAliases.add(rightAlias);
            aliasesInOrder.add(rightAlias);
        }
        Set<String> allAliases = new LinkedHashSet<>(aliasesInOrder);
        if (allAliases.size() != aliasesInOrder.size()) {
            throw new IllegalArgumentException("Every joined table needs a distinct alias (duplicate found): " + aliasesInOrder);
        }

        Set<String> unsafeForPredicatePushdown = classifyPredicateSafety(baseAlias, types, rightAliases);

        List<String> joinColumns = new ArrayList<>();
        List<String> joinColumnAliases = new ArrayList<>();
        List<AggregateSpec> aggregates = new ArrayList<>();
        List<ComputedColumnSpec> computedColumns = new ArrayList<>();
        List<GroupingSpec> groupingFunctions = new ArrayList<>();
        for (SelectItem<?> item : plainSelect.getSelectItems()) {
            Expression expr = item.getExpression();
            if (expr instanceof Column column) {
                joinColumns.add(requireQualifiedColumnName(column, allAliases));
                joinColumnAliases.add(item.getUnquotedAliasName());
            } else if (expr instanceof AnalyticExpression) {
                // Window functions increment 1: single-table only -- a JOIN
                // (explicit, or a WHERE-clause IN/EXISTS/scalar subquery that
                // routes a query through this same join-shaped path, see
                // SqlQuery.windowFunctions' own javadoc) is rejected here, at
                // translation time, not deferred to execution time the way a
                // join-compatible computedColumns item is.
                throw new IllegalArgumentException("A window function combined with a JOIN or a WHERE-clause "
                        + "IN/EXISTS/scalar subquery is not supported yet (single table only): " + expr);
            } else if (expr instanceof Function function) {
                GroupingSpec groupingSpec = toGroupingSpec(function, item, allAliases);
                if (groupingSpec != null) {
                    groupingFunctions.add(groupingSpec);
                } else if (UdfRegistry.isRegistered(function.getName())) {
                    computedColumns.add(toComputedColumnSpec(function, item, allAliases));
                } else {
                    aggregates.add(toJoinAggregateSpec(function, item, allAliases));
                }
            } else if (isArithmeticExpression(expr)) {
                computedColumns.add(toComputedColumnSpec(expr, item, allAliases));
            } else {
                throw new IllegalArgumentException("Unsupported SELECT item (only plain columns, aggregate "
                        + "functions, and computed arithmetic/UDF expressions are supported): " + expr);
            }
        }
        if (!computedColumns.isEmpty() && !aggregates.isEmpty()) {
            throw new IllegalArgumentException("A computed SELECT expression combined with an aggregate "
                    + "function is not supported yet: " + plainSelect);
        }

        List<List<String>> groupingSets = extractGroupingSets(plainSelect.getGroupBy(), allAliases);
        List<String> groupByColumns = new ArrayList<>();
        if (!groupingSets.isEmpty()) {
            Set<String> union = new LinkedHashSet<>();
            groupingSets.forEach(union::addAll);
            groupByColumns.addAll(union);
        } else if (plainSelect.getGroupBy() != null) {
            for (Object raw : plainSelect.getGroupBy().getGroupByExpressions()) {
                if (!(raw instanceof Column column)) {
                    throw new IllegalArgumentException("GROUP BY only supports plain columns: " + raw);
                }
                groupByColumns.add(requireQualifiedColumnName(column, allAliases));
            }
        }
        if (!groupingFunctions.isEmpty() && groupingSets.isEmpty()) {
            throw new IllegalArgumentException("GROUPING()/GROUPING_ID() requires GROUPING SETS/CUBE/ROLLUP "
                    + "in the same query's GROUP BY: " + plainSelect);
        }
        for (GroupingSpec spec : groupingFunctions) {
            for (String column : spec.columns()) {
                if (!groupByColumns.contains(column)) {
                    throw new IllegalArgumentException("GROUPING()/GROUPING_ID() column '" + column
                            + "' must be one of the query's GROUP BY columns: " + plainSelect);
                }
            }
        }
        if (!computedColumns.isEmpty() && !groupByColumns.isEmpty()) {
            throw new IllegalArgumentException("A computed SELECT expression combined with GROUP BY "
                    + "is not supported yet: " + plainSelect);
        }

        Predicate having = plainSelect.getHaving() == null ? null
                : toHavingPredicate(plainSelect.getHaving(), aggregates, groupByColumns, allAliases);

        List<SortKey> orderBy = new ArrayList<>();
        if (plainSelect.getOrderByElements() != null) {
            for (OrderByElement element : plainSelect.getOrderByElements()) {
                Expression expr = element.getExpression();
                if (!(expr instanceof Column column)) {
                    throw new IllegalArgumentException("ORDER BY only supports plain columns, not expressions: " + expr);
                }
                orderBy.add(new SortKey(requireQualifiedColumnName(column, allAliases), element.isAsc()));
            }
        }

        long limit = -1;
        if (plainSelect.getLimit() != null && plainSelect.getLimit().getRowCount() != null) {
            limit = longLiteral(plainSelect.getLimit().getRowCount());
        }
        long offset = parseOffset(plainSelect, limit, orderBy);

        // Same "effective columns" convention the non-join path already uses:
        // once GROUP BY/aggregates are present, AggregateOperator's own output
        // shape (groupByColumns ++ aggregate outputs) is the real final shape,
        // so the plain SELECT columns collected above are irrelevant.
        boolean isAggregating = !(groupByColumns.isEmpty() && aggregates.isEmpty());
        List<String> effectiveColumns = isAggregating ? List.of() : joinColumns;
        List<String> effectiveColumnAliases = isAggregating ? List.of() : joinColumnAliases;

        // SQL engine Phase 4: peel off any IN/EXISTS/NOT IN/NOT EXISTS
        // subquery conditions BEFORE the normal per-table WHERE split below
        // ever sees them -- each becomes its own SEMI/ANTI JoinStep (see
        // extractSubqueryConditions), appended after every explicit JOIN so
        // every alias it might correlate against is already in scope.
        List<SqlQuery.JoinStep> subquerySteps = new ArrayList<>();
        List<SqlQuery.ScalarSubquery> scalarSubqueries = new ArrayList<>();
        Expression remainingWhere = plainSelect.getWhere() == null ? null
                : extractSubqueryConditions(plainSelect.getWhere(), allAliases, subquerySteps, scalarSubqueries);

        // Per-table WHERE buckets, keyed by alias -- base's own bucket feeds
        // SqlQuery.predicate; every other table's feeds its introducing
        // JoinStep.rightPredicate (see assembly below).
        Map<String, Predicate> perTablePredicate = new LinkedHashMap<>();
        if (remainingWhere != null) {
            splitJoinWhere(remainingWhere, allAliases, unsafeForPredicatePushdown, perTablePredicate);
        }

        List<SqlQuery.JoinStep> steps = new ArrayList<>();
        for (int i = 0; i < joins.size(); i++) {
            String rightAlias = rightAliases.get(i);
            // Aliases introduced strictly before this step's own new table --
            // base, plus every earlier step's right table.
            Set<String> priorAliases = new LinkedHashSet<>(aliasesInOrder.subList(0, i + 1));
            List<SqlQuery.JoinKeyPair> keys = new ArrayList<>();
            List<SqlQuery.JoinResidualCondition> residuals = new ArrayList<>();
            List<Column> usingColumns = joins.get(i).getUsingColumns();
            if (usingColumns != null && !usingColumns.isEmpty()) {
                // jsqlparser stores a USING join's columns separately from
                // onExpressions and leaves the latter empty -- calling
                // getOnExpression() unconditionally (the old code) does an
                // unguarded LinkedList.get(0) on that empty list and throws
                // a raw IndexOutOfBoundsException instead of a clean
                // rejection (bug table #17). A USING column carries no
                // table qualifier at all, so resolving which already-joined
                // table it belongs to needs this step to have exactly one
                // (this query's first JOIN); a later step's priorAliases
                // can have more than one candidate, which this engine can't
                // disambiguate without reading each table's own schema.
                if (priorAliases.size() != 1) {
                    throw new IllegalArgumentException("JOIN ... USING is not supported yet past a query's "
                            + "first JOIN -- it can't tell which of " + priorAliases + " a USING column belongs "
                            + "to without reading the table's own schema: " + joins.get(i));
                }
                String priorAlias = priorAliases.iterator().next();
                for (Column usingColumn : usingColumns) {
                    keys.add(new SqlQuery.JoinKeyPair(priorAlias, usingColumn.getColumnName(), usingColumn.getColumnName()));
                }
            } else if (joins.get(i).getOnExpressions().isEmpty()) {
                throw new IllegalArgumentException("JOIN with neither an ON condition nor a USING clause is not "
                        + "supported yet (no CROSS JOIN without a condition): " + joins.get(i));
            } else {
                splitOnClause(joins.get(i).getOnExpression(), priorAliases, rightAlias, keys, residuals);
            }
            if (keys.isEmpty()) {
                throw new IllegalArgumentException("JOIN ON needs at least one column-to-column equality "
                        + "(non-equi conditions like '>' may only be AND-combined alongside one, not alone): "
                        + joins.get(i).getOnExpression());
            }
            steps.add(new SqlQuery.JoinStep(types.get(i), rightTables.get(i).getName(), rightAlias, keys,
                    perTablePredicate.get(rightAlias), List.of(), residuals));
        }

        // Every subquery-derived step's own alias must be distinct, both from
        // each other and from every explicit table -- the explicit-only check
        // above (allAliases.size() != aliasesInOrder.size()) can't see these,
        // since they're discovered later, from WHERE, not FROM/JOIN.
        Set<String> allAliasesIncludingSubqueries = new LinkedHashSet<>(aliasesInOrder);
        for (SqlQuery.JoinStep subqueryStep : subquerySteps) {
            if (!allAliasesIncludingSubqueries.add(subqueryStep.rightAlias())) {
                throw new IllegalArgumentException("A subquery's table alias '" + subqueryStep.rightAlias()
                        + "' collides with another table's alias in this query: " + allAliasesIncludingSubqueries);
            }
        }
        steps.addAll(subquerySteps);

        return new SqlQuery(baseTable.getName(), baseAlias, effectiveColumns, perTablePredicate.get(baseAlias),
                groupByColumns, aggregates, orderBy, limit, offset, steps, scalarSubqueries, null, computedColumns,
                List.of(), groupingSets, groupingFunctions, null, null, plainSelect.getDistinct() != null, having,
                effectiveColumnAliases);
    }

    private static JoinType joinType(Join join) {
        if (join.isInnerJoin()) {
            return JoinType.INNER;
        }
        if (join.isLeft()) {
            return JoinType.LEFT;
        }
        if (join.isRight()) {
            return JoinType.RIGHT;
        }
        if (join.isFull()) {
            return JoinType.FULL;
        }
        throw new IllegalArgumentException(
                "Only INNER/LEFT/RIGHT/FULL JOIN is supported (no CROSS/NATURAL/SEMI/OUTER without a side): " + join);
    }

    /**
     * Which aliases can't be safely pre-filtered via {@code WHERE} before
     * their own join — see {@link SqlQuery.JoinStep}'s javadoc for why.
     * Walks the left-deep chain tracking {@code accumulated} (every alias
     * introduced so far): a {@code LEFT} step taints only its own new
     * table (the non-preserved side); a {@code RIGHT} step taints every
     * already-accumulated table (the new table is the preserved side
     * here); a {@code FULL} step taints its new table AND every
     * already-accumulated one — {@code FULL} has no safely-preservable
     * side at all, since pre-filtering either input can manufacture
     * null-padded rows a correct post-join filter would have excluded
     * (verified by hand-tracing a concrete {@code FULL JOIN ... WHERE}
     * case, not assumed by analogy with {@code LEFT}). An {@code INNER}
     * step taints nothing.
     */
    private static Set<String> classifyPredicateSafety(String baseAlias, List<JoinType> types, List<String> rightAliases) {
        Set<String> unsafe = new LinkedHashSet<>();
        Set<String> accumulated = new LinkedHashSet<>();
        accumulated.add(baseAlias);
        for (int i = 0; i < types.size(); i++) {
            String newAlias = rightAliases.get(i);
            switch (types.get(i)) {
                case LEFT -> unsafe.add(newAlias);
                case RIGHT -> unsafe.addAll(accumulated);
                case FULL -> {
                    unsafe.addAll(accumulated);
                    unsafe.add(newAlias);
                }
                case INNER -> {
                    // both sides remain safe
                }
            }
            accumulated.add(newAlias);
        }
        return unsafe;
    }

    /** Same qualification rule {@link #toJoinKeys}/{@link #collectColumnTables} already enforce for ON/WHERE, reused for SELECT/GROUP BY/ORDER BY. */
    private static String requireQualifiedColumnName(Column column, Set<String> allAliases) {
        if (column.getTable() == null) {
            throw new IllegalArgumentException(
                    "Every column must be table-qualified when JOIN is present, e.g. "
                            + allAliases.iterator().next() + ".col: " + column);
        }
        String side = column.getTable().getName();
        if (!allAliases.contains(side)) {
            throw new IllegalArgumentException("Column's table qualifier '" + side
                    + "' doesn't match any joined table " + allAliases + ": " + column);
        }
        return column.getFullyQualifiedName();
    }

    /**
     * {@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP} (SQL engine
     * increment): returns {@code List.of()} for an ordinary {@code GROUP
     * BY} -- callers fall back to their own existing flat-column loop in
     * that case, completely unchanged. Otherwise returns one entry per
     * grouping set, each column already resolved via {@code allAliases}
     * exactly like every other GROUP BY/ORDER BY column in this file
     * ({@code null} for the plain, non-join path's bare column names;
     * non-null, routed through {@link #requireQualifiedColumnName}, for a
     * join).
     *
     * {@code CUBE(a, b, ...)} expands to the full powerset of its n
     * columns (largest set first): {@code {a,b}, {a}, {b}, {}} for n=2.
     * {@code ROLLUP(a, b, ...)} expands to its n+1 hierarchical prefixes:
     * {@code {a,b}, {a}, {}} for n=2. Plain SQL has no row-order guarantee
     * without an explicit {@code ORDER BY} regardless, so this enumeration
     * order is a deliberate, tested implementation choice, not something
     * a query can rely on semantically.
     */
    private static List<List<String>> extractGroupingSets(GroupByElement groupBy, Set<String> allAliases) {
        if (groupBy == null) {
            return List.of();
        }
        List<ExpressionList<Expression>> explicitSets = groupBy.getGroupingSets();
        if (explicitSets != null && !explicitSets.isEmpty()) {
            List<List<String>> sets = new ArrayList<>();
            for (ExpressionList<Expression> set : explicitSets) {
                sets.add(groupingColumnNames(set, allAliases));
            }
            return sets;
        }
        ExpressionList<?> plain = groupBy.getGroupByExpressions();
        if (plain != null && plain.size() == 1 && plain.get(0) instanceof Function fn) {
            String name = fn.getName().toUpperCase();
            if (name.equals("CUBE") || name.equals("ROLLUP")) {
                ExpressionList<?> params = fn.getParameters();
                if (params == null || params.isEmpty()) {
                    throw new IllegalArgumentException(name + "() requires at least one column argument: " + fn);
                }
                List<String> columns = groupingColumnNames(params, allAliases);
                return name.equals("CUBE") ? cubeOf(columns) : rollupOf(columns);
            }
        }
        return List.of();
    }

    private static List<String> groupingColumnNames(Iterable<?> expressions, Set<String> allAliases) {
        List<String> names = new ArrayList<>();
        for (Object raw : expressions) {
            if (!(raw instanceof Column column)) {
                throw new IllegalArgumentException("GROUPING SETS/CUBE/ROLLUP only supports plain columns: " + raw);
            }
            names.add(allAliases == null ? column.getColumnName() : requireQualifiedColumnName(column, allAliases));
        }
        return names;
    }

    private static List<List<String>> cubeOf(List<String> columns) {
        List<List<String>> sets = new ArrayList<>();
        int n = columns.size();
        for (int mask = (1 << n) - 1; mask >= 0; mask--) {
            List<String> set = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                if ((mask & (1 << i)) != 0) {
                    set.add(columns.get(i));
                }
            }
            sets.add(set);
        }
        return sets;
    }

    private static List<List<String>> rollupOf(List<String> columns) {
        List<List<String>> sets = new ArrayList<>();
        for (int i = columns.size(); i >= 0; i--) {
            sets.add(new ArrayList<>(columns.subList(0, i)));
        }
        return sets;
    }

    /**
     * {@code GROUPING(col)}/{@code GROUPING_ID(col1, ..., colN)} -- see
     * {@code execution.GroupingSpec}'s own javadoc. {@code GROUPING}
     * requires exactly one argument; {@code GROUPING_ID} accepts one or
     * more. Both produce the same shape -- {@code GROUPING(col)} is just
     * {@code GROUPING_ID}'s one-column case.
     */
    private static GroupingSpec toGroupingSpec(Function function, SelectItem<?> item, Set<String> allAliases) {
        String name = function.getName().toUpperCase();
        boolean isGroupingId = name.equals("GROUPING_ID");
        if (!isGroupingId && !name.equals("GROUPING")) {
            return null;
        }
        if (item.getAlias() == null) {
            throw new IllegalArgumentException(name + " requires an alias, e.g. " + name + "(col) AS name: " + function);
        }
        ExpressionList<?> params = function.getParameters();
        if (params == null || params.isEmpty() || (!isGroupingId && params.size() != 1)) {
            throw new IllegalArgumentException(name + " requires " + (isGroupingId ? "at least one" : "exactly one")
                    + " plain column argument: " + function);
        }
        List<String> columns = groupingColumnNames(params, allAliases);
        return new GroupingSpec(columns, item.getUnquotedAliasName());
    }

    /** Same as {@link #toAggregateSpec}, except its column argument must be table-qualified (a join's combined output is alias-qualified). */
    private static AggregateSpec toJoinAggregateSpec(Function function, SelectItem<?> item, Set<String> allAliases) {
        if (item.getAlias() == null) {
            throw new IllegalArgumentException("Aggregate function requires an alias, e.g. "
                    + function.getName() + "(col) AS name: " + function);
        }
        AggregateFunction aggFunction;
        try {
            aggFunction = AggregateFunction.valueOf(function.getName().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unsupported aggregate function '" + function.getName()
                    + "' -- supported: SUM, COUNT, MIN, MAX, AVG (or register it as a UDF via UdfRegistry.register(...))");
        }
        ExpressionList<?> params = function.getParameters();
        if (function.isAllColumns() || (params != null && params.size() == 1 && params.get(0) instanceof AllColumns)) {
            throw new IllegalArgumentException(aggFunction + "(*) is not supported -- "
                    + aggFunction + "(column) counts non-null values of that column instead, matching SQL COUNT(column) semantics");
        }
        if (params == null || params.size() != 1 || !(params.get(0) instanceof Column column)) {
            throw new IllegalArgumentException(aggFunction + " requires exactly one plain column argument: " + function);
        }
        return new AggregateSpec(requireQualifiedColumnName(column, allAliases), aggFunction, item.getUnquotedAliasName());
    }

    private static String aliasOrName(Table table) {
        return table.getAlias() != null ? table.getAlias().getName() : table.getName();
    }

    /**
     * {@code ON a.x = b.y [AND a.y2 OP b.y2 ...]} — any number of
     * {@code AND}-combined column-to-column comparisons, no {@code OR}.
     * An {@code =} comparison is appended to {@code outKeys}; any other
     * comparison ({@code !=}/{@code <}/{@code <=}/{@code >}/{@code >=} —
     * SQL engine Phase 3's non-equi increment) is appended to {@code
     * outResiduals} instead — the caller ({@link #translateJoin}) requires
     * {@code outKeys} end up non-empty, since {@code
     * core.execution.HashJoinOperator} always needs at least one equi key
     * to build its hash index; it has no nested-loop fallback for a purely
     * non-equi {@code ON}. One side of each comparison must be {@code
     * rightAlias} (this step's own new table, bare column name); the
     * other must be one of {@code priorAliases} (an already-joined
     * table — the base table, or an earlier step's new table), recorded
     * with its own alias so the executor knows whether to look that
     * column up by its bare name (only true for the base table at the
     * very first step) or by its already-alias-qualified name (every
     * other case — see {@code QueryCommand.runSqlJoin}'s per-step key
     * resolution). When the comparison's sides are written new-table-first
     * (e.g. {@code b.y > a.x}), the recorded {@code leftColumn}/{@code
     * rightColumn} are swapped back to the canonical prior-table-first
     * order and the operator is flipped to match ({@code b.y > a.x} means
     * {@code a.x < b.y}), reusing {@link #flip} exactly like {@link
     * #buildScalarSubquery} already does for its own swapped-operand case.
     */
    private static void splitOnClause(Expression onExpr, Set<String> priorAliases, String rightAlias,
                                       List<SqlQuery.JoinKeyPair> outKeys, List<SqlQuery.JoinResidualCondition> outResiduals) {
        if (onExpr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            splitOnClause(grouped.get(0), priorAliases, rightAlias, outKeys, outResiduals);
            return;
        }
        if (onExpr instanceof AndExpression and) {
            splitOnClause(and.getLeftExpression(), priorAliases, rightAlias, outKeys, outResiduals);
            splitOnClause(and.getRightExpression(), priorAliases, rightAlias, outKeys, outResiduals);
            return;
        }
        if (!(onExpr instanceof ComparisonOperator cmp)) {
            throw new IllegalArgumentException(
                    "JOIN ON only supports column-to-column comparisons (optionally AND-combined): " + onExpr);
        }
        if (!(cmp.getLeftExpression() instanceof Column leftCol) || !(cmp.getRightExpression() instanceof Column rightCol)) {
            throw new IllegalArgumentException("JOIN ON condition must compare two columns, not a literal: " + cmp);
        }
        String leftColTable = leftCol.getTable() == null ? null : leftCol.getTable().getName();
        String rightColTable = rightCol.getTable() == null ? null : rightCol.getTable().getName();

        String priorAlias;
        String priorColumn;
        String newColumn;
        boolean swapped;
        if (priorAliases.contains(leftColTable) && rightAlias.equals(rightColTable)) {
            priorAlias = leftColTable;
            priorColumn = leftCol.getColumnName();
            newColumn = rightCol.getColumnName();
            swapped = false;
        } else if (priorAliases.contains(rightColTable) && rightAlias.equals(leftColTable)) {
            priorAlias = rightColTable;
            priorColumn = rightCol.getColumnName();
            newColumn = leftCol.getColumnName();
            swapped = true;
        } else {
            throw new IllegalArgumentException("JOIN ON columns must relate this step's new table (" + rightAlias
                    + ") to an already-joined table " + priorAliases + ": " + cmp);
        }

        if (cmp instanceof EqualsTo) {
            outKeys.add(new SqlQuery.JoinKeyPair(priorAlias, priorColumn, newColumn));
            return;
        }
        ComparisonOp op = comparisonOpFor(cmp);
        outResiduals.add(new SqlQuery.JoinResidualCondition(priorAlias, priorColumn, swapped ? flip(op) : op, newColumn));
    }

    /**
     * Splits a {@code WHERE} expression's top-level {@code AND} tree into
     * each table's own share, merging directly into {@code out} (keyed
     * by alias) rather than returning anything — unlike the old two-table
     * version, there's no fixed-size result to hand back once N tables
     * are possible. Rejects (doesn't silently push) a condition on a
     * table {@code unsafeAliases} names — see {@link #classifyPredicateSafety}.
     */
    private static void splitJoinWhere(Expression expr, Set<String> allAliases, Set<String> unsafeAliases,
                                        Map<String, Predicate> out) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            splitJoinWhere(grouped.get(0), allAliases, unsafeAliases, out);
            return;
        }
        if (expr instanceof AndExpression and) {
            splitJoinWhere(and.getLeftExpression(), allAliases, unsafeAliases, out);
            splitJoinWhere(and.getRightExpression(), allAliases, unsafeAliases, out);
            return;
        }

        Set<String> tables = new LinkedHashSet<>();
        collectColumnTables(expr, tables);
        if (tables.size() != 1) {
            throw new IllegalArgumentException("WHERE condition must reference columns from exactly one joined "
                    + "table (found " + tables + "); a condition spanning multiple tables belongs in JOIN ... ON, "
                    + "not WHERE: " + expr);
        }
        String side = tables.iterator().next();
        if (side == null) {
            throw new IllegalArgumentException(
                    "Every WHERE column must be table-qualified when JOIN is present: " + expr);
        }
        if (!allAliases.contains(side)) {
            throw new IllegalArgumentException("WHERE column's table qualifier '" + side
                    + "' doesn't match any joined table " + allAliases + ": " + expr);
        }
        if (unsafeAliases.contains(side)) {
            throw new IllegalArgumentException("WHERE condition on '" + side + "' can't be safely evaluated "
                    + "before its own join (it's the non-preserved side of an outer join, or either side of a "
                    + "FULL join) -- pre-filtering it would silently change which rows get null-padded. "
                    + "Not supported yet: " + expr);
        }
        out.merge(side, toPredicate(expr), Predicate::and);
    }

    /** Cheap, shallow pre-check so {@link #translate} can route to the join-shaped path without fully extracting anything yet -- same top-level-AND-only scope {@link #extractSubqueryConditions} itself enforces. */
    private static boolean containsSubqueryCondition(Expression expr) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            return containsSubqueryCondition(grouped.get(0));
        }
        if (expr instanceof AndExpression and) {
            return containsSubqueryCondition(and.getLeftExpression()) || containsSubqueryCondition(and.getRightExpression());
        }
        if (expr instanceof InExpression in) {
            return in.getRightExpression() instanceof Select;
        }
        if (expr instanceof ExistsExpression) {
            return true;
        }
        if (expr instanceof NotExpression not && not.getExpression() instanceof ExistsExpression) {
            return true;
        }
        return expr instanceof ComparisonOperator cmp
                && (cmp.getLeftExpression() instanceof Select || cmp.getRightExpression() instanceof Select);
    }

    /**
     * SQL engine Phase 4: walks the same top-level {@code AND} tree {@link
     * #splitJoinWhere} walks, but peels off {@code IN}/{@code NOT IN}/
     * {@code EXISTS}/{@code NOT EXISTS} subquery conditions into {@code
     * outSteps} (one {@link SqlQuery.JoinStep} each, {@code JoinType.SEMI}/
     * {@code ANTI}) instead of leaving them for {@link #toPredicate}, which
     * has no way to represent one. Returns the remaining expression tree
     * (everything that wasn't a subquery condition), or {@code null} if
     * nothing is left -- {@link #splitJoinWhere} processes that normally,
     * unaware any extraction happened. A subquery condition nested inside
     * an {@code OR} is deliberately not found here (same AND-only scope
     * every other WHERE/ON splitter in this class already enforces) --
     * it falls through to the ordinary rejection paths instead, not a
     * silent miss.
     */
    private static Expression extractSubqueryConditions(Expression expr, Set<String> outerAliases,
                                                          List<SqlQuery.JoinStep> outSteps,
                                                          List<SqlQuery.ScalarSubquery> outScalars) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            return extractSubqueryConditions(grouped.get(0), outerAliases, outSteps, outScalars);
        }
        if (expr instanceof AndExpression and) {
            Expression left = extractSubqueryConditions(and.getLeftExpression(), outerAliases, outSteps, outScalars);
            Expression right = extractSubqueryConditions(and.getRightExpression(), outerAliases, outSteps, outScalars);
            if (left == null) {
                return right;
            }
            if (right == null) {
                return left;
            }
            return new AndExpression(left, right);
        }
        if (expr instanceof InExpression in && in.getRightExpression() instanceof Select) {
            outSteps.add(buildInSubqueryStep(in, outerAliases));
            return null;
        }
        if (expr instanceof ExistsExpression exists) {
            outSteps.add(buildExistsSubqueryStep(exists, outerAliases, false));
            return null;
        }
        if (expr instanceof NotExpression not && not.getExpression() instanceof ExistsExpression exists) {
            outSteps.add(buildExistsSubqueryStep(exists, outerAliases, true));
            return null;
        }
        if (expr instanceof ComparisonOperator cmp
                && (cmp.getLeftExpression() instanceof Select || cmp.getRightExpression() instanceof Select)) {
            outScalars.add(buildScalarSubquery(cmp, outerAliases));
            return null;
        }
        return expr;
    }

    /**
     * {@code outer.col OP (SELECT ...)} — the subquery may be on either
     * side (jsqlparser allows {@code (SELECT ...) = outer.col} too, not
     * just the conventional column-first form; {@code effectiveOp} flips
     * the four ordered comparisons accordingly — {@code (SELECT x) > y}
     * means {@code y < (SELECT x)}, not {@code y > (SELECT x)}). The
     * other side must be a column qualified with an already-known outer
     * alias, same requirement every other comparison in this class
     * already enforces once a join-shaped query is in play. See this
     * class's own javadoc for why the inner query needs no shape
     * validation here at all.
     */
    private static SqlQuery.ScalarSubquery buildScalarSubquery(ComparisonOperator cmp, Set<String> outerAliases) {
        ComparisonOp op = comparisonOpFor(cmp);
        Expression left = cmp.getLeftExpression();
        Expression right = cmp.getRightExpression();

        Select innerSelect;
        Column outerColumn;
        boolean swapped;
        if (left instanceof Select sel) {
            innerSelect = sel;
            swapped = true;
            if (!(right instanceof Column col)) {
                throw new IllegalArgumentException("A scalar subquery comparison's other side must be a plain column: " + cmp);
            }
            outerColumn = col;
        } else if (right instanceof Select sel) {
            innerSelect = sel;
            swapped = false;
            if (!(left instanceof Column col)) {
                throw new IllegalArgumentException("A scalar subquery comparison's other side must be a plain column: " + cmp);
            }
            outerColumn = col;
        } else {
            throw new IllegalArgumentException("Expected a scalar subquery comparison: " + cmp);
        }

        if (outerColumn.getTable() == null || !outerAliases.contains(outerColumn.getTable().getName())) {
            throw new IllegalArgumentException(
                    "A scalar subquery comparison's column must be qualified with an already-known table: " + cmp);
        }

        PlainSelect inner = innerPlainSelect(innerSelect, cmp);
        SqlQuery innerQuery = translateStatement(inner);
        if (!innerQuery.groupingSets().isEmpty()) {
            throw new IllegalArgumentException("GROUPING SETS/CUBE/ROLLUP inside a scalar subquery "
                    + "is not supported yet: " + cmp);
        }

        return new SqlQuery.ScalarSubquery(outerColumn.getTable().getName(), outerColumn.getColumnName(),
                swapped ? flip(op) : op, innerQuery);
    }

    private static ComparisonOp comparisonOpFor(ComparisonOperator cmp) {
        if (cmp instanceof EqualsTo) {
            return ComparisonOp.EQ;
        }
        if (cmp instanceof NotEqualsTo) {
            return ComparisonOp.NEQ;
        }
        if (cmp instanceof GreaterThan) {
            return ComparisonOp.GT;
        }
        if (cmp instanceof GreaterThanEquals) {
            return ComparisonOp.GTE;
        }
        if (cmp instanceof MinorThan) {
            return ComparisonOp.LT;
        }
        if (cmp instanceof MinorThanEquals) {
            return ComparisonOp.LTE;
        }
        throw new IllegalArgumentException("Unsupported comparison operator: " + cmp);
    }

    private static ComparisonOp flip(ComparisonOp op) {
        return switch (op) {
            case EQ -> ComparisonOp.EQ;
            case NEQ -> ComparisonOp.NEQ;
            case GT -> ComparisonOp.LT;
            case GTE -> ComparisonOp.LTE;
            case LT -> ComparisonOp.GT;
            case LTE -> ComparisonOp.GTE;
        };
    }

    /** Unwraps a subquery operand's {@code ParenthesedSelect} into its inner {@code PlainSelect} -- confirmed via a real parse, not the jsqlparser default assumption. */
    private static PlainSelect innerPlainSelect(Select select, Expression context) {
        if (!(select instanceof ParenthesedSelect parenthesed)) {
            throw new IllegalArgumentException("Subquery must be a plain SELECT: " + context);
        }
        try {
            return parenthesed.getPlainSelect();
        } catch (ClassCastException e) {
            throw new IllegalArgumentException("Subquery must be a plain SELECT, not UNION/etc.: " + context);
        }
    }

    /**
     * {@code outer.col IN (SELECT inner.resultCol FROM inner [WHERE ...])} →
     * a {@code JoinType.SEMI} step ({@code NOT_IN} for {@code NOT IN}) whose
     * keys are the {@code IN}'s own column match plus any correlation
     * equalities found inside the subquery's own {@code WHERE} (see {@link
     * #splitSubqueryWhere}). The {@code IN}'s own match is always present,
     * so (unlike {@code EXISTS}) a key-less {@code IN (SELECT...)} can't
     * happen. The subquery itself must be a single plain table, exactly one
     * plain-column {@code SELECT} item, no {@code JOIN}/{@code GROUP BY}/
     * {@code ORDER BY}/{@code LIMIT} inside it, no further nested subquery.
     */
    private static SqlQuery.JoinStep buildInSubqueryStep(InExpression in, Set<String> outerAliases) {
        PlainSelect inner = innerPlainSelect((Select) in.getRightExpression(), in);
        if (inner.getJoins() != null && !inner.getJoins().isEmpty()) {
            throw new IllegalArgumentException("IN (SELECT ...) subquery with its own JOIN is not supported yet: " + in);
        }
        if (!(inner.getFromItem() instanceof Table innerTable)) {
            throw new IllegalArgumentException("IN (SELECT ...) subquery's FROM must be a plain table, not a nested subquery: " + in);
        }
        if (inner.getGroupBy() != null || !emptyOrNull(inner.getOrderByElements()) || inner.getLimit() != null) {
            throw new IllegalArgumentException("IN (SELECT ...) subquery with GROUP BY/ORDER BY/LIMIT is not supported yet: " + in);
        }
        String innerAlias = aliasOrName(innerTable);
        if (outerAliases.contains(innerAlias)) {
            throw new IllegalArgumentException("Subquery's table alias '" + innerAlias + "' collides with an outer table alias: " + in);
        }

        List<SelectItem<?>> items = inner.getSelectItems();
        if (items.size() != 1 || !(items.get(0).getExpression() instanceof Column resultColumn)) {
            throw new IllegalArgumentException("IN (SELECT ...) subquery must select exactly one plain column: " + in);
        }

        if (!(in.getLeftExpression() instanceof Column outerColumn) || outerColumn.getTable() == null
                || !outerAliases.contains(outerColumn.getTable().getName())) {
            throw new IllegalArgumentException(
                    "IN (SELECT ...)'s left side must be a column qualified with an already-known table: " + in);
        }
        String outerAlias = outerColumn.getTable().getName();

        List<SqlQuery.JoinKeyPair> keys = new ArrayList<>();
        keys.add(new SqlQuery.JoinKeyPair(outerAlias, outerColumn.getColumnName(), resultColumn.getColumnName()));

        List<Expression> ownFilterConjuncts = new ArrayList<>();
        List<SqlQuery.ScalarSubquery> ownScalarSubqueries = new ArrayList<>();
        if (inner.getWhere() != null) {
            splitSubqueryWhere(inner.getWhere(), innerAlias, outerAliases, keys, ownFilterConjuncts, ownScalarSubqueries);
        }

        // NOT IN gets its own JoinType (not ANTI) -- see JoinType's own
        // javadoc for why NOT IN's NULL-poisoning rule genuinely differs
        // from NOT EXISTS's plain ANTI semantics.
        JoinType type = in.isNot() ? JoinType.NOT_IN : JoinType.SEMI;
        return new SqlQuery.JoinStep(type, innerTable.getName(), innerAlias, keys,
                buildConjunctionPredicate(ownFilterConjuncts), ownScalarSubqueries, List.of());
    }

    /**
     * {@code EXISTS (SELECT ... FROM inner WHERE inner.x = outer.y [AND ...])}
     * → a {@code JoinType.SEMI} step ({@code ANTI} for {@code NOT EXISTS})
     * keyed purely on whatever equality correlations {@link
     * #splitSubqueryWhere} finds — {@code EXISTS} never looks at the
     * subquery's own {@code SELECT} list at all (existence only), unlike
     * {@code IN}. Rejected if no correlation equality is found at all: a
     * truly key-less existence check doesn't fit {@code HashJoinOperator}'s
     * build/probe model (it always needs at least one key) and isn't
     * attempted here.
     */
    private static SqlQuery.JoinStep buildExistsSubqueryStep(ExistsExpression exists, Set<String> outerAliases, boolean negated) {
        PlainSelect inner = innerPlainSelect((Select) exists.getRightExpression(), exists);
        if (inner.getJoins() != null && !inner.getJoins().isEmpty()) {
            throw new IllegalArgumentException("EXISTS (SELECT ...) subquery with its own JOIN is not supported yet: " + exists);
        }
        if (!(inner.getFromItem() instanceof Table innerTable)) {
            throw new IllegalArgumentException("EXISTS (SELECT ...) subquery's FROM must be a plain table, not a nested subquery: " + exists);
        }
        String innerAlias = aliasOrName(innerTable);
        if (outerAliases.contains(innerAlias)) {
            throw new IllegalArgumentException("Subquery's table alias '" + innerAlias + "' collides with an outer table alias: " + exists);
        }

        List<SqlQuery.JoinKeyPair> keys = new ArrayList<>();
        List<Expression> ownFilterConjuncts = new ArrayList<>();
        List<SqlQuery.ScalarSubquery> ownScalarSubqueries = new ArrayList<>();
        if (inner.getWhere() != null) {
            splitSubqueryWhere(inner.getWhere(), innerAlias, outerAliases, keys, ownFilterConjuncts, ownScalarSubqueries);
        }
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("EXISTS (SELECT ...) with no correlation to an outer table is not "
                    + "supported yet -- needs at least one 'inner.col = outer.col' condition in its WHERE: " + exists);
        }

        JoinType type = negated ? JoinType.ANTI : JoinType.SEMI;
        return new SqlQuery.JoinStep(type, innerTable.getName(), innerAlias, keys,
                buildConjunctionPredicate(ownFilterConjuncts), ownScalarSubqueries, List.of());
    }

    /**
     * Splits a subquery's own top-level {@code AND}-combined {@code WHERE}
     * into correlation equalities (one side qualified with {@code
     * innerAlias}, the other with any {@code outerAliases} member) --
     * appended to {@code correlationKeys} in the same {@code (outerAlias,
     * outerColumn, innerColumn)} shape {@link #toJoinKeys} already uses for
     * a real {@code JOIN ... ON} -- versus everything else, kept verbatim
     * in {@code ownFilterConjuncts} as the subquery's own internal filter
     * (translated via the ordinary {@link #toPredicate} by the caller). A
     * non-equality or non-correlating condition is treated as the
     * subquery's own filter, not an error here -- e.g. {@code inner.z = 5}
     * is exactly as valid inside a subquery as it would be in a real
     * table's own {@code WHERE}.
     *
     * <b>A scalar subquery inside this same filter</b> (e.g. {@code
     * inner.z = (SELECT MAX(c.y) FROM c)}) is peeled off into {@code
     * outScalars} instead of {@code ownFilterConjuncts} -- the same
     * {@code ComparisonOperator}-with-{@code Select}-operand detection
     * {@link #extractSubqueryConditions} uses at the top level, reused via
     * {@link #buildScalarSubquery} with {@code innerAlias} as the only
     * valid "outer" alias: it may reference the {@code IN}/{@code EXISTS}
     * subquery's own table, but not the top-level outer query's tables (a
     * doubly-correlated subquery two levels up) -- a deliberate, narrower
     * scope than the top-level case, not attempted here. {@code
     * core.cli.QueryCommand.resolveScalarSubqueries} resolves it the same
     * way it resolves a top-level one, merging the result into this
     * step's own {@code rightPredicate}.
     */
    private static void splitSubqueryWhere(Expression expr, String innerAlias, Set<String> outerAliases,
                                            List<SqlQuery.JoinKeyPair> correlationKeys, List<Expression> ownFilterConjuncts,
                                            List<SqlQuery.ScalarSubquery> outScalars) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            splitSubqueryWhere(grouped.get(0), innerAlias, outerAliases, correlationKeys, ownFilterConjuncts, outScalars);
            return;
        }
        if (expr instanceof AndExpression and) {
            splitSubqueryWhere(and.getLeftExpression(), innerAlias, outerAliases, correlationKeys, ownFilterConjuncts, outScalars);
            splitSubqueryWhere(and.getRightExpression(), innerAlias, outerAliases, correlationKeys, ownFilterConjuncts, outScalars);
            return;
        }
        if (expr instanceof EqualsTo eq
                && eq.getLeftExpression() instanceof Column leftCol && eq.getRightExpression() instanceof Column rightCol) {
            String leftColTable = leftCol.getTable() == null ? null : leftCol.getTable().getName();
            String rightColTable = rightCol.getTable() == null ? null : rightCol.getTable().getName();
            if (innerAlias.equals(leftColTable) && outerAliases.contains(rightColTable)) {
                correlationKeys.add(new SqlQuery.JoinKeyPair(rightColTable, rightCol.getColumnName(), leftCol.getColumnName()));
                return;
            }
            if (innerAlias.equals(rightColTable) && outerAliases.contains(leftColTable)) {
                correlationKeys.add(new SqlQuery.JoinKeyPair(leftColTable, leftCol.getColumnName(), rightCol.getColumnName()));
                return;
            }
        }
        if (expr instanceof ComparisonOperator cmp
                && (cmp.getLeftExpression() instanceof Select || cmp.getRightExpression() instanceof Select)) {
            outScalars.add(buildScalarSubquery(cmp, Set.of(innerAlias)));
            return;
        }
        ownFilterConjuncts.add(expr);
    }

    private static Predicate buildConjunctionPredicate(List<Expression> conjuncts) {
        Predicate result = null;
        for (Expression e : conjuncts) {
            Predicate p = toPredicate(e);
            result = result == null ? p : Predicate.and(result, p);
        }
        return result;
    }

    private static boolean emptyOrNull(List<?> list) {
        return list == null || list.isEmpty();
    }

    /** Walks the same expression shapes {@link #toPredicate} understands, collecting each leaf's table qualifier (or {@code null} if unqualified) instead of building a {@link Predicate}. */
    private static void collectColumnTables(Expression expr, Set<String> out) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            collectColumnTables(grouped.get(0), out);
        } else if (expr instanceof AndExpression and) {
            collectColumnTables(and.getLeftExpression(), out);
            collectColumnTables(and.getRightExpression(), out);
        } else if (expr instanceof OrExpression or) {
            collectColumnTables(or.getLeftExpression(), out);
            collectColumnTables(or.getRightExpression(), out);
        } else if (expr instanceof InExpression in) {
            out.add(columnTable(in.getLeftExpression()));
        } else if (expr instanceof LikeExpression like) {
            out.add(columnTable(like.getLeftExpression()));
        } else if (expr instanceof EqualsTo cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else if (expr instanceof NotEqualsTo cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else if (expr instanceof GreaterThan cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else if (expr instanceof GreaterThanEquals cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else if (expr instanceof MinorThan cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else if (expr instanceof MinorThanEquals cmp) {
            collectComparisonColumnTables(cmp.getLeftExpression(), cmp.getRightExpression(), out);
        } else {
            throw new IllegalArgumentException("Unsupported WHERE expression (no NOT, no IS NULL, no subquery here -- an IN/EXISTS/NOT IN/NOT EXISTS subquery must be top-level AND-combined, not inside OR): " + expr);
        }
    }

    /**
     * The left side is always a column (same assumption {@link #comparison}
     * already makes for the non-join path) — collected unconditionally. The
     * right side is *usually* a literal, but a condition like {@code a.x =
     * b.y} is column-to-column across two tables, which must be caught here
     * (not left to {@link #toPredicate}'s later literal-only assumption) so
     * it's rejected with a clear "belongs in JOIN ... ON" error instead of a
     * confusing "unsupported literal" one from deep inside unrelated code.
     */
    private static void collectComparisonColumnTables(Expression left, Expression right, Set<String> out) {
        out.add(columnTable(left));
        if (right instanceof Column) {
            out.add(columnTable(right));
        }
    }

    private static String columnTable(Expression expr) {
        if (!(expr instanceof Column column)) {
            throw new IllegalArgumentException("Expected a plain column reference: " + expr);
        }
        return column.getTable() == null ? null : column.getTable().getName();
    }

    private static AggregateSpec toAggregateSpec(Function function, SelectItem<?> item) {
        if (item.getAlias() == null) {
            throw new IllegalArgumentException("Aggregate function requires an alias, e.g. "
                    + function.getName() + "(col) AS name: " + function);
        }
        AggregateFunction aggFunction;
        try {
            aggFunction = AggregateFunction.valueOf(function.getName().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unsupported aggregate function '" + function.getName()
                    + "' -- supported: SUM, COUNT, MIN, MAX, AVG (or register it as a UDF via UdfRegistry.register(...))");
        }
        ExpressionList<?> params = function.getParameters();
        // COUNT(*) does not set Function.isAllColumns() in this jsqlparser version/grammar
        // path (confirmed via a real parse) -- it instead shows up as a single parameter
        // of type AllColumns, so that is checked explicitly rather than relying on the flag.
        if (function.isAllColumns() || (params != null && params.size() == 1 && params.get(0) instanceof AllColumns)) {
            throw new IllegalArgumentException(aggFunction + "(*) is not supported -- "
                    + aggFunction + "(column) counts non-null values of that column instead, matching SQL COUNT(column) semantics");
        }
        if (params == null || params.size() != 1 || !(params.get(0) instanceof Column column)) {
            throw new IllegalArgumentException(aggFunction + " requires exactly one plain column argument: " + function);
        }
        return new AggregateSpec(column.getColumnName(), aggFunction, item.getUnquotedAliasName());
    }

    /**
     * Window functions increment 1 -- see {@code execution.WindowFunctionSpec}'s
     * own javadoc for the exact grammar. {@code getWindowElement()} (an
     * explicit {@code ROWS}/{@code RANGE BETWEEN} frame) and {@code
     * getWindowName()} (an {@code OVER <name>} reference to a {@code
     * WINDOW} clause) are both confirmed, via a real parse, to be {@code
     * null} for every plain inline {@code OVER(...)} this increment
     * supports -- each rejected here with a clear error, not silently
     * ignored.
     */
    private static WindowFunctionSpec toWindowFunctionSpec(AnalyticExpression analytic, SelectItem<?> item) {
        if (item.getAlias() == null) {
            throw new IllegalArgumentException("A window function requires an alias, e.g. "
                    + analytic.getName() + "(...) OVER (...) AS name: " + analytic);
        }
        if (analytic.getWindowElement() != null) {
            throw new IllegalArgumentException(
                    "An explicit window frame (ROWS/RANGE BETWEEN ...) is not supported yet: " + analytic);
        }
        if (analytic.getWindowName() != null) {
            throw new IllegalArgumentException("A named window (OVER <window name>) is not supported yet "
                    + "-- write the OVER(...) clause inline: " + analytic);
        }
        if (analytic.isDistinct()) {
            throw new IllegalArgumentException("DISTINCT inside a window function is not supported yet: " + analytic);
        }

        WindowFunction function;
        try {
            function = WindowFunction.valueOf(analytic.getName().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unsupported window function '" + analytic.getName()
                    + "' -- supported: ROW_NUMBER, RANK, DENSE_RANK, SUM, COUNT, AVG, MIN, MAX");
        }

        List<String> partitionBy = new ArrayList<>();
        if (analytic.getPartitionExpressionList() != null) {
            for (Object raw : analytic.getPartitionExpressionList()) {
                if (!(raw instanceof Column column)) {
                    throw new IllegalArgumentException("PARTITION BY only supports plain columns: " + raw);
                }
                partitionBy.add(column.getColumnName());
            }
        }

        List<SortKey> orderBy = new ArrayList<>();
        if (analytic.getOrderByElements() != null) {
            for (OrderByElement element : analytic.getOrderByElements()) {
                Expression orderExpr = element.getExpression();
                if (!(orderExpr instanceof Column column)) {
                    throw new IllegalArgumentException("ORDER BY inside OVER(...) only supports plain columns: " + orderExpr);
                }
                orderBy.add(new SortKey(column.getColumnName(), element.isAsc()));
            }
        }

        if (function.isRanking()) {
            if (analytic.getExpression() != null) {
                throw new IllegalArgumentException(function + " takes no argument: " + analytic);
            }
            if (orderBy.isEmpty()) {
                throw new IllegalArgumentException(function + " requires an ORDER BY inside OVER(...): " + analytic);
            }
            return new WindowFunctionSpec(function, null, partitionBy, orderBy, item.getUnquotedAliasName());
        }

        if (!(analytic.getExpression() instanceof Column column)) {
            throw new IllegalArgumentException(function + " requires exactly one plain column argument: " + analytic);
        }
        return new WindowFunctionSpec(function, column.getColumnName(), partitionBy, orderBy, item.getUnquotedAliasName());
    }

    private static Predicate toPredicate(Expression expr) {
        // A parenthesized grouping, e.g. "(a AND b)", is represented in this
        // jsqlparser version as a ParenthesedExpressionList of size 1 wrapping
        // the inner expression (confirmed via a real parse), not a dedicated
        // "Parenthesis" wrapper -- unwrap it rather than reject valid grouping.
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            return toPredicate(grouped.get(0));
        }
        if (expr instanceof AndExpression and) {
            return Predicate.and(toPredicate(and.getLeftExpression()), toPredicate(and.getRightExpression()));
        }
        if (expr instanceof OrExpression or) {
            return Predicate.or(toPredicate(or.getLeftExpression()), toPredicate(or.getRightExpression()));
        }
        if (expr instanceof InExpression in) {
            if (in.isNot()) {
                throw new IllegalArgumentException("NOT IN is not supported (Predicate has no generic NOT)");
            }
            String column = columnName(in.getLeftExpression());
            if (!(in.getRightExpression() instanceof ExpressionList<?> list)) {
                // Confirmed via a real parse: "col IN (...) OR other" lets IN's grammar
                // production greedily consume the trailing OR/AND as its right-hand
                // expression instead of binding tighter than OR, so the right side ends
                // up as an OrExpression rather than the literal list. This is a genuine
                // jsqlparser precedence quirk, not something this translator can safely
                // repair -- the fix is explicit parentheses around the IN predicate.
                throw new IllegalArgumentException("IN requires a parenthesized literal list immediately "
                        + "after it, but found: " + in.getRightExpression().getClass().getSimpleName()
                        + ". If IN is combined with AND/OR, wrap it in parentheses, e.g. "
                        + "(" + column + " IN (...)) OR (...): " + in);
            }
            List<Comparable<?>> literals = new ArrayList<>();
            for (Expression e : list) {
                literals.add(literal(e));
            }
            return Predicate.in(column, literals);
        }
        if (expr instanceof LikeExpression like) {
            if (like.isNot()) {
                throw new IllegalArgumentException("NOT LIKE is not supported (Predicate has no generic NOT)");
            }
            return Predicate.like(columnName(like.getLeftExpression()), (String) literal(like.getRightExpression()));
        }
        if (expr instanceof EqualsTo cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.EQ, cmp.getRightExpression());
        }
        if (expr instanceof NotEqualsTo cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.NEQ, cmp.getRightExpression());
        }
        if (expr instanceof GreaterThan cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.GT, cmp.getRightExpression());
        }
        if (expr instanceof GreaterThanEquals cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.GTE, cmp.getRightExpression());
        }
        if (expr instanceof MinorThan cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.LT, cmp.getRightExpression());
        }
        if (expr instanceof MinorThanEquals cmp) {
            return comparison(cmp.getLeftExpression(), ComparisonOp.LTE, cmp.getRightExpression());
        }
        throw new IllegalArgumentException("Unsupported WHERE expression (no NOT, no IS NULL, no subquery here -- an IN/EXISTS/NOT IN/NOT EXISTS subquery must be top-level AND-combined, not inside OR): " + expr);
    }

    private static Predicate comparison(Expression left, ComparisonOp op, Expression right) {
        return Predicate.compare(columnName(left), op, literal(right));
    }

    private static String columnName(Expression expr) {
        if (!(expr instanceof Column column)) {
            throw new IllegalArgumentException("Expected a plain column reference: " + expr);
        }
        return column.getColumnName();
    }

    /**
     * {@code HAVING}'s own counterpart of {@link #toPredicate} -- same
     * AND/OR/comparison/IN/LIKE shape, but each "column" side may
     * instead be an aggregate function call (e.g. {@code SUM(amount) >
     * 100}), resolved via {@link #havingColumnName}. {@code allAliases}
     * is {@code null} for the plain, non-join path (bare column names,
     * matching every other dual-path helper in this class); non-null
     * for the join path, so a bare column reference gets the same
     * table-qualification rule every other join-path column reference
     * already enforces.
     */
    private static Predicate toHavingPredicate(Expression expr, List<AggregateSpec> aggregates,
                                                 List<String> groupByColumns, Set<String> allAliases) {
        if (expr instanceof ParenthesedExpressionList<?> grouped && grouped.size() == 1) {
            return toHavingPredicate(grouped.get(0), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof AndExpression and) {
            return Predicate.and(toHavingPredicate(and.getLeftExpression(), aggregates, groupByColumns, allAliases),
                    toHavingPredicate(and.getRightExpression(), aggregates, groupByColumns, allAliases));
        }
        if (expr instanceof OrExpression or) {
            return Predicate.or(toHavingPredicate(or.getLeftExpression(), aggregates, groupByColumns, allAliases),
                    toHavingPredicate(or.getRightExpression(), aggregates, groupByColumns, allAliases));
        }
        if (expr instanceof InExpression in) {
            if (in.isNot()) {
                throw new IllegalArgumentException("NOT IN is not supported in HAVING (Predicate has no generic NOT)");
            }
            String column = havingColumnName(in.getLeftExpression(), aggregates, groupByColumns, allAliases);
            if (!(in.getRightExpression() instanceof ExpressionList<?> list)) {
                throw new IllegalArgumentException("IN requires a parenthesized literal list immediately "
                        + "after it in HAVING, same as WHERE: " + in);
            }
            List<Comparable<?>> literals = new ArrayList<>();
            for (Expression e : list) {
                literals.add(literal(e));
            }
            return Predicate.in(column, literals);
        }
        if (expr instanceof LikeExpression like) {
            if (like.isNot()) {
                throw new IllegalArgumentException("NOT LIKE is not supported in HAVING (Predicate has no generic NOT)");
            }
            return Predicate.like(havingColumnName(like.getLeftExpression(), aggregates, groupByColumns, allAliases),
                    (String) literal(like.getRightExpression()));
        }
        if (expr instanceof EqualsTo cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.EQ, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof NotEqualsTo cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.NEQ, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof GreaterThan cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.GT, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof GreaterThanEquals cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.GTE, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof MinorThan cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.LT, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        if (expr instanceof MinorThanEquals cmp) {
            return havingComparison(cmp.getLeftExpression(), ComparisonOp.LTE, cmp.getRightExpression(), aggregates, groupByColumns, allAliases);
        }
        throw new IllegalArgumentException("Unsupported HAVING expression (no NOT, no IS NULL, no subquery): " + expr);
    }

    private static Predicate havingComparison(Expression left, ComparisonOp op, Expression right,
                                                 List<AggregateSpec> aggregates, List<String> groupByColumns, Set<String> allAliases) {
        return Predicate.compare(havingColumnName(left, aggregates, groupByColumns, allAliases), op, literal(right));
    }

    /**
     * Resolves one side of a {@code HAVING} comparison to the name it
     * will actually have in the already-materialized aggregate output
     * ({@code groupByColumns} ++ each {@code aggregates} entry's own
     * {@code outputName()}) -- the same shape {@code
     * execution.PredicateFilterOperator} reads by column name at
     * execution time.
     *
     * <p>A bare {@link Column} is tried first against every aggregate's
     * {@code outputName()} using its own unqualified name (an aggregate
     * alias is never table-qualified, even in a join), then against
     * {@code groupByColumns} (qualified when {@code allAliases} is
     * non-null, matching every other join-path column reference).
     *
     * <p>A {@link Function} call (e.g. {@code SUM(amount)}) is matched
     * against {@code aggregates} by function + column -- <b>only an
     * aggregate already present in this query's own SELECT list can be
     * referenced</b>; one that isn't (e.g. {@code HAVING COUNT(*) > 5}
     * when {@code COUNT} isn't selected) is rejected with a clear error
     * rather than silently computing an extra, hidden aggregate just for
     * filtering -- deliberately narrower than general SQL, same "named,
     * not silent" boundary convention this class already uses for
     * {@code DISTINCT}/{@code GROUPING SETS} combos elsewhere.
     */
    private static String havingColumnName(Expression expr, List<AggregateSpec> aggregates,
                                             List<String> groupByColumns, Set<String> allAliases) {
        if (expr instanceof Function function) {
            AggregateFunction aggFunction;
            try {
                aggFunction = AggregateFunction.valueOf(function.getName().toUpperCase());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Unsupported aggregate function in HAVING '" + function.getName()
                        + "' -- supported: SUM, COUNT, MIN, MAX, AVG");
            }
            ExpressionList<?> params = function.getParameters();
            if (function.isAllColumns() || (params != null && params.size() == 1 && params.get(0) instanceof AllColumns)) {
                throw new IllegalArgumentException(aggFunction + "(*) in HAVING is not supported, same as SELECT -- "
                        + aggFunction + "(column) instead: " + function);
            }
            if (params == null || params.size() != 1 || !(params.get(0) instanceof Column column)) {
                throw new IllegalArgumentException(aggFunction + " in HAVING requires exactly one plain column argument: " + function);
            }
            String resolvedColumn = allAliases == null ? column.getColumnName() : requireQualifiedColumnName(column, allAliases);
            for (AggregateSpec spec : aggregates) {
                if (spec.function() == aggFunction && spec.column().equalsIgnoreCase(resolvedColumn)) {
                    return spec.outputName();
                }
            }
            throw new IllegalArgumentException("HAVING references " + function + ", which is not one of this "
                    + "query's own SELECT aggregates " + aggregates + " -- referencing an aggregate not already "
                    + "in SELECT is not supported yet; add it to the SELECT list: " + function);
        }
        if (expr instanceof Column column) {
            if (column.getTable() == null) {
                String bareName = column.getColumnName();
                for (AggregateSpec spec : aggregates) {
                    if (spec.outputName().equalsIgnoreCase(bareName)) {
                        return spec.outputName();
                    }
                }
            }
            String resolvedColumn = allAliases == null ? column.getColumnName() : requireQualifiedColumnName(column, allAliases);
            for (String groupByColumn : groupByColumns) {
                if (groupByColumn.equalsIgnoreCase(resolvedColumn)) {
                    return groupByColumn;
                }
            }
            throw new IllegalArgumentException("HAVING column '" + resolvedColumn + "' must be a GROUP BY column "
                    + "or one of this query's own aggregate aliases: " + expr);
        }
        throw new IllegalArgumentException("HAVING only supports a GROUP BY column or an aggregate function call: " + expr);
    }

    private static Comparable<?> literal(Expression expr) {
        if (expr instanceof LongValue v) {
            return v.getValue();
        }
        if (expr instanceof DoubleValue v) {
            return v.getValue();
        }
        if (expr instanceof StringValue v) {
            return v.getValue();
        }
        if (expr instanceof Select) {
            // The common top-level-AND case never reaches here -- extractSubqueryConditions
            // already peels it off into a SqlQuery.ScalarSubquery before toPredicate/literal
            // ever sees it (see buildScalarSubquery). This still fires for one narrower case:
            // a scalar subquery nested inside an OR, same AND-only scope every subquery form
            // in this class shares -- a clear, if less specific, rejection rather than a silent miss.
            throw new IllegalArgumentException("Scalar subqueries (e.g. WHERE x = (SELECT ...)) are not supported "
                    + "inside OR -- must be a top-level AND-combined condition: " + expr);
        }
        throw new IllegalArgumentException("Unsupported literal (expected a number or string): " + expr);
    }

    private static long longLiteral(Expression expr) {
        if (expr instanceof LongValue v) {
            return v.getValue();
        }
        throw new IllegalArgumentException("LIMIT requires an integer literal: " + expr);
    }
}
