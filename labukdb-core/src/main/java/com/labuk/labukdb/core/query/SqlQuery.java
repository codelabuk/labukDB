package com.labuk.labukdb.core.query;

import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.ComputedColumnSpec;
import com.labuk.labukdb.core.execution.GroupingSpec;
import com.labuk.labukdb.core.execution.JoinType;
import com.labuk.labukdb.core.execution.SortKey;
import com.labuk.labukdb.core.execution.WindowFunctionSpec;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.Predicate;

import java.util.List;

/**
 * The result of translating a SQL {@code SELECT} statement — exactly the
 * structures the engine already executes correctly ({@link Predicate},
 * {@link AggregateSpec}, {@link SortKey}), so a caller hands this
 * straight to {@code QueryPlanner}/{@code CombinedQueryExecutor} the same
 * way it would a hand-built request.
 *
 * {@code table} is deliberately just the raw {@code FROM}-clause name —
 * resolving it (a catalog name vs. a raw path) is the caller's job, not
 * this translator's, matching how {@code --table} already works on the
 * CLI.
 *
 * @param baseAlias the base ({@code table}) table's own alias — its own
 *                   name when no explicit {@code AS} alias was written,
 *                   matching real SQL semantics. Only meaningful when
 *                   {@code joins} is non-empty (unqualified single-table
 *                   queries have no alias concept); {@code null} otherwise.
 * @param limit {@code -1} means no {@code LIMIT} clause was present.
 * @param offset {@code OFFSET n} -- {@code 0} when absent (indistinguishable
 *              from an explicit {@code OFFSET 0}, which is observably the
 *              same thing). {@code SqlQueryTranslator} only ever produces a
 *              non-zero value alongside both a real {@code ORDER BY} and a
 *              real {@code LIMIT} in the same query -- an {@code OFFSET}
 *              with no {@code ORDER BY} has no well-defined row order to
 *              skip into (this engine has no stable default order), and an
 *              {@code OFFSET} with no {@code LIMIT} is rejected too, rather
 *              than attempted; both are translation-time errors, not a
 *              silently dropped {@code OFFSET}. Found via differential
 *              testing against SQLite -- {@code LIMIT n OFFSET m} was
 *              parsed but {@code OFFSET} silently ignored, returning the
 *              first {@code n} rows instead of skipping {@code m} first.
 * @param joins empty for every non-join query (every field above keeps
 *              meaning exactly what it already did, and {@code predicate}
 *              is the whole query's {@code WHERE}). Non-empty for a join
 *              of two or more tables (SQL engine Phase 3) — see {@link
 *              JoinStep}'s own javadoc for the real scope boundaries.
 *              When non-empty: {@code columns} holds fully-qualified
 *              output column names (e.g. {@code "a.service"}, matching
 *              {@link net.sf.jsqlparser.schema.Column#getFullyQualifiedName()})
 *              rather than bare names; {@code predicate} is specifically
 *              the <em>base</em> table's own share of the {@code WHERE}
 *              clause (each join step carries its own new table's share
 *              on {@link JoinStep#rightPredicate()} instead) — {@code
 *              null} when the base table had no applicable condition.
 * @param scalarSubqueries SQL engine Phase 4, increment 2: a {@code WHERE
 *              x OP (SELECT ...)} comparison against a subquery that must
 *              be run and its single value substituted before the outer
 *              plan can be built — {@code core.cli.QueryCommand}'s job,
 *              not this translator's (no {@code TableFormat} access
 *              here). Always empty by the time anything downstream of
 *              {@code QueryCommand.resolveScalarSubqueries} sees this
 *              record; every resolved value ends up merged into {@code
 *              predicate} or the matching {@link JoinStep#rightPredicate()}
 *              instead.
 * @param derivedFrom a derived table (<code>FROM (SELECT ...) AS alias</code>)
 *              — when non-null, {@code table}/{@code joins} are both
 *              meaningless (always {@code null}/empty) and every other
 *              field here (columns, predicate, groupBy, aggregates,
 *              orderBy, limit) is this <em>outer</em> query's own share,
 *              applied against {@code derivedFrom}'s already-materialized
 *              result rather than real files — {@code
 *              core.cli.QueryCommand} resolves {@code derivedFrom} first
 *              (the exact same machinery a {@code UNION} branch already
 *              gets), then applies this record's own predicate/aggregate/
 *              sort/limit on top, via the new {@code
 *              execution.PredicateFilterOperator} for the predicate step
 *              specifically (nothing else in this engine evaluates a
 *              {@link Predicate} against an already-decoded, in-memory
 *              result — every other {@code WHERE} reaches a real Parquet
 *              decode instead). Deliberately scoped to the base position
 *              only for now: a derived table combined with an explicit
 *              {@code JOIN} (on either side) is rejected at translation
 *              time with a clear error, not attempted — see {@code
 *              SqlQueryTranslator}'s own javadoc.
 * @param computedColumns SQL engine, computed {@code SELECT} expressions
 *              increment 1: a {@code SELECT} item that's an arithmetic
 *              expression over columns/numeric literals rather than a
 *              bare column or aggregate, e.g. {@code a + b AS sum} — see
 *              {@code execution.ComputedExpr}'s own javadoc for the exact
 *              grammar supported. Never combined with {@code
 *              groupByColumns}/{@code aggregates} (rejected at translation
 *              time). Execution support is deliberately narrower than
 *              parsing: {@code core.cli.QueryCommand} only wires this up
 *              for a top-level single-table or join query; a UNION
 *              branch, a derived table's inner query, or a derived
 *              table's own outer query all reject a non-empty list here
 *              with a clear error at execution time instead of silently
 *              dropping the computed columns — a deliberately narrower
 *              scope than parsing alone would suggest, not an oversight.
 * @param windowFunctions window functions increment 1: a SELECT item
 *              shaped {@code <function>(...) OVER (PARTITION BY ... ORDER
 *              BY ...)} — see {@code execution.WindowFunctionSpec}'s own
 *              javadoc for the exact grammar supported (no explicit frame
 *              clause, no named window). Never combined with {@code
 *              groupByColumns}/{@code aggregates}/{@code computedColumns}
 *              (rejected at translation time, same discipline as {@code
 *              computedColumns}'s own rule above). Narrower still than
 *              {@code computedColumns}: always empty for a join-shaped
 *              query (including one that only took the join-shaped path
 *              because of an {@code IN}/{@code EXISTS}/scalar subquery in
 *              {@code WHERE} — rejected at translation time, not just
 *              execution time, since a window function's own correctness
 *              never depends on {@code TableFormat} access the way a
 *              scalar subquery's resolution does). {@code
 *              core.cli.QueryCommand} additionally rejects a non-empty
 *              list here for a UNION branch or a derived table's inner or
 *              outer query, mirroring {@code computedColumns}'s identical
 *              execution-time boundary.
 * @param groupingSets {@code GROUPING SETS}/{@code CUBE}/{@code ROLLUP}
 *              (SQL engine increment): empty for an ordinary {@code GROUP
 *              BY} (the historical, still-default shape -- {@code
 *              groupByColumns} keeps meaning exactly what it always did).
 *              Non-empty means multiple grouping sets were named, each
 *              entry a subset of {@code groupByColumns} (which becomes the
 *              deduplicated union of every entry here instead of a single
 *              flat list) -- see {@code core.logical.Aggregate}'s own
 *              javadoc for the execution side. Supported for a plain
 *              single-table query, a {@code JOIN}, and a {@code UNION}
 *              branch (each branch materializes independently regardless);
 *              rejected at translation time for a derived table's outer
 *              query or a scalar subquery's inner query, the same
 *              "narrower execution scope than parsing, named not silent"
 *              boundary {@code computedColumns}/{@code windowFunctions}
 *              already use above.
 * @param groupingFunctions {@code GROUPING(col)}/{@code GROUPING_ID(col,
 *              ...)} SELECT items -- see {@code execution.GroupingSpec}'s
 *              own javadoc. Always empty when {@code groupingSets} is
 *              empty (translation time rejects one without the other,
 *              same as {@code computedColumns} without {@code
 *              groupByColumns}).
 * @param lateralJoin {@code FROM base, LATERAL (SELECT ...) AS alias} /
 *              {@code CROSS JOIN LATERAL (...)} / {@code LEFT JOIN
 *              LATERAL (...) ON true} -- see {@link LateralJoin}'s own
 *              javadoc. {@code null} for every other query shape;
 *              mutually exclusive with {@code joins} and {@code
 *              derivedFrom} (never both non-empty/non-null). When
 *              non-null, {@code table}/{@code baseAlias} name the
 *              <em>outer</em> (left) table -- same convention a join-
 *              shaped query already uses for its base table -- and
 *              {@code columns} holds fully-qualified names (either
 *              {@code baseAlias.col} or the lateral subquery's own
 *              alias-qualified column), same convention {@code joins}
 *              already uses.
 * @param recursiveCte {@code WITH RECURSIVE alias [(cols)] AS (anchor
 *              UNION ALL recursive) SELECT ... FROM alias ...} -- see
 *              {@link RecursiveCte}'s own javadoc. {@code null} for
 *              every other query shape; mutually exclusive with {@code
 *              joins}/{@code derivedFrom}/{@code lateralJoin}. When
 *              non-null, {@code table}/{@code joins} are both
 *              meaningless (always {@code null}/empty, same convention
 *              {@code derivedFrom} already uses) and {@code baseAlias}
 *              is the CTE's own name -- every other field here is this
 *              <em>outer</em> query's own share, applied against the
 *              CTE's fully-resolved (fixed-point) result exactly the way
 *              a derived table's outer query already applies on top of
 *              {@code derivedFrom}'s materialized result.
 * @param distinct {@code SELECT DISTINCT} -- {@code true} only for the
 *              plain single-table path and the join path (explicit
 *              {@code JOIN} or an {@code IN}/{@code EXISTS}-derived
 *              one); rejected with a clear error at translation time
 *              for a derived table, a {@code LATERAL} join, {@code WITH
 *              RECURSIVE}, a {@code UNION} branch, or a scalar
 *              subquery, rather than silently ignored -- see {@code
 *              SqlQueryTranslator}'s own javadoc. Deduplication is
 *              whole-row, over the query's final projected output
 *              columns, applied after any {@code GROUP BY}/aggregate
 *              and before {@code ORDER BY}/{@code LIMIT} (standard SQL
 *              order) -- see {@code core.execution.RowDeduplicator}.
 * @param having {@code HAVING <condition>} -- a post-aggregate filter,
 *              {@code null} when absent. Real support (not silently
 *              dropped, bug-table #3) is scoped to exactly the same two
 *              shapes {@code distinct} above supports for the same
 *              reason: the plain single-table path and the join path.
 *              Rejected with a clear error at translation time for a
 *              derived table's outer query, a {@code LATERAL} join,
 *              {@code WITH RECURSIVE}'s outer query, a {@code UNION}
 *              branch, or a scalar subquery. Every column reference
 *              inside {@code having} is already resolved at translation
 *              time to one of this query's own {@code groupByColumns}
 *              entries or one of its {@code aggregates}' {@code
 *              outputName}s -- an aggregate referenced in {@code HAVING}
 *              that isn't already one of this query's own {@code
 *              aggregates} (e.g. {@code HAVING COUNT(*) > 5} when
 *              {@code COUNT} isn't in {@code SELECT}) is rejected at
 *              translation time rather than computing an extra, hidden
 *              aggregate just for filtering -- see {@code
 *              SqlQueryTranslator#havingColumnName}'s own javadoc.
 *              Applied by {@code core.execution.PredicateFilterOperator}
 *              against the already-materialized aggregate output,
 *              immediately after {@code GROUP BY}/aggregate computation
 *              and before {@code distinct}/{@code ORDER BY}/{@code
 *              LIMIT} (standard SQL order).
 * @param columnAliases bug table #16; parallel to {@code columns}, same
 *              size, same order — entry {@code i} is the {@code AS}
 *              alias written for a plain {@code Column} SELECT item at
 *              that position, or {@code null} when none was written
 *              (the common case). Aggregates/computed columns/window
 *              functions already carry their own alias on their own
 *              spec's {@code outputName()} (required for an aggregate,
 *              optional defaulting to {@code null} for the others) — this
 *              field exists only because a bare {@code Column} SELECT
 *              item had nowhere to put one: {@code columns} itself holds
 *              the *source* name, needed verbatim for decode-time
 *              projection pushdown and for every later clause's own
 *              column lookups, so the alias can't simply replace it
 *              there. Applied as the very last step before a result is
 *              printed or handed to a caller — see {@code
 *              QueryCommand#applyColumnAliases}'s own javadoc — never
 *              earlier, since {@code HAVING}/window functions/{@code
 *              DISTINCT}/{@code ORDER BY} all still look {@code columns}
 *              up by its source name.
 */
public record SqlQuery(String table, String baseAlias, List<String> columns, Predicate predicate,
                        List<String> groupByColumns, List<AggregateSpec> aggregates,
                        List<SortKey> orderBy, long limit, long offset, List<JoinStep> joins,
                        List<ScalarSubquery> scalarSubqueries, SqlQuery derivedFrom,
                        List<ComputedColumnSpec> computedColumns, List<WindowFunctionSpec> windowFunctions,
                        List<List<String>> groupingSets, List<GroupingSpec> groupingFunctions,
                        LateralJoin lateralJoin, RecursiveCte recursiveCte, boolean distinct, Predicate having,
                        List<String> columnAliases) {

    /**
     * One step of a left-deep join chain: joins the table/alias
     * accumulated by every prior step (or the base table, for the first
     * step) against {@code rightTable}. {@code keys} pairs are physical,
     * unqualified column names (the alias is a SQL-level concept only —
     * see {@code SqlQueryTranslator} and {@code core.logical}'s own
     * javadoc for why it never reaches the physical reader).
     *
     * {@code rightPredicate} is this step's new table's own share of the
     * {@code WHERE} clause, already determined safe to evaluate before
     * this join (see {@code SqlQueryTranslator#classifyPredicateSafety} for
     * the exact rule — a predicate on the non-preserved side of an
     * outer join, or on either side of a {@code FULL} join, is rejected
     * at translation time instead, never silently pushed somewhere
     * unsafe). {@code null} when that table had no applicable condition.
     *
     * {@code type} is exactly as parsed — {@code RIGHT} included. It
     * reaches {@code core.logical.Join#type()} unchanged, too; {@code
     * RIGHT} is only ever resolved at the very end, inside {@code
     * core.execution.HashJoinOperator} (which delegates it to its {@code
     * LEFT} implementation with every argument swapped) — see that
     * class's own javadoc for why keeping the tree's left/right shape a
     * simple, unambiguous invariant was worth not canonicalizing earlier.
     *
     * {@code scalarSubqueries} is a scalar subquery found inside THIS
     * step's own subquery filter — only possible for a {@code SEMI}/
     * {@code ANTI} step built from {@code IN}/{@code EXISTS} (see {@code
     * SqlQueryTranslator#splitSubqueryWhere}), e.g. {@code EXISTS (SELECT
     * 1 FROM b WHERE b.id = a.id AND b.x = (SELECT MAX(c.y) FROM c))} —
     * scoped to {@code rightAlias} as its own "outer" table. Always empty
     * for an explicit {@code JOIN} step, and always empty by the time
     * anything downstream of {@code core.cli.QueryCommand.resolveScalarSubqueries}
     * sees this record, same convention as {@link SqlQuery#scalarSubqueries()}.
     */
    /**
     * @param residualConditions non-equi {@code ON} conditions (e.g.
     *              {@code a.amount > b.threshold}) AND-combined with
     *              {@code keys} — see {@link JoinResidualCondition}'s own
     *              javadoc. Always empty for a {@code SEMI}/{@code ANTI}/
     *              {@code NOT_IN} step (an {@code IN}/{@code EXISTS}
     *              subquery's correlation is always a plain equality).
     */
    public record JoinStep(JoinType type, String rightTable, String rightAlias,
                            List<JoinKeyPair> keys, Predicate rightPredicate,
                            List<ScalarSubquery> scalarSubqueries,
                            List<JoinResidualCondition> residualConditions) {
    }

    /**
     * One {@code ON a.x = b.y} equality. {@code rightColumn} is always a
     * bare physical column name (this step's new table has never been
     * joined before). {@code leftColumn} is also bare, but {@code
     * leftTableAlias} names which already-known table (the base table,
     * or any earlier step's new table) it actually belongs to — needed
     * because a 3+-way join's step can key against any table introduced
     * so far, not just the one immediately before it. See {@code
     * core.logical.LogicalPlanBuilder}'s own javadoc for how this
     * resolves into the bare-vs-alias-qualified name {@code
     * core.execution.HashJoinOperator} actually looks up.
     */
    public record JoinKeyPair(String leftTableAlias, String leftColumn, String rightColumn) {
    }

    /**
     * One {@code ON a.x OP b.y} non-equi comparison (SQL engine Phase 3,
     * non-equi increment) — {@code <}/{@code <=}/{@code >}/{@code >=}/
     * {@code !=}, AND-combined alongside at least one {@link JoinKeyPair}
     * equality in the same {@code ON} clause (a purely non-equi {@code ON},
     * with zero equi conditions, is rejected at translation time — {@code
     * core.execution.HashJoinOperator} has no nested-loop fallback, only
     * ever a hash probe). Same alias convention as {@code JoinKeyPair}:
     * {@code rightColumn} is always bare (this step's new table); {@code
     * leftColumn} is bare too, qualified by {@code leftTableAlias} naming
     * which already-known table it belongs to. Evaluated by {@code
     * HashJoinOperator} against each equi-matched candidate pair, after the
     * hash probe and before any type-specific emission decision — never
     * pushed into file-stats pruning (it compares two columns, not a
     * column against a constant, so none of the existing {@code Predicate}-
     * shaped range-pruning machinery applies to it).
     */
    public record JoinResidualCondition(String leftTableAlias, String leftColumn, ComparisonOp op, String rightColumn) {
    }

    /**
     * {@code outerTableAlias.outerColumn OP (SELECT ...)}. {@code
     * innerQuery} is a fully ordinary, already-translated {@link
     * SqlQuery} — translated with zero awareness of the outer query's
     * aliases, so a correlated reference (a column that doesn't belong
     * to the subquery's own table) fails {@code innerQuery}'s own
     * translation with the same "doesn't match any known table" error
     * every other path already throws, not a special case here.
     * {@code innerQuery} may itself have {@code scalarSubqueries} of its
     * own (arbitrary nesting) — {@code QueryCommand.resolveScalarSubqueries}
     * handles that recursively, not this record.
     */
    public record ScalarSubquery(String outerTableAlias, String outerColumn, ComparisonOp op, SqlQuery innerQuery) {
    }

    /**
     * {@code LATERAL (SELECT ...)} in {@code FROM}/a join: the subquery may
     * reference the outer table's columns (unlike an ordinary derived
     * table, whose inner query is translated with zero awareness of
     * anything outside it), and is logically re-evaluated once per outer
     * row -- a genuinely different execution shape from every {@code
     * JoinStep} (always a {@code HashJoinOperator} build/probe over a
     * fully, independently materialized table), needed specifically
     * because the common motivating case (the lateral subquery's own
     * {@code ORDER BY ... LIMIT n}, e.g. "top 3 orders per customer") is a
     * per-correlated-group windowing operation no flat hash join can
     * express -- a lateral subquery with no {@code ORDER BY}/{@code LIMIT}
     * of its own is observably identical to an ordinary equi-{@code JOIN}
     * and gains nothing from this path.
     *
     * {@code core.cli.QueryCommand} executes this as a real nested-loop
     * join: the inner table is decoded and {@code innerQuery.predicate()}
     * applied exactly once (a genuine optimization -- that part never
     * depends on which outer row is current), then for each outer row,
     * {@code core.execution.PredicateFilterOperator} applies {@code
     * correlationKeys} as an equality filter against that one already-
     * materialized result and {@code core.execution.SortLimitOperator}
     * applies {@code innerQuery.orderBy()}/{@code innerQuery.limit()} --
     * explicitly O(outer row count) in-memory filter/sort/limit passes,
     * not a rewrite into a single hash join (no decorrelation attempted).
     *
     * <b>Scope, stated plainly:</b> exactly one lateral step, immediately
     * following a single base table, with no other explicit {@code JOIN}
     * in the same query (rejected at translation time) -- see {@code
     * SqlQueryTranslator#translateLateralJoin}'s own javadoc for the full
     * list of narrower-than-general-SQL boundaries (the lateral
     * subquery's own shape, the outer query's {@code WHERE}/aggregate
     * restrictions).
     *
     * @param outerAlias the outer (base) table's own alias.
     * @param innerQuery the lateral subquery, already translated as an
     *              ordinary single-table {@code SqlQuery} -- its {@code
     *              predicate}/{@code orderBy}/{@code limit} are exactly
     *              what the subquery's own {@code WHERE} (minus the
     *              correlation conjunct(s), already extracted into {@code
     *              correlationKeys})/{@code ORDER BY}/{@code LIMIT} said.
     * @param correlationKeys one entry per {@code inner.col = outer.col}
     *              equality found in the subquery's own {@code WHERE} --
     *              same {@code (outerAlias, outerColumn, innerColumn)}
     *              shape {@link JoinKeyPair} already uses, found via
     *              {@code SqlQueryTranslator#splitSubqueryWhere}. Never
     *              empty (a lateral subquery with no correlation at all is
     *              rejected at translation time, same rule {@code EXISTS}
     *              already enforces).
     * @param preserveOuterRows {@code true} for {@code LEFT JOIN LATERAL}
     *              (an outer row with zero matching inner rows still
     *              appears once, every inner column {@code NULL} --
     *              same widening idea {@code core.execution.AggregateOperator
     *              .aggregateWithGroupingSets} already uses for an omitted
     *              grouping-set column); {@code false} for {@code CROSS
     *              JOIN LATERAL} / the comma-join form (such an outer row
     *              is dropped entirely).
     */
    public record LateralJoin(String outerAlias, SqlQuery innerQuery,
                               List<JoinKeyPair> correlationKeys, boolean preserveOuterRows) {
    }

    /**
     * {@code WITH RECURSIVE alias [(cols)] AS (anchor UNION ALL recursive)
     * SELECT ... FROM alias ...} -- a genuine fixed-point iteration, not
     * expressible as any existing {@code JoinStep}/{@code LateralJoin}
     * shape: {@code core.cli.QueryCommand} evaluates {@code anchor} once,
     * then repeatedly re-evaluates {@code recursiveQuery} against only the
     * <em>previous iteration's new rows</em> (semi-naive evaluation --
     * standard and efficient, avoids re-deriving the same rows every pass)
     * until an iteration produces zero new rows (the fixed point) or a
     * fixed safety cap is hit (a clear error, not an infinite loop, for a
     * cyclic/non-terminating recursion).
     *
     * <b>Scope, stated plainly:</b> this is specifically "traverse a self-
     * referencing hierarchy/graph table" -- the other classic recursive-CTE
     * idiom, a counting sequence built from a computed increment like
     * {@code n + 1 AS n}, needs a computed SELECT expression in the
     * recursive branch to actually advance each iteration; without one, a
     * self-reference-only branch (no {@code JOIN} against a real table)
     * can only ever re-filter the same unchanging rows, which is useless,
     * not merely limited -- so that idiom, and a {@code JOIN}-less
     * recursive branch generally, are rejected at translation time rather
     * than silently accepted into a pattern that can't terminate
     * meaningfully.
     * <ul>
     *   <li>Exactly one {@code WithItem}, and it must be {@code RECURSIVE}
     *       -- multiple CTEs, or a non-recursive {@code WITH}, are
     *       rejected at translation time (a non-recursive {@code WITH} is
     *       a separate, simpler feature this item doesn't attempt).</li>
     *   <li>The CTE body must be exactly {@code anchor UNION ALL
     *       recursive} -- two branches, {@code UNION ALL} only (plain
     *       {@code UNION}'s per-iteration dedup would complicate the fixed
     *       point and isn't attempted), no {@code INTERSECT}/{@code
     *       EXCEPT}.</li>
     *   <li>The anchor must not reference the CTE's own name -- an
     *       ordinary single-table query with bare columns only, no
     *       {@code JOIN}/{@code GROUP BY}/aggregate/window function/
     *       computed expression.</li>
     *   <li>The recursive branch references the CTE's own name exactly
     *       once, as one side of exactly one equi-{@code JOIN} against a
     *       real table (the hierarchy/graph-traversal shape) -- bare
     *       columns only, same restrictions as the anchor (no {@code
     *       GROUP BY}/aggregate/window function/computed expression/non-
     *       equi residual condition).</li>
     *   <li>The outer query ({@code SELECT ... FROM alias ...}) follows
     *       the exact same bare-column, no-{@code JOIN} restriction a
     *       derived table's outer query already uses -- {@code WHERE}/
     *       {@code GROUP BY}/aggregates/{@code ORDER BY}/{@code LIMIT} are
     *       all allowed on top of the fully-resolved CTE result.</li>
     * </ul>
     *
     * @param cteAlias the CTE's own declared name -- what both the
     *              recursive branch and the outer query reference as a
     *              table name.
     * @param outputColumns the CTE's own column names, in order -- the
     *              explicit {@code alias(col1, col2, ...)} list if given,
     *              else the anchor's own resolved column names. Every
     *              frontier (including the anchor's own first one) is
     *              renamed to exactly this list before being fed back into
     *              the recursive branch or appended to the accumulated
     *              result, so the recursive branch's own bare column
     *              references always resolve against these names.
     * @param anchorTableQuery an ordinary, already-translated single-table
     *              {@link SqlQuery} (bare {@code columns()}, matching
     *              {@code outputColumns} positionally).
     * @param recursiveQuery an ordinary, already-translated join-shaped
     *              {@link SqlQuery} -- one side is {@code cteAlias},
     *              {@code columns()} alias-qualified, matching {@code
     *              outputColumns} positionally. {@code core.cli.QueryCommand}
     *              substitutes the current frontier for whichever side
     *              names {@code cteAlias} -- it is never resolved against
     *              the catalog.
     */
    public record RecursiveCte(String cteAlias, List<String> outputColumns,
                                 SqlQuery anchorTableQuery, SqlQuery recursiveQuery) {
    }
}
