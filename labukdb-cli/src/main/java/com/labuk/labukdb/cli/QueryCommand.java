package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import com.labuk.labukdb.core.execution.AggregateOperator;
import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.CombinedQueryExecutor;
import com.labuk.labukdb.core.execution.ComputedColumnOperator;
import com.labuk.labukdb.core.execution.ComputedColumnSpec;
import com.labuk.labukdb.core.execution.ComputedExpr;
import com.labuk.labukdb.core.execution.DecodeThreadPool;
import com.labuk.labukdb.core.execution.FileScan;
import com.labuk.labukdb.core.execution.GroupingSpec;
import com.labuk.labukdb.core.execution.HashJoinOperator;
import com.labuk.labukdb.core.execution.JoinType;
import com.labuk.labukdb.core.execution.ParallelFutures;
import com.labuk.labukdb.core.execution.PredicateFilterOperator;
import com.labuk.labukdb.core.execution.ResidualCondition;
import com.labuk.labukdb.core.execution.RowDeduplicator;
import com.labuk.labukdb.core.execution.SortKey;
import com.labuk.labukdb.core.execution.SortLimitOperator;
import com.labuk.labukdb.core.execution.WindowFunctionOperator;
import com.labuk.labukdb.core.format.DataFileRef;
import com.labuk.labukdb.core.format.DeltaTableFormat;
import com.labuk.labukdb.core.format.DetectedFormat;
import com.labuk.labukdb.core.format.NormalizedSnapshot;
import com.labuk.labukdb.core.format.TableFormat;
import com.labuk.labukdb.core.log.Snapshot;
import com.labuk.labukdb.core.log.SnapshotManager;
import com.labuk.labukdb.core.log.action.AddFile;
import com.labuk.labukdb.core.logical.LogicalPlan;
import com.labuk.labukdb.core.logical.LogicalPlanBuilder;
import com.labuk.labukdb.core.logical.LogicalPlanExecutor;
import com.labuk.labukdb.core.logical.JoinCostModel;
import com.labuk.labukdb.core.logical.JoinExecution;
import com.labuk.labukdb.core.logical.JoinOrderPlanner;
import com.labuk.labukdb.core.logical.ResolvedScan;
import com.labuk.labukdb.core.logical.RuleBasedOptimizer;
import com.labuk.labukdb.core.logical.TableScan;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.NormalizedScanPlan;
import com.labuk.labukdb.core.planner.PartitionValueSubstituter;
import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.planner.QueryPlanner;
import com.labuk.labukdb.core.planner.ScanPlan;
import com.labuk.labukdb.core.query.SqlQuery;
import com.labuk.labukdb.core.query.SqlQueryTranslator;
import com.labuk.labukdb.core.query.SqlStatement;
import com.labuk.labukdb.core.storage.TableLocation;
import com.labuk.labukdb.iceberg.IcebergRestConfiguration;
import com.labuk.labukdb.iceberg.IcebergRestLocation;
import com.labuk.labukdb.iceberg.IcebergTableFormat;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

/**
 * {@code delta-cli query --table <name-or-path> [options]}
 * {@code delta-cli query --sql "<SELECT statement>"}
 *
 * Runs a query directly through log/planner/decode, in-process — no Flight
 * server needed. Exercises exactly the same engine {@code LabukDbFlightProducer}
 * calls, just without gRPC in between. The {@code --sql} path reuses the same
 * {@link CombinedQueryExecutor} Flight's combine-mode {@code DoGet} uses, so
 * {@code GROUP BY}/{@code ORDER BY}/{@code LIMIT} behave identically here.
 */
final class QueryCommand {

    private QueryCommand() {
    }

    static void run(String[] args) throws Exception {
        CliArgs parsed = CliArgs.parse(args);
        if (parsed == null) {
            CliArgs.printUsage();
            System.exit(1);
            return;
        }

        if (parsed.sql != null) {
            runSql(parsed);
            return;
        }

        TableCatalog catalog = TableCatalog.atDefaultLocation();
        String raw = catalog.resolve(parsed.table).orElse(parsed.table);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            if (IcebergRestLocation.isRestUri(raw)) {
                runIceberg(openIcebergRest(raw), raw, parsed.predicate, parsed.columns, List.of(), List.of(),
                        List.of(), -1, parsed.limit > 0 ? parsed.limit : Integer.MAX_VALUE, parsed.limit,
                        parsed.version, parsed.asOf, allocator);
                return;
            }

            TableLocation tableRoot = TableResolver.resolve(parsed.table, catalog);
            if (DetectedFormat.detect(tableRoot) == DetectedFormat.ICEBERG) {
                runIceberg(new IcebergTableFormat(tableRoot), tableRoot.toString(), parsed.predicate, parsed.columns,
                        List.of(), List.of(), List.of(), -1,
                        parsed.limit > 0 ? parsed.limit : Integer.MAX_VALUE, parsed.limit,
                        parsed.version, parsed.asOf, allocator);
                return;
            }

            SnapshotManager snapshotManager = SnapshotManager.forLocation(tableRoot);
            Snapshot snapshot = resolveSnapshot(snapshotManager, parsed.version, parsed.asOf);

            ScanPlan plan = new QueryPlanner().plan(snapshot, parsed.predicate, parsed.columns);
            printTableAndFileSummary(tableRoot, snapshot, plan);
            scanAndPrintPerFile(tableRoot, plan, allocator, parsed.limit > 0 ? parsed.limit : Integer.MAX_VALUE,
                    parsed.limit);
        }
    }

    /**
     * {@code --sql}: {@link SqlQueryTranslator} gives the exact {@link Predicate}/
     * {@link AggregateSpec}/{@link SortKey} structures the engine already
     * executes correctly. {@link LogicalPlanBuilder}/{@link RuleBasedOptimizer}/
     * {@link LogicalPlanExecutor} (new — see {@code core.logical}'s own
     * javadoc for the full SQL-engine-architecture Phase 1 writeup) resolve
     * the query against whichever table format is actually at the table
     * name — one path for Delta, Iceberg, and REST-catalog Iceberg alike,
     * replacing what used to be three separately-duplicated branches here.
     * A plain {@code SELECT}+{@code WHERE} (no {@code GROUP BY}/aggregates/
     * {@code ORDER BY}/{@code LIMIT}) reuses the existing per-file streaming
     * scan, for *either* format now (previously only Delta did this —
     * Iceberg always fully materialized via {@link CombinedQueryExecutor}
     * regardless of need); anything needing cross-file combination goes
     * through {@link CombinedQueryExecutor} — same {@code combineMode}
     * trigger {@code LabukDbFlightProducer} uses, for the same reason
     * (those can't be answered correctly file-by-file). Unlike
     * {@code --limit} (which defaults to capping output at 50 rows), a bare
     * SQL {@code SELECT} with no {@code LIMIT} clause prints every matching
     * row — that is what "no LIMIT" means in SQL, and silently capping it
     * would misrepresent the result.
     */
    private static void runSql(CliArgs parsed) throws Exception {
        SqlStatement statement = SqlQueryTranslator.translateAny(parsed.sql);
        TableCatalog catalog = TableCatalog.atDefaultLocation();

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            if (statement instanceof SqlStatement.Union union) {
                runSqlUnion(union, catalog, parsed, allocator);
                return;
            }
            SqlQuery rawQuery = ((SqlStatement.Single) statement).query();
            if (rawQuery.derivedFrom() != null) {
                runSqlDerivedTable(rawQuery, catalog, parsed, allocator);
                return;
            }
            if (rawQuery.lateralJoin() != null) {
                runSqlLateral(rawQuery, catalog, parsed, allocator);
                return;
            }
            if (rawQuery.recursiveCte() != null) {
                runSqlRecursiveCte(rawQuery, catalog, parsed, allocator);
                return;
            }
            Optional<SqlQuery> resolvedQuery = resolveScalarSubqueries(rawQuery, catalog, parsed, allocator);
            if (resolvedQuery.isEmpty()) {
                // SQL engine Phase 4 increment 2: a scalar subquery resolved
                // to zero rows (or a NULL value) -- "x OP NULL" is never
                // true for any comparison operator, so the whole outer
                // query is unconditionally zero rows, same observable
                // result standard SQL's three-valued logic produces.
                System.out.println("0 row(s)");
                return;
            }
            SqlQuery query = resolvedQuery.get();
            if (!query.joins().isEmpty()) {
                query = reorderJoinsForCost(query, catalog, parsed);
            }
            LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

            if (!query.joins().isEmpty()) {
                runSqlJoin(query, plan, catalog, parsed, allocator);
                return;
            }

            ResolvedTable resolvedTable = resolveTableFormat(query.table(), catalog);
            ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, resolvedTable.format(),
                    resolvedTable.dataFileRoot(), parsed.version, parsed.asOf);
            printResolvedSummary(resolvedTable.displayName(), resolvedTable.versionLabel(), resolved);

            if (resolved.files().isEmpty()) {
                System.out.println("0 row(s)");
                return;
            }

            boolean hasComputedColumns = !query.computedColumns().isEmpty();
            boolean hasWindowFunctions = !query.windowFunctions().isEmpty();
            boolean distinct = query.distinct();
            if (resolved.needsCombine() || hasComputedColumns || hasWindowFunctions || distinct) {
                List<String> groupByColumns = resolved.aggregate() != null
                        ? resolved.aggregate().groupByColumns() : List.of();
                List<AggregateSpec> aggregates = resolved.aggregate() != null
                        ? resolved.aggregate().aggregates() : List.of();
                List<List<String>> groupingSets = resolved.aggregate() != null
                        ? resolved.aggregate().groupingSets() : List.of();
                List<GroupingSpec> groupingFunctions = resolved.aggregate() != null
                        ? resolved.aggregate().groupingFunctions() : List.of();
                // Window functions, DISTINCT, and HAVING all need the full,
                // unsorted, unlimited combined result before their own
                // transform runs: ranking/running values depend on every
                // matching row (see WindowFunctionOperator's own javadoc for
                // why), DISTINCT must dedupe the final projected rows before
                // ORDER BY/LIMIT apply (standard SQL order) -- deduping after
                // a LIMIT would silently under-count -- and HAVING must filter
                // groups before ORDER BY/LIMIT too, for the same reason (a
                // LIMIT applied first, inside CombinedQueryExecutor, could
                // keep only groups HAVING was about to filter out anyway,
                // silently returning fewer rows than the correct result).
                // query.windowFunctions() is never combined with GROUP BY/
                // aggregates (rejected at translation time), so groupByColumns/
                // aggregates above are always empty here regardless.
                boolean deferSortLimit = hasWindowFunctions || distinct || query.having() != null;
                List<SortKey> sortKeys = deferSortLimit ? List.of()
                        : resolved.sort() != null ? resolved.sort().sortKeys() : List.of();
                long limitValue = deferSortLimit ? -1
                        : resolved.limit() != null ? resolved.limit().limit() : -1;
                long offsetValue = deferSortLimit || resolved.limit() == null ? 0 : resolved.limit().offset();

                try (VectorSchemaRoot combined = new CombinedQueryExecutor().execute(resolved.files(),
                        resolved.columns(), groupByColumns, groupingSets, aggregates, groupingFunctions,
                        sortKeys, limitValue, offsetValue, allocator)) {
                    VectorSchemaRoot result = hasComputedColumns
                            ? new ComputedColumnOperator().project(combined, query.columns(), query.computedColumns(), allocator)
                            : combined;
                    try {
                        if (query.having() != null) {
                            // HAVING filters the already-aggregated rows (groupByColumns
                            // ++ aggregate outputs), before DISTINCT/ORDER BY/LIMIT
                            // (standard SQL order) -- never combined with computed
                            // columns or window functions (translation-time rejection),
                            // so `result` here is always just `combined` itself.
                            VectorSchemaRoot filtered = new PredicateFilterOperator().filter(result, query.having(), allocator);
                            if (result != combined) {
                                result.close();
                            }
                            result = filtered;
                            // DISTINCT isn't combined with HAVING here (mutually
                            // exclusive at this point would be wrong -- they DO
                            // compose, see SqlQuery.having's own javadoc), but when
                            // it's absent, ORDER BY/LIMIT was deferred above and has
                            // nowhere else left to apply -- the DISTINCT block below
                            // handles it instead when DISTINCT is present, running on
                            // this already-HAVING-filtered result in turn.
                            if (!distinct && (!query.orderBy().isEmpty() || query.limit() >= 0)) {
                                VectorSchemaRoot sorted = new SortLimitOperator()
                                        .sortAndLimit(filtered, query.orderBy(), query.limit(), query.offset(), allocator);
                                filtered.close();
                                result = sorted;
                            }
                        }
                        if (hasWindowFunctions) {
                            VectorSchemaRoot windowed = new WindowFunctionOperator()
                                    .apply(result, query.columns(), query.windowFunctions(), allocator);
                            result = windowed;
                            // DISTINCT isn't combined with window functions here
                            // (translation never sets both), but if it were, the
                            // dedup block below must run on the unsorted result,
                            // so ORDER BY/LIMIT is skipped here and left to it.
                            if (!distinct && (!query.orderBy().isEmpty() || query.limit() >= 0)) {
                                VectorSchemaRoot sorted = new SortLimitOperator()
                                        .sortAndLimit(windowed, query.orderBy(), query.limit(), query.offset(), allocator);
                                windowed.close();
                                result = sorted;
                            }
                        }
                        if (distinct) {
                            // Standard SQL requires ORDER BY to only reference
                            // columns already in the DISTINCT SELECT list; rather
                            // than adding separate validation, projecting (above)
                            // then deduping before this sort means a violation
                            // simply surfaces as SortLimitOperator's own
                            // column-not-found error, which is the right outcome.
                            VectorSchemaRoot deduped = new RowDeduplicator().deduplicate(result, allocator);
                            if (result != combined) {
                                result.close();
                            }
                            result = deduped;
                            if (!query.orderBy().isEmpty() || query.limit() >= 0) {
                                VectorSchemaRoot sorted = new SortLimitOperator()
                                        .sortAndLimit(deduped, query.orderBy(), query.limit(), query.offset(), allocator);
                                deduped.close();
                                result = sorted;
                            }
                        }
                        VectorSchemaRoot aliased = applyColumnAliases(result, query.columns(), query.columnAliases(), allocator);
                        if (aliased != result) {
                            if (result != combined) {
                                result.close();
                            }
                            result = aliased;
                        }
                        printHeader(result);
                        printRows(result, result.getRowCount());
                        System.out.println();
                        System.out.println(result.getRowCount() + " row(s)");
                    } finally {
                        if (result != combined) {
                            result.close();
                        }
                    }
                }
            } else if (resolved.hasLimitOnly()) {
                // SQL engine Phase 2: no ORDER BY/GROUP BY, so "any N matching
                // rows" can stop as soon as N are found -- never opens a later
                // file once satisfied, unlike CombinedQueryExecutor.
                scanAndPrintUpToLimit(resolved.files(), resolved.columns(), query.columnAliases(),
                        resolved.limit().limit(), allocator);
            } else {
                scanAndPrintAllFiles(resolved.files(), resolved.columns(), query.columnAliases(), allocator);
            }
        }
    }

    /** One table name resolved into an already-open format, the location its data files resolve against, and display metadata. */
    private record ResolvedTable(TableFormat format, TableLocation dataFileRoot, String displayName, String versionLabel) {
    }

    /**
     * The same Delta-vs-Iceberg-vs-REST-Iceberg detection {@code runSql}'s
     * single-table path always used — extracted here specifically so SQL
     * engine Phase 3's {@link #runSqlJoin} can run it twice, once per
     * side, with zero duplicated detection logic.
     */
    private static ResolvedTable resolveTableFormat(String tableName, TableCatalog catalog) throws Exception {
        String raw = catalog.resolve(tableName).orElse(tableName);

        if (IcebergRestLocation.isRestUri(raw)) {
            IcebergTableFormat icebergFormat = openIcebergRest(raw);
            return new ResolvedTable(icebergFormat,
                    TableLocation.fromStringWithEnvironmentConfig(icebergFormat.location()), raw, "Iceberg snapshot");
        }

        TableLocation tableRoot = TableResolver.resolve(tableName, catalog);
        if (DetectedFormat.detect(tableRoot) == DetectedFormat.ICEBERG) {
            IcebergTableFormat icebergFormat = new IcebergTableFormat(tableRoot);
            return new ResolvedTable(icebergFormat,
                    TableLocation.fromStringWithEnvironmentConfig(icebergFormat.location()),
                    tableRoot.toString(), "Iceberg snapshot");
        }
        return new ResolvedTable(new DeltaTableFormat(tableRoot), tableRoot, tableRoot.toString(), "version");
    }

    /**
     * Status-table item #54: reorders {@code query.joins()} for cost
     * before the {@link LogicalPlan} is built, when every step is a plain
     * {@link JoinType#INNER} join -- see {@link JoinOrderPlanner}'s own
     * javadoc for the exact scope and heuristic. Any non-INNER step
     * anywhere in the chain (or fewer than two joins, nothing to reorder)
     * leaves {@code query} completely unchanged.
     *
     * Resolves every table's size (independently, same {@link
     * LogicalPlanExecutor#resolve} a bare single-table query already
     * uses) purely to decide the order -- each table then gets resolved
     * a <em>second</em> time, in the chosen order, by {@link #runSqlJoin}/
     * {@link #materializeJoinForUnion} itself. A real extra cost (one more
     * file-listing/stats pass per table), not hidden: worth it because
     * that pass only lists/prunes files, it never decodes a single row.
     */
    private static SqlQuery reorderJoinsForCost(SqlQuery query, TableCatalog catalog, CliArgs parsed) throws Exception {
        if (query.joins().size() < 2 || query.joins().stream().anyMatch(step -> step.type() != JoinType.INNER)) {
            return query;
        }

        Map<String, JoinOrderPlanner.SizeEstimate> estimates = new LinkedHashMap<>();
        estimates.put(query.baseAlias(), estimateTableSize(query.table(), query.predicate(), catalog, parsed));
        for (SqlQuery.JoinStep step : query.joins()) {
            estimates.put(step.rightAlias(), estimateTableSize(step.rightTable(), step.rightPredicate(), catalog, parsed));
        }

        List<SqlQuery.JoinStep> reordered = JoinOrderPlanner.reorder(query.baseAlias(), query.joins(), estimates);
        return withJoins(query, reordered);
    }

    private static JoinOrderPlanner.SizeEstimate estimateTableSize(String tableName, Predicate predicate,
                                                                      TableCatalog catalog, CliArgs parsed) throws Exception {
        ResolvedTable resolvedTable = resolveTableFormat(tableName, catalog);
        ResolvedScan resolved = new LogicalPlanExecutor().resolve(new TableScan(tableName, predicate, List.of()),
                resolvedTable.format(), resolvedTable.dataFileRoot(), parsed.version, parsed.asOf);
        return new JoinOrderPlanner.SizeEstimate(resolved.estimatedRowCount(), resolved.totalBytes());
    }

    private static SqlQuery withJoins(SqlQuery query, List<SqlQuery.JoinStep> newJoins) {
        return new SqlQuery(query.table(), query.baseAlias(), query.columns(), query.predicate(),
                query.groupByColumns(), query.aggregates(), query.orderBy(), query.limit(), query.offset(), newJoins,
                query.scalarSubqueries(), query.derivedFrom(), query.computedColumns(), query.windowFunctions(),
                query.groupingSets(), query.groupingFunctions(), query.lateralJoin(), query.recursiveCte(),
                query.distinct(), query.having(), query.columnAliases());
    }

    /**
     * SQL engine Phase 4 increment 2: resolves every {@code
     * query.scalarSubqueries()} once, merging each one's single resulting
     * value into an ordinary {@code Predicate.Comparison} on the right
     * table's own predicate bucket, before the outer {@code LogicalPlan}
     * is ever built -- {@code SqlQueryTranslator} parsed these but
     * couldn't run them (no {@code TableFormat} access there). Returns
     * {@link Optional#empty()} when any subquery resolves to zero rows or
     * a {@code NULL} value -- {@code x OP NULL} is never {@code true} for
     * any comparison operator, so the whole outer query is unconditionally
     * zero rows regardless of which subquery produced it.
     *
     * Also resolves each JoinStep's own scalarSubqueries() -- a scalar
     * subquery nested inside an IN/EXISTS subquery's own filter.
     */
    private static Optional<SqlQuery> resolveScalarSubqueries(SqlQuery query, TableCatalog catalog, CliArgs parsed,
                                                                 BufferAllocator allocator) throws Exception {
        if (query.scalarSubqueries().isEmpty() && query.joins().stream().allMatch(s -> s.scalarSubqueries().isEmpty())) {
            return Optional.of(query);
        }

        Map<String, Predicate> extraPerAlias = new LinkedHashMap<>();
        for (SqlQuery.ScalarSubquery sub : query.scalarSubqueries()) {
            Comparable<?> value = resolveScalarSubqueryValue(sub.innerQuery(), catalog, parsed, allocator);
            if (value == null) {
                return Optional.empty();
            }
            Predicate cmp = Predicate.compare(sub.outerColumn(), sub.op(), value);
            extraPerAlias.merge(sub.outerTableAlias(), cmp, Predicate::and);
        }
        // A scalar subquery nested inside an IN/EXISTS subquery's own filter
        // (e.g. EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.x = (SELECT
        // MAX(c.y) FROM c))) -- its outerTableAlias() is always that step's
        // own rightAlias(), so it merges into this same map and the per-step
        // distribution below (keyed by rightAlias()) already routes it
        // correctly, with zero extra logic needed.
        for (SqlQuery.JoinStep step : query.joins()) {
            for (SqlQuery.ScalarSubquery sub : step.scalarSubqueries()) {
                Comparable<?> value = resolveScalarSubqueryValue(sub.innerQuery(), catalog, parsed, allocator);
                if (value == null) {
                    return Optional.empty();
                }
                Predicate cmp = Predicate.compare(sub.outerColumn(), sub.op(), value);
                extraPerAlias.merge(sub.outerTableAlias(), cmp, Predicate::and);
            }
        }

        Predicate newBasePredicate = query.predicate();
        Predicate baseExtra = extraPerAlias.remove(query.baseAlias());
        if (baseExtra != null) {
            newBasePredicate = newBasePredicate == null ? baseExtra : Predicate.and(newBasePredicate, baseExtra);
        }

        List<SqlQuery.JoinStep> newSteps = new ArrayList<>();
        for (SqlQuery.JoinStep step : query.joins()) {
            Predicate stepExtra = extraPerAlias.remove(step.rightAlias());
            Predicate newRightPredicate = stepExtra == null ? step.rightPredicate()
                    : step.rightPredicate() == null ? stepExtra : Predicate.and(step.rightPredicate(), stepExtra);
            newSteps.add(new SqlQuery.JoinStep(step.type(), step.rightTable(), step.rightAlias(), step.keys(),
                    newRightPredicate, List.of(), step.residualConditions()));
        }

        if (!extraPerAlias.isEmpty()) {
            // Shouldn't happen -- every ScalarSubquery.outerTableAlias() came
            // from an alias SqlQueryTranslator already validated against this
            // same query's base/joins. Defensive, not a reachable user error.
            throw new IllegalStateException("Scalar subquery referenced an unknown table alias: " + extraPerAlias.keySet());
        }

        List<String> finalColumns = query.columns();
        List<String> finalGroupBy = query.groupByColumns();
        List<AggregateSpec> finalAggregates = query.aggregates();
        List<SortKey> finalOrderBy = query.orderBy();
        List<ComputedColumnSpec> finalComputedColumns = query.computedColumns();
        List<List<String>> finalGroupingSets = query.groupingSets();
        List<GroupingSpec> finalGroupingFunctions = query.groupingFunctions();
        Predicate finalHaving = query.having();
        String finalBaseAlias = query.baseAlias();
        if (newSteps.isEmpty()) {
            // This query only took the alias-qualified, join-shaped
            // translation path because of a scalar subquery (not a real
            // JOIN/IN/EXISTS) -- with no JoinStep surviving, no
            // HashJoinOperator call will ever run to actually produce
            // those alias-qualified names, so SqlQueryTranslator's
            // "a.col"-style names must be stripped back to bare ones here,
            // matching what the single-table execution path (which this
            // query is about to fall into) has always expected. Predicate
            // itself never needed this -- its own column references were
            // already bare (toPredicate/columnName use Column.getColumnName(),
            // not getFullyQualifiedName()); only the SELECT/GROUP BY/
            // ORDER BY/aggregate column *lists* were ever qualified.
            finalColumns = stripAliases(query.columns());
            finalGroupBy = stripAliases(query.groupByColumns());
            finalAggregates = query.aggregates().stream()
                    .map(a -> new AggregateSpec(stripAlias(a.column()), a.function(), a.outputName()))
                    .toList();
            finalOrderBy = query.orderBy().stream()
                    .map(k -> new SortKey(stripAlias(k.column()), k.ascending()))
                    .toList();
            finalComputedColumns = query.computedColumns().stream()
                    .map(c -> new ComputedColumnSpec(stripComputedExpr(c.expr()), c.outputName()))
                    .toList();
            finalGroupingSets = query.groupingSets().stream().map(QueryCommand::stripAliases).toList();
            finalGroupingFunctions = query.groupingFunctions().stream()
                    .map(g -> new GroupingSpec(stripAliases(g.columns()), g.outputName()))
                    .toList();
            finalHaving = stripPredicate(query.having());
            finalBaseAlias = null;
        }

        return Optional.of(new SqlQuery(query.table(), finalBaseAlias, finalColumns, newBasePredicate,
                finalGroupBy, finalAggregates, finalOrderBy, query.limit(), query.offset(), newSteps, List.of(),
                query.derivedFrom(), finalComputedColumns, query.windowFunctions(), finalGroupingSets,
                finalGroupingFunctions, query.lateralJoin(), query.recursiveCte(), query.distinct(), finalHaving,
                query.columnAliases()));
    }

    private static List<String> stripAliases(List<String> qualifiedNames) {
        return qualifiedNames.stream().map(QueryCommand::stripAlias).toList();
    }

    /** Mirrors {@link #stripAliases} for a computed expression's own column references -- same "this query fell back to the single-table path" boundary. */
    private static ComputedExpr stripComputedExpr(ComputedExpr expr) {
        if (expr instanceof ComputedExpr.ColumnRef ref) {
            return new ComputedExpr.ColumnRef(stripAlias(ref.columnName()));
        }
        if (expr instanceof ComputedExpr.BinaryOp binary) {
            return new ComputedExpr.BinaryOp(stripComputedExpr(binary.left()), binary.op(), stripComputedExpr(binary.right()));
        }
        return expr;
    }

    private static String stripAlias(String qualifiedName) {
        int dot = qualifiedName.indexOf('.');
        return dot < 0 ? qualifiedName : qualifiedName.substring(dot + 1);
    }

    /**
     * Mirrors {@link #stripAliases} for a {@code HAVING} predicate's own
     * column references -- same "this query fell back to the single-table
     * path" boundary. Only a {@code HAVING} column matched against a
     * {@code GROUP BY} column at translation time can ever carry a
     * qualified name here (an aggregate-alias match is never qualified,
     * same as {@code finalAggregates}' own {@code outputName} above) --
     * stripping unconditionally is still correct either way, since
     * {@link #stripAlias} is a no-op on an already-bare name.
     */
    private static Predicate stripPredicate(Predicate predicate) {
        if (predicate == null) {
            return null;
        }
        if (predicate instanceof Predicate.And and) {
            return Predicate.and(and.children.stream().map(QueryCommand::stripPredicate).toArray(Predicate[]::new));
        }
        if (predicate instanceof Predicate.Or or) {
            return Predicate.or(or.children.stream().map(QueryCommand::stripPredicate).toArray(Predicate[]::new));
        }
        if (predicate instanceof Predicate.Comparison cmp) {
            return Predicate.compare(stripAlias(cmp.column), cmp.op, cmp.literal);
        }
        if (predicate instanceof Predicate.In in) {
            return Predicate.in(stripAlias(in.column), in.literals);
        }
        if (predicate instanceof Predicate.Like like) {
            return Predicate.like(stripAlias(like.column), like.pattern);
        }
        return predicate;
    }

    /**
     * Resolves one scalar subquery to its single value, reusing the exact
     * same single-table primitives {@link #runSql} itself uses for a
     * top-level query ({@link #resolveTableFormat}, {@link
     * LogicalPlanExecutor#resolve}, {@link CombinedQueryExecutor}) -- no
     * new execution primitive, just without the printing. Recurses via
     * {@link #resolveScalarSubqueries} first so an arbitrarily-nested
     * scalar subquery resolves correctly instead of being silently
     * dropped ({@code LogicalPlanBuilder} never looks at {@code
     * scalarSubqueries()} itself -- skipping this recursive call would be
     * a real, silent correctness bug for a doubly-nested case, not
     * attempted).
     *
     * @return the single resolved value, or {@code null} if the subquery
     *         resolved to zero rows or its one cell is itself {@code NULL}
     *         (both cases mean "the comparison can never be true" --
     *         handled identically by the caller).
     */
    private static Comparable<?> resolveScalarSubqueryValue(SqlQuery innerQueryRaw, TableCatalog catalog, CliArgs parsed,
                                                               BufferAllocator allocator) throws Exception {
        Optional<SqlQuery> resolvedInner = resolveScalarSubqueries(innerQueryRaw, catalog, parsed, allocator);
        if (resolvedInner.isEmpty()) {
            return null;
        }
        SqlQuery innerQuery = resolvedInner.get();

        if (!innerQuery.joins().isEmpty()) {
            throw new IllegalArgumentException("A scalar subquery with its own JOIN is not supported yet: " + innerQuery.table());
        }
        if (!innerQuery.groupByColumns().isEmpty()) {
            throw new IllegalArgumentException("A scalar subquery with GROUP BY is not supported yet "
                    + "(could produce more than one row): " + innerQuery.table());
        }
        if (innerQuery.distinct()) {
            throw new IllegalArgumentException("DISTINCT inside a scalar subquery is not supported yet: " + innerQuery.table());
        }
        if (innerQuery.having() != null) {
            throw new IllegalArgumentException("HAVING inside a scalar subquery is not supported yet: " + innerQuery.table());
        }
        boolean singlePlainColumn = innerQuery.aggregates().isEmpty() && innerQuery.columns().size() == 1;
        boolean singleAggregate = innerQuery.aggregates().size() == 1 && innerQuery.columns().isEmpty();
        if (!singlePlainColumn && !singleAggregate) {
            throw new IllegalArgumentException("A scalar subquery must produce exactly one column: " + innerQuery.table());
        }

        LogicalPlan innerPlan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(innerQuery));
        ResolvedTable resolvedTable = resolveTableFormat(innerQuery.table(), catalog);
        ResolvedScan resolved = new LogicalPlanExecutor().resolve(innerPlan, resolvedTable.format(),
                resolvedTable.dataFileRoot(), parsed.version, parsed.asOf);

        if (resolved.files().isEmpty()) {
            if (singleAggregate) {
                return switch (innerQuery.aggregates().get(0).function()) {
                    case SUM -> 0.0;
                    case COUNT -> 0L;
                    case AVG, MIN, MAX -> null;
                };
            }
            return null;
        }

        List<String> groupByColumns = resolved.aggregate() != null ? resolved.aggregate().groupByColumns() : List.of();
        List<AggregateSpec> aggregates = resolved.aggregate() != null ? resolved.aggregate().aggregates() : List.of();
        List<SortKey> sortKeys = resolved.sort() != null ? resolved.sort().sortKeys() : List.of();
        long limitValue = resolved.limit() != null ? resolved.limit().limit() : -1;
        long offsetValue = resolved.limit() != null ? resolved.limit().offset() : 0;

        try (VectorSchemaRoot result = new CombinedQueryExecutor().execute(resolved.files(), resolved.columns(),
                groupByColumns, List.of(), aggregates, List.of(), sortKeys, limitValue, offsetValue, allocator)) {
            if (result.getRowCount() == 0) {
                return null;
            }
            if (result.getRowCount() > 1) {
                throw new IllegalArgumentException("Scalar subquery returned more than one row ("
                        + result.getRowCount() + ") -- expected exactly one: " + innerQuery.table());
            }
            List<FieldVector> vectors = result.getFieldVectors();
            if (vectors.size() != 1) {
                throw new IllegalArgumentException("Scalar subquery must produce exactly one column, got "
                        + vectors.size() + ": " + innerQuery.table());
            }
            return scalarCellValue(vectors.get(0));
        }
    }

    /** Row 0 only -- a scalar subquery's result is always exactly one row by the time this is called. */
    private static Comparable<?> scalarCellValue(FieldVector vector) {
        return scalarCellValue(vector, 0);
    }

    /**
     * Same boxed-value pattern {@code HashJoinOperator}/{@code
     * AggregateOperator} already use for their own key/value extraction --
     * a null cell returns null, same "never matches" meaning every caller
     * already handles. Also backs a LATERAL join's per-outer-row
     * correlation value lookup ({@code runSqlLateral}) -- same type
     * coverage, now parameterized by row instead of always reading row 0.
     */
    private static Comparable<?> scalarCellValue(FieldVector vector, int row) {
        if (vector.isNull(row)) {
            return null;
        }
        if (vector instanceof org.apache.arrow.vector.IntVector v) {
            return (long) v.get(row);
        }
        if (vector instanceof org.apache.arrow.vector.BigIntVector v) {
            return v.get(row);
        }
        if (vector instanceof org.apache.arrow.vector.Float4Vector v) {
            return (double) v.get(row);
        }
        if (vector instanceof org.apache.arrow.vector.Float8Vector v) {
            return v.get(row);
        }
        if (vector instanceof org.apache.arrow.vector.VarCharVector v) {
            return new String(v.get(row), java.nio.charset.StandardCharsets.UTF_8);
        }
        throw new IllegalArgumentException("Scalar subquery's result column type isn't supported as a comparison literal yet: "
                + vector.getClass().getSimpleName());
    }

    /**
     * A left-deep chain of one or more equi-joins ({@code INNER}/{@code
     * LEFT}/{@code RIGHT}/{@code FULL}). Every table is resolved and
     * fully materialized completely independently (reusing {@link
     * CombinedQueryExecutor} with empty {@code groupBy}/{@code
     * aggregates}/{@code sortKeys} and {@code limit=-1}, which reduces to
     * exactly "decode every surviving file and concatenate" — a join
     * inherently needs to see every row of at least one side anyway, the
     * same assumption {@code GROUP BY}/{@code ORDER BY} already make),
     * then {@link HashJoinOperator} folds them together one step at a
     * time, left to right, feeding each step's combined output back in
     * as the next step's "accumulated" side.
     *
     * <b>Cost-based build/probe side, {@code INNER} steps only:</b> {@link
     * JoinCostModel#leftIsCheaperToBuild} compares the running accumulated
     * side against the new table and builds {@code HashJoinOperator}'s hash
     * table from whichever is cheaper — real row-count estimates ({@link
     * ResolvedScan#estimatedRowCount()}, status-table item #41) when both
     * sides have one, falling back to the previous byte-size heuristic
     * ({@link ResolvedScan#totalBytes()}) otherwise. Applied greedily per
     * step, not as join-order reordering — that's status-table item #54,
     * deliberately separate. {@code LEFT}/{@code RIGHT}/{@code FULL} steps
     * keep the fixed non-preserved-side-builds convention — see {@code
     * HashJoinOperator}'s own javadoc for why that stays decoupled from this
     * costing.
     *
     * <b>Empty-table handling (bug table #4), and its one remaining named
     * gap:</b> a table with zero surviving files has no real {@link
     * VectorSchemaRoot} at all ({@code CombinedQueryExecutor.execute}
     * returns {@code null} — no file to read a schema from). What that
     * means is decided per step, by type, via {@link
     * #handleEmptyRightSide} — NOT a blanket "0 row(s)" for the whole
     * chain, which used to be wrong for {@code ANTI}/{@code NOT_IN} (an
     * empty subquery for {@code NOT EXISTS} must return every row, not
     * zero — the originally-reported case) and for {@code LEFT}/{@code
     * RIGHT}/{@code FULL}. {@code ANTI}/{@code NOT_IN} and {@code SEMI}
     * are now fully, correctly handled (their own output schema never
     * needs the fileless table's columns — see that method's own
     * javadoc). {@code INNER} keeps the correct "0 row(s)" short-circuit
     * when safe (no later step could resurrect a row from zero
     * accumulated rows) and rejects the narrow compound case where that
     * safety doesn't hold. {@code LEFT}/{@code RIGHT}/{@code FULL}
     * against a table with zero files are rejected with a clear error —
     * synthesizing a correctly-typed empty root to null-pad with would
     * need new schema-sourcing plumbing this item doesn't build, so it's
     * a named "not supported yet," not a silent wrong answer. All of
     * this is distinct from the *common* unmatched-row case (a table
     * with >=1 file whose rows simply don't match the join key), which
     * {@code HashJoinOperator} already handles correctly as a natural
     * consequence of its own zero-match loop bounds — that's the normal
     * path none of this affects.
     *
     * Optional {@code GROUP BY}/aggregates/{@code ORDER BY}/{@code LIMIT}
     * on top of the joined result reuse the exact same {@code
     * AggregateOperator}/{@code SortLimitOperator} calls {@link
     * CombinedQueryExecutor#execute} already makes for the single-table
     * path. When nothing aggregated, the final {@code SELECT} list
     * (already the alias-qualified names {@code HashJoinOperator}'s own
     * output uses, e.g. {@code "a.service"}) selects the printed columns
     * via a zero-copy {@link VectorSchemaRoot} view over the last root's
     * own vectors — never closed itself, since it shares (not copies)
     * that root's buffers, which the surrounding {@code finally} closes.
     */
    /**
     * Resolves one {@link SqlQuery.JoinStep}'s {@code residualConditions()}
     * (SQL engine Phase 3, non-equi increment) into {@link
     * HashJoinOperator}-ready {@link ResidualCondition}s — same bare-vs-
     * alias-qualified {@code leftColumn} resolution {@code
     * core.logical.LogicalPlanBuilder} already applies to equi {@code
     * keys()} (see that class's own javadoc): bare for this chain's very
     * first step ({@code stepIndex == 0}, the base table hasn't been
     * through any join yet), alias-qualified for every later one (an
     * earlier step's {@code HashJoinOperator} output is already
     * alias-prefixed). {@code rightColumn} is always bare already — this
     * step's own new table has never been joined before.
     */
    private static List<ResidualCondition> resolveResiduals(SqlQuery.JoinStep step, int stepIndex) {
        return step.residualConditions().stream()
                .map(r -> new ResidualCondition(
                        stepIndex == 0 ? r.leftColumn() : r.leftTableAlias() + "." + r.leftColumn(),
                        r.op(), r.rightColumn()))
                .toList();
    }

    /**
     * Bug table #4: decides what one join step's empty-files right-hand
     * table (zero surviving files, so no real {@link VectorSchemaRoot}
     * exists for it at all -- {@code newTableRoot} is {@code null}, since
     * {@code CombinedQueryExecutor.execute} returns {@code null} for zero
     * files) means for {@code current}, instead of a blanket "0 row(s)"
     * for the whole chain regardless of join type (wrong for {@code LEFT}/
     * {@code RIGHT}/{@code FULL}, and wrong for {@code ANTI}/{@code
     * NOT_IN} specifically -- the originally-reported case, an empty
     * subquery for {@code NOT EXISTS}). The caller's own precondition
     * ({@code step.table().files().isEmpty()}) is not re-checked here.
     *
     * <p>{@code ANTI}/{@code NOT_IN}: every accumulated row has "no
     * match" against a build side with zero rows -- confirmed against
     * {@code HashJoinOperator}'s own build loop: an empty build side
     * leaves every index empty and {@code buildHasNullKey} {@code
     * false}, so {@code NOT_IN} behaves exactly like {@code ANTI} here
     * too. {@code current} is returned completely unchanged, observably
     * identical to actually running {@code HashJoinOperator} against an
     * empty (but correctly typed) build-side root, without needing one.
     *
     * <p>{@code SEMI}: same "no match" reasoning, but {@code SEMI}'s own
     * output schema is already just the probe side's own columns (no
     * right-side columns ever appear -- confirmed by reading {@code
     * HashJoinOperator}'s own output-schema construction), so an empty
     * {@code SEMI} result is synthesized directly from {@code current}'s
     * own schema with zero rows -- no need to know anything about the
     * (fileless) right table at all, also a complete, caveat-free fix.
     *
     * <p>{@code INNER}: its own output schema DOES include the right
     * table's columns (even for zero rows), which isn't known here --
     * genuinely out of scope without new schema-sourcing plumbing (see
     * this class's own javadoc above {@link #runSqlJoin}). Safe to keep
     * the existing, correct "0 row(s)" short-circuit ONLY when no later
     * step in the chain is {@code RIGHT}/{@code FULL} (nothing downstream
     * could possibly resurrect a row from zero accumulated rows) --
     * rejected with a clear error instead when one is, rather than
     * silently under-reporting.
     *
     * <p>{@code LEFT}/{@code RIGHT}/{@code FULL}: would need to null-pad
     * every surviving row using this table's own schema -- out of scope
     * for the same reason as {@code INNER}'s compound case, but
     * unconditionally so (no "later step" escape available here -- the
     * very next line of output already needs that schema).
     *
     * @return the (possibly replaced) {@code current}, still carrying
     *         {@code current}'s own column names verbatim -- the caller
     *         still owes it the same alias-qualification pass a real
     *         {@code HashJoinOperator} call would have applied (see
     *         {@link #qualifyColumns}), since none of the branches here
     *         run one -- or {@code null} to signal "the final result is
     *         0 rows, stop and report that right now" to the caller.
     */
    private static VectorSchemaRoot handleEmptyRightSide(JoinExecution.Step step, SqlQuery.JoinStep sqlStep,
                                                            List<JoinExecution.Step> laterSteps,
                                                            VectorSchemaRoot current, BufferAllocator allocator) {
        JoinType type = step.type();
        if (type == JoinType.ANTI || type == JoinType.NOT_IN) {
            return current;
        }
        if (type == JoinType.SEMI) {
            VectorSchemaRoot empty = VectorSchemaRoot.create(current.getSchema(), allocator);
            empty.allocateNew();
            empty.setRowCount(0);
            current.close();
            return empty;
        }
        if (type == JoinType.INNER) {
            boolean laterStepCanSynthesize = laterSteps.stream()
                    .anyMatch(s -> s.type() == JoinType.RIGHT || s.type() == JoinType.FULL);
            if (!laterStepCanSynthesize) {
                return null;
            }
            throw new IllegalArgumentException("An INNER JOIN against '" + sqlStep.rightTable() + "' (zero matching "
                    + "files) followed later by a RIGHT/FULL JOIN is not supported yet -- the later step could "
                    + "still need to synthesize rows from zero accumulated rows, which needs this table's own "
                    + "schema to null-pad with, and there's no file left to source it from: " + sqlStep.rightAlias());
        }
        throw new IllegalArgumentException("A " + type + " JOIN against '" + sqlStep.rightTable() + "', a table with "
                + "zero matching files, is not supported yet (would need to null-pad every row using that "
                + "table's own schema, with no file left to source it from): " + sqlStep.rightAlias());
    }

    /**
     * Mirrors {@code HashJoinOperator}'s own private {@code renamed(Field,
     * String)} -- every real join step alias-qualifies its probe side's
     * columns as part of building its output schema, but {@link
     * #handleEmptyRightSide}'s branches never call {@code
     * HashJoinOperator} at all, so the caller applies this copy itself
     * whenever the step being skipped is the chain's first one (the only
     * case where {@code current}'s columns are still bare). {@code
     * copyFromSafe} is the same generic, type-agnostic cross-vector copy
     * {@link PredicateFilterOperator#filter} already uses -- correct for
     * every Arrow type without a per-type switch, and correct for zero
     * rows (the inner loop just never runs).
     */
    private static VectorSchemaRoot qualifyColumns(VectorSchemaRoot source, String alias, BufferAllocator allocator) {
        List<Field> renamedFields = new ArrayList<>();
        for (Field field : source.getSchema().getFields()) {
            renamedFields.add(new Field(alias + "." + field.getName(), field.getFieldType(), field.getChildren()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(renamedFields), allocator);
        result.allocateNew();
        List<FieldVector> sourceVectors = source.getFieldVectors();
        List<FieldVector> resultVectors = result.getFieldVectors();
        int rowCount = source.getRowCount();
        for (int c = 0; c < sourceVectors.size(); c++) {
            for (int r = 0; r < rowCount; r++) {
                resultVectors.get(c).copyFromSafe(r, r, sourceVectors.get(c));
            }
        }
        result.setRowCount(rowCount);
        return result;
    }

    private static void runSqlJoin(SqlQuery query, LogicalPlan plan, TableCatalog catalog, CliArgs parsed,
                                     BufferAllocator allocator) throws Exception {
        List<ResolvedTable> tables = new ArrayList<>();
        tables.add(resolveTableFormat(query.table(), catalog));
        for (SqlQuery.JoinStep step : query.joins()) {
            tables.add(resolveTableFormat(step.rightTable(), catalog));
        }

        JoinExecution execution = new LogicalPlanExecutor().resolveJoin(plan,
                tables.stream().map(ResolvedTable::format).toList(),
                tables.stream().map(ResolvedTable::dataFileRoot).toList(),
                parsed.version, parsed.asOf);

        System.out.println(tables.get(0).displayName() + " (" + tables.get(0).versionLabel() + " "
                + execution.base().snapshotVersion() + ") -- " + execution.base().files().size() + " / "
                + execution.base().totalFilesInSnapshot() + " files");
        for (int i = 0; i < execution.steps().size(); i++) {
            ResolvedTable table = tables.get(i + 1);
            ResolvedScan resolved = execution.steps().get(i).table();
            System.out.println("+ " + table.displayName() + " (" + table.versionLabel() + " "
                    + resolved.snapshotVersion() + ") -- " + resolved.files().size() + " / "
                    + resolved.totalFilesInSnapshot() + " files");
        }
        System.out.println();

        if (execution.base().files().isEmpty()) {
            boolean anyStepCanSynthesizeFromEmptyBase = execution.steps().stream()
                    .anyMatch(s -> s.type() == JoinType.RIGHT || s.type() == JoinType.FULL);
            if (anyStepCanSynthesizeFromEmptyBase) {
                throw new IllegalArgumentException("A RIGHT/FULL JOIN whose base table ('" + query.table()
                        + "') has zero matching files is not supported yet (would need to null-pad every row "
                        + "of the joined table using the base table's own schema, with no file left to source "
                        + "it from): " + query.table());
            }
            System.out.println("0 row(s)");
            return;
        }

        List<VectorSchemaRoot> materialized = materializeJoinTablesInParallel(execution, allocator);
        VectorSchemaRoot current = null;
        try {
            current = materialized.get(0);
            materialized.set(0, null); // consumed -- the outer finally below closes it via `current` instead
            String currentAlias = query.baseAlias();
            long accumulatedBytes = execution.base().totalBytes();
            long accumulatedRows = execution.base().estimatedRowCount();

            for (int i = 0; i < execution.steps().size(); i++) {
                JoinExecution.Step step = execution.steps().get(i);
                SqlQuery.JoinStep sqlStep = query.joins().get(i);
                VectorSchemaRoot newTableRoot = materialized.get(i + 1);
                materialized.set(i + 1, null); // consumed regardless of what happens below

                if (step.table().files().isEmpty()) {
                    // newTableRoot is null here -- CombinedQueryExecutor
                    // returns null for zero files, nothing to close.
                    VectorSchemaRoot replaced = handleEmptyRightSide(step, sqlStep,
                            execution.steps().subList(i + 1, execution.steps().size()), current, allocator);
                    if (replaced == null) {
                        System.out.println("0 row(s)");
                        return;
                    }
                    if (currentAlias != null) {
                        VectorSchemaRoot qualified = qualifyColumns(replaced, currentAlias, allocator);
                        replaced.close();
                        current = qualified;
                    } else {
                        current = replaced;
                    }
                    currentAlias = null; // every later step's accumulated side is already alias-qualified
                    continue;
                }

                try {
                    boolean buildFromLeft = step.type() == JoinType.INNER
                            && JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, accumulatedRows,
                                    step.table().totalBytes(), step.table().estimatedRowCount());

                    VectorSchemaRoot joined = new HashJoinOperator().join(step.type(),
                            current, step.leftKeys(), currentAlias,
                            newTableRoot, step.rightKeys(), sqlStep.rightAlias(),
                            buildFromLeft, resolveResiduals(sqlStep, i), allocator);
                    current.close();
                    current = joined;
                    currentAlias = null; // every later step's accumulated side is already alias-qualified
                    accumulatedBytes += step.table().totalBytes();
                    accumulatedRows = JoinCostModel.accumulateRowCount(accumulatedRows, step.table().estimatedRowCount());
                } finally {
                    newTableRoot.close();
                }
            }

            if (execution.aggregate() != null) {
                VectorSchemaRoot aggregated = execution.aggregate().groupingSets().isEmpty()
                        ? new AggregateOperator().aggregate(List.of(current), execution.aggregate().groupByColumns(),
                                execution.aggregate().aggregates(), allocator)
                        : new AggregateOperator().aggregateWithGroupingSets(List.of(current),
                                execution.aggregate().groupByColumns(), execution.aggregate().groupingSets(),
                                execution.aggregate().aggregates(), execution.aggregate().groupingFunctions(), allocator);
                current.close();
                current = aggregated;
            }
            if (query.having() != null) {
                // HAVING filters the already-aggregated rows, before DISTINCT/
                // ORDER BY/LIMIT (standard SQL order) -- only ever non-null here
                // when execution.aggregate() != null (translation-time scope),
                // so `current` is always the fresh AggregateOperator output above,
                // never the wider pre-aggregate joined row.
                VectorSchemaRoot filtered = new PredicateFilterOperator().filter(current, query.having(), allocator);
                current.close();
                current = filtered;
            }
            // An aggregate's own output (groupByColumns ++ aggregate
            // outputs) is already the final shape -- same reasoning as
            // the single-table path, so this zero-copy trim (or, with a
            // computed SELECT expression, the real compute-and-trim via
            // ComputedColumnOperator) only runs when nothing aggregated
            // the join chain's wider combined columns -- translation time
            // already rejects combining a computed expression with an
            // aggregate, so these two branches never compete.
            boolean hasComputedColumns = !query.computedColumns().isEmpty();
            boolean distinct = query.distinct();
            if (distinct) {
                // DISTINCT must dedupe the query's final projected output
                // columns, not the wider joined row, and before ORDER
                // BY/LIMIT (standard SQL order) -- project down to final
                // shape now (same logic the tail below uses), dedupe, then
                // let the sort/limit block further down run on the
                // already-final, already-deduped `current`.
                VectorSchemaRoot projected = execution.aggregate() != null ? current
                        : hasComputedColumns
                            ? new ComputedColumnOperator().project(current, query.columns(), query.computedColumns(), allocator)
                            : new VectorSchemaRoot(query.columns().stream().map(current::getVector).toList());
                VectorSchemaRoot deduped = new RowDeduplicator().deduplicate(projected, allocator);
                if (execution.aggregate() == null && hasComputedColumns) {
                    projected.close();
                }
                current.close();
                current = deduped;
            }
            if (execution.sort() != null || execution.limit() != null) {
                List<SortKey> sortKeys = execution.sort() != null ? execution.sort().sortKeys() : List.of();
                long limitValue = execution.limit() != null ? execution.limit().limit() : -1;
                long offsetValue = execution.limit() != null ? execution.limit().offset() : 0;
                VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(current, sortKeys, limitValue, offsetValue, allocator);
                current.close();
                current = sorted;
            }

            // `current` is already the final shape once DISTINCT has run
            // (projected+deduped above) -- same reasoning as the aggregate
            // case, so the zero-copy trim/compute-and-trim below only runs
            // when neither already produced the final shape.
            boolean alreadyFinalShape = execution.aggregate() != null || distinct;
            VectorSchemaRoot toPrint = alreadyFinalShape ? current
                    : hasComputedColumns
                        ? new ComputedColumnOperator().project(current, query.columns(), query.computedColumns(), allocator)
                        : new VectorSchemaRoot(query.columns().stream().map(current::getVector).toList());
            boolean toPrintIsIndependentCopy = hasComputedColumns && !alreadyFinalShape;
            VectorSchemaRoot aliased = applyColumnAliases(toPrint, query.columns(), query.columnAliases(), allocator);
            if (aliased != toPrint) {
                if (toPrintIsIndependentCopy) {
                    toPrint.close();
                }
                toPrint = aliased;
                toPrintIsIndependentCopy = true;
            }
            try {
                printHeader(toPrint);
                printRows(toPrint, toPrint.getRowCount());
                System.out.println();
                System.out.println(toPrint.getRowCount() + " row(s)");
            } finally {
                if (toPrintIsIndependentCopy) {
                    toPrint.close();
                }
            }
        } finally {
            if (current != null) {
                current.close();
            }
            for (VectorSchemaRoot leftover : materialized) {
                if (leftover != null) {
                    leftover.close();
                }
            }
        }
    }

    /**
     * {@code UNION}/{@code UNION ALL}: materializes each branch
     * independently via {@link #materializeForUnion} -- reusing exactly
     * the same single-table/join resolution {@link #runSql} itself uses,
     * just without its streaming fast paths or inline printing, since a
     * UNION branch's result has to be held in memory to concatenate with
     * its siblings anyway -- concatenates them with {@link
     * VectorSchemaRootAppender} (the same concatenation primitive {@link
     * CombinedQueryExecutor}/{@code core.log.Compactor} already use), and
     * for plain {@code UNION} (not {@code ALL}) removes duplicate rows via
     * {@link RowDeduplicator}. Prints once, over the combined (deduplicated,
     * if applicable) result -- or "0 row(s)" with no header at all if every
     * branch came back empty, same convention {@link #runSql}'s own
     * zero-files early-out already uses.
     */
    private static void runSqlUnion(SqlStatement.Union union, TableCatalog catalog, CliArgs parsed,
                                      BufferAllocator allocator) throws Exception {
        List<VectorSchemaRoot> branchResults = new ArrayList<>();
        try {
            for (SqlQuery branch : union.branches()) {
                materializeForUnion(branch, catalog, parsed, allocator).ifPresent(branchResults::add);
            }

            if (branchResults.isEmpty()) {
                System.out.println("0 row(s)");
                return;
            }

            VectorSchemaRoot combined = VectorSchemaRoot.create(branchResults.get(0).getSchema(), allocator);
            combined.allocateNew();
            try {
                for (VectorSchemaRoot branchResult : branchResults) {
                    if (branchResult.getSchema().getFields().size() != combined.getSchema().getFields().size()) {
                        throw new IllegalArgumentException("Every UNION branch must select the same number of "
                                + "columns: expected " + combined.getSchema().getFields().size() + ", found "
                                + branchResult.getSchema().getFields().size());
                    }
                    VectorSchemaRootAppender.append(combined, branchResult);
                }

                VectorSchemaRoot result = union.all() ? combined : new RowDeduplicator().deduplicate(combined, allocator);
                try {
                    printHeader(result);
                    printRows(result, result.getRowCount());
                    System.out.println();
                    System.out.println(result.getRowCount() + " row(s)");
                } finally {
                    if (result != combined) {
                        result.close();
                    }
                }
            } finally {
                combined.close();
            }
        } finally {
            for (VectorSchemaRoot branchResult : branchResults) {
                branchResult.close();
            }
        }
    }

    /**
     * Resolves and fully materializes one UNION branch into a single
     * {@link VectorSchemaRoot} -- reusing the exact single-table/join
     * resolution {@link #runSql}/{@link #runSqlJoin} themselves use, just
     * without the printing and without either streaming fast path (a bare
     * scan or a bare-LIMIT scan): a UNION branch's result has to be fully
     * held in memory to concatenate with its siblings regardless, so there
     * is no streaming benefit to preserve here. Returns {@link
     * Optional#empty()} for zero matching rows (a scalar subquery
     * resolving to zero rows/NULL, or a resolved scan/join with no files
     * at all) -- same "zero rows" convention {@link #resolveScalarSubqueries}
     * and {@link #runSql} itself already use.
     */
    private static Optional<VectorSchemaRoot> materializeForUnion(SqlQuery rawQuery, TableCatalog catalog,
                                                                     CliArgs parsed, BufferAllocator allocator) throws Exception {
        Optional<SqlQuery> resolvedQuery = resolveScalarSubqueries(rawQuery, catalog, parsed, allocator);
        if (resolvedQuery.isEmpty()) {
            return Optional.empty();
        }
        SqlQuery query = resolvedQuery.get();
        // SQL engine, computed SELECT expressions increment 1: parsing
        // supports this shape anywhere a SELECT item is accepted, but
        // execution is deliberately narrower -- a UNION branch or a
        // derived table's inner query (both reach this same method) reject
        // a computed expression with a clear error rather than silently
        // dropping it, instead of being wired up in this increment.
        if (!query.computedColumns().isEmpty()) {
            throw new IllegalArgumentException("A computed SELECT expression inside a UNION branch or a "
                    + "derived table's inner query is not supported yet: " + query.table());
        }
        // Window functions increment 1: same narrower-than-parsing execution
        // boundary as computedColumns above -- a UNION branch or a derived
        // table's inner query reject a window function with a clear error
        // rather than silently dropping it.
        if (!query.windowFunctions().isEmpty()) {
            throw new IllegalArgumentException("A window function inside a UNION branch or a "
                    + "derived table's inner query is not supported yet: " + query.table());
        }
        // Same narrower-than-parsing execution boundary as computedColumns/windowFunctions
        // above: DISTINCT inside a UNION branch or a derived table's inner query is
        // rejected with a clear error rather than silently dropped.
        if (query.distinct()) {
            throw new IllegalArgumentException("DISTINCT inside a UNION branch or a "
                    + "derived table's inner query is not supported yet: " + query.table());
        }
        // Same narrower-than-parsing execution boundary as computedColumns/windowFunctions/
        // distinct above: HAVING inside a UNION branch or a derived table's inner query is
        // rejected with a clear error rather than silently dropped.
        if (query.having() != null) {
            throw new IllegalArgumentException("HAVING inside a UNION branch or a "
                    + "derived table's inner query is not supported yet: " + query.table());
        }
        if (!query.joins().isEmpty()) {
            query = reorderJoinsForCost(query, catalog, parsed);
        }
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        if (!query.joins().isEmpty()) {
            return materializeJoinForUnion(query, plan, catalog, parsed, allocator);
        }

        ResolvedTable resolvedTable = resolveTableFormat(query.table(), catalog);
        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, resolvedTable.format(),
                resolvedTable.dataFileRoot(), parsed.version, parsed.asOf);

        if (resolved.files().isEmpty()) {
            return Optional.empty();
        }

        List<String> groupByColumns = resolved.aggregate() != null ? resolved.aggregate().groupByColumns() : List.of();
        List<AggregateSpec> aggregates = resolved.aggregate() != null ? resolved.aggregate().aggregates() : List.of();
        List<List<String>> groupingSets = resolved.aggregate() != null ? resolved.aggregate().groupingSets() : List.of();
        List<GroupingSpec> groupingFunctions = resolved.aggregate() != null ? resolved.aggregate().groupingFunctions() : List.of();
        List<SortKey> sortKeys = resolved.sort() != null ? resolved.sort().sortKeys() : List.of();
        long limitValue = resolved.limit() != null ? resolved.limit().limit() : -1;
        long offsetValue = resolved.limit() != null ? resolved.limit().offset() : 0;

        VectorSchemaRoot result = new CombinedQueryExecutor().execute(resolved.files(), resolved.columns(),
                groupByColumns, groupingSets, aggregates, groupingFunctions, sortKeys, limitValue, offsetValue, allocator);
        if (result == null) {
            return Optional.empty();
        }
        VectorSchemaRoot aliased = applyColumnAliases(result, query.columns(), query.columnAliases(), allocator);
        if (aliased != result) {
            result.close();
        }
        return Optional.of(aliased);
    }

    /** {@link #materializeForUnion}'s join-chain counterpart -- same resolution {@link #runSqlJoin} uses, minus printing; see that method's own javadoc for the join-folding shape. */
    private static Optional<VectorSchemaRoot> materializeJoinForUnion(SqlQuery query, LogicalPlan plan, TableCatalog catalog,
                                                                         CliArgs parsed, BufferAllocator allocator) throws Exception {
        List<ResolvedTable> tables = new ArrayList<>();
        tables.add(resolveTableFormat(query.table(), catalog));
        for (SqlQuery.JoinStep step : query.joins()) {
            tables.add(resolveTableFormat(step.rightTable(), catalog));
        }

        JoinExecution execution = new LogicalPlanExecutor().resolveJoin(plan,
                tables.stream().map(ResolvedTable::format).toList(),
                tables.stream().map(ResolvedTable::dataFileRoot).toList(),
                parsed.version, parsed.asOf);

        if (execution.base().files().isEmpty()) {
            boolean anyStepCanSynthesizeFromEmptyBase = execution.steps().stream()
                    .anyMatch(s -> s.type() == JoinType.RIGHT || s.type() == JoinType.FULL);
            if (anyStepCanSynthesizeFromEmptyBase) {
                throw new IllegalArgumentException("A RIGHT/FULL JOIN whose base table ('" + query.table()
                        + "') has zero matching files is not supported yet (would need to null-pad every row "
                        + "of the joined table using the base table's own schema, with no file left to source "
                        + "it from): " + query.table());
            }
            return Optional.empty();
        }

        List<VectorSchemaRoot> materialized = materializeJoinTablesInParallel(execution, allocator);
        VectorSchemaRoot current = null;
        try {
            current = materialized.get(0);
            materialized.set(0, null); // consumed -- the outer finally below closes it via `current` instead
            String currentAlias = query.baseAlias();
            long accumulatedBytes = execution.base().totalBytes();
            long accumulatedRows = execution.base().estimatedRowCount();

            for (int i = 0; i < execution.steps().size(); i++) {
                JoinExecution.Step step = execution.steps().get(i);
                SqlQuery.JoinStep sqlStep = query.joins().get(i);
                VectorSchemaRoot newTableRoot = materialized.get(i + 1);
                materialized.set(i + 1, null); // consumed regardless of what happens below

                if (step.table().files().isEmpty()) {
                    // newTableRoot is null here -- CombinedQueryExecutor
                    // returns null for zero files, nothing to close.
                    VectorSchemaRoot replaced = handleEmptyRightSide(step, sqlStep,
                            execution.steps().subList(i + 1, execution.steps().size()), current, allocator);
                    if (replaced == null) {
                        return Optional.empty();
                    }
                    if (currentAlias != null) {
                        VectorSchemaRoot qualified = qualifyColumns(replaced, currentAlias, allocator);
                        replaced.close();
                        current = qualified;
                    } else {
                        current = replaced;
                    }
                    currentAlias = null; // every later step's accumulated side is already alias-qualified
                    continue;
                }

                try {
                    boolean buildFromLeft = step.type() == JoinType.INNER
                            && JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, accumulatedRows,
                                    step.table().totalBytes(), step.table().estimatedRowCount());

                    VectorSchemaRoot joined = new HashJoinOperator().join(step.type(),
                            current, step.leftKeys(), currentAlias,
                            newTableRoot, step.rightKeys(), sqlStep.rightAlias(),
                            buildFromLeft, resolveResiduals(sqlStep, i), allocator);
                    current.close();
                    current = joined;
                    currentAlias = null;
                    accumulatedBytes += step.table().totalBytes();
                    accumulatedRows = JoinCostModel.accumulateRowCount(accumulatedRows, step.table().estimatedRowCount());
                } finally {
                    newTableRoot.close();
                }
            }

            if (execution.aggregate() != null) {
                VectorSchemaRoot aggregated = execution.aggregate().groupingSets().isEmpty()
                        ? new AggregateOperator().aggregate(List.of(current), execution.aggregate().groupByColumns(),
                                execution.aggregate().aggregates(), allocator)
                        : new AggregateOperator().aggregateWithGroupingSets(List.of(current),
                                execution.aggregate().groupByColumns(), execution.aggregate().groupingSets(),
                                execution.aggregate().aggregates(), execution.aggregate().groupingFunctions(), allocator);
                current.close();
                current = aggregated;
            }
            if (execution.sort() != null || execution.limit() != null) {
                List<SortKey> sortKeys = execution.sort() != null ? execution.sort().sortKeys() : List.of();
                long limitValue = execution.limit() != null ? execution.limit().limit() : -1;
                long offsetValue = execution.limit() != null ? execution.limit().offset() : 0;
                VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(current, sortKeys, limitValue, offsetValue, allocator);
                current.close();
                current = sorted;
            }

            if (execution.aggregate() == null) {
                // Unlike runSqlJoin (which prints synchronously, then closes
                // current exactly once, in one place), this method hands its
                // result to a caller that holds it open independently and
                // closes it later -- a zero-copy view sharing current's
                // vectors would leave current's *other*, unselected columns
                // (e.g. join keys not in the SELECT list) with no owner left
                // to close them. A genuine copy keeps the two lifetimes
                // fully separate instead.
                return Optional.of(projectColumns(current, query.columns(), query.columnAliases(), allocator));
            }
            VectorSchemaRoot result = current;
            current = null; // ownership transferred to the caller -- finally below must not close it
            return Optional.of(result);
        } finally {
            if (current != null) {
                current.close();
            }
            for (VectorSchemaRoot leftover : materialized) {
                if (leftover != null) {
                    leftover.close();
                }
            }
        }
    }

    /**
     * Status-table item #70 (Phase C step 2): every joined table's own
     * scan is resolved completely independently of every other one (same
     * observation {@link LogicalPlanExecutor}'s own javadoc already makes
     * for why {@code resolveSide} can run per-table with no cross-table
     * awareness) -- only the actual join <em>execution</em> depends on
     * sequencing (each step needs the accumulated result of every prior
     * one). So every table -- the base plus each step's own new table --
     * is materialized concurrently on {@link DecodeThreadPool#get()} via
     * {@link ParallelFutures}, in index order ({@code [0]} is the base,
     * {@code [1..n]} are the steps in {@code execution.steps()} order),
     * and the join chain afterward runs exactly as sequentially as
     * before -- this item only moves <em>when</em> the decode work
     * happens, not how the joins themselves execute. Shared by {@link
     * #runSqlJoin} and {@link #materializeJoinForUnion} -- both ran the
     * identical sequential-materialize-then-join loop before this.
     *
     * See {@link DecodeThreadPool}'s own javadoc for why a table-level
     * task here never also triggers #42's file-level parallelism for its
     * own table at the same time (it would risk a thread-starvation
     * deadlock on the shared pool) -- {@code CombinedQueryExecutor}
     * detects it's already running on one of this pool's own threads and
     * falls back to decoding that table's files sequentially instead.
     */
    private static List<VectorSchemaRoot> materializeJoinTablesInParallel(JoinExecution execution, BufferAllocator allocator)
            throws Exception {
        List<Callable<VectorSchemaRoot>> tasks = new ArrayList<>(1 + execution.steps().size());
        tasks.add(() -> new CombinedQueryExecutor().execute(execution.base().files(), execution.base().columns(),
                List.of(), List.of(), List.of(), -1, allocator));
        for (JoinExecution.Step step : execution.steps()) {
            tasks.add(() -> new CombinedQueryExecutor().execute(step.table().files(), step.table().columns(),
                    List.of(), List.of(), List.of(), -1, allocator));
        }
        return ParallelFutures.submitAllAndCollect(DecodeThreadPool.get(), tasks, VectorSchemaRoot::close);
    }

    /**
     * An independent copy of {@code columnNames} from {@code source} --
     * see {@link #materializeJoinForUnion}'s own javadoc for why this
     * can't be a zero-copy view there. {@code aliases} is {@code null} or
     * parallel to {@code columnNames} (bug table #16): entry {@code i},
     * when non-null, names the output field {@code columnNames.get(i)}
     * is given instead of its own source name -- e.g. a derived table's
     * own {@code SELECT a AS x FROM t} makes {@code "x"} the name the
     * outer query must be able to reference, not {@code "a"}.
     */
    private static VectorSchemaRoot projectColumns(VectorSchemaRoot source, List<String> columnNames,
                                                      List<String> aliases, BufferAllocator allocator) {
        List<Field> fields = new ArrayList<>(columnNames.size());
        for (int i = 0; i < columnNames.size(); i++) {
            Field sourceField = source.getVector(columnNames.get(i)).getField();
            String alias = aliases == null ? null : aliases.get(i);
            fields.add(alias == null ? sourceField : new Field(alias, sourceField.getFieldType(), sourceField.getChildren()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(fields), allocator);
        result.allocateNew();
        int rowCount = source.getRowCount();
        List<FieldVector> resultVectors = result.getFieldVectors();
        for (int c = 0; c < columnNames.size(); c++) {
            FieldVector sourceVector = source.getVector(columnNames.get(c));
            FieldVector resultVector = resultVectors.get(c);
            for (int r = 0; r < rowCount; r++) {
                resultVector.copyFromSafe(r, r, sourceVector);
            }
        }
        result.setRowCount(rowCount);
        return result;
    }

    /**
     * Bug table #16: renames whichever of {@code root}'s own fields
     * correspond to a plain {@code Column} SELECT item that had an
     * {@code AS} alias -- applied as the very last step before a result
     * is printed or handed to a caller, never earlier, since {@code
     * HAVING}/window functions/{@code DISTINCT}/{@code ORDER BY} all
     * still look {@code columns} up by its source name (see {@code
     * SqlQuery.columnAliases}'s own javadoc). A no-op, returning {@code
     * root} unchanged, when {@code aliases} is {@code null} or carries no
     * alias at all -- the common case, so there's nothing to rename and
     * no reason to pay for a copy. Unlike {@link #projectColumns}, this
     * keeps every one of {@code root}'s own existing columns, in their
     * existing order, renaming only the ones a {@code columns} entry
     * matches by name -- correct regardless of whether {@code root} also
     * carries columns {@code columns} doesn't mention (e.g. an
     * aggregate's own group-by/output columns, never aliased by this
     * path at all).
     */
    private static VectorSchemaRoot applyColumnAliases(VectorSchemaRoot root, List<String> columns,
                                                          List<String> aliases, BufferAllocator allocator) {
        if (aliases == null || aliases.stream().allMatch(a -> a == null)) {
            return root;
        }
        Map<String, String> renames = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            if (aliases.get(i) != null) {
                renames.put(columns.get(i), aliases.get(i));
            }
        }
        List<Field> renamedFields = new ArrayList<>();
        for (Field field : root.getSchema().getFields()) {
            String alias = renames.get(field.getName());
            renamedFields.add(alias == null ? field : new Field(alias, field.getFieldType(), field.getChildren()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(renamedFields), allocator);
        result.allocateNew();
        List<FieldVector> sourceVectors = root.getFieldVectors();
        List<FieldVector> resultVectors = result.getFieldVectors();
        int rowCount = root.getRowCount();
        for (int c = 0; c < sourceVectors.size(); c++) {
            for (int r = 0; r < rowCount; r++) {
                resultVectors.get(c).copyFromSafe(r, r, sourceVectors.get(c));
            }
        }
        result.setRowCount(rowCount);
        return result;
    }

    /**
     * {@code FROM (SELECT ...) AS alias}: materializes the derived
     * table's own inner query first via {@link #materializeForUnion} --
     * the exact same resolve-and-materialize machinery a UNION branch
     * already gets, since both need the same thing: an arbitrary
     * {@code SqlQuery}'s result held fully in memory before anything else
     * can run on top of it -- then applies this outer query's own
     * {@code WHERE} (via {@link PredicateFilterOperator}, since there's no
     * file left to push it down to), {@code GROUP BY}/aggregates, and
     * {@code ORDER BY}/{@code LIMIT} on that materialized result, in that
     * order, same as every other query shape in this engine.
     */
    private static void runSqlDerivedTable(SqlQuery query, TableCatalog catalog, CliArgs parsed,
                                              BufferAllocator allocator) throws Exception {
        // SQL engine, computed SELECT expressions increment 1: the outer
        // query's own computed columns are also deliberately out of scope
        // for this increment -- see materializeForUnion's own guard for
        // the inner query's half of this same boundary.
        if (!query.computedColumns().isEmpty()) {
            throw new IllegalArgumentException(
                    "A computed SELECT expression in a derived table's outer query is not supported yet: " + query.baseAlias());
        }
        // Window functions increment 1: same boundary as computedColumns above.
        if (!query.windowFunctions().isEmpty()) {
            throw new IllegalArgumentException(
                    "A window function in a derived table's outer query is not supported yet: " + query.baseAlias());
        }
        Optional<VectorSchemaRoot> innerResult = materializeForUnion(query.derivedFrom(), catalog, parsed, allocator);
        if (innerResult.isEmpty()) {
            System.out.println("0 row(s)");
            return;
        }

        applyOuterPostProcessingAndPrint(innerResult.get(), query, allocator);
    }

    /**
     * The common "materialized result -&gt; WHERE -&gt; GROUP BY/aggregates
     * -&gt; ORDER BY/LIMIT -&gt; final SELECT projection -&gt; print" tail
     * shared by a derived table's outer query ({@link #runSqlDerivedTable})
     * and a recursive CTE's outer query ({@link #runSqlRecursiveCte}) --
     * both already have their own inner result fully materialized in
     * memory by the time this runs, with nothing left to push down to a
     * file scan. Takes ownership of {@code materialized} (closes it, or
     * whatever it gets replaced by along the way, exactly once).
     */
    private static void applyOuterPostProcessingAndPrint(VectorSchemaRoot materialized, SqlQuery query,
                                                            BufferAllocator allocator) throws Exception {
        VectorSchemaRoot current = materialized;
        try {
            if (query.predicate() != null) {
                VectorSchemaRoot filtered = new PredicateFilterOperator().filter(current, query.predicate(), allocator);
                current.close();
                current = filtered;
            }

            boolean aggregating = !query.groupByColumns().isEmpty() || !query.aggregates().isEmpty();
            if (aggregating) {
                VectorSchemaRoot aggregated = new AggregateOperator().aggregate(
                        List.of(current), query.groupByColumns(), query.aggregates(), allocator);
                current.close();
                current = aggregated;
            }

            if (!query.orderBy().isEmpty() || query.limit() >= 0) {
                VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(current, query.orderBy(), query.limit(), query.offset(), allocator);
                current.close();
                current = sorted;
            }

            // Same "aggregate's own output is already the final shape"
            // convention runSqlJoin already uses -- only trim down to the
            // explicit SELECT list when nothing aggregated (an aggregate's
            // groupBy++outputs IS that final shape already).
            if (!aggregating && !query.columns().isEmpty()) {
                VectorSchemaRoot projected = projectColumns(current, query.columns(), query.columnAliases(), allocator);
                current.close();
                current = projected;
            }

            printHeader(current);
            printRows(current, current.getRowCount());
            System.out.println();
            System.out.println(current.getRowCount() + " row(s)");
        } finally {
            current.close();
        }
    }

    /**
     * {@code FROM base, LATERAL (SELECT ...) AS alias} / {@code CROSS
     * JOIN LATERAL} / {@code LEFT JOIN LATERAL ... ON true} -- see {@link
     * SqlQuery.LateralJoin}'s own javadoc for why this is a genuine
     * nested-loop join, not a {@code HashJoinOperator} build/probe.
     *
     * Both sides are materialized exactly once via {@link
     * #materializeForUnion} -- the outer table with {@code query}'s own
     * predicate pushed down via real decode (identical to any ordinary
     * single-table query), the lateral subquery's base table with its own
     * non-correlated filter pushed down the same way, {@code ORDER BY}/
     * {@code LIMIT} deliberately withheld (those apply per correlated
     * group, not globally -- see {@link #expandLateral}). {@link
     * #expandLateral} then does the actual per-outer-row correlation
     * filter + sort + limit + widen-and-concatenate work.
     */
    private static void runSqlLateral(SqlQuery query, TableCatalog catalog, CliArgs parsed,
                                        BufferAllocator allocator) throws Exception {
        SqlQuery.LateralJoin lateral = query.lateralJoin();
        SqlQuery innerQuery = lateral.innerQuery();
        String outerAlias = lateral.outerAlias();
        String innerAlias = innerQuery.baseAlias();

        // Every bare physical column actually needed from the outer table:
        // its own share of the final SELECT/ORDER BY, plus every
        // correlation key's left (outer) column.
        Set<String> outerColumnsNeeded = new LinkedHashSet<>();
        for (String c : query.columns()) {
            if (c.startsWith(outerAlias + ".")) {
                outerColumnsNeeded.add(c.substring(outerAlias.length() + 1));
            }
        }
        for (SortKey k : query.orderBy()) {
            if (k.column().startsWith(outerAlias + ".")) {
                outerColumnsNeeded.add(k.column().substring(outerAlias.length() + 1));
            }
        }
        for (SqlQuery.JoinKeyPair key : lateral.correlationKeys()) {
            outerColumnsNeeded.add(key.leftColumn());
        }

        SqlQuery outerMaterializationQuery = new SqlQuery(query.table(), null, List.copyOf(outerColumnsNeeded),
                query.predicate(), List.of(), List.of(), List.of(), -1, 0, List.of(), List.of(), null,
                List.of(), List.of(), List.of(), List.of(), null, null, false, null, null);
        Optional<VectorSchemaRoot> outerResult = materializeForUnion(outerMaterializationQuery, catalog, parsed, allocator);
        if (outerResult.isEmpty()) {
            System.out.println("0 row(s)");
            return;
        }
        VectorSchemaRoot outerRoot = outerResult.get();

        try {
            // The lateral subquery's own ORDER BY/LIMIT are deliberately
            // withheld here -- they're a per-correlated-group operation
            // (applied once per outer row in expandLateral), not a global
            // one; materializing with them here would compute "top N
            // overall", not "top N per outer row". Also needs every
            // correlation key's right (inner) column and ORDER BY column
            // decoded even when not in the subquery's own SELECT list --
            // e.g. "SELECT amount FROM orders o WHERE o.customer_id = c.id"
            // never selects customer_id, but expandLateral's per-outer-row
            // filter still needs it to apply the correlation.
            Set<String> innerColumnsNeeded = new LinkedHashSet<>(innerQuery.columns());
            for (SqlQuery.JoinKeyPair key : lateral.correlationKeys()) {
                innerColumnsNeeded.add(key.rightColumn());
            }
            for (SortKey k : innerQuery.orderBy()) {
                innerColumnsNeeded.add(k.column());
            }
            SqlQuery innerMaterializationQuery = new SqlQuery(innerQuery.table(), null, List.copyOf(innerColumnsNeeded),
                    innerQuery.predicate(), List.of(), List.of(), List.of(), -1, 0, List.of(), List.of(), null,
                    List.of(), List.of(), List.of(), List.of(), null, null, false, null, null);
            Optional<VectorSchemaRoot> innerResult = materializeForUnion(innerMaterializationQuery, catalog, parsed, allocator);
            if (innerResult.isEmpty()) {
                if (!lateral.preserveOuterRows()) {
                    System.out.println("0 row(s)");
                    return;
                }
                throw new IllegalArgumentException("LEFT JOIN LATERAL where the lateral subquery's own table '"
                        + innerQuery.table() + "' has no matching files is not supported yet (every NULL-widened "
                        + "row would need that table's schema, which isn't available without at least one file)");
            }
            VectorSchemaRoot innerRoot = innerResult.get();
            try {
                VectorSchemaRoot combined = expandLateral(outerRoot, outerAlias, innerRoot, innerAlias, lateral, allocator);
                try {
                    VectorSchemaRoot result = combined;
                    if (!query.orderBy().isEmpty() || query.limit() >= 0) {
                        VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(combined, query.orderBy(), query.limit(), allocator);
                        result = sorted;
                    }
                    try {
                        VectorSchemaRoot toPrint = query.columns().isEmpty() ? result
                                : projectColumns(result, query.columns(), query.columnAliases(), allocator);
                        try {
                            printHeader(toPrint);
                            printRows(toPrint, toPrint.getRowCount());
                            System.out.println();
                            System.out.println(toPrint.getRowCount() + " row(s)");
                        } finally {
                            if (toPrint != result) {
                                toPrint.close();
                            }
                        }
                    } finally {
                        if (result != combined) {
                            result.close();
                        }
                    }
                } finally {
                    combined.close();
                }
            } finally {
                innerRoot.close();
            }
        } finally {
            outerRoot.close();
        }
    }

    /**
     * The nested-loop core of a LATERAL join: for each outer row, applies
     * {@code lateral.correlationKeys()} as an equality filter against the
     * already-materialized {@code innerRoot} (via {@link
     * PredicateFilterOperator} -- a {@code NULL} correlation value short-
     * circuits to zero matches directly, SQL's "NULL = anything is never
     * true" rule, without even building a predicate for it), then {@code
     * lateral.innerQuery()}'s own {@code ORDER BY}/{@code LIMIT} (via
     * {@link SortLimitOperator}), then widens (outer columns ++ inner
     * columns, {@code NULL}-padding the inner side for an unmatched outer
     * row when {@code preserveOuterRows}, dropping it entirely otherwise)
     * and concatenates via {@link VectorSchemaRootAppender} -- the exact
     * same widen-and-concatenate shape {@code AggregateOperator
     * .aggregateWithGroupingSets} already uses for an omitted
     * grouping-set column.
     */
    private static VectorSchemaRoot expandLateral(VectorSchemaRoot outerRoot, String outerAlias,
                                                     VectorSchemaRoot innerRoot, String innerAlias,
                                                     SqlQuery.LateralJoin lateral, BufferAllocator allocator) {
        int outerFieldCount = outerRoot.getFieldVectors().size();
        List<Field> combinedFields = new ArrayList<>();
        for (Field f : outerRoot.getSchema().getFields()) {
            combinedFields.add(new Field(outerAlias + "." + f.getName(), f.getFieldType(), f.getChildren()));
        }
        for (Field f : innerRoot.getSchema().getFields()) {
            combinedFields.add(new Field(innerAlias + "." + f.getName(), f.getFieldType(), f.getChildren()));
        }
        Schema combinedSchema = new Schema(combinedFields);

        VectorSchemaRoot combined = VectorSchemaRoot.create(combinedSchema, allocator);
        combined.allocateNew();
        combined.setRowCount(0);

        List<SortKey> innerOrderBy = lateral.innerQuery().orderBy();
        long innerLimit = lateral.innerQuery().limit();

        for (int outerRow = 0; outerRow < outerRoot.getRowCount(); outerRow++) {
            boolean anyCorrelationNull = false;
            Predicate correlationPredicate = null;
            for (SqlQuery.JoinKeyPair key : lateral.correlationKeys()) {
                Comparable<?> value = scalarCellValue(outerRoot.getVector(key.leftColumn()), outerRow);
                if (value == null) {
                    anyCorrelationNull = true;
                    break;
                }
                Predicate cmp = Predicate.compare(key.rightColumn(), ComparisonOp.EQ, value);
                correlationPredicate = correlationPredicate == null ? cmp : Predicate.and(correlationPredicate, cmp);
            }

            VectorSchemaRoot matched;
            if (anyCorrelationNull) {
                matched = VectorSchemaRoot.create(innerRoot.getSchema(), allocator);
                matched.allocateNew();
                matched.setRowCount(0);
            } else {
                try (VectorSchemaRoot filtered = new PredicateFilterOperator().filter(innerRoot, correlationPredicate, allocator)) {
                    matched = new SortLimitOperator().sortAndLimit(filtered, innerOrderBy, innerLimit, allocator);
                }
            }
            try (VectorSchemaRoot rowBatch = buildLateralRowBatch(combinedSchema, outerRoot, outerRow, matched,
                    lateral.preserveOuterRows(), outerFieldCount, allocator)) {
                if (rowBatch.getRowCount() > 0) {
                    VectorSchemaRootAppender.append(combined, rowBatch);
                }
            } finally {
                matched.close();
            }
        }
        return combined;
    }

    /** One outer row's contribution: 0 rows (unmatched, dropped), 1 NULL-widened row (unmatched, preserved), or one row per matched/sorted/limited inner row -- see {@link #expandLateral}'s own javadoc. */
    private static VectorSchemaRoot buildLateralRowBatch(Schema combinedSchema, VectorSchemaRoot outerRoot, int outerRow,
                                                            VectorSchemaRoot matched, boolean preserveOuterRows,
                                                            int outerFieldCount, BufferAllocator allocator) {
        int matchedRows = matched.getRowCount();
        int rowCount = matchedRows > 0 ? matchedRows : (preserveOuterRows ? 1 : 0);

        VectorSchemaRoot batch = VectorSchemaRoot.create(combinedSchema, allocator);
        batch.allocateNew();
        List<FieldVector> batchVectors = batch.getFieldVectors();
        for (int r = 0; r < rowCount; r++) {
            for (int c = 0; c < outerFieldCount; c++) {
                batchVectors.get(c).copyFromSafe(outerRow, r, outerRoot.getVector(c));
            }
        }
        if (matchedRows > 0) {
            for (int r = 0; r < matchedRows; r++) {
                for (int c = 0; c < matched.getFieldVectors().size(); c++) {
                    batchVectors.get(outerFieldCount + c).copyFromSafe(r, r, matched.getVector(c));
                }
            }
        }
        // else rowCount == 1 (preserveOuterRows, zero matches): every inner
        // field stays exactly as allocateNew() leaves it -- NULL -- same
        // widening convention AggregateOperator.aggregateWithGroupingSets
        // already uses for an omitted grouping-set column.
        batch.setRowCount(rowCount);
        return batch;
    }

    /** Safety cap on {@link #runSqlRecursiveCte}'s fixed-point loop -- a clear error, not a hang, for cyclic/non-terminating data. */
    private static final int MAX_RECURSIVE_CTE_ITERATIONS = 10_000;

    /**
     * {@code WITH RECURSIVE alias [(cols)] AS (anchor UNION ALL recursive)
     * SELECT ...} -- see {@link SqlQuery.RecursiveCte}'s own javadoc for
     * the full scope. Semi-naive fixed-point iteration: the anchor
     * materializes once, then each iteration evaluates the recursive
     * branch against only the <em>previous</em> iteration's new rows (the
     * "frontier") via {@link #evaluateRecursiveBranch}, appending its own
     * new rows to the accumulated result, until an iteration produces zero
     * new rows (the fixed point) or {@link #MAX_RECURSIVE_CTE_ITERATIONS}
     * is hit. The outer query's own WHERE/GROUP BY/aggregates/ORDER BY/
     * LIMIT then apply to the fully-resolved result via the exact same
     * {@link #applyOuterPostProcessingAndPrint} a derived table's outer
     * query already uses.
     */
    private static void runSqlRecursiveCte(SqlQuery query, TableCatalog catalog, CliArgs parsed,
                                              BufferAllocator allocator) throws Exception {
        SqlQuery.RecursiveCte cte = query.recursiveCte();
        List<String> outputColumns = cte.outputColumns();

        Optional<VectorSchemaRoot> anchorResult = materializeForUnion(cte.anchorTableQuery(), catalog, parsed, allocator);
        if (anchorResult.isEmpty()) {
            System.out.println("0 row(s)");
            return;
        }
        VectorSchemaRoot anchorRoot;
        try (VectorSchemaRoot rawAnchor = anchorResult.get()) {
            anchorRoot = selectAndRename(rawAnchor, cte.anchorTableQuery().columns(), outputColumns, allocator);
        }

        VectorSchemaRoot result = anchorRoot;
        VectorSchemaRoot frontier = anchorRoot;
        boolean frontierOwnedSeparately = false;
        int iterations = 0;
        boolean success = false;
        try {
            while (frontier.getRowCount() > 0) {
                if (++iterations > MAX_RECURSIVE_CTE_ITERATIONS) {
                    throw new IllegalArgumentException("WITH RECURSIVE exceeded " + MAX_RECURSIVE_CTE_ITERATIONS
                            + " iterations -- possible infinite/cyclic recursion");
                }
                VectorSchemaRoot nextFrontier = evaluateRecursiveBranch(cte.recursiveQuery(), cte.cteAlias(),
                        outputColumns, frontier, catalog, parsed, allocator);
                if (frontierOwnedSeparately) {
                    frontier.close();
                }
                frontier = nextFrontier;
                frontierOwnedSeparately = true;
                if (frontier.getRowCount() > 0) {
                    VectorSchemaRootAppender.append(result, frontier);
                }
            }
            success = true;
        } finally {
            if (frontierOwnedSeparately) {
                frontier.close();
            }
            if (!success) {
                result.close();
            }
        }

        applyOuterPostProcessingAndPrint(result, query, allocator);
    }

    /**
     * One semi-naive iteration: evaluates {@code recursiveQuery}'s single
     * {@code JOIN} step with {@code frontier} substituted for whichever
     * side names {@code cteAlias} -- the real table side is resolved fresh
     * from the catalog every iteration (its content never changes across
     * iterations, but caching it is deliberately not done in this first
     * pass). {@code frontier} is never resolved against the catalog.
     * Returns the next frontier, renamed down to {@code outputColumns}
     * (position-for-position with {@code recursiveQuery.columns()},
     * alias-qualified -- a computed SELECT expression is rejected at
     * translation time, so this positional mapping is always exact).
     */
    private static VectorSchemaRoot evaluateRecursiveBranch(SqlQuery recursiveQuery, String cteAlias,
                                                                List<String> outputColumns, VectorSchemaRoot frontier,
                                                                TableCatalog catalog, CliArgs parsed,
                                                                BufferAllocator allocator) throws Exception {
        SqlQuery.JoinStep step = recursiveQuery.joins().get(0);
        boolean baseIsCte = cteAlias.equals(recursiveQuery.table());
        String realAlias = baseIsCte ? step.rightAlias() : recursiveQuery.baseAlias();
        String realTableName = baseIsCte ? step.rightTable() : recursiveQuery.table();

        Set<String> realColumnsNeeded = new LinkedHashSet<>();
        for (String c : recursiveQuery.columns()) {
            if (c.startsWith(realAlias + ".")) {
                realColumnsNeeded.add(c.substring(realAlias.length() + 1));
            }
        }
        for (SqlQuery.JoinKeyPair key : step.keys()) {
            realColumnsNeeded.add(baseIsCte ? key.rightColumn() : key.leftColumn());
        }

        SqlQuery realSideQuery = new SqlQuery(realTableName, null, List.copyOf(realColumnsNeeded),
                baseIsCte ? step.rightPredicate() : recursiveQuery.predicate(),
                List.of(), List.of(), List.of(), -1, 0, List.of(), List.of(), null,
                List.of(), List.of(), List.of(), List.of(), null, null, false, null, null);
        Optional<VectorSchemaRoot> realSideResult = materializeForUnion(realSideQuery, catalog, parsed, allocator);
        if (realSideResult.isEmpty()) {
            throw new IllegalArgumentException("WITH RECURSIVE's recursive branch where its real table '"
                    + realTableName + "' has no matching files is not supported yet (the join step can't "
                    + "run without that table's schema)");
        }
        VectorSchemaRoot realSide = realSideResult.get();
        VectorSchemaRoot rawResult;
        try {
            VectorSchemaRoot left = baseIsCte ? frontier : realSide;
            VectorSchemaRoot right = baseIsCte ? realSide : frontier;
            List<String> leftKeys = step.keys().stream().map(SqlQuery.JoinKeyPair::leftColumn).toList();
            List<String> rightKeys = step.keys().stream().map(SqlQuery.JoinKeyPair::rightColumn).toList();
            rawResult = new HashJoinOperator().join(step.type(), left, leftKeys, recursiveQuery.baseAlias(),
                    right, rightKeys, step.rightAlias(), false, List.of(), allocator);
        } finally {
            realSide.close();
        }
        try {
            return selectAndRename(rawResult, recursiveQuery.columns(), outputColumns, allocator);
        } finally {
            rawResult.close();
        }
    }

    /** Selects {@code sourceNames} from {@code source} (by name, any order) into a new root with those columns renamed to {@code newNames}, position-for-position. */
    private static VectorSchemaRoot selectAndRename(VectorSchemaRoot source, List<String> sourceNames,
                                                       List<String> newNames, BufferAllocator allocator) {
        List<Field> fields = new ArrayList<>();
        for (int i = 0; i < sourceNames.size(); i++) {
            Field f = source.getVector(sourceNames.get(i)).getField();
            fields.add(new Field(newNames.get(i), f.getFieldType(), f.getChildren()));
        }
        VectorSchemaRoot result = VectorSchemaRoot.create(new Schema(fields), allocator);
        result.allocateNew();
        int rowCount = source.getRowCount();
        for (int i = 0; i < sourceNames.size(); i++) {
            FieldVector dest = result.getVector(i);
            FieldVector src = source.getVector(sourceNames.get(i));
            for (int r = 0; r < rowCount; r++) {
                dest.copyFromSafe(r, r, src);
            }
        }
        result.setRowCount(rowCount);
        return result;
    }

    private static void printResolvedSummary(String displayName, String versionLabel, ResolvedScan resolved) {
        System.out.println("Table: " + displayName + " (" + versionLabel + " " + resolved.snapshotVersion() + ")");
        System.out.println("Files: " + resolved.files().size() + " / " + resolved.totalFilesInSnapshot()
                + " (skipped " + resolved.filesSkipped() + " via partition/file-stats pruning)");
        System.out.println();
    }

    /**
     * The {@code --sql} path's unified per-file streaming print, for either
     * table format — a bare {@code SELECT} with no {@code LIMIT} always
     * prints every row (see {@link #runSql}'s own javadoc), so unlike
     * {@link #scanAndPrintPerFile} (the flag-based {@code --table} path's
     * own version, untouched, which caps output at {@code --limit}), this
     * has no row cap at all.
     */
    private static void scanAndPrintAllFiles(List<FileScan> files, List<String> columns,
                                               List<String> columnAliases, BufferAllocator allocator) throws Exception {
        ParquetToArrowReader reader = new ParquetToArrowReader();
        int totalRows = 0;
        boolean headerPrinted = false;

        for (FileScan file : files) {
            try (VectorSchemaRoot root = reader.read(file.dataFile(), allocator, columns,
                    file.residualPredicate(), file.partitionValues())) {
                VectorSchemaRoot toPrint = applyColumnAliases(root, columns, columnAliases, allocator);
                try {
                    if (!headerPrinted) {
                        printHeader(toPrint);
                        headerPrinted = true;
                    }
                    printRows(toPrint, toPrint.getRowCount());
                    totalRows += toPrint.getRowCount();
                } finally {
                    if (toPrint != root) {
                        toPrint.close();
                    }
                }
            }
        }

        System.out.println();
        System.out.println(totalRows + " row(s)");
    }

    /**
     * SQL engine Phase 2: a bare {@code LIMIT} with no {@code ORDER BY}/
     * {@code GROUP BY} means "any N matching rows" — stops as soon as
     * {@code limit} rows are collected, the same {@code remaining <= 0}
     * early-stop idiom {@link #scanAndPrintPerFile} (the flag-based
     * {@code --table}/{@code --limit} path) already uses, ported to this
     * path's {@code FileScan}-list signature. Package-private, not
     * {@code private}, specifically so a test can call it directly with a
     * hand-built {@code FileScan} list to prove a later file is genuinely
     * never opened once satisfied — the same package-private-for-testing
     * convention {@code CliArgs}/{@code TableResolver} already use.
     */
    static void scanAndPrintUpToLimit(List<FileScan> files, List<String> columns, long limit,
                                       BufferAllocator allocator) throws Exception {
        scanAndPrintUpToLimit(files, columns, null, limit, allocator);
    }

    private static void scanAndPrintUpToLimit(List<FileScan> files, List<String> columns, List<String> columnAliases,
                                                 long limit, BufferAllocator allocator) throws Exception {
        ParquetToArrowReader reader = new ParquetToArrowReader();
        long remaining = limit;
        long totalRows = 0;
        boolean headerPrinted = false;

        for (FileScan file : files) {
            if (remaining <= 0) {
                break; // the real proof point -- a later file's TableLocation is never even opened
            }
            try (VectorSchemaRoot root = reader.read(file.dataFile(), allocator, columns,
                    file.residualPredicate(), file.partitionValues())) {
                VectorSchemaRoot toPrint = applyColumnAliases(root, columns, columnAliases, allocator);
                try {
                    if (!headerPrinted) {
                        printHeader(toPrint);
                        headerPrinted = true;
                    }
                    int toPrintCount = (int) Math.min(toPrint.getRowCount(), remaining);
                    printRows(toPrint, toPrintCount);
                    totalRows += toPrintCount;
                    remaining -= toPrintCount;
                } finally {
                    if (toPrint != root) {
                        toPrint.close();
                    }
                }
            }
        }

        System.out.println();
        System.out.println(totalRows + " row(s)");
    }

    /**
     * REST-catalog counterpart of a plain {@code TableLocation}-based
     * Iceberg open — connects via {@link IcebergRestConfiguration}
     * (env-var-configured, one catalog connection per process) and
     * parses the {@code icebergrest://} reference via {@link
     * IcebergRestLocation}. {@code raw} must already satisfy {@link
     * IcebergRestLocation#isRestUri} — checked by the caller first,
     * before this is reached.
     */
    private static IcebergTableFormat openIcebergRest(String raw) {
        Catalog restCatalog = IcebergRestConfiguration.connect();
        TableIdentifier identifier = IcebergRestLocation.parseTableIdentifier(raw);
        return new IcebergTableFormat(restCatalog, identifier);
    }

    /**
     * The Iceberg counterpart of both {@link #run}'s flag-based path and
     * {@link #runSql}'s combine-mode path, unified into one helper since
     * Iceberg always routes through {@link CombinedQueryExecutor} —
     * deliberately, so it doesn't need its own parallel per-file-streaming
     * implementation the way Delta's plain-scan path has. Delta's own
     * plain-scan-vs-combine-mode split in {@link #run}/{@link #runSql} is
     * completely untouched; this is reached only once {@link
     * DetectedFormat#detect} says the table is Iceberg, or once {@link
     * IcebergRestLocation#isRestUri} says it's a REST-catalog reference.
     * Works identically either way — {@code tableFormat} may have been
     * constructed path-based or catalog-based; this method only ever
     * calls its format-agnostic {@code TableFormat} surface plus the new
     * {@link IcebergTableFormat#location} accessor, which both
     * constructors populate correctly.
     *
     * @param displayName  what to print as "Table: ..." — the original
     *                     {@code TableLocation} for a path-based table,
     *                     or the raw {@code icebergrest://} reference for
     *                     a catalog-based one.
     * @param queryLimit   the real SQL-style {@code LIMIT} passed to {@link
     *                     CombinedQueryExecutor} ({@code -1} = none) — for
     *                     the flag-based path this is always {@code -1};
     *                     row capping there is {@code printCap} instead,
     *                     mirroring how {@code --limit} already behaves for
     *                     Delta (a print cap, not a query {@code LIMIT}).
     * @param printCap     how many of the resulting rows to actually print.
     * @param limitForFooter 0 when {@code printCap} isn't a CLI {@code --limit}
     *                     in play (the SQL path), otherwise the original
     *                     {@code --limit} value, purely for the footer line.
     */
    private static void runIceberg(IcebergTableFormat tableFormat, String displayName, Predicate predicate,
                                    List<String> columns, List<String> groupByColumns,
                                    List<AggregateSpec> aggregates, List<SortKey> orderBy, long queryLimit,
                                    int printCap, int limitForFooter, Long version, Instant asOf,
                                    BufferAllocator allocator) throws Exception {
        NormalizedSnapshot snapshot = version != null ? tableFormat.atVersion(version)
                : asOf != null ? tableFormat.atTimestamp(asOf)
                : tableFormat.latest();
        // Every DataFileRef path Iceberg reports is already absolute (confirmed
        // this session, both path-based and catalog-based), so this is only
        // ever used for its local-vs-remote dispatch, never its string value --
        // deriving it from the table's own reported location works uniformly
        // for both construction paths, not just a TableLocation-supplied one.
        TableLocation dataFileRoot = TableLocation.fromStringWithEnvironmentConfig(tableFormat.location());

        boolean aggregating = !groupByColumns.isEmpty() || !aggregates.isEmpty();
        Set<String> neededColumns = new LinkedHashSet<>();
        if (aggregating) {
            neededColumns.addAll(groupByColumns);
            for (AggregateSpec spec : aggregates) {
                neededColumns.add(spec.column());
            }
        } else {
            if (columns != null) {
                neededColumns.addAll(columns);
            }
            for (SortKey key : orderBy) {
                neededColumns.add(key.column());
            }
        }
        List<String> projectedColumns = List.copyOf(neededColumns);

        NormalizedScanPlan plan = new QueryPlanner().planNormalized(snapshot, predicate, projectedColumns);
        printIcebergSummary(displayName, snapshot, plan);

        if (plan.getFilesToScan().isEmpty()) {
            System.out.println("0 row(s)");
            return;
        }

        List<FileScan> files = new ArrayList<>();
        for (DataFileRef file : plan.getFilesToScan()) {
            TableLocation dataFile = dataFileRoot.resolve(file.getPath());
            Predicate perFileResidual =
                    PartitionValueSubstituter.simplify(plan.getResidualPredicate(), file.getPartitionValues());
            files.add(new FileScan(dataFile, perFileResidual, file.getPartitionValues()));
        }

        try (VectorSchemaRoot result = new CombinedQueryExecutor().execute(files, projectedColumns,
                groupByColumns, aggregates, orderBy, queryLimit, allocator)) {
            printHeader(result);
            int toPrint = Math.min(result.getRowCount(), printCap);
            printRows(result, toPrint);
            System.out.println();
            // The true total is already known here (CombinedQueryExecutor never
            // stops early, unlike Delta's per-file streaming loop), so this can
            // state it exactly rather than Delta's vaguer "more may exist."
            System.out.println(toPrint + " row(s)"
                    + (toPrint < result.getRowCount()
                    ? " shown of " + result.getRowCount() + " total (--limit " + limitForFooter + ")"
                    : ""));
        }
    }

    private static void printIcebergSummary(String displayName, NormalizedSnapshot snapshot, NormalizedScanPlan plan) {
        // Iceberg's "version" is a non-sequential snapshotId, not Delta's small
        // sequential integer -- see IcebergTableFormat's javadoc; stated plainly
        // here rather than printed as if it meant the same thing as Delta's.
        System.out.println("Table: " + displayName + " (Iceberg snapshot " + snapshot.getVersion() + ")");
        System.out.println("Files: " + plan.getFilesToScan().size() + " / " + plan.getTotalFilesInSnapshot()
                + " (skipped " + plan.getFilesSkipped() + " via partition/file-stats pruning)");
        System.out.println();
    }

    private static Snapshot resolveSnapshot(SnapshotManager snapshotManager, Long version, java.time.Instant asOf) {
        return version != null ? snapshotManager.atVersion(version)
                : asOf != null ? snapshotManager.atTimestamp(asOf)
                : snapshotManager.latest();
    }

    private static void printTableAndFileSummary(TableLocation tableRoot, Snapshot snapshot, ScanPlan plan) {
        System.out.println("Table: " + tableRoot + " (version " + snapshot.getVersion() + ")");
        System.out.println("Files: " + plan.getFilesToScan().size() + " / " + plan.getTotalFilesInSnapshot()
                + " (skipped " + plan.getFilesSkipped() + " via partition/file-stats pruning)");
        System.out.println();
    }

    /**
     * @param cliLimitForFooter 0 when no CLI {@code --limit} was in play (the
     *                          SQL path), otherwise the original {@code --limit}
     *                          value, purely to phrase the trailing row-count line.
     */
    private static void scanAndPrintPerFile(TableLocation tableRoot, ScanPlan plan, BufferAllocator allocator,
                                             int remainingLimit, int cliLimitForFooter) throws Exception {
        ParquetToArrowReader reader = new ParquetToArrowReader();
        int totalRows = 0;
        boolean headerPrinted = false;
        int remaining = remainingLimit;

        for (AddFile file : plan.getFilesToScan()) {
            if (remaining <= 0) {
                break;
            }
            TableLocation dataFile = tableRoot.resolve(file.getPath());
            Predicate perFileResidual =
                    PartitionValueSubstituter.simplify(plan.getResidualPredicate(), file.getPartitionValues());

            try (VectorSchemaRoot root = reader.read(dataFile, allocator, plan.getProjectedColumns(),
                    perFileResidual, file.getPartitionValues())) {
                if (!headerPrinted) {
                    printHeader(root);
                    headerPrinted = true;
                }
                int toPrint = Math.min(root.getRowCount(), remaining);
                printRows(root, toPrint);
                totalRows += toPrint;
                remaining -= toPrint;
            }
        }

        System.out.println();
        System.out.println(totalRows + " row(s)"
                + (remaining <= 0 && cliLimitForFooter > 0 ? " (hit --limit " + cliLimitForFooter + ", more may exist)" : ""));
    }

    private static void printHeader(VectorSchemaRoot root) {
        List<String> names = root.getSchema().getFields().stream().map(Field::getName).collect(Collectors.toList());
        System.out.println(String.join(" | ", names));
        System.out.println("-".repeat(names.stream().mapToInt(String::length).sum() + 3 * names.size()));
    }

    private static void printRows(VectorSchemaRoot root, int count) {
        List<FieldVector> vectors = root.getFieldVectors();
        for (int r = 0; r < count; r++) {
            List<String> cells = new ArrayList<>();
            for (FieldVector v : vectors) {
                Object value = v.getObject(r);
                cells.add(value == null ? "NULL" : value.toString());
            }
            System.out.println(String.join(" | ", cells));
        }
    }
}
