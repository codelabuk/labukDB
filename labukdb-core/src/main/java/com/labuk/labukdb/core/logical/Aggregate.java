package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.execution.AggregateSpec;
import com.labuk.labukdb.core.execution.GroupingSpec;

import java.util.List;

/**
 * A {@code GROUP BY} + aggregate-functions node. Reuses the existing
 * {@link AggregateSpec} shape directly.
 *
 * @param groupByColumns the full, deduplicated, first-seen-order union of
 *              every column appearing in any entry of {@code groupingSets}
 *              -- exactly what plain {@code GROUP BY a, b} already meant
 *              before this field existed, so every existing single-set
 *              query (where {@code groupingSets} is empty) keeps this
 *              field's original meaning untouched. This is also what
 *              {@link com.labuk.labukdb.core.logical.PushProjectIntoScan}
 *              reads to decide which columns the reader must decode, so it
 *              must list every column any grouping set could possibly need
 *              -- never just one set's own narrower list.
 * @param groupingSets GROUPING SETS/CUBE/ROLLUP (SQL engine increment):
 *              empty for an ordinary single-grouping-set {@code GROUP BY}
 *              -- the historical, still-default shape, executed completely
 *              unchanged via {@link
 *              com.labuk.labukdb.core.execution.AggregateOperator#aggregate}.
 *              Non-empty means the query named multiple grouping sets
 *              (explicitly via {@code GROUPING SETS (...)}, or expanded at
 *              parse time from {@code CUBE(...)}/{@code ROLLUP(...)} --
 *              see {@code SqlQueryTranslator}'s own javadoc for the exact
 *              expansion rule); each entry is one grouping set's own
 *              column list (a subset of {@code groupByColumns}, in that
 *              set's own order), including the empty list for a grand-total
 *              row. Executed via {@link
 *              com.labuk.labukdb.core.execution.AggregateOperator#aggregateWithGroupingSets}
 *              instead: one ordinary aggregation pass per entry, each
 *              widened to the full {@code groupByColumns} shape (padding
 *              every column that particular set omitted with {@code NULL})
 *              and concatenated together.
 * @param groupingFunctions {@code GROUPING(col)}/{@code GROUPING_ID(col,
 *              ...)} SELECT items -- see {@link GroupingSpec}'s own
 *              javadoc. Always empty when {@code groupingSets} is empty
 *              (nothing to disambiguate with only one implicit grouping
 *              set, though a query is still free to write one; it simply
 *              always evaluates to 0 since every grouping-by column is
 *              trivially "in" the query's one and only set).
 */
public record Aggregate(LogicalPlan input, List<String> groupByColumns, List<AggregateSpec> aggregates,
                         List<List<String>> groupingSets, List<GroupingSpec> groupingFunctions) implements LogicalPlan {
}
