package com.labuk.labukdb.core.execution;

import java.util.List;

/**
 * One {@code GROUPING(col)} or {@code GROUPING_ID(col1, ..., colN)} SELECT
 * item (SQL engine, GROUPING SETS/CUBE/ROLLUP increment). Both reduce to
 * the same computation: a bitmask, one bit per listed column (column 0 is
 * the most significant bit, matching the standard {@code GROUPING_ID}
 * convention), set to 1 when that column is <em>not</em> part of the
 * grouping set that produced a given output row (a "super-aggregate" row,
 * where the column reads as {@code NULL} only because it was summarized
 * away -- not because the underlying data actually has a {@code NULL}
 * there) and 0 when it is. {@code GROUPING(col)} is just the one-column
 * case of this same formula.
 *
 * Unlike {@link AggregateSpec}, this is never evaluated per row by {@link
 * AggregateOperator}'s accumulator machinery -- which grouping set
 * produced a batch of output rows is fixed for the whole batch, so {@link
 * AggregateOperator#aggregateWithGroupingSets} computes each one's value
 * once per grouping set and fills it in as a constant across every row of
 * that grouping set's rows, not via a running {@code Accumulator}.
 */
public record GroupingSpec(List<String> columns, String outputName) {
}
