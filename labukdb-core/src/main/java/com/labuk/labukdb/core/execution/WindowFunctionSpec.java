package com.labuk.labukdb.core.execution;

import java.util.List;

/**
 * One {@code <function>(...) OVER (PARTITION BY ... ORDER BY ...)} SELECT
 * item, window functions increment 1 (see {@link WindowFunction}/{@link
 * WindowFunctionOperator} for the exact scope — no explicit frame clause,
 * no named window, single table only).
 *
 * @param column the aggregate-window function's single argument column
 *               ({@code null} for a ranking function, which takes none).
 * @param partitionBy zero or more columns — empty means the whole input is
 *               one partition.
 * @param orderBy the {@code ORDER BY} inside {@code OVER(...)} (not the
 *               outer query's own {@code ORDER BY}) — required non-empty
 *               for a ranking function; for an aggregate-window function,
 *               empty means a whole-partition aggregate, non-empty means a
 *               running/cumulative one (the implicit {@code UNBOUNDED
 *               PRECEDING} to {@code CURRENT ROW} frame — see {@link
 *               WindowFunctionOperator}).
 * @param outputName the SELECT item's alias.
 */
public record WindowFunctionSpec(WindowFunction function, String column,
                                  List<String> partitionBy, List<SortKey> orderBy, String outputName) {
}
