package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.planner.RowCountEstimator;

/**
 * Status-table item #41: picks a join step's build side using real
 * cardinality (row-count) estimates when both sides have one, falling back
 * to the previous byte-size heuristic otherwise — same "a missing signal
 * does not get treated as zero" convention {@link RowCountEstimator} itself
 * follows. {@code QueryCommand} is the only caller today; pulled out into
 * its own class so the decision itself is unit-testable without the rest of
 * the CLI's join-execution machinery.
 *
 * <b>Join ORDER itself is unchanged</b> — still whatever order the SQL
 * wrote the joins in. Reordering joins for cost is status-table item #54,
 * deliberately not touched here; this only picks which side of an
 * already-fixed join step builds the hash table.
 */
public final class JoinCostModel {

    private JoinCostModel() {
    }

    /**
     * Running row-count accumulation across join steps, mirroring how
     * {@code accumulatedBytes} already accumulates across steps. {@link
     * RowCountEstimator#UNKNOWN} poisons permanently once any step's row
     * count is unknown — a later step's real number can't make up for an
     * earlier gap in the running total.
     */
    public static long accumulateRowCount(long runningTotal, long newRows) {
        if (runningTotal == RowCountEstimator.UNKNOWN || newRows == RowCountEstimator.UNKNOWN) {
            return RowCountEstimator.UNKNOWN;
        }
        return runningTotal + newRows;
    }

    /**
     * True if the accumulated (left) side is cheaper to build the hash
     * table from than the new table — real row counts when both sides'
     * estimates are known, otherwise the byte-size heuristic.
     */
    public static boolean leftIsCheaperToBuild(long accumulatedBytes, long accumulatedRows,
                                                long newTableBytes, long newTableRows) {
        if (accumulatedRows != RowCountEstimator.UNKNOWN && newTableRows != RowCountEstimator.UNKNOWN) {
            return accumulatedRows <= newTableRows;
        }
        return accumulatedBytes <= newTableBytes;
    }
}
