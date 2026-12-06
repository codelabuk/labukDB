package com.labuk.labukdb.core.execution;

/**
 * Window functions, increment 1 — see {@link WindowFunctionSpec}/{@link
 * WindowFunctionOperator} for the exact scope. {@code ROW_NUMBER}/{@code
 * RANK}/{@code DENSE_RANK} take no column argument and require an {@code
 * ORDER BY} inside {@code OVER(...)}; {@code SUM}/{@code COUNT}/{@code AVG}/
 * {@code MIN}/{@code MAX} take exactly one column argument, same as {@link
 * AggregateFunction} — a deliberately separate enum from that one, not a
 * shared reuse: a ranking function has no accumulator-style result at all,
 * and {@link WindowFunctionOperator}'s per-value handling differs from
 * {@link AggregateOperator}'s regardless of the overlapping names.
 */
public enum WindowFunction {
    ROW_NUMBER, RANK, DENSE_RANK, SUM, COUNT, AVG, MIN, MAX;

    /** {@code ROW_NUMBER}/{@code RANK}/{@code DENSE_RANK} — no column argument, require {@code ORDER BY} inside {@code OVER(...)}. */
    public boolean isRanking() {
        return this == ROW_NUMBER || this == RANK || this == DENSE_RANK;
    }
}
