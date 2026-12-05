package com.labuk.labukdb.core.execution;

/** One computed {@code SELECT} item: {@code expr AS outputName} (the alias is required -- a computed expression has no natural name). */
public record ComputedColumnSpec(ComputedExpr expr, String outputName) {
}
