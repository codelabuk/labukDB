package com.labuk.labukdb.core.logical;

/**
 * A {@code LIMIT} node. {@code offset} is {@code 0} for a plain {@code
 * LIMIT} with no {@code OFFSET} -- {@code SqlQueryTranslator} only ever
 * sets it non-zero alongside a real {@code ORDER BY} and a real {@code
 * LIMIT} (rejected at translation time otherwise, since this engine has
 * no stable row order to skip into without one).
 */
public record Limit(LogicalPlan input, long limit, long offset) implements LogicalPlan {
}
