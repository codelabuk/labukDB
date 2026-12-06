package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.planner.PredicateEvaluation;

import java.util.function.Function;

/**
 * The AND/OR/Comparison/In/Like recursion shared by every per-row
 * predicate evaluator in this package, regardless of where a column's
 * decoded value actually comes from (a parquet-mr {@code Group} for
 * nested-aware decode, or a {@link DecodedPrimitiveColumn} for the
 * column-at-a-time primitive decode path) -- only the value lookup
 * differs, so that's the one thing callers plug in.
 *
 * NULL handling is intentionally SQL-style rather than reusing
 * {@code PredicateEvaluation}'s "can't decide, fail open" behavior:
 * fail-open exists so pruning never wrongly drops real data, but at this
 * layer we're looking at the actual value, and a NULL genuinely doesn't
 * satisfy any comparison -- so it's excluded here, not kept.
 */
final class PredicateMatcher {

    private PredicateMatcher() {
    }

    static boolean matches(Predicate predicate, Function<String, Object> valueReader) {
        if (predicate == null) {
            return true;
        }
        return evaluate(predicate, valueReader);
    }

    private static boolean evaluate(Predicate predicate, Function<String, Object> valueReader) {
        if (predicate instanceof Predicate.And and) {
            for (Predicate child : and.children) {
                if (!evaluate(child, valueReader)) {
                    return false;
                }
            }
            return true;
        }
        if (predicate instanceof Predicate.Or or) {
            for (Predicate child : or.children) {
                if (evaluate(child, valueReader)) {
                    return true;
                }
            }
            return false;
        }
        if (predicate instanceof Predicate.Comparison cmp) {
            Object actual = valueReader.apply(cmp.column);
            if (actual == null) {
                return false; // SQL semantics: NULL comparisons are never true
            }
            return PredicateEvaluation.compareExact(actual, cmp.op, cmp.literal);
        }
        if (predicate instanceof Predicate.In in) {
            Object actual = valueReader.apply(in.column);
            if (actual == null) {
                return false;
            }
            return PredicateEvaluation.matchesIn(actual, in.literals);
        }
        if (predicate instanceof Predicate.Like like) {
            Object actual = valueReader.apply(like.column);
            if (actual == null) {
                return false;
            }
            return PredicateEvaluation.matchesLike(actual, like.pattern);
        }
        return true;
    }
}
