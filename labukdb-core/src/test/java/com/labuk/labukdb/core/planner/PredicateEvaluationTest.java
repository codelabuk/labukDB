package com.labuk.labukdb.core.planner;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Found via differential testing against SQLite: a whole-number
 * literal (parsed as {@code Long} from SQL text with no decimal point, e.g.
 * {@code score > 0}) was silently truncating a {@code Double} actual value
 * down to {@code Long} precision before comparing -- {@code coerce} picked
 * its target type from the literal, not the actual, so {@code 0.5.longValue()
 * == 0} falsely equaled a literal {@code 0} (making {@code score > 0} give 0
 * rows), and {@code 1.5}/{@code 2.5} both truncated to {@code 1}/{@code 2}
 * and falsely matched {@code = 1}/{@code IN (1, 2)}. Fixed by widening the
 * {@code Long} literal to a {@code Double} instead whenever the actual value
 * involved is decimal-typed.
 */
class PredicateEvaluationTest {

    @Test
    void wholeNumberLiteral_greaterThan_decimalActual_doesNotTruncateToFalse() {
        // The reported bug: "score > 0" against 0.5 used to truncate 0.5 to 0
        // and compare 0 > 0 == false.
        assertTrue(PredicateEvaluation.compareExact(0.5, ComparisonOp.GT, 0L));
        assertTrue(PredicateEvaluation.compareExact(0.0833333333333, ComparisonOp.GT, 0L));
    }

    @Test
    void wholeNumberLiteral_equals_decimalActual_doesNotFalselyMatchFraction() {
        // The reported bug: "correct = 1" against 1.5 used to truncate 1.5 to
        // 1 and falsely match.
        assertFalse(PredicateEvaluation.compareExact(1.5, ComparisonOp.EQ, 1L));
        assertTrue(PredicateEvaluation.compareExact(1.0, ComparisonOp.EQ, 1L));
    }

    @Test
    void wholeNumberLiteral_in_decimalActual_doesNotFalselyMatchFraction() {
        // The reported bug: "correct IN (1, 2)" against 1.5/2.5 used to
        // truncate them to 1/2 and falsely match both.
        assertFalse(PredicateEvaluation.matchesIn(1.5, List.of(1L, 2L)));
        assertFalse(PredicateEvaluation.matchesIn(2.5, List.of(1L, 2L)));
        assertTrue(PredicateEvaluation.matchesIn(1.0, List.of(1L, 2L)));
        assertTrue(PredicateEvaluation.matchesIn(2.0, List.of(1L, 2L)));
    }

    @Test
    void wholeNumberLiteral_exactDecimalMatch_stillMatches() {
        // Widening must not break the correct-match case: a DOUBLE column
        // whose real value happens to be a whole number still equals a
        // whole-number literal.
        assertTrue(PredicateEvaluation.compareExact(2.0, ComparisonOp.EQ, 2L));
        assertTrue(PredicateEvaluation.compareExact(0.0, ComparisonOp.GTE, 0L));
    }

    @Test
    void decimalLiteral_wholeNumberActual_alreadyWidenedCorrectly_unaffectedByFix() {
        // The opposite direction (Double literal, Long actual) was already
        // correct before this fix -- confirms it's still unaffected.
        assertTrue(PredicateEvaluation.compareExact(5L, ComparisonOp.GT, 0.0));
        assertTrue(PredicateEvaluation.compareExact(5L, ComparisonOp.EQ, 5.0));
    }

    @Test
    void wholeNumberLiteral_integerActual_unaffectedByWidening() {
        // Long literal vs Long actual: no widening should happen at all.
        assertTrue(PredicateEvaluation.compareExact(5L, ComparisonOp.EQ, 5L));
        assertFalse(PredicateEvaluation.compareExact(4L, ComparisonOp.EQ, 5L));
    }

    @Test
    void mightMatchRange_wholeNumberLiteral_decimalStats_widensInsteadOfTruncating() {
        // File/row-group stats stored as Double min/max: a range of [0.1, 0.9]
        // must be reported as possibly matching "> 0", not pruned because 0.1
        // and 0.9 both truncate to 0.
        assertTrue(PredicateEvaluation.mightMatchRange(0.1, 0.9, ComparisonOp.GT, 0L));
        // And a range that genuinely cannot match should still be prunable:
        // [0.1, 0.4] can never satisfy "> 1".
        assertFalse(PredicateEvaluation.mightMatchRange(0.1, 0.4, ComparisonOp.GT, 1L));
    }

    @Test
    void mightMatchRange_wholeNumberLiteral_decimalStringStats_widensInsteadOfTruncating() {
        // Stats serialized as strings (e.g. Delta JSON stats): "1.5" must be
        // recognized as decimal-typed via its own text, not the literal's type.
        assertTrue(PredicateEvaluation.mightMatchRange("0.5", "1.5", ComparisonOp.EQ, 1L));
    }

    @Test
    void matchesIn_mixedLiteralTypes_eachWidenedIndependently() {
        // A literal list can legitimately be all Long (e.g. "IN (1, 2)" --
        // jsqlparser gives whole-number literals as Long); each comparison
        // widens independently per-call, so this just confirms the loop in
        // matchesIn composes correctly with the per-call fix.
        assertTrue(PredicateEvaluation.matchesIn(2.0, List.of(1L, 2L, 3L)));
        assertFalse(PredicateEvaluation.matchesIn(2.5, List.of(1L, 2L, 3L)));
    }
}
