package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.planner.PredicateEvaluation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.Text;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * Applies a {@link Predicate} against an already-materialized {@link
 * VectorSchemaRoot}'s rows -- needed the moment a {@code WHERE} clause has
 * nowhere left to push down to a Parquet decode, which is exactly a
 * derived table's outer query: by the time it runs, the inner query is
 * already fully materialized in memory, no files left to decode against.
 * Every other {@code WHERE} in this engine instead reaches {@code
 * decode.PredicateMatcher}, applied during decode against real decoded
 * values (a {@code Group} for nested columns, a {@code
 * DecodedPrimitiveColumn} for primitive ones). This reuses the exact same {@link
 * PredicateEvaluation} type-coercion logic that class already uses, just
 * reading each value from an Arrow vector instead -- same NULL handling
 * too: a {@code NULL} actual value never satisfies any comparison (SQL
 * semantics), not {@code PredicateEvaluation}'s pruning-layer fail-open
 * behavior.
 */
public final class PredicateFilterOperator {

    public VectorSchemaRoot filter(VectorSchemaRoot source, Predicate predicate, BufferAllocator allocator) {
        List<FieldVector> sourceVectors = source.getFieldVectors();
        int rowCount = source.getRowCount();

        List<Integer> keptRows = new ArrayList<>();
        for (int r = 0; r < rowCount; r++) {
            if (predicate == null || evaluate(predicate, source, r)) {
                keptRows.add(r);
            }
        }

        VectorSchemaRoot result = VectorSchemaRoot.create(source.getSchema(), allocator);
        result.allocateNew();
        List<FieldVector> resultVectors = result.getFieldVectors();
        int outRow = 0;
        for (int sourceRow : keptRows) {
            for (int c = 0; c < sourceVectors.size(); c++) {
                resultVectors.get(c).copyFromSafe(sourceRow, outRow, sourceVectors.get(c));
            }
            outRow++;
        }
        result.setRowCount(outRow);
        return result;
    }

    private boolean evaluate(Predicate predicate, VectorSchemaRoot root, int row) {
        if (predicate instanceof Predicate.And and) {
            for (Predicate child : and.children) {
                if (!evaluate(child, root, row)) {
                    return false;
                }
            }
            return true;
        }
        if (predicate instanceof Predicate.Or or) {
            for (Predicate child : or.children) {
                if (evaluate(child, root, row)) {
                    return true;
                }
            }
            return false;
        }
        if (predicate instanceof Predicate.Comparison cmp) {
            Object actual = readValue(root, cmp.column, row);
            if (actual == null) {
                return false; // SQL semantics: NULL comparisons are never true
            }
            return PredicateEvaluation.compareExact(actual, cmp.op, cmp.literal);
        }
        if (predicate instanceof Predicate.In in) {
            Object actual = readValue(root, in.column, row);
            if (actual == null) {
                return false;
            }
            return PredicateEvaluation.matchesIn(actual, in.literals);
        }
        if (predicate instanceof Predicate.Like like) {
            Object actual = readValue(root, like.column, row);
            if (actual == null) {
                return false;
            }
            return PredicateEvaluation.matchesLike(actual, like.pattern);
        }
        return true;
    }

    /**
     * Same plain-Java-type convention {@code decode.DecodedPrimitiveColumn
     * .predicateValue()} already establishes (Long/Double/Boolean/String/Instant),
     * so the exact same {@link PredicateEvaluation} coercion works
     * regardless of whether a row came from a Parquet {@code Group} or an
     * Arrow vector here. Arrow's own wrapper types need converting first --
     * {@code Text} specifically, since {@link PredicateEvaluation#matchesLike}
     * requires a real {@code String} or it silently fails open (confirmed by
     * reading that method); {@code LocalDateTime} (what {@code
     * TimeStampMicroVector.getObject} returns) likewise, since {@code
     * PredicateEvaluation}'s own coercion only recognizes {@code Instant}
     * for a timestamp literal, matching every other timestamp value in this
     * engine being treated as UTC (see {@code encode.FileStatsCollector}).
     */
    private Object readValue(VectorSchemaRoot root, String column, int row) {
        FieldVector vector = root.getVector(column);
        if (vector == null) {
            throw new IllegalArgumentException("Unknown column in derived-table filter: " + column);
        }
        Object value = vector.getObject(row);
        if (value instanceof Text text) {
            return text.toString();
        }
        if (value instanceof LocalDateTime localDateTime) {
            return localDateTime.toInstant(ZoneOffset.UTC);
        }
        return value;
    }
}
