package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.execution.LongEncoding.CompositeLongKey;
import com.labuk.labukdb.core.execution.VarCharEncoding.CompositeVarCharKey;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Plain SQL {@code UNION} (not {@code ALL}) needs duplicate rows removed
 * across its combined branches -- no existing operator in this project
 * does this ({@link AggregateOperator}/{@link SortLimitOperator} are the
 * only comparable row-shaping operators, and neither dedupes). Equality
 * is whole-row, column-by-column, via {@code FieldVector.getObject} --
 * the same object-level equality {@code QueryCommand.printRows} already
 * trusts to represent a cell's value correctly for printing. The boxed
 * types every column kind this project supports returns (Long/Integer/
 * Double/Boolean/BigDecimal/LocalDateTime, and Arrow's own {@code Text}
 * for strings) all have real value-based {@code equals}/{@code hashCode},
 * so a plain {@code Arrays.asList} of a row's values is already a
 * correct, null-safe hash key -- no bespoke normalization needed.
 *
 * Only the first occurrence of each distinct row survives, in original
 * order -- a plain UNION's row order is otherwise implementation-defined
 * (no {@code ORDER BY} on the combined result is supported yet; see
 * {@code SqlQueryTranslator}'s own javadoc).
 */
public final class RowDeduplicator {

    public VectorSchemaRoot deduplicate(VectorSchemaRoot source, BufferAllocator allocator) {
        List<FieldVector> sourceVectors = source.getFieldVectors();
        int rowCount = source.getRowCount();

        // Every column long-encodable (plausible for a UNION of purely
        // numeric/boolean/timestamp tables) -> dedupe on a CompositeLongKey,
        // no per-row boxing at all. Any VARCHAR/BigDecimal/LocalDateTime
        // column anywhere in the row falls back to the fully general
        // getObject()-based path below unchanged -- all-or-nothing per
        // call, not per-column (same discipline as AggregateOperator's/
        // HashJoinOperator's fast paths). Null handling matches this
        // class's existing semantics: null equals null for dedup purposes
        // (see nullMask -- unlike a join key, there's no "never matches"
        // rule here).
        boolean allColumnsLongEncodable = !sourceVectors.isEmpty()
                && sourceVectors.stream().allMatch(LongEncoding::isLongEncodable);
        // Phase B of the boxed-path audit: every column VARCHAR (also
        // plausible for a UNION of purely textual tables) -> dedupe via
        // CompositeVarCharKey, hashing/comparing raw bytes directly
        // against each vector's buffer instead of getObject()'s Text/
        // String materialization. Parallel to the long-encodable fast
        // path above, not unified with it.
        boolean allColumnsVarChar = !sourceVectors.isEmpty()
                && sourceVectors.stream().allMatch(VarCharEncoding::isVarChar);

        List<Integer> keptRows;
        if (allColumnsLongEncodable) {
            keptRows = deduplicateLongEncodableFast(sourceVectors, rowCount);
        } else if (allColumnsVarChar) {
            keptRows = deduplicateVarCharFast(sourceVectors, rowCount);
        } else {
            keptRows = deduplicateBoxed(sourceVectors, rowCount);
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

    private List<Integer> deduplicateLongEncodableFast(List<FieldVector> sourceVectors, int rowCount) {
        Set<CompositeLongKey> seen = new LinkedHashSet<>();
        List<Integer> keptRows = new ArrayList<>();
        for (int r = 0; r < rowCount; r++) {
            long[] values = new long[sourceVectors.size()];
            long nullMask = 0L;
            for (int c = 0; c < sourceVectors.size(); c++) {
                FieldVector v = sourceVectors.get(c);
                if (v.isNull(r)) {
                    nullMask |= 1L << c;
                } else {
                    values[c] = LongEncoding.encodeLong(v, r);
                }
            }
            if (seen.add(new CompositeLongKey(values, nullMask))) {
                keptRows.add(r);
            }
        }
        return keptRows;
    }

    private List<Integer> deduplicateVarCharFast(List<FieldVector> sourceVectors, int rowCount) {
        VarCharVector[] vectors = sourceVectors.toArray(new VarCharVector[0]);
        Set<CompositeVarCharKey> seen = new LinkedHashSet<>();
        List<Integer> keptRows = new ArrayList<>();
        for (int r = 0; r < rowCount; r++) {
            int[] rows = new int[vectors.length];
            long nullMask = 0L;
            for (int c = 0; c < vectors.length; c++) {
                rows[c] = r;
                if (vectors[c].isNull(r)) {
                    nullMask |= 1L << c;
                }
            }
            if (seen.add(new CompositeVarCharKey(vectors, rows, nullMask))) {
                keptRows.add(r);
            }
        }
        return keptRows;
    }

    private List<Integer> deduplicateBoxed(List<FieldVector> sourceVectors, int rowCount) {
        Set<List<Object>> seen = new LinkedHashSet<>();
        List<Integer> keptRows = new ArrayList<>();
        for (int r = 0; r < rowCount; r++) {
            Object[] values = new Object[sourceVectors.size()];
            for (int c = 0; c < sourceVectors.size(); c++) {
                values[c] = sourceVectors.get(c).getObject(r);
            }
            if (seen.add(Arrays.asList(values))) {
                keptRows.add(r);
            }
        }
        return keptRows;
    }
}
