package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.util.ByteFunctionHelpers;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;

/**
 * Phase B of the boxed-path audit: avoids {@code getValue}'s {@code new
 * String(v.get(index), UTF_8)} for VARCHAR group/join/partition keys,
 * which pays twice -- {@code VarCharVector.get(index)} copies the row's
 * bytes into a fresh {@code byte[]}, then {@code new String(...)} copies
 * and UTF-8-decodes them again. Both copies are avoided here by comparing
 * and hashing raw bytes directly against each vector's underlying {@code
 * ArrowBuf} via {@code org.apache.arrow.memory.util.ByteFunctionHelpers}
 * (confirmed present on this project's resolved {@code arrow-memory-core}
 * 16.1.0 via {@code javap} before writing this -- not assumed from
 * memory), using {@link org.apache.arrow.vector.BaseVariableWidthVector#getStartOffset}/
 * {@code #getEndOffset} for the byte range. {@link
 * ByteFunctionHelpers#equal} returns {@code 1} for equal and {@code 0}
 * otherwise (confirmed by reading its decompiled bytecode, not the
 * Javadoc, since it is not a {@code boolean}).
 */
final class VarCharEncoding {

    static boolean isVarChar(FieldVector v) {
        return v instanceof VarCharVector;
    }

    private static boolean byteEquals(VarCharVector a, int aRow, VarCharVector b, int bRow) {
        return ByteFunctionHelpers.equal(
                a.getDataBuffer(), a.getStartOffset(aRow), a.getEndOffset(aRow),
                b.getDataBuffer(), b.getStartOffset(bRow), b.getEndOffset(bRow)) != 0;
    }

    private static int byteHash(VarCharVector v, int row) {
        return ByteFunctionHelpers.hash(v.getDataBuffer(), v.getStartOffset(row), v.getEndOffset(row));
    }

    /**
     * Two sorted rows of the <em>same</em> single VARCHAR column -- used
     * by {@link WindowFunctionOperator}'s single-partition/order-column
     * fast path, which only ever needs a direct equality check (no map
     * storage), mirroring {@code LongEncoding}'s {@code
     * samePartitionKey}.
     */
    static boolean sameValue(VarCharVector vector, int rowA, boolean aNull, int rowB, boolean bNull) {
        if (aNull != bNull) {
            return false;
        }
        return aNull || byteEquals(vector, rowA, vector, rowB);
    }

    /**
     * Immutable composite key over one or more VARCHAR columns' byte
     * ranges -- zero byte copying, zero UTF-8 decoding, {@code equals}/
     * {@code hashCode} delegating straight to {@link ByteFunctionHelpers}.
     * Safe to use as a long-lived {@code HashMap} key for the duration of
     * one {@code aggregate}/{@code join}/{@code deduplicate} call: the
     * source {@code VectorSchemaRoot} the vectors belong to stays alive
     * until the caller closes it after that call returns, so holding a
     * {@code (vector, row)} reference needs no defensive copy.
     *
     * {@code nullMask} bit {@code i} set means column {@code i} was null
     * in this row -- same reasoning as {@code LongEncoding.CompositeLongKey}:
     * no byte range is a safe null sentinel, so null-ness is tracked
     * out-of-band. {@link AggregateOperator}/{@link RowDeduplicator} pass
     * a real {@code nullMask} (their "null equals null" grouping/dedup
     * semantics); {@link HashJoinOperator} always passes {@code 0} here
     * because it skips any row with a null key column before ever
     * constructing a key, same as its {@code compositeKeyTuple}/{@code
     * keyTuple} for the long-encodable and boxed paths.
     */
    static final class CompositeVarCharKey {
        private final VarCharVector[] vectors;
        private final int[] rows;
        private final long nullMask;

        CompositeVarCharKey(VarCharVector[] vectors, int[] rows, long nullMask) {
            this.vectors = vectors;
            this.rows = rows;
            this.nullMask = nullMask;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof CompositeVarCharKey other)) return false;
            if (nullMask != other.nullMask || vectors.length != other.vectors.length) return false;
            for (int i = 0; i < vectors.length; i++) {
                if ((nullMask & (1L << i)) != 0) {
                    continue; // both null in this column -- nullMask equality above already confirmed it
                }
                if (!byteEquals(vectors[i], rows[i], other.vectors[i], other.rows[i])) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            int h = Long.hashCode(nullMask);
            for (int i = 0; i < vectors.length; i++) {
                if ((nullMask & (1L << i)) != 0) {
                    continue; // nullMask already distinguishes this position; no byte range to hash
                }
                h = 31 * h + byteHash(vectors[i], rows[i]);
            }
            return h;
        }
    }

    private VarCharEncoding() {
    }
}
