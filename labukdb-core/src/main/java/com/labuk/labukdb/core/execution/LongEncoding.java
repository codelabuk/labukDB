package com.labuk.labukdb.core.execution;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;

import java.util.Arrays;

/**
 * {@code isLongEncodable}/{@code encodeLong} used to be independently
 * duplicated in {@link AggregateOperator} and {@link HashJoinOperator}
 * ("two independent, small occurrences don't yet justify a shared
 * utility"). {@link WindowFunctionOperator} and {@link RowDeduplicator}
 * becoming a third and fourth user crossed that threshold -- this is the
 * one shared copy all four now call.
 */
final class LongEncoding {

    static boolean isLongEncodable(FieldVector v) {
        return v instanceof IntVector || v instanceof BigIntVector || v instanceof BitVector
                || v instanceof Float4Vector || v instanceof Float8Vector || v instanceof TimeStampMicroVector;
    }

    /** Must only be called on a vector {@link #isLongEncodable}; widens/bit-casts so equal values hash/compare equal. */
    static long encodeLong(FieldVector v, int row) {
        if (v instanceof IntVector iv) return iv.get(row);
        if (v instanceof BigIntVector bv) return bv.get(row);
        if (v instanceof BitVector bv) return bv.get(row) != 0 ? 1L : 0L;
        if (v instanceof Float4Vector fv) return Double.doubleToLongBits((double) fv.get(row));
        if (v instanceof Float8Vector fv) return Double.doubleToLongBits(fv.get(row));
        if (v instanceof TimeStampMicroVector tv) return tv.get(row);
        throw new IllegalStateException("Not long-encodable: " + v.getClass());
    }

    /**
     * Writes a raw long key (from {@link #encodeLong}) back out as its
     * original Arrow type -- shared by any fast path that needs to emit a
     * group-by/partition-by column's value from its encoded form rather
     * than from a still-attached source row.
     */
    static void setLongKey(FieldVector dest, int row, FieldVector sourceType, long key) {
        if (sourceType instanceof IntVector) ((IntVector) dest).setSafe(row, (int) key);
        else if (sourceType instanceof BigIntVector) ((BigIntVector) dest).setSafe(row, key);
        else if (sourceType instanceof BitVector) ((BitVector) dest).setSafe(row, (int) key);
        else if (sourceType instanceof Float4Vector) ((Float4Vector) dest).setSafe(row, (float) Double.longBitsToDouble(key));
        else if (sourceType instanceof Float8Vector) ((Float8Vector) dest).setSafe(row, Double.longBitsToDouble(key));
        else if (sourceType instanceof TimeStampMicroVector) ((TimeStampMicroVector) dest).setSafe(row, key);
        else throw new UnsupportedOperationException("Not long-encodable: " + sourceType.getClass());
    }

    /**
     * Immutable composite key for a fixed-size row of long-encoded column
     * values, used when more than one column must be combined into one
     * hash-map key with no per-row boxing. {@code nullMask} bit {@code i}
     * set means column {@code i} was null in this row -- no {@code long}
     * bit pattern is a safe null sentinel (every pattern is already a
     * legitimate non-null value for some supported type), so null-ness is
     * tracked out-of-band rather than folded into {@code values[i]} itself.
     * This is a plain class with hand-written {@code equals}/{@code
     * hashCode}, not a record -- a record's default {@code equals}/{@code
     * hashCode} compares an array component by reference, not content,
     * which would be silently wrong here.
     */
    static final class CompositeLongKey {
        private final long[] values;
        private final long nullMask;

        CompositeLongKey(long[] values, long nullMask) {
            this.values = values;
            this.nullMask = nullMask;
        }

        long[] values() {
            return values;
        }

        long nullMask() {
            return nullMask;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof CompositeLongKey other)) return false;
            return nullMask == other.nullMask && Arrays.equals(values, other.values);
        }

        @Override
        public int hashCode() {
            return 31 * Long.hashCode(nullMask) + Arrays.hashCode(values);
        }
    }

    private LongEncoding() {
    }
}
