package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.execution.LongEncoding.CompositeLongKey;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@link CompositeLongKey} is a plain class with hand-written {@code
 * equals}/{@code hashCode} specifically because a record's default {@code
 * equals}/{@code hashCode} compares an array component by reference, not
 * content -- these tests would catch that mistake immediately (two
 * distinct {@code long[]} instances with identical content must compare
 * equal here, which a record's default implementation would get wrong).
 */
class LongEncodingTest {

    @Test
    void equalValuesAndNullMask_inDistinctArrayInstances_areEqual() {
        CompositeLongKey a = new CompositeLongKey(new long[] {1L, 2L, 3L}, 0L);
        CompositeLongKey b = new CompositeLongKey(new long[] {1L, 2L, 3L}, 0L);
        assertNotSame(a, b);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void differentValues_sameNullMask_areNotEqual() {
        CompositeLongKey a = new CompositeLongKey(new long[] {1L, 2L}, 0L);
        CompositeLongKey b = new CompositeLongKey(new long[] {1L, 3L}, 0L);
        assertNotEquals(a, b);
    }

    @Test
    void sameValues_differentNullMask_areNotEqual() {
        // Column 1's placeholder value (0L) coincides with a real encoded
        // value here -- the null mask is what must disambiguate them.
        CompositeLongKey nullInColumn1 = new CompositeLongKey(new long[] {5L, 0L}, 0b10L);
        CompositeLongKey realZeroInColumn1 = new CompositeLongKey(new long[] {5L, 0L}, 0L);
        assertNotEquals(nullInColumn1, realZeroInColumn1,
                "a null in column 1 must not compare equal to a real encoded 0 in column 1");
    }

    @Test
    void nullInDifferentColumnPositions_areNotEqual() {
        CompositeLongKey nullInColumn0 = new CompositeLongKey(new long[] {0L, 7L}, 0b01L);
        CompositeLongKey nullInColumn1 = new CompositeLongKey(new long[] {7L, 0L}, 0b10L);
        assertNotEquals(nullInColumn0, nullInColumn1,
                "(NULL, 7) and (7, NULL) must be distinct keys, not merged by a shared null bucket");
    }

    @Test
    void nullInSameColumnPosition_withMatchingOtherColumns_areEqual() {
        CompositeLongKey a = new CompositeLongKey(new long[] {0L, 9L}, 0b01L);
        CompositeLongKey b = new CompositeLongKey(new long[] {0L, 9L}, 0b01L);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void notEqualToUnrelatedType() {
        CompositeLongKey a = new CompositeLongKey(new long[] {1L}, 0L);
        assertNotEquals(a, "not a key");
        assertNotEquals(a, null);
    }
}
