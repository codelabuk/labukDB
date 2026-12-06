package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.execution.VarCharEncoding.CompositeVarCharKey;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@link VarCharEncoding} compares/hashes raw UTF-8 bytes directly
 * against each vector's underlying buffer instead of materializing a
 * {@code String} -- these tests verify that against {@code
 * String.equals}/{@code hashCode} directly on cases chosen to catch an
 * off-by-one in the offset arithmetic specifically: empty strings,
 * multi-byte UTF-8 characters, shared prefixes, and rows whose byte
 * ranges are physically adjacent in the same underlying buffer. Per the
 * boxed-path audit's plan, this is verified in isolation rather than
 * relying on the four operators' own tests alone to catch a buffer-
 * offset bug.
 */
class VarCharEncodingTest {

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    private VarCharVector vectorOf(String... values) {
        Field field = new Field("v", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        VarCharVector vector = new VarCharVector(field, allocator);
        vector.allocateNew();
        for (int i = 0; i < values.length; i++) {
            if (values[i] == null) {
                vector.setNull(i);
            } else {
                vector.setSafe(i, values[i].getBytes(StandardCharsets.UTF_8));
            }
        }
        vector.setValueCount(values.length);
        return vector;
    }

    @Test
    void equalStrings_adjacentInSameBuffer_compareEqual() {
        try (VarCharVector v = vectorOf("abc", "abc", "xyz")) {
            assertTrue(byteEquals(v, 0, v, 1), "rows 0 and 1 hold equal, physically adjacent byte ranges");
            assertFalse(byteEquals(v, 0, v, 2));
            assertFalse(byteEquals(v, 1, v, 2));
        }
    }

    @Test
    void emptyStrings_compareEqualToEachOtherAndNotToNonEmpty() {
        try (VarCharVector v = vectorOf("", "", "a")) {
            assertTrue(byteEquals(v, 0, v, 1));
            assertFalse(byteEquals(v, 0, v, 2));
        }
    }

    @Test
    void sharedPrefix_differingOnlyAtTheEnd_comparesUnequal() {
        try (VarCharVector v = vectorOf("prefix-a", "prefix-b")) {
            assertFalse(byteEquals(v, 0, v, 1));
        }
    }

    @Test
    void sharedPrefix_oneStringIsAPrefixOfTheOther_comparesUnequal() {
        // "prefix" and "prefix-a" share every byte of the shorter string --
        // a length-blind comparison would wrongly call these equal.
        try (VarCharVector v = vectorOf("prefix", "prefix-a")) {
            assertFalse(byteEquals(v, 0, v, 1));
        }
    }

    @Test
    void multiByteUtf8Characters_compareCorrectly() {
        // "café" and "naïve" both contain a multi-byte UTF-8 code point.
        try (VarCharVector v = vectorOf("café", "café", "naïve")) {
            assertTrue(byteEquals(v, 0, v, 1));
            assertFalse(byteEquals(v, 0, v, 2));
        }
    }

    @Test
    void hashCode_agreesWithEquals_acrossDistinctVectorInstances() {
        try (VarCharVector a = vectorOf("hello");
             VarCharVector b = vectorOf("hello")) {
            CompositeVarCharKey keyA = new CompositeVarCharKey(new VarCharVector[] {a}, new int[] {0}, 0L);
            CompositeVarCharKey keyB = new CompositeVarCharKey(new VarCharVector[] {b}, new int[] {0}, 0L);
            assertEquals(keyA, keyB);
            assertEquals(keyA.hashCode(), keyB.hashCode());
        }
    }

    @Test
    void compositeKey_nullInDifferentColumnPositions_areNotEqual() {
        try (VarCharVector v = vectorOf("x", "y")) {
            CompositeVarCharKey nullInColumn0 = new CompositeVarCharKey(new VarCharVector[] {v, v}, new int[] {0, 1}, 0b01L);
            CompositeVarCharKey nullInColumn1 = new CompositeVarCharKey(new VarCharVector[] {v, v}, new int[] {1, 0}, 0b10L);
            assertNotEquals(nullInColumn0, nullInColumn1);
        }
    }

    private static boolean byteEquals(VarCharVector a, int aRow, VarCharVector b, int bRow) {
        CompositeVarCharKey keyA = new CompositeVarCharKey(new VarCharVector[] {a}, new int[] {aRow}, 0L);
        CompositeVarCharKey keyB = new CompositeVarCharKey(new VarCharVector[] {b}, new int[] {bRow}, 0L);
        return keyA.equals(keyB);
    }
}
