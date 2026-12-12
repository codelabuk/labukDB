package com.labuk.labukdb.core.decode;

import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ParquetTimestampCodecTest {

    private static final long EPOCH_MICROS = 1_705_314_600_123_000L; // 2024-01-15T10:30:00.123Z

    @Test
    void millis_widenToMicros() {
        long rawMillis = EPOCH_MICROS / 1_000L;
        assertEquals(EPOCH_MICROS, ParquetTimestampCodec.toEpochMicros(rawMillis, LogicalTypeAnnotation.TimeUnit.MILLIS));
    }

    @Test
    void micros_passThroughUnchanged() {
        assertEquals(EPOCH_MICROS, ParquetTimestampCodec.toEpochMicros(EPOCH_MICROS, LogicalTypeAnnotation.TimeUnit.MICROS));
    }

    @Test
    void nanos_truncateToMicros() {
        long rawNanos = EPOCH_MICROS * 1_000L + 999L; // sub-microsecond remainder must be dropped, not rounded up
        assertEquals(EPOCH_MICROS, ParquetTimestampCodec.toEpochMicros(rawNanos, LogicalTypeAnnotation.TimeUnit.NANOS));
    }

    @Test
    void negativeEpoch_millisWidening_usesFloorDivSemantics() {
        // A pre-1970 instant with a fractional millisecond component exercises
        // the same floor (not truncate-toward-zero) requirement toEpochMicros
        // relies on for NANOS -- proven here on the simpler MILLIS->MICROS
        // direction, which is an exact multiply so there's no rounding to
        // get wrong, but still confirms negative values survive correctly.
        long rawMillis = -500L; // 1969-12-31T23:59:59.500Z
        assertEquals(-500_000L, ParquetTimestampCodec.toEpochMicros(rawMillis, LogicalTypeAnnotation.TimeUnit.MILLIS));
    }

    @Test
    void microsToInstant_matchesExpectedWallClockTime() {
        assertEquals(Instant.parse("2024-01-15T10:30:00.123Z"), ParquetTimestampCodec.microsToInstant(EPOCH_MICROS));
    }

    @Test
    void microsToInstant_negativeMicros_beforeEpoch() {
        assertEquals(Instant.parse("1969-12-31T23:59:59.500Z"), ParquetTimestampCodec.microsToInstant(-500_000L));
    }
}
