package com.labuk.labukdb.core.decode;

import org.apache.parquet.schema.LogicalTypeAnnotation;

import java.time.Instant;

/**
 * Modern Parquet TIMESTAMP (INT64 physical type + a {@code
 * TimestampLogicalTypeAnnotation}, legal at MILLIS/MICROS/NANOS precision)
 * — the encoding that superseded {@link Int96TimestampCodec}'s legacy INT96
 * format. Converts whatever precision the file was written at into the one
 * in-memory shape this engine already standardizes every timestamp on
 * ({@code TimeStampMicroVector}, epoch micros, no timezone) — the same
 * shape {@code ArrowToParquetWriter} already always writes back out as
 * (hardcoded {@code TIMESTAMP(MICROS, true)} regardless of the in-memory
 * unit) and the same shape INT96 already decodes into. Reusing that single
 * shape, rather than introducing MILLIS/NANOS/timezone-aware Arrow vector
 * variants, means every other operator that already handles a
 * {@code TimeStampMicroVector} (sort, aggregate, join, file-stats
 * collection) needs no changes to also support genuine Parquet TIMESTAMP
 * columns.
 *
 * <b>UTC-adjustment caveat, stated plainly:</b> same as {@code
 * Int96TimestampCodec} — a "local" (not UTC-adjusted) TIMESTAMP is treated
 * as UTC directly, with no rebasing, since no timezone-aware infrastructure
 * exists anywhere else in this codebase to rebase into. If a decoded
 * timestamp is off by a fixed offset, check whether the source file's
 * TIMESTAMP columns were written with {@code isAdjustedToUTC=false}.
 */
final class ParquetTimestampCodec {

    private ParquetTimestampCodec() {
    }

    /** Converts a raw INT64 timestamp value at the given Parquet precision into epoch microseconds. */
    static long toEpochMicros(long rawValue, LogicalTypeAnnotation.TimeUnit unit) {
        return switch (unit) {
            case MILLIS -> rawValue * 1_000L;
            case MICROS -> rawValue;
            case NANOS -> Math.floorDiv(rawValue, 1_000L);
        };
    }

    /** Same epoch-micros-to-Instant conversion {@code Int96TimestampCodec#toInstant} uses internally. */
    static Instant microsToInstant(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long nanoAdjustment = Math.floorMod(micros, 1_000_000L) * 1_000L;
        return Instant.ofEpochSecond(seconds, nanoAdjustment);
    }
}
