package com.labuk.labukdb.iceberg;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.IntFunction;

/**
 * Bridges Iceberg's own native, binary-encoded per-column bounds ({@code
 * DataFile.lowerBounds()}/{@code upperBounds()}/{@code nullValueCounts()})
 * and the Delta-shaped {@code numRecords}/{@code minValues}/{@code
 * maxValues}/{@code nullCount} JSON blob {@link
 * com.labuk.labukdb.core.planner.FileStatsPruner} already knows how to read
 * generically via {@code DataFileRef.getStats()} — the write-time ({@link
 * #computeMetrics}) and read-time ({@link #toStatsJson}) halves of closing
 * the gap {@link IcebergTableFormat#toDataFileRef} previously left as a
 * hardcoded {@code null} ("Iceberg's column-level stats aren't in
 * AddFile.stats' JSON shape; not mapped here yet").
 *
 * <b>Column type coverage, stated plainly, matching {@code
 * core.encode.FileStatsCollector}'s own documented scope exactly:</b>
 * {@code Integer}/{@code Long}/{@code Float}/{@code Double}/{@code
 * Boolean}/{@code String}/{@code Timestamp} get real min/max; {@code
 * Decimal} and nested ({@code List}/{@code Map}/{@code Struct}) columns do
 * not — {@link com.labuk.labukdb.core.planner.FileStatsPruner} already
 * treats a column with no min/max as "can't prune, keep the file," so
 * omitting these is a named gap, not a correctness issue, exactly like
 * Delta's side of this same boundary.
 *
 * <b>Timestamps are always decoded/encoded as microseconds</b> — Iceberg's
 * {@code TimestampType} is itself always microsecond-precision regardless
 * of the writing Arrow column's unit, so {@link ArrowToParquetWriter#toMicros}
 * (made {@code public} for exactly this reuse) is called here too, rather
 * than assuming the incoming batch is already microsecond-unit — the same
 * silently-wrong-value risk the #67 fix addressed on the Parquet-encoding
 * side applies equally here. The JSON side then renders that micros value
 * as an ISO-8601 string, matching {@code FileStatsCollector}'s own
 * convention (see its javadoc for why a raw epoch-micros long would silently
 * fail to compare against a predicate's {@code Instant} literal).
 */
final class IcebergFileStats {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private IcebergFileStats() {
    }

    /**
     * Computes real column bounds + null counts from {@code batch},
     * keyed by {@code schema}'s field IDs — fed into {@code
     * DataFiles.builder(...).withMetrics(...)} at write time so the
     * resulting {@link DataFile} actually carries stats, instead of the
     * previous {@code withRecordCount}-only call that left every other
     * {@code Metrics} field empty.
     */
    static Metrics computeMetrics(VectorSchemaRoot batch, Schema schema) {
        int rowCount = batch.getRowCount();
        Map<Integer, Long> nullValueCounts = new HashMap<>();
        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();

        for (FieldVector vector : batch.getFieldVectors()) {
            Types.NestedField field = schema.findField(vector.getField().getName());
            if (field == null) {
                continue; // batch columns always match schema in practice; defensive, not expected
            }
            int id = field.fieldId();
            nullValueCounts.put(id, (long) vector.getNullCount());

            MinMax minMax = minMax(vector, rowCount);
            if (minMax != null) {
                if (minMax.min() != null) {
                    lowerBounds.put(id, Conversions.toByteBuffer(field.type(), minMax.min()));
                }
                if (minMax.max() != null) {
                    upperBounds.put(id, Conversions.toByteBuffer(field.type(), minMax.max()));
                }
            }
        }

        return new Metrics((long) rowCount, Map.of(), Map.of(), nullValueCounts, Map.of(), lowerBounds, upperBounds);
    }

    /**
     * {@code file}'s native bounds/null-counts/record-count, decoded via
     * {@code table}'s current schema (field IDs are stable across renames
     * and never reused after a drop in Iceberg, so this is safe even for a
     * file written under an earlier schema version) and rendered as the
     * exact JSON shape {@code FileStatsPruner.pruneNormalized} already
     * reads. A file with no metrics at all (written before this change, or
     * by a different writer) decodes to empty sections — the same
     * fail-open behavior as a Delta file with no stats.
     */
    static String toStatsJson(DataFile file, Schema schema) {
        Map<String, Object> minValues = new LinkedHashMap<>();
        Map<String, Object> maxValues = new LinkedHashMap<>();
        Map<String, Long> nullCount = new LinkedHashMap<>();

        // DataFile.nullValueCounts()/lowerBounds()/upperBounds() are null (not
        // empty maps), confirmed via a scratch probe, for any DataFile built
        // without DataFiles.Builder#withMetrics -- e.g. a fixture or an older
        // file written before this change. Guarded here so that case decodes
        // to empty sections (fail-open), not a NullPointerException.
        if (file.nullValueCounts() != null) {
            for (Map.Entry<Integer, Long> e : file.nullValueCounts().entrySet()) {
                Types.NestedField field = schema.findField(e.getKey());
                if (field != null) {
                    nullCount.put(field.name(), e.getValue());
                }
            }
        }
        if (file.lowerBounds() != null) {
            for (Map.Entry<Integer, ByteBuffer> e : file.lowerBounds().entrySet()) {
                putDecoded(minValues, schema, e.getKey(), e.getValue());
            }
        }
        if (file.upperBounds() != null) {
            for (Map.Entry<Integer, ByteBuffer> e : file.upperBounds().entrySet()) {
                putDecoded(maxValues, schema, e.getKey(), e.getValue());
            }
        }

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("numRecords", file.recordCount());
        stats.put("minValues", minValues);
        stats.put("maxValues", maxValues);
        stats.put("nullCount", nullCount);
        try {
            return MAPPER.writeValueAsString(stats);
        } catch (JsonProcessingException e) {
            // Every value above is a String/Long/Integer/Double/Float/Boolean --
            // Jackson cannot fail serializing those; a real failure here would be
            // a programming error, not a data condition to handle gracefully.
            throw new IllegalStateException("Unexpected failure serializing Iceberg file stats", e);
        }
    }

    private static void putDecoded(Map<String, Object> target, Schema schema, int fieldId, ByteBuffer bound) {
        Types.NestedField field = schema.findField(fieldId);
        if (field == null) {
            return; // field dropped since this file was written -- nothing to map it to
        }
        Object decoded = Conversions.fromByteBuffer(field.type(), bound);
        target.put(field.name(), toJsonValue(field.type(), decoded));
    }

    private static Object toJsonValue(Type type, Object decoded) {
        if (type.typeId() == Type.TypeID.TIMESTAMP) {
            return microsToIso((Long) decoded);
        }
        if (decoded instanceof CharSequence cs) {
            return cs.toString(); // Conversions.fromByteBuffer returns a CharBuffer for StringType, not a String
        }
        return decoded; // Integer/Long/Float/Double/Boolean all serialize correctly as-is
    }

    private static String microsToIso(long micros) {
        long seconds = Math.floorDiv(micros, 1_000_000L);
        long nanos = Math.floorMod(micros, 1_000_000L) * 1000L;
        return Instant.ofEpochSecond(seconds, nanos).toString();
    }

    private record MinMax(Object min, Object max) {
    }

    /** {@code null} means "no min/max collected for this column" -- see class javadoc for which types that applies to. */
    private static MinMax minMax(FieldVector vector, int rowCount) {
        if (vector instanceof IntVector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : v.get(i));
        }
        if (vector instanceof BigIntVector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : v.get(i));
        }
        if (vector instanceof Float4Vector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : v.get(i));
        }
        if (vector instanceof Float8Vector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : v.get(i));
        }
        if (vector instanceof BitVector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : v.get(i) != 0);
        }
        if (vector instanceof VarCharVector v) {
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : new String(v.get(i), StandardCharsets.UTF_8));
        }
        if (vector instanceof TimeStampVector v) {
            org.apache.arrow.vector.types.pojo.ArrowType.Timestamp ts =
                    (org.apache.arrow.vector.types.pojo.ArrowType.Timestamp) v.getField().getType();
            return minMaxComparable(rowCount, i -> v.isNull(i) ? null : ArrowToParquetWriter.toMicros(v.get(i), ts.getUnit()));
        }
        return null;
    }

    private static <T extends Comparable<T>> MinMax minMaxComparable(int rowCount, IntFunction<T> extractor) {
        T min = null, max = null;
        for (int i = 0; i < rowCount; i++) {
            T v = extractor.apply(i);
            if (v == null) {
                continue;
            }
            if (min == null || v.compareTo(min) < 0) {
                min = v;
            }
            if (max == null || v.compareTo(max) > 0) {
                max = v;
            }
        }
        return new MinMax(min, max);
    }
}
