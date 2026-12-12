package com.labuk.labukdb.core.decode;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

/**
 * One primitive Parquet column's decode state for one row group — reads
 * straight off parquet-mr's {@link ColumnReader} into Arrow vectors,
 * never materializing a {@code Group} or boxing into {@code Object} for
 * the columns a predicate never references. Supersedes {@code
 * RowAppender}, which sourced the same switch from a decoded {@code
 * Group} (and, for strings, paid for a wasteful decode-then-re-encode:
 * {@code row.getString(column,0).getBytes(UTF_8)} — this class writes
 * {@link Binary}'s raw bytes straight into the {@code VarCharVector},
 * since Parquet BINARY-as-UTF8 is already UTF-8 bytes).
 *
 * One instance per column per row group — same cost/shape as the
 * `RowAppender` it replaces, which also held one `column`/`typeName`/
 * `vector`/`decimalScale` tuple per column. {@link #decodeCurrentRow()}
 * must be called exactly once per row, for every row, regardless of
 * whether the row ultimately passes the residual predicate — it also
 * advances the underlying {@code ColumnReader} via {@code consume()}, so
 * skipping it (or calling it more than once) would desynchronize this
 * column's row position from every other column's.
 *
 * Decoded values are cached in instance fields rather than written
 * speculatively into the destination vector, deliberately: a
 * {@code VarCharVector} grows its variable-width data buffer by
 * appending, not by overwriting at an index, so writing a row's string
 * before knowing whether it survives the predicate — then "overwriting"
 * the same slot for the next candidate row — would leak every discarded
 * row's bytes into the buffer forever. Deferring the write until after
 * the predicate passes (mirroring {@code RowAppender}'s own stated
 * discipline) avoids that uniformly across every physical type, not just
 * the variable-width ones.
 */
final class DecodedPrimitiveColumn {

    private final String column;
    private final PrimitiveTypeName typeName;
    private final Integer decimalScale;
    private final LogicalTypeAnnotation.TimeUnit timestampUnit;
    private final boolean isDate;
    private final boolean isRawBinary;
    private final ColumnReader reader;
    private final int maxDefinitionLevel;

    private boolean currentNull;
    private long longValue;
    private double doubleValue;
    private float floatValue;
    private boolean booleanValue;
    private Binary binaryValue;

    DecodedPrimitiveColumn(String column, PrimitiveTypeName typeName, Integer decimalScale,
                           LogicalTypeAnnotation.TimeUnit timestampUnit, boolean isDate, boolean isRawBinary,
                           ColumnReader reader, int maxDefinitionLevel) {
        this.column = column;
        this.typeName = typeName;
        this.decimalScale = decimalScale;
        this.timestampUnit = timestampUnit;
        this.isDate = isDate;
        this.isRawBinary = isRawBinary;
        this.reader = reader;
        this.maxDefinitionLevel = maxDefinitionLevel;
    }

    /** Decodes this row's value (if any) and advances to the next — call exactly once per row, every row. */
    void decodeCurrentRow() {
        currentNull = reader.getCurrentDefinitionLevel() < maxDefinitionLevel;
        if (!currentNull) {
            switch (typeName) {
                case INT32 -> longValue = reader.getInteger();
                case INT64 -> longValue = reader.getLong();
                case FLOAT -> floatValue = reader.getFloat();
                case DOUBLE -> doubleValue = reader.getDouble();
                case BOOLEAN -> booleanValue = reader.getBoolean();
                case BINARY, FIXED_LEN_BYTE_ARRAY, INT96 -> binaryValue = reader.getBinary();
                default -> throw new UnsupportedOperationException("Parquet type not supported yet: " + typeName);
            }
        }
        reader.consume();
    }

    /** Writes the value decoded by the most recent {@link #decodeCurrentRow()} call into {@code vector} at {@code destIndex}. */
    void writeTo(FieldVector vector, int destIndex) {
        if (currentNull) {
            vector.setNull(destIndex);
            return;
        }
        if (decimalScale != null) {
            DecimalVector v = (DecimalVector) vector;
            BigDecimal value = switch (typeName) {
                case INT32, INT64 -> DecimalCodec.fromUnscaledLong(longValue, decimalScale);
                case FIXED_LEN_BYTE_ARRAY, BINARY -> DecimalCodec.fromBytes(binaryValue.getBytes(), decimalScale);
                default -> throw new IllegalStateException(
                        "Decimal-annotated column '" + column + "' has unexpected physical type: " + typeName);
            };
            v.setSafe(destIndex, value);
            return;
        }
        if (timestampUnit != null) {
            ((TimeStampMicroVector) vector).setSafe(destIndex, ParquetTimestampCodec.toEpochMicros(longValue, timestampUnit));
            return;
        }
        if (isDate) {
            ((DateDayVector) vector).setSafe(destIndex, (int) longValue);
            return;
        }
        if (isRawBinary) {
            ((VarBinaryVector) vector).setSafe(destIndex, binaryValue.getBytes());
            return;
        }
        switch (typeName) {
            case INT32 -> ((IntVector) vector).setSafe(destIndex, (int) longValue);
            case INT64 -> ((BigIntVector) vector).setSafe(destIndex, longValue);
            case FLOAT -> ((Float4Vector) vector).setSafe(destIndex, floatValue);
            case DOUBLE -> ((Float8Vector) vector).setSafe(destIndex, doubleValue);
            case BOOLEAN -> ((BitVector) vector).setSafe(destIndex, booleanValue ? 1 : 0);
            case BINARY -> ((VarCharVector) vector).setSafe(destIndex, binaryValue.getBytes());
            case INT96 -> ((TimeStampMicroVector) vector).setSafe(destIndex, Int96TimestampCodec.toEpochMicros(binaryValue));
            default -> throw new UnsupportedOperationException("Parquet type not supported yet: " + typeName);
        }
    }

    /**
     * The value decoded by the most recent {@link #decodeCurrentRow()}
     * call, boxed for {@link PredicateMatcher} — same widening/precedence
     * rules {@code GroupPredicateEvaluator} already used (INT32 widened
     * to {@code Long}, FLOAT widened to {@code Double}, so literal
     * comparisons line up the same way regardless of decode path).
     */
    Object predicateValue() {
        if (currentNull) {
            return null;
        }
        if (decimalScale != null) {
            return switch (typeName) {
                case INT32, INT64 -> DecimalCodec.fromUnscaledLong(longValue, decimalScale);
                case FIXED_LEN_BYTE_ARRAY, BINARY -> DecimalCodec.fromBytes(binaryValue.getBytes(), decimalScale);
                default -> throw new IllegalStateException(
                        "Decimal-annotated column '" + column + "' has unexpected physical type: " + typeName);
            };
        }
        if (timestampUnit != null) {
            return ParquetTimestampCodec.microsToInstant(ParquetTimestampCodec.toEpochMicros(longValue, timestampUnit));
        }
        // DATE needs no case of its own here -- it's physically INT32, and
        // predicate comparison semantics (raw epoch-day count, widened to
        // Long) are identical to a plain INT32 column; only writeTo's output
        // *vector type* differs. isDate/isRawBinary are both unused in this
        // method on purpose: a raw-binary column falls through to the
        // existing BINARY case below like any other, same lossy-but-safe
        // UTF-8 "decode" (Java's lenient decoder replaces invalid sequences,
        // never throws) comparisons against this column always got, even
        // before this fix -- PredicateMatcher treats a predicateValue() of
        // null as a genuine SQL NULL (never matches, see its own javadoc),
        // and PredicateEvaluation.coerce's String-literal branch always
        // succeeds via String.valueOf regardless of the actual's type, so
        // there is no "fails open, matches everything" representation to
        // return here instead -- returning null would make every row
        // silently fail a predicate referencing this column, which is worse
        // than the lossy comparison this already-existing fallback gives.
        return switch (typeName) {
            case INT32 -> longValue; // already widened to long at decode time
            case INT64 -> longValue;
            case FLOAT -> (double) floatValue;
            case DOUBLE -> doubleValue;
            case BOOLEAN -> booleanValue;
            case BINARY -> new String(binaryValue.getBytes(), StandardCharsets.UTF_8);
            case INT96 -> Int96TimestampCodec.toInstant(binaryValue);
            default -> throw new UnsupportedOperationException("Parquet type not supported yet: " + typeName);
        };
    }
}
