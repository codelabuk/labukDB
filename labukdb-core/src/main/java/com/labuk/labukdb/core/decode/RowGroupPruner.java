package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.planner.PredicateEvaluation;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.util.List;

/**
 * Layer 3's own pruning step, one level below {@code FileStatsPruner}: once
 * a file is worth opening, its footer carries per-row-group min/max
 * statistics for every column — the same range-pruning question as before
 * ("could any row in [min, max] match?"), just against Parquet's own stats
 * instead of Delta's log-level ones, and at row-group granularity instead
 * of whole-file.
 *
 * Returns a mask aligned with the input block list (rather than a filtered
 * list) because {@link ParquetToArrowReader} needs to walk row groups in
 * file order, calling {@code skipNextRowGroup()} for the ones this mask
 * rules out — Parquet's reader API is sequential, not random-access, so the
 * caller needs to know "keep or skip" per position, not just the surviving
 * subset.
 */
final class RowGroupPruner {

    private RowGroupPruner() {
    }

    static boolean[] pruneMask(List<BlockMetaData> blocks, Predicate predicate) {
        boolean[] mask = new boolean[blocks.size()];
        for (int i = 0; i < blocks.size(); i++) {
            mask[i] = predicate == null || mightMatch(predicate, blocks.get(i));
        }
        return mask;
    }

    private static boolean mightMatch(Predicate predicate, BlockMetaData block) {
        if (predicate instanceof Predicate.And and) {
            for (Predicate child : and.children) {
                if (!mightMatch(child, block)) {
                    return false;
                }
            }
            return true;
        }
        if (predicate instanceof Predicate.Or or) {
            for (Predicate child : or.children) {
                if (mightMatch(child, block)) {
                    return true;
                }
            }
            return false;
        }
        if (predicate instanceof Predicate.Comparison cmp) {
            ColumnChunkMetaData column = findColumn(block, cmp.column);
            if (column == null) {
                return true;
            }
            Statistics<?> stats = column.getStatistics();
            if (stats == null || stats.isEmpty()) {
                return true;
            }
            Object min = toJavaValue(stats.genericGetMin(), column.getPrimitiveType());
            Object max = toJavaValue(stats.genericGetMax(), column.getPrimitiveType());
            return PredicateEvaluation.mightMatchRange(min, max, cmp.op, cmp.literal);
        }
        if (predicate instanceof Predicate.In in) {
            ColumnChunkMetaData column = findColumn(block, in.column);
            if (column == null) {
                return true;
            }
            Statistics<?> stats = column.getStatistics();
            if (stats == null || stats.isEmpty()) {
                return true;
            }
            Object min = toJavaValue(stats.genericGetMin(), column.getPrimitiveType());
            Object max = toJavaValue(stats.genericGetMax(), column.getPrimitiveType());
            return PredicateEvaluation.mightMatchRangeIn(min, max, in.literals);
        }
        if (predicate instanceof Predicate.Like) {
            return true; // same documented gap as FileStatsPruner — no prefix-range pruning for LIKE yet
        }
        return true;
    }

    private static ColumnChunkMetaData findColumn(BlockMetaData block, String columnName) {
        for (ColumnChunkMetaData column : block.getColumns()) {
            if (column.getPath().toDotString().equals(columnName)) {
                return column;
            }
        }
        return null;
    }

    private static Object toJavaValue(Object statValue, PrimitiveType primitiveType) {
        // Parquet's Binary stat type needs explicit handling to line up
        // with what a predicate would compare against: UTF-8 decode for a
        // real string column, but the INT96 timestamp codec for a
        // timestamp column — both arrive as the same raw Binary type from
        // genericGetMin/Max, so the column's actual Parquet type is what
        // tells them apart. Every other stat type (Integer, Long, Float,
        // Double, Boolean) is already a plain Comparable PredicateEvaluation
        // understands.
        //
        // Decimal stats need the same disambiguation, a level deeper: an
        // INT32/INT64-backed decimal's stat arrives as a plain Integer/Long
        // here, but it's the *unscaled* value (e.g. 1050 meaning 10.50 at
        // scale 2) -- comparing it directly against a query's real literal
        // without rescaling would be wrong, not just unoptimized. Checked
        // first, before the Binary/INT96 disambiguation above, since a
        // decimal stat can arrive as either shape.
        if (primitiveType.getLogicalTypeAnnotation()
                instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalType) {
            int scale = decimalType.getScale();
            if (statValue instanceof Binary binary) {
                return DecimalCodec.fromBytes(binary.getBytes(), scale);
            }
            if (statValue instanceof Number n) {
                return DecimalCodec.fromUnscaledLong(n.longValue(), scale);
            }
            return statValue; // shouldn't happen; pass through rather than guess
        }
        // A modern (INT64-backed) TIMESTAMP's stat arrives as a plain Long in
        // the column's own precision -- same disambiguation need as Decimal
        // above, checked first since PredicateEvaluation needs an Instant
        // (matching what DecodedPrimitiveColumn.predicateValue() produces for
        // the same column), not a raw epoch count the literal can't coerce
        // against.
        if (primitiveType.getLogicalTypeAnnotation()
                instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampType
                && statValue instanceof Number n) {
            return ParquetTimestampCodec.microsToInstant(ParquetTimestampCodec.toEpochMicros(n.longValue(), timestampType.getUnit()));
        }
        if (statValue instanceof Binary binary) {
            if (primitiveType.getPrimitiveTypeName() == PrimitiveTypeName.INT96) {
                return Int96TimestampCodec.toInstant(binary);
            }
            // A genuinely raw (non-UTF8-annotated) BINARY column's stat
            // still goes through the same UTF-8 "decode" as a real string
            // column's -- same reasoning as DecodedPrimitiveColumn
            // .predicateValue()'s matching comment: Java's lenient decoder
            // never throws on invalid sequences, and PredicateEvaluation
            // .coerce's String-literal branch always succeeds regardless of
            // actual's type, so there's no safe "fails open" value to
            // return instead -- this keeps pruning behavior for raw-binary
            // columns exactly as before this fix (lossy but non-crashing),
            // consistent with the per-row residual-filter behavior.
            return binary.toStringUsingUTF8();
        }
        return statValue;
    }
}
