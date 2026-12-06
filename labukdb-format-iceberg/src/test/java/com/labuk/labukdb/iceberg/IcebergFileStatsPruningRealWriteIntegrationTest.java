package com.labuk.labukdb.iceberg;

import com.labuk.labukdb.core.format.DataFileRef;
import com.labuk.labukdb.core.format.NormalizedSnapshot;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.FileStatsPruner;
import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Closes item #19 end to end, the Iceberg counterpart of {@code core
 * .planner.FileStatsPruningRealWriteIntegrationTest}: before {@link
 * IcebergFileStats}, {@code IcebergTableFormat#toDataFileRef} always
 * returned {@code stats = null}, so {@link FileStatsPruner#pruneNormalized}
 * could never actually eliminate an Iceberg file by value range — every
 * file "might match," regardless of its real min/max. This writes two
 * files with genuinely non-overlapping {@code amount} ranges through the
 * real {@link IcebergTableWriter} append path (which now calls {@link
 * IcebergFileStats#computeMetrics} via {@link IcebergDataFileWriter}) and
 * proves the file outside a predicate's range is actually dropped by
 * stats pruning, not just scanned and filtered afterward.
 */
class IcebergFileStatsPruningRealWriteIntegrationTest {

    private static final org.apache.iceberg.Schema ICEBERG_SCHEMA = new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "service", Types.StringType.get()),
            Types.NestedField.required(2, "amount", Types.LongType.get()));

    private static final Schema ARROW_SCHEMA = new Schema(List.of(
            new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private void appendAmounts(TableLocation location, BufferAllocator allocator, long[] amounts) throws Exception {
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
            batch.allocateNew();
            VarCharVector service = (VarCharVector) batch.getVector("service");
            BigIntVector amount = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < amounts.length; i++) {
                service.setSafe(i, "svc".getBytes(StandardCharsets.UTF_8));
                amount.setSafe(i, amounts[i]);
            }
            batch.setRowCount(amounts.length);
            new IcebergTableWriter(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void predicateOutsideOneFilesRange_thatFileIsSkippedByStatsPruning_notJustFiltered(@TempDir Path tableRoot) throws Exception {
        new HadoopTables(new Configuration())
                .create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), tableRoot.toString());
        TableLocation location = TableLocation.forLocal(tableRoot);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            appendAmounts(location, allocator, new long[] {1, 2, 3, 4, 5});     // file A: amount 1..5
            appendAmounts(location, allocator, new long[] {100, 101, 102});    // file B: amount 100..102
        }

        NormalizedSnapshot snapshot = new IcebergTableFormat(location).latest();
        assertEquals(2, snapshot.getFiles().size(), "two separate files, one per appendBatch call");

        // amount > 50 can only ever match file B -- file A's real max (5) is
        // well below 50, so FileStatsPruner must skip it using the stats
        // IcebergFileStats just computed, before any file is opened.
        Predicate predicate = Predicate.compare("amount", ComparisonOp.GT, 50L);
        List<DataFileRef> surviving = FileStatsPruner.pruneNormalized(predicate, snapshot.getFiles());

        assertEquals(1, surviving.size(), "file A must be skipped by real file-stats pruning, not just scanned and filtered");
        assertTrue(surviving.get(0).getStats().contains("\"amount\":100"), surviving.get(0).getStats());
    }

    @Test
    void predicateWithinBothFilesRanges_neitherFileSkipped(@TempDir Path tableRoot) throws Exception {
        new HadoopTables(new Configuration())
                .create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), tableRoot.toString());
        TableLocation location = TableLocation.forLocal(tableRoot);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            appendAmounts(location, allocator, new long[] {1, 2, 3});
            appendAmounts(location, allocator, new long[] {100, 101, 102});
        }

        NormalizedSnapshot snapshot = new IcebergTableFormat(location).latest();

        // amount < 1000 is satisfiable by both files' real ranges -- neither should be skipped.
        Predicate predicate = Predicate.compare("amount", ComparisonOp.LT, 1000L);
        List<DataFileRef> surviving = FileStatsPruner.pruneNormalized(predicate, snapshot.getFiles());

        assertEquals(2, surviving.size());
    }
}
