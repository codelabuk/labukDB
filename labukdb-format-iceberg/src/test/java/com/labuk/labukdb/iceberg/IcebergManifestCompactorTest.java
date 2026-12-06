package com.labuk.labukdb.iceberg;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import com.labuk.labukdb.core.format.NormalizedSnapshot;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Closes item #20 end to end: real {@link IcebergTableWriter} appends,
 * one small manifest per append (confirmed by {@code
 * ManifestFile}/{@code allManifests} inspection), {@link
 * IcebergManifestCompactor} merging them down via {@code
 * Table.rewriteManifests()}, and every originally-appended row still
 * correctly readable afterward through the unmodified read path —
 * proving this is a pure metadata-layout change, not a silent data
 * change, the same correctness bar {@link IcebergCompactorTest} holds
 * its own (per-partition, data-file) compaction to.
 */
class IcebergManifestCompactorTest {

    private static final org.apache.iceberg.Schema ICEBERG_SCHEMA = new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "amount", Types.LongType.get()));

    private static final Schema ARROW_SCHEMA = new Schema(List.of(
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private void appendOneRow(TableLocation location, BufferAllocator allocator, long value) throws Exception {
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
            batch.allocateNew();
            ((BigIntVector) batch.getVector("amount")).setSafe(0, value);
            batch.setRowCount(1);
            new IcebergTableWriter(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void manyAppends_rewriteMergesManifestsDownToOne_dataStillCorrect(@TempDir Path tableRoot) throws Exception {
        new HadoopTables(new Configuration())
                .create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), tableRoot.toString());
        TableLocation location = TableLocation.forLocal(tableRoot);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (long i = 1; i <= 10; i++) {
                appendOneRow(location, allocator, i);
            }
        }

        Table table = new HadoopTables(new Configuration()).load(tableRoot.toString());
        List<ManifestFile> before = table.currentSnapshot().allManifests(table.io());
        assertEquals(10, before.size(), "one manifest per separate append, before any rewrite");

        long newSnapshotId = new IcebergManifestCompactor().rewrite(location);
        assertTrue(newSnapshotId > 0);

        table.refresh();
        List<ManifestFile> after = table.currentSnapshot().allManifests(table.io());
        assertEquals(1, after.size(), "all 10 small manifests merged into one");
        assertEquals(newSnapshotId, table.currentSnapshot().snapshotId());

        NormalizedSnapshot snapshot = new IcebergTableFormat(location).latest();
        assertEquals(10, snapshot.getFiles().size(), "manifest rewrite must not change which data files are live");

        long total = 0;
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (var fileRef : snapshot.getFiles()) {
                try (VectorSchemaRoot readBack = new ParquetToArrowReader().read(
                        new File(fileRef.getPath()), allocator, List.of("amount"), null, Map.of())) {
                    total += ((BigIntVector) readBack.getVector("amount")).get(0);
                }
            }
        }
        assertEquals(55, total, "sum of 1..10 -- every original row still readable after the metadata-only rewrite");
    }

    @Test
    void singleManifest_rewriteIsANoOp_returnsNegativeOne(@TempDir Path tableRoot) throws Exception {
        new HadoopTables(new Configuration())
                .create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), tableRoot.toString());
        TableLocation location = TableLocation.forLocal(tableRoot);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            appendOneRow(location, allocator, 1);
        }

        assertEquals(-1, new IcebergManifestCompactor().rewrite(location),
                "only one manifest exists -- nothing meaningful to merge");
    }

    @Test
    void freshlyCreatedTable_noSnapshotYet_returnsNegativeOne(@TempDir Path tableRoot) throws Exception {
        new HadoopTables(new Configuration())
                .create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), tableRoot.toString());
        TableLocation location = TableLocation.forLocal(tableRoot);

        assertEquals(-1, new IcebergManifestCompactor().rewrite(location), "no commit has ever happened");
    }
}
