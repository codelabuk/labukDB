package com.labuk.labukdb.iceberg;

import com.labuk.labukdb.core.format.DataFileRef;
import com.labuk.labukdb.core.format.NormalizedSnapshot;
import com.labuk.labukdb.core.planner.ComparisonOp;
import com.labuk.labukdb.core.planner.FileStatsPruner;
import com.labuk.labukdb.core.planner.Predicate;
import com.labuk.labukdb.core.storage.MinioConfiguration;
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
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Live-MinIO verification for #19 ({@link IcebergFileStats}, real file-stats
 * pruning) and #20 ({@link IcebergManifestCompactor}, real manifest
 * rewriting) together — both write/read the table's own metadata (manifests,
 * stats), the same standing rule every other storage-touching change this
 * session followed, applied here against a live cluster rather than only a
 * local {@code @TempDir} table (see {@link IcebergFileStatsPruningRealWriteIntegrationTest}/
 * {@link IcebergManifestCompactorTest} for the equivalent local proof).
 */
class IcebergFileStatsAndManifestCompactionMinioIntegrationTest {

    private static final org.apache.iceberg.Schema ICEBERG_SCHEMA = new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "amount", Types.LongType.get()));

    private static final Schema ARROW_SCHEMA = new Schema(List.of(
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;

    @BeforeEach
    void checkPreconditionsAndConnect() throws Exception {
        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO Iceberg stats/manifest test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO Iceberg stats/manifest test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO Iceberg stats/manifest test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-iceberg-stats-manifest-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
    }

    private void appendAmounts(TableLocation location, long[] amounts) throws Exception {
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(ARROW_SCHEMA, allocator)) {
            batch.allocateNew();
            BigIntVector amount = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < amounts.length; i++) {
                amount.setSafe(i, amounts[i]);
            }
            batch.setRowCount(amounts.length);
            IcebergTableWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioTable_fileStatsPruningSkipsOutOfRangeFile_andManifestCompactionMergesDownToOne() throws Exception {
        new HadoopTables(conf).create(ICEBERG_SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Map.of(), testRootUri);
        TableLocation location = TableLocation.forRemote(testRootUri, conf);

        appendAmounts(location, new long[] {1, 2, 3, 4, 5});     // file A: amount 1..5
        appendAmounts(location, new long[] {100, 101, 102});    // file B: amount 100..102

        // --- #19: real file-stats pruning against a real MinIO-backed table ---
        NormalizedSnapshot snapshot = new IcebergTableFormat(location).latest();
        assertEquals(2, snapshot.getFiles().size());

        Predicate predicate = Predicate.compare("amount", ComparisonOp.GT, 50L);
        List<DataFileRef> surviving = FileStatsPruner.pruneNormalized(predicate, snapshot.getFiles());
        assertEquals(1, surviving.size(), "file A must be skipped by real file-stats pruning against the live cluster");
        assertTrue(surviving.get(0).getStats().contains("\"amount\":100"), surviving.get(0).getStats());

        // --- #20: real manifest compaction against the same live-cluster table ---
        Table table = new HadoopTables(conf).load(testRootUri);
        List<ManifestFile> before = table.currentSnapshot().allManifests(table.io());
        assertEquals(2, before.size(), "one manifest per separate append");

        long newSnapshotId = new IcebergManifestCompactor().rewrite(location);
        assertTrue(newSnapshotId > 0);

        table.refresh();
        List<ManifestFile> after = table.currentSnapshot().allManifests(table.io());
        assertEquals(1, after.size(), "both manifests merged into one on the live cluster");

        // Data must still be fully intact and still correctly prunable after the metadata-only rewrite.
        NormalizedSnapshot afterRewrite = new IcebergTableFormat(location).latest();
        assertEquals(2, afterRewrite.getFiles().size(), "manifest rewrite must not change which data files are live");
        List<DataFileRef> survivingAfterRewrite = FileStatsPruner.pruneNormalized(predicate, afterRewrite.getFiles());
        assertEquals(1, survivingAfterRewrite.size(), "stats must survive the manifest rewrite too");
    }
}
