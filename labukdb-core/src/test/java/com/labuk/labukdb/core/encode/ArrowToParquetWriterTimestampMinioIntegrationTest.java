package com.labuk.labukdb.core.encode;

import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.Snapshot;
import com.labuk.labukdb.core.log.SnapshotManager;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.log.action.AddFile;
import com.labuk.labukdb.core.storage.MinioConfiguration;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Closes the gap {@link ArrowToParquetWriterTest}'s new timestamp-unit
 * coverage leaves open: that test proves {@link ArrowToParquetWriter}'s
 * fixed {@code appendCell}/{@code toMicros} scaling against a local file
 * only. The per-cell encoding logic the bug fix touched is identical
 * regardless of storage backend (the local-vs-remote split in {@link
 * ArrowToParquetWriter#write(TableLocation, VectorSchemaRoot)} is purely
 * about which {@code OutputFile}/{@code Configuration} to build, already
 * covered by other MinIO write tests) — this exercises the real,
 * production write path (millisecond-unit Arrow timestamp →
 * {@code CommitWriter.appendBatch} → real MinIO) end to end, the same
 * "storage/writes touched, so verify against real MinIO" standing rule
 * every other change in this session followed.
 */
class ArrowToParquetWriterTimestampMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO timestamp write test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO timestamp write test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO timestamp write test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-arrow-to-parquet-timestamp-minio-test/" + UUID.randomUUID();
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

    @Test
    void appendBatch_millisecondUnitTimestamp_realMinioRoundTrip_noCrashCorrectlyScaled() throws Exception {
        TableLocation location = TableLocation.forRemote(testRootUri, conf);

        Field ts = new Field("ts", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)), null);
        Schema schema = new Schema(List.of(ts));
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            ((TimeStampMilliVector) batch.getVector("ts")).setSafe(0, 1_700_000_000_123L);
            batch.setRowCount(1);

            // Before the fix: ClassCastException against real MinIO too --
            // the bug is in the encoding logic itself, not storage plumbing.
            long version = CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
            assertEquals(1, version);
        }

        Snapshot snapshot = SnapshotManager.forLocation(location).latest();
        AddFile file = snapshot.getActiveFiles().iterator().next();
        TableLocation dataFile = location.resolve(file.getPath());

        // ParquetToArrowReader doesn't yet recognize the TIMESTAMP logical
        // type on read (a separate, pre-existing read-side gap) -- read the
        // raw INT64 directly to prove the write-side scaling itself.
        try (ParquetReader<Group> reader = ParquetReader
                .builder(new GroupReadSupport(), dataFile.hadoopPath())
                .withConf(dataFile.hadoopConf())
                .build()) {
            Group group = reader.read();
            assertEquals(1_700_000_000_123L * 1_000L, group.getLong("ts", 0));
        }
    }
}
