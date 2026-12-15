package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import com.labuk.labukdb.core.planner.ComparisonOp;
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
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #47 against a real MinIO cluster: {@link
 * ParquetToArrowReaderTest}'s own new caching tests already prove
 * {@link DecodedBatchCache} hits/misses/stays correct for local files --
 * this proves the same holds for the remote-{@code TableLocation} branch of
 * {@link ParquetToArrowReader#read(TableLocation, BufferAllocator, List, Predicate, Map)},
 * which uses a different cache-key identity ({@code TableLocation.raw()})
 * than the local path and had never actually been exercised end to end
 * against a real object store before this test. Same opt-in {@code
 * MINIO_*} env-var gate, same hand-written-commit-log table-creation
 * workaround, as every other MinIO integration test in this project.
 */
class DecodedBatchCacheRemoteMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;

    @BeforeEach
    void checkPreconditionsAndConnect(@TempDir java.nio.file.Path localTemp) throws Exception {
        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO cache test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO cache test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO cache test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-decoded-batch-cache-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);

        DecodedBatchCache.get().clear(); // isolate this test's hit/miss counts
        buildFixtureFile(localTemp);
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
        DecodedBatchCache.get().clear();
    }

    private void buildFixtureFile(java.nio.file.Path localTemp) throws Exception {
        VectorSchemaRoot batch = buildBatch();
        File localParquet = localTemp.resolve("part-0.snappy.parquet").toFile();
        try {
            new ArrowToParquetWriter().write(localParquet, batch);
        } finally {
            batch.close();
        }

        Path remoteDataFile = new Path(testRoot, "part-0.snappy.parquet");
        byte[] bytes = Files.readAllBytes(localParquet.toPath());
        try (FSDataOutputStream out = fileSystem.create(remoteDataFile, false)) {
            out.write(bytes);
        }
    }

    private TableLocation dataFileLocation() {
        return TableLocation.forRemote(testRootUri, conf).resolve("part-0.snappy.parquet");
    }

    private VectorSchemaRoot buildBatch() {
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(amount)), allocator);
        root.allocateNew();
        BigIntVector amountVector = (BigIntVector) root.getVector("amount");
        for (long i = 0; i < 20; i++) {
            amountVector.setSafe((int) i, i);
        }
        root.setRowCount(20);
        return root;
    }

    @Test
    void sameRemoteFileSamePredicate_realCacheHit_correctData() throws Exception {
        TableLocation dataFile = dataFileLocation();
        Predicate predicate = Predicate.compare("amount", ComparisonOp.GT, 15L);
        long missesBefore = DecodedBatchCache.get().missCount();
        long hitsBefore = DecodedBatchCache.get().hitCount();

        try (VectorSchemaRoot first = new ParquetToArrowReader().read(dataFile, allocator, null, predicate, Map.of())) {
            assertEquals(4, first.getRowCount());
        }
        try (VectorSchemaRoot second = new ParquetToArrowReader().read(dataFile, allocator, null, predicate, Map.of())) {
            assertEquals(4, second.getRowCount());
            BigIntVector amounts = (BigIntVector) second.getVector("amount");
            for (int i = 0; i < second.getRowCount(); i++) {
                assertTrue(amounts.get(i) > 15);
            }
        }

        assertEquals(missesBefore + 1, DecodedBatchCache.get().missCount(), "only the first remote read should have decoded from MinIO");
        assertEquals(hitsBefore + 1, DecodedBatchCache.get().hitCount(), "the second remote read must have been a real cache hit");
    }

    @Test
    void sameRemoteFileDifferentPredicate_decodesIndependently_correctData() throws Exception {
        TableLocation dataFile = dataFileLocation();

        try (VectorSchemaRoot narrow = new ParquetToArrowReader().read(
                dataFile, allocator, null, Predicate.compare("amount", ComparisonOp.GT, 15L), Map.of())) {
            assertEquals(4, narrow.getRowCount());
        }
        try (VectorSchemaRoot wide = new ParquetToArrowReader().read(
                dataFile, allocator, null, Predicate.compare("amount", ComparisonOp.GT, 5L), Map.of())) {
            assertEquals(14, wide.getRowCount(), "a different predicate on the same remote file must not reuse the other predicate's cached result");
        }
    }
}
