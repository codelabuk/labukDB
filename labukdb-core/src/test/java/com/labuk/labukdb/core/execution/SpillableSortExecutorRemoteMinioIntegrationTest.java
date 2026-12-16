package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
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
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #53 against a real MinIO cluster: {@link
 * SpillableSortExecutorTest} already proves the spill/merge mechanism
 * correct against local files -- this confirms the same holds when every
 * file is decoded from a real remote object store instead of local disk,
 * through {@link CombinedQueryExecutor#execute}'s real threshold-routing.
 * Same opt-in {@code MINIO_*} env-var gate as every other MinIO
 * integration test in this project.
 */
class SpillableSortExecutorRemoteMinioIntegrationTest {

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null)));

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO spill-sort test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO spill-sort test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO spill-sort test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-spill-sort-test/" + UUID.randomUUID();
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

    private FileScan writeRemoteFile(java.nio.file.Path localTemp, String name, long... values) throws Exception {
        File localParquet = localTemp.resolve(name).toFile();
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(SCHEMA, allocator)) {
            batch.allocateNew();
            BigIntVector vector = (BigIntVector) batch.getVector("value");
            for (int i = 0; i < values.length; i++) {
                vector.setSafe(i, values[i]);
            }
            batch.setRowCount(values.length);
            new ArrowToParquetWriter().write(localParquet, batch);
        }

        Path remoteFile = new Path(testRoot, name);
        byte[] bytes = Files.readAllBytes(localParquet.toPath());
        try (FSDataOutputStream out = fileSystem.create(remoteFile, false)) {
            out.write(bytes);
        }

        TableLocation location = TableLocation.forRemote(testRootUri, conf).resolve(name);
        return new FileScan(location, null, Map.of());
    }

    private static long[] readValues(VectorSchemaRoot root) {
        BigIntVector vector = (BigIntVector) root.getVector("value");
        long[] result = new long[root.getRowCount()];
        for (int i = 0; i < result.length; i++) {
            result[i] = vector.get(i);
        }
        return result;
    }

    @Test
    void globalLimitCorrectness_acrossRemoteFiles_viaRealMinio(@TempDir java.nio.file.Path localTemp) throws Exception {
        List<FileScan> files = new ArrayList<>();
        files.add(writeRemoteFile(localTemp, "f0.parquet", 50, 10, 5));
        files.add(writeRemoteFile(localTemp, "f1.parquet", 45, 42, 1));
        files.add(writeRemoteFile(localTemp, "f2.parquet", 8));
        files.add(writeRemoteFile(localTemp, "f3.parquet", 7));
        files.add(writeRemoteFile(localTemp, "f4.parquet", 6));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL, "fixture must actually cross the spill threshold");

        try (VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                List.of(new SortKey("value", false)), 3, allocator)) {
            assertEquals(3, result.getRowCount());
            assertArrayEquals(new long[]{50, 45, 42}, readValues(result),
                    "global top-3 descending must span file0 and file1 even when every file is remote");
        }
    }
}
