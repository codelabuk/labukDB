package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.MinioConfiguration;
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
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Closes the gap {@link QueryCommandSqlParallelDecodeIntegrationTest}
 * leaves open: that test proves #42's real multi-threaded decode path
 * against local fixtures only. This is the first {@code --sql} {@code
 * GROUP BY} over a many-file remote table run against a real MinIO
 * cluster since {@link com.labuk.labukdb.core.execution.CombinedQueryExecutor}
 * started decoding files in parallel -- same opt-in {@code MINIO_*}
 * env-var gate as every other MinIO integration test in this project.
 */
class QueryCommandSqlParallelDecodeMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;
    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void checkPreconditionsAndConnect(@org.junit.jupiter.api.io.TempDir java.nio.file.Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));

        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO parallel-decode test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO parallel-decode test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO parallel-decode test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-parallel-decode-minio-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);
    }

    @AfterEach
    void cleanUp() throws Exception {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
    }

    /** events (Delta, remote): level(string), amount(long) -- written as many separate single-row commits/files. */
    private String buildEvents(int fileCount, long[] errorSumOut, long[] infoSumOut) throws Exception {
        String uri = testRootUri + "/events";
        Field levelField = new Field("level", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(levelField, amountField));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        for (int i = 0; i < fileCount; i++) {
            String level = i % 2 == 0 ? "ERROR" : "INFO";
            long amount = i + 1;
            if (level.equals("ERROR")) {
                errorSumOut[0] += amount;
            } else {
                infoSumOut[0] += amount;
            }
            try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                batch.allocateNew();
                ((VarCharVector) batch.getVector("level")).setSafe(0, level.getBytes(StandardCharsets.UTF_8));
                ((BigIntVector) batch.getVector("amount")).setSafe(0, amount);
                batch.setRowCount(1);
                writer.appendBatch(batch, Map.of());
            }
        }
        return uri;
    }

    @Test
    void groupByAggregate_overManyRemoteFiles_combinesCorrectly() throws Exception {
        long[] expectedErrorSum = {0};
        long[] expectedInfoSum = {0};
        String uri = buildEvents(20, expectedErrorSum, expectedInfoSum);

        TableCatalog.atDefaultLocation().register("events", uri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, SUM(amount) AS total FROM events GROUP BY level"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("ERROR") && output.contains(String.valueOf(expectedErrorSum[0])), output);
        assertTrue(output.contains("INFO") && output.contains(String.valueOf(expectedInfoSum[0])), output);
        assertTrue(output.contains("2 row(s)"), output);
    }
}
