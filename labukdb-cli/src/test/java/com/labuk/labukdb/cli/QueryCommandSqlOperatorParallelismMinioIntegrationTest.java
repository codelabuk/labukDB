package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #71 (Phase C step 3) against a real MinIO cluster:
 * {@link QueryCommandSqlOperatorParallelismIntegrationTest} already
 * proves the same join-feeding-aggregate query correct locally, with the
 * aggregate side large enough to trigger {@code AggregateOperator}'s
 * parallel partial-aggregate-then-merge path. This confirms the same
 * result holds when both tables are decoded from real remote Parquet
 * files instead of local disk. Same opt-in {@code MINIO_*} env-var gate
 * as every other MinIO integration test in this project.
 */
class QueryCommandSqlOperatorParallelismMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;
    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void checkPreconditionsAndConnect(@TempDir java.nio.file.Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));

        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO operator-parallelism test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO operator-parallelism test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO operator-parallelism test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-operator-parallelism-minio-test/" + UUID.randomUUID();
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

    private void writeTable(String uri, Schema schema, int rowCount, java.util.function.BiConsumer<Integer, VectorSchemaRoot> rowWriter) throws Exception {
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            for (int i = 0; i < rowCount; i++) {
                rowWriter.accept(i, batch);
            }
            batch.setRowCount(rowCount);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void largeJoinFeedingGroupByAggregate_againstRealMinioBackedTables_staysCorrect() throws Exception {
        String hubUri = testRootUri + "/hub";
        String spokeUri = testRootUri + "/spoke";
        int rowCount = 120_000;
        int categoryCount = 5;

        Field hubId = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field hubValue = new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null);
        writeTable(hubUri, new Schema(List.of(hubId, hubValue)), rowCount, (i, batch) -> {
            ((BigIntVector) batch.getVector("id")).setSafe(i, i);
            ((BigIntVector) batch.getVector("value")).setSafe(i, i);
        });

        Field spokeId = new Field("hub_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field spokeCategory = new Field("category", FieldType.nullable(new ArrowType.Int(64, true)), null);
        writeTable(spokeUri, new Schema(List.of(spokeId, spokeCategory)), rowCount, (i, batch) -> {
            ((BigIntVector) batch.getVector("hub_id")).setSafe(i, i);
            ((BigIntVector) batch.getVector("category")).setSafe(i, i % categoryCount);
        });

        Map<Long, Long> expectedSum = new HashMap<>();
        Map<Long, Long> expectedCount = new HashMap<>();
        for (int i = 0; i < rowCount; i++) {
            long category = i % categoryCount;
            expectedSum.merge(category, (long) i, Long::sum);
            expectedCount.merge(category, 1L, Long::sum);
        }

        TableCatalog.atDefaultLocation().register("hub", hubUri);
        TableCatalog.atDefaultLocation().register("spoke", spokeUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT s.category, SUM(h.value) AS total, COUNT(s.hub_id) AS cnt "
                        + "FROM hub h JOIN spoke s ON h.id = s.hub_id "
                        + "GROUP BY s.category"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains(categoryCount + " row(s)"), output);
        for (long category = 0; category < categoryCount; category++) {
            String expectedLine = category + " | " + Double.toString(expectedSum.get(category).doubleValue())
                    + " | " + expectedCount.get(category);
            assertTrue(output.contains(expectedLine), "expected line \"" + expectedLine + "\" not found in:\n" + output);
        }
    }
}
