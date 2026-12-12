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
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * {@code GROUP BY CUBE(...)} (status-table #49) against a real MinIO-backed
 * table, through the CLI's {@code --sql} entry point -- same opt-in {@code
 * MINIO_*} gate and fixture-building pattern as {@link
 * QueryCommandSqlMinioIntegrationTest}, extended with a second, un-
 * partitioned column (so the grouping-set widening has two real columns,
 * not just the one partition column) to prove the whole multi-pass-
 * aggregate-then-widen-then-concatenate path genuinely runs against real
 * object storage, not just local disk ({@code
 * QueryCommandSqlGroupingSetsIntegrationTest} already covers local disk
 * thoroughly -- this is deliberately a lighter, one-representative-case
 * pass, matching this project's established per-feature MinIO test scope).
 */
class QueryCommandSqlGroupingSetsMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO GROUPING SETS test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO GROUPING SETS test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO GROUPING SETS test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-grouping-sets-test/" + UUID.randomUUID();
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
    }

    /** level=ERROR (partition): region us amount=10, region eu amount=20. level=INFO (partition): region us amount=100, region eu amount=200. Two commits -> two real files. */
    private void buildFixture() throws Exception {
        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(region, amount));
        new TableCreator().createTable(location, schema, List.of("level"), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            try (VectorSchemaRoot errorBatch = buildBatch(allocator, schema, 10, 20)) {
                writer.appendBatch(errorBatch, Map.of("level", "ERROR"));
            }
            try (VectorSchemaRoot infoBatch = buildBatch(allocator, schema, 100, 200)) {
                writer.appendBatch(infoBatch, Map.of("level", "INFO"));
            }
        }
    }

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, Schema schema, long usAmount, long euAmount) {
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        root.allocateNew();
        VarCharVector regionVector = (VarCharVector) root.getVector("region");
        BigIntVector amountVector = (BigIntVector) root.getVector("amount");
        regionVector.setSafe(0, "us".getBytes(StandardCharsets.UTF_8));
        amountVector.setSafe(0, usAmount);
        regionVector.setSafe(1, "eu".getBytes(StandardCharsets.UTF_8));
        amountVector.setSafe(1, euAmount);
        root.setRowCount(2);
        return root;
    }

    @Test
    void sqlCube_againstRealMinioBackedTable_widensAndCombinesAcrossFiles() throws Exception {
        buildFixture();
        TableCatalog.atDefaultLocation().register("logs", testRootUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, region, SUM(amount) AS total FROM logs GROUP BY CUBE(level, region)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("level | region | total"), output);
        assertTrue(output.contains("ERROR | us | 10.0"), output);
        assertTrue(output.contains("ERROR | eu | 20.0"), output);
        assertTrue(output.contains("INFO | us | 100.0"), output);
        assertTrue(output.contains("INFO | eu | 200.0"), output);
        assertTrue(output.contains("ERROR | NULL | 30.0"), "ERROR subtotal, combined from the real ERROR-partition file: " + output);
        assertTrue(output.contains("INFO | NULL | 300.0"), "INFO subtotal, combined from the real INFO-partition file: " + output);
        assertTrue(output.contains("NULL | us | 110.0"), "us subtotal, across both real files: " + output);
        assertTrue(output.contains("NULL | eu | 220.0"), "eu subtotal, across both real files: " + output);
        assertTrue(output.contains("NULL | NULL | 330.0"), "grand total, across both real MinIO-backed files: " + output);
        assertTrue(output.contains("9 row(s)"), output);
    }
}
