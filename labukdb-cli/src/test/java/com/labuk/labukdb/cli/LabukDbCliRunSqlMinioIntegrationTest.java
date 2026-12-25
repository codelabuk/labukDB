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

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Bug table #5: {@link LabukDbCli#runSql}, the new structured (non-printing)
 * SQL entry point, against a real MinIO-backed table -- the realistic
 * deployment shape for the embedder ({@code labuk-library}) that motivated
 * this item in the first place.
 */
class LabukDbCliRunSqlMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private String originalUserHome;

    @BeforeEach
    void checkPreconditionsAndConnect(@TempDir java.nio.file.Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());

        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO runSql test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO runSql test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO runSql test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-runsql-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);
    }

    @AfterEach
    void cleanUp() throws Exception {
        System.setProperty("user.home", originalUserHome);
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
    }

    /** ERROR: amounts 1..5. INFO: amounts 100..104. Two separate commits -> two real remote files. */
    private void buildTwoPartitionFixture() throws Exception {
        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field message = new Field("message", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(amount, message));
        new TableCreator().createTable(location, schema, List.of("level"), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            try (VectorSchemaRoot errorBatch = buildBatch(allocator, schema, 1, 5, "error")) {
                writer.appendBatch(errorBatch, Map.of("level", "ERROR"));
            }
            try (VectorSchemaRoot infoBatch = buildBatch(allocator, schema, 100, 5, "info")) {
                writer.appendBatch(infoBatch, Map.of("level", "INFO"));
            }
        }
    }

    private VectorSchemaRoot buildBatch(BufferAllocator allocator, Schema schema, int startAmount, int count, String messagePrefix) {
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        root.allocateNew();
        BigIntVector amountVector = (BigIntVector) root.getVector("amount");
        VarCharVector messageVector = (VarCharVector) root.getVector("message");
        for (int i = 0; i < count; i++) {
            long amount = startAmount + i;
            amountVector.setSafe(i, amount);
            messageVector.setSafe(i, (messagePrefix + "-msg-" + amount).getBytes(StandardCharsets.UTF_8));
        }
        root.setRowCount(count);
        return root;
    }

    @Test
    void runSql_groupByCount_againstRealMinioBackedTable_returnsStructuredRows() throws Exception {
        buildTwoPartitionFixture();
        TableCatalog.atDefaultLocation().register("logs", testRootUri);

        SqlResult result = LabukDbCli.runSql("SELECT level, COUNT(amount) AS cnt FROM logs GROUP BY level ORDER BY level ASC");

        assertEquals(List.of("level", "cnt"), result.columnNames());
        assertEquals(List.of(List.of("ERROR", "5"), List.of("INFO", "5")), result.rows());
    }

    @Test
    void runSql_orderByLimit_againstRealMinioBackedTable_returnsStructuredGlobalTopN() throws Exception {
        buildTwoPartitionFixture();
        TableCatalog.atDefaultLocation().register("logs", testRootUri);

        SqlResult result = LabukDbCli.runSql("SELECT amount FROM logs ORDER BY amount DESC LIMIT 3");

        assertEquals(List.of("amount"), result.columnNames());
        assertEquals(List.of(List.of("104"), List.of("103"), List.of("102")), result.rows(),
                "must be the true global top-3 across both real-MinIO files, not a per-file-local one");
    }
}
