package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.execution.UdfRegistry;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Closes the gap {@link QueryCommandSqlUdfIntegrationTest} leaves open:
 * that test proves the full UDF wiring (registry + translator + widened
 * column pruning + {@code ComputedColumnOperator}) against local fixtures
 * only. This is the first {@code --sql} user-defined-function run against
 * a real MinIO cluster -- same opt-in {@code MINIO_*} env-var gate as
 * every other MinIO integration test in this project.
 */
class QueryCommandSqlUdfMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO UDF test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO UDF test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO UDF test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-udf-minio-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);

        UdfRegistry.register("apply_discount", 2, args -> args[0] * (1 - args[1] / 100.0));
    }

    @AfterEach
    void cleanUp() throws Exception {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
        UdfRegistry.clear();
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
    }

    /** orders (Delta, remote): amount(long), discount_pct(long). Written as two separate commits/files. */
    private String buildOrders() throws Exception {
        String uri = testRootUri + "/orders";
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field discountPct = new Field("discount_pct", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(amount, discountPct));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        try (VectorSchemaRoot batch1 = buildBatch(schema, new long[] {100, 200}, new long[] {10, 0})) {
            writer.appendBatch(batch1, Map.of());
        }
        try (VectorSchemaRoot batch2 = buildBatch(schema, new long[] {50}, new long[] {20})) {
            writer.appendBatch(batch2, Map.of());
        }
        return uri;
    }

    private VectorSchemaRoot buildBatch(Schema schema, long[] amounts, long[] discounts) {
        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator);
        batch.allocateNew();
        BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
        BigIntVector discountVector = (BigIntVector) batch.getVector("discount_pct");
        for (int i = 0; i < amounts.length; i++) {
            amountVector.setSafe(i, amounts[i]);
            discountVector.setSafe(i, discounts[i]);
        }
        batch.setRowCount(amounts.length);
        return batch;
    }

    @Test
    void multiArgumentUdf_againstRealMinioBackedTable_combinesAcrossFiles() throws Exception {
        String ordersUri = buildOrders();
        TableCatalog.atDefaultLocation().register("orders", ordersUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT apply_discount(amount, discount_pct) AS net FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("net"), output);
        assertTrue(output.contains("90.0"), output);
        assertTrue(output.contains("200.0"), output);
        assertTrue(output.contains("40.0"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }
}
