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
 * {@code LATERAL} joins (status-table #50) -- the classic "top N per
 * group" shape -- against real MinIO-backed tables, through the CLI's
 * {@code --sql} entry point. Same opt-in {@code MINIO_*} gate and
 * fixture-building pattern as {@link QueryCommandSqlJoinMinioIntegrationTest},
 * one representative case ({@link QueryCommandSqlLateralJoinIntegrationTest}
 * already covers local disk thoroughly), proving the per-outer-row
 * nested-loop expansion genuinely runs against real object storage.
 */
class QueryCommandSqlLateralJoinMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO LATERAL join test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO LATERAL join test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO LATERAL join test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-lateral-join-minio-test/" + UUID.randomUUID();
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

    /** customers (remote): id(long), name(string). 1=Alice, 2=Bob. */
    private String buildCustomers() throws Exception {
        String uri = testRootUri + "/customers";
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field name = new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, name));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("name");
            long[] ids = {1, 2};
            String[] names = {"Alice", "Bob"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
        return uri;
    }

    /** orders (remote): customer_id(long), amount(long). Alice: 50,30,10 (two separate commits/files). Bob: 100,5. */
    private String buildOrders() throws Exception {
        String uri = testRootUri + "/orders";
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, amount));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        try (VectorSchemaRoot batch1 = buildOrderBatch(schema, new long[] {1, 1}, new long[] {50, 30})) {
            writer.appendBatch(batch1, Map.of());
        }
        try (VectorSchemaRoot batch2 = buildOrderBatch(schema, new long[] {1, 2, 2}, new long[] {10, 100, 5})) {
            writer.appendBatch(batch2, Map.of());
        }
        return uri;
    }

    private VectorSchemaRoot buildOrderBatch(Schema schema, long[] customerIds, long[] amounts) {
        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator);
        batch.allocateNew();
        BigIntVector customerIdVector = (BigIntVector) batch.getVector("customer_id");
        BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
        for (int i = 0; i < customerIds.length; i++) {
            customerIdVector.setSafe(i, customerIds[i]);
            amountVector.setSafe(i, amounts[i]);
        }
        batch.setRowCount(customerIds.length);
        return batch;
    }

    @Test
    void lateralJoin_topTwoOrdersPerCustomer_againstRealMinioBackedTables_combinesAcrossFiles() throws Exception {
        String customersUri = buildCustomers();
        String ordersUri = buildOrders();
        TableCatalog.atDefaultLocation().register("customers", customersUri);
        TableCatalog.atDefaultLocation().register("orders", ordersUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 2) o "
                        + "ORDER BY c.name, o.amount DESC"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("c.name | o.amount"), output);
        assertTrue(output.contains("Alice | 50"), output);
        assertTrue(output.contains("Alice | 30"), output);
        assertFalse(output.contains("Alice | 10"), "LIMIT 2 must drop Alice's 3rd-highest order, combined from two real MinIO files: " + output);
        assertTrue(output.contains("Bob | 100"), output);
        assertTrue(output.contains("Bob | 5"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }
}
