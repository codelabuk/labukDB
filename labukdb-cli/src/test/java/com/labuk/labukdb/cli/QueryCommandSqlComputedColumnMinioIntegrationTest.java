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
 * Closes the gap {@link QueryCommandSqlComputedColumnIntegrationTest} leaves
 * open: that test proves the computed-SELECT-expression wiring (translator
 * + widened column pruning + {@code ComputedColumnOperator}) against local
 * fixtures only. This is the first {@code --sql} computed-expression run
 * against a real MinIO cluster -- same opt-in {@code MINIO_*} env-var gate
 * as every other MinIO integration test in this project.
 */
class QueryCommandSqlComputedColumnMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO computed-column test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO computed-column test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO computed-column test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-computed-column-minio-test/" + UUID.randomUUID();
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

    /** orders (Delta, remote): customer_id(long), service(string), amount(long), tax(long). */
    private void buildOrders(String uri, long[] customerIds, String[] services, long[] amounts, long[] taxes) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field tax = new Field("tax", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, service, amount, tax));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            BigIntVector taxVector = (BigIntVector) batch.getVector("tax");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
                taxVector.setSafe(i, taxes[i]);
            }
            batch.setRowCount(customerIds.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    /** customers (Delta, remote): id(long), region(string), tax(long). */
    private void buildCustomers(String uri, long[] ids, String[] regions, long[] taxes) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field tax = new Field("tax", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(id, region, tax));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            BigIntVector taxVector = (BigIntVector) batch.getVector("tax");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
                taxVector.setSafe(i, taxes[i]);
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void singleTable_realMinioBackedDeltaTable_computedColumnEvenWhenOperandsAreNotInThePlainSelectList() throws Exception {
        String ordersUri = testRootUri + "/orders";
        buildOrders(ordersUri, new long[] {1, 2}, new String[] {"svc-a", "svc-b"}, new long[] {100, 200}, new long[] {10, 20});
        TableCatalog.atDefaultLocation().register("orders", ordersUri);

        QueryCommand.run(new String[] {"--sql", "SELECT service, amount + tax AS total FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("service | total"), output);
        assertTrue(output.contains("svc-a | 110.0"), output);
        assertTrue(output.contains("svc-b | 220.0"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void join_realMinioBackedDeltaTables_computedColumnOverColumnsFromBothSides() throws Exception {
        String ordersUri = testRootUri + "/orders";
        String customersUri = testRootUri + "/customers";
        buildOrders(ordersUri, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {0});
        buildCustomers(customersUri, new long[] {1}, new String[] {"us-east"}, new long[] {10});

        TableCatalog.atDefaultLocation().register("orders", ordersUri);
        TableCatalog.atDefaultLocation().register("customers", customersUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, a.amount + b.tax AS total FROM orders a JOIN customers b ON a.customer_id = b.id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.service | total"), output);
        assertTrue(output.contains("svc-a | 110.0"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }
}
