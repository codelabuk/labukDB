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
 * Closes the gap {@link QueryCommandSqlHavingIntegrationTest} leaves open:
 * that test proves the bug table #3 {@code HAVING} fix (translator +
 * {@code PredicateFilterOperator} wiring, in both the plain and join
 * execution paths) against local fixtures only. This is the first
 * {@code --sql ... HAVING} run against a real MinIO cluster -- same opt-in
 * {@code MINIO_*} env-var gate as every other MinIO integration test in
 * this project.
 */
class QueryCommandSqlHavingMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO HAVING test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO HAVING test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO HAVING test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-having-minio-test/" + UUID.randomUUID();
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

    /** sales (Delta, remote): region(string), amount(long). */
    private void buildSales(String uri, String[] regions, long[] amounts) throws Exception {
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(region, amount));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < regions.length; i++) {
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(regions.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    /** orders2 (Delta, remote): customer_id(long), amount(long). */
    private void buildOrderAmounts(String uri, long[] customerIds, long[] amounts) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, amount));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(customerIds.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    /** customers (Delta, remote): id(long), region(string). */
    private void buildCustomers(String uri, long[] ids, String[] regions) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, region));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void singleTable_realMinioBackedDeltaTable_havingFiltersGroupsByAggregate() throws Exception {
        String salesUri = testRootUri + "/sales";
        buildSales(salesUri, new String[] {"east", "east", "west", "west", "west"},
                new long[] {50, 60, 10, 20, 30});
        TableCatalog.atDefaultLocation().register("sales", salesUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM sales GROUP BY region HAVING SUM(amount) > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void join_realMinioBackedDeltaTables_havingFiltersAggregatedGroups_andDoesNotThrow() throws Exception {
        String ordersUri = testRootUri + "/orders2";
        String customersUri = testRootUri + "/customers";
        buildOrderAmounts(ordersUri, new long[] {1, 1, 2}, new long[] {70, 80, 20});
        buildCustomers(customersUri, new long[] {1, 2}, new String[] {"east", "west"});

        TableCatalog.atDefaultLocation().register("orders2", ordersUri);
        TableCatalog.atDefaultLocation().register("customers", customersUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT b.region, SUM(a.amount) AS total FROM orders2 a JOIN customers b ON a.customer_id = b.id "
                        + "GROUP BY b.region HAVING SUM(a.amount) > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }
}
