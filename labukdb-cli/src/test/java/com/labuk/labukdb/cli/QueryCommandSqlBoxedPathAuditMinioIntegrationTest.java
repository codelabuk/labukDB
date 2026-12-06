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
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #40 (boxed-path audit) live-MinIO pass: the new
 * composite long-encodable fast paths in {@code AggregateOperator} and
 * {@code HashJoinOperator} are already covered directly at the operator
 * level ({@code AggregateOperatorTest}/{@code HashJoinOperatorTest}).
 * This exercises the same fast paths end to end through the real {@code
 * --sql} translation path, against Arrow batches decoded from real
 * Parquet files on a live MinIO cluster -- not just hand-built in-memory
 * vectors -- same opt-in {@code MINIO_*} env-var gate as every other
 * MinIO integration test in this project. The single-VARCHAR-partition
 * window-function fast path (Phase B) is already exercised the same way
 * by {@link QueryCommandSqlWindowFunctionMinioIntegrationTest}, which
 * this change leaves passing unchanged.
 */
class QueryCommandSqlBoxedPathAuditMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO boxed-path-audit test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO boxed-path-audit test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO boxed-path-audit test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-boxed-path-audit-minio-test/" + UUID.randomUUID();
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

    /** sales (Delta, remote): region_id(long), tier_id(long), amount(long) -- an all-long-encodable composite GROUP BY key. */
    private static final Schema SALES_SCHEMA = new Schema(List.of(
            new Field("region_id", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("tier_id", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private void appendSales(String uri, boolean createFirst, long[] regions, long[] tiers, long[] amounts) throws Exception {
        TableLocation location = TableLocation.forRemote(uri, conf);
        if (createFirst) {
            new TableCreator().createTable(location, SALES_SCHEMA, List.of(), null);
        }
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(SALES_SCHEMA, allocator)) {
            batch.allocateNew();
            BigIntVector regionVector = (BigIntVector) batch.getVector("region_id");
            BigIntVector tierVector = (BigIntVector) batch.getVector("tier_id");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < regions.length; i++) {
                regionVector.setSafe(i, regions[i]);
                tierVector.setSafe(i, tiers[i]);
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(regions.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioBackedDeltaTable_groupByTwoLongColumns_usesCompositeFastPathAndComputesCorrectSums() throws Exception {
        String salesUri = testRootUri + "/sales";
        // Two separate appendBatch calls -- two separate files, proving the
        // composite fast path groups correctly across files, not just
        // within one file's own batch.
        appendSales(salesUri, true, new long[] {1, 1, 2}, new long[] {1, 2, 1}, new long[] {10, 100, 1000});
        appendSales(salesUri, false, new long[] {1}, new long[] {1}, new long[] {20});
        TableCatalog.atDefaultLocation().register("sales", salesUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT region_id, tier_id, SUM(amount) AS total FROM sales GROUP BY region_id, tier_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("region_id | tier_id | total"), output);
        assertTrue(output.contains("1 | 1 | 30.0"), output); // 10+20
        assertTrue(output.contains("1 | 2 | 100.0"), output);
        assertTrue(output.contains("2 | 1 | 1000.0"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    /** orders/accounts (Delta, remote): both keyed by (customer_id long, account_id long) -- an all-long-encodable composite join key. */
    private void buildOrders(String uri) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field accountId = new Field("account_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, accountId, amount));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector customerVector = (BigIntVector) batch.getVector("customer_id");
            BigIntVector accountVector = (BigIntVector) batch.getVector("account_id");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            long[] customers = {1, 1};
            long[] accounts = {10, 20}; // same customer, different account -- must only match accounts' (1,10)
            long[] amounts = {500, 600};
            for (int i = 0; i < customers.length; i++) {
                customerVector.setSafe(i, customers[i]);
                accountVector.setSafe(i, accounts[i]);
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(customers.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    private void buildAccounts(String uri) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field accountId = new Field("account_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field label = new Field("label", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, accountId, label));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector customerVector = (BigIntVector) batch.getVector("customer_id");
            BigIntVector accountVector = (BigIntVector) batch.getVector("account_id");
            BigIntVector labelVector = (BigIntVector) batch.getVector("label");
            customerVector.setSafe(0, 1L);
            accountVector.setSafe(0, 10L);
            labelVector.setSafe(0, 999L);
            batch.setRowCount(1);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioBackedDeltaTables_joinOnTwoLongColumns_usesCompositeFastPathAndMatchesCorrectly() throws Exception {
        String ordersUri = testRootUri + "/orders";
        String accountsUri = testRootUri + "/accounts";
        buildOrders(ordersUri);
        buildAccounts(accountsUri);
        TableCatalog.atDefaultLocation().register("orders", ordersUri);
        TableCatalog.atDefaultLocation().register("accounts", accountsUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.amount, b.label FROM orders a JOIN accounts b "
                        + "ON a.customer_id = b.customer_id AND a.account_id = b.account_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.amount | b.label"), output);
        assertTrue(output.contains("500 | 999"), output);
        assertTrue(output.contains("1 row(s)"), "only (customer_id=1, account_id=10) must match on both key columns: " + output);
    }
}
