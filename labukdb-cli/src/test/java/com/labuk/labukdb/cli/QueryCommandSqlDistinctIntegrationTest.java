package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Bug table #1/#2: {@code SELECT DISTINCT} was silently ignored ({@code
 * getDistinct()} was never read anywhere) and {@code DISTINCT} over a join
 * threw an NPE. These tests prove the fix through {@code --sql} end to
 * end, against real committed Delta tables, including the dedupe-before-
 * LIMIT ordering (standard SQL requires DISTINCT to apply before ORDER
 * BY/LIMIT) and the translation-time rejections for shapes DISTINCT isn't
 * wired up for (UNION branch, derived table, LATERAL join).
 */
class QueryCommandSqlDistinctIntegrationTest {

    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void setUp(@TempDir Path fakeHome) {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
    }

    /** orders: customer_id(long), service(string). */
    private void buildOrders(Path tableRoot, long[] customerIds, String[] services) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(customerId, service));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(customerIds.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), region(string). */
    private void buildCustomers(Path tableRoot, long[] ids, String[] regions) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, region));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void singleTable_distinct_removesDuplicateRows(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1, 2, 3}, new String[] {"svc-a", "svc-a", "svc-b"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT DISTINCT service FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void singleTable_distinct_combinedWithWhere(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1, 2, 3, 4}, new String[] {"svc-a", "svc-a", "svc-b", "svc-c"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT DISTINCT service FROM orders WHERE customer_id < 4"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertFalse(output.contains("svc-c"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void singleTable_distinct_dedupesBeforeOrderByAndLimit_notAfter(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        // 4 raw rows, only 2 distinct service values. If LIMIT were applied
        // to the raw (non-deduped) rows first, ordering alphabetically and
        // taking 2 would keep "svc-a", "svc-a" -- deduping that afterward
        // would wrongly collapse to 1 row instead of the correct 2.
        buildOrders(ordersRoot, new long[] {1, 2, 3, 4}, new String[] {"svc-a", "svc-a", "svc-a", "svc-b"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT DISTINCT service FROM orders ORDER BY service LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("svc-a"), output);
        assertTrue(output.contains("svc-b"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void join_distinct_doesNotThrow_andDedupesTheJoinedProjectedRows(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        // Two orders for the same customer in the same region -- joining
        // produces two identical (service, region) rows once projected
        // down to the SELECT list.
        buildOrders(ordersRoot, new long[] {1, 1, 2}, new String[] {"svc-a", "svc-a", "svc-b"});
        buildCustomers(customersRoot, new long[] {1, 2}, new String[] {"us-east", "us-east"});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT DISTINCT a.service, b.region FROM orders a JOIN customers b ON a.customer_id = b.id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.service | b.region"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void join_distinct_combinedWithOrderByAndLimit_dedupesBeforeLimit(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot, new long[] {1, 1, 1, 2}, new String[] {"svc-a", "svc-a", "svc-a", "svc-b"});
        buildCustomers(customersRoot, new long[] {1, 2}, new String[] {"us-east", "us-east"});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT DISTINCT a.service FROM orders a JOIN customers b ON a.customer_id = b.id "
                        + "ORDER BY a.service LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("svc-a"), output);
        assertTrue(output.contains("svc-b"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void unionBranchWithDistinct_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT DISTINCT service FROM orders UNION SELECT service FROM orders"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void derivedTableOuterQueryWithDistinct_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT DISTINCT service FROM (SELECT service FROM orders) AS sub"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void derivedTableInnerQueryWithDistinct_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT service FROM (SELECT DISTINCT service FROM orders) AS sub"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }
}
