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
 * SQL engine, computed SELECT expressions increment 1: a computed
 * arithmetic expression ({@code a + b AS x}) through {@code --sql}, end to
 * end, against real committed Delta tables. {@link
 * com.labuk.labukdb.core.execution.ComputedColumnOperatorTest} (in {@code
 * labukdb-core}) already proves the evaluation mechanics (null
 * propagation, division by zero) in isolation -- these tests prove the
 * translator + column-pruning + CLI wiring on top of it, including the
 * deliberately narrower execution scope (UNION branch / derived table)
 * named in {@code SqlQuery.computedColumns}'s own javadoc.
 */
class QueryCommandSqlComputedColumnIntegrationTest {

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

    /** orders: customer_id(long), service(string), amount(long), tax(long). */
    private void buildOrders(Path tableRoot, long[] customerIds, String[] services, long[] amounts, long[] taxes) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field tax = new Field("tax", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, service, amount, tax));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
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
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), region(string), tax(long). */
    private void buildCustomers(Path tableRoot, long[] ids, String[] regions, long[] taxes) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field tax = new Field("tax", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(id, region, tax));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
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
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void singleTable_computedColumn_evenWhenOperandsAreNotInThePlainSelectList(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1, 2}, new String[] {"svc-a", "svc-b"}, new long[] {100, 200}, new long[] {10, 20});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        // Neither "amount" nor "tax" is in the plain SELECT list -- proves
        // PushProjectIntoScan's widened pruning actually decodes them.
        QueryCommand.run(new String[] {"--sql", "SELECT service, amount + tax AS total FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("service | total"), output);
        assertTrue(output.contains("svc-a | 110.0") || output.contains("svc-a | 110"), output);
        assertTrue(output.contains("svc-b | 220.0") || output.contains("svc-b | 220"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void singleTable_computedColumn_combinedWithWhereOnAPlainColumn(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1, 2}, new String[] {"svc-a", "svc-b"}, new long[] {100, 200}, new long[] {10, 20});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT service, amount - tax AS net FROM orders WHERE amount > 150"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertFalse(output.contains("svc-a"), output);
        assertTrue(output.contains("svc-b"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void join_computedColumn_overColumnsFromBothSides(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {0});
        buildCustomers(customersRoot, new long[] {1}, new String[] {"us-east"}, new long[] {10});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, a.amount + b.tax AS total FROM orders a JOIN customers b ON a.customer_id = b.id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.service | total"), output);
        assertTrue(output.contains("svc-a | 110.0") || output.contains("svc-a | 110"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void divisionByZero_isARuntimeErrorNotInfinityOrNaN(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {0});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        assertThrows(ArithmeticException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount / tax AS ratio FROM orders"}));
    }

    @Test
    void unionBranchWithComputedColumn_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {10});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT amount + tax AS total FROM orders UNION SELECT amount + tax AS total FROM orders"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void derivedTableInnerQueryWithComputedColumn_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {10});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT x FROM (SELECT amount + tax AS x FROM orders) AS sub"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void derivedTableOuterQueryWithComputedColumn_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc-a"}, new long[] {100}, new long[] {10});
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT amount + 1 AS x FROM (SELECT amount FROM orders) AS sub"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }
}
