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
 * {@code LATERAL} joins (status-table #50) through {@code --sql}, end to
 * end -- the classic "top N per group" use case (a lateral subquery's own
 * {@code ORDER BY ... LIMIT n}), which is exactly the shape a flat {@code
 * HashJoinOperator} equi-join cannot express (see {@code
 * SqlQuery.LateralJoin}'s own javadoc).
 *
 * Fixture: {@code customers} (id, name, region) -- Alice/us, Bob/eu,
 * Carol/us (Carol has zero orders, for the {@code LEFT JOIN LATERAL}
 * case). {@code orders} (customer_id, service, amount) -- Alice: A/50,
 * B/30, C/10; Bob: D/100, E/5.
 */
class QueryCommandSqlLateralJoinIntegrationTest {

    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void setUp(@TempDir Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));

        Path customersRoot = fakeHome.resolve("customers-table");
        Path ordersRoot = fakeHome.resolve("orders-table");
        buildCustomers(customersRoot);
        buildOrders(ordersRoot);
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toUri().toString());
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toUri().toString());
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
    }

    private void buildCustomers(Path tableRoot) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field name = new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, name, region));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("name");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            long[] ids = {1, 2, 3};
            String[] names = {"Alice", "Bob", "Carol"};
            String[] regions = {"us", "eu", "us"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    private void buildOrders(Path tableRoot) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, service, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector customerIdVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            long[] customerIds = {1, 1, 1, 2, 2};
            String[] services = {"A", "B", "C", "D", "E"};
            long[] amounts = {50, 30, 10, 100, 5};
            for (int i = 0; i < customerIds.length; i++) {
                customerIdVector.setSafe(i, customerIds[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(customerIds.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void commaStyleLateral_topTwoOrdersPerCustomer_dropsCustomersWithZeroMatches() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.service, o.amount FROM customers c, LATERAL "
                        + "(SELECT service, amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 2) o "
                        + "ORDER BY c.name, o.amount DESC"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("c.name | o.service | o.amount"), output);
        assertTrue(output.contains("Alice | A | 50"), output);
        assertTrue(output.contains("Alice | B | 30"), output);
        assertFalse(output.contains("Alice | C | 10"), "LIMIT 2 inside the lateral subquery must drop the 3rd-highest order: " + output);
        assertTrue(output.contains("Bob | D | 100"), output);
        assertTrue(output.contains("Bob | E | 5"), output);
        assertFalse(output.contains("Carol"), "Carol has zero orders -- comma-style LATERAL must drop her entirely: " + output);
        assertTrue(output.contains("4 row(s)"), output);
    }

    @Test
    void crossJoinLateral_sameShapeAsCommaForm() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.amount FROM customers c CROSS JOIN LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 1) o"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("Alice | 50"), output);
        assertTrue(output.contains("Bob | 100"), output);
        assertFalse(output.contains("Carol"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void leftJoinLateral_preservesCustomerWithZeroMatches_nullPadded() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.service, o.amount FROM customers c LEFT JOIN LATERAL "
                        + "(SELECT service, amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 1) o ON true "
                        + "ORDER BY c.name"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("Alice | A | 50"), output);
        assertTrue(output.contains("Bob | D | 100"), output);
        assertTrue(output.contains("Carol | NULL | NULL"), "LEFT JOIN LATERAL must still emit Carol's row, inner columns NULL-widened: " + output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    @Test
    void lateralSubqueryOwnFilter_appliesInsideSubquery() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.service, o.amount FROM customers c, LATERAL "
                        + "(SELECT service, amount FROM orders o WHERE o.customer_id = c.id AND o.amount > 20 "
                        + "ORDER BY amount DESC) o ORDER BY c.name, o.amount DESC"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("Alice | A | 50"), output);
        assertTrue(output.contains("Alice | B | 30"), output);
        assertFalse(output.contains("Alice | C | 10"), "amount > 20 must exclude Alice's 10-amount order: " + output);
        assertTrue(output.contains("Bob | D | 100"), output);
        assertFalse(output.contains("Bob | E | 5"), "amount > 20 must exclude Bob's 5-amount order: " + output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    @Test
    void outerWhereFiltersBeforeLateralExpansion() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 1) o "
                        + "WHERE c.region = 'us'"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("Alice | 50"), output);
        assertFalse(output.contains("Bob"), "c.region = 'us' must exclude Bob (eu) before the LATERAL subquery even runs: " + output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void outerOrderByAndLimit_appliedAfterFullLateralExpansion() throws Exception {
        QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.amount FROM customers c, LATERAL "
                        + "(SELECT amount FROM orders o WHERE o.customer_id = c.id ORDER BY amount DESC LIMIT 2) o "
                        + "ORDER BY o.amount DESC LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        List<String> dataLines = output.lines()
                .dropWhile(line -> !line.startsWith("---"))
                .skip(1)
                .takeWhile(line -> !line.isBlank())
                .toList();
        assertEquals(List.of("Bob | 100", "Alice | 50"), dataLines,
                "top 2 overall, across every customer's lateral-expanded rows: " + output);
        assertTrue(output.contains("2 row(s)"), output);
    }
}
