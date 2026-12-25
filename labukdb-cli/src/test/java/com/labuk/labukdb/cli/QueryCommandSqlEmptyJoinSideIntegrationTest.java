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
 * Bug table #4: a join step whose own table has zero surviving files used
 * to print "0 row(s)" unconditionally for the whole query, regardless of
 * join type. Wrong for {@code ANTI}/{@code NOT_IN} (an empty subquery for
 * {@code NOT EXISTS}/{@code NOT IN} must vacuously keep every base row,
 * not drop them all -- the originally-reported case) and wrong for
 * {@code LEFT}/{@code RIGHT}/{@code FULL} (silently returning 0 rows
 * instead of either a correct answer or a clear rejection). See {@link
 * QueryCommand#handleEmptyRightSide}'s own javadoc for the full reasoning
 * per join type.
 */
class QueryCommandSqlEmptyJoinSideIntegrationTest {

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

    /** orders: customer_id(long), service(string). 3 rows, customer_id 1,2,999. */
    private void buildOrders(Path tableRoot) throws Exception {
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
            long[] ids = {1, 2, 999};
            String[] services = {"auth-svc", "payments-svc", "orphan-svc"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), region(string). Created, but never committed to -- zero data files. */
    private void buildEmptyCustomers(Path tableRoot) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, region));
        new TableCreator().createTable(TableLocation.forLocal(tableRoot), schema, List.of(), null);
    }

    /** customers: id(long), region(string). id 1,2 -- matches orders' customer_id 1,2, not 999. */
    private void buildCustomers(Path tableRoot) throws Exception {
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
            long[] ids = {1, 2};
            String[] regions = {"us-east", "eu-west"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** flags: customer_id(long). Created, but never committed to -- zero data files. */
    private void buildEmptyFlags(Path tableRoot) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId));
        new TableCreator().createTable(TableLocation.forLocal(tableRoot), schema, List.of(), null);
    }

    private void registerOrdersAndEmptyCustomers(Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot);
        buildEmptyCustomers(customersRoot);
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());
    }

    @Test
    void notExistsAgainstEmptyTable_keepsEveryBaseRow_previouslyWronglyZero(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service FROM orders a WHERE NOT EXISTS "
                        + "(SELECT 1 FROM customers b WHERE b.id = a.customer_id)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("auth-svc"), output);
        assertTrue(output.contains("payments-svc"), output);
        assertTrue(output.contains("orphan-svc"), output);
        assertTrue(output.contains("3 row(s)"), "an empty subquery means NOT EXISTS is vacuously true for every row: " + output);
    }

    @Test
    void notInAgainstEmptyTable_keepsEveryBaseRow_previouslyWronglyZero(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service FROM orders a WHERE a.customer_id NOT IN (SELECT b.id FROM customers b)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("auth-svc"), output);
        assertTrue(output.contains("payments-svc"), output);
        assertTrue(output.contains("orphan-svc"), output);
        assertTrue(output.contains("3 row(s)"), "an empty subquery means NOT IN is vacuously true for every row: " + output);
    }

    @Test
    void existsAgainstEmptyTable_stillReturnsZeroRows(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service FROM orders a WHERE EXISTS "
                        + "(SELECT 1 FROM customers b WHERE b.id = a.customer_id)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("0 row(s)"), "EXISTS against an empty table can never match: " + output);
    }

    @Test
    void inSubqueryAgainstEmptyTable_stillReturnsZeroRows(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service FROM orders a WHERE a.customer_id IN (SELECT b.id FROM customers b)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("0 row(s)"), "IN an empty set can never match: " + output);
    }

    @Test
    void innerJoinAgainstEmptyRightTable_stillReturnsZeroRows(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a JOIN customers b ON a.customer_id = b.id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("0 row(s)"), "INNER JOIN against an empty table can never match: " + output);
    }

    @Test
    void leftJoinAgainstEmptyRightTable_rejectedWithClearError(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a LEFT JOIN customers b ON a.customer_id = b.id"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
    }

    @Test
    void rightJoinAgainstEmptyRightTable_rejectedWithClearError(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a RIGHT JOIN customers b ON a.customer_id = b.id"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
    }

    @Test
    void fullJoinAgainstEmptyRightTable_rejectedWithClearError(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a FULL JOIN customers b ON a.customer_id = b.id"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
    }

    @Test
    void innerJoinWithEmptyBaseTable_stillReturnsZeroRows(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.region, b.service FROM customers a JOIN orders b ON a.id = b.customer_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("0 row(s)"), "an empty base table can never produce a matching row for INNER: " + output);
    }

    @Test
    void rightJoinWithEmptyBaseTable_rejectedWithClearError(@TempDir Path root) throws Exception {
        registerOrdersAndEmptyCustomers(root);

        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.region, b.service FROM customers a RIGHT JOIN orders b ON a.id = b.customer_id"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
    }

    /**
     * Multi-step chain: step 0 is a real {@code INNER JOIN} (drops
     * orders' orphan row, customer_id 999), step 1 is the decorrelated
     * {@code NOT EXISTS} against an empty table -- by step 1,
     * {@code current}'s columns are already alias-qualified from step
     * 0's real {@code HashJoinOperator} call, so the empty-side skip
     * must NOT re-qualify them again (double-prefixing would break the
     * final projection on both {@code a.service} and {@code b.region}).
     */
    @Test
    void notExistsAgainstEmptyTable_afterARealEarlierJoin_keepsBothSidesColumns(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        Path flagsRoot = root.resolve("flags");
        buildOrders(ordersRoot);
        buildCustomers(customersRoot);
        buildEmptyFlags(flagsRoot);
        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("flags", flagsRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a JOIN customers b ON a.customer_id = b.id "
                        + "WHERE NOT EXISTS (SELECT 1 FROM flags c WHERE c.customer_id = a.customer_id)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("auth-svc"), output);
        assertTrue(output.contains("us-east"), output);
        assertTrue(output.contains("payments-svc"), output);
        assertTrue(output.contains("eu-west"), output);
        assertFalse(output.contains("orphan-svc"), "customer_id=999 has no matching customer -- the earlier INNER JOIN must still drop it: " + output);
        assertTrue(output.contains("2 row(s)"), output);
    }
}
