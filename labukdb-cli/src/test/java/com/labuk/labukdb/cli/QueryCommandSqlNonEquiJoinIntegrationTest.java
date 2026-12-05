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
 * SQL engine Phase 3, non-equi increment: {@code JOIN ... ON} with a
 * non-equi condition AND-combined alongside an equi key, through
 * {@code --sql}, end to end. {@link HashJoinOperatorTest} (in
 * {@code labukdb-core}) already proves the residual-filtering mechanics in
 * isolation (including the RIGHT-delegation swap/flip correctness) -- these
 * tests prove the translator + CLI wiring on top of it, against real
 * committed Delta tables.
 */
class QueryCommandSqlNonEquiJoinIntegrationTest {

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

    /** orders: customer_id(long), service(string), amount(long). */
    private void buildOrders(Path tableRoot, long[] customerIds, String[] services, long[] amounts) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, service, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(customerIds.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), region(string), threshold(long). */
    private void buildCustomers(Path tableRoot, long[] ids, String[] regions, long[] thresholds) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field threshold = new Field("threshold", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(id, region, threshold));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            BigIntVector thresholdVector = (BigIntVector) batch.getVector("threshold");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
                thresholdVector.setSafe(i, thresholds[i]);
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void innerJoin_equiKeyPlusNonEquiResidual_dropsThePairThatFailsTheResidual(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot, new long[] {1, 1}, new String[] {"big-svc", "small-svc"}, new long[] {100, 5});
        buildCustomers(customersRoot, new long[] {1}, new String[] {"us-east"}, new long[] {50});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id AND a.amount > b.threshold"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("big-svc | us-east"), output);
        assertFalse(output.contains("small-svc"), "amount=5 fails amount > threshold=50 -- must be dropped: " + output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void leftJoin_residualFailsForEveryCandidate_rowStillPreservedWithRightColumnsNull(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"small-svc"}, new long[] {5});
        buildCustomers(customersRoot, new long[] {1}, new String[] {"us-east"}, new long[] {50});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, b.region FROM orders a LEFT JOIN customers b "
                        + "ON a.customer_id = b.id AND a.amount > b.threshold"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("small-svc"), output);
        assertFalse(output.contains("us-east"), "the equi key matched, but the residual failed -- LEFT JOIN must null-pad, not drop: " + output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void purelyNonEquiOnClause_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrders(ordersRoot, new long[] {1}, new String[] {"svc"}, new long[] {5});
        buildCustomers(customersRoot, new long[] {1}, new String[] {"us-east"}, new long[] {50});

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.service FROM orders a JOIN customers b ON a.amount > b.threshold"}));
        assertTrue(thrown.getMessage().contains("equality"), thrown.getMessage());
    }
}
