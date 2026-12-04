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
 * SQL engine: a derived table in {@code FROM} (<code>FROM (SELECT ...) AS
 * alias</code>) through {@code --sql}, end to end. The inner query is
 * translated/resolved via the exact same single-query machinery a UNION
 * branch already gets (see {@code SqlQueryTranslator}/{@code
 * QueryCommand}'s own javadoc) -- these tests prove the outer query's own
 * WHERE/GROUP BY/ORDER BY/LIMIT genuinely applies on top of the already
 * materialized inner result, and that the inner query can itself be a join.
 */
class QueryCommandSqlDerivedTableIntegrationTest {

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

    /** service(string), amount(long) -- a plain two-column Delta table. */
    private void buildTable(Path tableRoot, String[] services, long[] amounts) throws Exception {
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(service, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < services.length; i++) {
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(services.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void outerWhere_filtersTheAlreadyMaterializedInnerResult(@TempDir Path root) throws Exception {
        Path tableRoot = root.resolve("logs");
        buildTable(tableRoot, new String[] {"auth-svc", "payments-svc", "gateway-svc"}, new long[] {1, 50, 100});

        TableCatalog.atDefaultLocation().register("logs", tableRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service FROM (SELECT service, amount FROM logs WHERE amount > 0) AS sub WHERE amount >= 50"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("payments-svc"), output);
        assertTrue(output.contains("gateway-svc"), output);
        assertFalse(output.contains("auth-svc"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void outerGroupByAndAggregate_onTheDerivedTable(@TempDir Path root) throws Exception {
        Path tableRoot = root.resolve("logs");
        buildTable(tableRoot, new String[] {"ERROR", "ERROR", "INFO"}, new long[] {1, 2, 100});

        TableCatalog.atDefaultLocation().register("logs", tableRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, COUNT(amount) AS cnt FROM (SELECT service, amount FROM logs) AS sub GROUP BY service"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("ERROR | 2"), output);
        assertTrue(output.contains("INFO | 1"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void outerOrderByAndLimit_onTheDerivedTable(@TempDir Path root) throws Exception {
        Path tableRoot = root.resolve("logs");
        buildTable(tableRoot, new String[] {"a", "b", "c"}, new long[] {30, 10, 20});

        TableCatalog.atDefaultLocation().register("logs", tableRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount FROM (SELECT service, amount FROM logs) AS sub ORDER BY amount ASC LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.indexOf("b | 10") < output.indexOf("c | 20"), output);
        assertFalse(output.contains("a | 30"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    /**
     * The inner query's own SELECT item is an aggregate, not a plain
     * column, deliberately -- a join's plain-column output names are
     * always alias-qualified (e.g. {@code "b.region"}, matching how a
     * top-level join already prints; {@code AS} on a plain column is
     * ignored for a join SELECT item, a pre-existing limitation unrelated
     * to derived tables), whereas a join's aggregate output name is
     * already a clean, unqualified alias ({@code toJoinAggregateSpec}
     * honors it) -- exactly the shape the outer query needs to be able
     * to reference it by a plain name at all.
     */
    @Test
    void innerQueryIsItselfAJoinWithAggregate_resolvesCorrectly(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");

        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema ordersSchema = new Schema(List.of(customerId, service));
        TableLocation ordersLocation = TableLocation.forLocal(ordersRoot);
        new TableCreator().createTable(ordersLocation, ordersSchema, List.of(), null);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(ordersSchema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            idVector.setSafe(0, 1L);
            idVector.setSafe(1, 1L);
            serviceVector.setSafe(0, "auth-svc".getBytes(StandardCharsets.UTF_8));
            serviceVector.setSafe(1, "gateway-svc".getBytes(StandardCharsets.UTF_8));
            batch.setRowCount(2);
            CommitWriter.forLocation(ordersLocation).appendBatch(batch, Map.of());
        }

        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema customersSchema = new Schema(List.of(id, region));
        TableLocation customersLocation = TableLocation.forLocal(customersRoot);
        new TableCreator().createTable(customersLocation, customersSchema, List.of(), null);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(customersSchema, allocator)) {
            batch.allocateNew();
            ((BigIntVector) batch.getVector("id")).setSafe(0, 1L);
            ((VarCharVector) batch.getVector("region")).setSafe(0, "us-east".getBytes(StandardCharsets.UTF_8));
            batch.setRowCount(1);
            CommitWriter.forLocation(customersLocation).appendBatch(batch, Map.of());
        }

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT cnt FROM (SELECT COUNT(a.service) AS cnt FROM orders a "
                        + "JOIN customers b ON a.customer_id = b.id) AS sub WHERE cnt > 0"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void noMatchingRows_printsZeroRowsWithNoHeader(@TempDir Path root) throws Exception {
        Path tableRoot = root.resolve("logs");
        buildTable(tableRoot, new String[] {"auth-svc"}, new long[] {1});

        TableCatalog.atDefaultLocation().register("logs", tableRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service FROM (SELECT service FROM logs WHERE amount > 100) AS sub"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertEquals("0 row(s)", output.trim(), output);
    }
}
