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
 * {@code GROUP BY GROUPING SETS/CUBE/ROLLUP} and {@code GROUPING}/{@code
 * GROUPING_ID} (status-table #49), end to end through {@code --sql}: real
 * parse -> logical plan -> {@code AggregateOperator.aggregateWithGroupingSets}
 * -> printed table. Unit-level coverage of the parser and the operator
 * already exists ({@code SqlQueryTranslatorGroupingSetsTest}, {@code
 * AggregateOperatorGroupingSetsTest}) -- this proves the real wiring
 * between them, matching this project's established pattern of also
 * proving every SQL feature through a real {@code QueryCommand.run} call.
 */
class QueryCommandSqlGroupingSetsIntegrationTest {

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

    /** logs: level(string), region(string), amount(long). ERROR/us=10, ERROR/eu=20, INFO/us=100, INFO/eu=200. */
    private void buildLogsFixture(Path tableRoot) throws Exception {
        Field level = new Field("level", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(level, region, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector levelVector = (VarCharVector) batch.getVector("level");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            String[] levels = {"ERROR", "ERROR", "INFO", "INFO"};
            String[] regions = {"us", "eu", "us", "eu"};
            long[] amounts = {10, 20, 100, 200};
            for (int i = 0; i < levels.length; i++) {
                levelVector.setSafe(i, levels[i].getBytes(StandardCharsets.UTF_8));
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(levels.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void cube_twoColumns_producesEveryCombinationAndTheGrandTotal(@TempDir Path root) throws Exception {
        buildLogsFixture(root);
        TableCatalog.atDefaultLocation().register("logs", root.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, region, SUM(amount) AS total FROM logs GROUP BY CUBE(level, region)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("level | region | total"), output);
        // (level, region): all four real combinations.
        assertTrue(output.contains("ERROR | us | 10.0"), output);
        assertTrue(output.contains("ERROR | eu | 20.0"), output);
        assertTrue(output.contains("INFO | us | 100.0"), output);
        assertTrue(output.contains("INFO | eu | 200.0"), output);
        // (level): region widened to NULL.
        assertTrue(output.contains("ERROR | NULL | 30.0"), "ERROR subtotal across both regions: " + output);
        assertTrue(output.contains("INFO | NULL | 300.0"), "INFO subtotal across both regions: " + output);
        // (region): level widened to NULL.
        assertTrue(output.contains("NULL | us | 110.0"), "us subtotal across both levels: " + output);
        assertTrue(output.contains("NULL | eu | 220.0"), "eu subtotal across both levels: " + output);
        // (): grand total, both widened to NULL.
        assertTrue(output.contains("NULL | NULL | 330.0"), "grand total across everything: " + output);
        assertTrue(output.contains("9 row(s)"), "4 combinations + 2 level subtotals + 2 region subtotals + 1 grand total: " + output);
    }

    @Test
    void rollup_twoColumns_producesHierarchicalSubtotalsOnly_noRegionOnlySubtotal(@TempDir Path root) throws Exception {
        buildLogsFixture(root);
        TableCatalog.atDefaultLocation().register("logs", root.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, region, SUM(amount) AS total FROM logs GROUP BY ROLLUP(level, region)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("ERROR | us | 10.0"), output);
        assertTrue(output.contains("ERROR | eu | 20.0"), output);
        assertTrue(output.contains("INFO | us | 100.0"), output);
        assertTrue(output.contains("INFO | eu | 200.0"), output);
        assertTrue(output.contains("ERROR | NULL | 30.0"), output);
        assertTrue(output.contains("INFO | NULL | 300.0"), output);
        assertTrue(output.contains("NULL | NULL | 330.0"), output);
        assertFalse(output.contains("NULL | us |"), "ROLLUP(level, region) has no region-only subtotal, unlike CUBE: " + output);
        assertFalse(output.contains("NULL | eu |"), output);
        assertTrue(output.contains("7 row(s)"), "4 combinations + 2 level subtotals + 1 grand total: " + output);
    }

    @Test
    void explicitGroupingSets_onlyTheNamedSetsAppear(@TempDir Path root) throws Exception {
        buildLogsFixture(root);
        TableCatalog.atDefaultLocation().register("logs", root.toAbsolutePath().toString());

        // Only "level" appears in any named grouping set here -- "region"
        // is never selectable, same "GROUP BY output is groupByColumns ++
        // aggregates, not whatever the SELECT list happens to list"
        // convention a plain GROUP BY already has (see LogicalPlanBuilder's
        // own javadoc) -- this just extends it to grouping sets' own union.
        QueryCommand.run(new String[] {"--sql",
                "SELECT level, SUM(amount) AS total FROM logs GROUP BY GROUPING SETS ((level), ())"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("level | total"), output);
        assertTrue(output.contains("ERROR | 30.0"), output);
        assertTrue(output.contains("INFO | 300.0"), output);
        assertTrue(output.contains("NULL | 330.0"), output);
        assertTrue(output.contains("3 row(s)"), "exactly the 2 named level values + 1 grand total, no per-region row: " + output);
    }

    @Test
    void groupingAndGroupingId_distinguishSuperAggregateRowsFromRealData(@TempDir Path root) throws Exception {
        buildLogsFixture(root);
        TableCatalog.atDefaultLocation().register("logs", root.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, region, SUM(amount) AS total, GROUPING(level) AS g_level, "
                        + "GROUPING(region) AS g_region, GROUPING_ID(level, region) AS gid FROM logs "
                        + "GROUP BY CUBE(level, region)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("level | region | total | g_level | g_region | gid"), output);
        // Real combination row: neither column summarized away.
        assertTrue(output.contains("ERROR | us | 10.0 | 0 | 0 | 0"), output);
        // (level) subtotal: region summarized away.
        assertTrue(output.contains("ERROR | NULL | 30.0 | 0 | 1 | 1"), output);
        // (region) subtotal: level summarized away.
        assertTrue(output.contains("NULL | us | 110.0 | 1 | 0 | 2"), output);
        // () grand total: both summarized away.
        assertTrue(output.contains("NULL | NULL | 330.0 | 1 | 1 | 3"), output);
    }

    /** orders: customer_id(long), service(string), amount(long). */
    private void buildOrdersFixture(Path tableRoot) throws Exception {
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
            long[] ids = {1, 1, 2};
            String[] services = {"auth-svc", "gateway-svc", "auth-svc"};
            long[] amounts = {10, 30, 20};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), region(string). id 1 -> us-east, id 2 -> eu-west. */
    private void buildCustomersFixture(Path tableRoot) throws Exception {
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

    /** SQL engine, GROUPING SETS/CUBE/ROLLUP increment: combined with a real JOIN, end to end. */
    @Test
    void innerJoin_withCube_widensBothQualifiedColumnsCorrectly(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders");
        Path customersRoot = root.resolve("customers");
        buildOrdersFixture(ordersRoot);
        buildCustomersFixture(customersRoot);

        TableCatalog.atDefaultLocation().register("orders", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT b.region, a.service, SUM(a.amount) AS total FROM orders a JOIN customers b "
                        + "ON a.customer_id = b.id GROUP BY CUBE(b.region, a.service)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("b.region | a.service | total"), output);
        // Real combinations.
        assertTrue(output.contains("us-east | auth-svc | 10.0"), output);
        assertTrue(output.contains("us-east | gateway-svc | 30.0"), output);
        assertTrue(output.contains("eu-west | auth-svc | 20.0"), output);
        // (b.region) subtotal: a.service widened to NULL.
        assertTrue(output.contains("us-east | NULL | 40.0"), output);
        assertTrue(output.contains("eu-west | NULL | 20.0"), output);
        // (a.service) subtotal: b.region widened to NULL.
        assertTrue(output.contains("NULL | auth-svc | 30.0"), output);
        assertTrue(output.contains("NULL | gateway-svc | 30.0"), output);
        // Grand total.
        assertTrue(output.contains("NULL | NULL | 60.0"), output);
        assertTrue(output.contains("8 row(s)"), "3 combinations + 2 region subtotals + 2 service subtotals + 1 grand total: " + output);
    }
}
