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
 * Bug table #3: {@code HAVING} after a join (and, as reproduced while
 * fixing it, the plain single-table path too) was silently ignored --
 * zero references to {@code getHaving()} anywhere in the translator.
 * These tests prove the fix through {@code --sql} end to end, against
 * real committed Delta tables, including the filter-before-ORDER-BY/
 * LIMIT ordering (standard SQL order), resolving a HAVING condition
 * against the aggregate's own output alias directly, and the
 * translation-time rejections for shapes HAVING isn't wired up for
 * (an aggregate not already in SELECT, a UNION branch, a derived
 * table's outer query).
 */
class QueryCommandSqlHavingIntegrationTest {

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

    /** sales: region(string), amount(long). */
    private void buildSales(Path tableRoot, String[] regions, long[] amounts) throws Exception {
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(region, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < regions.length; i++) {
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(regions.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** orders2: customer_id(long), amount(long) -- joined against customers on customer_id = id. */
    private void buildOrderAmounts(Path tableRoot, long[] customerIds, long[] amounts) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(customerId, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                amountVector.setSafe(i, amounts[i]);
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
    void singleTable_having_filtersGroupsByAggregate(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"east", "east", "west", "west", "west"},
                new long[] {50, 60, 10, 20, 30});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM sales GROUP BY region HAVING SUM(amount) > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void singleTable_having_referencingAggregateAlias(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"east", "east", "west", "west", "west"},
                new long[] {50, 60, 10, 20, 30});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM sales GROUP BY region HAVING total > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void singleTable_having_filtersBeforeOrderByAndLimit_notAfter(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        // north sums to 2000 (the overall highest), but HAVING excludes it
        // (< 500). If HAVING had no effect (the bug), ORDER BY total DESC
        // LIMIT 1 would wrongly return "north" instead of "south" (the
        // highest among the groups HAVING actually lets through).
        buildSales(salesRoot, new String[] {"north", "north", "south", "south", "east", "east"},
                new long[] {1000, 1000, 50, 60, 40, 45});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM sales GROUP BY region "
                        + "HAVING SUM(amount) < 500 ORDER BY total DESC LIMIT 1"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("south"), output);
        assertFalse(output.contains("north"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void join_having_filtersAggregatedGroups_andDoesNotThrow(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders2");
        Path customersRoot = root.resolve("customers");
        buildOrderAmounts(ordersRoot, new long[] {1, 1, 2}, new long[] {70, 80, 20});
        buildCustomers(customersRoot, new long[] {1, 2}, new String[] {"east", "west"});

        TableCatalog.atDefaultLocation().register("orders2", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT b.region, SUM(a.amount) AS total FROM orders2 a JOIN customers b ON a.customer_id = b.id "
                        + "GROUP BY b.region HAVING SUM(a.amount) > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void join_having_referencingAggregateAlias_doesNotThrow(@TempDir Path root) throws Exception {
        Path ordersRoot = root.resolve("orders2");
        Path customersRoot = root.resolve("customers");
        buildOrderAmounts(ordersRoot, new long[] {1, 1, 2}, new long[] {70, 80, 20});
        buildCustomers(customersRoot, new long[] {1, 2}, new String[] {"east", "west"});

        TableCatalog.atDefaultLocation().register("orders2", ordersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT b.region, SUM(a.amount) AS total FROM orders2 a JOIN customers b ON a.customer_id = b.id "
                        + "GROUP BY b.region HAVING total > 100"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("east"), output);
        assertFalse(output.contains("west"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }

    @Test
    void having_referencingAggregateNotInSelect_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"east"}, new long[] {50});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT region FROM sales GROUP BY region HAVING COUNT(amount) > 1"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void unionBranchWithHaving_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"east"}, new long[] {50});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM sales GROUP BY region HAVING SUM(amount) > 10 "
                        + "UNION SELECT region, SUM(amount) AS total FROM sales GROUP BY region"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }

    @Test
    void derivedTableOuterQueryWithHaving_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"east"}, new long[] {50});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT region, SUM(amount) AS total FROM (SELECT region, amount FROM sales) AS sub "
                        + "GROUP BY region HAVING SUM(amount) > 10"}));
        assertTrue(thrown.getMessage().contains("not supported yet"), thrown.getMessage());
    }
}
