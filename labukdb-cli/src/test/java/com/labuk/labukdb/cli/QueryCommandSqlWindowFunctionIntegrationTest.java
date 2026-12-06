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
 * Window functions increment 1: {@code ROW_NUMBER}/{@code RANK}/{@code
 * DENSE_RANK} and aggregate-window functions through {@code --sql}, end to
 * end, against a real committed Delta table. {@link
 * com.labuk.labukdb.core.execution.WindowFunctionOperatorTest} (in {@code
 * labukdb-core}) already proves the ranking/accumulation mechanics in
 * isolation -- these tests prove the translator + CLI wiring on top,
 * including the critical execution-order fix (outer {@code ORDER BY}/
 * {@code LIMIT} applied strictly after the window operator, not before --
 * see {@code QueryCommand.runSql}'s own comment) and the named out-of-scope
 * rejections (join, {@code GROUP BY}, computed columns, explicit frame).
 */
class QueryCommandSqlWindowFunctionIntegrationTest {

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

    /** sales: service(string), amount(long). */
    private void buildSales(Path tableRoot, String[] services, long[] amounts) throws Exception {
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

    /** regions: service(string), region(string). */
    private void buildRegions(Path tableRoot, String[] services, String[] regions) throws Exception {
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(service, region));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            VarCharVector regionVector = (VarCharVector) batch.getVector("region");
            for (int i = 0; i < services.length; i++) {
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                regionVector.setSafe(i, regions[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(services.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void rowNumber_partitionedByService_orderedByAmountDescending(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a", "a", "b", "b"}, new long[] {100, 300, 50, 150});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount, ROW_NUMBER() OVER (PARTITION BY service ORDER BY amount DESC) AS rn FROM sales"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("service | amount | rn"), output);
        assertTrue(output.contains("a | 300 | 1"), output);
        assertTrue(output.contains("a | 100 | 2"), output);
        assertTrue(output.contains("b | 150 | 1"), output);
        assertTrue(output.contains("b | 50 | 2"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }

    @Test
    void aggregateWindow_sumOverPartition_wholePartitionValueOnEveryRow(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a", "a", "b", "b"}, new long[] {100, 300, 50, 150});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount, SUM(amount) OVER (PARTITION BY service) AS total FROM sales"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a | 100 | 400.0") || output.contains("a | 100 | 400"), output);
        assertTrue(output.contains("a | 300 | 400.0") || output.contains("a | 300 | 400"), output);
        assertTrue(output.contains("b | 50 | 200.0") || output.contains("b | 50 | 200"), output);
        assertTrue(output.contains("b | 150 | 200.0") || output.contains("b | 150 | 200"), output);
    }

    @Test
    void orderByWindowAliasPlusLimit_appliesAfterWindowFunctionComputesOverTheFullSet(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a", "a", "b", "b"}, new long[] {100, 300, 50, 150});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        // If LIMIT/ORDER BY were (wrongly) applied before the window
        // operator ran, rn would be computed over a truncated, already-
        // reordered row set instead of the full matching set -- this proves
        // the real execution order instead.
        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount, ROW_NUMBER() OVER (PARTITION BY service ORDER BY amount DESC) AS rn "
                        + "FROM sales ORDER BY rn LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("a | 300 | 1"), output);
        assertTrue(output.contains("b | 150 | 1"), output);
        assertFalse(output.contains("| 2\n") || output.contains("| 2\r"), output);
    }

    @Test
    void windowFunctionCombinedWithJoin_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        Path regionsRoot = root.resolve("regions");
        buildSales(salesRoot, new String[] {"a"}, new long[] {100});
        buildRegions(regionsRoot, new String[] {"a"}, new String[] {"us-east"});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("regions", regionsRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT a.service, RANK() OVER (ORDER BY a.amount) AS r FROM sales a JOIN regions b ON a.service = b.service"}));
        assertTrue(thrown.getMessage().contains("JOIN"), thrown.getMessage());
    }

    @Test
    void windowFunctionCombinedWithGroupBy_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a"}, new long[] {100});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT service, RANK() OVER (ORDER BY amount) AS r FROM sales GROUP BY service"}));
        assertTrue(thrown.getMessage().contains("GROUP BY"), thrown.getMessage());
    }

    @Test
    void windowFunctionCombinedWithComputedColumn_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a"}, new long[] {100});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT amount + 1 AS x, RANK() OVER (ORDER BY amount) AS r FROM sales"}));
        assertTrue(thrown.getMessage().contains("computed"), thrown.getMessage());
    }

    @Test
    void windowFunctionWithExplicitFrameClause_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path salesRoot = root.resolve("sales");
        buildSales(salesRoot, new String[] {"a"}, new long[] {100});
        TableCatalog.atDefaultLocation().register("sales", salesRoot.toAbsolutePath().toString());

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT service, SUM(amount) OVER (ORDER BY amount ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total FROM sales"}));
        assertTrue(thrown.getMessage().contains("frame"), thrown.getMessage());
    }
}
