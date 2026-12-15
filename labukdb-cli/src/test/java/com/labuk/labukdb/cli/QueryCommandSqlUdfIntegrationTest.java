package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.execution.UdfRegistry;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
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
 * User-defined scalar functions (status-table #52) through {@code --sql},
 * end to end, against a real committed Delta table. {@code
 * UdfRegistryTest}/{@code ComputedColumnOperatorUdfTest}/{@code
 * SqlQueryTranslatorUdfTest} (in {@code labukdb-core}) already prove
 * registration, evaluation mechanics, and translation in isolation; this
 * proves the full wiring through the CLI, including composition with plain
 * computed-column arithmetic and a genuinely multi-argument UDF.
 */
class QueryCommandSqlUdfIntegrationTest {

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

        // A genuinely business-specific function -- not a common SQL
        // builtin -- to prove this is real runtime registration, not a
        // hardcoded engine function dressed up as a UDF.
        UdfRegistry.register("apply_discount", 2, args -> args[0] * (1 - args[1] / 100.0));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
        UdfRegistry.clear();
    }

    /** orders: amount(long), discount_pct(long). */
    private void buildOrders(Path tableRoot) throws Exception {
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field discountPct = new Field("discount_pct", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(amount, discountPct));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            BigIntVector discountVector = (BigIntVector) batch.getVector("discount_pct");
            long[] amounts = {100, 200, 50};
            long[] discounts = {10, 0, 20};
            for (int i = 0; i < amounts.length; i++) {
                amountVector.setSafe(i, amounts[i]);
                discountVector.setSafe(i, discounts[i]);
            }
            batch.setRowCount(amounts.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void multiArgumentUdf_appliesPerRow(@TempDir Path root) throws Exception {
        buildOrders(root);
        TableCatalog.atDefaultLocation().register("orders", root.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT apply_discount(amount, discount_pct) AS net FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("net"), output);
        assertTrue(output.contains("90.0"), output);
        assertTrue(output.contains("200.0"), output);
        assertTrue(output.contains("40.0"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    @Test
    void udfComposedWithArithmetic_evaluatesCorrectly(@TempDir Path root) throws Exception {
        buildOrders(root);
        TableCatalog.atDefaultLocation().register("orders", root.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT apply_discount(amount, discount_pct) + 5 AS net_plus_fee FROM orders"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("95.0"), output);
        assertTrue(output.contains("205.0"), output);
        assertTrue(output.contains("45.0"), output);
    }

    @Test
    void wrongArity_rejectedBeforeAnyFileIsRead(@TempDir Path root) throws Exception {
        buildOrders(root);
        TableCatalog.atDefaultLocation().register("orders", root.toAbsolutePath().toString());

        Exception e = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT apply_discount(amount) AS net FROM orders"}));
        assertTrue(e.getMessage().contains("expects 2 argument"), e.getMessage());
    }

    @Test
    void unregisteredFunctionName_rejectedWithClearError(@TempDir Path root) throws Exception {
        buildOrders(root);
        TableCatalog.atDefaultLocation().register("orders", root.toAbsolutePath().toString());

        Exception e = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT not_registered(amount, discount_pct) + 1 AS x FROM orders"}));
        assertTrue(e.getMessage().contains("Unknown function"), e.getMessage());
    }
}
