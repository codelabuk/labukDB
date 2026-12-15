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
 * Status-table item #54: cost-based join order, end to end through {@code
 * --sql}. {@link com.labuk.labukdb.core.logical.JoinOrderPlannerTest} (in
 * {@code labukdb-core}) already proves the reordering decision itself
 * (inspecting the returned step list directly) -- the internal join
 * execution order isn't independently observable from {@code --sql}'s own
 * output (it only affects how fast the result is produced, never what the
 * result is, for a pure-INNER chain), so these tests instead prove the two
 * things that matter end to end: (1) a real multi-way "star" join, with a
 * genuinely large and genuinely small table both hanging directly off the
 * base table, still produces the exact correct result once {@code
 * QueryCommand} resolves table sizes and calls {@code JoinOrderPlanner}
 * for real against real catalog/file-stats plumbing; (2) a chain mixing a
 * non-INNER join leaves {@code QueryCommand}'s own written-order fallback
 * untouched and still correct.
 */
class QueryCommandSqlJoinOrderIntegrationTest {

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

    /** customers: id(long), name(string). */
    private void buildCustomers(Path tableRoot, long[] ids, String[] names) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field name = new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, name));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("name");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** A table with customer_id(long)/label(string), with extra unmatched rows padded in to make it genuinely bigger. */
    private void buildLabeledTable(Path tableRoot, long[] customerIds, String[] labels, int paddingUnmatchedRows) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field label = new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(customerId, label));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        int totalRows = customerIds.length + paddingUnmatchedRows;
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector labelVector = (VarCharVector) batch.getVector("label");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                labelVector.setSafe(i, labels[i].getBytes(StandardCharsets.UTF_8));
            }
            for (int i = 0; i < paddingUnmatchedRows; i++) {
                idVector.setSafe(customerIds.length + i, 9_000_000L + i);
                labelVector.setSafe(customerIds.length + i, "unmatched-padding".getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(totalRows);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void threeWayStarJoin_bigAndSmallTableBothHangingOffBase_producesCorrectResult(
            @TempDir Path customersRoot, @TempDir Path bigRoot, @TempDir Path smallRoot) throws Exception {
        buildCustomers(customersRoot, new long[] {1, 2, 3}, new String[] {"alice", "bob", "carol"});
        // "big": 3 real matches plus 200 unmatched padding rows -- genuinely larger by row count.
        buildLabeledTable(bigRoot, new long[] {1, 2, 3}, new String[] {"gold", "silver", "bronze"}, 200);
        // "small": exactly the 3 matches, no padding.
        buildLabeledTable(smallRoot, new long[] {1, 2, 3}, new String[] {"east", "west", "north"}, 0);

        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("big_table", bigRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("small_table", smallRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.name, b.label, c.label FROM customers a "
                        + "JOIN big_table b ON a.id = b.customer_id "
                        + "JOIN small_table c ON a.id = c.customer_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("alice"), output);
        assertTrue(output.contains("gold"), output);
        assertTrue(output.contains("east"), output);
        assertTrue(output.contains("bob"), output);
        assertTrue(output.contains("silver"), output);
        assertTrue(output.contains("west"), output);
        assertTrue(output.contains("carol"), output);
        assertTrue(output.contains("bronze"), output);
        assertTrue(output.contains("north"), output);
        assertFalse(output.contains("unmatched-padding"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    @Test
    void mixedJoinTypes_leftJoinPresent_skipsReorderingButStaysCorrect(
            @TempDir Path customersRoot, @TempDir Path bigRoot, @TempDir Path smallRoot) throws Exception {
        // customer 4 has no match in big_table -- LEFT JOIN must still surface it with NULLs.
        buildCustomers(customersRoot, new long[] {1, 2, 3, 4}, new String[] {"alice", "bob", "carol", "dave"});
        buildLabeledTable(bigRoot, new long[] {1, 2, 3}, new String[] {"gold", "silver", "bronze"}, 200);
        buildLabeledTable(smallRoot, new long[] {1, 2, 3, 4}, new String[] {"east", "west", "north", "south"}, 0);

        TableCatalog.atDefaultLocation().register("customers", customersRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("big_table", bigRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("small_table", smallRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.name, c.label FROM customers a "
                        + "LEFT JOIN big_table b ON a.id = b.customer_id "
                        + "JOIN small_table c ON a.id = c.customer_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("dave"), output);
        assertTrue(output.contains("south"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }
}
