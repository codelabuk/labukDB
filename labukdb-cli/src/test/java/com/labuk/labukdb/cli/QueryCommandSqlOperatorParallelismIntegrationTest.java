package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #71 (Phase C step 3), end to end through {@code
 * --sql}: a {@code JOIN} feeding a {@code GROUP BY}/aggregate large
 * enough to trigger {@link com.labuk.labukdb.core.execution.AggregateOperator}'s
 * new parallel partial-aggregate-then-merge path (the join itself still
 * runs {@code HashJoinOperator}'s original, unchanged sequential build --
 * a partitioned build was attempted for this item and reverted after
 * being measured as a net regression, see that class's own javadoc). The
 * unit-level tests in {@code labukdb-core} ({@code
 * AggregateOperatorParallelTest}, {@code SortLimitOperatorParallelTest})
 * already prove the aggregate operator's own partition/merge correctness
 * directly -- this proves the real catalog/commit-log/SQL-translation
 * wiring on top of it still produces the correct combined result when a
 * real join feeds a real aggregate in one query.
 */
class QueryCommandSqlOperatorParallelismIntegrationTest {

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

    private void writeTable(Path tableRoot, Schema schema, int rowCount, java.util.function.BiConsumer<Integer, VectorSchemaRoot> rowWriter) throws Exception {
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            for (int i = 0; i < rowCount; i++) {
                rowWriter.accept(i, batch);
            }
            batch.setRowCount(rowCount);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void largeJoinFeedingGroupByAggregate_reorderedThroughBothNewParallelPaths_staysCorrect(
            @TempDir Path hubRoot, @TempDir Path spokeRoot) throws Exception {
        int rowCount = 120_000; // comfortably above AggregateOperator's 50,000-row parallel threshold
        int categoryCount = 5;

        Field hubId = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field hubValue = new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null);
        writeTable(hubRoot, new Schema(List.of(hubId, hubValue)), rowCount, (i, batch) -> {
            ((BigIntVector) batch.getVector("id")).setSafe(i, i);
            ((BigIntVector) batch.getVector("value")).setSafe(i, i);
        });

        Field spokeId = new Field("hub_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field spokeCategory = new Field("category", FieldType.nullable(new ArrowType.Int(64, true)), null);
        writeTable(spokeRoot, new Schema(List.of(spokeId, spokeCategory)), rowCount, (i, batch) -> {
            ((BigIntVector) batch.getVector("hub_id")).setSafe(i, i);
            ((BigIntVector) batch.getVector("category")).setSafe(i, i % categoryCount);
        });

        Map<Long, Long> expectedSum = new HashMap<>();
        Map<Long, Long> expectedCount = new HashMap<>();
        for (int i = 0; i < rowCount; i++) {
            long category = i % categoryCount;
            expectedSum.merge(category, (long) i, Long::sum);
            expectedCount.merge(category, 1L, Long::sum);
        }

        TableCatalog.atDefaultLocation().register("hub", hubRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("spoke", spokeRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT s.category, SUM(h.value) AS total, COUNT(s.hub_id) AS cnt "
                        + "FROM hub h JOIN spoke s ON h.id = s.hub_id "
                        + "GROUP BY s.category"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains(categoryCount + " row(s)"), output);
        for (long category = 0; category < categoryCount; category++) {
            String expectedLine = category + " | " + Double.toString(expectedSum.get(category).doubleValue())
                    + " | " + expectedCount.get(category);
            assertTrue(output.contains(expectedLine), "expected line \"" + expectedLine + "\" not found in:\n" + output);
        }
    }
}
