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
 * Status-table item #42 (Phase C step 1), end to end through {@code
 * --sql}: a {@code GROUP BY}/aggregate query (forces {@code
 * CombinedQueryExecutor.execute}'s combine path) over a table committed as
 * many small files, so the real multi-threaded decode path in {@link
 * com.labuk.labukdb.core.execution.CombinedQueryExecutor} actually runs
 * (not its single-file fast path). {@link
 * com.labuk.labukdb.core.execution.CombinedQueryExecutorParallelDecodeTest}
 * (in {@code labukdb-core}) already proves file-order/error-propagation at
 * the unit level directly -- this proves the real catalog/commit-log/SQL
 * translation wiring on top of it still produces the correct combined
 * result.
 */
class QueryCommandSqlParallelDecodeIntegrationTest {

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

    /** events: level(string), amount(long) -- one separate committed file per call, to force many real files. */
    private void appendOneFile(Path tableRoot, boolean firstCall, String level, long amount) throws Exception {
        Field levelField = new Field("level", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amountField = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(levelField, amountField));
        TableLocation location = TableLocation.forLocal(tableRoot);
        if (firstCall) {
            new TableCreator().createTable(location, schema, List.of(), null);
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            ((VarCharVector) batch.getVector("level")).setSafe(0, level.getBytes(StandardCharsets.UTF_8));
            ((BigIntVector) batch.getVector("amount")).setSafe(0, amount);
            batch.setRowCount(1);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void groupByAggregate_overManySeparateFiles_combinesCorrectly(@TempDir Path tableRoot) throws Exception {
        int fileCount = 20;
        long expectedErrorSum = 0;
        long expectedInfoSum = 0;
        for (int i = 0; i < fileCount; i++) {
            String level = i % 2 == 0 ? "ERROR" : "INFO";
            long amount = i + 1;
            appendOneFile(tableRoot, i == 0, level, amount);
            if (level.equals("ERROR")) {
                expectedErrorSum += amount;
            } else {
                expectedInfoSum += amount;
            }
        }

        TableCatalog.atDefaultLocation().register("events", tableRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT level, SUM(amount) AS total FROM events GROUP BY level"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("ERROR") && output.contains(String.valueOf(expectedErrorSum)), output);
        assertTrue(output.contains("INFO") && output.contains(String.valueOf(expectedInfoSum)), output);
        assertTrue(output.contains("2 row(s)"), output);
    }
}
