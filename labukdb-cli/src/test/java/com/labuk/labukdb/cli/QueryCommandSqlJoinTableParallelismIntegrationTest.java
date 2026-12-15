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
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #70 (Phase C step 2): empirically proves the one
 * property that actually matters here isn't just "still correct" but
 * "doesn't deadlock." {@code DecodeThreadPool} is a single shared, fixed-
 * size pool reused by both #42 (file-level) and #70 (table-level)
 * parallelism; a naive combination would have every table-level task
 * occupy a worker thread and then block submitting its own file-level
 * decode tasks to that same (now fully occupied) pool — a textbook
 * thread-starvation deadlock. This test deliberately builds a join with
 * more joined tables than {@link Runtime#availableProcessors()} (so every
 * pool thread really does get claimed by a table-level task), with each
 * table written as multiple separate files (so each table-level task
 * really does try to decode in parallel, too), and asserts the whole
 * query completes well within a generous timeout rather than hanging —
 * if {@code DecodeThreadPool.isPoolThread()}'s guard were ever removed or
 * broken, this is the test that would catch it (as a timeout, not a wrong
 * answer, since a deadlock never produces a wrong answer — it just never
 * produces one at all).
 */
class QueryCommandSqlJoinTableParallelismIntegrationTest {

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

    /**
     * id(long), v(long) -- written as 2 separate committed files, to force
     * each table's own #42 parallel decode too. Only the first file's row
     * actually matches {@code matchingId}; the second is a non-matching
     * padding row with a sentinel id unique to this table ({@code
     * paddingId}, not shared across tables -- a shared sentinel would
     * make every table's padding row match every *other* table's padding
     * row too, doubling the join's row count), so every table still
     * contributes exactly one matching row to the join (not two) despite
     * genuinely having 2 physical files to decode.
     */
    private void buildTable(Path tableRoot, long matchingId, long paddingId, long value) throws Exception {
        Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field vField = new Field("v", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(idField, vField));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocation(location);
        long[] ids = {matchingId, paddingId};
        for (long id : ids) {
            try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                 VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                batch.allocateNew();
                ((BigIntVector) batch.getVector("id")).setSafe(0, id);
                ((BigIntVector) batch.getVector("v")).setSafe(0, value);
                batch.setRowCount(1);
                writer.appendBatch(batch, Map.of());
            }
        }
    }

    @Test
    void manyTablesJoinedAtOnce_eachWithMultipleFiles_completesWithoutDeadlock(
            @TempDir Path hubRoot, @TempDir Path spokesParentRoot) throws Exception {
        int spokeCount = Runtime.getRuntime().availableProcessors() + 3;

        buildTable(hubRoot, 1, 9_000_000L, 0);
        TableCatalog.atDefaultLocation().register("hub", hubRoot.toAbsolutePath().toString());

        StringBuilder sql = new StringBuilder("SELECT hub.id");
        StringBuilder from = new StringBuilder(" FROM hub");
        for (int i = 0; i < spokeCount; i++) {
            Path spokeRoot = spokesParentRoot.resolve("spoke" + i);
            buildTable(spokeRoot, 1, 9_000_001L + i, 100L + i);
            TableCatalog.atDefaultLocation().register("spoke" + i, spokeRoot.toAbsolutePath().toString());
            sql.append(", s").append(i).append(".v AS v").append(i);
            from.append(" JOIN spoke").append(i).append(" s").append(i)
                    .append(" ON hub.id = s").append(i).append(".id");
        }
        sql.append(from);

        long startNanos = System.nanoTime();
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> QueryCommand.run(new String[] {"--sql", sql.toString()}));
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("1 row(s)"), output);
        for (int i = 0; i < spokeCount; i++) {
            assertTrue(output.contains(String.valueOf(100L + i)), output);
        }
        assertTrue(elapsedMs < 60_000, "query took " + elapsedMs + " ms -- should complete well under the timeout, not just barely avoid it");
    }
}
