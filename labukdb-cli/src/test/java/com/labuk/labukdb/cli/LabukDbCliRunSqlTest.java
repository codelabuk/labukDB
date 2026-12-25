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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bug table #5: {@link LabukDbCli#runSql} is the one structured,
 * non-printing entry point for SQL -- see that method's own javadoc and
 * {@link SqlResult}'s for the full rationale. Isolates the real {@link
 * TableCatalog} the same way {@code QueryCommandSqlIntegrationTest} does,
 * by pointing {@code user.home} at a fresh {@code @TempDir}.
 */
class LabukDbCliRunSqlTest {

    private String originalUserHome;

    @BeforeEach
    void setUp(@TempDir Path fakeHome) {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
    }

    @AfterEach
    void tearDown() {
        System.setProperty("user.home", originalUserHome);
    }

    /** service(string), amount(long) -- 5 rows, one commit. */
    private void buildFixtureTable(Path tableRoot) throws Exception {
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
            for (int i = 0; i < 5; i++) {
                serviceVector.setSafe(i, ("svc-" + i).getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, i);
            }
            batch.setRowCount(5);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void runSql_plainSelect_returnsStructuredRowsNotText(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot);
        TableCatalog.atDefaultLocation().register("svcs", tableRoot.toAbsolutePath().toString());

        SqlResult result = LabukDbCli.runSql("SELECT service, amount FROM svcs ORDER BY amount ASC");

        assertEquals(List.of("service", "amount"), result.columnNames());
        assertEquals(5, result.rowCount());
        List<List<String>> expected = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            expected.add(List.of("svc-" + i, String.valueOf(i)));
        }
        assertEquals(expected, result.rows());
    }

    @Test
    void runSql_groupByAggregate_returnsStructuredRows(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot);
        TableCatalog.atDefaultLocation().register("svcs", tableRoot.toAbsolutePath().toString());

        SqlResult result = LabukDbCli.runSql("SELECT COUNT(amount) AS cnt FROM svcs");

        assertEquals(List.of("cnt"), result.columnNames());
        assertEquals(List.of(List.of("5")), result.rows());
    }

    @Test
    void runSql_whereMatchesNoRows_returnsEmptyNotAnError(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot);
        TableCatalog.atDefaultLocation().register("svcs", tableRoot.toAbsolutePath().toString());

        SqlResult result = LabukDbCli.runSql("SELECT service FROM svcs WHERE amount > 999");

        assertEquals(List.of(), result.columnNames());
        assertEquals(List.of(), result.rows());
        assertEquals(0, result.rowCount());
    }

    /** The real pain point this item fixes: no System.out capture leaks past the call, so a concurrent caller's own output is never corrupted. */
    @Test
    void runSql_doesNotLeakAnyOutputToTheRealSystemOut(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot);
        TableCatalog.atDefaultLocation().register("svcs", tableRoot.toAbsolutePath().toString());

        PrintStream original = System.out;
        ByteArrayOutputStream outsideCapture = new ByteArrayOutputStream();
        System.setOut(new PrintStream(outsideCapture, true, StandardCharsets.UTF_8));
        try {
            SqlResult result = LabukDbCli.runSql("SELECT amount FROM svcs");
            assertEquals(5, result.rowCount());
        } finally {
            System.setOut(original);
        }
        assertEquals("", outsideCapture.toString(StandardCharsets.UTF_8),
                "runSql must restore System.out to exactly what it was -- nothing it printed internally should have escaped to whatever stream was active around the call");
    }

    /** Two overlapping callers must each get their own correct, uncorrupted result -- proves the documented synchronized-serialization trade-off actually holds under real concurrency, not just in isolation. */
    @Test
    void runSql_concurrentCallers_eachGetTheirOwnCorrectResult(@TempDir Path tableRootA, @TempDir Path tableRootB) throws Exception {
        buildFixtureTable(tableRootA);
        TableCatalog.atDefaultLocation().register("svcs_a", tableRootA.toAbsolutePath().toString());
        buildFixtureTable(tableRootB);
        TableCatalog.atDefaultLocation().register("svcs_b", tableRootB.toAbsolutePath().toString());

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<SqlResult>> futures = new ArrayList<>();
            futures.add(pool.submit(() -> LabukDbCli.runSql("SELECT amount FROM svcs_a ORDER BY amount ASC")));
            futures.add(pool.submit(() -> LabukDbCli.runSql("SELECT amount FROM svcs_b ORDER BY amount ASC")));
            for (Future<SqlResult> future : futures) {
                SqlResult result = future.get(30, TimeUnit.SECONDS);
                assertEquals(List.of("amount"), result.columnNames());
                assertEquals(5, result.rowCount());
            }
        } finally {
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }
}
