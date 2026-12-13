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
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * {@code WITH RECURSIVE} (status-table #51), end to end through {@code
 * --sql} -- a real self-referencing {@code employees} table, traversed via
 * semi-naive fixed-point iteration. See {@code SqlQuery.RecursiveCte}'s own
 * javadoc for why this item is scoped to hierarchy/graph traversal (an
 * equi-JOIN recursive branch), not a computed-expression counting sequence.
 */
class QueryCommandSqlRecursiveCteIntegrationTest {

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
     * employees: id(long), manager_id(long) -- a 3-level hierarchy under a
     * root sentinel manager_id=0 (id=1), two of id=1's direct reports
     * (id=2, id=3), and one of id=2's direct reports (id=4). Split across
     * two commits/files specifically to prove the real-table side of the
     * recursive branch's JOIN correctly combines across multiple files
     * each iteration, not just a single in-memory batch.
     */
    private void buildEmployees(Path tableRoot) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field managerId = new Field("manager_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(id, managerId));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            writeBatch(location, schema, allocator, new long[] {1, 2}, new long[] {0, 1});
            writeBatch(location, schema, allocator, new long[] {3, 4}, new long[] {1, 2});
        }
    }

    private void writeBatch(TableLocation location, Schema schema, BufferAllocator allocator,
                              long[] ids, long[] managerIds) throws Exception {
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            BigIntVector managerIdVector = (BigIntVector) batch.getVector("manager_id");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                managerIdVector.setSafe(i, managerIds[i]);
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void recursiveHierarchyTraversal_combinesAcrossFilesAcrossIterations(@TempDir Path root) throws Exception {
        buildEmployees(root.resolve("employees"));
        TableCatalog.atDefaultLocation().register("employees", root.resolve("employees").toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte ORDER BY id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("id | manager_id"), output);
        assertTrue(output.contains("1 | 0"), output);
        assertTrue(output.contains("2 | 1"), output);
        assertTrue(output.contains("3 | 1"), output);
        assertTrue(output.contains("4 | 2"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }

    @Test
    void outerWhereAndLimit_appliedAfterFullFixedPointResolution(@TempDir Path root) throws Exception {
        buildEmployees(root.resolve("employees"));
        TableCatalog.atDefaultLocation().register("employees", root.resolve("employees").toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte WHERE id > 1 ORDER BY id LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 | 1"), output);
        assertTrue(output.contains("3 | 1"), output);
        assertFalse(output.contains("1 | 0"), "WHERE id > 1 must exclude the root: " + output);
        assertFalse(output.contains("4 | 2"), "LIMIT 2 must cut off the third matching row: " + output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void cteAsLeftSideOfJoin_sameResultAsRightSide(@TempDir Path root) throws Exception {
        buildEmployees(root.resolve("employees"));
        TableCatalog.atDefaultLocation().register("employees", root.resolve("employees").toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM cte c JOIN employees e ON c.id = e.manager_id"
                        + ") SELECT id, manager_id FROM cte ORDER BY id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("4 row(s)"), output);
        assertTrue(output.contains("4 | 2"), output);
    }

    @Test
    void anchorMatchingNoRows_printsZeroRows(@TempDir Path root) throws Exception {
        buildEmployees(root.resolve("employees"));
        TableCatalog.atDefaultLocation().register("employees", root.resolve("employees").toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 999 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertEquals("0 row(s)", output.trim());
    }
}
