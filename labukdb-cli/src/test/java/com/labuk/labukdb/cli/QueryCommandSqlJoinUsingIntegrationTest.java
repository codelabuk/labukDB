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
 * Bug table #17: {@code JOIN ... USING (col)} crashed with a raw {@code
 * IndexOutOfBoundsException} from jsqlparser's own {@code
 * Join.getOnExpression()} (an unguarded {@code LinkedList.get(0)} on its
 * empty on-expressions list -- {@code USING} columns are stored
 * separately, in {@code Join.getUsingColumns()}). Fixed in {@code
 * SqlQueryTranslator.translateJoin}: a {@code USING} join's columns now
 * become ordinary equi-join keys directly, and a join with neither
 * {@code ON} nor {@code USING} is rejected with a clear error instead of
 * the same crash.
 */
class QueryCommandSqlJoinUsingIntegrationTest {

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

    /** depts: dept_id(long), dept_name(string). 2 rows. */
    private void buildDepts(Path tableRoot) throws Exception {
        Field deptId = new Field("dept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field deptName = new Field("dept_name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(deptId, deptName));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("dept_id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("dept_name");
            long[] ids = {1, 2};
            String[] names = {"eng", "sales"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** emps: dept_id(long), emp_name(string). 3 rows, two in dept 1. */
    private void buildEmps(Path tableRoot) throws Exception {
        Field deptId = new Field("dept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field empName = new Field("emp_name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(deptId, empName));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("dept_id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("emp_name");
            long[] ids = {1, 2, 1};
            String[] names = {"Alice", "Bob", "Carol"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void joinUsing_firstJoinInQuery_worksLikeTheEquivalentOnClause(@TempDir Path root) throws Exception {
        Path emps = root.resolve("emps");
        Path depts = root.resolve("depts");
        buildEmps(emps);
        buildDepts(depts);
        TableCatalog.atDefaultLocation().register("emps", emps.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("depts", depts.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT e.emp_name, d.dept_name FROM emps e JOIN depts d USING (dept_id) ORDER BY e.emp_name"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("e.emp_name | d.dept_name"), output);
        assertTrue(output.contains("Alice | eng"), output);
        assertTrue(output.contains("Bob | sales"), output);
        assertTrue(output.contains("Carol | eng"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }

    @Test
    void joinUsing_pastAQuerysFirstJoin_rejectedWithClearError_notARawCrash() {
        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT e.emp_name FROM emps e JOIN depts d ON e.dept_id = d.dept_id "
                        + "JOIN extra x USING (dept_id)"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
        assertFalse(ex instanceof IndexOutOfBoundsException, "must not be the raw jsqlparser crash: " + ex);
    }

    @Test
    void joinWithNeitherOnNorUsing_rejectedWithClearError_notARawCrash() {
        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT e.emp_name FROM emps e JOIN depts d"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
        assertFalse(ex instanceof IndexOutOfBoundsException, "must not be the raw jsqlparser crash: " + ex);
    }
}
