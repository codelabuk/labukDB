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
 * Bug table #16: {@code SELECT col AS alias} was silently ignored for
 * plain {@code Column} SELECT items -- in the plain single-table path,
 * the join path, and every other shape that reuses either's own {@code
 * columns} list (UNION branches, a derived table's inner query, DISTINCT,
 * a computed-column-mixed SELECT list). Fixed via a new parallel {@code
 * SqlQuery.columnAliases} list, applied as the very last step before
 * print via {@code QueryCommand.applyColumnAliases}/{@code
 * projectColumns} -- see those methods' own javadoc.
 */
class QueryCommandSqlColumnAliasIntegrationTest {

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

    /** mastery: slug(string), answers(long). 2 rows. */
    private void buildMastery(Path tableRoot) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field answers = new Field("answers", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(slug, answers));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            BigIntVector answersVector = (BigIntVector) batch.getVector("answers");
            String[] slugs = {"algebra", "geometry"};
            long[] answerCounts = {10, 20};
            for (int i = 0; i < slugs.length; i++) {
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
                answersVector.setSafe(i, answerCounts[i]);
            }
            batch.setRowCount(slugs.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** mastery_dup: slug(string). "algebra" appears twice -- for DISTINCT dedup. */
    private void buildMasteryDup(Path tableRoot) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(slug));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            String[] slugs = {"algebra", "algebra", "geometry"};
            for (int i = 0; i < slugs.length; i++) {
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(slugs.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** concepts: id(long), slug(string). matches mastery_join's concept_id 1,2. */
    private void buildConcepts(Path tableRoot) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, slug));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            long[] ids = {1, 2};
            String[] slugs = {"algebra", "geometry"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** mastery_join: concept_id(long), slug(string). concept_id 1,2 match concepts' id. */
    private void buildMasteryJoin(Path tableRoot) throws Exception {
        Field conceptId = new Field("concept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(conceptId, slug));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("concept_id");
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            long[] ids = {1, 2};
            String[] slugs = {"algebra-m", "geometry-m"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** customers: id(long), name(string). orders_lateral: customer_id(long), service(string). */
    private void buildCustomersAndOrdersForLateral(Path customersRoot, Path ordersRoot) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field name = new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema customersSchema = new Schema(List.of(id, name));
        TableLocation customersLocation = TableLocation.forLocal(customersRoot);
        new TableCreator().createTable(customersLocation, customersSchema, List.of(), null);

        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema ordersSchema = new Schema(List.of(customerId, service));
        TableLocation ordersLocation = TableLocation.forLocal(ordersRoot);
        new TableCreator().createTable(ordersLocation, ordersSchema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            try (VectorSchemaRoot batch = VectorSchemaRoot.create(customersSchema, allocator)) {
                batch.allocateNew();
                ((BigIntVector) batch.getVector("id")).setSafe(0, 1L);
                ((VarCharVector) batch.getVector("name")).setSafe(0, "Alice".getBytes(StandardCharsets.UTF_8));
                batch.setRowCount(1);
                CommitWriter.forLocation(customersLocation).appendBatch(batch, Map.of());
            }
            try (VectorSchemaRoot batch = VectorSchemaRoot.create(ordersSchema, allocator)) {
                batch.allocateNew();
                ((BigIntVector) batch.getVector("customer_id")).setSafe(0, 1L);
                ((VarCharVector) batch.getVector("service")).setSafe(0, "A".getBytes(StandardCharsets.UTF_8));
                batch.setRowCount(1);
                CommitWriter.forLocation(ordersLocation).appendBatch(batch, Map.of());
            }
        }
    }

    @Test
    void plainSelect_withColumnAlias_showsAliasAsHeader(@TempDir Path root) throws Exception {
        Path mastery = root.resolve("mastery");
        buildMastery(mastery);
        TableCatalog.atDefaultLocation().register("mastery", mastery.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug AS s, answers AS a FROM mastery"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("s | a"), output);
        assertFalse(output.contains("slug | answers"), "the AS alias must replace the source name in the header, not just appear alongside it: " + output);
        assertTrue(output.contains("algebra | 10"), output);
        assertTrue(output.contains("geometry | 20"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void plainSelect_withoutAlias_unaffected(@TempDir Path root) throws Exception {
        Path mastery = root.resolve("mastery");
        buildMastery(mastery);
        TableCatalog.atDefaultLocation().register("mastery", mastery.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug, answers FROM mastery"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("slug | answers"), output);
    }

    @Test
    void joinSelect_withColumnAlias_avoidsCollisionBetweenBothSlugColumns(@TempDir Path root) throws Exception {
        Path concepts = root.resolve("concepts");
        Path masteryJoin = root.resolve("mastery_join");
        buildConcepts(concepts);
        buildMasteryJoin(masteryJoin);
        TableCatalog.atDefaultLocation().register("concepts", concepts.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("mastery_join", masteryJoin.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.slug, b.slug AS other FROM concepts a JOIN mastery_join b ON a.id = b.concept_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.slug | other"), output);
        assertFalse(output.contains("a.slug | b.slug"), "the join path must apply the AS alias too, not just the plain path: " + output);
        assertTrue(output.contains("algebra | algebra-m"), output);
        assertTrue(output.contains("geometry | geometry-m"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void plainSelect_mixedAliasAndComputedColumn_bothKeepTheirOwnNames(@TempDir Path root) throws Exception {
        Path mastery = root.resolve("mastery");
        buildMastery(mastery);
        TableCatalog.atDefaultLocation().register("mastery", mastery.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug AS s, answers + 1 AS a_plus FROM mastery"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("s | a_plus"),
                "ComputedColumnOperator.project's own passthrough columns must also honor an AS alias: " + output);
        assertTrue(output.contains("algebra | 11.0"), output);
        assertTrue(output.contains("geometry | 21.0"), output);
    }

    @Test
    void distinctSelect_withColumnAlias_showsAliasAfterDedup(@TempDir Path root) throws Exception {
        Path masteryDup = root.resolve("mastery_dup");
        buildMasteryDup(masteryDup);
        TableCatalog.atDefaultLocation().register("mastery_dup", masteryDup.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT DISTINCT slug AS s FROM mastery_dup"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.lines().anyMatch(line -> line.equals("s")), "expected a bare 's' header line: " + output);
        assertFalse(output.lines().anyMatch(line -> line.equals("slug")), output);
        assertTrue(output.contains("algebra"), output);
        assertTrue(output.contains("geometry"), output);
        assertTrue(output.contains("2 row(s)"), "DISTINCT must dedupe the two 'algebra' rows down to one: " + output);
    }

    @Test
    void derivedTableInnerQueryAlias_becomesTheOuterQueryColumnName(@TempDir Path root) throws Exception {
        Path mastery = root.resolve("mastery");
        buildMastery(mastery);
        TableCatalog.atDefaultLocation().register("mastery", mastery.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT x FROM (SELECT slug AS x FROM mastery) AS sub"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("x"), output);
        assertTrue(output.contains("algebra"), output);
        assertTrue(output.contains("geometry"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void unionBranch_withColumnAlias_showsAliasAsHeader(@TempDir Path root) throws Exception {
        Path mastery = root.resolve("mastery");
        Path masteryDup = root.resolve("mastery_dup");
        buildMastery(mastery);
        buildMasteryDup(masteryDup);
        TableCatalog.atDefaultLocation().register("mastery", mastery.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("mastery_dup", masteryDup.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT slug AS s FROM mastery UNION SELECT slug AS s FROM mastery_dup"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("s"), output);
        assertFalse(output.contains("slug"), output);
        assertTrue(output.contains("algebra"), output);
        assertTrue(output.contains("geometry"), output);
    }

    @Test
    void lateralJoinSelect_withColumnAlias_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path customers = root.resolve("customers");
        Path orders = root.resolve("orders_lateral");
        buildCustomersAndOrdersForLateral(customers, orders);
        TableCatalog.atDefaultLocation().register("customers", customers.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("orders_lateral", orders.toAbsolutePath().toString());

        Exception ex = assertThrows(Exception.class, () -> QueryCommand.run(new String[] {"--sql",
                "SELECT c.name, o.service FROM customers c, LATERAL "
                        + "(SELECT service AS s FROM orders_lateral o WHERE o.customer_id = c.id) o"}));
        assertTrue(ex.getMessage().contains("not supported yet"), ex.getMessage());
    }
}
