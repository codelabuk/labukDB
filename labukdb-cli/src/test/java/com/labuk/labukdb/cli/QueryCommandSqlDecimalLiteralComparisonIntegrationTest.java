package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.Float8Vector;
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
 * Found via differential testing against SQLite: comparing a
 * whole-number literal against a DOUBLE column gave wrong answers --
 * {@code score > 0} returned 0 rows, and {@code correct = 1}/
 * {@code correct IN (1, 2)} matched 1.5/2.5 too. Root cause and fix are in
 * {@code PredicateEvaluation} (see its own dedicated test); these prove it
 * end to end through {@code --sql}, reproducing the Lab's exact queries.
 */
class QueryCommandSqlDecimalLiteralComparisonIntegrationTest {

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

    /** mastery: slug(string), score(double). */
    private void buildMastery(Path tableRoot, String[] slugs, Double[] scores) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field score = new Field("score", FieldType.nullable(new ArrowType.FloatingPoint(
                org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null);
        Schema schema = new Schema(List.of(slug, score));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            Float8Vector scoreVector = (Float8Vector) batch.getVector("score");
            for (int i = 0; i < slugs.length; i++) {
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
                if (scores[i] == null) {
                    scoreVector.setNull(i);
                } else {
                    scoreVector.setSafe(i, scores[i]);
                }
            }
            batch.setRowCount(slugs.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void greaterThanZero_decimalColumn_matchesFractionalRows(@TempDir Path root) throws Exception {
        Path masteryRoot = root.resolve("mastery");
        buildMastery(masteryRoot, new String[] {"a", "b", "c"}, new Double[] {0.0, 0.5, 1.0});
        TableCatalog.atDefaultLocation().register("mastery", masteryRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug, score FROM mastery WHERE score > 0"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("\nb |"), output);
        assertTrue(output.contains("\nc |"), output);
        assertFalse(output.contains("\na |"), output);
    }

    @Test
    void equalsOne_decimalColumn_doesNotMatchOneAndAHalf(@TempDir Path root) throws Exception {
        Path masteryRoot = root.resolve("mastery");
        buildMastery(masteryRoot, new String[] {"a", "b", "c"}, new Double[] {1.0, 1.5, 2.0});
        TableCatalog.atDefaultLocation().register("mastery", masteryRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug, score FROM mastery WHERE score = 1"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("1 row(s)"), output);
        assertTrue(output.contains("\na |"), output);
        assertFalse(output.contains("\nb |"), output);
    }

    @Test
    void inWholeNumbers_decimalColumn_doesNotMatchFractions(@TempDir Path root) throws Exception {
        Path masteryRoot = root.resolve("mastery");
        buildMastery(masteryRoot, new String[] {"a", "b", "c", "d"}, new Double[] {1.0, 1.5, 2.0, 2.5});
        TableCatalog.atDefaultLocation().register("mastery", masteryRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql", "SELECT slug, score FROM mastery WHERE score IN (1, 2)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("\na |"), output);
        assertTrue(output.contains("\nc |"), output);
        assertFalse(output.contains("\nb |"), output);
        assertFalse(output.contains("\nd |"), output);
    }

    @Test
    void having_wholeNumberLiteral_decimalAggregate_doesNotMatchFractions(@TempDir Path root) throws Exception {
        Path masteryRoot = root.resolve("mastery");
        buildMastery(masteryRoot, new String[] {"a", "a", "b", "b"}, new Double[] {1.5, 2.5, 0.1, 0.2});
        TableCatalog.atDefaultLocation().register("mastery", masteryRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT slug, MIN(score) AS lo FROM mastery GROUP BY slug HAVING MIN(score) > 1"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("1 row(s)"), output);
        assertTrue(output.contains("\na |"), output);
        assertFalse(output.contains("\nb |"), output);
    }
}
