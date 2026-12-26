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
 * {@code ORDER BY ... LIMIT n OFFSET m} end to end through {@code --sql} --
 * found via differential testing against SQLite: {@code OFFSET} was
 * parsed but then silently ignored, returning the first {@code n} rows
 * instead of skipping {@code m} of them first. Reproduces the Lab's own
 * repro shapes (plain query, and a JOIN with {@code ORDER BY}/{@code
 * LIMIT}/{@code OFFSET}), plus the translation-time boundaries {@code
 * SqlQuery#offset}'s own javadoc documents (no {@code ORDER BY}, no
 * {@code LIMIT}).
 */
class QueryCommandSqlOffsetIntegrationTest {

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

    /** cards: slug(string), card_id(long). */
    private void buildCards(Path tableRoot, String[] slugs, long[] cardIds) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field cardId = new Field("card_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(slug, cardId));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            BigIntVector cardIdVector = (BigIntVector) batch.getVector("card_id");
            for (int i = 0; i < slugs.length; i++) {
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
                cardIdVector.setSafe(i, cardIds[i]);
            }
            batch.setRowCount(slugs.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    /** topics: card_id(long), topic(string). */
    private void buildTopics(Path tableRoot, long[] cardIds, String[] topics) throws Exception {
        Field cardId = new Field("card_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field topic = new Field("topic", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(cardId, topic));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector cardIdVector = (BigIntVector) batch.getVector("card_id");
            VarCharVector topicVector = (VarCharVector) batch.getVector("topic");
            for (int i = 0; i < cardIds.length; i++) {
                cardIdVector.setSafe(i, cardIds[i]);
                topicVector.setSafe(i, topics[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(cardIds.length);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void plainQuery_orderByLimitOffset_skipsCorrectRows(@TempDir Path root) throws Exception {
        Path cardsRoot = root.resolve("cards");
        buildCards(cardsRoot, new String[] {"a", "b", "c", "d", "e"}, new long[] {5, 4, 3, 2, 1});
        TableCatalog.atDefaultLocation().register("cards", cardsRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT slug, card_id FROM cards ORDER BY card_id DESC LIMIT 3 OFFSET 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("3 row(s)"), output);
        // a=5,b=4,c=3,d=2,e=1 -- descending order is a,b,c,d,e -- OFFSET 2 skips a,b, LIMIT 3 keeps c,d,e.
        assertTrue(output.contains("\nc |"), output);
        assertTrue(output.contains("\nd |"), output);
        assertTrue(output.contains("\ne |"), output);
        assertFalse(output.contains("\na |"), output);
        assertFalse(output.contains("\nb |"), output);
    }

    @Test
    void plainQuery_offsetPastEndOfResult_returnsZeroRows(@TempDir Path root) throws Exception {
        Path cardsRoot = root.resolve("cards");
        buildCards(cardsRoot, new String[] {"a", "b"}, new long[] {1, 2});
        TableCatalog.atDefaultLocation().register("cards", cardsRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT slug FROM cards ORDER BY card_id LIMIT 5 OFFSET 10"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("0 row(s)"), output);
    }

    /** Reproduces the Lab's own "join, limit n, offset, order by" fuzz repro shape. */
    @Test
    void joinQuery_orderByLimitOffset_skipsCorrectRows(@TempDir Path root) throws Exception {
        Path cardsRoot = root.resolve("cards");
        Path topicsRoot = root.resolve("topics");
        buildCards(cardsRoot, new String[] {"a", "b", "c", "d"}, new long[] {1, 2, 3, 4});
        buildTopics(topicsRoot, new long[] {1, 2, 3, 4}, new String[] {"t1", "t2", "t3", "t4"});
        TableCatalog.atDefaultLocation().register("cards", cardsRoot.toAbsolutePath().toString());
        TableCatalog.atDefaultLocation().register("topics", topicsRoot.toAbsolutePath().toString());

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.slug, b.topic FROM cards a JOIN topics b ON a.card_id = b.card_id "
                        + "ORDER BY a.card_id DESC LIMIT 2 OFFSET 1"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        // Descending by card_id is d(4),c(3),b(2),a(1) -- OFFSET 1 skips d, LIMIT 2 keeps c,b.
        assertTrue(output.contains("\nc |"), output);
        assertTrue(output.contains("\nb |"), output);
        assertFalse(output.contains("\nd |"), output);
        assertFalse(output.contains("\na |"), output);
    }

    @Test
    void offsetWithoutOrderBy_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path cardsRoot = root.resolve("cards");
        buildCards(cardsRoot, new String[] {"a", "b"}, new long[] {1, 2});
        TableCatalog.atDefaultLocation().register("cards", cardsRoot.toAbsolutePath().toString());

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(
                new String[] {"--sql", "SELECT slug FROM cards LIMIT 1 OFFSET 1"}));
        assertTrue(e.getMessage().contains("OFFSET without ORDER BY"), e.getMessage());
    }

    @Test
    void offsetWithoutLimit_rejectedWithClearError(@TempDir Path root) throws Exception {
        Path cardsRoot = root.resolve("cards");
        buildCards(cardsRoot, new String[] {"a", "b"}, new long[] {1, 2});
        TableCatalog.atDefaultLocation().register("cards", cardsRoot.toAbsolutePath().toString());

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> QueryCommand.run(
                new String[] {"--sql", "SELECT slug FROM cards ORDER BY card_id OFFSET 1"}));
        assertTrue(e.getMessage().contains("OFFSET without LIMIT"), e.getMessage());
    }
}
