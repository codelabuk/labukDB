package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.MinioConfiguration;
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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Closes the gap {@link QueryCommandSqlOffsetIntegrationTest} leaves
 * open: that test proves {@code ORDER BY ... LIMIT n OFFSET m} against
 * local fixtures only. Same query shape against a real MinIO cluster --
 * same opt-in {@code MINIO_*} env-var gate as every other MinIO
 * integration test here.
 */
class QueryCommandSqlOffsetMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;
    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void checkPreconditionsAndConnect(@org.junit.jupiter.api.io.TempDir java.nio.file.Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));

        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO OFFSET test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO OFFSET test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO OFFSET test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-offset-minio-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);
    }

    @AfterEach
    void cleanUp() throws Exception {
        System.setOut(originalOut);
        System.setProperty("user.home", originalUserHome);
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
    }

    /** cards (Delta, remote): slug(string), card_id(long). */
    private void buildCards(String uri, String[] slugs, long[] cardIds) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field cardId = new Field("card_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(slug, cardId));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector slugVector = (VarCharVector) batch.getVector("slug");
            BigIntVector cardIdVector = (BigIntVector) batch.getVector("card_id");
            for (int i = 0; i < slugs.length; i++) {
                slugVector.setSafe(i, slugs[i].getBytes(StandardCharsets.UTF_8));
                cardIdVector.setSafe(i, cardIds[i]);
            }
            batch.setRowCount(slugs.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioBackedDeltaTable_orderByLimitOffset_skipsCorrectRows() throws Exception {
        String cardsUri = testRootUri + "/cards";
        buildCards(cardsUri, new String[] {"a", "b", "c", "d", "e"}, new long[] {5, 4, 3, 2, 1});
        TableCatalog.atDefaultLocation().register("cards", cardsUri);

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
}
