package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.MinioConfiguration;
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
 * Closes the gap {@link QueryCommandSqlDecimalLiteralComparisonIntegrationTest}
 * leaves open: that test proves the decimal-literal-comparison fix
 * ({@code PredicateEvaluation} widening a whole-number literal instead of
 * truncating a decimal actual value) against local fixtures only. This is
 * the same query shapes against a real MinIO cluster -- same opt-in
 * {@code MINIO_*} env-var gate as every other MinIO integration test here.
 */
class QueryCommandSqlDecimalLiteralComparisonMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO decimal-literal test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO decimal-literal test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO decimal-literal test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-decimal-literal-minio-test/" + UUID.randomUUID();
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

    /** mastery (Delta, remote): slug(string), score(double). */
    private void buildMastery(String uri, String[] slugs, Double[] scores) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field score = new Field("score", FieldType.nullable(new ArrowType.FloatingPoint(
                org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null);
        Schema schema = new Schema(List.of(slug, score));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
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
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioBackedDeltaTable_greaterThanZero_matchesFractionalRows() throws Exception {
        String masteryUri = testRootUri + "/mastery";
        buildMastery(masteryUri, new String[] {"a", "b", "c"}, new Double[] {0.0, 0.5, 1.0});
        TableCatalog.atDefaultLocation().register("mastery", masteryUri);

        QueryCommand.run(new String[] {"--sql", "SELECT slug, score FROM mastery WHERE score > 0"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("\nb |"), output);
        assertTrue(output.contains("\nc |"), output);
        assertFalse(output.contains("\na |"), output);
    }

    @Test
    void realMinioBackedDeltaTable_inWholeNumbers_doesNotMatchFractions() throws Exception {
        String masteryUri = testRootUri + "/mastery";
        buildMastery(masteryUri, new String[] {"a", "b", "c", "d"}, new Double[] {1.0, 1.5, 2.0, 2.5});
        TableCatalog.atDefaultLocation().register("mastery", masteryUri);

        QueryCommand.run(new String[] {"--sql", "SELECT slug, score FROM mastery WHERE score IN (1, 2)"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("\na |"), output);
        assertTrue(output.contains("\nc |"), output);
        assertFalse(output.contains("\nb |"), output);
        assertFalse(output.contains("\nd |"), output);
    }
}
