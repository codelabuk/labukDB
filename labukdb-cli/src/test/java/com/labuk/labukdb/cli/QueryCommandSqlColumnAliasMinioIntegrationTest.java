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
 * Closes the gap {@link QueryCommandSqlColumnAliasIntegrationTest} leaves
 * open: that test proves the bug table #16 fix ({@code SELECT col AS
 * alias} no longer silently dropped) against local fixtures only. This is
 * the first run of that fix against a real MinIO cluster -- same opt-in
 * {@code MINIO_*} env-var gate as every other MinIO integration test in
 * this project.
 */
class QueryCommandSqlColumnAliasMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO column-alias test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO column-alias test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO column-alias test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-column-alias-minio-test/" + UUID.randomUUID();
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

    /** mastery (Delta, remote): slug(string), answers(long). */
    private void buildMastery(String uri) throws Exception {
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field answers = new Field("answers", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(slug, answers));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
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
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    /** concepts (Delta, remote): id(long), slug(string). mastery_join (Delta, remote): concept_id(long), slug(string). */
    private void buildConceptsAndMasteryJoin(String conceptsUri, String masteryJoinUri) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field slug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema conceptsSchema = new Schema(List.of(id, slug));
        TableLocation conceptsLocation = TableLocation.forRemote(conceptsUri, conf);
        new TableCreator().createTable(conceptsLocation, conceptsSchema, List.of(), null);

        Field conceptId = new Field("concept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field joinSlug = new Field("slug", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema masteryJoinSchema = new Schema(List.of(conceptId, joinSlug));
        TableLocation masteryJoinLocation = TableLocation.forRemote(masteryJoinUri, conf);
        new TableCreator().createTable(masteryJoinLocation, masteryJoinSchema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(conceptsSchema, allocator)) {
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
            CommitWriter.forLocationSingleWriterOnly(conceptsLocation).appendBatch(batch, Map.of());
        }
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(masteryJoinSchema, allocator)) {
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
            CommitWriter.forLocationSingleWriterOnly(masteryJoinLocation).appendBatch(batch, Map.of());
        }
    }

    @Test
    void plainSelect_realMinioBackedDeltaTable_withColumnAlias_showsAliasAsHeader() throws Exception {
        String masteryUri = testRootUri + "/mastery";
        buildMastery(masteryUri);
        TableCatalog.atDefaultLocation().register("mastery", masteryUri);

        QueryCommand.run(new String[] {"--sql", "SELECT slug AS s, answers AS a FROM mastery"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("s | a"), output);
        assertFalse(output.contains("slug | answers"), output);
        assertTrue(output.contains("algebra | 10"), output);
        assertTrue(output.contains("geometry | 20"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }

    @Test
    void join_realMinioBackedDeltaTables_withColumnAlias_avoidsCollision() throws Exception {
        String conceptsUri = testRootUri + "/concepts";
        String masteryJoinUri = testRootUri + "/mastery_join";
        buildConceptsAndMasteryJoin(conceptsUri, masteryJoinUri);
        TableCatalog.atDefaultLocation().register("concepts", conceptsUri);
        TableCatalog.atDefaultLocation().register("mastery_join", masteryJoinUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.slug, b.slug AS other FROM concepts a JOIN mastery_join b ON a.id = b.concept_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("a.slug | other"), output);
        assertFalse(output.contains("a.slug | b.slug"), output);
        assertTrue(output.contains("algebra | algebra-m"), output);
        assertTrue(output.contains("geometry | geometry-m"), output);
        assertTrue(output.contains("2 row(s)"), output);
    }
}
