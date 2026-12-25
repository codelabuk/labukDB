package com.labuk.labukdb.cli;

import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.MinioConfiguration;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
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
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Bug table #13: {@code --sql ... ORDER BY} against a real MinIO-backed
 * table with <em>more files than {@link
 * com.labuk.labukdb.core.execution.SpillableSortExecutor#MIN_FILES_FOR_SPILL}</em>
 * -- the one gap {@link QueryCommandSqlMinioIntegrationTest}'s own {@code
 * sqlOrderByLimit_...} case doesn't cover, since its two-commit fixture
 * never crosses the spill threshold and so never actually routes through
 * {@code SpillableSortExecutor} at all. Six separate commits (six real
 * remote files) both with and without a {@code LIMIT}, confirming the
 * rewritten streaming-merge path (see that class's own javadoc) still
 * returns the correct global order end-to-end against real MinIO, not
 * just against local temp files the way {@link
 * SpillableSortExecutorStreamingMergeTest} already does in {@code
 * labukdb-core}.
 */
class QueryCommandSqlSpillSortMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private String originalUserHome;
    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void checkPreconditionsAndConnect(@TempDir java.nio.file.Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());
        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();
        System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8));

        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO spill-sort test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO spill-sort test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO spill-sort test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-spill-sort-test/" + UUID.randomUUID();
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
    }

    /** Six separate commits (six real remote files), each a scattered handful of values, so the true global order only emerges by merging across all six -- never by reading any single file straight through. */
    private void buildSixFileFixture() throws Exception {
        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(amount));
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        long[][] files = {
                {0, 6, 12, 18, 24, 30, 36, 42, 48, 54},
                {1, 7, 13, 19, 25, 31, 37, 43, 49, 55},
                {2, 8, 14, 20, 26, 32, 38, 44, 50, 56},
                {3, 9, 15, 21, 27, 33, 39, 45, 51, 57},
                {4, 10, 16, 22, 28, 34, 40, 46, 52, 58},
                {5, 11, 17, 23, 29, 35, 41, 47, 53, 59},
        };
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (long[] values : files) {
                try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                    batch.allocateNew();
                    BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
                    for (int i = 0; i < values.length; i++) {
                        amountVector.setSafe(i, values[i]);
                    }
                    batch.setRowCount(values.length);
                    writer.appendBatch(batch, Map.of());
                }
            }
        }
    }

    @Test
    void sqlOrderByNoLimit_sixRealMinioFiles_crossesSpillThreshold_returnsGlobalOrder() throws Exception {
        buildSixFileFixture();
        TableCatalog.atDefaultLocation().register("spill_sort_tbl", testRootUri);

        QueryCommand.run(new String[] {"--sql", "SELECT amount FROM spill_sort_tbl ORDER BY amount ASC"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        List<String> dataLines = output.lines()
                .dropWhile(line -> !line.startsWith("---"))
                .skip(1)
                .takeWhile(line -> !line.isBlank())
                .toList();
        List<String> expected = java.util.stream.LongStream.range(0, 60).mapToObj(Long::toString).toList();
        assertEquals(expected, dataLines,
                "must return every row in correct global ascending order across all six real-MinIO files: " + output);
        assertTrue(output.contains("60 row(s)"), output);
    }

    @Test
    void sqlOrderByLimit_sixRealMinioFiles_crossesSpillThreshold_returnsGlobalTopN() throws Exception {
        buildSixFileFixture();
        TableCatalog.atDefaultLocation().register("spill_sort_tbl", testRootUri);

        QueryCommand.run(new String[] {"--sql", "SELECT amount FROM spill_sort_tbl ORDER BY amount DESC LIMIT 5"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        List<String> dataLines = output.lines()
                .dropWhile(line -> !line.startsWith("---"))
                .skip(1)
                .takeWhile(line -> !line.isBlank())
                .toList();
        assertEquals(List.of("59", "58", "57", "56", "55"), dataLines,
                "must return the true global top-5 across all six real-MinIO files: " + output);
        assertTrue(output.contains("5 row(s)"), output);
    }
}
