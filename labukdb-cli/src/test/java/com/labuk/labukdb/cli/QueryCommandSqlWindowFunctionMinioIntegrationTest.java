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
 * Closes the gap {@link QueryCommandSqlWindowFunctionIntegrationTest} leaves
 * open: that test proves the window-function wiring (translator + widened
 * column pruning + {@code WindowFunctionOperator} + the {@code ORDER BY}/
 * {@code LIMIT} execution-order fix) against local fixtures only. This is
 * the first {@code --sql} window-function run against a real MinIO
 * cluster -- same opt-in {@code MINIO_*} env-var gate as every other MinIO
 * integration test in this project.
 */
class QueryCommandSqlWindowFunctionMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO window-function test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO window-function test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO window-function test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-window-function-minio-test/" + UUID.randomUUID();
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

    /** sales (Delta, remote): service(string), amount(long). */
    private static final Schema SALES_SCHEMA = new Schema(List.of(
            new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private void createSalesTable(String uri) throws Exception {
        new TableCreator().createTable(TableLocation.forRemote(uri, conf), SALES_SCHEMA, List.of(), null);
    }

    /** One {@code appendBatch} call -- one separate data file, same convention as every other append-only MinIO fixture helper in this session. */
    private void appendSales(String uri, String[] services, long[] amounts) throws Exception {
        TableLocation location = TableLocation.forRemote(uri, conf);
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(SALES_SCHEMA, allocator)) {
            batch.allocateNew();
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < services.length; i++) {
                serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(services.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realMinioBackedDeltaTable_rankingAndAggregateWindow_overTwoSeparateAppendedFiles() throws Exception {
        String salesUri = testRootUri + "/sales";
        createSalesTable(salesUri);
        // Two separate appendBatch calls -- two separate files, proving
        // the window function is computed over the full combined result
        // across files, not just within one file's own batch.
        appendSales(salesUri, new String[] {"a", "a"}, new long[] {100, 300});
        appendSales(salesUri, new String[] {"b", "b"}, new long[] {50, 150});
        TableCatalog.atDefaultLocation().register("sales", salesUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount, ROW_NUMBER() OVER (PARTITION BY service ORDER BY amount DESC) AS rn, "
                        + "SUM(amount) OVER (PARTITION BY service) AS total FROM sales"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("service | amount | rn | total"), output);
        assertTrue(output.contains("a | 300 | 1 | 400.0"), output);
        assertTrue(output.contains("a | 100 | 2 | 400.0"), output);
        assertTrue(output.contains("b | 150 | 1 | 200.0"), output);
        assertTrue(output.contains("b | 50 | 2 | 200.0"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }

    @Test
    void realMinioBackedDeltaTable_orderByWindowAliasPlusLimit_appliesAfterWindowFunctionComputesOverTheFullSet() throws Exception {
        String salesUri = testRootUri + "/sales";
        createSalesTable(salesUri);
        appendSales(salesUri, new String[] {"a", "a", "b", "b"}, new long[] {100, 300, 50, 150});
        TableCatalog.atDefaultLocation().register("sales", salesUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT service, amount, ROW_NUMBER() OVER (PARTITION BY service ORDER BY amount DESC) AS rn "
                        + "FROM sales ORDER BY rn LIMIT 2"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("2 row(s)"), output);
        assertTrue(output.contains("a | 300 | 1"), output);
        assertTrue(output.contains("b | 150 | 1"), output);
    }
}
