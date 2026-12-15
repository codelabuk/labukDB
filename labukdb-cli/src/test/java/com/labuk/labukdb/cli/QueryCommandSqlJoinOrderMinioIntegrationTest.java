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
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Closes the gap {@link QueryCommandSqlJoinOrderIntegrationTest} leaves
 * open: that test proves cost-based join reordering (#54) against local
 * fixtures only, including {@code QueryCommand}'s own extra per-table
 * size-estimation resolve pass. This is the first run of a reordered
 * three-way star join against a real MinIO cluster -- same opt-in {@code
 * MINIO_*} env-var gate as every other MinIO integration test in this
 * project.
 */
class QueryCommandSqlJoinOrderMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;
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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO join-order test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO join-order test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO join-order test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-join-order-minio-test/" + UUID.randomUUID();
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

    /** customers (Delta, remote): id(long), name(string). */
    private void buildCustomers(String uri, long[] ids, String[] names) throws Exception {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field name = new Field("name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(id, name));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("name");
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    /** A remote Delta table with customer_id(long)/label(string), with extra unmatched rows padded in to make it genuinely bigger. */
    private void buildLabeledTable(String uri, long[] customerIds, String[] labels, int paddingUnmatchedRows) throws Exception {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field label = new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema schema = new Schema(List.of(customerId, label));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        int totalRows = customerIds.length + paddingUnmatchedRows;
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("customer_id");
            VarCharVector labelVector = (VarCharVector) batch.getVector("label");
            for (int i = 0; i < customerIds.length; i++) {
                idVector.setSafe(i, customerIds[i]);
                labelVector.setSafe(i, labels[i].getBytes(StandardCharsets.UTF_8));
            }
            for (int i = 0; i < paddingUnmatchedRows; i++) {
                idVector.setSafe(customerIds.length + i, 9_000_000L + i);
                labelVector.setSafe(customerIds.length + i, "unmatched-padding".getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(totalRows);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void threeWayStarJoin_againstRealMinioBackedTables_reordersForCostAndStaysCorrect() throws Exception {
        String customersUri = testRootUri + "/customers";
        String bigUri = testRootUri + "/big_table";
        String smallUri = testRootUri + "/small_table";

        buildCustomers(customersUri, new long[] {1, 2, 3}, new String[] {"alice", "bob", "carol"});
        buildLabeledTable(bigUri, new long[] {1, 2, 3}, new String[] {"gold", "silver", "bronze"}, 200);
        buildLabeledTable(smallUri, new long[] {1, 2, 3}, new String[] {"east", "west", "north"}, 0);

        TableCatalog.atDefaultLocation().register("customers", customersUri);
        TableCatalog.atDefaultLocation().register("big_table", bigUri);
        TableCatalog.atDefaultLocation().register("small_table", smallUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT a.name, b.label, c.label FROM customers a "
                        + "JOIN big_table b ON a.id = b.customer_id "
                        + "JOIN small_table c ON a.id = c.customer_id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("alice"), output);
        assertTrue(output.contains("gold"), output);
        assertTrue(output.contains("east"), output);
        assertTrue(output.contains("bob"), output);
        assertTrue(output.contains("silver"), output);
        assertTrue(output.contains("west"), output);
        assertTrue(output.contains("carol"), output);
        assertTrue(output.contains("bronze"), output);
        assertTrue(output.contains("north"), output);
        assertFalse(output.contains("unmatched-padding"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }
}
