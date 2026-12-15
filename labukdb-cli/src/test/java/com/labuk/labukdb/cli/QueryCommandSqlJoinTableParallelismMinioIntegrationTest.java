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

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #70 against a real MinIO cluster: {@link
 * QueryCommandSqlJoinTableParallelismIntegrationTest} already proves the
 * deadlock-avoidance property (table-level and file-level parallelism
 * sharing one pool) locally; this is the first run of the new {@code
 * materializeJoinTablesInParallel} path reading every joined table's
 * files over the network from a real MinIO cluster instead of local
 * disk, confirming correctness holds there too. Same opt-in {@code
 * MINIO_*} env-var gate as every other MinIO integration test in this
 * project.
 */
class QueryCommandSqlJoinTableParallelismMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO join-table-parallelism test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO join-table-parallelism test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO join-table-parallelism test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-join-table-parallelism-minio-test/" + UUID.randomUUID();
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

    /**
     * id(long), v(long) -- written as 2 separate remote commits, so this
     * table's own materialization also exercises #42's per-table parallel
     * file decode, not just #70's across-table parallelism.
     */
    private void buildTable(String uri, long matchingId, long paddingId, long value) throws Exception {
        Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field vField = new Field("v", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(idField, vField));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        long[] ids = {matchingId, paddingId};
        for (long id : ids) {
            try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                batch.allocateNew();
                ((BigIntVector) batch.getVector("id")).setSafe(0, id);
                ((BigIntVector) batch.getVector("v")).setSafe(0, value);
                batch.setRowCount(1);
                writer.appendBatch(batch, Map.of());
            }
        }
    }

    @Test
    void fourWayJoin_againstRealMinioBackedTables_materializesTablesInParallelAndStaysCorrect() throws Exception {
        String hubUri = testRootUri + "/hub";
        String spoke0Uri = testRootUri + "/spoke0";
        String spoke1Uri = testRootUri + "/spoke1";
        String spoke2Uri = testRootUri + "/spoke2";

        buildTable(hubUri, 1, 9_000_000L, 0);
        buildTable(spoke0Uri, 1, 9_000_001L, 100);
        buildTable(spoke1Uri, 1, 9_000_002L, 200);
        buildTable(spoke2Uri, 1, 9_000_003L, 300);

        TableCatalog.atDefaultLocation().register("hub", hubUri);
        TableCatalog.atDefaultLocation().register("spoke0", spoke0Uri);
        TableCatalog.atDefaultLocation().register("spoke1", spoke1Uri);
        TableCatalog.atDefaultLocation().register("spoke2", spoke2Uri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT hub.id, s0.v, s1.v, s2.v FROM hub "
                        + "JOIN spoke0 s0 ON hub.id = s0.id "
                        + "JOIN spoke1 s1 ON hub.id = s1.id "
                        + "JOIN spoke2 s2 ON hub.id = s2.id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("100"), output);
        assertTrue(output.contains("200"), output);
        assertTrue(output.contains("300"), output);
        assertTrue(output.contains("1 row(s)"), output);
    }
}
