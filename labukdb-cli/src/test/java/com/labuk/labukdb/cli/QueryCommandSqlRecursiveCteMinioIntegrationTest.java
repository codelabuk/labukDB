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
 * {@code WITH RECURSIVE} (status-table #51) -- hierarchy traversal -- against
 * a real MinIO-backed table, through the CLI's {@code --sql} entry point.
 * Same opt-in {@code MINIO_*} gate and fixture-building pattern as {@link
 * QueryCommandSqlLateralJoinMinioIntegrationTest}, proving the recursive
 * branch's real-table side is genuinely re-resolved against remote object
 * storage each iteration, across multiple real files.
 */
class QueryCommandSqlRecursiveCteMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO WITH RECURSIVE test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO WITH RECURSIVE test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO WITH RECURSIVE test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-recursive-cte-minio-test/" + UUID.randomUUID();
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
     * employees (remote): id(long), manager_id(long) -- a 3-level
     * hierarchy under root sentinel manager_id=0 (id=1); id=2 and id=3
     * report to id=1; id=4 reports to id=2. Written as two separate
     * commits/files specifically to prove the recursive branch's
     * real-table side genuinely re-resolves against both remote files
     * each iteration, not just whichever file happened to be read first.
     */
    private String buildEmployees() throws Exception {
        String uri = testRootUri + "/employees";
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field managerId = new Field("manager_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(id, managerId));
        TableLocation location = TableLocation.forRemote(uri, conf);
        new TableCreator().createTable(location, schema, List.of(), null);

        CommitWriter writer = CommitWriter.forLocationSingleWriterOnly(location);
        try (VectorSchemaRoot batch1 = buildBatch(schema, new long[] {1, 2}, new long[] {0, 1})) {
            writer.appendBatch(batch1, Map.of());
        }
        try (VectorSchemaRoot batch2 = buildBatch(schema, new long[] {3, 4}, new long[] {1, 2})) {
            writer.appendBatch(batch2, Map.of());
        }
        return uri;
    }

    private VectorSchemaRoot buildBatch(Schema schema, long[] ids, long[] managerIds) {
        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator);
        batch.allocateNew();
        BigIntVector idVector = (BigIntVector) batch.getVector("id");
        BigIntVector managerIdVector = (BigIntVector) batch.getVector("manager_id");
        for (int i = 0; i < ids.length; i++) {
            idVector.setSafe(i, ids[i]);
            managerIdVector.setSafe(i, managerIds[i]);
        }
        batch.setRowCount(ids.length);
        return batch;
    }

    @Test
    void recursiveHierarchyTraversal_againstRealMinioBackedTable_combinesAcrossFilesAcrossIterations() throws Exception {
        String employeesUri = buildEmployees();
        TableCatalog.atDefaultLocation().register("employees", employeesUri);

        QueryCommand.run(new String[] {"--sql",
                "WITH RECURSIVE cte AS ("
                        + "SELECT id, manager_id FROM employees WHERE manager_id = 0 "
                        + "UNION ALL "
                        + "SELECT e.id, e.manager_id FROM employees e JOIN cte c ON e.manager_id = c.id"
                        + ") SELECT id, manager_id FROM cte ORDER BY id"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("id | manager_id"), output);
        assertTrue(output.contains("1 | 0"), output);
        assertTrue(output.contains("2 | 1"), output);
        assertTrue(output.contains("3 | 1"), output);
        assertTrue(output.contains("4 | 2"), output);
        assertTrue(output.contains("4 row(s)"), output);
    }
}
