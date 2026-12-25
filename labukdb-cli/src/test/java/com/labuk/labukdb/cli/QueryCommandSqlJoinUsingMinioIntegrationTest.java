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
 * Closes the gap {@link QueryCommandSqlJoinUsingIntegrationTest} leaves
 * open: that test proves the bug table #17 fix ({@code JOIN ... USING}
 * no longer raw-crashes) against local fixtures only. This is the first
 * run of that fix against a real MinIO cluster -- same opt-in {@code
 * MINIO_*} env-var gate as every other MinIO integration test here.
 */
class QueryCommandSqlJoinUsingMinioIntegrationTest {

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
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO JOIN USING test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO JOIN USING test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO JOIN USING test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-cli-join-using-minio-test/" + UUID.randomUUID();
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

    /** depts (Delta, remote): dept_id(long), dept_name(string). emps (Delta, remote): dept_id(long), emp_name(string). */
    private void buildDeptsAndEmps(String deptsUri, String empsUri) throws Exception {
        Field deptId = new Field("dept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field deptName = new Field("dept_name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema deptsSchema = new Schema(List.of(deptId, deptName));
        TableLocation deptsLocation = TableLocation.forRemote(deptsUri, conf);
        new TableCreator().createTable(deptsLocation, deptsSchema, List.of(), null);

        Field empDeptId = new Field("dept_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field empName = new Field("emp_name", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Schema empsSchema = new Schema(List.of(empDeptId, empName));
        TableLocation empsLocation = TableLocation.forRemote(empsUri, conf);
        new TableCreator().createTable(empsLocation, empsSchema, List.of(), null);

        try (VectorSchemaRoot batch = VectorSchemaRoot.create(deptsSchema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("dept_id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("dept_name");
            long[] ids = {1, 2};
            String[] names = {"eng", "sales"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(deptsLocation).appendBatch(batch, Map.of());
        }
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(empsSchema, allocator)) {
            batch.allocateNew();
            BigIntVector idVector = (BigIntVector) batch.getVector("dept_id");
            VarCharVector nameVector = (VarCharVector) batch.getVector("emp_name");
            long[] ids = {1, 2, 1};
            String[] names = {"Alice", "Bob", "Carol"};
            for (int i = 0; i < ids.length; i++) {
                idVector.setSafe(i, ids[i]);
                nameVector.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
            }
            batch.setRowCount(ids.length);
            CommitWriter.forLocationSingleWriterOnly(empsLocation).appendBatch(batch, Map.of());
        }
    }

    @Test
    void joinUsing_realMinioBackedDeltaTables_worksLikeTheEquivalentOnClause() throws Exception {
        String deptsUri = testRootUri + "/depts";
        String empsUri = testRootUri + "/emps";
        buildDeptsAndEmps(deptsUri, empsUri);
        TableCatalog.atDefaultLocation().register("depts", deptsUri);
        TableCatalog.atDefaultLocation().register("emps", empsUri);

        QueryCommand.run(new String[] {"--sql",
                "SELECT e.emp_name, d.dept_name FROM emps e JOIN depts d USING (dept_id) ORDER BY e.emp_name"});

        String output = capturedOut.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("e.emp_name | d.dept_name"), output);
        assertTrue(output.contains("Alice | eng"), output);
        assertTrue(output.contains("Bob | sales"), output);
        assertTrue(output.contains("Carol | eng"), output);
        assertTrue(output.contains("3 row(s)"), output);
    }
}
