package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.format.DeltaTableFormat;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.planner.RowCountEstimator;
import com.labuk.labukdb.core.query.SqlQuery;
import com.labuk.labukdb.core.query.SqlQueryTranslator;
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

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #41, live-MinIO pass: proves the real
 * write-stats-then-read-estimate round trip {@link
 * com.labuk.labukdb.core.planner.FileStatsPruningRealWriteIntegrationTest}
 * already proves locally also holds against a real remote filesystem, not
 * just a local temp directory — same opt-in live-MinIO convention every
 * other test in this project uses. The JSON-parsing core ({@link
 * RowCountEstimator}) and the remote commit-log read path are each already
 * proven independently elsewhere; this is the one thing neither of those
 * proves by itself: that {@link LogicalPlanExecutor#resolve} actually wires
 * real {@code numRecords} stats, written by a real {@code CommitWriter}
 * commit against MinIO, all the way through to {@code
 * ResolvedScan.estimatedRowCount()}.
 */
class RowCountEstimationMinioIntegrationTest {

    private FileSystem fileSystem;
    private Path testRoot;
    private Configuration conf;
    private String testRootUri;
    private BufferAllocator allocator;

    @BeforeEach
    void checkPreconditionsAndConnect() throws Exception {
        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set -- skipping live MinIO row-count test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set -- skipping live MinIO row-count test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set -- skipping live MinIO row-count test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        allocator = new RootAllocator(Long.MAX_VALUE);
        conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-row-count-estimator-minio-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
        if (allocator != null) {
            allocator.close();
        }
    }

    private void appendAmounts(TableLocation location, long[] amounts) throws Exception {
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(amount));
        try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < amounts.length; i++) {
                amountVector.setSafe(i, amounts[i]);
            }
            batch.setRowCount(amounts.length);
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void resolve_realCommitsOverMinio_estimatedRowCountSumsRealNumRecords() throws Exception {
        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        new TableCreator().createTable(location, new Schema(List.of(amount)), List.of(), null);

        appendAmounts(location, new long[] {1, 2, 3, 4, 5});   // file A: 5 rows
        appendAmounts(location, new long[] {100, 101, 102});  // file B: 3 rows

        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan,
                new DeltaTableFormat(location), location, null, null);

        assertEquals(2, resolved.files().size());
        assertEquals(8, resolved.estimatedRowCount(),
                "5 (file A) + 3 (file B), from real numRecords written by CommitWriter against live MinIO");
        assertNotEquals(RowCountEstimator.UNKNOWN, resolved.estimatedRowCount());
    }
}
