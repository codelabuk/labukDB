package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Status-table item #72: the real, at-scale regression coverage for the
 * parallel-probe path {@link HashJoinOperatorTest}'s small fixtures never
 * reach (every join there stays under {@code
 * HashJoinOperator.MIN_PROBE_ROWS_FOR_PARALLEL_PROBE}, so it only ever
 * exercises {@code chunkCount == 1}). Fixture is engineered so every
 * expected count and row-by-row outcome is directly computable, not
 * re-derived via a second implementation of the same algorithm:
 *
 * <p>Build (customers): ids {@code [0, 9999]}, 10,000 rows.
 * Probe (orders): 150,000 rows, {@code customer_id = 5000 + (i % 15000)}
 * for row {@code i} -- so every one of the 15,000 distinct values in
 * {@code [5000, 19999]} appears in exactly 10 probe rows.
 * <ul>
 *   <li>Probe values {@code [5000, 9999]} (5,000 distinct values x 10 =
 *   50,000 rows) match a build row.</li>
 *   <li>Probe values {@code [10000, 19999]} (10,000 x 10 = 100,000 rows)
 *   match nothing (build only covers up to 9999).</li>
 *   <li>Build ids {@code [0, 4999]} (5,000 rows) never appear anywhere in
 *   the probe side at all -- the fixture's only unmatched <em>build</em>
 *   rows, there specifically to exercise FULL's second pass merging
 *   every chunk's own local matched-row bitset correctly.</li>
 * </ul>
 */
class HashJoinOperatorParallelProbeTest {

    private static final int BUILD_ROWS = 10_000;
    private static final int PROBE_ROWS = 150_000;
    private static final int PROBE_VALUE_SPACE = 15_000;
    private static final int PROBE_VALUE_OFFSET = 5_000;

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        assumeTrue(Runtime.getRuntime().availableProcessors() > 1,
                "needs more than one core to actually exercise the parallel probe path");
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    private VectorSchemaRoot customersBatch() {
        Field id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(id, region)), allocator);
        root.allocateNew();
        BigIntVector idVector = (BigIntVector) root.getVector("id");
        VarCharVector regionVector = (VarCharVector) root.getVector("region");
        for (int i = 0; i < BUILD_ROWS; i++) {
            idVector.setSafe(i, i);
            regionVector.setSafe(i, ("R" + i).getBytes(StandardCharsets.UTF_8));
        }
        root.setRowCount(BUILD_ROWS);
        return root;
    }

    private VectorSchemaRoot ordersBatch() {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(customerId)), allocator);
        root.allocateNew();
        BigIntVector idVector = (BigIntVector) root.getVector("customer_id");
        for (int i = 0; i < PROBE_ROWS; i++) {
            idVector.setSafe(i, PROBE_VALUE_OFFSET + (i % PROBE_VALUE_SPACE));
        }
        root.setRowCount(PROBE_ROWS);
        return root;
    }

    @Test
    void innerJoin_atScale_matchesExactlyTheEngineeredOverlap() {
        try (VectorSchemaRoot orders = ordersBatch();
             VectorSchemaRoot customers = customersBatch();
             VectorSchemaRoot result = new HashJoinOperator().join(JoinType.INNER,
                     orders, List.of("customer_id"), "o", customers, List.of("id"), "c",
                     false, List.of(), allocator)) {

            // Exactly the probe rows whose value falls in [5000, 9999] (the overlap with build).
            int expectedMatches = (10_000 - PROBE_VALUE_OFFSET) * (PROBE_ROWS / PROBE_VALUE_SPACE);
            assertEquals(expectedMatches, result.getRowCount());

            BigIntVector resultCustomerId = (BigIntVector) result.getVector("o.customer_id");
            VarCharVector resultRegion = (VarCharVector) result.getVector("c.region");
            for (int r = 0; r < result.getRowCount(); r++) {
                long customerId = resultCustomerId.get(r);
                assertTrue(customerId >= PROBE_VALUE_OFFSET && customerId < 10_000,
                        "INNER must only emit rows actually inside the overlap");
                assertEquals("R" + customerId, new String(resultRegion.get(r), StandardCharsets.UTF_8));
            }
        }
    }

    @Test
    void leftJoin_atScale_preservesEveryProbeRowInExactOriginalOrder() {
        try (VectorSchemaRoot orders = ordersBatch();
             VectorSchemaRoot customers = customersBatch();
             VectorSchemaRoot result = new HashJoinOperator().join(JoinType.LEFT,
                     orders, List.of("customer_id"), "o", customers, List.of("id"), "c",
                     false, List.of(), allocator)) {

            // LEFT never drops or reorders a probe row -- this is the direct
            // proof that concatenating chunk-local outputs in chunk order
            // (not completion order) reproduces the pre-#72 row order exactly.
            assertEquals(PROBE_ROWS, result.getRowCount());

            BigIntVector originalProbeId = (BigIntVector) orders.getVector("customer_id");
            BigIntVector resultCustomerId = (BigIntVector) result.getVector("o.customer_id");
            VarCharVector resultRegion = (VarCharVector) result.getVector("c.region");
            for (int r = 0; r < PROBE_ROWS; r++) {
                assertEquals(originalProbeId.get(r), resultCustomerId.get(r), "row " + r + " out of order");
                long customerId = resultCustomerId.get(r);
                if (customerId < 10_000) {
                    assertEquals("R" + customerId, new String(resultRegion.get(r), StandardCharsets.UTF_8));
                } else {
                    assertTrue(resultRegion.isNull(r), "no build row has id " + customerId + " -- region must be null");
                }
            }
        }
    }

    @Test
    void fullJoin_atScale_includesTheNeverProbedBuildRowsExactlyOnce() {
        try (VectorSchemaRoot orders = ordersBatch();
             VectorSchemaRoot customers = customersBatch();
             VectorSchemaRoot result = new HashJoinOperator().join(JoinType.FULL,
                     orders, List.of("customer_id"), "o", customers, List.of("id"), "c",
                     false, List.of(), allocator)) {

            int expectedUnmatchedBuildRows = PROBE_VALUE_OFFSET; // build ids [0, 4999], never probed
            assertEquals(PROBE_ROWS + expectedUnmatchedBuildRows, result.getRowCount());

            BigIntVector resultCustomerId = (BigIntVector) result.getVector("o.customer_id");
            BigIntVector resultBuildId = (BigIntVector) result.getVector("c.id");
            int unmatchedBuildRowsSeen = 0;
            for (int r = 0; r < result.getRowCount(); r++) {
                if (resultCustomerId.isNull(r)) {
                    // FULL's second pass -- an unmatched build row, left side null-padded.
                    long buildId = resultBuildId.get(r);
                    assertTrue(buildId < PROBE_VALUE_OFFSET, "unmatched build id " + buildId + " should be < " + PROBE_VALUE_OFFSET);
                    unmatchedBuildRowsSeen++;
                }
            }
            assertEquals(expectedUnmatchedBuildRows, unmatchedBuildRowsSeen);
        }
    }

    @Test
    @Timeout(60)
    void calledFromWithinDecodeThreadPool_fallsBackToSequential_doesNotDeadlock() throws Exception {
        Callable<Integer> task = () -> {
            try (VectorSchemaRoot orders = ordersBatch();
                 VectorSchemaRoot customers = customersBatch();
                 VectorSchemaRoot result = new HashJoinOperator().join(JoinType.INNER,
                         orders, List.of("customer_id"), "o", customers, List.of("id"), "c",
                         false, List.of(), allocator)) {
                return result.getRowCount();
            }
        };
        Future<Integer> future = DecodeThreadPool.get().submit(task);
        int expectedMatches = (10_000 - PROBE_VALUE_OFFSET) * (PROBE_ROWS / PROBE_VALUE_SPACE);
        assertEquals(expectedMatches, future.get());
    }
}
