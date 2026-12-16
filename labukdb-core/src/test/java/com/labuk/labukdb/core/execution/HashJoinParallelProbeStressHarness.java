package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.planner.ComparisonOp;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same
 * convention as {@link OperatorParallelismStressHarness}. Status-table
 * item #72's real production code path is only ever the parallel one
 * above {@code HashJoinOperator.MIN_PROBE_ROWS_FOR_PARALLEL_PROBE}, so
 * there's no separate unmodified sequential method left to call for a
 * "before" baseline the way #71's harness could (that operator's
 * original single-pass loop <em>is</em> this one, just always run with
 * {@code chunkCount == 1} -- see that class's own top-level javadoc for
 * why reusing one algorithm at N=1 was the deliberate design, not an
 * oversight).
 *
 * <b>First version of this harness compared one single big call against
 * many small separate calls, and reported a wildly superlinear ~16x
 * speedup on a 4-core machine -- caught as not a real result, not
 * reported as one.</b> That comparison was unfair: {@code join()}
 * rebuilds its build-side index from scratch on every call, so splitting
 * the same total probe-row count across many small calls also pays the
 * (fixed, per-call) index-build cost many times over, inflating the
 * "sequential" arm with cost that has nothing to do with probe
 * chunking. Fixed by using {@code HashJoinOperator}'s package-visible
 * {@code forcedChunkCountForTesting} test hook to run the exact same
 * single {@code join()} call -- one index build, one total probe row
 * count -- once with {@code chunkCount} forced to 1 and once forced to
 * the real core count, isolating the probe-chunking change alone.
 *
 * Not part of {@code mvn test}. Run directly, e.g.:
 * {@code mvn -pl labukdb-core test-compile exec:java -Dexec.mainClass=com.labuk.labukdb.core.execution.HashJoinParallelProbeStressHarness -Dexec.classpathScope=test}
 */
public final class HashJoinParallelProbeStressHarness {

    private static final int BUILD_ROWS = 100_000;
    private static final int TOTAL_PROBE_ROWS = 5_000_000;
    private static final int ITERATIONS = 5;

    public static void main(String[] args) {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot customers = customersBatch(allocator);
             VectorSchemaRoot orders = ordersBatch(allocator, TOTAL_PROBE_ROWS)) {

            report("plain equi-join, no residual", orders, customers, List.of(), allocator);

            // A residual forces residualsSatisfied's extra per-candidate
            // comparison work on every match -- the scenario this item's
            // own design reasoning expects to benefit more from
            // parallelizing the probe loop than a bare equi-lookup does.
            List<ResidualCondition> residual = List.of(new ResidualCondition("customer_id", ComparisonOp.GTE, "id"));
            report("equi-join + one residual condition", orders, customers, residual, allocator);
        }
    }

    private static void report(String label, VectorSchemaRoot orders, VectorSchemaRoot customers,
                                 List<ResidualCondition> residuals, BufferAllocator allocator) {
        long sequentialTotalNanos = timeJoins(orders, customers, residuals, allocator, 1);
        long parallelTotalNanos = timeJoins(orders, customers, residuals, allocator, Runtime.getRuntime().availableProcessors());

        double sequentialMsPerCall = sequentialTotalNanos / 1_000_000.0 / ITERATIONS;
        double parallelMsPerCall = parallelTotalNanos / 1_000_000.0 / ITERATIONS;
        System.out.printf("%s, %,d total probe rows against a %,d-row build side (%d cores): "
                        + "chunkCount=1 %.1f ms, chunkCount=cores %.1f ms, speedup %.2fx%n",
                label, TOTAL_PROBE_ROWS, BUILD_ROWS, Runtime.getRuntime().availableProcessors(),
                sequentialMsPerCall, parallelMsPerCall, sequentialMsPerCall / parallelMsPerCall);
    }

    private static long timeJoins(VectorSchemaRoot orders, VectorSchemaRoot customers, List<ResidualCondition> residuals,
                                   BufferAllocator allocator, int forcedChunkCount) {
        long totalNanos = 0;
        for (int iter = 0; iter < ITERATIONS; iter++) {
            HashJoinOperator operator = new HashJoinOperator();
            operator.forcedChunkCountForTesting = forcedChunkCount;
            long start = System.nanoTime();
            try (VectorSchemaRoot result = operator.join(JoinType.INNER,
                    orders, List.of("customer_id"), "o", customers, List.of("id"), "c",
                    false, residuals, allocator)) {
                if (result.getRowCount() < 0) throw new AssertionError(); // defeat dead-code elimination
            }
            totalNanos += System.nanoTime() - start;
        }
        return totalNanos;
    }

    private static VectorSchemaRoot customersBatch(BufferAllocator allocator) {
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

    private static VectorSchemaRoot ordersBatch(BufferAllocator allocator, int rowCount) {
        Field customerId = new Field("customer_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(customerId)), allocator);
        root.allocateNew();
        BigIntVector idVector = (BigIntVector) root.getVector("customer_id");
        for (int i = 0; i < rowCount; i++) {
            idVector.setSafe(i, i % BUILD_ROWS); // every probe row matches exactly one build row
        }
        root.setRowCount(rowCount);
        return root;
    }
}
