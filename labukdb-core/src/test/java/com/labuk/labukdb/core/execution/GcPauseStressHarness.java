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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same convention
 * as {@link OperatorBenchmark}, but that class only ever exercises each
 * operator's cheap single-primitive-key fast path. This harness forces the
 * boxed path instead (composite/VARCHAR keys), on {@link RowDeduplicator}
 * (no fast path at all), {@link AggregateOperator}, {@link
 * HashJoinOperator}, and {@link WindowFunctionOperator} (also no fast path
 * at all), looping until a wall-clock deadline rather than a fixed row
 * count -- a single invocation finishes before enough garbage accumulates
 * for a real GC cycle to be worth measuring; sustained, repeated allocation
 * over tens of seconds is what status-table item #38 (GC-pause measurement
 * under ZGC) actually needs. Not part of {@code mvn test}; run directly
 * with {@code -Xlog:gc*} and the desired {@code -XX:+Use...GC} flag set on
 * the command line -- see {@code docs/GC_PAUSE_MEASUREMENT.md} for the
 * exact invocations used and the resulting numbers.
 *
 * <b>Status-table item #40 (boxed-path audit) follow-up:</b> the four
 * VARCHAR-keyed methods below are left exactly as they were for #38's
 * baseline -- they now exercise the new Phase B VARCHAR fast paths
 * instead of the old boxed path (every one of them uses only VARCHAR
 * group/join/partition columns), so re-running this same harness
 * unchanged already measures Phase B's effect. {@link
 * #runAggregateCompositeLongFastPathIteration} is new: a 2-column
 * all-{@code BigIntVector} {@code GROUP BY} that was impossible to
 * fast-path before #40 and uses the new Phase A composite-long-key path
 * now, isolating that specific improvement.
 */
public final class GcPauseStressHarness {

    private static final int ROWS_PER_ITERATION = 20_000;
    private static final int DISTINCT_GROUPS = 40;

    public static void main(String[] args) {
        long seconds = args.length > 0 ? Long.parseLong(args[0]) : 60;
        Instant deadline = Instant.now().plus(Duration.ofSeconds(seconds));
        long iterations = 0;

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            while (Instant.now().isBefore(deadline)) {
                runRowDeduplicatorIteration(allocator);
                runAggregateBoxedIteration(allocator);
                runHashJoinBoxedIteration(allocator);
                runWindowFunctionIteration(allocator);
                runAggregateCompositeLongFastPathIteration(allocator);
                iterations++;
            }
        }

        System.out.printf("Completed %,d full iterations in %ds%n", iterations, seconds);
    }

    /** service(varchar), region(varchar), amount(long) -- VARCHAR columns force every operator below off its fast path. */
    private static VectorSchemaRoot buildBatch(BufferAllocator allocator) {
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field region = new Field("region", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(service, region, amount));

        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator);
        batch.allocateNew();
        VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
        VarCharVector regionVector = (VarCharVector) batch.getVector("region");
        BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
        for (int i = 0; i < ROWS_PER_ITERATION; i++) {
            int group = i % DISTINCT_GROUPS;
            serviceVector.setSafe(i, ("svc-" + group).getBytes(StandardCharsets.UTF_8));
            regionVector.setSafe(i, ("region-" + (group % 7)).getBytes(StandardCharsets.UTF_8));
            amountVector.setSafe(i, i);
        }
        batch.setRowCount(ROWS_PER_ITERATION);
        return batch;
    }

    private static void runRowDeduplicatorIteration(BufferAllocator allocator) {
        try (VectorSchemaRoot batch = buildBatch(allocator);
             VectorSchemaRoot result = new RowDeduplicator().deduplicate(batch, allocator)) {
            // result discarded -- the point is the garbage generated getting here.
        }
    }

    /** Two-column GROUP BY (service, region) forces AggregateOperator off its single-primitive-column fast path. */
    private static void runAggregateBoxedIteration(BufferAllocator allocator) {
        try (VectorSchemaRoot batch = buildBatch(allocator);
             VectorSchemaRoot result = new AggregateOperator().aggregate(
                     List.of(batch), List.of("service", "region"),
                     List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                     allocator)) {
        }
    }

    /** VARCHAR join key on both sides forces HashJoinOperator off its long-encodable fast path. */
    private static void runHashJoinBoxedIteration(BufferAllocator allocator) {
        try (VectorSchemaRoot left = buildBatch(allocator);
             VectorSchemaRoot right = buildBatch(allocator);
             VectorSchemaRoot result = new HashJoinOperator().join(JoinType.INNER,
                     left, List.of("service"), "a", right, List.of("service"), "b",
                     false, List.of(), allocator)) {
        }
    }

    /** No fast path exists for this operator at all -- PARTITION BY + ORDER BY exercises extractKey repeatedly per row. */
    private static void runWindowFunctionIteration(BufferAllocator allocator) {
        WindowFunctionSpec spec = new WindowFunctionSpec(WindowFunction.SUM, "amount",
                List.of("service"), List.of(new SortKey("amount", true)), "running_total");
        try (VectorSchemaRoot batch = buildBatch(allocator);
             VectorSchemaRoot result = new WindowFunctionOperator().apply(
                     batch, List.of("service", "region", "amount"), List.of(spec), allocator)) {
        }
    }

    /** region_id(long), tier_id(long), amount(long) -- a composite GROUP BY key that only #40's new Phase A fast path can take without boxing. */
    private static VectorSchemaRoot buildLongKeyBatch(BufferAllocator allocator) {
        Field region = new Field("region_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field tier = new Field("tier_id", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(region, tier, amount));

        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator);
        batch.allocateNew();
        BigIntVector regionVector = (BigIntVector) batch.getVector("region_id");
        BigIntVector tierVector = (BigIntVector) batch.getVector("tier_id");
        BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
        for (int i = 0; i < ROWS_PER_ITERATION; i++) {
            int group = i % DISTINCT_GROUPS;
            regionVector.setSafe(i, group);
            tierVector.setSafe(i, group % 7);
            amountVector.setSafe(i, i);
        }
        batch.setRowCount(ROWS_PER_ITERATION);
        return batch;
    }

    /** Two-column all-long-encodable GROUP BY (region_id, tier_id) -- status-table item #40's new composite-long-key fast path, previously impossible to reach without this change. */
    private static void runAggregateCompositeLongFastPathIteration(BufferAllocator allocator) {
        try (VectorSchemaRoot batch = buildLongKeyBatch(allocator);
             VectorSchemaRoot result = new AggregateOperator().aggregate(
                     List.of(batch), List.of("region_id", "tier_id"),
                     List.of(new AggregateSpec("amount", AggregateFunction.SUM, "total")),
                     allocator)) {
        }
    }

    private GcPauseStressHarness() {
    }
}
