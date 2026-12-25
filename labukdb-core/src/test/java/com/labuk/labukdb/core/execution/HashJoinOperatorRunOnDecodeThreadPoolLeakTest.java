package com.labuk.labukdb.core.execution;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Bug table #12: {@link HashJoinOperator#runOnDecodeThreadPool}'s old
 * catch block only closed chunks already retrieved before the first
 * failure -- any chunk that went on to finish successfully on its own
 * pool thread <em>after</em> that failure was caught was never retrieved
 * or closed, leaking its {@code VectorSchemaRoot}'s off-heap Arrow
 * buffers. Reproduces the exact timing: a later chunk's task deliberately
 * finishes (successfully) after an earlier chunk's task has already
 * failed, so the old code's early-breaking loop would never have reached
 * it.
 */
class HashJoinOperatorRunOnDecodeThreadPoolLeakTest {

    private static HashJoinOperator.ChunkResult oneRowChunkResult(BufferAllocator allocator) {
        Field x = new Field("x", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(x)), allocator);
        root.allocateNew();
        ((BigIntVector) root.getVector("x")).setSafe(0, 1L);
        root.setRowCount(1);
        return new HashJoinOperator.ChunkResult(root, null);
    }

    @Test
    @Timeout(30)
    void aLaterChunksSuccess_afterAnEarlierChunksFailure_isStillClosedNotLeaked() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            Callable<HashJoinOperator.ChunkResult> succeedsFast = () -> oneRowChunkResult(allocator);
            Callable<HashJoinOperator.ChunkResult> failsAfterADelay = () -> {
                Thread.sleep(150);
                throw new IllegalStateException("simulated probe-chunk failure");
            };
            Callable<HashJoinOperator.ChunkResult> succeedsAfterTheFailureAlreadyHappened = () -> {
                Thread.sleep(400);
                return oneRowChunkResult(allocator);
            };

            List<Callable<HashJoinOperator.ChunkResult>> tasks =
                    List.of(succeedsFast, failsAfterADelay, succeedsAfterTheFailureAlreadyHappened);

            RuntimeException thrown = assertThrows(RuntimeException.class,
                    () -> HashJoinOperator.runOnDecodeThreadPool(tasks));
            assertEquals("simulated probe-chunk failure", thrown.getMessage());

            assertEquals(0, allocator.getAllocatedMemory(),
                    "every chunk's VectorSchemaRoot must be closed -- including the one that finished "
                            + "successfully after an earlier chunk's failure was already caught");
        }
    }

    @Test
    @Timeout(30)
    void everyChunkSucceeding_returnsEveryResult_noLeakNoFailure() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            List<Callable<HashJoinOperator.ChunkResult>> tasks = List.of(
                    () -> oneRowChunkResult(allocator),
                    () -> oneRowChunkResult(allocator),
                    () -> oneRowChunkResult(allocator));

            List<HashJoinOperator.ChunkResult> results = HashJoinOperator.runOnDecodeThreadPool(tasks);
            assertEquals(3, results.size());

            for (HashJoinOperator.ChunkResult result : results) {
                result.localResult().close();
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }
}
