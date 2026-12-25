package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bug table #13: {@link SpillableSortExecutor}'s merge phase, now a
 * genuine streaming k-way merge (see the class's own javadoc) rather than
 * "concatenate a group fully into memory, then re-sort it." Covers two
 * things the pre-existing {@link SpillableSortExecutorTest} doesn't:
 * correctness across a <em>run's own</em> internal chunk boundaries (not
 * just across different runs/files), and the actual memory-boundedness
 * claim itself -- that a merge pass's peak memory no longer scales with
 * how large the runs being merged have grown.
 */
class SpillableSortExecutorStreamingMergeTest {

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private int originalStreamChunkRows;

    @BeforeEach
    void forceSmallChunksSoTinyFixturesSpanMultipleChunks() {
        originalStreamChunkRows = SpillableSortExecutor.streamChunkRows;
        SpillableSortExecutor.streamChunkRows = 3;
    }

    @AfterEach
    void restoreStreamChunkRows() {
        SpillableSortExecutor.streamChunkRows = originalStreamChunkRows;
    }

    private File writeFile(Path dir, String name, long... values) throws IOException {
        File file = dir.resolve(name).toFile();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(SCHEMA, allocator)) {
            batch.allocateNew();
            BigIntVector vector = (BigIntVector) batch.getVector("value");
            for (int i = 0; i < values.length; i++) {
                vector.setSafe(i, values[i]);
            }
            batch.setRowCount(values.length);
            new ArrowToParquetWriter().write(file, batch);
        }
        return file;
    }

    private FileScan scanOf(File file) {
        return new FileScan(TableLocation.forLocal(file.toPath()), null, Map.of());
    }

    private static long[] readValues(VectorSchemaRoot root) {
        BigIntVector vector = (BigIntVector) root.getVector("value");
        long[] result = new long[root.getRowCount()];
        for (int i = 0; i < result.length; i++) {
            result[i] = vector.get(i);
        }
        return result;
    }

    /**
     * Each file sorts to a run of 10 rows -- with {@code streamChunkRows}
     * forced to 3, that's 4 chunks per run (3+3+3+1), so the merge must
     * correctly cross <em>its own</em> run's chunk boundary, not just
     * boundaries between different runs' files. 6 files (> {@code
     * MIN_FILES_FOR_SPILL}) interleaved so the true global order only
     * emerges by merging across files, never by reading one run straight
     * through.
     */
    @Test
    void runsSpanningMultipleChunks_stillMergeInCorrectGlobalOrder(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        files.add(scanOf(writeFile(dir, "f0.parquet", 0, 6, 12, 18, 24, 30, 36, 42, 48, 54)));
        files.add(scanOf(writeFile(dir, "f1.parquet", 1, 7, 13, 19, 25, 31, 37, 43, 49, 55)));
        files.add(scanOf(writeFile(dir, "f2.parquet", 2, 8, 14, 20, 26, 32, 38, 44, 50, 56)));
        files.add(scanOf(writeFile(dir, "f3.parquet", 3, 9, 15, 21, 27, 33, 39, 45, 51, 57)));
        files.add(scanOf(writeFile(dir, "f4.parquet", 4, 10, 16, 22, 28, 34, 40, 46, 52, 58)));
        files.add(scanOf(writeFile(dir, "f5.parquet", 5, 11, 17, 23, 29, 35, 41, 47, 53, 59)));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new SpillableSortExecutor().sortSpillingToDisk(
                     files, List.of("value"), List.of(new SortKey("value", true)), -1, allocator)) {
            assertEquals(60, result.getRowCount());
            long[] values = readValues(result);
            long[] expected = new long[60];
            for (int i = 0; i < 60; i++) {
                expected[i] = i;
            }
            assertArrayEquals(expected, values);
        }
    }

    /**
     * Same chunk-spanning setup as above but with a {@code LIMIT}, so
     * {@link SpillableSortExecutor#mergeGroup}'s own early-stop-once-
     * limit-reached path (not just the unlimited path above) is exercised
     * across a run's internal chunk boundary too.
     */
    @Test
    void limitAcrossMultiChunkRuns_stopsAtExactlyLimitRows_correctGlobalTop(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        files.add(scanOf(writeFile(dir, "f0.parquet", 59, 53, 47, 41, 35)));
        files.add(scanOf(writeFile(dir, "f1.parquet", 58, 52, 46, 40, 34)));
        files.add(scanOf(writeFile(dir, "f2.parquet", 57, 51, 45, 39, 33)));
        files.add(scanOf(writeFile(dir, "f3.parquet", 56, 50, 44, 38, 32)));
        files.add(scanOf(writeFile(dir, "f4.parquet", 55, 49, 43, 37, 31)));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new SpillableSortExecutor().sortSpillingToDisk(
                     files, List.of("value"), List.of(new SortKey("value", false)), 7, allocator)) {
            assertEquals(7, result.getRowCount());
            assertArrayEquals(new long[]{59, 58, 57, 56, 55, 53, 52}, readValues(result));
        }
    }

    /**
     * The actual bug table #13 claim, demonstrated directly: with {@code
     * streamChunkRows} set to a realistic (not artificially tiny) 2000,
     * a {@link RootAllocator} capped at 4 MiB -- enough for the one
     * unavoidable final materialization of the complete 100,000-row
     * result (see this class's own javadoc on {@code materialize}), but
     * nowhere near enough for the old "concatenate a whole merge group
     * fully into memory, then re-sort it" design's own deeper merge
     * passes, which would each have additionally held a growing fraction
     * of the dataset <em>again</em>, on top of that final copy, well
     * past this cap -- still succeeds, because a merge pass's own true
     * peak here is bounded by {@code MERGE_FAN_IN (8) * streamChunkRows}
     * cursor chunks plus one more-of-the-same-size output buffer,
     * independent of how large the runs being merged have grown. 50
     * files x 2000 rows.
     */
    @Test
    void manyLargishFiles_underATightAllocatorCap_stillSucceeds(@TempDir Path dir) throws Exception {
        SpillableSortExecutor.streamChunkRows = 2000;
        List<FileScan> files = new ArrayList<>();
        long next = 0;
        for (int f = 0; f < 50; f++) {
            long[] values = new long[2000];
            for (int i = 0; i < 2000; i++) {
                values[i] = next++;
            }
            files.add(scanOf(writeFile(dir, "f" + f + ".parquet", values)));
        }
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL);

        try (BufferAllocator allocator = new RootAllocator(4L * 1024L * 1024L);
             VectorSchemaRoot result = new SpillableSortExecutor().sortSpillingToDisk(
                     files, List.of("value"), List.of(new SortKey("value", true)), -1, allocator)) {
            assertEquals(100_000, result.getRowCount());
            long[] values = readValues(result);
            for (int i = 0; i < 100_000; i++) {
                assertEquals(i, values[i], "row " + i + " out of order");
            }
        }
    }
}
