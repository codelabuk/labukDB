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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #53: {@link SpillableSortExecutor}, exercised both
 * directly and through {@link CombinedQueryExecutor#execute}'s own
 * threshold-based routing (so the wiring, not just the algorithm, is
 * covered). Every fixture here crosses {@link SpillableSortExecutor#MIN_FILES_FOR_SPILL}
 * (4) so these tests actually exercise the spill/merge path, not the
 * original in-memory combine-then-sort path {@link
 * CombinedQueryExecutorParallelDecodeTest} already covers.
 */
class SpillableSortExecutorTest {

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null)));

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
     * The real correctness risk for this whole design: if a merge pass
     * ever just concatenated runs without re-sorting them (e.g. a bug that
     * dropped the re-sort call), this would return file-grouped, locally-
     * sorted-only chunks instead of one globally correct ordering. Built
     * so the true global top-3 deliberately spans two different files'
     * runs (50 from file0, 45 and 42 from file1) -- a bug that skipped
     * re-sorting the merged concatenation would return file0's own run
     * first instead.
     */
    @Test
    void globalLimitCorrectness_spansMultipleFiles_viaCombinedQueryExecutor(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        files.add(scanOf(writeFile(dir, "f0.parquet", 50, 10, 5)));
        files.add(scanOf(writeFile(dir, "f1.parquet", 45, 42, 1)));
        files.add(scanOf(writeFile(dir, "f2.parquet", 8)));
        files.add(scanOf(writeFile(dir, "f3.parquet", 7)));
        files.add(scanOf(writeFile(dir, "f4.parquet", 6)));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL, "fixture must actually cross the spill threshold");

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", false)), 3, allocator)) {
            assertEquals(3, result.getRowCount());
            assertArrayEquals(new long[]{50, 45, 42}, readValues(result),
                    "global top-3 descending must span file0 and file1, not just one file's own local top-3");
        }
    }

    @Test
    void fullSortNoLimit_manyFiles_returnsEveryRowInOrder(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        long[] expectedSorted = new long[10];
        for (int i = 0; i < 10; i++) {
            // Descending file order, so a bug that preserved input order
            // instead of actually sorting would be caught.
            long value = 10 - i;
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", value)));
            expectedSorted[i] = i + 1; // ascending 1..10
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", true)), -1, allocator)) {
            assertEquals(10, result.getRowCount());
            assertArrayEquals(expectedSorted, readValues(result));
        }
    }

    /**
     * 20 files, each its own run after the spill phase -- forces more
     * than one merge pass (fan-in 8: pass one groups 20 runs into 3,
     * pass two merges those 3 down to 1), proving multi-pass merging
     * itself (not just a single merge group) produces the correct result.
     */
    @Test
    void manyFiles_forcesMultiPassMerge_stillCorrect(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", i)));
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", false)), -1, allocator)) {
            assertEquals(20, result.getRowCount());
            long[] values = readValues(result);
            for (int i = 0; i < 20; i++) {
                assertEquals(19 - i, values[i], "row " + i + " out of order in the multi-pass-merged result");
            }
        }
    }

    @Test
    void multiKeySort_ascendingThenDescending_correctThroughSpillPath(@TempDir Path dir) throws Exception {
        Schema twoColumnSchema = new Schema(List.of(
                new Field("group", FieldType.nullable(new ArrowType.Int(64, true)), null),
                new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null)));
        List<FileScan> files = new ArrayList<>();
        long[][] rows = {{1, 10}, {1, 20}, {2, 5}, {2, 15}, {3, 1}};
        for (int i = 0; i < rows.length; i++) {
            File file = dir.resolve("f" + i + ".parquet").toFile();
            try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                 VectorSchemaRoot batch = VectorSchemaRoot.create(twoColumnSchema, allocator)) {
                batch.allocateNew();
                ((BigIntVector) batch.getVector("group")).setSafe(0, rows[i][0]);
                ((BigIntVector) batch.getVector("value")).setSafe(0, rows[i][1]);
                batch.setRowCount(1);
                new ArrowToParquetWriter().write(file, batch);
            }
            files.add(scanOf(file));
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("group", "value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("group", true), new SortKey("value", false)), -1, allocator)) {
            assertEquals(5, result.getRowCount());
            BigIntVector groupVector = (BigIntVector) result.getVector("group");
            BigIntVector valueVector = (BigIntVector) result.getVector("value");
            long[][] expected = {{1, 20}, {1, 10}, {2, 15}, {2, 5}, {3, 1}};
            for (int i = 0; i < expected.length; i++) {
                assertEquals(expected[i][0], groupVector.get(i), "group mismatch at row " + i);
                assertEquals(expected[i][1], valueVector.get(i), "value mismatch at row " + i);
            }
        }
    }

    @Test
    void onFailure_temporarySpillFilesAreCleanedUp(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            files.add(scanOf(writeFile(dir, "ok" + i + ".parquet", i)));
        }
        files.add(new FileScan(TableLocation.forLocal(dir.resolve("missing.parquet")), null, Map.of()));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL);

        long tempDirsBefore = countSpillTempDirs();

        // Unlike the parallel decode path (ParallelFutures wraps every
        // failure as a checked IOException), this spill path reads files
        // one at a time with no thread pool in between, so a missing
        // file's real, pre-existing exception type -- ParquetInputFiles'
        // own UncheckedIOException -- reaches the caller unwrapped. Not a
        // #53 behavior change, just what this sequential path already does.
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            assertThrows(java.io.UncheckedIOException.class, () -> new CombinedQueryExecutor().execute(
                    files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                    List.of(new SortKey("value", true)), -1, allocator));
        }

        assertEquals(tempDirsBefore, countSpillTempDirs(), "a failed spill-sort must not leave its temp directory behind");
    }

    private static long countSpillTempDirs() throws IOException {
        Path tmp = Path.of(System.getProperty("java.io.tmpdir"));
        try (Stream<Path> entries = Files.list(tmp)) {
            return entries.filter(p -> p.getFileName().toString().startsWith("labukdb-spill-sort-")).count();
        }
    }

    /**
     * {@code offset} -- found via differential testing against SQLite:
     * {@code LIMIT n OFFSET m} silently ignored {@code OFFSET} on this
     * spill path too, since it never received the value. Same global-
     * top-N-spans-multiple-files fixture as {@link
     * #globalLimitCorrectness_spansMultipleFiles_viaCombinedQueryExecutor}
     * above, offset into the middle of it.
     */
    @Test
    void offset_globalTopNSpansMultipleFiles_viaCombinedQueryExecutor(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        files.add(scanOf(writeFile(dir, "f0.parquet", 50, 10, 5)));
        files.add(scanOf(writeFile(dir, "f1.parquet", 45, 42, 1)));
        files.add(scanOf(writeFile(dir, "f2.parquet", 8)));
        files.add(scanOf(writeFile(dir, "f3.parquet", 7)));
        files.add(scanOf(writeFile(dir, "f4.parquet", 6)));
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL, "fixture must actually cross the spill threshold");

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", false)), 3, 1, allocator)) {
            assertEquals(3, result.getRowCount());
            assertArrayEquals(new long[]{45, 42, 10}, readValues(result),
                    "global descending order is 50,45,42,10,8,7,6,5,1 -- OFFSET 1 skips 50, LIMIT 3 keeps 45,42,10");
        }
    }

    @Test
    void offset_pastEndOfAllRuns_returnsZeroRows_viaSpillPathDirectly(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", i)));
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new SpillableSortExecutor().sortSpillingToDisk(
                     files, List.of("value"), List.of(new SortKey("value", true)), 3, 10, allocator)) {
            assertEquals(0, result.getRowCount());
        }
    }

    @Test
    void belowThreshold_fewFiles_doesNotRouteToSpillPath_stillCorrect(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", 3 - i)));
        }
        assertTrue(files.size() <= SpillableSortExecutor.MIN_FILES_FOR_SPILL, "this test specifically covers the non-spilling side of the threshold");

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", true)), -1, allocator)) {
            assertArrayEquals(new long[]{1, 2, 3}, readValues(result));
        }
    }

    @Test
    void limitZero_manyFiles_returnsZeroRows(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", i)));
        }
        assertTrue(files.size() > SpillableSortExecutor.MIN_FILES_FOR_SPILL, "fixture must cross the spill threshold");
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(files, List.of("value"), List.of(), List.of(), List.of(), List.of(),
                     List.of(new SortKey("value", true)), 0, allocator)) {
            assertEquals(0, result.getRowCount());
        }
    }
}
