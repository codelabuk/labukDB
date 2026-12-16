package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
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
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same convention
 * as every other {@code *StressHarness} in this package. Status-table item
 * #53's whole point isn't speed (the spill path is, and is expected to be,
 * slower than keeping everything in memory -- disk I/O isn't free) but
 * <em>peak memory</em>: this measures {@link BufferAllocator#getPeakMemoryAllocation()}
 * for the original "decode every file, append them all into one combined
 * root, then sort" path (reconstructed inline here exactly as {@link
 * CombinedQueryExecutor#execute} itself still runs it below item #53's own
 * routing threshold -- not a reimplemented stand-in, the literal same
 * three calls in the same order) against {@link SpillableSortExecutor}'s
 * real production path, across a growing file count, to confirm the
 * claim this item exists to prove: peak memory for the spill path stays
 * roughly flat as file count grows, while the original path's grows with
 * it.
 *
 * Run directly, e.g.:
 * {@code mvn -pl labukdb-core test-compile exec:java -Dexec.mainClass=com.labuk.labukdb.core.execution.SpillableSortExecutorStressHarness -Dexec.classpathScope=test}
 */
public final class SpillableSortExecutorStressHarness {

    private static final int ROWS_PER_FILE = 50_000;

    public static void main(String[] args) throws Exception {
        for (int fileCount : new int[] {5, 20, 50}) {
            File tempDir = Files.createTempDirectory("spillable-sort-harness-").toFile();
            List<FileScan> files = writeFiles(tempDir, fileCount);

            long originalPeak = measureOriginalCombineThenSort(files);
            long spillPeak = measureSpillPath(files);

            System.out.printf("%d files x %d rows: original combine-then-sort peak %.1f MiB, spill-path peak %.1f MiB%n",
                    fileCount, ROWS_PER_FILE, originalPeak / (1024.0 * 1024.0), spillPeak / (1024.0 * 1024.0));

            deleteRecursively(tempDir);
        }
    }

    private static long measureOriginalCombineThenSort(List<FileScan> files) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            ParquetToArrowReader reader = new ParquetToArrowReader();
            VectorSchemaRoot combined = null;
            try {
                for (FileScan file : files) {
                    try (VectorSchemaRoot batch = reader.read(file.dataFile(), allocator, List.of("value"),
                            file.residualPredicate(), file.partitionValues())) {
                        if (combined == null) {
                            combined = VectorSchemaRoot.create(batch.getSchema(), allocator);
                            combined.allocateNew();
                        }
                        VectorSchemaRootAppender.append(combined, batch);
                    }
                }
                try (VectorSchemaRoot sorted = new SortLimitOperator().sortAndLimit(
                        combined, List.of(new SortKey("value", false)), 10, allocator)) {
                    return allocator.getPeakMemoryAllocation();
                }
            } finally {
                if (combined != null) {
                    combined.close();
                }
            }
        }
    }

    private static long measureSpillPath(List<FileScan> files) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            try (VectorSchemaRoot result = new SpillableSortExecutor().sortSpillingToDisk(
                    files, List.of("value"), List.of(new SortKey("value", false)), 10, allocator)) {
                return allocator.getPeakMemoryAllocation();
            }
        }
    }

    private static List<FileScan> writeFiles(File tempDir, int fileCount) throws Exception {
        Schema schema = new Schema(List.of(new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null)));
        Random random = new Random(7);
        List<FileScan> files = new ArrayList<>(fileCount);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (int f = 0; f < fileCount; f++) {
                File file = new File(tempDir, "f" + f + ".parquet");
                try (VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
                    batch.allocateNew();
                    BigIntVector vector = (BigIntVector) batch.getVector("value");
                    for (int r = 0; r < ROWS_PER_FILE; r++) {
                        vector.setSafe(r, random.nextLong());
                    }
                    batch.setRowCount(ROWS_PER_FILE);
                    new ArrowToParquetWriter().write(file, batch);
                }
                files.add(new FileScan(TableLocation.forLocal(file.toPath()), null, Map.of()));
            }
        }
        return files;
    }

    private static void deleteRecursively(File dir) {
        File[] children = dir.listFiles();
        if (children != null) {
            for (File child : children) {
                child.delete();
            }
        }
        dir.delete();
    }
}
