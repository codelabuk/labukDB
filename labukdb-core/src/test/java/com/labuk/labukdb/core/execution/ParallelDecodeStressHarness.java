package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Hand-run only (a {@code main()}, not a {@code @Test}) -- same convention
 * as {@link GcPauseStressHarness}/{@code ParquetDecodeStressHarness}.
 * Status-table item #42's actual payoff is wall-clock latency from
 * decoding a table scan's files concurrently, not reduced GC pause time
 * (that was #38/#39/#40's angle, on a different part of the same decode
 * path) -- so this measures per-call latency directly, comparing the
 * current parallel {@link CombinedQueryExecutor#execute} against a
 * baseline sequential loop that does the exact same decode-and-append
 * work on the same files, one at a time, inline in this harness (not via
 * {@code git stash}/checkout against a prior commit, to avoid disturbing
 * whatever's currently uncommitted in the working tree).
 *
 * Not part of {@code mvn test}. Run directly, e.g.:
 * {@code mvn -pl labukdb-core test-compile exec:java -Dexec.mainClass=com.labuk.labukdb.core.execution.ParallelDecodeStressHarness -Dexec.classpathScope=test}
 */
public final class ParallelDecodeStressHarness {

    private static final int FILE_COUNT = 24;
    private static final int ROWS_PER_FILE = 5_000;
    private static final int ITERATIONS = 20;

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("score", FieldType.nullable(new ArrowType.FloatingPoint(
                    org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), null),
            new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)));

    public static void main(String[] args) throws Exception {
        Path tempDir = Files.createTempDirectory("parallel-decode-stress");
        List<FileScan> files = writeFixtureFiles(tempDir);
        System.out.println("Fixture: " + FILE_COUNT + " files x " + ROWS_PER_FILE + " rows, " + ITERATIONS + " iterations each.");

        long sequentialMillis = timeSequential(files);
        long parallelMillis = timeParallel(files);

        System.out.println("Sequential (baseline, pre-#42 shape): " + sequentialMillis + " ms total, "
                + (sequentialMillis / (double) ITERATIONS) + " ms/call");
        System.out.println("Parallel   (current CombinedQueryExecutor): " + parallelMillis + " ms total, "
                + (parallelMillis / (double) ITERATIONS) + " ms/call");
        System.out.println("Speedup: " + String.format("%.2fx", sequentialMillis / (double) parallelMillis));
    }

    private static long timeSequential(List<FileScan> files) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            ParquetToArrowReaderAccess reader = new ParquetToArrowReaderAccess();
            long start = System.nanoTime();
            for (int iter = 0; iter < ITERATIONS; iter++) {
                VectorSchemaRoot current = null;
                try {
                    for (FileScan file : files) {
                        try (VectorSchemaRoot batch = reader.read(file, allocator)) {
                            if (current == null) {
                                current = VectorSchemaRoot.create(batch.getSchema(), allocator);
                                current.allocateNew();
                            }
                            VectorSchemaRootAppender.append(current, batch);
                        }
                    }
                } finally {
                    if (current != null) {
                        current.close();
                    }
                }
            }
            return (System.nanoTime() - start) / 1_000_000;
        }
    }

    private static long timeParallel(List<FileScan> files) throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            long start = System.nanoTime();
            for (int iter = 0; iter < ITERATIONS; iter++) {
                try (VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                        files, List.of("id", "score", "label"), List.of(), List.of(), List.of(), -1, allocator)) {
                    // Result held open only long enough to be closed -- same shape as timeSequential's loop.
                }
            }
            return (System.nanoTime() - start) / 1_000_000;
        }
    }

    private static List<FileScan> writeFixtureFiles(Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (int f = 0; f < FILE_COUNT; f++) {
                File file = dir.resolve("fixture-" + f + ".parquet").toFile();
                try (VectorSchemaRoot batch = VectorSchemaRoot.create(SCHEMA, allocator)) {
                    batch.allocateNew();
                    BigIntVector idVector = (BigIntVector) batch.getVector("id");
                    Float8Vector scoreVector = (Float8Vector) batch.getVector("score");
                    VarCharVector labelVector = (VarCharVector) batch.getVector("label");
                    for (int i = 0; i < ROWS_PER_FILE; i++) {
                        idVector.setSafe(i, (long) f * ROWS_PER_FILE + i);
                        scoreVector.setSafe(i, Math.sin(i));
                        labelVector.setSafe(i, ("row-" + f + "-" + i).getBytes(StandardCharsets.UTF_8));
                    }
                    batch.setRowCount(ROWS_PER_FILE);
                    new ArrowToParquetWriter().write(file, batch);
                }
                files.add(new FileScan(TableLocation.forLocal(file.toPath()), null, Map.of()));
            }
        }
        return files;
    }

    /** Thin wrapper so the sequential baseline reads files through the exact same reader class #42 itself uses. */
    private static final class ParquetToArrowReaderAccess {
        private final com.labuk.labukdb.core.decode.ParquetToArrowReader delegate =
                new com.labuk.labukdb.core.decode.ParquetToArrowReader();

        VectorSchemaRoot read(FileScan file, BufferAllocator allocator) throws Exception {
            return delegate.read(file.dataFile(), allocator, List.of("id", "score", "label"),
                    file.residualPredicate(), file.partitionValues());
        }
    }
}
