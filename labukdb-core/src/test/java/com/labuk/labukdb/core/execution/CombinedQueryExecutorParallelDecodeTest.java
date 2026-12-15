package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Status-table item #42 (Phase C step 1): {@link CombinedQueryExecutor}'s
 * per-file decode now runs on {@link DecodeThreadPool} instead of
 * sequentially. These tests exercise the real multi-threaded path (more
 * than one file, so it actually goes through the pool instead of the
 * single-file fast path) and confirm: output row order still matches
 * input file order deterministically despite out-of-order completion, a
 * failing file's {@link IOException} still propagates cleanly, and the
 * single/zero-file fast path still works unchanged.
 */
class CombinedQueryExecutorParallelDecodeTest {

    private static final Schema SCHEMA = new Schema(List.of(
            new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null),
            new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)));

    private File writeFile(Path dir, String name, long id, String label) throws IOException {
        File file = dir.resolve(name).toFile();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(SCHEMA, allocator)) {
            batch.allocateNew();
            ((BigIntVector) batch.getVector("id")).setSafe(0, id);
            ((VarCharVector) batch.getVector("label")).setSafe(0, label.getBytes(StandardCharsets.UTF_8));
            batch.setRowCount(1);
            new ArrowToParquetWriter().write(file, batch);
        }
        return file;
    }

    private FileScan scanOf(File file) {
        return new FileScan(TableLocation.forLocal(file.toPath()), null, Map.of());
    }

    @Test
    void manyFiles_decodedInParallel_resultPreservesFileOrder(@TempDir Path dir) throws Exception {
        int fileCount = 12;
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            files.add(scanOf(writeFile(dir, "f" + i + ".parquet", i, "label-" + i)));
        }

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     files, List.of("id", "label"), List.of(), List.of(), List.of(), -1, allocator)) {

            assertEquals(fileCount, result.getRowCount());
            BigIntVector idVector = (BigIntVector) result.getVector("id");
            for (int i = 0; i < fileCount; i++) {
                assertEquals(i, idVector.get(i), "row " + i + " should be file " + i + "'s row, in file order");
            }
        }
    }

    @Test
    void singleFile_skipsThreadPool_stillWorks(@TempDir Path dir) throws Exception {
        File file = writeFile(dir, "only.parquet", 42, "solo");
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                     List.of(scanOf(file)), List.of("id", "label"), List.of(), List.of(), List.of(), -1, allocator)) {
            assertEquals(1, result.getRowCount());
            assertEquals(42, ((BigIntVector) result.getVector("id")).get(0));
        }
    }

    @Test
    void zeroFiles_skipsThreadPool_emptyResult() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            VectorSchemaRoot result = new CombinedQueryExecutor().execute(
                    List.of(), List.of("id", "label"), List.of(), List.of(), List.of(), -1, allocator);
            assertNull(result, "no files at all -- nothing to build a root from");
        }
    }

    @Test
    void oneFileAmongMany_missingOnDisk_propagatesIOExceptionAndDoesNotHang(@TempDir Path dir) throws Exception {
        List<FileScan> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(scanOf(writeFile(dir, "ok" + i + ".parquet", i, "ok-" + i)));
        }
        files.add(2, new FileScan(TableLocation.forLocal(dir.resolve("does-not-exist.parquet")), null, Map.of()));

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            assertThrows(IOException.class, () -> new CombinedQueryExecutor()
                    .execute(files, List.of("id", "label"), List.of(), List.of(), List.of(), -1, allocator));
        }
    }
}
