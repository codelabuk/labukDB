package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import org.apache.arrow.algorithm.sort.DefaultVectorComparators;
import org.apache.arrow.algorithm.sort.VectorValueComparator;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.stream.Stream;

/**
 * Status-table item #53 / bug table #13: a real, literal disk-spilling
 * external sort for a plain (no {@code GROUP BY}/aggregate) multi-file
 * {@code ORDER BY} (optionally with {@code LIMIT}), used in place of
 * {@link CombinedQueryExecutor#execute}'s own default "decode every file,
 * append them all into one combined root, then sort the whole thing in
 * memory" path once there are enough files that holding every one of
 * them (and the single giant combined root they'd all be appended into)
 * in memory at once stops being a safe assumption. See {@link
 * CombinedQueryExecutor}'s own javadoc for the exact in-memory trade-off
 * this specifically targets.
 *
 * <b>Mechanism -- classic external merge sort.</b>
 * <ol>
 *   <li><b>Spill phase:</b> one file at a time (deliberately sequential,
 *       not #42/#70's parallel decode -- see "Named trade-off" below),
 *       decode it, sort+optionally-limit it via the existing {@link
 *       SortLimitOperator#sortAndLimit} (unchanged, already tested) --
 *       bounded by that one file's own size, the same pre-existing,
 *       accepted assumption this item has always made. The sorted result
 *       is then written out as a <em>run</em>: a sequence of small, fixed-
 *       size chunk files (see {@link #streamChunkRows}), each an
 *       ordinary call to the existing {@link ArrowToParquetWriter}, never
 *       one big file. Never more than one file's decoded batch, or one
 *       chunk's worth of a sorted result, lives in memory at a time.</li>
 *   <li><b>Merge phase (bug table #13 fix):</b> repeatedly group the
 *       current set of runs into batches of at most {@link
 *       #MERGE_FAN_IN}, and merge each group via a genuine streaming
 *       k-way merge ({@link #mergeGroup}) -- a {@link PriorityQueue} of
 *       one {@link RunCursor} per run in the group, each holding only its
 *       own <em>current chunk</em> (never a whole run) in memory,
 *       refilled chunk-by-chunk as it's consumed; the smallest head row
 *       across every cursor is popped, copied into a small output buffer,
 *       and that buffer is itself flushed to its own new chunk file every
 *       {@link #streamChunkRows} rows -- never accumulated into one
 *       giant root. A merge group's own peak memory is therefore bounded
 *       by roughly {@code MERGE_FAN_IN * streamChunkRows} rows,
 *       <em>regardless of how large the runs being merged have grown</em>
 *       -- unlike the old "concatenate the whole group into memory, then
 *       re-sort" approach this replaces, which had nothing stopping a
 *       merged run from growing roughly {@code MERGE_FAN_IN}x bigger
 *       every pass, so a deep enough merge tree's final pass(es) ended up
 *       holding close to the entire dataset in memory at once -- exactly
 *       the failure mode this whole class exists to avoid, and exactly
 *       what bug table #13 reported was still happening without a {@code
 *       LIMIT}. Repeat with the new (fewer, same-size-chunked) set of
 *       runs until exactly one remains.</li>
 *   <li><b>Final materialization:</b> read the one remaining run's chunk
 *       files back into memory and return them as one combined {@link
 *       VectorSchemaRoot} -- the caller owns it, same contract as every
 *       other method that returns a {@code VectorSchemaRoot} in this
 *       codebase. This is the one place the complete (post-{@code
 *       LIMIT}) result size is necessarily all in memory at once --
 *       unavoidable given that contract, and no different from what
 *       {@code CombinedQueryExecutor}'s own default path already does
 *       for <em>any</em> query whose result isn't streamed to the
 *       caller, not a gap specific to this class or something #13 was
 *       ever scoped to change.</li>
 * </ol>
 *
 * <b>Correctness of applying {@code limit} at every pass, not just the
 * last one:</b> if a limit is given, a row that isn't among its own run's
 * local top-{@code limit} can never be in the true global top-{@code
 * limit} either -- there are already {@code limit} rows within its own
 * run alone that sort ahead of it, and merging in zero or more rows from
 * other runs only ever adds more candidates ahead of it, never fewer. So
 * truncating to {@code limit} at every spill and every merge pass is
 * safe, not just an optimization -- {@link #mergeGroup} simply stops
 * pulling from the heap once {@code limit} rows have been emitted.
 *
 * <b>Named trade-off:</b> this path decodes files strictly one at a time,
 * trading away #42/#70's parallel decode (which deliberately holds
 * several files' batches in memory at once for speed) for the memory
 * safety this item exists to provide. A parallel, memory-bounded spill
 * phase (bounded in-flight count instead of unlimited) is a real further
 * optimization, left as a named follow-up rather than attempted here.
 *
 * <b>Named boundary:</b> {@code GROUP BY}/aggregates are explicitly out of
 * scope for this path -- {@link AggregateOperator}'s own memory footprint
 * is bounded by distinct-group count, not row count, which is a different
 * problem with a different (and so far not pressing) failure mode; {@link
 * HashJoinOperator}'s build side is similarly not addressed here. Both are
 * separate, not-yet-scheduled follow-ups, not silently dropped.
 *
 * <b>Every read through this class's {@link ParquetToArrowReader} also
 * goes through #47's {@link com.labuk.labukdb.core.decode.DecodedBatchCache}</b>,
 * including reads of this class's own temp chunk files -- harmless (a
 * chunk's cache entry is never looked up again once deleted) but
 * wasteful, same named, accepted trade-off {@code Compactor}'s own
 * one-shot reads already carry.
 */
final class SpillableSortExecutor {

    /** Package-visible so {@link CombinedQueryExecutor} can decide whether to route here at all, and so a test can force the threshold low. */
    static final int MIN_FILES_FOR_SPILL = 4;

    private static final int MERGE_FAN_IN = 8;

    /**
     * Bug table #13: the size, in rows, of every chunk file a run is
     * split into, and of the output buffer {@link #mergeGroup} flushes to
     * a new chunk file once full. This is the actual bound on this
     * class's own peak memory -- a run's own total row count no longer
     * matters, only how many chunks are open at once ({@link
     * #MERGE_FAN_IN}, plus one for the output), each capped to this many
     * rows. Package-visible so a test can force it low without needing
     * millions of real rows to observe the effect.
     */
    static int streamChunkRows = 50_000;

    /** One spilled or merged run: an ordered sequence of small chunk files (chunk 0 holds the run's first rows, chunk 1 the next, and so on) plus the run's own total row count. Always at least one chunk, even for zero rows, so a schema is always available downstream. */
    private record Run(List<Path> chunkFiles, long rowCount) {
    }

    VectorSchemaRoot sortSpillingToDisk(List<FileScan> files, List<String> projectedColumns,
                                         List<SortKey> sortKeys, long limit, BufferAllocator allocator) throws IOException {
        return sortSpillingToDisk(files, projectedColumns, sortKeys, limit, 0, allocator);
    }

    /**
     * {@code offset} -- found via differential testing against SQLite:
     * this spill path (routed to once a query has more files than {@link
     * #MIN_FILES_FOR_SPILL}) silently dropped {@code OFFSET} the same way
     * {@link SortLimitOperator} itself did, since it never received the
     * value at all. Applies the same correctness argument {@link
     * #mergeGroup}'s own javadoc already makes for {@code limit} alone,
     * widened to cover {@code offset + limit}: a row that isn't among its
     * own run's local top-{@code (offset + limit)} can never be in the
     * true global top-{@code (offset + limit)} either, so every spill and
     * merge pass truncates to {@code effectiveLimit = offset + limit}
     * instead of {@code limit} alone -- the actual {@code offset} skip
     * only ever happens once, in {@link #materialize}, against the one
     * already-fully-truncated final run.
     */
    VectorSchemaRoot sortSpillingToDisk(List<FileScan> files, List<String> projectedColumns,
                                         List<SortKey> sortKeys, long limit, long offset,
                                         BufferAllocator allocator) throws IOException {
        ParquetToArrowReader reader = new ParquetToArrowReader();
        SortLimitOperator sorter = new SortLimitOperator();
        ArrowToParquetWriter writer = new ArrowToParquetWriter();

        long effectiveLimit = limit < 0 ? -1 : limit + Math.max(offset, 0);

        Path spillDir = Files.createTempDirectory("labukdb-spill-sort-");
        int runCounter = 0;

        try {
            List<Run> currentRuns = new ArrayList<>();
            for (FileScan file : files) {
                try (VectorSchemaRoot decoded = reader.read(file.dataFile(), allocator, projectedColumns,
                        file.residualPredicate(), file.partitionValues())) {
                    try (VectorSchemaRoot sorted = sorter.sortAndLimit(decoded, sortKeys, effectiveLimit, allocator)) {
                        List<Path> chunks = writeChunked(sorted, spillDir, "run-" + (runCounter++), writer, allocator);
                        currentRuns.add(new Run(chunks, sorted.getRowCount()));
                    }
                }
            }

            // Deliberately not deleting each pass's consumed chunk files
            // as it goes -- parquet-mr's HadoopOutputFile writes local
            // files through Hadoop's LocalFileSystem, which leaves a
            // hidden ".<name>.crc" sidecar next to every file it creates,
            // so tracking "which exact paths exist" file-by-file is its
            // own small trap (see this method's own git history/commit
            // message for the real DirectoryNotEmptyException this caused
            // before being caught). Simpler and more robust: never delete
            // anything individually, just wipe the whole spill directory
            // -- contents and all -- exactly once at the end, success or
            // failure. Disk space, unlike memory, isn't the resource this
            // item exists to bound, so letting every pass's chunk files
            // accumulate until the end is an acceptable, named trade-off.
            while (currentRuns.size() > 1) {
                List<Run> nextRuns = new ArrayList<>();
                for (int i = 0; i < currentRuns.size(); i += MERGE_FAN_IN) {
                    List<Run> group = currentRuns.subList(i, Math.min(currentRuns.size(), i + MERGE_FAN_IN));
                    Run merged = mergeGroup(group, sortKeys, effectiveLimit, allocator, reader, writer, spillDir,
                            "run-" + (runCounter++));
                    nextRuns.add(merged);
                }
                currentRuns = nextRuns;
            }

            return materialize(currentRuns.get(0), reader, allocator, Math.max(offset, 0));
        } finally {
            deleteRecursively(spillDir);
        }
    }

    /** Splits {@code sortedRoot} into consecutive, at-most-{@link #streamChunkRows}-row chunk files -- always writes at least one, even for zero rows, so {@link RunCursor}/{@link #materialize} always have a schema to work with. */
    private static List<Path> writeChunked(VectorSchemaRoot sortedRoot, Path spillDir, String runPrefix,
                                             ArrowToParquetWriter writer, BufferAllocator allocator) throws IOException {
        List<Path> chunks = new ArrayList<>();
        int rowCount = sortedRoot.getRowCount();
        int start = 0;
        do {
            int end = Math.min(rowCount, start + streamChunkRows);
            try (VectorSchemaRoot slice = sliceRows(sortedRoot, start, end, allocator)) {
                Path chunkFile = spillDir.resolve(runPrefix + "-c" + chunks.size() + ".parquet");
                writer.write(chunkFile.toFile(), slice);
                chunks.add(chunkFile);
            }
            start = end;
        } while (start < rowCount);
        return chunks;
    }

    private static VectorSchemaRoot sliceRows(VectorSchemaRoot source, int start, int end, BufferAllocator allocator) {
        VectorSchemaRoot result = VectorSchemaRoot.create(source.getSchema(), allocator);
        result.allocateNew();
        int destRow = 0;
        for (int r = start; r < end; r++, destRow++) {
            copyRow(source, r, result, destRow);
        }
        result.setRowCount(destRow);
        return result;
    }

    private static void copyRow(VectorSchemaRoot source, int sourceRow, VectorSchemaRoot dest, int destRow) {
        for (FieldVector destVector : dest.getFieldVectors()) {
            FieldVector sourceVector = source.getVector(destVector.getField().getName());
            destVector.copyFromSafe(sourceRow, destRow, sourceVector);
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> entries = Files.walk(dir)) {
            // Deepest entries first so a directory is always empty by the
            // time its own turn to be deleted comes.
            List<Path> toDelete = entries.sorted(Comparator.reverseOrder()).toList();
            for (Path entry : toDelete) {
                Files.deleteIfExists(entry);
            }
        }
    }

    /**
     * The genuine streaming k-way merge (bug table #13's actual fix): one
     * {@link RunCursor} per run in {@code group}, ordered in a {@link
     * PriorityQueue} by each cursor's current head row (see {@link
     * #compareCursors}); repeatedly pops the smallest, copies it into a
     * small output buffer, flushes that buffer to its own chunk file
     * every {@link #streamChunkRows} rows, and advances the popped
     * cursor (re-offering it if it still has rows, closing it otherwise)
     * -- stops early once {@code limit} rows have been emitted, if a
     * limit was given. No run's or chunk's content is ever concatenated
     * into one big in-memory root; peak memory is {@code group.size()}
     * cursors' current chunks plus the output buffer, all bounded by
     * {@link #streamChunkRows}, regardless of each run's own total size.
     */
    private Run mergeGroup(List<Run> group, List<SortKey> sortKeys, long limit, BufferAllocator allocator,
                            ParquetToArrowReader reader, ArrowToParquetWriter writer, Path spillDir,
                            String runPrefix) throws IOException {
        List<RunCursor> openCursors = new ArrayList<>();
        PriorityQueue<RunCursor> heap = new PriorityQueue<>((a, b) -> compareCursors(sortKeys, a, b));
        try {
            for (Run run : group) {
                RunCursor cursor = new RunCursor(run.chunkFiles(), reader, allocator);
                openCursors.add(cursor);
                if (cursor.hasCurrentRow()) {
                    heap.add(cursor);
                }
            }

            List<Path> outputChunks = new ArrayList<>();
            long totalRows = 0;
            VectorSchemaRoot outputBuffer = null;
            int outputBufferRows = 0;
            try {
                while (!heap.isEmpty() && (limit < 0 || totalRows < limit)) {
                    RunCursor top = heap.poll();
                    if (outputBuffer == null) {
                        outputBuffer = VectorSchemaRoot.create(top.currentChunk().getSchema(), allocator);
                        outputBuffer.allocateNew();
                    }
                    copyRow(top.currentChunk(), top.rowWithinChunk(), outputBuffer, outputBufferRows);
                    outputBufferRows++;
                    totalRows++;

                    if (outputBufferRows == streamChunkRows) {
                        outputChunks.add(flushBuffer(outputBuffer, outputBufferRows, spillDir, runPrefix, outputChunks.size(), writer));
                        outputBuffer.close();
                        outputBuffer = null;
                        outputBufferRows = 0;
                    }

                    top.advance();
                    if (top.hasCurrentRow()) {
                        heap.add(top);
                    }
                    // else: top is now exhausted -- closed by the finally below via openCursors.
                }
                if (outputBufferRows > 0) {
                    outputChunks.add(flushBuffer(outputBuffer, outputBufferRows, spillDir, runPrefix, outputChunks.size(), writer));
                }
                if (outputChunks.isEmpty()) {
                    // Every run in this group was itself empty -- still
                    // produce exactly one (empty) chunk, same guarantee
                    // writeChunked's own do/while gives the spill phase,
                    // so a schema is always available downstream.
                    outputChunks.add(writeEmptyChunk(group.get(0), reader, writer, spillDir, runPrefix, allocator));
                }
                return new Run(outputChunks, totalRows);
            } finally {
                if (outputBuffer != null) {
                    outputBuffer.close();
                }
            }
        } finally {
            for (RunCursor cursor : openCursors) {
                cursor.close();
            }
        }
    }

    private static Path flushBuffer(VectorSchemaRoot outputBuffer, int rowCount, Path spillDir, String runPrefix,
                                     int chunkIndex, ArrowToParquetWriter writer) throws IOException {
        outputBuffer.setRowCount(rowCount);
        Path chunkFile = spillDir.resolve(runPrefix + "-c" + chunkIndex + ".parquet");
        writer.write(chunkFile.toFile(), outputBuffer);
        return chunkFile;
    }

    private static Path writeEmptyChunk(Run anyRunForSchema, ParquetToArrowReader reader, ArrowToParquetWriter writer,
                                         Path spillDir, String runPrefix, BufferAllocator allocator) throws IOException {
        try (VectorSchemaRoot anyChunk = reader.read(anyRunForSchema.chunkFiles().get(0).toFile(), allocator, null, null);
             VectorSchemaRoot empty = VectorSchemaRoot.create(anyChunk.getSchema(), allocator)) {
            empty.allocateNew();
            empty.setRowCount(0);
            Path chunkFile = spillDir.resolve(runPrefix + "-c0.parquet");
            writer.write(chunkFile.toFile(), empty);
            return chunkFile;
        }
    }

    /**
     * Reads {@code run}'s chunk files back into memory, concatenated into
     * one combined root -- the one place this class materializes a
     * complete result, unavoidable given every method here returning a
     * caller-owned {@link VectorSchemaRoot} (see this class's own
     * javadoc). {@code run} is already truncated to at most {@code offset
     * + limit} rows by every spill/merge pass (see {@link
     * #sortSpillingToDisk}'s own javadoc), so {@code offset} only needs a
     * final slice here, never another truncation.
     */
    private static VectorSchemaRoot materialize(Run run, ParquetToArrowReader reader, BufferAllocator allocator,
                                                  long offset) throws IOException {
        VectorSchemaRoot combined = null;
        try {
            for (Path chunkFile : run.chunkFiles()) {
                try (VectorSchemaRoot chunk = reader.read(chunkFile.toFile(), allocator, null, null)) {
                    if (combined == null) {
                        combined = VectorSchemaRoot.create(chunk.getSchema(), allocator);
                        combined.allocateNew();
                    }
                    VectorSchemaRootAppender.append(combined, chunk);
                }
            }
            if (offset <= 0) {
                return combined;
            }
            int effectiveOffset = (int) Math.min(offset, combined.getRowCount());
            VectorSchemaRoot skipped = sliceRows(combined, effectiveOffset, combined.getRowCount(), allocator);
            combined.close();
            combined = null;
            return skipped;
        } catch (IOException | RuntimeException e) {
            if (combined != null) {
                combined.close();
            }
            throw e;
        }
    }

    /**
     * Cross-run row comparison for {@link #mergeGroup}'s heap -- {@code
     * a}/{@code b} are each some run's own current chunk, independent
     * {@link VectorSchemaRoot}s, so this attaches a fresh {@code
     * VectorValueComparator} to each key column's pair of vectors via
     * {@code attachVectors(vector1, vector2)} (confirmed via {@code javap}
     * on the resolved {@code arrow-algorithm} 16.1.0 jar: {@code
     * compare(index1, index2)} reads {@code index1} from whichever vector
     * was attached as {@code vector1} and {@code index2} from {@code
     * vector2} -- exactly the cross-root comparison needed here) rather
     * than reusing {@link SortLimitOperator}'s own single-vector-attached
     * comparator, which only ever compares two indices within the <em>
     * same</em> vector. Recreated on every call rather than cached per
     * pair, since the heap compares arbitrary pairs of cursors as it
     * sifts -- correctness-first for a class whose entire purpose is
     * memory safety under load, not a hot per-row decode path.
     */
    private static int compareCursors(List<SortKey> sortKeys, RunCursor a, RunCursor b) {
        for (SortKey key : sortKeys) {
            FieldVector vectorA = a.currentChunk().getVector(key.column());
            FieldVector vectorB = b.currentChunk().getVector(key.column());
            @SuppressWarnings({"unchecked", "rawtypes"})
            VectorValueComparator comparator = DefaultVectorComparators.createDefaultComparator(vectorA);
            comparator.attachVectors(vectorA, vectorB);
            int cmp = comparator.compare(a.rowWithinChunk(), b.rowWithinChunk());
            if (!key.ascending()) {
                cmp = -cmp;
            }
            if (cmp != 0) {
                return cmp;
            }
        }
        return 0;
    }

    /**
     * One run's read position during {@link #mergeGroup}'s streaming
     * merge -- holds only its <em>current</em> chunk file's decoded
     * {@link VectorSchemaRoot} (never the whole run), advancing to the
     * next chunk file and closing the old one once the current chunk is
     * exhausted. {@code Comparable} isn't used here (the heap's own
     * comparator needs {@code sortKeys}, not available to a no-arg {@code
     * compareTo}); ordering is supplied externally via {@link
     * #compareCursors}.
     */
    private static final class RunCursor implements AutoCloseable {
        private final List<Path> chunkFiles;
        private final ParquetToArrowReader reader;
        private final BufferAllocator allocator;
        private int chunkIndex = -1;
        private VectorSchemaRoot currentChunk;
        private int rowWithinChunk;

        RunCursor(List<Path> chunkFiles, ParquetToArrowReader reader, BufferAllocator allocator) throws IOException {
            this.chunkFiles = chunkFiles;
            this.reader = reader;
            this.allocator = allocator;
            advanceChunk();
        }

        private void advanceChunk() throws IOException {
            if (currentChunk != null) {
                currentChunk.close();
                currentChunk = null;
            }
            chunkIndex++;
            rowWithinChunk = 0;
            while (chunkIndex < chunkFiles.size()) {
                VectorSchemaRoot candidate = reader.read(chunkFiles.get(chunkIndex).toFile(), allocator, null, null);
                if (candidate.getRowCount() > 0) {
                    currentChunk = candidate;
                    return;
                }
                candidate.close();
                chunkIndex++;
            }
        }

        boolean hasCurrentRow() {
            return currentChunk != null;
        }

        VectorSchemaRoot currentChunk() {
            return currentChunk;
        }

        int rowWithinChunk() {
            return rowWithinChunk;
        }

        void advance() throws IOException {
            rowWithinChunk++;
            if (rowWithinChunk >= currentChunk.getRowCount()) {
                advanceChunk();
            }
        }

        @Override
        public void close() {
            if (currentChunk != null) {
                currentChunk.close();
                currentChunk = null;
            }
        }
    }
}
