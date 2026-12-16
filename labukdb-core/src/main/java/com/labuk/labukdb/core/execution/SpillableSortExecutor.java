package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.decode.ParquetToArrowReader;
import com.labuk.labukdb.core.encode.ArrowToParquetWriter;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Status-table item #53: a real, literal disk-spilling external sort for a
 * plain (no {@code GROUP BY}/aggregate) multi-file {@code ORDER BY}
 * (optionally with {@code LIMIT}), used in place of {@link
 * CombinedQueryExecutor#execute}'s own default "decode every file, append
 * them all into one combined root, then sort the whole thing in memory"
 * path once there are enough files that holding every one of them (and the
 * single giant combined root they'd all be appended into) in memory at
 * once stops being a safe assumption. See {@link CombinedQueryExecutor}'s
 * own javadoc for the exact in-memory trade-off this specifically targets.
 *
 * <b>Mechanism -- classic external merge sort, reusing existing pieces
 * rather than inventing a new one.</b>
 * <ol>
 *   <li><b>Spill phase:</b> one file at a time (deliberately sequential,
 *       not #42/#70's parallel decode -- see "Named trade-off" below),
 *       decode it, sort+optionally-limit it via the existing {@link
 *       SortLimitOperator#sortAndLimit} (unchanged, already tested), write
 *       the result to its own temp Parquet "run" file via the existing
 *       {@link ArrowToParquetWriter}, then close the in-memory batch.
 *       Never more than one file's decoded batch lives in memory at a
 *       time, regardless of how many files there are in total.</li>
 *   <li><b>Merge phase:</b> repeatedly group the current set of run files
 *       into bounded-size batches of at most {@link #MERGE_FAN_IN}, read
 *       each group fully back into memory (bounded: a run already shrank
 *       to at most {@code limit} rows if a limit was given, or to one
 *       file's own row count otherwise -- both already memory-safe units
 *       from the spill phase), concatenate them (same {@link
 *       VectorSchemaRootAppender} pattern used throughout this package),
 *       and run them back through the <em>same</em> {@link
 *       SortLimitOperator#sortAndLimit} call again -- a full re-sort of a
 *       small, bounded concatenation, not a hand-written streaming k-way
 *       merge. <b>Deliberately simpler than a textbook heap-based merge,
 *       named as such:</b> re-sorting an already-mostly-sorted bounded
 *       batch from scratch is asymptotically worse (O(M log M) vs. O(M log
 *       N) for a group of N runs totaling M rows) but the difference is
 *       negligible at the bounded size each merge pass actually handles,
 *       and reusing one already-tested sort call instead of a second,
 *       separate merge algorithm is a better trade for a solo-maintained
 *       codebase. Write the merged-and-limited result to a new run file,
 *       delete the group's input runs, repeat with the new (fewer, bigger)
 *       set of runs until exactly one remains.</li>
 *   <li>Read the one remaining run back into memory and return it --
 *       the caller owns it, same contract as every other method that
 *       returns a {@link VectorSchemaRoot} in this codebase.</li>
 * </ol>
 *
 * <b>Correctness of applying {@code limit} at every pass, not just the
 * last one:</b> if a limit is given, a row that isn't among its own run's
 * local top-{@code limit} can never be in the true global top-{@code
 * limit} either -- there are already {@code limit} rows within its own
 * run alone that sort ahead of it, and merging in zero or more rows from
 * other runs only ever adds more candidates ahead of it, never fewer. So
 * truncating to {@code limit} at every spill and every merge pass is safe,
 * not just an optimization -- and it's also what keeps every merge pass's
 * input bounded even when the original table is enormous.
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
 * including reads of this class's own temp run files -- harmless (a spill
 * run's cache entry is never looked up again once deleted) but wasteful,
 * same named, accepted trade-off {@code Compactor}'s own one-shot reads
 * already carry.
 */
final class SpillableSortExecutor {

    /** Package-visible so {@link CombinedQueryExecutor} can decide whether to route here at all, and so a test can force the threshold low. */
    static final int MIN_FILES_FOR_SPILL = 4;

    private static final int MERGE_FAN_IN = 8;

    VectorSchemaRoot sortSpillingToDisk(List<FileScan> files, List<String> projectedColumns,
                                         List<SortKey> sortKeys, long limit, BufferAllocator allocator) throws IOException {
        ParquetToArrowReader reader = new ParquetToArrowReader();
        SortLimitOperator sorter = new SortLimitOperator();
        ArrowToParquetWriter writer = new ArrowToParquetWriter();

        Path spillDir = Files.createTempDirectory("labukdb-spill-sort-");
        int runCounter = 0;

        try {
            List<Path> currentRuns = new ArrayList<>();
            for (FileScan file : files) {
                try (VectorSchemaRoot decoded = reader.read(file.dataFile(), allocator, projectedColumns,
                        file.residualPredicate(), file.partitionValues())) {
                    try (VectorSchemaRoot sorted = sorter.sortAndLimit(decoded, sortKeys, limit, allocator)) {
                        Path runFile = spillDir.resolve("run-" + (runCounter++) + ".parquet");
                        writer.write(runFile.toFile(), sorted);
                        currentRuns.add(runFile);
                    }
                }
            }

            // Deliberately not deleting each pass's consumed runs as it
            // goes -- parquet-mr's HadoopOutputFile writes local files
            // through Hadoop's LocalFileSystem, which leaves a hidden
            // ".<name>.crc" sidecar next to every file it creates, so
            // tracking "which exact paths exist" file-by-file is its own
            // small trap (see this method's own git history/commit message
            // for the real DirectoryNotEmptyException this caused before
            // being caught). Simpler and more robust: never delete
            // anything individually, just wipe the whole spill directory
            // -- contents and all -- exactly once at the end, success or
            // failure. Disk space, unlike memory, isn't the resource this
            // item exists to bound, so letting every pass's runs
            // accumulate until the end is an acceptable, named trade-off.
            while (currentRuns.size() > 1) {
                List<Path> nextRuns = new ArrayList<>();
                for (int i = 0; i < currentRuns.size(); i += MERGE_FAN_IN) {
                    List<Path> group = currentRuns.subList(i, Math.min(currentRuns.size(), i + MERGE_FAN_IN));
                    Path mergedRun = spillDir.resolve("run-" + (runCounter++) + ".parquet");
                    mergeGroup(group, sortKeys, limit, allocator, reader, sorter, writer, mergedRun);
                    nextRuns.add(mergedRun);
                }
                currentRuns = nextRuns;
            }

            return reader.read(currentRuns.get(0).toFile(), allocator, null, null);
        } finally {
            deleteRecursively(spillDir);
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

    private void mergeGroup(List<Path> group, List<SortKey> sortKeys, long limit, BufferAllocator allocator,
                             ParquetToArrowReader reader, SortLimitOperator sorter, ArrowToParquetWriter writer,
                             Path mergedRun) throws IOException {
        VectorSchemaRoot combined = null;
        try {
            for (Path runFile : group) {
                try (VectorSchemaRoot run = reader.read(runFile.toFile(), allocator, null, null)) {
                    if (combined == null) {
                        combined = VectorSchemaRoot.create(run.getSchema(), allocator);
                        combined.allocateNew();
                    }
                    VectorSchemaRootAppender.append(combined, run);
                }
            }
            try (VectorSchemaRoot merged = sorter.sortAndLimit(combined, sortKeys, limit, allocator)) {
                writer.write(mergedRun.toFile(), merged);
            }
        } finally {
            if (combined != null) {
                combined.close();
            }
        }
    }
}
