package com.labuk.labukdb.core.execution;

import org.apache.arrow.algorithm.sort.DefaultVectorComparators;
import org.apache.arrow.algorithm.sort.IndexSorter;
import org.apache.arrow.algorithm.sort.VectorValueComparator;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * {@code ORDER BY} (one or more keys, independently ascending/descending)
 * + {@code LIMIT}, built on {@code arrow-algorithm}'s real sort
 * infrastructure ({@link IndexSorter}, {@link DefaultVectorComparators})
 * rather than hand-rolled comparison logic. Produces a sorted permutation
 * of row indices first, then projects only the top {@code limit} of them
 * into the output — the input is never reordered in place.
 */
public final class SortLimitOperator {

    public VectorSchemaRoot sortAndLimit(VectorSchemaRoot input, List<SortKey> sortKeys, long limit,
                                          BufferAllocator allocator) {
        return sortAndLimit(input, sortKeys, limit, 0, allocator);
    }

    /**
     * {@code offset} -- found via differential testing against SQLite:
     * {@code LIMIT n OFFSET m} silently ignored {@code OFFSET}, returning
     * the first {@code n} rows instead of skipping {@code m} of them
     * first. {@code SqlQueryTranslator} only ever passes a non-zero {@code
     * offset} alongside a real {@code sortKeys}/{@code limit} (see {@code
     * SqlQuery#offset}'s own javadoc for why); every other existing caller
     * keeps calling the 4-arg overload above, which delegates here with
     * {@code offset == 0} and is completely unaffected.
     */
    public VectorSchemaRoot sortAndLimit(VectorSchemaRoot input, List<SortKey> sortKeys, long limit, long offset,
                                          BufferAllocator allocator) {
        int rowCount = input.getRowCount();

        try (IntVector indices = sortedIndices(input, sortKeys, allocator)) {
            int effectiveOffset = (int) Math.min(Math.max(offset, 0), rowCount);
            int remaining = rowCount - effectiveOffset;
            // Deliberately keeps "limit <= 0 means unlimited" as-is
            // (bug table/Lab issue #3's own, separate, not-yet-addressed
            // bug) -- just relative to what's left after skipping the
            // offset, same as the pre-existing no-offset behavior relative
            // to rowCount.
            long effectiveLimit = limit <= 0 ? remaining : Math.min(limit, remaining);
            return project(input, indices, effectiveOffset, (int) effectiveLimit, allocator);
        }
    }

    /**
     * The sorted permutation of {@code input}'s row indices for {@code
     * sortKeys} alone — no limit, no projection. Caller owns the returned
     * {@link IntVector} (must close it). Extracted from {@link
     * #sortAndLimit} so {@code WindowFunctionOperator} can reuse this same
     * comparator-building logic for its own per-{@code WindowFunctionSpec}
     * {@code PARTITION BY}+{@code ORDER BY} sort, rather than re-deriving
     * multi-key comparator composition a second time.
     */
    public IntVector sortedIndices(VectorSchemaRoot input, List<SortKey> sortKeys, BufferAllocator allocator) {
        int rowCount = input.getRowCount();
        IntVector indices = new IntVector("indices", allocator);
        indices.allocateNew(rowCount);
        for (int i = 0; i < rowCount; i++) {
            indices.set(i, i);
        }
        indices.setValueCount(rowCount);

        if (!sortKeys.isEmpty() && rowCount > 1) {
            List<VectorValueComparator<?>> comparators = new ArrayList<>();
            List<Boolean> ascending = new ArrayList<>();
            for (SortKey key : sortKeys) {
                FieldVector vector = input.getVector(key.column());
                VectorValueComparator<?> comparator = attachedComparatorFor(vector);
                comparators.add(comparator);
                ascending.add(key.ascending());
            }
            CompositeKeyComparator combined = new CompositeKeyComparator(comparators, ascending);

            if (rowCount >= MIN_ROWS_FOR_PARALLEL_SORT && !DecodeThreadPool.isPoolThread()) {
                sortIndicesParallel(indices, rowCount, combined);
            } else {
                // IndexSorter<ValueVector>.sort needs *a* vector argument matching the
                // comparator's declared generic type, but the composite comparator
                // ignores it — every sub-comparator is already attached to its own
                // column's vector individually, which is what actually drives compare().
                new IndexSorter<ValueVector>().sort(input.getVector(sortKeys.get(0).column()), indices, combined);
            }
        }
        return indices;
    }

    private static final int MIN_ROWS_FOR_PARALLEL_SORT = 50_000;

    /**
     * Status-table item #71 (Phase C step 3): a real parallel merge sort,
     * not a call into {@code arrow-algorithm}'s own (sequential) {@link
     * IndexSorter} -- that class has no sub-range overload to parallelize
     * underneath, so this sorts the permutation itself. Verified before
     * relying on it from multiple threads at once: {@code
     * VectorValueComparator.compare}/{@code compareNotNull} (decompiled
     * from the resolved {@code arrow-algorithm} 16.1.0 jar) only ever
     * reads the vectors {@link #attachedComparatorFor} already attached
     * once, up front, before any sorting starts -- no field is written
     * during a compare call, so concurrent reads from multiple threads
     * against the same attached comparator are safe.
     *
     * Partitions {@code [0, rowCount)} into contiguous ranges (one per
     * available processor, same convention {@code
     * HashJoinOperator#buildIndex}/{@code AggregateOperator}'s own #71
     * partitioning already use), sorts each range independently and in
     * parallel on {@link DecodeThreadPool#get()} via a plain, un-boxed
     * {@code int[]} merge sort (no {@code Integer[]}/boxed {@code
     * Comparator} — avoiding a per-element box the same way every other
     * fast path in this package already does), then merges the sorted
     * ranges together sequentially via pairwise reduction. Below {@link
     * #MIN_ROWS_FOR_PARALLEL_SORT} rows, or already running on one of
     * {@link DecodeThreadPool}'s own worker threads (same nesting-
     * deadlock concern named throughout #70/#71), the existing single-
     * threaded {@link IndexSorter} call above is used unchanged.
     */
    private void sortIndicesParallel(IntVector indices, int rowCount, CompositeKeyComparator comparator) {
        int[] array = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            array[i] = indices.get(i);
        }
        int[] buffer = new int[rowCount];

        int partitionCount = Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), rowCount / MIN_ROWS_FOR_PARALLEL_SORT));
        int chunkSize = (rowCount + partitionCount - 1) / partitionCount;

        List<int[]> chunkBounds = new ArrayList<>(partitionCount);
        List<Callable<Void>> tasks = new ArrayList<>(partitionCount);
        for (int p = 0; p < partitionCount; p++) {
            int start = p * chunkSize;
            int end = Math.min(rowCount, start + chunkSize);
            if (start >= end) {
                continue;
            }
            chunkBounds.add(new int[] {start, end});
            tasks.add(() -> {
                mergeSortRange(array, buffer, start, end, comparator);
                return null;
            });
        }

        try {
            ParallelFutures.submitAllAndCollect(DecodeThreadPool.get(), tasks, r -> { });
        } catch (IOException e) {
            // Pure in-memory computation over an already-attached, read-
            // only comparator -- this should never actually happen, but
            // the checked signature ParallelFutures shares with its I/O-
            // bound callers (#42/#70) still has to be handled here too.
            throw new RuntimeException("Parallel sort partition failed", e);
        }

        // Pairwise-merge the sorted chunks together until one remains --
        // each merge step halves the chunk count, same total work as one
        // flat N-way merge but reusing the same two-way merge() below.
        while (chunkBounds.size() > 1) {
            List<int[]> merged = new ArrayList<>((chunkBounds.size() + 1) / 2);
            for (int i = 0; i < chunkBounds.size(); i += 2) {
                if (i + 1 < chunkBounds.size()) {
                    int start = chunkBounds.get(i)[0];
                    int mid = chunkBounds.get(i + 1)[0];
                    int end = chunkBounds.get(i + 1)[1];
                    merge(array, buffer, start, mid, end, comparator);
                    merged.add(new int[] {start, end});
                } else {
                    merged.add(chunkBounds.get(i));
                }
            }
            chunkBounds = merged;
        }

        for (int i = 0; i < rowCount; i++) {
            indices.set(i, array[i]);
        }
    }

    /** Sequential merge sort over {@code array[from, to)} -- the base case each parallel partition in {@link #sortIndicesParallel} runs. */
    private static void mergeSortRange(int[] array, int[] buffer, int from, int to, CompositeKeyComparator comparator) {
        if (to - from <= 1) {
            return;
        }
        int mid = from + (to - from) / 2;
        mergeSortRange(array, buffer, from, mid, comparator);
        mergeSortRange(array, buffer, mid, to, comparator);
        merge(array, buffer, from, mid, to, comparator);
    }

    private static void merge(int[] array, int[] buffer, int from, int mid, int to, CompositeKeyComparator comparator) {
        int i = from;
        int j = mid;
        int k = from;
        while (i < mid && j < to) {
            buffer[k++] = comparator.compareNotNull(array[i], array[j]) <= 0 ? array[i++] : array[j++];
        }
        while (i < mid) {
            buffer[k++] = array[i++];
        }
        while (j < to) {
            buffer[k++] = array[j++];
        }
        System.arraycopy(buffer, from, array, from, to - from);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private VectorValueComparator<?> attachedComparatorFor(FieldVector vector) {
        VectorValueComparator comparator = DefaultVectorComparators.createDefaultComparator(vector);
        comparator.attachVector(vector);
        return comparator;
    }

    private VectorSchemaRoot project(VectorSchemaRoot input, IntVector sortedIndices, int offset, int limit,
                                      BufferAllocator allocator) {
        VectorSchemaRoot result = VectorSchemaRoot.create(input.getSchema(), allocator);
        result.allocateNew();
        for (int outRow = 0; outRow < limit; outRow++) {
            int sourceRow = sortedIndices.get(offset + outRow);
            for (FieldVector outVector : result.getFieldVectors()) {
                FieldVector sourceVector = input.getVector(outVector.getField().getName());
                outVector.copyFromSafe(sourceRow, outRow, sourceVector);
            }
        }
        result.setRowCount(limit);
        return result;
    }

    /**
     * Multiple sort keys, each independently ascending/descending — not
     * directly supported by {@code arrow-algorithm}'s own
     * {@code CompositeVectorComparator} (no per-key direction in its
     * constructor), so this composes {@code DefaultVectorComparators}
     * results itself rather than fighting that class into a shape it
     * doesn't support.
     */
    private static final class CompositeKeyComparator extends VectorValueComparator<ValueVector> {
        private final List<VectorValueComparator<?>> comparators;
        private final List<Boolean> ascending;

        CompositeKeyComparator(List<VectorValueComparator<?>> comparators, List<Boolean> ascending) {
            this.comparators = comparators;
            this.ascending = ascending;
        }

        @Override
        public int compareNotNull(int index1, int index2) {
            for (int i = 0; i < comparators.size(); i++) {
                int cmp = comparators.get(i).compare(index1, index2);
                if (!ascending.get(i)) {
                    cmp = -cmp;
                }
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        }

        @Override
        public VectorValueComparator<ValueVector> createNew() {
            List<VectorValueComparator<?>> cloned = new ArrayList<>();
            for (VectorValueComparator<?> c : comparators) {
                cloned.add(c.createNew());
            }
            return new CompositeKeyComparator(cloned, ascending);
        }
    }
}
