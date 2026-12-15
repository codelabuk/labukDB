package com.labuk.labukdb.core.decode;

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

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Status-table item #47. Tests the cache's own mechanics directly via
 * hand-built in-memory batches -- no real Parquet file needed, since
 * {@link ParquetToArrowReader}'s own existing test suite (unchanged, still
 * passing) already covers the decode side; this covers the cache-hit/
 * cache-miss/eviction/independence/concurrency side, which is new.
 *
 * Uses {@link DecodedBatchCache#get()} (the real, shared, process-wide
 * singleton every production call site actually uses) for the hit/miss/
 * independence tests, clearing it first so an earlier test class's entries
 * can't leak into this one's hit/miss counts. The eviction test needs a
 * deliberately tiny byte budget to force eviction without allocating huge
 * batches, so it reaches the package-visible test-only constructor instead.
 */
class DecodedBatchCacheTest {

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
        DecodedBatchCache.get().clear();
    }

    @AfterEach
    void tearDown() {
        DecodedBatchCache.get().clear();
        allocator.close();
    }

    private static VectorSchemaRoot longColumnBatch(BufferAllocator allocator, long... values) {
        Field field = new Field("value", FieldType.nullable(new ArrowType.Int(64, true)), null);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator);
        root.allocateNew();
        BigIntVector vector = (BigIntVector) root.getVector("value");
        for (int i = 0; i < values.length; i++) {
            vector.setSafe(i, values[i]);
        }
        root.setRowCount(values.length);
        return root;
    }

    private static long[] readBack(VectorSchemaRoot root) {
        BigIntVector vector = (BigIntVector) root.getVector("value");
        long[] result = new long[root.getRowCount()];
        for (int i = 0; i < result.length; i++) {
            result[i] = vector.get(i);
        }
        return result;
    }

    @Test
    void cacheMiss_thenHit_decodesOnlyOnce() throws Exception {
        DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), null, Map.of());
        AtomicInteger decodeCalls = new AtomicInteger();

        try (BufferAllocator queryAllocator1 = new RootAllocator(Long.MAX_VALUE);
             BufferAllocator queryAllocator2 = new RootAllocator(Long.MAX_VALUE)) {

            try (VectorSchemaRoot first = DecodedBatchCache.get().getOrDecode(key, queryAllocator1, () -> {
                decodeCalls.incrementAndGet();
                return longColumnBatch(queryAllocator1, 1, 2, 3);
            })) {
                assertEquals(1, decodeCalls.get());
                assertTrue(java.util.Arrays.equals(new long[]{1, 2, 3}, readBack(first)));
            }

            try (VectorSchemaRoot second = DecodedBatchCache.get().getOrDecode(key, queryAllocator2, () -> {
                decodeCalls.incrementAndGet();
                return longColumnBatch(queryAllocator2, -1, -1, -1); // would prove a bug if this ever actually ran
            })) {
                assertEquals(1, decodeCalls.get(), "second call with the same key must hit the cache, not decode again");
                assertTrue(java.util.Arrays.equals(new long[]{1, 2, 3}, readBack(second)));
            }
        }
    }

    @Test
    void differentPredicateKey_isTreatedAsADifferentEntry() throws Exception {
        // Predicate has no value-based equals/hashCode of its own -- the
        // cache key canonicalizes it via toString() instead. This proves
        // that canonicalization actually distinguishes two different
        // predicates, not just that it compiles.
        com.labuk.labukdb.core.planner.Predicate predicateA =
                com.labuk.labukdb.core.planner.Predicate.compare("value", com.labuk.labukdb.core.planner.ComparisonOp.EQ, 1L);
        com.labuk.labukdb.core.planner.Predicate predicateB =
                com.labuk.labukdb.core.planner.Predicate.compare("value", com.labuk.labukdb.core.planner.ComparisonOp.EQ, 2L);

        DecodedBatchCache.CacheKey keyA = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), predicateA, Map.of());
        DecodedBatchCache.CacheKey keyB = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), predicateB, Map.of());
        AtomicInteger decodeCalls = new AtomicInteger();

        try (VectorSchemaRoot a = DecodedBatchCache.get().getOrDecode(keyA, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, 1);
        })) {
            assertEquals(1, decodeCalls.get());
            a.close();
        }
        try (VectorSchemaRoot b = DecodedBatchCache.get().getOrDecode(keyB, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, 2);
        })) {
            assertEquals(2, decodeCalls.get(), "a different predicate must be a different cache entry, not a false hit");
        }
    }

    @Test
    void samePredicateValues_differentTreeInstances_stillHits() throws Exception {
        // The flip side of the test above: two logically-identical but
        // reference-distinct Predicate trees (exactly what two separate
        // translations of the same SQL text produce) must still collide to
        // the same cache entry -- proving the fix (canonicalize to
        // toString(), don't rely on Predicate's own identity-based equals)
        // actually works, not just that distinct predicates stay distinct.
        com.labuk.labukdb.core.planner.Predicate predicateA =
                com.labuk.labukdb.core.planner.Predicate.compare("value", com.labuk.labukdb.core.planner.ComparisonOp.EQ, 7L);
        com.labuk.labukdb.core.planner.Predicate predicateAAgain =
                com.labuk.labukdb.core.planner.Predicate.compare("value", com.labuk.labukdb.core.planner.ComparisonOp.EQ, 7L);
        assertNotSame(predicateA, predicateAAgain);

        DecodedBatchCache.CacheKey keyA = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), predicateA, Map.of());
        DecodedBatchCache.CacheKey keyAAgain = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), predicateAAgain, Map.of());
        AtomicInteger decodeCalls = new AtomicInteger();

        try (VectorSchemaRoot first = DecodedBatchCache.get().getOrDecode(keyA, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, 7);
        })) {
            first.close();
        }
        try (VectorSchemaRoot second = DecodedBatchCache.get().getOrDecode(keyAAgain, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, -99);
        })) {
            assertEquals(1, decodeCalls.get(), "two reference-distinct but value-identical predicates must share one cache entry");
        }
    }

    @Test
    void closingTheReturnedCopy_doesNotCloseTheCachedEntry() throws Exception {
        DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), null, Map.of());
        AtomicInteger decodeCalls = new AtomicInteger();

        VectorSchemaRoot first = DecodedBatchCache.get().getOrDecode(key, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, 5, 6);
        });
        first.close(); // closing the caller's own copy must not touch the cache's independent copy

        try (VectorSchemaRoot second = DecodedBatchCache.get().getOrDecode(key, allocator, () -> {
            decodeCalls.incrementAndGet();
            return longColumnBatch(allocator, -1);
        })) {
            assertEquals(1, decodeCalls.get(), "closing a returned copy must not evict or corrupt the cached entry");
            assertTrue(java.util.Arrays.equals(new long[]{5, 6}, readBack(second)));
        }
    }

    @Test
    void lruEviction_evictsLeastRecentlyUsedEntryWhenBudgetExceeded() throws Exception {
        // A single-row batch's real getBufferSize() includes whatever
        // padding/alignment Arrow's own allocator applies underneath --
        // not a number worth hand-guessing (same "verify, don't assume"
        // discipline as #71's comparator thread-safety check). Probe it
        // once with a throwaway, effectively-unbounded cache, then size
        // the real test's budget relative to that measured value: enough
        // for two entries, not three.
        DecodedBatchCache probe = newCacheForTesting(Long.MAX_VALUE);
        DecodedBatchCache.CacheKey probeKey = DecodedBatchCache.CacheKey.of("probe", List.of("value"), null, Map.of());
        probe.getOrDecode(probeKey, allocator, () -> longColumnBatch(allocator, 1)).close();
        long singleEntryBytes = probe.sizeBytes();
        probe.clear();

        DecodedBatchCache cache = newCacheForTesting(singleEntryBytes * 2 + singleEntryBytes / 2);
        AtomicInteger decodeCallsKey1 = new AtomicInteger();
        AtomicInteger decodeCallsKey2 = new AtomicInteger();
        AtomicInteger decodeCallsKey3 = new AtomicInteger();

        DecodedBatchCache.CacheKey key1 = DecodedBatchCache.CacheKey.of("file-1", List.of("value"), null, Map.of());
        DecodedBatchCache.CacheKey key2 = DecodedBatchCache.CacheKey.of("file-2", List.of("value"), null, Map.of());
        DecodedBatchCache.CacheKey key3 = DecodedBatchCache.CacheKey.of("file-3", List.of("value"), null, Map.of());

        cache.getOrDecode(key1, allocator, () -> { decodeCallsKey1.incrementAndGet(); return longColumnBatch(allocator, 1); }).close();
        cache.getOrDecode(key2, allocator, () -> { decodeCallsKey2.incrementAndGet(); return longColumnBatch(allocator, 2); }).close();
        // Touch key1 again so it becomes more-recently-used than key2.
        cache.getOrDecode(key1, allocator, () -> { decodeCallsKey1.incrementAndGet(); return longColumnBatch(allocator, 1); }).close();
        assertEquals(1, decodeCallsKey1.get(), "key1's second lookup should still have been a hit before key3 forces eviction");

        // Inserting key3 should evict key2 (least recently used), not key1.
        cache.getOrDecode(key3, allocator, () -> { decodeCallsKey3.incrementAndGet(); return longColumnBatch(allocator, 3); }).close();

        cache.getOrDecode(key1, allocator, () -> { decodeCallsKey1.incrementAndGet(); return longColumnBatch(allocator, 1); }).close();
        assertEquals(1, decodeCallsKey1.get(), "key1 must still be cached -- it was the most recently used before eviction");

        cache.getOrDecode(key2, allocator, () -> { decodeCallsKey2.incrementAndGet(); return longColumnBatch(allocator, 2); }).close();
        assertEquals(2, decodeCallsKey2.get(), "key2 must have been evicted -- it was the least recently used");

        cache.clear();
    }

    @Test
    void entryLargerThanTheWholeBudget_isNeverCached() throws Exception {
        DecodedBatchCache cache = newCacheForTesting(1); // smaller than any real batch
        DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of("file-a", List.of("value"), null, Map.of());
        AtomicInteger decodeCalls = new AtomicInteger();

        cache.getOrDecode(key, allocator, () -> { decodeCalls.incrementAndGet(); return longColumnBatch(allocator, 1, 2, 3); }).close();
        cache.getOrDecode(key, allocator, () -> { decodeCalls.incrementAndGet(); return longColumnBatch(allocator, 1, 2, 3); }).close();

        assertEquals(2, decodeCalls.get(), "an entry bigger than the whole budget must never be cached, so every call is a miss");
        assertEquals(0, cache.size());
        cache.clear();
    }

    @Test
    void concurrentAccess_manyThreadsSameAndDifferentKeys_noCorruption() throws Exception {
        int threadCount = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch ready = new CountDownLatch(threadCount);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger failures = new AtomicInteger();

        try {
            for (int t = 0; t < threadCount; t++) {
                int keyIndex = t % 4; // 4 distinct keys shared across 16 threads
                pool.submit(() -> {
                    try (BufferAllocator threadAllocator = new RootAllocator(Long.MAX_VALUE)) {
                        ready.countDown();
                        go.await();
                        DecodedBatchCache.CacheKey key = DecodedBatchCache.CacheKey.of(
                                "file-" + keyIndex, List.of("value"), null, Map.of());
                        for (int i = 0; i < 20; i++) {
                            try (VectorSchemaRoot root = DecodedBatchCache.get().getOrDecode(
                                    key, threadAllocator, () -> longColumnBatch(threadAllocator, keyIndex))) {
                                long[] values = readBack(root);
                                if (values.length != 1 || values[0] != keyIndex) {
                                    failures.incrementAndGet();
                                }
                            }
                        }
                    } catch (Exception e) {
                        failures.incrementAndGet();
                    }
                });
            }
            ready.await();
            go.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS), "stress test did not finish in time");
        } finally {
            if (!pool.isShutdown()) {
                pool.shutdownNow();
            }
        }

        assertEquals(0, failures.get(), "no thread should ever observe a wrong or corrupted result");
    }

    /** Same package as {@link DecodedBatchCache} -- its test-only constructor is directly callable, no reflection needed. */
    private static DecodedBatchCache newCacheForTesting(long maxBytes) {
        return new DecodedBatchCache(maxBytes, true);
    }
}
