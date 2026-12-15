package com.labuk.labukdb.core.decode;

import com.labuk.labukdb.core.planner.Predicate;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.io.IOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Status-table item #47 (Phase C): a process-wide cache of already-decoded
 * Parquet file batches, keyed by exactly what {@link ParquetToArrowReader#read}
 * takes besides the allocator -- file identity, column projection, residual
 * predicate, and partition values -- so a repeated query against the same
 * file under the same filter/projection (the common case for a dashboard or
 * a hot dimension table) skips the whole decode (open file, parse footer,
 * prune row groups, decompress pages, evaluate the predicate row by row)
 * and only pays for a plain Arrow-buffer copy.
 *
 * <b>One process-wide instance, not one per reader</b> -- same reasoning as
 * {@link com.labuk.labukdb.core.execution.DecodeThreadPool}: every real call
 * site ({@code QueryCommand}, {@code CombinedQueryExecutor}, {@code
 * LabukDbFlightProducer}) constructs a fresh {@link ParquetToArrowReader}
 * per query, so an instance-scoped cache (like {@link ParquetFooterCache},
 * deliberately left as-is) would barely ever see a second hit. A shared
 * singleton is what actually lets a second identical query benefit.
 *
 * <b>Why a copy, never the cached instance itself.</b> Every existing
 * caller treats the {@link VectorSchemaRoot} {@link ParquetToArrowReader#read}
 * returns as something it now owns and must close (see {@code
 * CombinedQueryExecutor}'s and {@code Compactor}'s own finally blocks) --
 * handing out the cache's own instance would mean the first caller to
 * finish its query closes the underlying Arrow buffers out from under every
 * other holder, cached copy included. So a cache hit always returns a fresh
 * {@link VectorSchemaRootAppender#append}-based copy, built on the
 * <em>caller's</em> allocator (same allocate-then-append idiom {@code
 * CombinedQueryExecutor}/{@code Compactor} already use) -- the caller's
 * normal close() only ever touches its own copy, never the cached one.
 * The cached entry itself lives on this class's own dedicated, never-closed
 * {@link RootAllocator}, so its lifetime is governed only by this cache's
 * own eviction, never by any particular query's allocator being closed.
 *
 * <b>Byte-budget bounded, not entry-count bounded</b> -- decoded batches
 * vary wildly in size (a 10-row dimension table vs. a 500,000-row fact
 * scan), so a fixed entry count would either waste most of the budget on
 * tiny tables or let one huge one blow the budget. Tracked via {@link
 * FieldVector#getBufferSize()} summed across a batch's vectors (actual
 * bytes used, not allocated capacity), evicting the least-recently-used
 * entries first via a {@link LinkedHashMap} in access-order mode. A single
 * batch larger than the whole budget is never cached at all (caching it
 * would mean immediately evicting everything else just to miss again on
 * the very next unrelated query).
 *
 * <b>Why the key canonicalizes {@link Predicate} and the file's {@code
 * TableLocation} to strings instead of using their own {@code equals}.
 * </b> Neither class overrides {@code equals}/{@code hashCode} -- both are
 * plain classes compared by reference identity, and every query builds its
 * own fresh {@link Predicate} tree (even for the textually identical SQL
 * run twice) and its own fresh {@code TableLocation}. Using either object
 * directly as a hash-map key component would mean this cache could
 * <em>never</em> hit on any predicate-bearing or location-resolved query --
 * found and fixed before writing a single test, not after. {@link
 * Predicate}'s own {@code toString()} is already a deterministic,
 * value-based rendering (column/operator/literal, recursively for AND/OR),
 * so it's reused here as the canonical form rather than inventing a second
 * one; {@code TableLocation}'s identity uses the same raw-URI-or-normalized-
 * path rule {@code TableCache.key} already established for exactly this
 * reason.
 *
 * <b>Staleness, named explicitly:</b> safe for the same reason {@link
 * ParquetFooterCache} already is -- once a Delta/Iceberg commit adds a
 * file, that file's bytes never change; a file is only ever removed via a
 * later commit, never mutated in place, and a correctly operating writer
 * never reuses a path for different content. A file dropped from the
 * active snapshot (compaction, vacuum) simply stops being looked up, so its
 * now-dead cache entry just ages out via normal LRU pressure -- never a
 * correctness problem, only a bounded, self-healing inefficiency.
 */
public final class DecodedBatchCache {

    private static final long DEFAULT_MAX_BYTES = 256L * 1024 * 1024;
    private static final DecodedBatchCache INSTANCE = new DecodedBatchCache(DEFAULT_MAX_BYTES);

    public static DecodedBatchCache get() {
        return INSTANCE;
    }

    private final long maxBytes;
    private final BufferAllocator cacheAllocator = new RootAllocator(Long.MAX_VALUE);
    private final LinkedHashMap<CacheKey, CachedBatch> entries = new LinkedHashMap<>(16, 0.75f, true);
    private long currentBytes = 0;
    private final AtomicLong hitCount = new AtomicLong();
    private final AtomicLong missCount = new AtomicLong();

    private DecodedBatchCache(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    /** Package-visible for tests only -- a tiny budget that actually forces eviction in a fast unit test. */
    DecodedBatchCache(long maxBytes, boolean testOnly) {
        this.maxBytes = maxBytes;
    }

    public record CacheKey(String locationKey, List<String> projectedColumns, String predicateKey,
                            Map<String, String> partitionValues) {
        public static CacheKey of(String locationKey, List<String> projectedColumns,
                                   Predicate residualPredicate, Map<String, String> partitionValues) {
            return new CacheKey(locationKey, projectedColumns,
                    residualPredicate == null ? "" : residualPredicate.toString(), partitionValues);
        }
    }

    @FunctionalInterface
    public interface Decoder {
        VectorSchemaRoot decode() throws IOException;
    }

    /**
     * On a hit, copies the cached batch onto {@code callerAllocator} and
     * returns it -- the caller owns and must close that copy. On a miss,
     * runs {@code decoder} (outside any lock, so concurrent misses for
     * different files/predicates still decode in parallel, unaffected by
     * this cache -- see this class's own javadoc for why that matters),
     * then stores an independent copy (on this cache's own allocator) if
     * it fits the byte budget, and returns the original decoded result
     * directly to the caller without a second copy.
     */
    public VectorSchemaRoot getOrDecode(CacheKey key, BufferAllocator callerAllocator, Decoder decoder)
            throws IOException {
        synchronized (this) {
            CachedBatch cached = entries.get(key); // access-order map: get() already bumps recency
            if (cached != null) {
                hitCount.incrementAndGet();
                return copyOf(cached.root, callerAllocator);
            }
        }

        missCount.incrementAndGet();
        VectorSchemaRoot decoded = decoder.decode();

        long bytes = estimateBytes(decoded);
        if (bytes <= maxBytes) {
            VectorSchemaRoot cacheCopy = copyOf(decoded, cacheAllocator);
            synchronized (this) {
                if (entries.containsKey(key)) {
                    // Another thread already cached this exact key while we were
                    // decoding our own copy -- redundant work from a benign race
                    // (same "build first, put if first" tolerance TableCache uses),
                    // not an error. Discard ours rather than keep two copies.
                    cacheCopy.close();
                } else {
                    evictUntilFits(bytes);
                    entries.put(key, new CachedBatch(cacheCopy, bytes));
                    currentBytes += bytes;
                }
            }
        }
        return decoded;
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized long sizeBytes() {
        return currentBytes;
    }

    public long hitCount() {
        return hitCount.get();
    }

    public long missCount() {
        return missCount.get();
    }

    /** Not currently wired to anything -- same "seam for an eventual admin action" role as {@code TableCache.evict}. */
    public synchronized void clear() {
        for (CachedBatch batch : entries.values()) {
            batch.root.close();
        }
        entries.clear();
        currentBytes = 0;
    }

    private void evictUntilFits(long incomingBytes) {
        Iterator<Map.Entry<CacheKey, CachedBatch>> it = entries.entrySet().iterator();
        while (currentBytes + incomingBytes > maxBytes && it.hasNext()) {
            Map.Entry<CacheKey, CachedBatch> oldest = it.next();
            it.remove();
            currentBytes -= oldest.getValue().byteSize;
            oldest.getValue().root.close();
        }
    }

    private static VectorSchemaRoot copyOf(VectorSchemaRoot source, BufferAllocator allocator) {
        VectorSchemaRoot copy = VectorSchemaRoot.create(source.getSchema(), allocator);
        copy.allocateNew();
        VectorSchemaRootAppender.append(copy, source);
        return copy;
    }

    private static long estimateBytes(VectorSchemaRoot root) {
        long total = 0;
        for (FieldVector vector : root.getFieldVectors()) {
            total += vector.getBufferSize();
        }
        return total;
    }

    private static final class CachedBatch {
        final VectorSchemaRoot root;
        final long byteSize;

        CachedBatch(VectorSchemaRoot root, long byteSize) {
            this.root = root;
            this.byteSize = byteSize;
        }
    }
}
