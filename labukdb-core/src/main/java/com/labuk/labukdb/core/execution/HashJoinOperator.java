package com.labuk.labukdb.core.execution;

import com.labuk.labukdb.core.execution.LongEncoding.CompositeLongKey;
import com.labuk.labukdb.core.execution.VarCharEncoding.CompositeVarCharKey;
import com.labuk.labukdb.core.planner.ComparisonOp;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * Hash-based equi-join — {@code INNER}, {@code LEFT}, {@code RIGHT},
 * {@code FULL}, {@code SEMI}, and {@code ANTI} — both sides already
 * fully decoded into memory (a join inherently needs to see every row
 * of at least the build side, the same assumption {@code GROUP BY}/
 * {@code ORDER BY} already make via {@code CombinedQueryExecutor}).
 *
 * <b>{@code SEMI}/{@code ANTI}/{@code NOT_IN}</b> — how SQL engine Phase
 * 4's decorrelated {@code IN}/{@code EXISTS}/{@code NOT IN}/{@code NOT
 * EXISTS} subqueries execute (see {@code core.query.SqlQueryTranslator}).
 * None of the three ever fan out, and none include the build (subquery)
 * side's columns in the output at all — the build index is still the
 * same one every other type uses, but the probe loop emits the probe
 * row at most once ({@code SEMI}: if it has any match; {@code ANTI}: if
 * it has none; {@code NOT_IN}: if it has none AND the build side had no
 * {@code NULL} key at all), via {@link #emitProbeOnly}, not {@link
 * #emitMatchedPair}.
 *
 * <b>{@code NOT_IN}'s one difference from {@code ANTI}:</b> standard
 * SQL's {@code NOT IN} NULL-poisoning rule — {@code buildHasNullKey}
 * tracks whether any build-side row was skipped for having a {@code
 * NULL} key while the build index was constructed (every other type
 * already skips these rows the same way; only {@code NOT_IN} needs to
 * remember that it happened). If so, a probe row with no match is
 * suppressed instead of emitted — the subquery's result column having
 * even one {@code NULL} makes {@code x NOT IN (...)} {@code UNKNOWN}
 * (excluded), not {@code TRUE}, for every outer row that doesn't match
 * a non-null value, per standard three-valued logic. See {@link
 * com.labuk.labukdb.core.execution.JoinType}'s own javadoc for why this
 * needs a dedicated type rather than a flag on {@code ANTI}.
 *
 * <b>{@code RIGHT} is not a real algorithm here</b> — {@code RIGHT(left,
 * right)} is exactly {@code LEFT(right, left)} with every argument
 * swapped (roots, keys, aliases), so {@link #join} delegates to the
 * {@code LEFT} case rather than duplicating it. Output column order
 * becomes right-then-left for that one call, which is safe: every
 * caller looks columns up by their alias-qualified name, never by
 * position (see {@code core.query.SqlQueryTranslator}'s own javadoc).
 *
 * <b>{@code FULL} is {@code LEFT}'s unmatched-left-row pass plus a
 * second pass for unmatched build-side rows</b> — a {@link BitSet}
 * tracks which build-side rows matched at least once during probing;
 * anything left unset gets emitted afterward with the probe side's
 * columns null. {@code INNER} keeps unmatched rows on either side
 * dropped, same as before.
 *
 * <b>Build side:</b> hashes one side by its key tuple, then probes with
 * the other. For {@code LEFT}/{@code FULL}, the non-preserved side is
 * always the build side (unchanged, fixed convention — the correctness-
 * critical null-padding logic stays simple, not entangled with a
 * performance heuristic). For {@code INNER} only, {@code buildFromLeft}
 * lets the caller pick the smaller side as the build side (a byte-size
 * heuristic — see {@code core.cli.QueryCommand} — not real cost-based
 * optimization); ignored for every other join type. A duplicate key on
 * the build side correctly produces multiple emitted rows (true
 * fan-out), and any row with a {@code null} key component never matches
 * anything, on either side — standard SQL join-key null semantics.
 *
 * Output columns are every left column followed by every right column
 * (by declared parameter order, regardless of which side was the build
 * side), each renamed {@code "<alias>.<originalName>"} — the one place
 * a SQL-level table alias becomes a physical Arrow field name, purely
 * so two same-named columns from each side don't collide in the
 * combined output. {@code leftAlias}/{@code rightAlias} may each be
 * {@code null} instead, meaning that side's columns are already in
 * their final, alias-qualified form and must be passed through
 * unrenamed — needed for a 3+-way join's later steps, whose "left" is
 * itself a previous call's already-renamed combined output (see {@code
 * core.logical.LogicalPlanBuilder}'s own javadoc for the bare-vs-
 * qualified key-name convention this pairs with).
 *
 * <b>Non-equi {@code ON} conditions (SQL engine Phase 3, non-equi
 * increment):</b> {@code residuals} is evaluated against every candidate
 * pair the equi-{@code keys} hash probe already found, immediately after
 * that lookup and before any type-specific emission decision — a
 * candidate whose equi keys matched but whose residuals didn't is simply
 * removed from {@code matches} ({@code null}/empty is treated exactly
 * like "no hash match at all," so every existing per-type branch below
 * — {@code INNER} drop, {@code LEFT}/{@code FULL} null-pad-and-preserve,
 * {@code SEMI}/{@code ANTI}/{@code NOT_IN}'s own existence check, {@code
 * FULL}'s second unmatched-build-side pass — already handles it
 * correctly with no new per-type logic). At least one equi key pair is
 * still always required ({@code HashJoinOperator} has no nested-loop
 * fallback); a purely non-equi {@code ON} (zero equi conditions) is
 * rejected at translation time instead (see {@code
 * core.query.SqlQueryTranslator}). {@code residuals} is always empty for
 * {@code SEMI}/{@code ANTI}/{@code NOT_IN} (an {@code IN}/{@code EXISTS}
 * subquery's correlation is always a plain equality, see that
 * translator's own javadoc), so this adds no behavior there.
 *
 * <b>Status-table item #72 (Phase C, the follow-up #71's own javadoc
 * named): parallel probe over one shared, sequentially-built index.</b>
 * #71 measured that parallelizing the <em>build</em> loop and merging N
 * partitions' maps back together costs about as much as a second full
 * sequential build for a mostly-unique-key build side — the thing a
 * parallel build is supposed to avoid paying twice. That finding is
 * exactly why this doesn't partition the build side at all: the build
 * index above is still the one, sequential, process built today (already
 * proven cheap per #71's own measurement), read-only and safely shared
 * once built. What <em>does</em> parallelize is the probe loop — the
 * genuinely duplicatable-fan-out-sensitive work (residual evaluation
 * plus per-matched-pair column copies) that #71's build loop never had.
 * {@link #probeChunk} runs the exact same per-row logic as before, over
 * a contiguous sub-range of probe rows, against the shared index; {@link
 * #join} splits the probe side into {@code
 * Runtime.getRuntime().availableProcessors()} contiguous chunks (fewer if
 * there aren't that many rows) once {@code probeRoot.getRowCount()}
 * crosses {@link #MIN_PROBE_ROWS_FOR_PARALLEL_PROBE}, submits each chunk
 * to {@link DecodeThreadPool}, then appends every chunk's own local
 * result root into the final one <em>in chunk order</em> (not completion
 * order) — because that ordering, not just any correct interleaving, is
 * what makes the parallel path produce byte-for-byte the same row order
 * as the original sequential loop, with no new merge-cost analog of
 * #71's map-merge problem: merging N independent output roots or N
 * independent {@link BitSet}s (FULL's unmatched-build tracking) is a
 * linear append/OR, not a second index build. {@link
 * DecodeThreadPool#isPoolThread()} guards against submitting to (and
 * blocking on) the very pool a caller might already be running on, same
 * reentrancy precaution #70/#71 established.
 */
public final class HashJoinOperator {

    /**
     * Below this many probe rows, chunking and submitting to {@link
     * DecodeThreadPool} costs more than it could ever save — same
     * "measure before assuming parallel is a win" discipline #71's own
     * javadoc applies, just on the probe side instead of the build side.
     */
    private static final int MIN_PROBE_ROWS_FOR_PARALLEL_PROBE = 50_000;

    /**
     * -1 means "decide from {@link #MIN_PROBE_ROWS_FOR_PARALLEL_PROBE} and
     * core count," same as production. Package-visible purely so {@code
     * HashJoinParallelProbeStressHarness} can force the same total probe
     * row count (and therefore the same build-index cost, paid once
     * either way) through {@code chunkCount == 1} and {@code chunkCount >
     * 1} for a true apples-to-apples measurement of the probe-chunking
     * change alone -- comparing it against many separate small join()
     * calls instead would also be measuring "index rebuilt once vs. N
     * times," a completely different and far larger effect that has
     * nothing to do with this item.
     */
    int forcedChunkCountForTesting = -1;

    public VectorSchemaRoot join(JoinType type,
                                  VectorSchemaRoot left, List<String> leftKeys, String leftAlias,
                                  VectorSchemaRoot right, List<String> rightKeys, String rightAlias,
                                  boolean buildFromLeft, List<ResidualCondition> residuals, BufferAllocator allocator) {
        if (type == JoinType.RIGHT) {
            // residuals are directional (leftColumn OP rightColumn) -- when
            // left/right swap for the LEFT delegation below, each residual's
            // two columns must swap too, AND its operator must flip (a.x >
            // b.y, read with the sides reversed, is b.y < a.x, not b.y > a.x).
            List<ResidualCondition> swappedResiduals = residuals.stream()
                    .map(r -> new ResidualCondition(r.rightColumn(), flip(r.op()), r.leftColumn()))
                    .toList();
            return join(JoinType.LEFT, right, rightKeys, rightAlias, left, leftKeys, leftAlias, false, swappedResiduals, allocator);
        }
        if (leftKeys.isEmpty() || leftKeys.size() != rightKeys.size()) {
            throw new IllegalArgumentException("Join requires at least one key pair, with equal counts on each side");
        }

        // LEFT/FULL always build from the non-preserved side (right) --
        // fixed, not cost-based. INNER is symmetric (no preserved side),
        // so buildFromLeft may pick left instead.
        boolean buildIsRight = !(type == JoinType.INNER && buildFromLeft);

        VectorSchemaRoot buildRoot = buildIsRight ? right : left;
        VectorSchemaRoot probeRoot = buildIsRight ? left : right;
        List<String> buildKeyNames = buildIsRight ? rightKeys : leftKeys;
        List<String> probeKeyNames = buildIsRight ? leftKeys : rightKeys;

        List<FieldVector> buildKeyVectors = buildKeyNames.stream().map(buildRoot::getVector).toList();
        List<FieldVector> probeKeyVectors = probeKeyNames.stream().map(probeRoot::getVector).toList();

        // Single primitive-typed key column on both sides -> hash/compare as
        // a raw long, no per-row boxed List<Object> composite key (just one
        // boxed Long per *distinct key*, same tradeoff AggregateOperator's
        // fast path already makes -- java.util.HashMap's own internals beat
        // a hand-rolled open-addressing table at the row counts measured
        // here, so this reuses a standard Map rather than a bespoke one;
        // see docs/ARCHITECTURE.md for the benchmark that showed this).
        // More than one key column, every one primitive-typed on both sides
        // -> same idea generalized via CompositeLongKey (see
        // AggregateOperator.aggregateMultiColumnFast). VARCHAR keys still
        // fall through to the boxed List<Object> path below unchanged.
        // Requiring the *same* vector class on both sides, per column,
        // mirrors the boxed path's own existing behavior: getValue() boxes
        // IntVector to Integer and BigIntVector to Long, which never
        // .equals() each other either -- so this fast path introduces no
        // new cross-type matching behavior, just a faster version of what
        // already matches.
        boolean allKeysLongEncodable = true;
        boolean allKeysVarChar = true;
        for (int i = 0; i < buildKeyVectors.size(); i++) {
            if (!LongEncoding.isLongEncodable(buildKeyVectors.get(i))
                    || buildKeyVectors.get(i).getClass() != probeKeyVectors.get(i).getClass()) {
                allKeysLongEncodable = false;
            }
            if (!VarCharEncoding.isVarChar(buildKeyVectors.get(i)) || !VarCharEncoding.isVarChar(probeKeyVectors.get(i))) {
                allKeysVarChar = false;
            }
        }
        boolean singleColumnFastPath = allKeysLongEncodable && buildKeyVectors.size() == 1;
        boolean compositeFastPath = allKeysLongEncodable && buildKeyVectors.size() > 1;
        // Phase B of the boxed-path audit: every key column VARCHAR on
        // both sides -> hash/compare raw bytes directly, no boxed
        // List<Object> key (see VarCharEncoding's own javadoc). Parallel
        // to the long-encodable fast paths above, not unified with them --
        // a join mixing a VARCHAR key column with a long-encodable one
        // still falls through to the boxed path below.
        boolean varCharFastPath = allKeysVarChar;

        // NOT_IN only: whether any build-side row was skipped below for
        // having a NULL key -- see this class's own javadoc for why that
        // fact (not just "did the probe row match") decides NOT_IN's
        // no-match outcome.
        boolean buildHasNullKey = false;

        Map<Long, List<Integer>> longIndex = null;
        Map<CompositeLongKey, List<Integer>> compositeIndex = null;
        Map<CompositeVarCharKey, List<Integer>> varCharIndex = null;
        Map<List<Object>, List<Integer>> boxedIndex = null;
        if (singleColumnFastPath) {
            FieldVector buildKey = buildKeyVectors.get(0);
            longIndex = new LinkedHashMap<>();
            for (int row = 0; row < buildRoot.getRowCount(); row++) {
                if (buildKey.isNull(row)) {
                    buildHasNullKey = true; // a null key component never matches -- standard SQL join semantics
                    continue;
                }
                longIndex.computeIfAbsent(LongEncoding.encodeLong(buildKey, row), k -> new ArrayList<>()).add(row);
            }
        } else if (compositeFastPath) {
            compositeIndex = new LinkedHashMap<>();
            for (int row = 0; row < buildRoot.getRowCount(); row++) {
                CompositeLongKey key = compositeKeyTuple(buildKeyVectors, row);
                if (key == null) {
                    buildHasNullKey = true; // any null key component never matches -- same rule as the boxed path
                    continue;
                }
                compositeIndex.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        } else if (varCharFastPath) {
            varCharIndex = new LinkedHashMap<>();
            for (int row = 0; row < buildRoot.getRowCount(); row++) {
                CompositeVarCharKey key = compositeVarCharKeyTuple(buildKeyVectors, row);
                if (key == null) {
                    buildHasNullKey = true; // any null key component never matches -- same rule as the boxed path
                    continue;
                }
                varCharIndex.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        } else {
            boxedIndex = new LinkedHashMap<>();
            for (int row = 0; row < buildRoot.getRowCount(); row++) {
                List<Object> key = keyTuple(buildKeyVectors, row);
                if (key == null) {
                    buildHasNullKey = true;
                    continue;
                }
                boxedIndex.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        }

        boolean semiOrAnti = type == JoinType.SEMI || type == JoinType.ANTI || type == JoinType.NOT_IN;

        List<Field> outputFields = new ArrayList<>();
        for (Field field : left.getSchema().getFields()) {
            outputFields.add(leftAlias == null ? field : renamed(field, leftAlias));
        }
        if (!semiOrAnti) {
            // SEMI/ANTI only ever assert "does a match exist" -- the build
            // (subquery) side's own columns never appear in the output,
            // unlike every other join type.
            for (Field field : right.getSchema().getFields()) {
                outputFields.add(rightAlias == null ? field : renamed(field, rightAlias));
            }
        }
        Schema outputSchema = new Schema(outputFields);
        VectorSchemaRoot result = VectorSchemaRoot.create(outputSchema, allocator);
        result.allocateNew();

        List<FieldVector> leftAllVectors = left.getFieldVectors();
        List<FieldVector> rightAllVectors = right.getFieldVectors();
        int leftFieldCount = leftAllVectors.size();
        int rightFieldCount = rightAllVectors.size();

        BuildIndex buildIndex = new BuildIndex(singleColumnFastPath, compositeFastPath, varCharFastPath,
                longIndex, compositeIndex, varCharIndex, boxedIndex);
        // Captured once, after every assignment above has already happened --
        // buildHasNullKey itself isn't effectively final (it's set across
        // several branches above), so the lambda below closes over this
        // fixed copy instead.
        boolean buildHasNullKeyFinal = buildHasNullKey;

        int probeRowCount = probeRoot.getRowCount();
        int chunkCount = forcedChunkCountForTesting > 0 ? Math.min(forcedChunkCountForTesting, Math.max(1, probeRowCount))
                : (probeRowCount >= MIN_PROBE_ROWS_FOR_PARALLEL_PROBE && !DecodeThreadPool.isPoolThread())
                ? Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), probeRowCount))
                : 1;
        int rowsPerChunk = chunkCount == 0 ? 0 : (probeRowCount + chunkCount - 1) / chunkCount;

        List<Callable<ChunkResult>> tasks = new ArrayList<>(chunkCount);
        for (int c = 0; c < chunkCount; c++) {
            int start = c * rowsPerChunk;
            int end = Math.min(probeRowCount, start + rowsPerChunk);
            if (start >= end) {
                continue;
            }
            tasks.add(() -> probeChunk(start, end, type, buildIsRight, buildHasNullKeyFinal, buildIndex,
                    probeKeyVectors, residuals, left, right, leftAllVectors, rightAllVectors, rightFieldCount,
                    buildRoot.getRowCount(), outputSchema, allocator));
        }

        List<ChunkResult> chunkResults = tasks.size() <= 1 ? runSequentially(tasks) : runOnDecodeThreadPool(tasks);

        BitSet matchedBuildRows = type == JoinType.FULL ? new BitSet(buildRoot.getRowCount()) : null;
        try {
            // Appended in chunk order (tasks.get(i) corresponds to
            // chunkResults.get(i) regardless of which finished first --
            // see this class's own javadoc for why that ordering matters).
            for (ChunkResult chunkResult : chunkResults) {
                VectorSchemaRootAppender.append(result, chunkResult.localResult());
                if (matchedBuildRows != null) {
                    matchedBuildRows.or(chunkResult.matchedBuildRows());
                }
            }
        } finally {
            for (ChunkResult chunkResult : chunkResults) {
                chunkResult.localResult().close();
            }
        }

        int outRow = result.getRowCount();
        if (type == JoinType.FULL) {
            // Unmatched build-side (right) rows -- preserve them, null-pad
            // the left side. buildRoot == right whenever type == FULL (see
            // buildIsRight above), so matchedBuildRows indexes right's rows.
            for (int r = 0; r < buildRoot.getRowCount(); r++) {
                if (!matchedBuildRows.get(r)) {
                    outRow = emitBuildOnlyNullPadded(r, leftFieldCount, rightAllVectors, result, outRow);
                }
            }
            result.setRowCount(outRow);
        }

        return result;
    }

    /** Everything one probe chunk needs to look itself up against the shared, already-built, read-only build index -- see this class's own javadoc for why the build side itself is never chunked. */
    private record BuildIndex(boolean singleColumnFastPath, boolean compositeFastPath, boolean varCharFastPath,
                               Map<Long, List<Integer>> longIndex, Map<CompositeLongKey, List<Integer>> compositeIndex,
                               Map<CompositeVarCharKey, List<Integer>> varCharIndex, Map<List<Object>, List<Integer>> boxedIndex) {
        List<Integer> lookup(List<FieldVector> probeKeyVectors, int p) {
            if (singleColumnFastPath) {
                FieldVector probeKey = probeKeyVectors.get(0);
                return probeKey.isNull(p) ? null : longIndex.get(LongEncoding.encodeLong(probeKey, p));
            } else if (compositeFastPath) {
                CompositeLongKey key = compositeKeyTuple(probeKeyVectors, p);
                return key == null ? null : compositeIndex.get(key);
            } else if (varCharFastPath) {
                CompositeVarCharKey key = compositeVarCharKeyTuple(probeKeyVectors, p);
                return key == null ? null : varCharIndex.get(key);
            } else {
                List<Object> key = keyTuple(probeKeyVectors, p);
                return key == null ? null : boxedIndex.get(key);
            }
        }
    }

    /**
     * One probe chunk's own output root plus (FULL only) its own view of
     * which build rows it matched -- both merged into the caller's shared
     * state only after every chunk has finished, never concurrently.
     * Package-private, not {@code private}, specifically so a test can
     * build one directly against a real allocator to prove {@link
     * #runOnDecodeThreadPool} never leaks a chunk's {@code localResult}
     * (bug table #12) -- same package-private-for-testing convention
     * {@code QueryCommand.scanAndPrintUpToLimit} already uses.
     */
    record ChunkResult(VectorSchemaRoot localResult, BitSet matchedBuildRows) {
    }

    /**
     * Runs {@code tasks} with no executor at all -- used whenever there's
     * exactly one chunk (the join is too small to bother, or this call is
     * already running on a {@link DecodeThreadPool} worker thread), so the
     * non-parallel case pays zero submission/Future overhead and behaves
     * identically to the pre-#72 code.
     */
    private static List<ChunkResult> runSequentially(List<Callable<ChunkResult>> tasks) {
        List<ChunkResult> results = new ArrayList<>(tasks.size());
        for (Callable<ChunkResult> task : tasks) {
            try {
                results.add(task.call());
            } catch (Exception e) {
                throw e instanceof RuntimeException re ? re : new RuntimeException(e);
            }
        }
        return results;
    }

    /**
     * Submits every chunk to {@link DecodeThreadPool} and blocks on each in
     * chunk order -- correctness (ordering, matched-row union) never
     * depends on completion order, only this collection order does.
     * Package-private, not {@code private} (see {@link ChunkResult}'s own
     * javadoc for why).
     *
     * <p><b>Bug table #12 fix:</b> every future is always waited on, even
     * after an earlier one has already failed -- the old code's loop broke
     * out of {@code future.get()} on the first failure and only closed the
     * successes already collected up to that point, leaking the {@code
     * VectorSchemaRoot} (off-heap Arrow buffers) of any later chunk that
     * went on to finish successfully on its own pool thread, since nothing
     * ever retrieved or closed it. This drains every future regardless of
     * outcome, remembers only the first failure, closes every success once
     * all are in hand if any failure occurred, and re-raises that first
     * failure -- same observable success/failure behavior as before, just
     * without ever leaving a completed chunk's result unretrieved.
     */
    static List<ChunkResult> runOnDecodeThreadPool(List<Callable<ChunkResult>> tasks) {
        List<Future<ChunkResult>> futures = new ArrayList<>(tasks.size());
        for (Callable<ChunkResult> task : tasks) {
            futures.add(DecodeThreadPool.get().submit(task));
        }
        List<ChunkResult> results = new ArrayList<>(tasks.size());
        Throwable firstFailure = null;
        boolean interrupted = false;
        for (Future<ChunkResult> future : futures) {
            try {
                results.add(future.get());
            } catch (ExecutionException e) {
                if (firstFailure == null) {
                    firstFailure = e.getCause();
                }
            } catch (InterruptedException e) {
                interrupted = true;
                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (firstFailure == null) {
            return results;
        }
        for (ChunkResult result : results) {
            result.localResult().close();
        }
        throw firstFailure instanceof RuntimeException re ? re : new RuntimeException("A parallel probe chunk failed", firstFailure);
    }

    /**
     * Exactly the pre-#72 per-row probe loop body, scoped to {@code [startProbeRow, endProbeRow)}
     * and writing into its own fresh local result root instead of a shared one -- see this class's
     * own top-level javadoc for why that's the whole trick (shared, read-only index; independent,
     * mergeable-after-the-fact output).
     */
    private static ChunkResult probeChunk(int startProbeRow, int endProbeRow, JoinType type, boolean buildIsRight,
                                           boolean buildHasNullKey, BuildIndex buildIndex, List<FieldVector> probeKeyVectors,
                                           List<ResidualCondition> residuals, VectorSchemaRoot left, VectorSchemaRoot right,
                                           List<FieldVector> leftAllVectors, List<FieldVector> rightAllVectors,
                                           int rightFieldCount, int buildRowCount, Schema outputSchema, BufferAllocator allocator) {
        VectorSchemaRoot localResult = VectorSchemaRoot.create(outputSchema, allocator);
        localResult.allocateNew();
        BitSet matchedBuildRows = type == JoinType.FULL ? new BitSet(buildRowCount) : null;

        int outRow = 0;
        for (int p = startProbeRow; p < endProbeRow; p++) {
            List<Integer> matches = buildIndex.lookup(probeKeyVectors, p);

            if (matches != null && !residuals.isEmpty()) {
                List<Integer> residualMatches = new ArrayList<>();
                for (int buildMatchRow : matches) {
                    int leftRow = buildIsRight ? p : buildMatchRow;
                    int rightRow = buildIsRight ? buildMatchRow : p;
                    if (residualsSatisfied(residuals, left, leftRow, right, rightRow)) {
                        residualMatches.add(buildMatchRow);
                    }
                }
                matches = residualMatches.isEmpty() ? null : residualMatches;
            }

            if (matches == null) {
                if (type == JoinType.INNER || type == JoinType.SEMI) {
                    continue; // dropped -- INNER's standard semantics; SEMI asserts "a match exists," and none did
                }
                if (type == JoinType.ANTI) {
                    // ANTI asserts "no match exists" -- this probe row qualifies, emit it once, own columns only.
                    outRow = emitProbeOnly(p, leftAllVectors, localResult, outRow);
                    continue;
                }
                if (type == JoinType.NOT_IN) {
                    // Same as ANTI, UNLESS the subquery's own result column
                    // had a NULL anywhere -- then "no match" is UNKNOWN, not
                    // TRUE, so this probe row is suppressed instead of
                    // emitted (standard SQL NULL-poisoning, see javadoc).
                    if (!buildHasNullKey) {
                        outRow = emitProbeOnly(p, leftAllVectors, localResult, outRow);
                    }
                    continue;
                }
                // LEFT/FULL: buildIsRight is always true here (see above),
                // so the probe side is always "left" -- preserve it,
                // null-pad the right side.
                outRow = emitProbeOnlyNullPadded(p, leftAllVectors, rightFieldCount, localResult, outRow);
                continue;
            }

            if (type == JoinType.SEMI) {
                // A match exists -- emit this probe row once, regardless of
                // how many build-side rows matched (no fan-out: SEMI only
                // ever asserts existence, never multiplies rows).
                outRow = emitProbeOnly(p, leftAllVectors, localResult, outRow);
                continue;
            }
            if (type == JoinType.ANTI || type == JoinType.NOT_IN) {
                continue; // a match exists -- the condition fails either way, drop this probe row
            }

            for (int buildMatchRow : matches) {
                if (matchedBuildRows != null) {
                    matchedBuildRows.set(buildMatchRow);
                }
                int leftRow = buildIsRight ? p : buildMatchRow;
                int rightRow = buildIsRight ? buildMatchRow : p;
                outRow = emitMatchedPair(leftRow, rightRow, leftAllVectors, rightAllVectors, localResult, outRow);
            }
        }

        localResult.setRowCount(outRow);
        return new ChunkResult(localResult, matchedBuildRows);
    }

    private static int emitMatchedPair(int leftRow, int rightRow, List<FieldVector> leftAllVectors,
                                        List<FieldVector> rightAllVectors, VectorSchemaRoot result, int outRow) {
        int col = 0;
        for (FieldVector v : leftAllVectors) {
            copyValue(v, leftRow, result.getVector(col++), outRow);
        }
        for (FieldVector v : rightAllVectors) {
            copyValue(v, rightRow, result.getVector(col++), outRow);
        }
        return outRow + 1;
    }

    /** SEMI/ANTI: the probe row's own columns only -- no right-side columns exist in this output schema at all. */
    private static int emitProbeOnly(int leftRow, List<FieldVector> leftAllVectors, VectorSchemaRoot result, int outRow) {
        int col = 0;
        for (FieldVector v : leftAllVectors) {
            copyValue(v, leftRow, result.getVector(col++), outRow);
        }
        return outRow + 1;
    }

    /** A probe-side (always left, for LEFT/FULL) row with no match -- its own columns copied, every right column null. */
    private static int emitProbeOnlyNullPadded(int leftRow, List<FieldVector> leftAllVectors, int rightFieldCount,
                                                 VectorSchemaRoot result, int outRow) {
        int col = 0;
        for (FieldVector v : leftAllVectors) {
            copyValue(v, leftRow, result.getVector(col++), outRow);
        }
        for (int i = 0; i < rightFieldCount; i++) {
            result.getVector(col++).setNull(outRow);
        }
        return outRow + 1;
    }

    /** An unmatched build-side (always right, for FULL) row -- every left column null, its own columns copied. */
    private static int emitBuildOnlyNullPadded(int rightRow, int leftFieldCount, List<FieldVector> rightAllVectors,
                                                VectorSchemaRoot result, int outRow) {
        int col = 0;
        for (int i = 0; i < leftFieldCount; i++) {
            result.getVector(col++).setNull(outRow);
        }
        for (FieldVector v : rightAllVectors) {
            copyValue(v, rightRow, result.getVector(col++), outRow);
        }
        return outRow + 1;
    }

    /**
     * One candidate pair, already equi-matched by the hash probe -- every
     * {@code residuals} entry must also hold, same {@code AND} semantics
     * {@code ON a.x = b.y AND a.amt > b.threshold} already implies. A
     * {@code NULL} on either side of any residual comparison never
     * satisfies it, standard SQL comparison-with-NULL semantics (same rule
     * {@code PredicateFilterOperator}/{@code decode.PredicateMatcher}
     * already apply).
     */
    private static boolean residualsSatisfied(List<ResidualCondition> residuals, VectorSchemaRoot left, int leftRow,
                                        VectorSchemaRoot right, int rightRow) {
        for (ResidualCondition residual : residuals) {
            FieldVector leftVector = left.getVector(residual.leftColumn());
            FieldVector rightVector = right.getVector(residual.rightColumn());
            if (leftVector.isNull(leftRow) || rightVector.isNull(rightRow)) {
                return false;
            }
            int cmp = compareBoxed(getValue(leftVector, leftRow), getValue(rightVector, rightRow), residual);
            boolean satisfied = switch (residual.op()) {
                case EQ -> cmp == 0;
                case NEQ -> cmp != 0;
                case LT -> cmp < 0;
                case LTE -> cmp <= 0;
                case GT -> cmp > 0;
                case GTE -> cmp >= 0;
            };
            if (!satisfied) {
                return false;
            }
        }
        return true;
    }

    /** Same boxed-value comparison scope as {@link #getValue}'s own type set -- String compared lexicographically, every other supported type numerically. */
    private static int compareBoxed(Object left, Object right, ResidualCondition residual) {
        if (left instanceof String ls && right instanceof String rs) {
            return ls.compareTo(rs);
        }
        if (left instanceof Boolean lb && right instanceof Boolean rb) {
            return Boolean.compare(lb, rb);
        }
        if (left instanceof Number ln && right instanceof Number rn) {
            return Double.compare(ln.doubleValue(), rn.doubleValue());
        }
        throw new IllegalArgumentException("Residual join condition '" + residual
                + "' compares incompatible column types: " + left.getClass() + " vs " + right.getClass());
    }

    private static ComparisonOp flip(ComparisonOp op) {
        return switch (op) {
            case EQ -> ComparisonOp.EQ;
            case NEQ -> ComparisonOp.NEQ;
            case GT -> ComparisonOp.LT;
            case GTE -> ComparisonOp.LTE;
            case LT -> ComparisonOp.GT;
            case LTE -> ComparisonOp.GTE;
        };
    }

    private static List<Object> keyTuple(List<FieldVector> keyVectors, int row) {
        List<Object> key = new ArrayList<>(keyVectors.size());
        for (FieldVector v : keyVectors) {
            if (v.isNull(row)) {
                return null;
            }
            key.add(getValue(v, row));
        }
        return key;
    }

    /**
     * Join-key analog of {@link #keyTuple}, for the composite long-
     * encodable fast path: returns {@code null} (never matches, same as
     * {@code keyTuple}) the moment any key column is null -- unlike
     * {@link AggregateOperator}'s grouping case, a join key has no "all
     * NULLs form one group" rule, so there's no need for a null bitmask
     * here at all; a row either fully qualifies or is skipped entirely.
     */
    private static CompositeLongKey compositeKeyTuple(List<FieldVector> keyVectors, int row) {
        long[] values = new long[keyVectors.size()];
        for (int i = 0; i < keyVectors.size(); i++) {
            FieldVector v = keyVectors.get(i);
            if (v.isNull(row)) {
                return null;
            }
            values[i] = LongEncoding.encodeLong(v, row);
        }
        return new CompositeLongKey(values, 0L);
    }

    /** VARCHAR analog of {@link #compositeKeyTuple} -- returns {@code null} the moment any key column is null, same join-key semantics, no null bitmask needed. */
    private static CompositeVarCharKey compositeVarCharKeyTuple(List<FieldVector> keyVectors, int row) {
        VarCharVector[] vectors = new VarCharVector[keyVectors.size()];
        int[] rows = new int[keyVectors.size()];
        for (int i = 0; i < keyVectors.size(); i++) {
            VarCharVector v = (VarCharVector) keyVectors.get(i);
            if (v.isNull(row)) {
                return null;
            }
            vectors[i] = v;
            rows[i] = row;
        }
        return new CompositeVarCharKey(vectors, rows, 0L);
    }

    /**
     * Status-table item #71 (Phase C step 3): a partitioned, parallel
     * build was attempted here and measured directly (see {@code
     * OperatorParallelismStressHarness}) before being reverted. The
     * per-row build loop itself (null-check, encode, {@code
     * computeIfAbsent}+{@code add}) is cheap enough that there's no real
     * per-row work to amortize across threads, and merging N partitions'
     * independent maps back into one costs roughly one hashmap operation
     * per <em>distinct key across the whole build side</em> -- for a
     * build side with mostly-unique keys (the common case: joining on a
     * primary key), that merge pass costs about as much as a second full
     * sequential build, which is exactly what parallelizing the first
     * build was supposed to avoid paying twice. Measured on this machine,
     * 1,000,000 build rows with unique keys: 0.61x (a regression, not a
     * win). A correct parallel hash join partitions build <em>and</em>
     * probe rows by {@code hash(key) % partitionCount} up front so each
     * partition's keys are disjoint by construction (no re-hash-everything
     * merge needed) -- a bigger restructuring of this operator's probe
     * loop too, not just its build loop, and out of scope for what this
     * item's budget covers. Named here, not silently dropped: #71's other
     * two pieces ({@code AggregateOperator}'s partial-aggregate-then-merge,
     * {@code SortLimitOperator}'s parallel merge sort) both measured real
     * wins and are in place; this one piece is reverted to its original,
     * unchanged sequential form above.
     */
    private Field renamed(Field field, String alias) {
        return new Field(alias + "." + field.getName(), field.getFieldType(), field.getChildren());
    }

    /**
     * Primitive-to-primitive copy, no {@code Object} ever created -- this
     * runs once per column per *matched pair*, the highest-volume site in
     * the whole operator (a duplicate build-side key multiplies it by the
     * fan-out), so boxing here is the first thing worth removing. {@code
     * getValue} below still exists for the key-extraction path, which only
     * avoids per-row boxing for primitive-typed key columns (see {@code
     * singleColumnFastPath}/{@code compositeFastPath} in {@link #join}) --
     * VARCHAR keys still need it.
     */
    private static void copyValue(FieldVector src, int srcIdx, FieldVector dest, int destIdx) {
        if (src.isNull(srcIdx)) {
            dest.setNull(destIdx);
            return;
        }
        if (src instanceof IntVector s) ((IntVector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof BigIntVector s) ((BigIntVector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof Float4Vector s) ((Float4Vector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof Float8Vector s) ((Float8Vector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof BitVector s) ((BitVector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof VarCharVector s) ((VarCharVector) dest).setSafe(destIdx, s.get(srcIdx));
        else if (src instanceof TimeStampMicroVector s) ((TimeStampMicroVector) dest).setSafe(destIdx, s.get(srcIdx));
        else throw new UnsupportedOperationException("Unsupported vector type in execution/: " + src.getClass());
    }

    // Same boxed-value get/set pattern AggregateOperator already uses -- two
    // independent, small occurrences don't yet justify a shared utility.
    private static Object getValue(FieldVector vector, int index) {
        if (vector.isNull(index)) {
            return null;
        }
        if (vector instanceof IntVector v) return v.get(index);
        if (vector instanceof BigIntVector v) return v.get(index);
        if (vector instanceof Float4Vector v) return v.get(index);
        if (vector instanceof Float8Vector v) return v.get(index);
        if (vector instanceof BitVector v) return v.get(index) != 0;
        if (vector instanceof VarCharVector v) return new String(v.get(index), StandardCharsets.UTF_8);
        if (vector instanceof TimeStampMicroVector v) return v.get(index);
        throw new UnsupportedOperationException("Unsupported vector type in execution/: " + vector.getClass());
    }
}
