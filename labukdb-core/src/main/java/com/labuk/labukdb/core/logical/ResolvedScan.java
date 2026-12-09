package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.execution.FileScan;
import com.labuk.labukdb.core.planner.RowCountEstimator;

import java.util.List;

/**
 * What {@link LogicalPlanExecutor#resolve} produces: the files to scan and
 * everything the caller needs to either stream-and-print per file or hand
 * to {@code CombinedQueryExecutor}, plus the metadata needed to print the
 * same "Table: .../Files: ..." summary {@code QueryCommand} already prints
 * today. Metadata only — this does not execute aggregation or printing.
 *
 * {@code totalBytes} sums every surviving file's on-disk size (from
 * {@code DataFileRef.getSizeBytes()}, available for both Delta and
 * Iceberg) — the fallback signal for a join's build/probe side selection
 * when real row counts aren't available.
 *
 * {@code estimatedRowCount} is status-table item #41's real cardinality
 * signal — the sum of every surviving file's {@code numRecords} stat, via
 * {@link RowCountEstimator}, or {@link RowCountEstimator#UNKNOWN} ({@code
 * -1}) if any surviving file is missing it. {@link JoinCostModel} is the
 * one consumer; meaningless outside that use.
 */
public record ResolvedScan(List<FileScan> files, List<String> columns,
                            Aggregate aggregate, Sort sort, Limit limit,
                            long snapshotVersion, int totalFilesInSnapshot, int filesSkipped,
                            long totalBytes, long estimatedRowCount) {

    /**
     * True when {@code CombinedQueryExecutor} is genuinely required —
     * {@code Sort} or {@code Aggregate} present, either of which needs to
     * see every surviving row before producing a correct result. A bare
     * {@code Limit} with neither (see {@link #hasLimitOnly()}) does not —
     * SQL engine Phase 2's whole point.
     */
    public boolean needsCombine() {
        return aggregate != null || sort != null;
    }

    /**
     * True for e.g. {@code "SELECT x FROM t LIMIT 3"} — a cap with no
     * ordering/grouping requirement, which can stop scanning as soon as
     * enough rows are found instead of materializing every surviving file
     * first the way {@code CombinedQueryExecutor} would.
     */
    public boolean hasLimitOnly() {
        return limit != null && !needsCombine();
    }
}
