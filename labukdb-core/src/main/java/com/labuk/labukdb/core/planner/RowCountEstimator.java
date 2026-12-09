package com.labuk.labukdb.core.planner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.core.format.DataFileRef;

import java.util.Collection;

/**
 * Real per-table row-count estimate from each surviving file's own {@code
 * numRecords} stat — the same Delta-shaped stats JSON {@link
 * FileStatsPruner} already reads via {@code DataFileRef.getStats()},
 * written by both {@code FileStatsCollector} (Delta) and {@code
 * IcebergFileStats} (Iceberg) at commit time. Feeds status-table item #41's
 * real cardinality-based join build/probe costing, replacing the byte-size
 * heuristic {@code QueryCommand} used before this existed.
 *
 * {@link #UNKNOWN} whenever ANY scanned file is missing {@code numRecords}
 * (an older file, or a writer that didn't collect stats) — a partial sum
 * would silently understate the real row count and could flip a build/probe
 * decision the wrong way without anyone noticing. Same "a missing signal is
 * not zero" fail-open convention {@link FileStatsPruner} already uses for
 * pruning, just inverted: there, missing stats means "can't prune, keep the
 * file"; here, missing stats means "can't cost, don't trust a partial sum."
 */
public final class RowCountEstimator {

    public static final long UNKNOWN = -1;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private RowCountEstimator() {
    }

    /** Sums {@code numRecords} across every file, or {@link #UNKNOWN} if any one of them doesn't have it. */
    public static long estimate(Collection<DataFileRef> files) {
        long total = 0;
        for (DataFileRef file : files) {
            long rows = rowCount(file.getStats());
            if (rows == UNKNOWN) {
                return UNKNOWN;
            }
            total += rows;
        }
        return total;
    }

    static long rowCount(String statsJson) {
        if (statsJson == null) {
            return UNKNOWN;
        }
        JsonNode stats;
        try {
            stats = MAPPER.readTree(statsJson);
        } catch (Exception e) {
            return UNKNOWN; // malformed stats -- same fail-open FileStatsPruner uses
        }
        JsonNode numRecords = stats.get("numRecords");
        if (numRecords == null || numRecords.isNull() || !numRecords.isIntegralNumber()) {
            return UNKNOWN;
        }
        return numRecords.asLong();
    }
}
