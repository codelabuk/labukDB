package com.labuk.labukdb.core.planner;

import com.labuk.labukdb.core.format.DataFileRef;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RowCountEstimatorTest {

    private static DataFileRef fileWithStats(String path, String statsJson) {
        return new DataFileRef(path, Map.of(), 100, statsJson);
    }

    @Test
    void estimate_sumsNumRecordsAcrossFiles() {
        DataFileRef f1 = fileWithStats("f1", "{\"numRecords\":10}");
        DataFileRef f2 = fileWithStats("f2", "{\"numRecords\":25}");

        assertEquals(35, RowCountEstimator.estimate(List.of(f1, f2)));
    }

    @Test
    void estimate_singleFile() {
        DataFileRef f1 = fileWithStats("f1", "{\"numRecords\":7,\"minValues\":{},\"maxValues\":{}}");

        assertEquals(7, RowCountEstimator.estimate(List.of(f1)));
    }

    @Test
    void estimate_emptyFileList_isZeroNotUnknown() {
        assertEquals(0, RowCountEstimator.estimate(List.of()));
    }

    @Test
    void estimate_oneFileMissingStats_isUnknownNotPartialSum() {
        DataFileRef f1 = fileWithStats("f1", "{\"numRecords\":10}");
        DataFileRef f2 = fileWithStats("f2", null); // no stats at all

        assertEquals(RowCountEstimator.UNKNOWN, RowCountEstimator.estimate(List.of(f1, f2)),
                "a partial sum would silently understate the real count -- must flag unknown instead");
    }

    @Test
    void estimate_oneFileMissingNumRecordsKey_isUnknown() {
        DataFileRef f1 = fileWithStats("f1", "{\"numRecords\":10}");
        DataFileRef f2 = fileWithStats("f2", "{\"minValues\":{},\"maxValues\":{}}"); // stats present, no numRecords

        assertEquals(RowCountEstimator.UNKNOWN, RowCountEstimator.estimate(List.of(f1, f2)));
    }

    @Test
    void estimate_malformedStatsJson_isUnknown() {
        DataFileRef f1 = fileWithStats("f1", "not valid json {{{");

        assertEquals(RowCountEstimator.UNKNOWN, RowCountEstimator.estimate(List.of(f1)));
    }

    @Test
    void estimate_nonIntegralNumRecords_isUnknown() {
        DataFileRef f1 = fileWithStats("f1", "{\"numRecords\":\"a lot\"}");

        assertEquals(RowCountEstimator.UNKNOWN, RowCountEstimator.estimate(List.of(f1)));
    }
}
