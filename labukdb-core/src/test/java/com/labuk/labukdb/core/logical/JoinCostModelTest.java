package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.planner.RowCountEstimator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JoinCostModelTest {

    @Test
    void leftIsCheaperToBuild_usesRowCounts_whenBothKnown_evenIfBytesDisagree() {
        // Bytes say "build from left" (accumulated side is smaller), but real
        // row counts say the opposite -- row counts must win when both are known.
        long accumulatedBytes = 100;
        long accumulatedRows = 1_000_000;
        long newTableBytes = 1_000;
        long newTableRows = 10;

        assertFalse(JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, accumulatedRows, newTableBytes, newTableRows),
                "new table has far fewer real rows -- it should be the build side, not the left/accumulated side");
    }

    @Test
    void leftIsCheaperToBuild_fallsBackToBytes_whenEitherRowCountUnknown() {
        long accumulatedBytes = 100;
        long newTableBytes = 1_000;

        assertTrue(JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, RowCountEstimator.UNKNOWN, newTableBytes, 10));
        assertTrue(JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, 1_000_000, newTableBytes, RowCountEstimator.UNKNOWN));
        assertTrue(JoinCostModel.leftIsCheaperToBuild(accumulatedBytes, RowCountEstimator.UNKNOWN, newTableBytes, RowCountEstimator.UNKNOWN));
    }

    @Test
    void leftIsCheaperToBuild_tieGoesToLeft_sameAsOriginalByteHeuristic() {
        assertTrue(JoinCostModel.leftIsCheaperToBuild(100, 50, 100, 50));
    }

    @Test
    void accumulateRowCount_sumsWhenBothKnown() {
        assertEquals(30, JoinCostModel.accumulateRowCount(10, 20));
    }

    @Test
    void accumulateRowCount_poisonsPermanentlyOnceUnknown() {
        assertEquals(RowCountEstimator.UNKNOWN, JoinCostModel.accumulateRowCount(RowCountEstimator.UNKNOWN, 20));
        assertEquals(RowCountEstimator.UNKNOWN, JoinCostModel.accumulateRowCount(10, RowCountEstimator.UNKNOWN));
    }
}
