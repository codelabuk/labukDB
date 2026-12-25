package com.labuk.labukdb.cli;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Bug table #5: direct unit coverage of {@link SqlResult#parse}'s text
 * parsing against hand-built sample output, isolated from actually
 * running a query (the full round trip is covered separately by {@link
 * LabukDbCliRunSqlTest}).
 */
class SqlResultParseTest {

    @Test
    void plainOutput_noPreamble_parsesHeaderAndRows() {
        String output = """
                service | amount
                -----------------
                svc-0 | 0
                svc-1 | 1

                2 row(s)""";

        SqlResult result = SqlResult.parse(output);
        assertEquals(List.of("service", "amount"), result.columnNames());
        assertEquals(List.of(List.of("svc-0", "0"), List.of("svc-1", "1")), result.rows());
    }

    @Test
    void outputWithTableAndFilesSummaryPreamble_stillParsesCorrectly() {
        String output = """
                Table: logs (version 3)
                Files: 2 / 2 (skipped 0 via partition/file-stats pruning)

                level | cnt
                -----------
                ERROR | 5
                INFO | 5

                2 row(s)""";

        SqlResult result = SqlResult.parse(output);
        assertEquals(List.of("level", "cnt"), result.columnNames());
        assertEquals(List.of(List.of("ERROR", "5"), List.of("INFO", "5")), result.rows());
    }

    @Test
    void bareZeroRows_noHeaderAtAll_returnsEmpty() {
        SqlResult result = SqlResult.parse("0 row(s)");
        assertEquals(List.of(), result.columnNames());
        assertEquals(List.of(), result.rows());
    }

    @Test
    void zeroRowsAfterAHeaderWasStillPrinted_alsoReturnsEmptyColumnNames() {
        String output = """
                service | amount
                -----------------

                0 row(s)""";

        SqlResult result = SqlResult.parse(output);
        assertEquals(List.of(), result.columnNames(), "deliberately consistent with the no-header case, see this class's own javadoc");
        assertEquals(List.of(), result.rows());
    }

    @Test
    void trailerWithLimitSuffix_stillParsesCorrectly() {
        String output = """
                amount
                ------
                3
                2
                1

                3 row(s) (hit --limit 3, more may exist)""";

        SqlResult result = SqlResult.parse(output);
        assertEquals(List.of("amount"), result.columnNames());
        assertEquals(List.of(List.of("3"), List.of("2"), List.of("1")), result.rows());
    }

    @Test
    void nullCell_preservedAsTheLiteralStringNull() {
        String output = """
                service | amount
                -----------------
                svc-0 | NULL

                1 row(s)""";

        SqlResult result = SqlResult.parse(output);
        assertEquals(List.of(List.of("svc-0", "NULL")), result.rows());
    }
}
