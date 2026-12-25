package com.labuk.labukdb.cli;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Bug table #5: a structured answer for {@link LabukDbCli#runSql}, so an
 * embedder doesn't have to redirect {@code System.out} and hand-parse
 * {@code --sql}'s own printed table itself, the way {@code labuk-library}'s
 * {@code LocalServer.sql()} (a separate project's embedding bridge) was
 * confirmed to do. {@code --sql} has no other structured result type to
 * return (every execution path ends up going through {@code QueryCommand}'s
 * shared {@code printHeader}/{@code printRows} pair and the same trailing
 * "N row(s)" convention, confirmed by reading every call site), so this
 * class <em>parses that exact, already-stable print convention</em> rather
 * than changing {@code QueryCommand} itself to build structured output
 * alongside -- the same scope choice this bug table's own original note
 * already named ("better fix than wiring SQL into the Flight wire
 * protocol"): move the parsing {@code labuk-library} already had to write
 * into labukDB itself, tested here and kept in sync with the print format
 * by this project's own test suite, rather than rearchitecting how every
 * {@code --sql} path produces its result.
 *
 * <b>Named limitation, inherited from the text format itself, not
 * introduced here:</b> a cell's value is always a {@link String} (its
 * {@code toString()} as already printed), so a real {@code NULL} is
 * indistinguishable from a literal string whose value happens to be the
 * text {@code "NULL"}, and a cell value that happens to contain the exact
 * three-character separator {@code " | "} would be mis-split -- the exact
 * same ambiguity {@code labuk-library}'s own hand-rolled parsing already
 * had, not a new one. Fixing this would mean not round-tripping through
 * text at all (the larger rearchitecture this item was already scoped to
 * avoid), not something to half-fix here.
 */
public record SqlResult(List<String> columnNames, List<List<String>> rows) {

    private static final Pattern DASHES_ONLY = Pattern.compile("-+");

    public int rowCount() {
        return rows.size();
    }

    /**
     * Parses {@code QueryCommand}'s printed {@code --sql} output. Every
     * path ends with either a bare {@code "0 row(s)"} line (no header
     * ever printed -- an empty-files/empty-scalar-subquery short-circuit)
     * or a blank line followed by {@code "N row(s)"} (optionally with a
     * {@code --limit} suffix, irrelevant here), preceded by zero or more
     * header-less summary lines (e.g. {@code printResolvedSummary}'s own
     * {@code "Table: ..."}/{@code "Files: ..."} lines), then exactly one
     * {@code name1 | name2 | ...} header line immediately followed by a
     * dashes-only separator line (confirmed single, even across a
     * multi-file streaming scan -- {@code QueryCommand}'s own {@code
     * headerPrinted} guard), then the data rows themselves. Scans
     * <em>backward</em> from the final row-count trailer to find that
     * dashes line, so arbitrary preamble text before it never needs to be
     * specifically recognized.
     *
     * Deliberate: a {@code "0 row(s)"} trailer always returns empty
     * {@code columnNames} too, even on the one path that happens to
     * still print a header before finding zero rows left after its own
     * per-file predicate decode (a {@code WHERE} that matches no rows,
     * as opposed to the separate short-circuits that skip the header
     * entirely) -- a consistent, documented empty result either way,
     * rather than leaking that print-path inconsistency into this API.
     */
    static SqlResult parse(String rawOutput) {
        List<String> lines = rawOutput.lines().toList();
        int trailerIndex = lines.size() - 1;
        while (trailerIndex >= 0 && lines.get(trailerIndex).isBlank()) {
            trailerIndex--;
        }
        if (trailerIndex < 0 || lines.get(trailerIndex).startsWith("0 row(s)")) {
            return new SqlResult(List.of(), List.of());
        }

        int dashesIndex = -1;
        for (int i = trailerIndex - 1; i >= 1; i--) {
            if (DASHES_ONLY.matcher(lines.get(i)).matches()) {
                dashesIndex = i;
                break;
            }
        }
        if (dashesIndex < 1) {
            throw new IllegalStateException("Expected a '---' table header separator in SQL output, found none: " + rawOutput);
        }

        List<String> columnNames = List.of(lines.get(dashesIndex - 1).split(" \\| "));
        List<List<String>> rows = new ArrayList<>();
        for (int i = dashesIndex + 1; i < trailerIndex; i++) {
            String line = lines.get(i);
            if (line.isBlank()) {
                continue; // the blank line printed right before the "N row(s)" trailer
            }
            rows.add(List.of(line.split(" \\| ")));
        }
        return new SqlResult(columnNames, rows);
    }
}
