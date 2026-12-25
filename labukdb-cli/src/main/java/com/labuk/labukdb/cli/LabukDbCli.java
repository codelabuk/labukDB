package com.labuk.labukdb.cli;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Entry point — routes to a subcommand, kubectl-style, rather than being
 * one flat flag set. {@code catalog}/{@code query}/{@code describe} each
 * live in their own class; this class only dispatches.
 *
 * <pre>
 *   delta-cli catalog add logs D:\repo\local-lakehouse-lab\lakehouse\logs_delta
 *   delta-cli catalog list
 *   delta-cli describe logs
 *   delta-cli query --table logs --filter "level=ERROR" --columns service,message
 * </pre>
 *
 * Every subcommand accepts either a catalog name or a raw path anywhere a
 * table is expected — see {@link TableResolver}.
 *
 * <b>Bug table #5: {@link #runSql} is the one structured, non-printing
 * entry point for SQL.</b> Everything else above prints to {@code
 * System.out}; it was confirmed that embedders have no alternative and
 * have to redirect {@code System.out} and hand-parse the printed table
 * themselves ({@code labuk-library}'s own {@code LocalServer.sql()}, a
 * separate project's embedding bridge). {@link #runSql} does the exact
 * same stdout-capture internally, once, tested here, and hands back a
 * {@link SqlResult} instead of raw text.
 */
public final class LabukDbCli {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
            return;
        }

        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "catalog":
                CatalogCommand.run(rest);
                break;
            case "query":
                QueryCommand.run(rest);
                break;
            case "describe":
                DescribeCommand.run(rest);
                break;
            default:
                System.err.println("Unknown subcommand: " + args[0]);
                printUsage();
                System.exit(1);
        }
    }

    /**
     * Runs {@code sql} and returns the result structured, instead of
     * printed -- see this class's own javadoc and {@link SqlResult}'s for
     * the full rationale/named limitations. Calls {@link QueryCommand#run}
     * directly (not {@link #main}, which would also need an unused
     * {@code "query"} subcommand prefix re-parsed back off) with a
     * well-formed {@code --sql}[/{@code --version}] argument list this
     * method builds itself, so {@code CliArgs.parse} never has reason to
     * fail and {@code main}'s own bad-args {@code System.exit(1)} path is
     * never reachable from here.
     *
     * <b>Named trade-off: fully serializes every concurrent caller of
     * this method</b> (and of {@link #main}/{@link QueryCommand#run}
     * directly, if anything else in the same JVM also happens to call
     * those while this is running) against each other, process-wide --
     * redirecting {@code System.out} is inherently global JVM state, not
     * per-call, so two overlapping calls could otherwise interleave each
     * other's output into one unparseable stream. {@code labuk-library}'s
     * own pre-existing code already {@code synchronized} its equivalent
     * call for this exact reason; this method keeps that same guarantee
     * instead of silently dropping it.
     */
    public static SqlResult runSql(String sql, Long version) throws Exception {
        List<String> args = new ArrayList<>(List.of("--sql", sql));
        if (version != null) {
            args.add("--version");
            args.add(String.valueOf(version));
        }

        String rawOutput;
        synchronized (LabukDbCli.class) {
            PrintStream original = System.out;
            ByteArrayOutputStream captured = new ByteArrayOutputStream();
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            try {
                QueryCommand.run(args.toArray(String[]::new));
            } finally {
                System.out.flush();
                System.setOut(original);
            }
            rawOutput = captured.toString(StandardCharsets.UTF_8);
        }
        return SqlResult.parse(rawOutput);
    }

    public static SqlResult runSql(String sql) throws Exception {
        return runSql(sql, null);
    }

    private static void printUsage() {
        System.err.println("""
                Usage: delta-cli <subcommand> [options]

                Subcommands:
                  catalog add <name> <path>   register a table under a short name
                  catalog list                show registered tables
                  catalog remove <name>       unregister a table
                  describe <name-or-path>     schema, partition columns, file count
                  query --table <name-or-path> [opts]  run a filtered/projected query — see QueryCommand
                """);
    }
}
