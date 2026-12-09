package com.labuk.labukdb.core.logical;

import com.labuk.labukdb.core.format.DeltaTableFormat;
import com.labuk.labukdb.core.planner.RowCountEstimator;
import com.labuk.labukdb.core.query.SqlQuery;
import com.labuk.labukdb.core.query.SqlQueryTranslator;
import com.labuk.labukdb.core.storage.TableLocation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Proves {@link LogicalPlanExecutor#resolve} against a real local Delta
 * fixture — the format-agnostic resolution step, exercised here for
 * Delta; the identical path for Iceberg is already proven end-to-end by
 * {@code QueryCommandIcebergIntegrationTest}/{@code
 * QueryCommandIcebergMinioIntegrationTest} in {@code labukdb-cli}, which
 * depends on both this module and {@code labukdb-format-iceberg} — a
 * dependency {@code labukdb-core}'s own test tree can't take.
 */
class LogicalPlanExecutorTest {

    private void writeFixtureCommit(Path tableRoot) throws Exception {
        Path logDir = tableRoot.resolve("_delta_log");
        Files.createDirectories(logDir);

        String schemaString = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"amount\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}";

        String commit = String.join("\n",
                "{\"commitInfo\":{\"timestamp\":1732000000000,\"operation\":\"CREATE TABLE\"}}",
                "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}",
                "{\"metaData\":{\"id\":\"logical-plan-executor-test\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                        + "\"schemaString\":\"" + schemaString.replace("\"", "\\\"") + "\","
                        + "\"partitionColumns\":[\"level\"],\"configuration\":{},\"createdTime\":1732000000000}}",
                "{\"add\":{\"path\":\"level=ERROR/part-0.snappy.parquet\",\"partitionValues\":{\"level\":\"ERROR\"},"
                        + "\"size\":12345,\"modificationTime\":1732000000500,\"dataChange\":true}}",
                "{\"add\":{\"path\":\"level=INFO/part-0.snappy.parquet\",\"partitionValues\":{\"level\":\"INFO\"},"
                        + "\"size\":67890,\"modificationTime\":1732000000500,\"dataChange\":true}}"
        );
        Files.writeString(logDir.resolve("00000000000000000000.json"), commit + "\n");
    }

    @Test
    void resolve_plainSelect_resolvesAllFilesNoCombine(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertEquals(2, resolved.files().size(), "both partitions survive -- no WHERE clause to prune on");
        assertEquals(0, resolved.snapshotVersion());
        assertEquals(2, resolved.totalFilesInSnapshot());
        assertEquals(0, resolved.filesSkipped());
        assertFalse(resolved.needsCombine());
        assertNull(resolved.aggregate());
        assertNull(resolved.sort());
        assertNull(resolved.limit());
    }

    @Test
    void resolve_withPartitionPredicate_prunesToOneFile(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs WHERE level = 'ERROR'");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertEquals(1, resolved.files().size(), "partition pruning via the pushed-down predicate must skip the INFO file");
        assertEquals(1, resolved.filesSkipped());
    }

    @Test
    void resolve_groupByAggregate_needsCombineAndRequestsOnlyNeededColumns(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate(
                "SELECT level, COUNT(amount) AS cnt FROM logs GROUP BY level");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertTrue(resolved.needsCombine());
        assertNotNull(resolved.aggregate());
        assertEquals(List.of("level", "amount"), resolved.columns(),
                "needed columns = group-by column + aggregate input column, the same union QueryCommand computed inline before this rule existed");
    }

    /**
     * SQL engine Phase 2's whole premise: a bare {@code LIMIT} with no
     * {@code ORDER BY}/{@code GROUP BY} must NOT require {@code
     * CombinedQueryExecutor} -- {@code hasLimitOnly()} is the new signal
     * {@code QueryCommand} uses to route it to the early-stop streaming
     * path instead.
     */
    @Test
    void resolve_limitWithoutOrderByOrGroupBy_hasLimitOnlyNotCombine(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs LIMIT 3");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertFalse(resolved.needsCombine(), "a bare LIMIT alone must not force CombinedQueryExecutor");
        assertTrue(resolved.hasLimitOnly());
        assertNotNull(resolved.limit());
        assertEquals(3, resolved.limit().limit());
        assertNull(resolved.aggregate());
        assertNull(resolved.sort());
    }

    /** #41: status-quo fixture has no {@code stats} field at all on either file. */
    @Test
    void resolve_noFileStats_estimatedRowCountIsUnknown(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertEquals(RowCountEstimator.UNKNOWN, resolved.estimatedRowCount(),
                "neither file has a stats blob -- must not silently report 0 rows");
    }

    private void writeFixtureCommitWithStats(Path tableRoot) throws Exception {
        Path logDir = tableRoot.resolve("_delta_log");
        Files.createDirectories(logDir);

        String schemaString = "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"amount\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}";

        String commit = String.join("\n",
                "{\"commitInfo\":{\"timestamp\":1732000000000,\"operation\":\"CREATE TABLE\"}}",
                "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}",
                "{\"metaData\":{\"id\":\"logical-plan-executor-test-stats\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                        + "\"schemaString\":\"" + schemaString.replace("\"", "\\\"") + "\","
                        + "\"partitionColumns\":[\"level\"],\"configuration\":{},\"createdTime\":1732000000000}}",
                "{\"add\":{\"path\":\"level=ERROR/part-0.snappy.parquet\",\"partitionValues\":{\"level\":\"ERROR\"},"
                        + "\"size\":12345,\"modificationTime\":1732000000500,\"dataChange\":true,"
                        + "\"stats\":\"{\\\"numRecords\\\":30}\"}}",
                "{\"add\":{\"path\":\"level=INFO/part-0.snappy.parquet\",\"partitionValues\":{\"level\":\"INFO\"},"
                        + "\"size\":67890,\"modificationTime\":1732000000500,\"dataChange\":true,"
                        + "\"stats\":\"{\\\"numRecords\\\":70}\"}}"
        );
        Files.writeString(logDir.resolve("00000000000000000000.json"), commit + "\n");
    }

    @Test
    void resolve_withFileStats_estimatedRowCountSumsNumRecords(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommitWithStats(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertEquals(100, resolved.estimatedRowCount(), "30 (ERROR) + 70 (INFO)");
    }

    @Test
    void resolve_withFileStatsAndPartitionPredicate_estimatedRowCountReflectsOnlySurvivingFile(
            @TempDir Path tableRoot) throws Exception {
        writeFixtureCommitWithStats(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs WHERE level = 'ERROR'");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), null, null);

        assertEquals(30, resolved.estimatedRowCount(), "only the ERROR file survives partition pruning");
    }

    @Test
    void resolve_atVersion_matchesRequestedVersion(@TempDir Path tableRoot) throws Exception {
        writeFixtureCommit(tableRoot);
        SqlQuery query = SqlQueryTranslator.translate("SELECT amount FROM logs");
        LogicalPlan plan = RuleBasedOptimizer.DEFAULT.optimize(LogicalPlanBuilder.build(query));

        ResolvedScan resolved = new LogicalPlanExecutor().resolve(plan, new DeltaTableFormat(tableRoot),
                TableLocation.forLocal(tableRoot), 0L, null);

        assertEquals(0, resolved.snapshotVersion());
    }
}
