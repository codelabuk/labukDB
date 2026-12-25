package com.labuk.labukdb.flight.query;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;
import java.util.Map;

/**
 * What a client sends, JSON-encoded, as the {@code FlightDescriptor}'s
 * command bytes for a {@code DoPut} call. Example:
 *
 * <pre>{@code
 * {
 *   "table": "logs",
 *   "partitionValues": {"level": "ERROR", "log_date": "2026-10-20"}
 * }
 * }</pre>
 *
 * Exactly one of {@code table} (a name registered in {@code TableCatalog})
 * or {@code tableRoot} (a raw path) must be given — same rule
 * {@link FlightQueryRequest} uses. {@code partitionValues} is required:
 * {@code WriteBuffer} buffers for one table AND one fixed partition
 * combination at a time (see its javadoc), so a put always targets
 * exactly one partition, not a mix.
 *
 * <b>Bug table #15: {@code mergeKeys}/{@code delete} turn a {@code DoPut}
 * into a MERGE (upsert or delete-by-key) instead of a plain append.</b>
 * Confirmed this exact JSON shape already proven in production by a real
 * embedder ({@code labuk-library}'s own {@code LocalServer.java}, which
 * had to hand-write this detection itself against the stock producer):
 * {@code mergeKeys} present and non-empty means "merge the streamed
 * batch into the table by these key columns" (handled by {@link
 * com.labuk.labukdb.serverapp.MaintenanceFlightProducer}, not the base
 * {@code LabukDbFlightProducer}, which still only ever appends); {@code
 * delete} true means the streamed rows name keys to *remove* (only the
 * key columns are read) rather than rows to upsert.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class FlightWriteRequest {

    private String table;
    private String tableRoot;
    private Map<String, String> partitionValues;
    private List<String> mergeKeys;
    private boolean delete;

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public String getTableRoot() {
        return tableRoot;
    }

    public void setTableRoot(String tableRoot) {
        this.tableRoot = tableRoot;
    }

    public Map<String, String> getPartitionValues() {
        return partitionValues;
    }

    public void setPartitionValues(Map<String, String> partitionValues) {
        this.partitionValues = partitionValues;
    }

    public List<String> getMergeKeys() {
        return mergeKeys;
    }

    public void setMergeKeys(List<String> mergeKeys) {
        this.mergeKeys = mergeKeys;
    }

    public boolean isDelete() {
        return delete;
    }

    public void setDelete(boolean delete) {
        this.delete = delete;
    }
}
