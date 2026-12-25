package com.labuk.labukdb.flight.query;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.Map;

/**
 * What a client sends, JSON-encoded, as an Arrow Flight {@link
 * org.apache.arrow.flight.Action}'s body for {@code DoAction} —
 * bug table #15's table-maintenance surface, handled by {@link
 * com.labuk.labukdb.serverapp.MaintenanceFlightProducer} (not the base
 * {@code LabukDbFlightProducer}, which has no {@code DoAction} support
 * at all — see that class's own javadoc).
 *
 * One shape covers every supported {@link org.apache.arrow.flight.Action#getType()}
 * value, since the type string itself is the discriminator, not a field
 * here; fields irrelevant to a given action type are simply left unset.
 * Exactly one of {@code table}/{@code tableRoot} is required for {@code
 * compact}/{@code vacuum}; both {@code sql} and {@code memory} resolve
 * their own table from the SQL text or need no table at all, respectively.
 *
 * <pre>{@code
 * {"sql": "SELECT level, COUNT(amount) AS cnt FROM logs GROUP BY level", "version": 3}
 * {"table": "logs", "partitionValues": {"level": "ERROR"}}             // compact
 * {"table": "logs", "days": 7}                                          // vacuum
 * }</pre>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class FlightActionRequest {

    private String table;
    private String tableRoot;
    private Map<String, String> partitionValues;
    private String sql;
    private Long version;
    private Long days;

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

    public String getSql() {
        return sql;
    }

    public void setSql(String sql) {
        this.sql = sql;
    }

    public Long getVersion() {
        return version;
    }

    public void setVersion(Long version) {
        this.version = version;
    }

    public Long getDays() {
        return days;
    }

    public void setDays(Long days) {
        this.days = days;
    }
}
