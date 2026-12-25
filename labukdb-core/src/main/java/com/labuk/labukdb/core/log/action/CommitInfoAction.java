package com.labuk.labukdb.core.log.action;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.HashMap;
import java.util.Map;

/**
 * Free-form operational info about a commit (timestamp, operation name,
 * operation parameters, engine info). None of this is required to answer a
 * query correctly — it's not part of what defines the live file set or the
 * schema — so it's captured generically rather than modeled field by field.
 * Useful later for an audit trail of what wrote what and when.
 *
 * <b>Bug table #10: every write path here now actually emits one of
 * these</b> (see {@link #CommitInfoAction(long, String)}) — previously
 * only this class's own read side existed (for parsing a Spark-written
 * log's own {@code commitInfo}, confirmed still the only real consumer
 * via {@code SnapshotManager.timestampOfCommit}'s preference for it over
 * a commit file's own storage modification time), while {@code
 * CommitWriter}/{@code TableCreator} never constructed one for a commit
 * labukDB itself wrote — a real fidelity gap against Spark-written
 * commits, not a correctness bug (that same method already fell back to
 * the file's modification time when no {@code commitInfo} was present).
 */
@JsonIgnoreProperties(ignoreUnknown = false)
public class CommitInfoAction {

    @JsonProperty("timestamp")
    private Long timestamp;

    @JsonProperty("operation")
    private String operation;

    private final Map<String, Object> other = new HashMap<>();

    /** For Jackson deserialization only -- reading an existing commit's own {@code commitInfo} line. */
    public CommitInfoAction() {
    }

    /** For writing a real {@code commitInfo} action -- see this class's own javadoc for why this didn't exist before bug table #10. */
    public CommitInfoAction(long timestamp, String operation) {
        this.timestamp = timestamp;
        this.operation = operation;
    }

    @JsonAnySetter
    public void setOther(String key, Object value) {
        other.put(key, value);
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public String getOperation() {
        return operation;
    }

    public Map<String, Object> getOther() {
        return other;
    }
}
