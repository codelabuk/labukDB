package com.labuk.labukdb.serverapp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.cli.LabukDbCli;
import com.labuk.labukdb.cli.SqlResult;
import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.Compactor;
import com.labuk.labukdb.core.log.TableMerger;
import com.labuk.labukdb.core.log.Vacuum;
import com.labuk.labukdb.core.storage.TableLocation;
import com.labuk.labukdb.flight.LabukDbFlightProducer;
import com.labuk.labukdb.flight.query.FlightActionRequest;
import com.labuk.labukdb.flight.query.FlightWriteRequest;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.VectorSchemaRootAppender;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Bug table #15: the stock {@link LabukDbFlightProducer} has no {@code
 * DoAction} table-maintenance surface and no MERGE over {@code DoPut} —
 * confirmed a real embedder ({@code labuk-library}'s own {@code
 * LocalServer.java}) had to subclass {@code LabukDbFlightProducer} and
 * hand-write exactly this (compact/vacuum/structured-SQL/memory-usage
 * actions, plus a {@code mergeKeys}-detecting {@code acceptPut} override)
 * itself, falling back to raw local paths only since it had no access to
 * this base class's own catalog/storage-config resolution (now {@code
 * protected} — see {@link LabukDbFlightProducer}'s own javadoc).
 *
 * This is that same functionality, built once, officially, catalog- and
 * remote-table-aware (any table reference may be a registered catalog
 * name or a raw local/{@code s3a://}/{@code abfss://} path/URI, resolved
 * the exact same way every other RPC on the base class already is), and
 * used by default in {@link LabukDbServerApp} — this binary already
 * advertises itself as "batteries included" (it unconditionally bundles
 * {@code hadoop-aws}/{@code hadoop-azure}, optional in {@code
 * labukdb-core}'s own pom, for the identical reason), so shipping this
 * subclass as the default producer here, rather than requiring every
 * embedder to rebuild it, is the same trade-off continued.
 *
 * <b>{@code DoAction} types</b> ({@link FlightActionRequest} is the JSON
 * body shape for all four):
 * <ul>
 *   <li>{@code "sql"} — runs real SQL via {@link LabukDbCli#runSql}
 *       (bug table #5's structured entry point) and answers with that
 *       {@link SqlResult}, JSON-encoded — structured data over the wire,
 *       not raw printed text the way {@code labuk-library}'s own
 *       version returned it.</li>
 *   <li>{@code "compact"} — {@link Compactor#compact(TableLocation, Map, BufferAllocator)},
 *       answers {@code {"newVersion": N}}.</li>
 *   <li>{@code "vacuum"} — {@link Vacuum#vacuum(TableLocation, Duration)}
 *       ({@code days} defaults to {@link Vacuum#DEFAULT_RETENTION} if
 *       absent), answers {@code {"deletedCount": N, "deletedFiles": [...]}}
 *       — the full list, not just a count, an improvement over what
 *       {@code labuk-library}'s own version discarded.</li>
 *   <li>{@code "memory"} — answers {@code {"allocatedBytes": N}} from
 *       this producer's own {@link BufferAllocator}.</li>
 * </ul>
 *
 * <b>Named limitation:</b> {@code "sql"} resolves a catalog-name table
 * reference via {@link LabukDbCli#runSql}, which always goes through
 * {@code TableCatalog.atDefaultLocation()} — it has no way to accept an
 * explicit {@link TableCatalog} instance. Every other action here (and
 * every RPC on the base class) resolves against *this* producer's own
 * {@code catalog} field instead. These are the same catalog in the
 * common case (the default constructor uses {@code
 * TableCatalog.atDefaultLocation()} too), so this only matters for the
 * explicit-catalog constructor (mainly for test isolation) — a catalog
 * name registered only in that explicit, non-default catalog resolves
 * for {@code compact}/{@code vacuum}/MERGE but not for {@code "sql"}.
 * A raw {@code tableRoot} path/URI is unaffected either way, since
 * neither route needs the catalog for that.
 *
 * <b>{@code acceptPut} MERGE</b>: a {@link FlightWriteRequest} whose
 * {@code mergeKeys} is present and non-empty is a MERGE, not a plain
 * append — every other {@code DoPut} (the common case) delegates to
 * {@code super.acceptPut}, completely unchanged. {@code delete} true
 * means the streamed batch names rows to remove by key (only the key
 * columns are read, same as {@link TableMerger}'s own {@code deletes}
 * parameter); otherwise it's rows to upsert by key.
 */
public class MaintenanceFlightProducer extends LabukDbFlightProducer {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public MaintenanceFlightProducer(BufferAllocator allocator) {
        super(allocator);
    }

    public MaintenanceFlightProducer(BufferAllocator allocator, TableCatalog catalog, Configuration storageConf) {
        super(allocator, catalog, storageConf);
    }

    public MaintenanceFlightProducer(BufferAllocator allocator, TableCatalog catalog, Configuration storageConf, Path walRoot) {
        super(allocator, catalog, storageConf, walRoot);
    }

    @Override
    public void doAction(CallContext context, Action action, StreamListener<Result> listener) {
        try {
            byte[] answer = switch (action.getType()) {
                case "sql" -> sqlAction(action.getBody());
                case "compact" -> compactAction(action.getBody());
                case "vacuum" -> vacuumAction(action.getBody());
                case "memory" -> MAPPER.writeValueAsBytes(Map.of("allocatedBytes", allocator.getAllocatedMemory()));
                default -> throw new IllegalArgumentException("Unknown DoAction type: " + action.getType());
            };
            listener.onNext(new Result(answer));
            listener.onCompleted();
        } catch (IOException e) {
            listener.onError(CallStatus.INTERNAL.withDescription("Failed: " + e.getMessage()).toRuntimeException());
        } catch (IllegalArgumentException | IllegalStateException e) {
            listener.onError(CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).toRuntimeException());
        } catch (Exception e) {
            // Same reasoning as the base class's own getFlightInfo/getStream
            // catch-alls: an uncaught type here becomes an opaque generic
            // Flight error instead of something a client (or the server
            // console) can act on.
            e.printStackTrace();
            listener.onError(CallStatus.INTERNAL
                    .withDescription(e.getClass().getSimpleName() + ": " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException());
        }
    }

    private byte[] sqlAction(byte[] body) throws Exception {
        FlightActionRequest request = MAPPER.readValue(body, FlightActionRequest.class);
        if (request.getSql() == null) {
            throw new IllegalArgumentException("'sql' is required for a \"sql\" DoAction");
        }
        SqlResult result = LabukDbCli.runSql(request.getSql(), request.getVersion());
        return MAPPER.writeValueAsBytes(result);
    }

    private byte[] compactAction(byte[] body) throws IOException {
        FlightActionRequest request = MAPPER.readValue(body, FlightActionRequest.class);
        TableLocation location = resolveTableLocation(request.getTable(), request.getTableRoot());
        Map<String, String> partitionValues = request.getPartitionValues() == null ? Map.of() : request.getPartitionValues();
        long newVersion = new Compactor().compact(location, partitionValues, allocator);
        return MAPPER.writeValueAsBytes(Map.of("newVersion", newVersion));
    }

    private byte[] vacuumAction(byte[] body) throws IOException {
        FlightActionRequest request = MAPPER.readValue(body, FlightActionRequest.class);
        TableLocation location = resolveTableLocation(request.getTable(), request.getTableRoot());
        Duration retention = request.getDays() == null ? Vacuum.DEFAULT_RETENTION : Duration.ofDays(request.getDays());
        List<String> deleted = new Vacuum().vacuum(location, retention);
        return MAPPER.writeValueAsBytes(Map.of("deletedCount", deleted.size(), "deletedFiles", deleted));
    }

    /**
     * Delegates to {@code super.acceptPut} (plain append) unless the
     * command carries a non-empty {@code mergeKeys} — same {@code
     * mergeKeys}-presence detection {@code labuk-library}'s own subclass
     * already proved in production, now resolving {@code table}/{@code
     * tableRoot} via the base class's own catalog-aware {@link
     * #resolveTableLocation} instead of assuming a raw local path.
     */
    @Override
    public Runnable acceptPut(CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream) {
        FlightWriteRequest request;
        try {
            request = MAPPER.readValue(flightStream.getDescriptor().getCommand(), FlightWriteRequest.class);
        } catch (IOException e) {
            return super.acceptPut(context, flightStream, ackStream);
        }
        if (request.getMergeKeys() == null || request.getMergeKeys().isEmpty()) {
            return super.acceptPut(context, flightStream, ackStream);
        }

        return () -> {
            VectorSchemaRoot rows = null;
            try {
                if (request.getPartitionValues() == null) {
                    throw new IllegalArgumentException("'partitionValues' is required for a MERGE DoPut");
                }
                TableLocation location = resolveTableLocation(request.getTable(), request.getTableRoot());

                while (flightStream.next()) {
                    if (rows == null) {
                        rows = VectorSchemaRoot.create(flightStream.getRoot().getSchema(), allocator);
                        rows.allocateNew();
                    }
                    VectorSchemaRootAppender.append(rows, flightStream.getRoot());
                }
                if (rows != null && rows.getRowCount() > 0) {
                    boolean delete = request.isDelete();
                    new TableMerger().merge(location, request.getPartitionValues(), request.getMergeKeys(),
                            delete ? null : rows, null, delete ? rows : null, allocator);
                }
                ackStream.onNext(PutResult.empty());
                ackStream.onCompleted();
            } catch (IOException e) {
                ackStream.onError(CallStatus.INTERNAL.withDescription("Failed to merge: " + e.getMessage()).toRuntimeException());
            } catch (IllegalArgumentException | IllegalStateException e) {
                ackStream.onError(CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).toRuntimeException());
            } catch (RuntimeException e) {
                e.printStackTrace();
                ackStream.onError(CallStatus.INTERNAL
                        .withDescription(e.getClass().getSimpleName() + ": " + e.getMessage())
                        .withCause(e)
                        .toRuntimeException());
            } finally {
                if (rows != null) {
                    rows.close();
                }
            }
        };
    }
}
