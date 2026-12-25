package com.labuk.labukdb.serverapp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SyncPutListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bug table #15: {@link MaintenanceFlightProducer} end-to-end, same
 * real-server/real-client shape {@code FlightIntegrationTest} already
 * uses for the base producer. {@code user.home} is isolated (same trick
 * {@code LabukDbCliRunSqlTest} uses) so the {@code "sql"} action's own
 * {@code TableCatalog.atDefaultLocation()} resolution (see this class's
 * javadoc for why that's independent of a producer's injected catalog)
 * lines up with the same catalog this test also constructs the producer
 * with.
 */
class MaintenanceFlightProducerTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private String originalUserHome;
    private BufferAllocator allocator;
    private FlightServerHandle serverHandle;
    private FlightClient client;
    private TableCatalog catalog;

    private record FlightServerHandle(org.apache.arrow.flight.FlightServer server, ExecutorService executor) {
    }

    @BeforeEach
    void setUp(@TempDir Path fakeHome) throws Exception {
        originalUserHome = System.getProperty("user.home");
        System.setProperty("user.home", fakeHome.toString());

        allocator = new RootAllocator(Long.MAX_VALUE);
        catalog = TableCatalog.atDefaultLocation();
        MaintenanceFlightProducer producer = new MaintenanceFlightProducer(
                allocator, catalog, new org.apache.hadoop.conf.Configuration());

        ExecutorService grpcExecutor = Executors.newCachedThreadPool();
        Location serverLocation = Location.forGrpcInsecure("localhost", 0);
        var server = org.apache.arrow.flight.FlightServer.builder(allocator, serverLocation, producer)
                .executor(grpcExecutor)
                .build();
        server.start();
        serverHandle = new FlightServerHandle(server, grpcExecutor);

        Location clientLocation = Location.forGrpcInsecure("localhost", server.getPort());
        client = FlightClient.builder(allocator, clientLocation).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        client.close();
        serverHandle.server().close();
        serverHandle.executor().shutdown();
        if (!serverHandle.executor().awaitTermination(5, TimeUnit.SECONDS)) {
            serverHandle.executor().shutdownNow();
        }
        allocator.close();
        System.setProperty("user.home", originalUserHome);
    }

    private static final Schema FIXTURE_SCHEMA = new Schema(List.of(
            new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    private VectorSchemaRoot buildBatch(String[] services, long[] amounts) {
        VectorSchemaRoot root = VectorSchemaRoot.create(FIXTURE_SCHEMA, allocator);
        root.allocateNew();
        VarCharVector serviceVector = (VarCharVector) root.getVector("service");
        BigIntVector amountVector = (BigIntVector) root.getVector("amount");
        for (int i = 0; i < services.length; i++) {
            serviceVector.setSafe(i, services[i].getBytes(StandardCharsets.UTF_8));
            amountVector.setSafe(i, amounts[i]);
        }
        root.setRowCount(services.length);
        return root;
    }

    /** Creates an empty table (no partition columns) and commits one batch via a real CommitWriter. */
    private TableLocation buildFixtureTable(Path tableRoot, String[] services, long[] amounts) throws Exception {
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, FIXTURE_SCHEMA, List.of(), null);
        try (VectorSchemaRoot batch = buildBatch(services, amounts)) {
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(batch, Map.of());
        }
        return location;
    }

    private JsonNode doAction(String type, String jsonBody) throws Exception {
        Action action = new Action(type, jsonBody.getBytes(StandardCharsets.UTF_8));
        Iterator<Result> results = client.doAction(action);
        assertTrue(results.hasNext(), "expected exactly one Result");
        Result result = results.next();
        assertFalse(results.hasNext(), "expected exactly one Result");
        return MAPPER.readTree(result.getBody());
    }

    @Test
    void memoryAction_returnsAllocatorUsage() throws Exception {
        JsonNode response = doAction("memory", "{}");
        assertTrue(response.get("allocatedBytes").asLong() >= 0);
    }

    @Test
    void sqlAction_runsRealSqlAndReturnsStructuredResult(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot, new String[] {"auth-svc", "gateway"}, new long[] {1, 2});
        catalog.register("svcs", tableRoot.toAbsolutePath().toString());

        JsonNode response = doAction("sql", "{\"sql\": \"SELECT service, amount FROM svcs ORDER BY amount ASC\"}");

        assertEquals(List.of("service", "amount"),
                MAPPER.convertValue(response.get("columnNames"), List.class));
        JsonNode rows = response.get("rows");
        assertEquals(2, rows.size());
        assertEquals("auth-svc", rows.get(0).get(0).asText());
        assertEquals("gateway", rows.get(1).get(0).asText());
    }

    @Test
    void unknownActionType_isRejected() {
        FlightRuntimeException error = assertThrows(FlightRuntimeException.class,
                () -> doAction("not-a-real-action", "{}"));
        assertTrue(error.getMessage().contains("Unknown DoAction type"));
    }

    @Test
    void compactAction_mergesMultipleFilesInAPartitionIntoOne(@TempDir Path tableRoot) throws Exception {
        TableLocation location = buildFixtureTable(tableRoot, new String[] {"auth-svc"}, new long[] {1});
        try (VectorSchemaRoot second = buildBatch(new String[] {"gateway"}, new long[] {2})) {
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(second, Map.of());
        }
        catalog.register("compact-test", tableRoot.toAbsolutePath().toString());

        JsonNode response = doAction("compact",
                "{\"table\": \"compact-test\", \"partitionValues\": {}}");
        assertTrue(response.get("newVersion").asLong() >= 0);

        FlightInfo info = client.getInfo(FlightDescriptor.command(
                "{\"table\": \"compact-test\"}".getBytes(StandardCharsets.UTF_8)));
        assertEquals(1, info.getEndpoints().size(), "compaction should leave exactly one file for one partition");

        int totalRows = readTotalRows(info);
        assertEquals(2, totalRows, "no rows lost across compaction");
    }

    @Test
    void vacuumAction_deletesFilesNoLongerReferenced(@TempDir Path tableRoot) throws Exception {
        TableLocation location = buildFixtureTable(tableRoot, new String[] {"auth-svc"}, new long[] {1});
        try (VectorSchemaRoot second = buildBatch(new String[] {"gateway"}, new long[] {2})) {
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(second, Map.of());
        }
        catalog.register("vacuum-test", tableRoot.toAbsolutePath().toString());

        doAction("compact", "{\"table\": \"vacuum-test\", \"partitionValues\": {}}");

        JsonNode response = doAction("vacuum", "{\"table\": \"vacuum-test\", \"days\": 0}");
        assertTrue(response.get("deletedCount").asInt() >= 2,
                "both pre-compaction files are no longer referenced and should be vacuumed");
        assertTrue(response.get("deletedFiles").isArray());
    }

    private int readTotalRows(FlightInfo info) throws Exception {
        int totalRows = 0;
        for (FlightEndpoint endpoint : info.getEndpoints()) {
            try (FlightStream stream = client.getStream(endpoint.getTicket())) {
                while (stream.next()) {
                    totalRows += stream.getRoot().getRowCount();
                }
            }
        }
        return totalRows;
    }

    private void doMergePut(Path tableRoot, String[] services, long[] amounts, List<String> mergeKeys, boolean delete) throws Exception {
        String mergeKeysJson = "[" + mergeKeys.stream().map(k -> "\"" + k + "\"").reduce((a, b) -> a + "," + b).orElse("") + "]";
        String writeJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString()) + ","
                + "\"partitionValues\": {}, \"mergeKeys\": " + mergeKeysJson + ", \"delete\": " + delete + "}";
        FlightDescriptor putDescriptor = FlightDescriptor.command(writeJson.getBytes(StandardCharsets.UTF_8));
        try (VectorSchemaRoot batch = buildBatch(services, amounts);
             SyncPutListener putListener = new SyncPutListener()) {
            var putStream = client.startPut(putDescriptor, batch, putListener);
            putStream.putNext();
            putStream.completed();
            putListener.getResult();
        }
    }

    @Test
    void acceptPut_withMergeKeys_upsertsByKeyInsteadOfAppending(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot, new String[] {"auth-svc", "gateway"}, new long[] {1, 2});

        // Upsert: "auth-svc" (existing key) updated to 99, "new-svc" (new key) inserted.
        doMergePut(tableRoot, new String[] {"auth-svc", "new-svc"}, new long[] {99, 3}, List.of("service"), false);

        String queryJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString()) + "}";
        FlightInfo info = client.getInfo(FlightDescriptor.command(queryJson.getBytes(StandardCharsets.UTF_8)));

        List<String> services = new ArrayList<>();
        List<Long> amounts = new ArrayList<>();
        for (FlightEndpoint endpoint : info.getEndpoints()) {
            try (FlightStream stream = client.getStream(endpoint.getTicket())) {
                while (stream.next()) {
                    VectorSchemaRoot root = stream.getRoot();
                    VarCharVector serviceVector = (VarCharVector) root.getVector("service");
                    BigIntVector amountVector = (BigIntVector) root.getVector("amount");
                    for (int i = 0; i < root.getRowCount(); i++) {
                        services.add(new String(serviceVector.get(i), StandardCharsets.UTF_8));
                        amounts.add(amountVector.get(i));
                    }
                }
            }
        }

        assertEquals(3, services.size(), "gateway unchanged, auth-svc updated, new-svc inserted");
        assertEquals(List.of("auth-svc", "gateway", "new-svc"), services.stream().sorted().toList());
        int authIndex = services.indexOf("auth-svc");
        assertEquals(99L, amounts.get(authIndex), "auth-svc's row must be replaced, not duplicated");
    }

    @Test
    void acceptPut_withMergeKeysAndDelete_removesRowsByKey(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot, new String[] {"auth-svc", "gateway"}, new long[] {1, 2});

        // Only "service" is read for a delete -- "amount" here is a don't-care column value.
        doMergePut(tableRoot, new String[] {"auth-svc"}, new long[] {0}, List.of("service"), true);

        String queryJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString()) + "}";
        FlightInfo info = client.getInfo(FlightDescriptor.command(queryJson.getBytes(StandardCharsets.UTF_8)));

        List<String> services = new ArrayList<>();
        for (FlightEndpoint endpoint : info.getEndpoints()) {
            try (FlightStream stream = client.getStream(endpoint.getTicket())) {
                while (stream.next()) {
                    VarCharVector serviceVector = (VarCharVector) stream.getRoot().getVector("service");
                    for (int i = 0; i < stream.getRoot().getRowCount(); i++) {
                        services.add(new String(serviceVector.get(i), StandardCharsets.UTF_8));
                    }
                }
            }
        }

        assertEquals(List.of("gateway"), services, "auth-svc must be removed, gateway left untouched");
    }

    @Test
    void acceptPut_withoutMergeKeys_stillAppendsLikeBaseProducer(@TempDir Path tableRoot) throws Exception {
        buildFixtureTable(tableRoot, new String[] {"auth-svc"}, new long[] {1});

        String writeJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString()) + ","
                + "\"partitionValues\": {}}";
        FlightDescriptor putDescriptor = FlightDescriptor.command(writeJson.getBytes(StandardCharsets.UTF_8));
        try (VectorSchemaRoot batch = buildBatch(new String[] {"gateway"}, new long[] {2});
             SyncPutListener putListener = new SyncPutListener()) {
            var putStream = client.startPut(putDescriptor, batch, putListener);
            putStream.putNext();
            putStream.completed();
            PutResult ack = putListener.read();
            assertTrue(ack != null);
        }

        String queryJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString()) + "}";
        FlightInfo info = client.getInfo(FlightDescriptor.command(queryJson.getBytes(StandardCharsets.UTF_8)));
        assertEquals(2, info.getEndpoints().size(), "plain DoPut (no mergeKeys) must still just append, not merge");
        assertEquals(2, readTotalRows(info));
    }
}
