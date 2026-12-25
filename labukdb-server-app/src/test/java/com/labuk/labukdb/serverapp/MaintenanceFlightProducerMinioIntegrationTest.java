package com.labuk.labukdb.serverapp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.MinioConfiguration;
import com.labuk.labukdb.core.storage.TableLocation;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Bug table #15, live-MinIO half: {@link MaintenanceFlightProducer}'s new
 * {@code DoAction}/{@code mergeKeys}-{@code DoPut} wiring against a real
 * remote table, not just local disk — same real-server/real-client shape
 * and env-var gate {@code FlightRemoteWriteMinioIntegrationTest} already
 * uses. {@code Compactor}/{@code Vacuum}/{@code TableMerger}'s own
 * remote-storage correctness is already covered elsewhere
 * ({@code CompactorVacuumRemoteMinioIntegrationTest}, {@code
 * TableMergerRemoteMinioIntegrationTest}); what's new here, and what
 * this proves, is that {@code MaintenanceFlightProducer} actually wires
 * a DoAction/DoPut request through to those classes correctly for a
 * {@code s3a://} location, not a second check of their own internals.
 */
class MaintenanceFlightProducerMinioIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private BufferAllocator allocator;
    private FlightServer server;
    private FlightClient client;
    private FileSystem fileSystem;
    private Path testRoot;
    private String testRootUri;

    private static final Schema FIXTURE_SCHEMA = new Schema(List.of(
            new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null)));

    @BeforeEach
    void checkPreconditionsAndSetUp(@TempDir java.nio.file.Path catalogDir, @TempDir java.nio.file.Path walRoot) throws Exception {
        String endpoint = System.getenv("MINIO_ENDPOINT");
        String accessKey = System.getenv("MINIO_ACCESS_KEY");
        String secretKey = System.getenv("MINIO_SECRET_KEY");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "MINIO_ENDPOINT not set — skipping live MinIO maintenance test");
        assumeTrue(accessKey != null && !accessKey.isBlank(), "MINIO_ACCESS_KEY not set — skipping live MinIO maintenance test");
        assumeTrue(secretKey != null && !secretKey.isBlank(), "MINIO_SECRET_KEY not set — skipping live MinIO maintenance test");

        String bucket = System.getenv("MINIO_TEST_BUCKET");
        if (bucket == null || bucket.isBlank()) {
            bucket = "warehouse";
        }

        Configuration conf = MinioConfiguration.forMinio(endpoint, accessKey, secretKey);
        testRootUri = "s3a://" + bucket + "/labukdb-maintenance-flight-test/" + UUID.randomUUID();
        testRoot = new Path(testRootUri);
        fileSystem = testRoot.getFileSystem(conf);

        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        new TableCreator().createTable(location, FIXTURE_SCHEMA, List.of(), null);

        allocator = new RootAllocator(Long.MAX_VALUE);
        TableCatalog catalog = new TableCatalog(catalogDir.resolve("catalog.json"));
        MaintenanceFlightProducer producer = new MaintenanceFlightProducer(allocator, catalog, conf, walRoot);

        Location serverLocation = Location.forGrpcInsecure("localhost", 0);
        server = FlightServer.builder(allocator, serverLocation, producer).build();
        server.start();

        Location clientLocation = Location.forGrpcInsecure("localhost", server.getPort());
        client = FlightClient.builder(allocator, clientLocation).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (client != null) client.close();
        if (server != null) server.close();
        if (allocator != null) allocator.close();
        if (fileSystem != null && testRoot != null) {
            fileSystem.delete(testRoot, true);
        }
    }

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

    @Test
    void acceptPut_withMergeKeys_upsertsAgainstRealMinioBackedTable() throws Exception {
        try (VectorSchemaRoot initial = buildBatch(new String[] {"auth-svc", "gateway"}, new long[] {1, 2})) {
            CommitWriter.forLocationSingleWriterOnly(TableLocation.forRemote(testRootUri,
                    MinioConfiguration.forMinio(System.getenv("MINIO_ENDPOINT"),
                            System.getenv("MINIO_ACCESS_KEY"), System.getenv("MINIO_SECRET_KEY"))))
                    .appendBatch(initial, Map.of());
        }

        String writeJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(testRootUri) + ","
                + "\"partitionValues\": {}, \"mergeKeys\": [\"service\"]}";
        FlightDescriptor putDescriptor = FlightDescriptor.command(writeJson.getBytes(StandardCharsets.UTF_8));
        try (VectorSchemaRoot upsert = buildBatch(new String[] {"auth-svc", "new-svc"}, new long[] {99, 3});
             SyncPutListener putListener = new SyncPutListener()) {
            var putStream = client.startPut(putDescriptor, upsert, putListener);
            putStream.putNext();
            putStream.completed();
            assertNotNull(putListener.read(), "server must ack the put");
        }

        String queryJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(testRootUri) + "}";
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

        assertEquals(3, services.size(), "gateway unchanged, auth-svc updated, new-svc inserted, against real MinIO");
        assertEquals(List.of("auth-svc", "gateway", "new-svc"), services.stream().sorted().toList());
        assertEquals(99L, amounts.get(services.indexOf("auth-svc")));
    }

    @Test
    void compactAction_mergesFilesInRealMinioBackedTable() throws Exception {
        Configuration conf = MinioConfiguration.forMinio(System.getenv("MINIO_ENDPOINT"),
                System.getenv("MINIO_ACCESS_KEY"), System.getenv("MINIO_SECRET_KEY"));
        TableLocation location = TableLocation.forRemote(testRootUri, conf);
        try (VectorSchemaRoot first = buildBatch(new String[] {"auth-svc"}, new long[] {1})) {
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(first, Map.of());
        }
        try (VectorSchemaRoot second = buildBatch(new String[] {"gateway"}, new long[] {2})) {
            CommitWriter.forLocationSingleWriterOnly(location).appendBatch(second, Map.of());
        }

        Action action = new Action("compact",
                ("{\"tableRoot\": " + MAPPER.writeValueAsString(testRootUri) + ", \"partitionValues\": {}}")
                        .getBytes(StandardCharsets.UTF_8));
        Iterator<Result> results = client.doAction(action);
        assertTrue(results.hasNext());
        JsonNode response = MAPPER.readTree(results.next().getBody());
        assertTrue(response.get("newVersion").asLong() >= 0);

        String queryJson = "{\"tableRoot\": " + MAPPER.writeValueAsString(testRootUri) + "}";
        FlightInfo info = client.getInfo(FlightDescriptor.command(queryJson.getBytes(StandardCharsets.UTF_8)));
        assertEquals(1, info.getEndpoints().size(), "compaction against real MinIO should leave exactly one file");

        int totalRows = 0;
        for (FlightEndpoint endpoint : info.getEndpoints()) {
            try (FlightStream stream = client.getStream(endpoint.getTicket())) {
                while (stream.next()) {
                    totalRows += stream.getRoot().getRowCount();
                }
            }
        }
        assertEquals(2, totalRows, "no rows lost across a real-MinIO compaction");
    }
}
