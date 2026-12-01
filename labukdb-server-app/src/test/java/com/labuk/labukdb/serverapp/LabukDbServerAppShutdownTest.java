package com.labuk.labukdb.serverapp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.labuk.labukdb.core.catalog.TableCatalog;
import com.labuk.labukdb.core.log.CommitWriter;
import com.labuk.labukdb.core.log.TableCreator;
import com.labuk.labukdb.core.storage.TableLocation;
import com.labuk.labukdb.flight.LabukDbFlightProducer;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Proves the real fix for status table #29's named production gap: a real
 * {@code labukdb} server, under real concurrent Flight requests, shut down
 * via the exact two-step close {@link LabukDbServerApp#main} now performs
 * (close the server, then bounded-await the explicit gRPC executor it was
 * built with) closes its allocator cleanly afterward -- no "Memory was
 * leaked by query" from a producer callback still running against it after
 * the server is considered closed. This is the identical race {@code
 * flight.FlightIntegrationTest} first found as an intermittent test flake
 * (confirmed via disassembling {@code arrow-flight-core}: {@code
 * FlightServer.close()} shuts down its gRPC executor but never awaits it,
 * only the underlying {@code io.grpc.Server}) -- this test proves the same
 * fix now also covers the real server binary, not just that test suite's
 * own teardown.
 *
 * Calls {@link LabukDbServerApp#awaitExecutorTermination} directly rather
 * than going through an actual JVM shutdown hook, which only ever runs
 * during real JVM termination and can't be triggered from inside a
 * running test.
 */
class LabukDbServerAppShutdownTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** service(string), amount(long) -- 5 rows, one commit. */
    private void buildFixtureTable(Path tableRoot) throws Exception {
        Field service = new Field("service", FieldType.nullable(ArrowType.Utf8.INSTANCE), null);
        Field amount = new Field("amount", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Schema schema = new Schema(List.of(service, amount));
        TableLocation location = TableLocation.forLocal(tableRoot);
        new TableCreator().createTable(location, schema, List.of(), null);

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
            batch.allocateNew();
            VarCharVector serviceVector = (VarCharVector) batch.getVector("service");
            BigIntVector amountVector = (BigIntVector) batch.getVector("amount");
            for (int i = 0; i < 5; i++) {
                serviceVector.setSafe(i, ("svc-" + i).getBytes(StandardCharsets.UTF_8));
                amountVector.setSafe(i, i);
            }
            batch.setRowCount(5);
            CommitWriter.forLocation(location).appendBatch(batch, Map.of());
        }
    }

    @Test
    void realConcurrentRequests_thenGracefulShutdown_allocatorClosesWithNoLeak(
            @TempDir Path tableRoot, @TempDir Path catalogDir, @TempDir Path walRoot) throws Exception {
        buildFixtureTable(tableRoot);

        BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        TableCatalog catalog = new TableCatalog(catalogDir.resolve("catalog.json"));
        LabukDbFlightProducer producer = new LabukDbFlightProducer(allocator, catalog, new Configuration(), walRoot);

        ExecutorService grpcExecutor = Executors.newCachedThreadPool();
        Location serverLocation = Location.forGrpcInsecure("localhost", 0);
        FlightServer server = FlightServer.builder(allocator, serverLocation, producer)
                .executor(grpcExecutor)
                .build();
        server.start();

        Location clientLocation = Location.forGrpcInsecure("localhost", server.getPort());
        FlightClient client = FlightClient.builder(allocator, clientLocation).build();

        String queryJson = "{\"tableRoot\":" + MAPPER.writeValueAsString(tableRoot.toAbsolutePath().toString())
                + ",\"columns\":[\"service\",\"amount\"]}";
        FlightDescriptor descriptor = FlightDescriptor.command(queryJson.getBytes(StandardCharsets.UTF_8));

        int concurrentRequests = 12;
        ExecutorService clientPool = Executors.newFixedThreadPool(concurrentRequests);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < concurrentRequests; i++) {
            futures.add(clientPool.submit(() -> {
                startGate.await();
                FlightInfo info = client.getInfo(descriptor);
                int rows = 0;
                for (FlightEndpoint endpoint : info.getEndpoints()) {
                    try (FlightStream stream = client.getStream(endpoint.getTicket())) {
                        while (stream.next()) {
                            rows += stream.getRoot().getRowCount();
                        }
                    }
                }
                return rows;
            }));
        }
        startGate.countDown(); // release all client requests at once -- maximizes real concurrent producer callbacks
        for (Future<Integer> future : futures) {
            assertEquals(5, future.get(30, TimeUnit.SECONDS));
        }
        clientPool.shutdown();

        // The exact two-step close LabukDbServerApp.main now performs.
        client.close();
        server.close();
        LabukDbServerApp.awaitExecutorTermination(grpcExecutor);

        assertDoesNotThrow(allocator::close,
                "graceful shutdown must leave no producer callback still running against the allocator");
    }
}
