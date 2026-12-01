package com.labuk.labukdb.serverapp;

import com.labuk.labukdb.flight.LabukDbFlightProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Entry point. {@code java -cp ... LabukDbServerApp [port]}, default
 * port 9443.
 *
 * A client's {@code GetFlightInfo} command should point at a specific
 * table root (see {@code FlightQueryRequest}) — this server itself is
 * table-agnostic; it resolves whatever {@code tableRoot} each request asks
 * for, rather than being started against one fixed table.
 *
 * <b>Graceful shutdown, closing a real gap</b> (status table #29): {@code
 * FlightServer.close()} shuts down its own gRPC executor but never awaits
 * it, only the underlying {@code io.grpc.Server} (confirmed by
 * disassembling {@code arrow-flight-core} — see {@code FlightIntegrationTest}'s
 * own javadoc, which found and worked around the identical gap in tests
 * first, as an intermittent "Memory was leaked by query" flake). Before
 * this, this class registered no shutdown hook at all — a {@code SIGTERM}/
 * Ctrl+C with no hook just kills the JVM outright (every thread dies
 * together, so the race itself can't manifest, but neither can an
 * in-flight request finish cleanly first). Now: an explicit {@link
 * ExecutorService} (not {@code FlightServer}'s own default) backs the gRPC
 * server, and a registered shutdown hook triggers the close, then blocks
 * the JVM's exit on this same main thread actually finishing its own full
 * cleanup below (which bounded-awaits that executor directly) — the same
 * two-step close {@code FlightIntegrationTest}'s own teardown already uses
 * to close this gap in tests, now applied to the real server and proven
 * against real concurrent load by {@code LabukDbServerAppShutdownTest}.
 */
public final class LabukDbServerApp {

    static final long EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS = 10;

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9443;
        Thread mainThread = Thread.currentThread();

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            LabukDbFlightProducer producer = new LabukDbFlightProducer(allocator);
            Location location = Location.forGrpcInsecure("0.0.0.0", port);
            ExecutorService grpcExecutor = Executors.newCachedThreadPool();

            try (FlightServer server = FlightServer.builder(allocator, location, producer)
                    .executor(grpcExecutor)
                    .build()) {
                server.start();
                System.out.println("labukdb listening on " + location.getUri());

                // Only triggers the close and then waits for this same main
                // thread to actually finish its own full cleanup (the
                // finally block below, which awaits grpcExecutor) -- the
                // JVM otherwise waits for every registered hook to return
                // before it actually exits, so this join is what keeps a
                // still-running producer callback from being killed
                // mid-flight instead of allowed to finish.
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        server.close();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                    try {
                        mainThread.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, "labukdb-shutdown-hook"));

                server.awaitTermination();
            } finally {
                awaitExecutorTermination(grpcExecutor);
            }
        }
    }

    /**
     * Extracted so a test can exercise this exact sequence directly
     * against a real server under real concurrent load, without needing
     * an actual JVM shutdown (a registered {@code addShutdownHook} thread
     * only ever runs during real JVM termination, which a test can't
     * trigger without ending itself).
     */
    static void awaitExecutorTermination(ExecutorService grpcExecutor) throws InterruptedException {
        grpcExecutor.shutdown();
        if (!grpcExecutor.awaitTermination(EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            grpcExecutor.shutdownNow();
        }
    }
}
