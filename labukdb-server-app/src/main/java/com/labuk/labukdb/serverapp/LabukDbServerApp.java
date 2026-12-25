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
 * Entry point. {@code java -cp ... LabukDbServerApp [port] [host]},
 * default port 9443, default host {@code 127.0.0.1} (see bug table #11
 * below).
 *
 * A client's {@code GetFlightInfo} command should point at a specific
 * table root (see {@code FlightQueryRequest}) — this server itself is
 * table-agnostic; it resolves whatever {@code tableRoot} each request asks
 * for, rather than being started against one fixed table.
 *
 * <b>Bug table #11: binds loopback-only by default, not every interface.</b>
 * Previously hardcoded {@code Location.forGrpcInsecure("0.0.0.0", port)}
 * with no way to override — meaning every real deployment of this class,
 * including through a thin embedding wrapper that never touches this
 * file, was reachable from every network interface on the host by
 * default, compounded by status table #46 (no built-in authentication).
 * Confirmed independently: {@code labuk-library}'s own embedding bridge
 * (a separate project's {@code LocalServer.java}) couldn't use this class
 * at all for exactly this reason and had to hand-roll its own {@code
 * FlightServer.builder(...)} call just to bind {@code 127.0.0.1}. Now
 * configurable via an optional second positional argument, defaulting to
 * the safe, loopback-only {@code 127.0.0.1} rather than the previous
 * always-public default — a caller that genuinely wants this server
 * reachable from other hosts opts in explicitly (e.g. {@code 0.0.0.0} or
 * a specific interface address) rather than it being the unannounced
 * default.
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
 *
 * <b>Bug table #15: serves {@link MaintenanceFlightProducer}, not the
 * plain {@link LabukDbFlightProducer}.</b> This binary already bundles
 * what the base producer leaves optional (see the {@code hadoop-aws}/
 * {@code hadoop-azure} reasoning in this module's own {@code pom.xml}),
 * so it bundles real {@code DoAction} table maintenance and MERGE-over-
 * {@code DoPut} by the same "batteries included" reasoning, rather than
 * every embedder needing to subclass the producer itself the way {@code
 * labuk-library}'s own bridge originally had to.
 */
public final class LabukDbServerApp {

    static final long EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS = 10;

    /** Loopback-only, not every interface -- see this class's own javadoc for why #11 made this the default instead of {@code 0.0.0.0}. */
    static final String DEFAULT_HOST = "127.0.0.1";

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9443;
        String host = args.length > 1 ? args[1] : DEFAULT_HOST;
        Thread mainThread = Thread.currentThread();

        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            LabukDbFlightProducer producer = new MaintenanceFlightProducer(allocator);
            ExecutorService grpcExecutor = Executors.newCachedThreadPool();

            try (FlightServer server = startServer(allocator, host, port, grpcExecutor, producer)) {
                System.out.println("labukdb listening on " + server.getLocation().getUri());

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
     * Builds, starts, and returns the real {@link FlightServer} bound to
     * {@code host}:{@code port} -- extracted out of {@link #main} so a
     * test can start one directly (at a specific {@code host}) and
     * assert against it, without going through {@code main}'s own
     * infinite {@link FlightServer#awaitTermination()} call or its
     * JVM-shutdown-only hook.
     */
    static FlightServer startServer(BufferAllocator allocator, String host, int port,
                                      ExecutorService grpcExecutor, LabukDbFlightProducer producer) throws Exception {
        Location location = Location.forGrpcInsecure(host, port);
        FlightServer server = FlightServer.builder(allocator, location, producer)
                .executor(grpcExecutor)
                .build();
        server.start();
        return server;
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
