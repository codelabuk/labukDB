package com.labuk.labukdb.serverapp;

import com.labuk.labukdb.flight.LabukDbFlightProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bug table #11: {@link LabukDbServerApp} must default to binding
 * loopback-only ({@link LabukDbServerApp#DEFAULT_HOST}), not every
 * network interface, and must let a caller override that host
 * explicitly. Exercises {@link LabukDbServerApp#startServer} directly
 * (the piece {@code main} itself was refactored around, see that
 * method's own javadoc) rather than {@code main}, since {@code main}
 * blocks forever in {@code awaitTermination()} and only ever closes via
 * a real JVM shutdown hook -- neither of which a test can drive.
 */
class LabukDbServerAppHostBindingTest {

    @Test
    void defaultHost_isLoopbackOnly_notEveryInterface() {
        assertEquals("127.0.0.1", LabukDbServerApp.DEFAULT_HOST,
                "the default must be the safe, loopback-only address -- a caller opts into wider exposure explicitly, not by omission");
    }

    @Test
    void startServer_withDefaultHost_bindsLoopbackAndAcceptsLoopbackConnections() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            LabukDbFlightProducer producer = new LabukDbFlightProducer(allocator);
            ExecutorService grpcExecutor = Executors.newCachedThreadPool();
            FlightServer server = LabukDbServerApp.startServer(allocator, LabukDbServerApp.DEFAULT_HOST, 0, grpcExecutor, producer);
            try {
                assertTrue(server.getLocation().getUri().toString().contains("127.0.0.1"),
                        "must actually be bound to the loopback address, not just told to: " + server.getLocation().getUri());
                try (Socket probe = new Socket()) {
                    probe.connect(new InetSocketAddress("127.0.0.1", server.getPort()), 5_000);
                    assertTrue(probe.isConnected(), "a real loopback connection must succeed against the bound server");
                }
            } finally {
                server.close();
                LabukDbServerApp.awaitExecutorTermination(grpcExecutor);
            }
        }
    }

    @Test
    void startServer_withExplicitHostOverride_bindsThatHostInstead() throws Exception {
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            LabukDbFlightProducer producer = new LabukDbFlightProducer(allocator);
            ExecutorService grpcExecutor = Executors.newCachedThreadPool();
            // "0.0.0.0" is itself a valid, deliberate opt-in choice when a
            // caller genuinely wants every interface -- proving the override
            // path works, not re-asserting the old insecure default.
            FlightServer server = LabukDbServerApp.startServer(allocator, "0.0.0.0", 0, grpcExecutor, producer);
            try {
                assertTrue(server.getLocation().getUri().toString().contains("0.0.0.0"),
                        "an explicit host override must actually take effect: " + server.getLocation().getUri());
            } finally {
                server.close();
                LabukDbServerApp.awaitExecutorTermination(grpcExecutor);
            }
        }
    }
}
