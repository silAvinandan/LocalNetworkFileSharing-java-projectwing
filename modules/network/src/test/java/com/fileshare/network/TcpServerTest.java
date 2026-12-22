package com.fileshare.network;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fileshare.contracts.port.PeerConnection;
import com.fileshare.contracts.port.TaskRunner;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class TcpServerTest {

    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final TaskRunner runner = new TaskRunner() {
        @Override
        public Future<?> submit(Runnable task) {
            return pool.submit(task);
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable task, long initialDelayMs, long periodMs) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void shutdown() {
            pool.shutdownNow();
        }
    };
    private final TcpServer server = new TcpServer(0, runner);

    private final Consumer<PeerConnection> echo = connection -> {
        try {
            connection.rawOutput().write(connection.rawInput().read());
            connection.rawOutput().flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    };

    @AfterEach
    void shutDown() {
        server.stop();
        runner.shutdown();
    }

    private TcpConnection connect() throws IOException {
        return TcpConnection.connect(InetAddress.getLoopbackAddress(), server.boundPort(), 2000);
    }

    private static void assertEchoes(TcpConnection client, int value) throws IOException {
        client.rawOutput().write(value);
        client.rawOutput().flush();
        assertEquals(value, client.rawInput().read());
    }

    @Test
    void servesTwentyClientsAtOnce() throws IOException {
        server.start(echo);
        List<TcpConnection> clients = new ArrayList<>();
        try {
            for (int i = 0; i < 20; i++) {
                clients.add(connect());
            }
            // Reverse order: a serial server would stall on the last client.
            for (int i = 19; i >= 0; i--) {
                assertEchoes(clients.get(i), i);
            }
        } finally {
            clients.forEach(TcpConnection::close);
        }
    }

    @Test
    void stopReleasesPortForRestart() throws IOException {
        server.start(echo);
        int port = server.boundPort();
        server.stop();

        TcpServer second = new TcpServer(port, runner);
        second.start(echo);
        second.stop();
    }

    @Test
    void reportsPortInUse() throws IOException {
        server.start(echo);
        TcpServer second = new TcpServer(server.boundPort(), runner);
        assertThrows(IOException.class, () -> second.start(echo));
    }

    @Test
    void keepsAcceptingAfterHandlerFails() throws IOException {
        server.start(connection -> {
            throw new IllegalStateException("boom");
        });
        for (int i = 0; i < 2; i++) {
            try (TcpConnection client = connect()) {
                assertEquals(-1, client.rawInput().read());
            }
        }
    }
}
