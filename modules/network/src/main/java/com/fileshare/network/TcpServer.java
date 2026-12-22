package com.fileshare.network;

import com.fileshare.contracts.port.PeerConnection;
import com.fileshare.contracts.port.TaskRunner;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Binds the TCP port and runs the accept loop. The loop only accepts; every connection is handed to a worker via the
 * {@link TaskRunner}. The connection is closed when the handler returns.
 */
public class TcpServer {

    private static final System.Logger LOG = System.getLogger(TcpServer.class.getName());

    private final int port;
    private final TaskRunner executor;
    private ServerSocket serverSocket;
    private Future<?> acceptLoop;

    public TcpServer(int port, TaskRunner executor) {
        this.port = port;
        this.executor = executor;
    }

    public synchronized void start(Consumer<PeerConnection> handler) throws IOException {
        if (serverSocket != null) {
            throw new IllegalStateException("Server is already running");
        }
        ServerSocket server = new ServerSocket();
        try {
            server.bind(new InetSocketAddress(port));
            acceptLoop = executor.submit(() -> acceptConnections(server, handler));
        } catch (BindException e) {
            server.close();
            BindException clear = new BindException("TCP port " + port + " is already in use or unavailable");
            clear.initCause(e);
            throw clear;
        } catch (IOException | RuntimeException e) {
            server.close();
            throw e;
        }
        serverSocket = server;
    }

    public synchronized void stop() {
        if (serverSocket == null) {
            return;
        }
        try {
            serverSocket.close();
            // Wait for the loop to leave accept(), so the port is free on return.
            acceptLoop.get(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | ExecutionException | TimeoutException e) {
            LOG.log(Level.WARNING, "TCP server did not stop cleanly", e);
        } finally {
            serverSocket = null;
            acceptLoop = null;
        }
    }

    public synchronized int boundPort() {
        if (serverSocket == null) {
            throw new IllegalStateException("Server is not running");
        }
        return serverSocket.getLocalPort();
    }

    private void acceptConnections(ServerSocket server, Consumer<PeerConnection> handler) {
        while (!server.isClosed()) {
            try {
                dispatch(server.accept(), handler);
            } catch (IOException e) {
                if (!server.isClosed()) {
                    LOG.log(Level.WARNING, "Accept failed", e);
                }
            }
        }
    }

    private void dispatch(Socket socket, Consumer<PeerConnection> handler) throws IOException {
        TcpConnection connection = TcpConnection.accept(socket);
        try {
            executor.submit(() -> handle(connection, handler));
        } catch (RuntimeException e) {
            connection.close();
            LOG.log(Level.WARNING, "Could not schedule connection handler", e);
        }
    }

    private void handle(TcpConnection connection, Consumer<PeerConnection> handler) {
        try {
            handler.accept(connection);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "Connection handler failed", e);
        } finally {
            connection.close();
        }
    }
}
