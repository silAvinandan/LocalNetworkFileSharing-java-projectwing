package com.fileshare.network;

import com.fileshare.contracts.port.PeerConnection;
import com.fileshare.contracts.protocol.ProtocolException;
import com.fileshare.contracts.protocol.ProtocolMessage;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;

/**
 * A {@link PeerConnection} over a real TCP socket.
 *
 * <p>Control frames and raw bytes share one input and one output stream. Any failed
 * send or receive closes the connection.
 */
public class TcpConnection implements PeerConnection {

    private static final int DEFAULT_TIMEOUT_MS = 30_000;

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    private TcpConnection(Socket socket) throws IOException {
        this.socket = socket;
        socket.setSoTimeout(DEFAULT_TIMEOUT_MS);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    /** Opens an outgoing connection with a connect timeout. */
    public static TcpConnection connect(InetAddress address, int port, int timeoutMs) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(address, port), timeoutMs);
            return new TcpConnection(socket);
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    /** Wraps an accepted socket. The connection takes ownership of it. */
    public static TcpConnection accept(Socket socket) throws IOException {
        try {
            return new TcpConnection(socket);
        } catch (IOException | RuntimeException e) {
            socket.close();
            throw e;
        }
    }

    /** Sets the read inactivity timeout; 0 waits forever. */
    public void setReadTimeout(int timeoutMs) throws IOException {
        socket.setSoTimeout(timeoutMs);
    }

    @Override
    public void send(ProtocolMessage message) throws IOException {
        synchronized (out) {
            try {
                ProtocolCodec.write(out, message);
                out.flush();
                if (message.type() == com.fileshare.contracts.protocol.MessageType.TRANSFER_REQUEST) {
                    socket.setSoTimeout(60_000); // user acceptance deadline
                } else if (message.type() == com.fileshare.contracts.protocol.MessageType.TRANSFER_COMPLETE) {
                    socket.setSoTimeout(120_000); // integrity verification deadline
                }
            } catch (IOException e) {
                close();
                throw e;
            }
        }
    }

    @Override
    public ProtocolMessage receive() throws IOException, ProtocolException {
        synchronized (in) {
            try {
                return ProtocolCodec.read(in);
            } catch (SocketTimeoutException e) {
                close();
                SocketTimeoutException clear = new SocketTimeoutException("Timed out waiting for a message");
                clear.initCause(e);
                throw clear;
            } catch (EOFException e) {
                close();
                EOFException clear = new EOFException("Peer closed the connection");
                clear.initCause(e);
                throw clear;
            } catch (IOException | ProtocolException e) {
                close();
                throw e;
            }
        }
    }

    @Override
    public InputStream rawInput() throws IOException {
        ensureOpen();
        return in;
    }

    @Override
    public OutputStream rawOutput() throws IOException {
        ensureOpen();
        return out;
    }

    @Override
    public String remoteDescription() {
        return String.valueOf(socket.getRemoteSocketAddress());
    }

    public boolean isClosed() {
        return socket.isClosed();
    }

    /** Idempotent. Unblocks pending reads and writes. Does not flush, so it cannot block on a slow peer. */
    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Nothing useful can be done if closing fails.
        }
    }

    private void ensureOpen() throws IOException {
        if (socket.isClosed()) {
            throw new IOException("Connection is closed");
        }
    }
}
