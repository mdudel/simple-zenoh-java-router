/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.transport;

import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Pure-JDK RFC 6455 WebSocket / Secure WebSocket ({@code ws/} and {@code wss/})
 * {@link ServerLink}.
 *
 * <p>Performs the HTTP/1.1 {@code Upgrade: websocket} handshake on construction,
 * unmasks client-to-server binary frames, reassembles WebSocket-fragmented binary
 * messages up to {@link StreamFramer#MAX_FRAME_BYTES}, responds to RFC 6455
 * {@code Ping} frames with {@code Pong}, and emits unmasked server-to-client
 * binary frames (one WebSocket binary message per Zenoh transport batch, with
 * no 16-bit {@link StreamFramer} length prefix).</p>
 */
public final class WsServerLink implements ServerLink {

    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int    MAX_HTTP_HEADER_BYTES = 8_192;

    private static final int OP_CONTINUATION = 0x0;
    private static final int OP_TEXT         = 0x1;
    private static final int OP_BINARY       = 0x2;
    private static final int OP_CLOSE        = 0x8;
    private static final int OP_PING         = 0x9;
    private static final int OP_PONG         = 0xA;

    private final Socket          socket;
    private final String          localLocator;
    private final String          remoteAddress;
    private final InputStream     in;
    private final OutputStream    out;
    private final X509Certificate peerCertificate;
    private final Object          writeLock = new Object();
    private final AtomicBoolean   closed    = new AtomicBoolean(false);

    public WsServerLink(Socket socket, String localLocator, TlsConfig tlsConfig) throws IOException {
        this.socket = Objects.requireNonNull(socket, "socket");
        this.localLocator = Objects.requireNonNull(localLocator, "localLocator");
        this.remoteAddress = String.valueOf(socket.getRemoteSocketAddress());
        socket.setTcpNoDelay(true);
        X509Certificate cert = null;
        if (socket instanceof SSLSocket ssl) {
            StreamServerLink.configureAndHandshake(ssl, tlsConfig);
            cert = StreamServerLink.extractPeerCert(ssl);
        }
        this.peerCertificate = cert;
        this.in  = new BufferedInputStream(socket.getInputStream(), 16 * 1024);
        this.out = new BufferedOutputStream(socket.getOutputStream(), 16 * 1024);

        int prevTimeout = socket.getSoTimeout();
        if (prevTimeout == 0) {
            socket.setSoTimeout(15_000);
        }
        performUpgradeHandshake();
        socket.setSoTimeout(prevTimeout);
    }

    private void performUpgradeHandshake() throws IOException {
        ByteArrayOutputStream headerBytes = new ByteArrayOutputStream(512);
        int state = 0; // matches \r\n\r\n
        while (state < 4) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("EOF before WebSocket HTTP upgrade headers completed");
            }
            headerBytes.write(b);
            if (headerBytes.size() > MAX_HTTP_HEADER_BYTES) {
                throw new IOException("WebSocket HTTP upgrade header exceeds " + MAX_HTTP_HEADER_BYTES + " bytes");
            }
            if ((state == 0 || state == 2) && b == '\r') {
                state++;
            } else if ((state == 1 || state == 3) && b == '\n') {
                state++;
            } else if (b == '\r') {
                state = 1;
            } else {
                state = 0;
            }
        }

        String rawHeaders = headerBytes.toString(StandardCharsets.US_ASCII);
        String[] lines = rawHeaders.split("\r\n");
        if (lines.length == 0 || !lines[0].startsWith("GET ")) {
            sendBadRequestAndThrow("Invalid WebSocket upgrade request line");
        }

        String wsKey = null;
        boolean upgradeWs = false;
        String requestedProtocol = null;

        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            int colon = line.indexOf(':');
            if (colon <= 0) continue;
            String name = line.substring(0, colon).trim().toLowerCase(Locale.ROOT);
            String val  = line.substring(colon + 1).trim();
            switch (name) {
                case "upgrade" -> upgradeWs = val.toLowerCase(Locale.ROOT).contains("websocket");
                case "sec-websocket-key" -> wsKey = val;
                case "sec-websocket-protocol" -> requestedProtocol = val;
                default -> {}
            }
        }

        if (!upgradeWs || wsKey == null || wsKey.isEmpty()) {
            sendBadRequestAndThrow("Missing Upgrade: websocket or Sec-WebSocket-Key");
        }

        String acceptKey = computeAcceptKey(wsKey);
        StringBuilder resp = new StringBuilder(192);
        resp.append("HTTP/1.1 101 Switching Protocols\r\n")
            .append("Upgrade: websocket\r\n")
            .append("Connection: Upgrade\r\n")
            .append("Sec-WebSocket-Accept: ").append(acceptKey).append("\r\n");
        if (requestedProtocol != null) {
            for (String token : requestedProtocol.split(",")) {
                if ("zenoh".equalsIgnoreCase(token.trim())) {
                    resp.append("Sec-WebSocket-Protocol: zenoh\r\n");
                    break;
                }
            }
        }
        resp.append("\r\n");

        synchronized (writeLock) {
            out.write(resp.toString().getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }
    }

    private void sendBadRequestAndThrow(String reason) throws IOException {
        byte[] resp = ("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII);
        try {
            synchronized (writeLock) {
                out.write(resp);
                out.flush();
            }
        } catch (IOException ignored) {}
        throw new IOException(reason);
    }

    static String computeAcceptKey(String wsKey) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] digest = sha1.digest((wsKey.trim() + WS_GUID).getBytes(StandardCharsets.US_ASCII));
            return Base64.getEncoder().encodeToString(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("SHA-1 unavailable", e);
        }
    }

    @Override
    public byte[] readBatch() throws IOException {
        ByteArrayOutputStream fragBuf = null;
        while (true) {
            int b0 = in.read();
            if (b0 < 0) throw new EOFException("WebSocket EOF");
            int b1 = readUnsignedByte();

            boolean fin    = (b0 & 0x80) != 0;
            int     opcode = b0 & 0x0F;
            boolean masked = (b1 & 0x80) != 0;
            long    len    = b1 & 0x7F;

            if (!masked) {
                sendCloseBestEffort(1002);
                throw new IOException("RFC 6455 violation: client-to-server WebSocket frame must be masked");
            }
            if (len == 126) {
                len = ((readUnsignedByte() << 8) | readUnsignedByte());
            } else if (len == 127) {
                len = 0;
                for (int i = 0; i < 8; i++) {
                    len = (len << 8) | readUnsignedByte();
                }
                if (len < 0) {
                    throw new IOException("Negative 64-bit WebSocket frame length");
                }
            }
            if (len > StreamFramer.MAX_FRAME_BYTES) {
                sendCloseBestEffort(1009);
                throw new IOException("WebSocket frame length " + len
                        + " exceeds Zenoh max batch size " + StreamFramer.MAX_FRAME_BYTES);
            }

            byte[] mask = readFully(4);
            byte[] payload = readFully((int) len);
            for (int i = 0; i < payload.length; i++) {
                payload[i] ^= mask[i & 3];
            }

            switch (opcode) {
                case OP_PING -> {
                    writeFrame(OP_PONG, payload);
                }
                case OP_PONG -> {
                    // Ignore keep-alive pong.
                }
                case OP_CLOSE -> {
                    sendCloseBestEffort(1000);
                    throw new EOFException("WebSocket peer sent Close frame");
                }
                case OP_TEXT -> {
                    sendCloseBestEffort(1003);
                    throw new IOException("Unexpected text WebSocket frame on binary Zenoh link");
                }
                case OP_BINARY -> {
                    if (fragBuf != null) {
                        throw new IOException("Received new OP_BINARY before FIN on fragmented message");
                    }
                    if (fin) {
                        if (payload.length == 0) continue;
                        return payload;
                    }
                    fragBuf = new ByteArrayOutputStream(Math.max(payload.length * 2, 256));
                    fragBuf.write(payload);
                }
                case OP_CONTINUATION -> {
                    if (fragBuf == null) {
                        throw new IOException("Unexpected OP_CONTINUATION without active fragmented message");
                    }
                    if (fragBuf.size() + payload.length > StreamFramer.MAX_FRAME_BYTES) {
                        sendCloseBestEffort(1009);
                        throw new IOException("Fragmented WebSocket message exceeds max batch size");
                    }
                    fragBuf.write(payload);
                    if (fin) {
                        byte[] complete = fragBuf.toByteArray();
                        fragBuf = null;
                        if (complete.length == 0) continue;
                        return complete;
                    }
                }
                default -> {
                    sendCloseBestEffort(1002);
                    throw new IOException("Unsupported WebSocket opcode: 0x" + Integer.toHexString(opcode));
                }
            }
        }
    }

    @Override
    public void writeBatch(byte[] batch) throws IOException {
        if (batch == null || batch.length == 0 || batch.length > StreamFramer.MAX_FRAME_BYTES) {
            throw new IOException("Invalid Zenoh batch length for WebSocket: "
                    + (batch == null ? -1 : batch.length));
        }
        writeFrame(OP_BINARY, batch);
    }

    private void writeFrame(int opcode, byte[] payload) throws IOException {
        synchronized (writeLock) {
            out.write(0x80 | (opcode & 0x0F)); // FIN = 1, unmasked server->client
            int len = payload.length;
            if (len <= 125) {
                out.write(len);
            } else if (len <= 0xFFFF) {
                out.write(126);
                out.write((len >>> 8) & 0xFF);
                out.write(len & 0xFF);
            } else {
                out.write(127);
                long l = len;
                for (int i = 56; i >= 0; i -= 8) {
                    out.write((int) ((l >>> i) & 0xFF));
                }
            }
            out.write(payload);
            out.flush();
        }
    }

    private void sendCloseBestEffort(int statusCode) {
        if (closed.get()) return;
        byte[] body = new byte[]{ (byte) ((statusCode >>> 8) & 0xFF), (byte) (statusCode & 0xFF) };
        try { writeFrame(OP_CLOSE, body); } catch (IOException ignored) {}
    }

    private int readUnsignedByte() throws IOException {
        int b = in.read();
        if (b < 0) throw new EOFException("Unexpected EOF inside WebSocket frame");
        return b;
    }

    private byte[] readFully(int n) throws IOException {
        byte[] buf = new byte[n];
        int off = 0;
        while (off < n) {
            int r = in.read(buf, off, n - off);
            if (r < 0) throw new EOFException("Unexpected EOF reading WebSocket payload");
            off += r;
        }
        return buf;
    }

    @Override
    public void setReadTimeoutMs(int timeoutMs) throws IOException {
        socket.setSoTimeout(timeoutMs);
    }

    @Override public String localLocator()  { return localLocator; }
    @Override public String remoteAddress() { return remoteAddress; }

    @Override
    public Optional<X509Certificate> peerCertificate() {
        return Optional.ofNullable(peerCertificate);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        byte[] body = new byte[]{ (byte) (1000 >>> 8), (byte) (1000 & 0xFF) };
        try { writeFrame(OP_CLOSE, body); } catch (IOException ignored) {}
        try { socket.close(); } catch (IOException ignored) {}
    }
}
