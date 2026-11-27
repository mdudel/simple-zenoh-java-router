/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.transport;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@link ServerLink} backed by a stream {@link Socket} or {@link SSLSocket}
 * using Zenoh's 16-bit little-endian {@link StreamFramer}.
 */
public final class StreamServerLink implements ServerLink {

    private final Socket          socket;
    private final String          localLocator;
    private final String          remoteAddress;
    private final InputStream     in;
    private final OutputStream    out;
    private final X509Certificate peerCertificate;
    private final Object          writeLock = new Object();
    private final AtomicBoolean   closed    = new AtomicBoolean(false);

    public StreamServerLink(Socket socket, String localLocator, TlsConfig tlsConfig) throws IOException {
        this.socket = Objects.requireNonNull(socket, "socket");
        this.localLocator = Objects.requireNonNull(localLocator, "localLocator");
        this.remoteAddress = String.valueOf(socket.getRemoteSocketAddress());
        socket.setTcpNoDelay(true);
        X509Certificate cert = null;
        if (socket instanceof SSLSocket ssl) {
            configureAndHandshake(ssl, tlsConfig);
            cert = extractPeerCert(ssl);
        }
        this.peerCertificate = cert;
        this.in  = new BufferedInputStream(socket.getInputStream(), 16 * 1024);
        this.out = new BufferedOutputStream(socket.getOutputStream(), 16 * 1024);
    }

    static void configureAndHandshake(SSLSocket ssl, TlsConfig tlsConfig) throws IOException {
        if (tlsConfig != null) {
            if (!tlsConfig.enabledProtocols().isEmpty()) {
                ssl.setEnabledProtocols(tlsConfig.enabledProtocols().toArray(new String[0]));
            }
            if (tlsConfig.enabledCipherSuites() != null) {
                ssl.setEnabledCipherSuites(tlsConfig.enabledCipherSuites().toArray(new String[0]));
            }
            if (tlsConfig.needClientAuth()) {
                ssl.setNeedClientAuth(true);
            } else if (tlsConfig.wantClientAuth()) {
                ssl.setWantClientAuth(true);
            }
            if (tlsConfig.handshakeTimeoutMs() > 0) {
                ssl.setSoTimeout(tlsConfig.handshakeTimeoutMs());
            }
        }
        ssl.startHandshake();
        ssl.setSoTimeout(0);
    }

    static X509Certificate extractPeerCert(SSLSocket ssl) {
        try {
            Certificate[] certs = ssl.getSession().getPeerCertificates();
            if (certs != null && certs.length > 0 && certs[0] instanceof X509Certificate x509) {
                return x509;
            }
        } catch (SSLPeerUnverifiedException ignored) {
            // One-way TLS or unauthenticated wantClientAuth client.
        }
        return null;
    }

    @Override
    public byte[] readBatch() throws IOException {
        return StreamFramer.readFrame(in);
    }

    @Override
    public void writeBatch(byte[] batch) throws IOException {
        synchronized (writeLock) {
            StreamFramer.writeFrame(out, batch);
            out.flush();
        }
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
        try { socket.close(); } catch (IOException ignored) {}
    }
}
