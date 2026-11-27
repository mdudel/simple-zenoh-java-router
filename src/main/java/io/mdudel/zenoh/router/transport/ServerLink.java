/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.transport;

import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.Optional;

/**
 * Server-side accepted transport link (TCP, TLS/mTLS, WS, or WSS) delivering
 * framed Zenoh transport batches.
 */
public interface ServerLink extends AutoCloseable {

    /**
     * Read the next complete Zenoh transport batch, blocking until one arrives.
     *
     * @return non-null batch byte array
     * @throws java.io.EOFException if the peer closed the link cleanly
     * @throws IOException          on I/O or framing error
     */
    byte[] readBatch() throws IOException;

    /**
     * Write one complete Zenoh transport batch atomically to the link.
     *
     * @param batch serialized transport message bytes (1..65535 bytes)
     * @throws IOException on I/O error
     */
    void writeBatch(byte[] batch) throws IOException;

    /** Configure socket read timeout in milliseconds (0 = infinite). */
    void setReadTimeoutMs(int timeoutMs) throws IOException;

    /** Advertised local locator for the listener that accepted this link. */
    String localLocator();

    /** Human-readable remote peer address (e.g. {@code 127.0.0.1:54321}). */
    String remoteAddress();

    /** Verified client X.509 certificate when connected over mTLS (TLS or WSS). */
    Optional<X509Certificate> peerCertificate();

    @Override
    void close();
}
