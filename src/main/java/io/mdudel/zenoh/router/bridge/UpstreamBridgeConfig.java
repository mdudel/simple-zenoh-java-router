/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.bridge;

import io.mdudel.zenoh.router.session.SessionAuthenticator;
import io.mdudel.zenoh.router.transport.TlsConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Configuration for an outbound {@link UpstreamBridge} connecting this Java
 * router to an external/upstream Zenoh router ({@code tcp/}, {@code tls/},
 * {@code ws/}, or {@code wss/}).
 */
public final class UpstreamBridgeConfig {

    private final String               endpoint;
    private final TlsConfig            tlsConfig;
    private final SessionAuthenticator authenticator;
    private final boolean              autoReconnect;
    private final long                 reconnectInitialDelayMs;
    private final long                 reconnectMaxDelayMs;
    private final long                 leaseMs;
    private final int                  handshakeTimeoutMs;
    private final List<String>         staticSubscribeKeyExprs;

    private UpstreamBridgeConfig(Builder b) {
        this.endpoint                = b.endpoint;
        this.tlsConfig               = b.tlsConfig;
        this.authenticator           = b.authenticator;
        this.autoReconnect           = b.autoReconnect;
        this.reconnectInitialDelayMs = b.reconnectInitialDelayMs;
        this.reconnectMaxDelayMs     = b.reconnectMaxDelayMs;
        this.leaseMs                 = b.leaseMs;
        this.handshakeTimeoutMs      = b.handshakeTimeoutMs;
        this.staticSubscribeKeyExprs = List.copyOf(b.staticSubscribeKeyExprs);
    }

    public String               endpoint()                { return endpoint; }
    public TlsConfig            tlsConfig()               { return tlsConfig; }
    public SessionAuthenticator authenticator()           { return authenticator; }
    public boolean              autoReconnect()           { return autoReconnect; }
    public long                 reconnectInitialDelayMs() { return reconnectInitialDelayMs; }
    public long                 reconnectMaxDelayMs()     { return reconnectMaxDelayMs; }
    public long                 leaseMs()                 { return leaseMs; }
    public int                  handshakeTimeoutMs()      { return handshakeTimeoutMs; }
    public List<String>         staticSubscribeKeyExprs() { return staticSubscribeKeyExprs; }

    public static Builder builder(String endpoint) {
        return new Builder(endpoint);
    }

    public static final class Builder {
        private final String         endpoint;
        private       TlsConfig      tlsConfig;
        private       SessionAuthenticator authenticator;
        private       boolean        autoReconnect           = true;
        private       long           reconnectInitialDelayMs = 250L;
        private       long           reconnectMaxDelayMs     = 10_000L;
        private       long           leaseMs                 = 10_000L;
        private       int            handshakeTimeoutMs      = 5_000;
        private final List<String>   staticSubscribeKeyExprs = new ArrayList<>();

        private Builder(String endpoint) {
            this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        }

        public Builder tlsConfig(TlsConfig tlsConfig) {
            this.tlsConfig = tlsConfig;
            return this;
        }

        public Builder authenticator(SessionAuthenticator authenticator) {
            this.authenticator = authenticator;
            return this;
        }

        public Builder autoReconnect(boolean autoReconnect) {
            this.autoReconnect = autoReconnect;
            return this;
        }

        public Builder reconnectBackoffMs(long initialDelayMs, long maxDelayMs) {
            if (initialDelayMs <= 0 || maxDelayMs < initialDelayMs) {
                throw new IllegalArgumentException("Invalid backoff bounds");
            }
            this.reconnectInitialDelayMs = initialDelayMs;
            this.reconnectMaxDelayMs     = maxDelayMs;
            return this;
        }

        public Builder leaseMs(long leaseMs) {
            if (leaseMs < 250L) throw new IllegalArgumentException("leaseMs must be >= 250");
            this.leaseMs = leaseMs;
            return this;
        }

        public Builder handshakeTimeoutMs(int handshakeTimeoutMs) {
            if (handshakeTimeoutMs < 100) throw new IllegalArgumentException("handshakeTimeoutMs must be >= 100");
            this.handshakeTimeoutMs = handshakeTimeoutMs;
            return this;
        }

        /** Add an explicit key expression always subscribed from the upstream router (e.g. {@code "cloud/**"}). */
        public Builder addStaticSubscribe(String keyExpr) {
            this.staticSubscribeKeyExprs.add(Objects.requireNonNull(keyExpr, "keyExpr"));
            return this;
        }

        public UpstreamBridgeConfig build() {
            return new UpstreamBridgeConfig(this);
        }
    }
}
