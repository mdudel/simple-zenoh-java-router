/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.auth.CookieCodec;
import io.mdudel.zenoh.router.auth.ZenohRsaServerAuthenticator;
import io.mdudel.zenoh.router.bridge.UpstreamBridge;
import io.mdudel.zenoh.router.bridge.UpstreamBridgeConfig;
import io.mdudel.zenoh.router.core.AdminSpace;
import io.mdudel.zenoh.router.core.Face;
import io.mdudel.zenoh.router.core.FaceIdentity;
import io.mdudel.zenoh.router.core.InMemoryStorage;
import io.mdudel.zenoh.router.core.QueryMultiplexer;
import io.mdudel.zenoh.router.core.RemoteFace;
import io.mdudel.zenoh.router.core.RouterAcl;
import io.mdudel.zenoh.router.core.RoutingEngine;
import io.mdudel.zenoh.router.scouting.RouterScoutResponder;
import io.mdudel.zenoh.router.transport.RouterListener;
import io.mdudel.zenoh.router.transport.ServerLink;
import io.mdudel.zenoh.router.transport.TlsConfig;
import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Init;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure-Java Eclipse Zenoh 1.x ({@code VERSION = 0x09}) standalone and embeddable
 * router.
 *
 * <p>Supports {@code tcp/}, {@code tls/} (one-way TLS and mTLS), {@code ws/}, and
 * {@code wss/} listeners, UDP multicast scouting ({@code 224.0.0.224:7446}),
 * {@code Pub/Sub} ({@code Put} + {@code Del}), {@code DeclareKeyExpr} key interning,
 * {@code Fragment} splitting and reassembly, {@code Query/Queryable} multiplexing,
 * {@code Interest} discovery, {@code Liveliness} tokens, {@code @/<zid>/router/**}
 * JSON admin space, pluggable {@link RouterAcl}, optional {@link InMemoryStorage},
 * in-JVM zero-serialization {@link LocalZenohSession}, and outbound
 * {@link UpstreamBridge} federation.</p>
 */
public final class ZenohRouter implements AutoCloseable {

    private record ListenerSpec(String locator, TlsConfig tlsOverride) {}

    private final ZenohId                     zid;
    private final List<ListenerSpec>          listenerSpecs;
    private final TlsConfig                   defaultServerTls;
    private final ZenohRsaServerAuthenticator rsaAuthenticator;
    private final boolean                     multicastScouting;
    private final String                      multicastGroup;
    private final int                         scoutPort;
    private final boolean                     adminSpaceEnabled;
    private final boolean                     timestamping;
    private final long                        leaseMs;
    private final int                         handshakeTimeoutMs;
    private final int                         maxBatchSize;
    private final int                         maxQueuePerPriority;
    private final long                        defaultQueryTimeoutMs;
    private final RouterAcl                   acl;
    private final InMemoryStorage             storage;
    private final List<UpstreamBridgeConfig>  initialBridgeConfigs;

    private final ExecutorService          virtualExecutor;
    private final ScheduledExecutorService scheduler;
    private final CookieCodec              cookieCodec = new CookieCodec();
    private final RoutingEngine            engine;

    private final List<RouterListener>       listeners     = new CopyOnWriteArrayList<>();
    private final List<UpstreamBridge>       bridges       = new CopyOnWriteArrayList<>();
    private final List<LocalZenohSession>    localSessions = new CopyOnWriteArrayList<>();
    private final AtomicLong                 nextFaceId    = new AtomicLong(1);
    private final AtomicBoolean              started       = new AtomicBoolean(false);
    private final AtomicBoolean              closed        = new AtomicBoolean(false);

    private RouterScoutResponder scoutResponder;

    private ZenohRouter(Builder b) {
        this.zid                   = b.zid != null ? b.zid : ZenohId.random();
        this.listenerSpecs         = List.copyOf(b.listeners);
        this.defaultServerTls      = b.serverTls;
        this.rsaAuthenticator      = b.rsaAuthenticator;
        this.multicastScouting     = b.multicastScouting;
        this.multicastGroup        = b.multicastGroup;
        this.scoutPort             = b.scoutPort;
        this.adminSpaceEnabled     = b.adminSpaceEnabled;
        this.timestamping          = b.timestamping;
        this.leaseMs               = b.leaseMs;
        this.handshakeTimeoutMs    = b.handshakeTimeoutMs;
        this.maxBatchSize          = b.maxBatchSize;
        this.maxQueuePerPriority   = b.maxQueuePerPriority;
        this.defaultQueryTimeoutMs = b.defaultQueryTimeoutMs;
        this.acl                   = b.acl;

        InMemoryStorage mem = new InMemoryStorage();
        for (String sel : b.storageSelectors) {
            mem.addSelector(KeyExpr.of(sel));
        }
        this.storage = mem;
        this.initialBridgeConfigs = List.copyOf(b.bridges);

        this.virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "zenoh-router-scheduler-" + this.zid.toHex().substring(0, 8));
            t.setDaemon(true);
            return t;
        });

        AdminSpace admin = adminSpaceEnabled ? new AdminSpace(this.zid, this::boundLocators) : null;
        this.engine = new RoutingEngine(
                this.zid,
                this.timestamping,
                this.acl,
                this.storage,
                admin,
                this.scheduler,
                this.defaultQueryTimeoutMs);
    }

    /** Bind all configured listeners, start optional scouting and bridges, and return {@code this}. */
    public ZenohRouter start() throws IOException {
        if (closed.get()) throw new IllegalStateException("ZenohRouter is closed");
        if (!started.compareAndSet(false, true)) return this;

        try {
            for (ListenerSpec spec : listenerSpecs) {
                TlsConfig effectiveTls = spec.tlsOverride() != null ? spec.tlsOverride() : defaultServerTls;
                RouterListener rl = new RouterListener(
                        spec.locator(), effectiveTls, virtualExecutor, this::acceptServerLink);
                rl.start();
                listeners.add(rl);
            }

            if (multicastScouting) {
                RouterScoutResponder sr = new RouterScoutResponder(
                        zid, multicastGroup, scoutPort, this::boundLocators, virtualExecutor);
                sr.start();
                this.scoutResponder = sr;
            }

            for (UpstreamBridgeConfig bc : initialBridgeConfigs) {
                addUpstreamBridge(bc);
            }
            return this;
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    private void acceptServerLink(ServerLink link) {
        if (closed.get()) {
            link.close();
            return;
        }
        long fid = nextFaceId.getAndIncrement();
        RemoteFace.Config cfg = new RemoteFace.Config(
                zid,
                leaseMs,
                handshakeTimeoutMs,
                maxBatchSize,
                maxQueuePerPriority,
                cookieCodec,
                rsaAuthenticator);
        RemoteFace face = new RemoteFace(fid, link, cfg, engine, virtualExecutor);
        face.runSession();
    }

    /** Create and open a zero-socket in-JVM {@link LocalZenohSession} attached to this router. */
    public LocalZenohSession openLocalSession() {
        if (closed.get()) throw new IllegalStateException("ZenohRouter is closed");
        LocalZenohSession session = new LocalZenohSession(
                nextFaceId.getAndIncrement(), engine, virtualExecutor);
        localSessions.add(session);
        return session;
    }

    /** Dynamically attach and start an outbound {@link UpstreamBridge} to another Zenoh router. */
    public UpstreamBridge addUpstreamBridge(UpstreamBridgeConfig bridgeConfig) {
        if (closed.get()) throw new IllegalStateException("ZenohRouter is closed");
        UpstreamBridge bridge = new UpstreamBridge(
                nextFaceId.getAndIncrement(), zid, bridgeConfig, engine, virtualExecutor);
        bridges.add(bridge);
        bridge.start();
        return bridge;
    }

    public ZenohId zid() {
        return zid;
    }

    /** Return all bound session locators (e.g. {@code tcp/127.0.0.1:7447}). */
    public List<String> boundLocators() {
        List<String> out = new ArrayList<>(listeners.size());
        for (RouterListener rl : listeners) {
            if (rl.advertisedLocator() != null) {
                out.add(rl.advertisedLocator());
            }
        }
        return List.copyOf(out);
    }

    /** Bound UDP scouting port, or {@code -1} if scouting is disabled. */
    public int boundScoutPort() {
        return scoutResponder == null ? -1 : scoutResponder.boundPort();
    }

    /** Snapshot of currently open {@link FaceIdentity} records (remote clients, local sessions, bridges). */
    public List<FaceIdentity> activeFaceIdentities() {
        Collection<Face> all = engine.activeFaces();
        List<FaceIdentity> out = new ArrayList<>(all.size());
        for (Face f : all) {
            if (f.identity() != null) out.add(f.identity());
        }
        return List.copyOf(out);
    }

    public RoutingEngine.MetricsSnapshot metrics() {
        return engine.metricsSnapshot();
    }

    public InMemoryStorage storage() {
        return storage;
    }

    public List<UpstreamBridge> bridges() {
        return List.copyOf(bridges);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        RouterScoutResponder sr = scoutResponder;
        if (sr != null) sr.close();
        for (RouterListener rl : listeners) {
            rl.close();
        }
        for (UpstreamBridge b : bridges) {
            b.close();
        }
        for (LocalZenohSession ls : localSessions) {
            ls.close();
        }
        for (Face f : engine.activeFaces()) {
            f.close();
        }
        scheduler.shutdownNow();
        virtualExecutor.shutdownNow();
    }

    public static Builder builder() {
        return new Builder();
    }

    // ---- Fluent Builder ------------------------------------------------

    public static final class Builder {
        private ZenohId                     zid;
        private final List<ListenerSpec>    listeners             = new ArrayList<>();
        private TlsConfig                   serverTls;
        private ZenohRsaServerAuthenticator rsaAuthenticator;
        private boolean                     multicastScouting     = false;
        private String                      multicastGroup        = RouterScoutResponder.DEFAULT_MULTICAST_GROUP;
        private int                         scoutPort             = RouterScoutResponder.DEFAULT_SCOUT_PORT;
        private boolean                     adminSpaceEnabled     = true;
        private boolean                     timestamping          = true;
        private long                        leaseMs               = 10_000L;
        private int                         handshakeTimeoutMs    = 5_000;
        private int                         maxBatchSize          = Init.DEFAULT_BATCH_SIZE;
        private int                         maxQueuePerPriority   = 2_048;
        private long                        defaultQueryTimeoutMs = QueryMultiplexer.DEFAULT_QUERY_TIMEOUT_MS;
        private RouterAcl                   acl                   = RouterAcl.allowAll();
        private final List<String>          storageSelectors      = new ArrayList<>();
        private final List<UpstreamBridgeConfig> bridges          = new ArrayList<>();

        private Builder() {}

        public Builder zid(ZenohId zid) {
            this.zid = Objects.requireNonNull(zid, "zid");
            return this;
        }

        /** Add a listener locator ({@code tcp/host:port}, {@code tls/host:port}, {@code ws/host:port}, or {@code wss/host:port}). */
        public Builder addListen(String locator) {
            this.listeners.add(new ListenerSpec(Objects.requireNonNull(locator, "locator"), null));
            return this;
        }

        /** Add a listener locator with a dedicated per-listener {@link TlsConfig}. */
        public Builder addListen(String locator, TlsConfig tlsOverride) {
            this.listeners.add(new ListenerSpec(Objects.requireNonNull(locator, "locator"), tlsOverride));
            return this;
        }

        /** Default server {@link TlsConfig} used for {@code tls/} and {@code wss/} listeners. */
        public Builder serverTls(TlsConfig serverTls) {
            this.serverTls = serverTls;
            return this;
        }

        /** Require Zenoh 1.x RSA PKCS#1 v1.5 pubkey transport authentication on accepted sessions. */
        public Builder rsaAuthenticator(ZenohRsaServerAuthenticator rsaAuthenticator) {
            this.rsaAuthenticator = rsaAuthenticator;
            return this;
        }

        /** Enable or disable UDP multicast {@code SCOUT -> HELLO} responder (default {@code false} for safe embedded startup; CLI enables by default). */
        public Builder multicastScouting(boolean enabled) {
            this.multicastScouting = enabled;
            return this;
        }

        public Builder multicastAddress(String group, int port) {
            this.multicastGroup = Objects.requireNonNull(group, "group");
            this.scoutPort = port;
            return this;
        }

        public Builder adminSpace(boolean enabled) {
            this.adminSpaceEnabled = enabled;
            return this;
        }

        public Builder timestamping(boolean enabled) {
            this.timestamping = enabled;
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

        public Builder maxBatchSize(int maxBatchSize) {
            if (maxBatchSize < 64 || maxBatchSize > Init.DEFAULT_BATCH_SIZE) {
                throw new IllegalArgumentException("maxBatchSize must be in 64..65535");
            }
            this.maxBatchSize = maxBatchSize;
            return this;
        }

        public Builder maxQueuePerPriority(int maxQueuePerPriority) {
            if (maxQueuePerPriority < 1) throw new IllegalArgumentException("maxQueuePerPriority must be >= 1");
            this.maxQueuePerPriority = maxQueuePerPriority;
            return this;
        }

        public Builder defaultQueryTimeoutMs(long defaultQueryTimeoutMs) {
            this.defaultQueryTimeoutMs = defaultQueryTimeoutMs;
            return this;
        }

        public Builder acl(RouterAcl acl) {
            this.acl = Objects.requireNonNull(acl, "acl");
            return this;
        }

        /** Retain latest Put values in memory for keys matching {@code keyExpr} and answer queries from cache. */
        public Builder addInMemoryStorage(String keyExpr) {
            this.storageSelectors.add(Objects.requireNonNull(keyExpr, "keyExpr"));
            return this;
        }

        /** Configure an outbound bridge to an upstream Zenoh router started automatically with {@link ZenohRouter#start()}. */
        public Builder addUpstreamBridge(UpstreamBridgeConfig bridgeConfig) {
            this.bridges.add(Objects.requireNonNull(bridgeConfig, "bridgeConfig"));
            return this;
        }

        public ZenohRouter build() {
            return new ZenohRouter(this);
        }
    }
}
