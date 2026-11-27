/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.bridge;

import io.mdudel.zenoh.router.core.Face;
import io.mdudel.zenoh.router.core.FaceIdentity;
import io.mdudel.zenoh.router.core.RoutingEngine;
import io.mdudel.zenoh.router.transport.RouterListener;
import io.mdudel.zenoh.router.transport.TcpTransport;
import io.mdudel.zenoh.router.transport.TlsTransport;
import io.mdudel.zenoh.router.transport.Transport;
import io.mdudel.zenoh.router.transport.TransportException;
import io.mdudel.zenoh.router.transport.WsTransport;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Close;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.DeclareKeyExpr;
import io.mdudel.zenoh.router.wire.messages.DeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.DeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.DeclareToken;
import io.mdudel.zenoh.router.wire.messages.Fragment;
import io.mdudel.zenoh.router.wire.messages.Frame;
import io.mdudel.zenoh.router.wire.messages.Init;
import io.mdudel.zenoh.router.wire.messages.Interest;
import io.mdudel.zenoh.router.wire.messages.KeepAlive;
import io.mdudel.zenoh.router.wire.messages.NetworkOam;
import io.mdudel.zenoh.router.wire.messages.Open;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;
import io.mdudel.zenoh.router.wire.messages.TransportOam;
import io.mdudel.zenoh.router.wire.messages.UndeclareKeyExpr;
import io.mdudel.zenoh.router.wire.messages.UndeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.UndeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.UndeclareToken;

import java.io.ByteArrayOutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Outbound client/bridge connector linking this {@code ZenohRouter} to an
 * upstream Zenoh router over {@code tcp/}, {@code tls/}, {@code ws/}, or {@code wss/}.
 *
 * <p>Implements {@link Face} ({@link Face#isBridge()} {@code == true}) and
 * {@link RoutingEngine.BridgeDeclarationObserver}:</p>
 * <ul>
 *   <li>Propagates local and downstream {@code Subscriber}, {@code Queryable}
 *       (distance + 1), and {@code Token} declarations upstream without loops.</li>
 *   <li>Subscribes via {@link Interest} ({@code CURRENT_FUTURE}) to upstream
 *       subscribers, queryables, and tokens so local/downstream publishers and
 *       {@code get()} callers seamlessly reach upstream nodes.</li>
 *   <li>Automatically reconnects with exponential backoff when configured.</li>
 * </ul>
 */
public final class UpstreamBridge implements Face, RoutingEngine.BridgeDeclarationObserver {

    private static final Logger LOG = System.getLogger(UpstreamBridge.class.getName());
    private static final long UPSTREAM_INTEREST_ID = 1L;
    private static final long STATIC_SUB_BASE_ID   = 0x4000_0000L;

    private final long                 faceId;
    private final ZenohId              routerZid;
    private final ZenohId              bridgeSessionZid;
    private final UpstreamBridgeConfig config;
    private final RoutingEngine        engine;
    private final ExecutorService      virtualExecutor;

    private final Map<Integer, String> remoteKeyMappings = new ConcurrentHashMap<>();
    private final AtomicLong           reliableSn        = new AtomicLong(0);
    private final AtomicLong           bestEffortSn      = new AtomicLong(0);
    private final AtomicLong           rxBytes           = new AtomicLong(0);
    private final AtomicLong           txBytes           = new AtomicLong(0);
    private final AtomicBoolean        connected         = new AtomicBoolean(false);
    private final AtomicBoolean        closed            = new AtomicBoolean(false);
    private final Object               sendLock          = new Object();

    private final CompletableFuture<Void> firstConnectFuture = new CompletableFuture<>();

    private volatile Transport    activeTransport;
    private volatile FaceIdentity identity;
    private volatile int          negotiatedBatchSize = Init.DEFAULT_BATCH_SIZE;
    private volatile long         snMask              = 0xFFFFFFFFL;
    private volatile boolean      emitPatchFirst      = false;
    private volatile long         peerLeaseMs         = 10_000L;
    private volatile long         lastRecvNanos       = System.nanoTime();
    private volatile long         lastSendNanos       = System.nanoTime();

    public UpstreamBridge(
            long faceId,
            ZenohId routerZid,
            UpstreamBridgeConfig config,
            RoutingEngine engine,
            ExecutorService virtualExecutor) {
        this.faceId           = faceId;
        this.routerZid        = Objects.requireNonNull(routerZid, "routerZid");
        this.bridgeSessionZid = ZenohId.random();
        this.config           = Objects.requireNonNull(config, "config");
        this.engine           = Objects.requireNonNull(engine, "engine");
        this.virtualExecutor  = Objects.requireNonNull(virtualExecutor, "virtualExecutor");
    }

    public void start() {
        engine.addBridgeObserver(this);
        virtualExecutor.submit(this::supervisorLoop);
    }

    /** Await the initial upstream handshake completion up to {@code timeoutMs}. */
    public boolean awaitConnected(long timeoutMs) throws InterruptedException {
        try {
            firstConnectFuture.get(timeoutMs, TimeUnit.MILLISECONDS);
            return connected.get();
        } catch (InterruptedException ie) {
            throw ie;
        } catch (Exception e) {
            return connected.get();
        }
    }

    public boolean isConnected() {
        return connected.get() && !closed.get();
    }

    private void supervisorLoop() {
        long delayMs = config.reconnectInitialDelayMs();
        while (!closed.get()) {
            Transport transport = null;
            try {
                transport = createTransport();
                transport.connect();
                if (!performClientHandshake(transport)) {
                    transport.close();
                    if (!firstConnectFuture.isDone() && !config.autoReconnect()) {
                        firstConnectFuture.completeExceptionally(new IllegalStateException("Bridge handshake rejected"));
                        return;
                    }
                } else {
                    this.activeTransport = transport;
                    this.reliableSn.set(0);
                    this.bestEffortSn.set(0);
                    this.remoteKeyMappings.clear();
                    this.connected.set(true);
                    engine.onFaceOpened(this);
                    syncDeclarationsOnConnect();
                    firstConnectFuture.complete(null);
                    delayMs = config.reconnectInitialDelayMs();

                    final Transport connectedTransport = transport;
                    Thread kaThread = Thread.ofVirtual().start(() -> keepAliveLoop(connectedTransport));
                    try {
                        readerLoop(transport);
                    } finally {
                        connected.set(false);
                        kaThread.interrupt();
                        engine.onFaceClosed(this);
                        transport.close();
                        this.activeTransport = null;
                    }
                }
            } catch (Exception e) {
                if (transport != null) {
                    transport.close();
                }
                if (!firstConnectFuture.isDone() && !config.autoReconnect()) {
                    firstConnectFuture.completeExceptionally(e);
                    return;
                }
                LOG.log(Level.DEBUG, "UpstreamBridge(" + config.endpoint() + ") disconnected: " + e.getMessage());
            }

            if (closed.get() || !config.autoReconnect()) {
                return;
            }
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
            delayMs = Math.min(config.reconnectMaxDelayMs(), delayMs * 2L);
        }
    }

    private Transport createTransport() {
        RouterListener.ParsedLocator loc = RouterListener.ParsedLocator.parse(config.endpoint());
        return switch (loc.scheme()) {
            case TCP -> new TcpTransport(loc.host(), loc.port());
            case TLS -> {
                if (config.tlsConfig() == null) {
                    throw new IllegalStateException("tls/ upstream bridge requires TlsConfig");
                }
                yield new TlsTransport(loc.host(), loc.port(), config.tlsConfig());
            }
            case WS -> new WsTransport(URI.create("ws://" + loc.host() + ":" + loc.port()), null);
            case WSS -> {
                if (config.tlsConfig() == null) {
                    throw new IllegalStateException("wss/ upstream bridge requires TlsConfig");
                }
                yield new WsTransport(URI.create("wss://" + loc.host() + ":" + loc.port()), config.tlsConfig());
            }
        };
    }

    private boolean performClientHandshake(Transport transport) throws Exception {
        List<Extension> synExts = new ArrayList<>(2);
        if (config.authenticator() != null) {
            synExts.addAll(config.authenticator().initSynExtensions());
        }
        synExts.add(Extension.z64(Init.EXT_PATCH, false, Init.PATCH_CURRENT));

        Init.InitSyn syn = new Init.InitSyn(
                Init.PROTOCOL_VERSION,
                WhatAmI.CLIENT,
                bridgeSessionZid,
                Init.DEFAULT_RESOLUTION_BYTE,
                Init.DEFAULT_BATCH_SIZE,
                synExts);
        transport.send(syn.encode());

        byte[] ackBytes = transport.receive(config.handshakeTimeoutMs(), TimeUnit.MILLISECONDS);
        if (ackBytes == null) {
            throw new TransportException("Timed out waiting for upstream InitAck");
        }
        if ((ackBytes[0] & 0x1F) == Close.ID) {
            return false;
        }
        Init.InitAck ack = Init.InitAck.decode(ackBytes);
        if (ack.zid().equals(routerZid)) {
            LOG.log(Level.WARNING, "UpstreamBridge connected to self router ZID; aborting bridge");
            closed.set(true);
            return false;
        }

        List<Extension> openExts = List.of();
        if (config.authenticator() != null) {
            config.authenticator().receiveInitAck(ack.extensions());
            openExts = config.authenticator().openSynExtensions();
        }

        Open.OpenSyn openSyn = new Open.OpenSyn(config.leaseMs(), 0L, ack.cookie(), openExts);
        transport.send(openSyn.encode());

        byte[] openAckBytes = transport.receive(config.handshakeTimeoutMs(), TimeUnit.MILLISECONDS);
        if (openAckBytes == null) {
            throw new TransportException("Timed out waiting for upstream OpenAck");
        }
        if ((openAckBytes[0] & 0x1F) == Close.ID) {
            return false;
        }
        Open.OpenAck openAck = Open.OpenAck.decode(openAckBytes);
        if (config.authenticator() != null) {
            config.authenticator().receiveOpenAck(openAck.extensions());
        }

        this.negotiatedBatchSize = ack.batchSizeOrMinus1() > 0 ? ack.batchSizeOrMinus1() : Init.DEFAULT_BATCH_SIZE;
        this.snMask              = Init.resolutionMask(Init.frameSnResolution(ack.sniByteOrMinus1()));
        this.emitPatchFirst      = extractPatch(ack.extensions()) >= 1L;
        this.peerLeaseMs         = Math.max(250L, openAck.leaseMillis());
        this.lastRecvNanos       = System.nanoTime();
        this.lastSendNanos       = System.nanoTime();
        this.identity            = new FaceIdentity(
                faceId,
                ack.zid(),
                ack.whatAmI(),
                config.endpoint(),
                "bridge://" + config.endpoint(),
                null,
                false,
                true);
        return true;
    }

    private static long extractPatch(List<Extension> exts) {
        for (Extension e : exts) {
            if (e.id() == Init.EXT_PATCH && e.encoding() == Extension.Encoding.Z64) {
                return e.asZ64();
            }
        }
        return 0L;
    }

    private void syncDeclarationsOnConnect() {
        // 1. Subscribe via Interest to upstream Subscribers, Queryables, and Tokens.
        Interest interest = new Interest(
                UPSTREAM_INTEREST_ID,
                Interest.Mode.CURRENT_FUTURE,
                Interest.OPT_SUBSCRIBERS | Interest.OPT_QUERYABLES | Interest.OPT_TOKENS,
                0,
                "**",
                List.of());
        sendNetworkMessage(interest.encode(), true);

        // 2. Declare any static upstream subscriptions configured on the bridge.
        List<String> statics = config.staticSubscribeKeyExprs();
        for (int i = 0; i < statics.size(); i++) {
            Declare d = Declare.ofDeclareSubscriber(
                    DeclareSubscriber.ofKeyExpr(STATIC_SUB_BASE_ID + i, statics.get(i)));
            sendDeclare(d);
        }

        // 3. Replay all current local/downstream declarations upstream.
        for (RoutingEngine.SubscriberRecord s : engine.nonBridgeSubscribers()) {
            onSubscriberAdded(s);
        }
        for (RoutingEngine.QueryableRecord q : engine.nonBridgeQueryables()) {
            onQueryableAdded(q);
        }
        for (RoutingEngine.TokenRecord t : engine.nonBridgeTokens()) {
            onTokenAdded(t);
        }
    }

    private void keepAliveLoop(Transport transport) {
        long intervalMs = Math.max(100L, Math.min(config.leaseMs(), peerLeaseMs) / 4L);
        while (connected.get() && !closed.get() && transport.isOpen()) {
            try {
                Thread.sleep(intervalMs);
            } catch (InterruptedException ie) {
                return;
            }
            if (!connected.get() || closed.get()) return;
            long now = System.nanoTime();
            if (TimeUnit.NANOSECONDS.toMillis(now - lastRecvNanos) > peerLeaseMs * 2L) {
                transport.close();
                return;
            }
            if (TimeUnit.NANOSECONDS.toMillis(now - lastSendNanos) >= intervalMs) {
                try {
                    sendBatchRaw(transport, KeepAlive.EMPTY.encode());
                } catch (TransportException te) {
                    transport.close();
                    return;
                }
            }
        }
    }

    private void readerLoop(Transport transport) throws Exception {
        ByteArrayOutputStream relAcc = new ByteArrayOutputStream();
        ByteArrayOutputStream beAcc  = new ByteArrayOutputStream();

        while (!closed.get() && transport.isOpen()) {
            byte[] batch = transport.receive(250, TimeUnit.MILLISECONDS);
            if (batch == null) {
                if (!transport.isOpen()) return;
                continue;
            }
            lastRecvNanos = System.nanoTime();
            rxBytes.addAndGet(batch.length);
            if (batch.length == 0) continue;

            int tid = batch[0] & 0x1F;
            switch (tid) {
                case Frame.ID -> {
                    Frame f = Frame.decode(batch);
                    dispatchNetwork(f.payload(), f.reliable());
                }
                case Fragment.ID -> {
                    Fragment frag = Fragment.decode(batch);
                    ByteArrayOutputStream acc = frag.reliable() ? relAcc : beAcc;
                    if (frag.isFirst()) acc.reset();
                    if (frag.isDrop()) {
                        acc.reset();
                        continue;
                    }
                    acc.write(frag.payload());
                    if (!frag.more()) {
                        byte[] complete = acc.toByteArray();
                        acc.reset();
                        dispatchNetwork(complete, frag.reliable());
                    }
                }
                case KeepAlive.ID -> {}
                case Close.ID -> {
                    return;
                }
                case TransportOam.ID -> TransportOam.decode(batch);
                default -> {}
            }
        }
    }

    private void dispatchNetwork(byte[] payload, boolean reliable) {
        RBuf r = new RBuf(payload);
        while (r.hasMore() && !closed.get()) {
            int netId = r.peekU8() & 0x1F;
            switch (netId) {
                case Push.ID -> {
                    Push push = Push.decode(r);
                    String full = resolveKey(push.keyScope(), push.keySuffix(), push.senderMapping());
                    if (full != null && !full.isEmpty()) {
                        engine.onPush(this, full, push, reliable);
                    }
                }
                case Declare.ID -> {
                    Declare decl = Declare.decode(r);
                    handleUpstreamDeclare(decl);
                }
                case Interest.ID -> {
                    Interest interest = Interest.decode(r);
                    String key = (interest.mode() != Interest.Mode.FINAL && interest.isRestricted())
                            ? resolveKey(interest.keyScope(), interest.keySuffix(), interest.senderMapping())
                            : null;
                    engine.onInterest(this, interest, key);
                }
                case Request.ID -> {
                    Request req = Request.decode(r);
                    String full = resolveKey(req.keyScope(), req.keySuffix(), req.senderMapping());
                    if (full != null && !full.isEmpty()) {
                        engine.onRequest(this, full, req);
                    } else {
                        sendResponseFinal(req.requestId(), ResponseFinal.of(req.requestId()));
                    }
                }
                case Response.ID -> {
                    Response resp = Response.decode(r);
                    String full = resolveKey(resp.keyScope(), resp.keySuffix(), resp.senderMapping());
                    engine.onResponse(this, full == null ? "" : full, resp);
                }
                case ResponseFinal.ID -> {
                    engine.onResponseFinal(this, ResponseFinal.decode(r));
                }
                case NetworkOam.ID -> NetworkOam.decode(r);
                default -> {
                    return;
                }
            }
        }
    }

    private void handleUpstreamDeclare(Declare decl) {
        Declare.Body b = decl.body();
        switch (b.kind()) {
            case DECLARE_KEY_EXPR -> {
                DeclareKeyExpr dk = b.asDeclareKeyExpr();
                String full = resolveKey(dk.keyScope(), dk.keySuffix(), true);
                if (full != null) {
                    remoteKeyMappings.put((int) dk.id(), full);
                }
            }
            case UNDECLARE_KEY_EXPR -> {
                UndeclareKeyExpr uk = b.asUndeclareKeyExpr();
                remoteKeyMappings.remove((int) uk.id());
            }
            case DECLARE_SUBSCRIBER -> {
                DeclareSubscriber ds = b.asDeclareSubscriber();
                String full = resolveKey(ds.keyScope(), ds.keySuffix(), ds.senderMapping());
                if (full != null && !full.isEmpty()) {
                    engine.onDeclare(this, decl, full);
                }
            }
            case DECLARE_QUERYABLE -> {
                DeclareQueryable dq = b.asDeclareQueryable();
                String full = resolveKey(dq.keyScope(), dq.keySuffix(), dq.senderMapping());
                if (full != null && !full.isEmpty()) {
                    // Increment hop distance by +1 so local queryables win BEST_MATCHING ties.
                    DeclareQueryable.QueryableInfo info = dq.queryableInfo();
                    int nextDist = Math.min(0xFFFF, info.distance() + 1);
                    Declare bumped = new Declare(
                            null,
                            List.of(),
                            Declare.Body.of(DeclareQueryable.ofKeyExpr(dq.id(), full, info.complete(), nextDist)));
                    engine.onDeclare(this, bumped, full);
                }
            }
            case DECLARE_TOKEN -> {
                DeclareToken dt = b.asDeclareToken();
                String full = resolveKey(dt.keyScope(), dt.keySuffix(), dt.senderMapping());
                if (full != null && !full.isEmpty()) {
                    engine.onDeclare(this, decl, full);
                }
            }
            case UNDECLARE_SUBSCRIBER, UNDECLARE_QUERYABLE, UNDECLARE_TOKEN -> {
                engine.onDeclare(this, decl, null);
            }
            default -> {}
        }
    }

    private String resolveKey(int scope, String suffix, boolean senderMapping) {
        if (scope == 0) return suffix;
        String prefix = remoteKeyMappings.get(scope);
        if (prefix == null) return null;
        return (suffix == null || suffix.isEmpty()) ? prefix : (prefix + suffix);
    }

    private void sendNetworkMessage(byte[] networkBytes, boolean reliable) {
        Transport t = activeTransport;
        if (t == null || !connected.get() || closed.get()) return;
        synchronized (sendLock) {
            try {
                long sn = nextSn(reliable);
                Frame candidate = new Frame(sn, reliable, List.of(), networkBytes);
                byte[] encoded = candidate.encode();
                if (encoded.length <= negotiatedBatchSize) {
                    sendBatchRaw(t, encoded);
                } else {
                    rewindSn(reliable);
                    for (byte[] frag : Fragment.split(
                            networkBytes, negotiatedBatchSize, reliable, emitPatchFirst, () -> nextSn(reliable))) {
                        sendBatchRaw(t, frag);
                    }
                }
            } catch (TransportException e) {
                t.close();
            }
        }
    }

    private void sendBatchRaw(Transport t, byte[] batch) throws TransportException {
        t.send(batch);
        lastSendNanos = System.nanoTime();
        txBytes.addAndGet(batch.length);
    }

    private long nextSn(boolean reliable) {
        return (reliable ? reliableSn : bestEffortSn).getAndIncrement() & snMask;
    }

    private void rewindSn(boolean reliable) {
        (reliable ? reliableSn : bestEffortSn).decrementAndGet();
    }

    // ---- BridgeDeclarationObserver (local/downstream -> upstream) ------

    @Override
    public void onSubscriberAdded(RoutingEngine.SubscriberRecord rec) {
        if (!connected.get()) return;
        sendDeclare(Declare.ofDeclareSubscriber(
                DeclareSubscriber.ofKeyExpr(rec.routerId(), rec.keyExpr().value())));
    }

    @Override
    public void onSubscriberRemoved(RoutingEngine.SubscriberRecord rec) {
        if (!connected.get()) return;
        sendDeclare(Declare.ofUndeclareSubscriber(UndeclareSubscriber.of(rec.routerId())));
    }

    @Override
    public void onQueryableAdded(RoutingEngine.QueryableRecord rec) {
        if (!connected.get()) return;
        int dist = Math.min(0xFFFF, rec.info().distance() + 1);
        sendDeclare(new Declare(
                null,
                List.of(),
                Declare.Body.of(DeclareQueryable.ofKeyExpr(
                        rec.routerId(), rec.keyExpr().value(), rec.info().complete(), dist))));
    }

    @Override
    public void onQueryableRemoved(RoutingEngine.QueryableRecord rec) {
        if (!connected.get()) return;
        sendDeclare(new Declare(null, List.of(), Declare.Body.of(UndeclareQueryable.of(rec.routerId()))));
    }

    @Override
    public void onTokenAdded(RoutingEngine.TokenRecord rec) {
        if (!connected.get()) return;
        sendDeclare(new Declare(
                null,
                List.of(),
                Declare.Body.of(DeclareToken.ofKeyExpr(rec.routerId(), rec.keyExpr().value()))));
    }

    @Override
    public void onTokenRemoved(RoutingEngine.TokenRecord rec) {
        if (!connected.get()) return;
        sendDeclare(new Declare(null, List.of(), Declare.Body.of(UndeclareToken.of(rec.routerId()))));
    }

    // ---- Face contract -------------------------------------------------

    @Override public long faceId()           { return faceId; }
    @Override public FaceIdentity identity() { return identity; }
    @Override public boolean isOpen()        { return connected.get() && !closed.get(); }
    @Override public boolean isBridge()      { return true; }
    @Override public long rxBytes()          { return rxBytes.get(); }
    @Override public long txBytes()          { return txBytes.get(); }

    @Override
    public void sendPush(String fullKeyExpr, Push push, Qos qos, boolean reliable) {
        Push outbound = new Push(0, fullKeyExpr, false, push.extensions(), push.body());
        sendNetworkMessage(outbound.encode(), reliable);
    }

    @Override
    public void sendDeclare(Declare declare) {
        sendNetworkMessage(declare.encode(), true);
    }

    @Override
    public void sendRequest(long outboundRequestId, String fullKeyExpr, Request request) {
        sendNetworkMessage(request.withRouting(outboundRequestId, fullKeyExpr).encode(), true);
    }

    @Override
    public void sendResponse(long outboundRequestId, String fullKeyExpr, Response response) {
        sendNetworkMessage(response.withRouting(outboundRequestId, fullKeyExpr).encode(), true);
    }

    @Override
    public void sendResponseFinal(long outboundRequestId, ResponseFinal responseFinal) {
        sendNetworkMessage(new ResponseFinal(outboundRequestId, responseFinal.extensions()).encode(), true);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        connected.set(false);
        engine.removeBridgeObserver(this);
        Transport t = activeTransport;
        if (t != null) {
            try { t.send(Close.sessionGeneric().encode()); } catch (Exception ignored) {}
            t.close();
        }
        engine.onFaceClosed(this);
    }
}
