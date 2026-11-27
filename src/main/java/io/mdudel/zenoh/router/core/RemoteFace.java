/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.auth.CookieCodec;
import io.mdudel.zenoh.router.auth.ZenohRsaServerAuthenticator;
import io.mdudel.zenoh.router.session.SessionException;
import io.mdudel.zenoh.router.transport.ServerLink;
import io.mdudel.zenoh.router.wire.CongestionControl;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.Priority;
import io.mdudel.zenoh.router.wire.PushExts;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;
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

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Server-accepted remote Zenoh session {@link Face}.
 *
 * <p>Executes the 4-message server handshake ({@code InitSyn -> InitAck -> OpenSyn -> OpenAck}),
 * maintains per-face {@code DeclareKeyExpr} scope mappings, reassembles inbound
 * {@link Fragment} sequences, splits oversized outbound messages into {@link Fragment}s,
 * batches smaller messages into {@link Frame}s across an 8-priority congestion-controlled
 * queue, and enforces bidirectional {@link KeepAlive} lease liveness.</p>
 */
public final class RemoteFace implements Face {

    private static final Logger LOG = System.getLogger(RemoteFace.class.getName());
    private static final int MAX_REASSEMBLED_MSG_BYTES = 64 * 1024 * 1024;

    /** Configuration parameters shared across accepted remote faces. */
    public record Config(
            ZenohId                     routerZid,
            long                        routerLeaseMs,
            int                         handshakeTimeoutMs,
            int                         maxBatchSize,
            int                         maxQueuePerPriority,
            CookieCodec                 cookieCodec,
            ZenohRsaServerAuthenticator rsaAuthenticator) {}

    private record OutboundItem(byte[] networkBytes, boolean reliable) {}

    private final long             faceId;
    private final ServerLink       link;
    private final Config           config;
    private final RouterDispatcher dispatcher;
    private final ExecutorService  virtualExecutor;

    private final Map<Integer, String> peerDeclaredKeyMappings = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerKeyToId             = new ConcurrentHashMap<>();

    @SuppressWarnings("unchecked")
    private final ArrayDeque<OutboundItem>[] priorityQueues = new ArrayDeque[8];
    private final ReentrantLock queueLock     = new ReentrantLock();
    private final Condition     notEmpty      = queueLock.newCondition();
    private final Condition     spaceAvail    = queueLock.newCondition();

    private final AtomicLong    reliableSn    = new AtomicLong(0);
    private final AtomicLong    bestEffortSn  = new AtomicLong(0);
    private final AtomicLong    rxBytes       = new AtomicLong(0);
    private final AtomicLong    txBytes       = new AtomicLong(0);
    private final AtomicBoolean open          = new AtomicBoolean(false);
    private final AtomicBoolean closed        = new AtomicBoolean(false);
    private final AtomicBoolean notifiedOpen  = new AtomicBoolean(false);

    private volatile FaceIdentity identity;
    private volatile int          negotiatedBatchSize = Init.DEFAULT_BATCH_SIZE;
    private volatile long         snMask              = 0xFFFFFFFFL;
    private volatile boolean      emitPatchFirst      = false;
    private volatile long         peerLeaseMs         = 10_000L;
    private volatile long         ourLeaseMs          = 10_000L;
    private volatile long         lastRecvNanos       = System.nanoTime();
    private volatile long         lastSendNanos       = System.nanoTime();

    public RemoteFace(
            long faceId,
            ServerLink link,
            Config config,
            RouterDispatcher dispatcher,
            ExecutorService virtualExecutor) {
        this.faceId          = faceId;
        this.link            = Objects.requireNonNull(link, "link");
        this.config          = Objects.requireNonNull(config, "config");
        this.dispatcher      = Objects.requireNonNull(dispatcher, "dispatcher");
        this.virtualExecutor = Objects.requireNonNull(virtualExecutor, "virtualExecutor");
        for (int i = 0; i < 8; i++) {
            priorityQueues[i] = new ArrayDeque<>();
        }
    }

    /** Execute handshake and run the reader loop on the calling virtual thread. */
    public void runSession() {
        try {
            if (!performHandshake()) {
                return;
            }
            open.set(true);
            notifiedOpen.set(true);
            dispatcher.onFaceOpened(this);

            virtualExecutor.submit(this::writerLoop);
            virtualExecutor.submit(this::keepAliveAndWatchdogLoop);

            readerLoop();
        } catch (EOFException ignored) {
            // Normal client disconnect.
        } catch (IOException | RuntimeException e) {
            if (!closed.get()) {
                LOG.log(Level.DEBUG, "RemoteFace#" + faceId + " closed on error: " + e.getMessage());
            }
        } finally {
            close();
        }
    }

    private boolean performHandshake() throws IOException {
        link.setReadTimeoutMs(config.handshakeTimeoutMs());

        // 1. Read InitSyn
        byte[] synBytes = link.readBatch();
        rxBytes.addAndGet(synBytes.length);
        Init.InitSyn syn;
        try {
            syn = Init.InitSyn.decode(synBytes);
        } catch (RuntimeException e) {
            sendCloseRaw(Close.REASON_INVALID, false);
            return false;
        }

        if (syn.version() != Init.PROTOCOL_VERSION) {
            sendCloseRaw(Close.REASON_UNSUPPORTED, false);
            return false;
        }
        if (syn.zid().equals(config.routerZid())) {
            sendCloseRaw(Close.REASON_CONNECTION_TO_SELF, true);
            return false;
        }

        int clientSni = syn.sniByteOrMinus1();
        int clientFsn = Init.frameSnResolution(clientSni);
        int clientRid = Init.requestIdResolution(clientSni);
        int negFsn = Math.min(clientFsn, 2); // clamp to <= U32
        int negRid = Math.min(clientRid, 2); // clamp to <= U32
        int negSni = Init.packResolutionByte(negFsn, negRid);

        int clientBatch = syn.batchSizeOrMinus1() > 0 ? syn.batchSizeOrMinus1() : Init.DEFAULT_BATCH_SIZE;
        int negBatch = Math.max(64, Math.min(clientBatch, config.maxBatchSize()));
        boolean emitS = (syn.sniByteOrMinus1() >= 0) || (negBatch < Init.DEFAULT_BATCH_SIZE);

        long peerPatch = extractPatchVersion(syn.extensions());
        long negPatch = Math.min(peerPatch, Init.PATCH_CURRENT);

        List<Extension> ackExts = new ArrayList<>(2);
        byte[] authNonce = new byte[0];
        if (config.rsaAuthenticator() != null) {
            try {
                ZenohRsaServerAuthenticator.InitChallenge ch =
                        config.rsaAuthenticator().verifyInitSynAndCreateChallenge(syn.extensions());
                ackExts.add(ch.initAckAuthExtension());
                authNonce = ch.rawNonce();
            } catch (SessionException se) {
                LOG.log(Level.WARNING, "RSA InitSyn auth rejected from " + link.remoteAddress() + ": " + se.getMessage());
                sendCloseRaw(Close.REASON_INVALID, true);
                return false;
            }
        }
        for (Extension e : syn.extensions()) {
            if (e.id() == 0x01 && e.encoding() == Extension.Encoding.UNIT) {
                // Echo QoS transport capability if peer advertised it.
                ackExts.add(Extension.unit(0x01, e.mandatory()));
            }
        }
        if (negPatch > 0) {
            ackExts.add(Extension.z64(Init.EXT_PATCH, false, negPatch));
        }

        byte[] cookie = config.cookieCodec().seal(new CookieCodec.CookieState(
                syn.zid(),
                syn.whatAmI(),
                negSni,
                negBatch,
                negPatch,
                System.currentTimeMillis(),
                authNonce));

        Init.InitAck ack = new Init.InitAck(
                Init.PROTOCOL_VERSION,
                WhatAmI.ROUTER,
                config.routerZid(),
                emitS ? negSni : -1,
                emitS ? negBatch : -1,
                cookie,
                ackExts);
        writeRaw(ack.encode());

        // 2. Read OpenSyn
        byte[] openBytes = link.readBatch();
        rxBytes.addAndGet(openBytes.length);
        Open.OpenSyn openSyn;
        try {
            openSyn = Open.OpenSyn.decode(openBytes);
        } catch (RuntimeException e) {
            sendCloseRaw(Close.REASON_INVALID, false);
            return false;
        }

        CookieCodec.CookieState cookieState;
        try {
            cookieState = config.cookieCodec().open(
                    openSyn.cookie(),
                    config.handshakeTimeoutMs() * 2L,
                    System.currentTimeMillis());
        } catch (SecurityException se) {
            LOG.log(Level.WARNING, "Cookie verification failed from " + link.remoteAddress() + ": " + se.getMessage());
            sendCloseRaw(Close.REASON_INVALID, false);
            return false;
        }

        List<Extension> openAckExts = new ArrayList<>(1);
        if (config.rsaAuthenticator() != null) {
            try {
                Extension authAck = config.rsaAuthenticator().verifyOpenSynAndCreateAck(
                        openSyn.extensions(), cookieState.authNonce());
                openAckExts.add(authAck);
            } catch (SessionException se) {
                LOG.log(Level.WARNING, "RSA OpenSyn auth rejected from " + link.remoteAddress() + ": " + se.getMessage());
                sendCloseRaw(Close.REASON_INVALID, true);
                return false;
            }
        }

        this.negotiatedBatchSize = cookieState.batchSize();
        this.snMask              = Init.resolutionMask(Init.frameSnResolution(cookieState.sniByte()));
        this.emitPatchFirst      = cookieState.patchVersion() >= 1L;
        this.peerLeaseMs         = Math.max(250L, openSyn.leaseMillis());
        this.ourLeaseMs          = Math.max(250L, config.routerLeaseMs());
        this.identity            = new FaceIdentity(
                faceId,
                cookieState.clientZid(),
                cookieState.whatAmI(),
                link.remoteAddress(),
                link.localLocator(),
                link.peerCertificate().orElse(null),
                false,
                false);

        Open.OpenAck openAck = Open.OpenAck.ofMillis(ourLeaseMs, 0L, openAckExts);
        writeRaw(openAck.encode());

        link.setReadTimeoutMs(0);
        lastRecvNanos = System.nanoTime();
        lastSendNanos = System.nanoTime();
        return true;
    }

    private static long extractPatchVersion(List<Extension> exts) {
        for (Extension e : exts) {
            if (e.id() == Init.EXT_PATCH && e.encoding() == Extension.Encoding.Z64) {
                return e.asZ64();
            }
        }
        return 0L;
    }

    private void readerLoop() throws IOException {
        ByteArrayOutputStream reliableReassembly   = new ByteArrayOutputStream();
        ByteArrayOutputStream bestEffortReassembly = new ByteArrayOutputStream();

        while (!closed.get()) {
            byte[] batch = link.readBatch();
            lastRecvNanos = System.nanoTime();
            rxBytes.addAndGet(batch.length);
            if (batch.length == 0) continue;

            int transportId = batch[0] & 0x1F;
            switch (transportId) {
                case Frame.ID -> {
                    Frame f = Frame.decode(batch);
                    dispatchNetworkPayload(f.payload(), f.reliable());
                }
                case Fragment.ID -> {
                    Fragment frag = Fragment.decode(batch);
                    ByteArrayOutputStream acc = frag.reliable() ? reliableReassembly : bestEffortReassembly;
                    if (frag.isFirst()) {
                        acc.reset();
                    }
                    if (frag.isDrop()) {
                        acc.reset();
                        continue;
                    }
                    if (acc.size() + frag.payload().length > MAX_REASSEMBLED_MSG_BYTES) {
                        acc.reset();
                        throw new IOException("Fragmented message exceeds " + MAX_REASSEMBLED_MSG_BYTES + "B");
                    }
                    acc.write(frag.payload());
                    if (!frag.more()) {
                        byte[] complete = acc.toByteArray();
                        acc.reset();
                        dispatchNetworkPayload(complete, frag.reliable());
                    }
                }
                case KeepAlive.ID -> {
                    // Lease timestamp already refreshed above.
                }
                case Close.ID -> {
                    Close.decode(batch);
                    return;
                }
                case TransportOam.ID -> {
                    TransportOam.decode(batch);
                }
                default -> {
                    LOG.log(Level.DEBUG, "Ignoring transport msg id 0x" + Integer.toHexString(transportId));
                }
            }
        }
    }

    private void dispatchNetworkPayload(byte[] payload, boolean reliable) {
        RBuf r = new RBuf(payload);
        while (r.hasMore() && !closed.get()) {
            int netId = r.peekU8() & 0x1F;
            switch (netId) {
                case Push.ID -> {
                    Push push = Push.decode(r);
                    String fullKey = resolveInboundKey(push.keyScope(), push.keySuffix(), push.senderMapping());
                    if (fullKey != null && !fullKey.isEmpty()) {
                        dispatcher.onPush(this, fullKey, push, reliable);
                    }
                }
                case Declare.ID -> {
                    Declare decl = Declare.decode(r);
                    handleInboundDeclare(decl);
                }
                case Interest.ID -> {
                    Interest interest = Interest.decode(r);
                    String key = null;
                    if (interest.mode() != Interest.Mode.FINAL && interest.isRestricted()) {
                        key = resolveInboundKey(interest.keyScope(), interest.keySuffix(), interest.senderMapping());
                    }
                    dispatcher.onInterest(this, interest, key);
                }
                case Request.ID -> {
                    Request req = Request.decode(r);
                    String fullKey = resolveInboundKey(req.keyScope(), req.keySuffix(), req.senderMapping());
                    if (fullKey != null && !fullKey.isEmpty()) {
                        dispatcher.onRequest(this, fullKey, req);
                    } else {
                        sendResponseFinal(req.requestId(), ResponseFinal.of(req.requestId()));
                    }
                }
                case Response.ID -> {
                    Response resp = Response.decode(r);
                    String fullKey = resolveInboundKey(resp.keyScope(), resp.keySuffix(), resp.senderMapping());
                    dispatcher.onResponse(this, fullKey == null ? "" : fullKey, resp);
                }
                case ResponseFinal.ID -> {
                    ResponseFinal rf = ResponseFinal.decode(r);
                    dispatcher.onResponseFinal(this, rf);
                }
                case NetworkOam.ID -> {
                    NetworkOam.decode(r);
                }
                default -> {
                    LOG.log(Level.DEBUG, "Stopping frame parse on unknown net msg 0x" + Integer.toHexString(netId));
                    return;
                }
            }
        }
    }

    private void handleInboundDeclare(Declare decl) {
        Declare.Body b = decl.body();
        switch (b.kind()) {
            case DECLARE_KEY_EXPR -> {
                DeclareKeyExpr dk = b.asDeclareKeyExpr();
                // DeclareKeyExpr scopes refer to previously declared sender mappings!
                String full = resolveInboundKey(dk.keyScope(), dk.keySuffix(), true);
                if (full != null && !full.isEmpty()) {
                    peerDeclaredKeyMappings.put((int) dk.id(), full);
                    peerKeyToId.put(full, (int) dk.id());
                    dispatcher.onDeclare(this, decl, full);
                }
            }
            case UNDECLARE_KEY_EXPR -> {
                UndeclareKeyExpr uk = b.asUndeclareKeyExpr();
                String removed = peerDeclaredKeyMappings.remove((int) uk.id());
                if (removed != null) {
                    peerKeyToId.remove(removed, (int) uk.id());
                }
                dispatcher.onDeclare(this, decl, removed);
            }
            case DECLARE_SUBSCRIBER -> {
                DeclareSubscriber ds = b.asDeclareSubscriber();
                String full = resolveInboundKey(ds.keyScope(), ds.keySuffix(), ds.senderMapping());
                if (full != null && !full.isEmpty()) {
                    dispatcher.onDeclare(this, decl, full);
                }
            }
            case DECLARE_QUERYABLE -> {
                DeclareQueryable dq = b.asDeclareQueryable();
                String full = resolveInboundKey(dq.keyScope(), dq.keySuffix(), dq.senderMapping());
                if (full != null && !full.isEmpty()) {
                    dispatcher.onDeclare(this, decl, full);
                }
            }
            case DECLARE_TOKEN -> {
                DeclareToken dt = b.asDeclareToken();
                String full = resolveInboundKey(dt.keyScope(), dt.keySuffix(), dt.senderMapping());
                if (full != null && !full.isEmpty()) {
                    dispatcher.onDeclare(this, decl, full);
                }
            }
            default -> dispatcher.onDeclare(this, decl, null);
        }
    }

    private String resolveInboundKey(int scope, String suffix, boolean senderMapping) {
        if (scope == 0) {
            return suffix;
        }
        String prefix = senderMapping ? peerDeclaredKeyMappings.get(scope) : null;
        if (prefix == null) {
            return null;
        }
        if (suffix == null || suffix.isEmpty()) {
            return prefix;
        }
        return prefix + suffix;
    }

    private void writerLoop() {
        List<OutboundItem> batchItems = new ArrayList<>(32);
        while (!closed.get()) {
            batchItems.clear();
            queueLock.lock();
            try {
                while (!closed.get() && isAllQueuesEmpty()) {
                    notEmpty.awaitUninterruptibly();
                }
                if (closed.get()) return;

                OutboundItem first = pollHighestPriority();
                if (first == null) continue;
                batchItems.add(first);
                boolean targetReliable = first.reliable();
                int approxBytes = 8 + first.networkBytes().length;

                if (approxBytes <= negotiatedBatchSize) {
                    while (true) {
                        OutboundItem peek = peekNextMatching(targetReliable);
                        if (peek == null) break;
                        if (approxBytes + peek.networkBytes().length > negotiatedBatchSize) break;
                        pollMatching(targetReliable);
                        batchItems.add(peek);
                        approxBytes += peek.networkBytes().length;
                    }
                }
                spaceAvail.signalAll();
            } finally {
                queueLock.unlock();
            }

            try {
                if (batchItems.size() == 1) {
                    OutboundItem single = batchItems.get(0);
                    Frame candidate = new Frame(nextSn(single.reliable()), single.reliable(), List.of(), single.networkBytes());
                    byte[] encodedFrame = candidate.encode();
                    if (encodedFrame.length <= negotiatedBatchSize) {
                        writeRaw(encodedFrame);
                    } else {
                        // Rewind the unused Frame SN and emit Fragments instead.
                        rewindSn(single.reliable());
                        List<byte[]> frags = Fragment.split(
                                single.networkBytes(),
                                negotiatedBatchSize,
                                single.reliable(),
                                emitPatchFirst,
                                () -> nextSn(single.reliable()));
                        for (byte[] fragBytes : frags) {
                            writeRaw(fragBytes);
                        }
                    }
                } else {
                    WBuf combined = new WBuf(negotiatedBatchSize);
                    boolean rel = batchItems.get(0).reliable();
                    for (OutboundItem item : batchItems) {
                        combined.bytes(item.networkBytes());
                    }
                    Frame frame = new Frame(nextSn(rel), rel, List.of(), combined.toByteArray());
                    byte[] encoded = frame.encode();
                    if (encoded.length <= negotiatedBatchSize) {
                        writeRaw(encoded);
                    } else {
                        // Fallback if SN varint pushed batch over limit: send individually.
                        rewindSn(rel);
                        for (OutboundItem item : batchItems) {
                            sendSingleFallback(item);
                        }
                    }
                }
            } catch (IOException e) {
                close();
                return;
            }
        }
    }

    private void sendSingleFallback(OutboundItem item) throws IOException {
        Frame f = new Frame(nextSn(item.reliable()), item.reliable(), List.of(), item.networkBytes());
        byte[] enc = f.encode();
        if (enc.length <= negotiatedBatchSize) {
            writeRaw(enc);
        } else {
            rewindSn(item.reliable());
            for (byte[] frag : Fragment.split(
                    item.networkBytes(), negotiatedBatchSize, item.reliable(),
                    emitPatchFirst, () -> nextSn(item.reliable()))) {
                writeRaw(frag);
            }
        }
    }

    private void keepAliveAndWatchdogLoop() {
        long kaIntervalMs = Math.max(100L, ourLeaseMs / 4L);
        long checkMs = Math.min(kaIntervalMs, Math.max(100L, peerLeaseMs / 4L));
        while (!closed.get()) {
            try {
                Thread.sleep(checkMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
            if (closed.get()) return;
            long now = System.nanoTime();
            long silenceRecvMs = TimeUnit.NANOSECONDS.toMillis(now - lastRecvNanos);
            if (silenceRecvMs > peerLeaseMs * 2L) {
                // Allow a generous 2x grace window for GC/scheduling jitter before expiring peer.
                LOG.log(Level.DEBUG, "RemoteFace#" + faceId + " lease expired (" + silenceRecvMs + "ms)");
                sendCloseBestEffort(Close.REASON_EXPIRED);
                close();
                return;
            }
            long silenceSendMs = TimeUnit.NANOSECONDS.toMillis(now - lastSendNanos);
            if (silenceSendMs >= kaIntervalMs) {
                try {
                    writeRaw(KeepAlive.EMPTY.encode());
                } catch (IOException e) {
                    close();
                    return;
                }
            }
        }
    }

    private long nextSn(boolean reliable) {
        AtomicLong counter = reliable ? reliableSn : bestEffortSn;
        return counter.getAndIncrement() & snMask;
    }

    private void rewindSn(boolean reliable) {
        AtomicLong counter = reliable ? reliableSn : bestEffortSn;
        counter.decrementAndGet();
    }

    private boolean isAllQueuesEmpty() {
        for (ArrayDeque<OutboundItem> q : priorityQueues) {
            if (!q.isEmpty()) return false;
        }
        return true;
    }

    private OutboundItem pollHighestPriority() {
        for (ArrayDeque<OutboundItem> q : priorityQueues) {
            if (!q.isEmpty()) return q.pollFirst();
        }
        return null;
    }

    private OutboundItem peekNextMatching(boolean reliable) {
        for (ArrayDeque<OutboundItem> q : priorityQueues) {
            if (!q.isEmpty()) {
                OutboundItem head = q.peekFirst();
                return head.reliable() == reliable ? head : null;
            }
        }
        return null;
    }

    private void pollMatching(boolean reliable) {
        for (ArrayDeque<OutboundItem> q : priorityQueues) {
            if (!q.isEmpty() && q.peekFirst().reliable() == reliable) {
                q.pollFirst();
                return;
            }
        }
    }

    private void enqueue(byte[] networkBytes, Priority priority, CongestionControl cc, boolean reliable) {
        if (closed.get() || !open.get()) return;
        int idx = (priority == null ? Priority.DATA : priority).wireValue() & 0x07;
        queueLock.lock();
        try {
            ArrayDeque<OutboundItem> q = priorityQueues[idx];
            if (q.size() >= config.maxQueuePerPriority()) {
                if (cc == CongestionControl.DROP) {
                    return;
                }
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!closed.get() && q.size() >= config.maxQueuePerPriority()) {
                    long rem = deadline - System.nanoTime();
                    if (rem <= 0) return;
                    try {
                        spaceAvail.awaitNanos(rem);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (closed.get()) return;
            }
            q.addLast(new OutboundItem(networkBytes, reliable));
            notEmpty.signal();
        } finally {
            queueLock.unlock();
        }
    }

    private void writeRaw(byte[] batch) throws IOException {
        link.writeBatch(batch);
        lastSendNanos = System.nanoTime();
        txBytes.addAndGet(batch.length);
    }

    private void sendCloseRaw(int reason, boolean sessionScope) {
        try {
            writeRaw(new Close(reason, sessionScope, List.of()).encode());
        } catch (IOException ignored) {}
    }

    private void sendCloseBestEffort(int reason) {
        if (!closed.get()) {
            sendCloseRaw(reason, true);
        }
    }

    @Override
    public long faceId() {
        return faceId;
    }

    @Override
    public FaceIdentity identity() {
        return identity;
    }

    @Override
    public boolean isOpen() {
        return open.get() && !closed.get();
    }

    @Override
    public void sendPush(String fullKeyExpr, Push push, Qos qos, boolean reliable) {
        Qos effectiveQos = qos == null ? PushExts.extractQos(push.extensions()) : qos;
        Integer peerExprId = peerKeyToId.get(fullKeyExpr);
        Push outbound = (peerExprId != null)
                ? new Push(peerExprId, null, false, push.extensions(), push.body())
                : new Push(0, fullKeyExpr, false, push.extensions(), push.body());
        enqueue(outbound.encode(), effectiveQos.priority(), effectiveQos.congestionControl(), reliable);
    }

    @Override
    public void sendDeclare(Declare declare) {
        enqueue(declare.encode(), Priority.CONTROL, CongestionControl.BLOCK, true);
    }

    @Override
    public void sendRequest(long outboundRequestId, String fullKeyExpr, Request request) {
        Qos q = request.qos();
        Request outbound = request.withRouting(outboundRequestId, fullKeyExpr);
        enqueue(outbound.encode(), q.priority(), q.congestionControl(), true);
    }

    @Override
    public void sendResponse(long outboundRequestId, String fullKeyExpr, Response response) {
        Qos q = response.qos();
        Response outbound = response.withRouting(outboundRequestId, fullKeyExpr);
        enqueue(outbound.encode(), q.priority(), q.congestionControl(), true);
    }

    @Override
    public void sendResponseFinal(long outboundRequestId, ResponseFinal responseFinal) {
        Qos q = responseFinal.qos();
        ResponseFinal outbound = new ResponseFinal(outboundRequestId, responseFinal.extensions());
        enqueue(outbound.encode(), q.priority(), q.congestionControl(), true);
    }

    @Override public long rxBytes() { return rxBytes.get(); }
    @Override public long txBytes() { return txBytes.get(); }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        open.set(false);
        queueLock.lock();
        try {
            notEmpty.signalAll();
            spaceAvail.signalAll();
        } finally {
            queueLock.unlock();
        }
        link.close();
        if (notifiedOpen.get()) {
            dispatcher.onFaceClosed(this);
        }
    }
}
