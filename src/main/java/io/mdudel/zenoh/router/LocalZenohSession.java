/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.core.Face;
import io.mdudel.zenoh.router.core.FaceIdentity;
import io.mdudel.zenoh.router.core.RouterDispatcher;
import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.QueryTarget;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.DeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.DeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.DeclareToken;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Interest;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Put;
import io.mdudel.zenoh.router.wire.messages.Query;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;
import io.mdudel.zenoh.router.wire.messages.UndeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.UndeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.UndeclareToken;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Zero-socket, in-JVM Zenoh session attached directly to an embedded {@link ZenohRouter}.
 *
 * <p>Provides Java applications full Zenoh participation (Pub/Sub, Delete,
 * Query/Queryable request-reply, Topic/Entity Interest discovery, and Liveliness
 * tokens) without opening loopback sockets or serializing transport frames.</p>
 */
public final class LocalZenohSession implements AutoCloseable {

    /** Pull-style blocking subscription handle. */
    public static final class BlockingSubscription implements AutoCloseable {
        private final LinkedBlockingQueue<RouterSample> queue = new LinkedBlockingQueue<>(4096);
        private final AutoCloseable                     registration;

        BlockingSubscription(AutoCloseable registration) {
            this.registration = registration;
        }

        void offer(RouterSample sample) {
            queue.offer(sample);
        }

        /** Poll for the next sample up to {@code timeout}, returning {@code null} on timeout. */
        public RouterSample receive(long timeout, TimeUnit unit) throws InterruptedException {
            return queue.poll(timeout, unit);
        }

        @Override
        public void close() throws Exception {
            registration.close();
        }
    }

    private record LocalSub(long id, KeyExpr keyExpr, Consumer<RouterSample> callback) {}
    private record LocalQbl(long id, KeyExpr keyExpr, Consumer<ReceivedQuery> handler) {}
    private record PendingGet(Consumer<QueryReply> onReply, CompletableFuture<Void> done) {}

    private static final class LocalInterestListener {
        final Consumer<Declare> onDeclare;
        final CompletableFuture<Void> currentDone = new CompletableFuture<>();

        LocalInterestListener(Consumer<Declare> onDeclare) {
            this.onDeclare = onDeclare;
        }
    }

    private final RouterDispatcher dispatcher;
    private final ExecutorService  virtualExecutor;
    private final LocalFace        face;

    private final AtomicLong    entitySeq  = new AtomicLong(1);
    private final AtomicLong    requestSeq = new AtomicLong(1);
    private final AtomicLong    interestSeq = new AtomicLong(1);
    private final AtomicBoolean closed     = new AtomicBoolean(false);

    private final List<LocalSub>                       subs       = new CopyOnWriteArrayList<>();
    private final List<LocalQbl>                       qbls       = new CopyOnWriteArrayList<>();
    private final Map<Long, PendingGet>                pendingGets = new ConcurrentHashMap<>();
    private final Map<Long, LocalInterestListener>     interests  = new ConcurrentHashMap<>();

    LocalZenohSession(long faceId, RouterDispatcher dispatcher, ExecutorService virtualExecutor) {
        this.dispatcher      = Objects.requireNonNull(dispatcher, "dispatcher");
        this.virtualExecutor = Objects.requireNonNull(virtualExecutor, "virtualExecutor");
        this.face            = new LocalFace(faceId, ZenohId.random());
        dispatcher.onFaceOpened(this.face);
    }

    public ZenohId zid() {
        return face.identity().zid();
    }

    public boolean isOpen() {
        return !closed.get();
    }

    // ---- Publish & Delete ----------------------------------------------

    public void publish(String keyExpr, byte[] payload) {
        publish(keyExpr, payload, Encoding.EMPTY, Qos.DEFAULT);
    }

    public void publish(String keyExpr, byte[] payload, Encoding encoding, Qos qos) {
        ensureOpen();
        Put put = new Put(null, encoding == null ? Encoding.EMPTY : encoding, List.of(), payload);
        Push push = Push.ofPut(keyExpr, put, qos, null, 0L, null);
        boolean reliable = true;
        dispatcher.onPush(face, keyExpr, push, reliable);
    }

    public void publishString(String keyExpr, String utf8Payload) {
        publish(keyExpr,
                utf8Payload == null ? new byte[0] : utf8Payload.getBytes(StandardCharsets.UTF_8),
                Encoding.of(Encoding.ID_ZENOH_STRING),
                Qos.DEFAULT);
    }

    public void publishJson(String keyExpr, String jsonPayload) {
        publish(keyExpr,
                jsonPayload == null ? new byte[0] : jsonPayload.getBytes(StandardCharsets.UTF_8),
                Encoding.of(Encoding.ID_APPLICATION_JSON),
                Qos.DEFAULT);
    }

    public void delete(String keyExpr) {
        ensureOpen();
        Push push = Push.ofDel(keyExpr, Del.EMPTY);
        dispatcher.onPush(face, keyExpr, push, true);
    }

    // ---- Subscribe -----------------------------------------------------

    public AutoCloseable subscribe(String keyExpr, Consumer<RouterSample> callback) {
        ensureOpen();
        Objects.requireNonNull(callback, "callback");
        KeyExpr ke = KeyExpr.of(keyExpr);
        long id = entitySeq.getAndIncrement();
        LocalSub sub = new LocalSub(id, ke, callback);
        subs.add(sub);
        Declare decl = Declare.ofDeclareSubscriber(DeclareSubscriber.ofKeyExpr(id, keyExpr));
        dispatcher.onDeclare(face, decl, keyExpr);

        AtomicBoolean subClosed = new AtomicBoolean(false);
        return () -> {
            if (subClosed.compareAndSet(false, true)) {
                subs.remove(sub);
                if (!closed.get()) {
                    dispatcher.onDeclare(face, Declare.ofUndeclareSubscriber(UndeclareSubscriber.of(id)), null);
                }
            }
        };
    }

    public BlockingSubscription subscribe(String keyExpr) {
        BlockingSubscription[] holder = new BlockingSubscription[1];
        AutoCloseable reg = subscribe(keyExpr, sample -> {
            BlockingSubscription bs = holder[0];
            if (bs != null) bs.offer(sample);
        });
        BlockingSubscription bs = new BlockingSubscription(reg);
        holder[0] = bs;
        return bs;
    }

    // ---- Queryables & get() --------------------------------------------

    public AutoCloseable declareQueryable(String keyExpr, Consumer<ReceivedQuery> handler) {
        return declareQueryable(keyExpr, false, 0, handler);
    }

    public AutoCloseable declareQueryable(
            String keyExpr, boolean complete, int distance, Consumer<ReceivedQuery> handler) {
        ensureOpen();
        Objects.requireNonNull(handler, "handler");
        KeyExpr ke = KeyExpr.of(keyExpr);
        long id = entitySeq.getAndIncrement();
        LocalQbl qbl = new LocalQbl(id, ke, handler);
        qbls.add(qbl);

        Declare decl = new Declare(
                null,
                List.of(),
                Declare.Body.of(DeclareQueryable.ofKeyExpr(id, keyExpr, complete, distance)));
        dispatcher.onDeclare(face, decl, keyExpr);

        AtomicBoolean qblClosed = new AtomicBoolean(false);
        return () -> {
            if (qblClosed.compareAndSet(false, true)) {
                qbls.remove(qbl);
                if (!closed.get()) {
                    dispatcher.onDeclare(face,
                            new Declare(null, List.of(), Declare.Body.of(UndeclareQueryable.of(id))),
                            null);
                }
            }
        };
    }

    /**
     * Issue a synchronous Zenoh {@code get} query using a selector string such as
     * {@code "demo/service"} or {@code "demo/service?arg=1"} and collect all replies.
     */
    public List<QueryReply> get(String selector, Duration timeout) {
        String keyExpr = selector;
        String params = "";
        int qmark = selector.indexOf('?');
        if (qmark >= 0) {
            keyExpr = selector.substring(0, qmark);
            params = selector.substring(qmark + 1);
        }
        return get(keyExpr, params, QueryTarget.DEFAULT, timeout);
    }

    public List<QueryReply> get(String keyExpr, String parameters, QueryTarget target, Duration timeout) {
        List<QueryReply> replies = Collections.synchronizedList(new ArrayList<>());
        CompletableFuture<Void> done = getAsync(keyExpr, parameters, target, timeout, replies::add);
        long waitMs = timeout == null ? 10_000L : Math.max(50L, timeout.toMillis() + 500L);
        try {
            done.get(waitMs, TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
            // Return replies collected prior to timeout/interruption.
        }
        return List.copyOf(replies);
    }

    public CompletableFuture<Void> getAsync(
            String keyExpr,
            String parameters,
            QueryTarget target,
            Duration timeout,
            Consumer<QueryReply> onReply) {
        ensureOpen();
        Objects.requireNonNull(onReply, "onReply");
        long rid = requestSeq.getAndIncrement() & 0x7FFFFFFFL;
        long timeoutMs = timeout == null ? 10_000L : Math.max(10L, timeout.toMillis());
        CompletableFuture<Void> done = new CompletableFuture<>();
        pendingGets.put(rid, new PendingGet(onReply, done));

        Request req = Request.ofQuery(
                rid,
                keyExpr,
                Query.ofParameters(parameters == null ? "" : parameters),
                target == null ? QueryTarget.DEFAULT : target,
                timeoutMs);
        dispatcher.onRequest(face, keyExpr, req);
        return done;
    }

    // ---- Liveliness & Discovery ----------------------------------------

    public AutoCloseable declareLivelinessToken(String keyExpr) {
        ensureOpen();
        KeyExpr.of(keyExpr);
        long id = entitySeq.getAndIncrement();
        Declare decl = new Declare(null, List.of(), Declare.Body.of(DeclareToken.ofKeyExpr(id, keyExpr)));
        dispatcher.onDeclare(face, decl, keyExpr);

        AtomicBoolean tokenClosed = new AtomicBoolean(false);
        return () -> {
            if (tokenClosed.compareAndSet(false, true) && !closed.get()) {
                dispatcher.onDeclare(face,
                        new Declare(null, List.of(), Declare.Body.of(UndeclareToken.of(id))),
                        null);
            }
        };
    }

    /**
     * Subscribe to liveliness token events matching {@code keyExpr}.
     *
     * @param keyExpr  key expression filter (e.g. {@code "nodes/**"})
     * @param history  {@code true} to replay currently alive tokens immediately
     * @param listener callback receiving {@link LivelinessEvent.Kind#ALIVE} and {@link LivelinessEvent.Kind#EXPIRED}
     * @return handle that cancels the liveliness subscription when closed
     */
    public AutoCloseable livelinessSubscribe(
            String keyExpr, boolean history, Consumer<LivelinessEvent> listener) {
        ensureOpen();
        Objects.requireNonNull(listener, "listener");
        long iid = interestSeq.getAndIncrement();
        Map<Long, String> tokenIdToKey = new ConcurrentHashMap<>();

        LocalInterestListener lil = new LocalInterestListener(decl -> {
            Declare.Body b = decl.body();
            if (b.kind() == Declare.Body.BodyKind.DECLARE_TOKEN) {
                DeclareToken dt = b.asDeclareToken();
                if (dt.keySuffix() != null) {
                    tokenIdToKey.put(dt.id(), dt.keySuffix());
                    listener.accept(new LivelinessEvent(LivelinessEvent.Kind.ALIVE, dt.keySuffix()));
                }
            } else if (b.kind() == Declare.Body.BodyKind.UNDECLARE_TOKEN) {
                UndeclareToken ut = b.asUndeclareToken();
                String expiredKey = tokenIdToKey.remove(ut.id());
                if (expiredKey != null) {
                    listener.accept(new LivelinessEvent(LivelinessEvent.Kind.EXPIRED, expiredKey));
                }
            }
        });
        interests.put(iid, lil);

        Interest.Mode mode = history ? Interest.Mode.CURRENT_FUTURE : Interest.Mode.FUTURE;
        Interest interest = new Interest(iid, mode, Interest.OPT_TOKENS, 0, keyExpr, List.of());
        dispatcher.onInterest(face, interest, keyExpr);

        AtomicBoolean subClosed = new AtomicBoolean(false);
        return () -> {
            if (subClosed.compareAndSet(false, true)) {
                interests.remove(iid);
                if (!closed.get()) {
                    dispatcher.onInterest(face, Interest.finalOf(iid), null);
                }
            }
        };
    }

    public List<String> discoverSubscribers(String keyExpr, Duration timeout) {
        return discoverOneShot(keyExpr, Interest.OPT_SUBSCRIBERS, timeout);
    }

    public List<String> discoverQueryables(String keyExpr, Duration timeout) {
        return discoverOneShot(keyExpr, Interest.OPT_QUERYABLES, timeout);
    }

    public List<String> discoverTokens(String keyExpr, Duration timeout) {
        return discoverOneShot(keyExpr, Interest.OPT_TOKENS, timeout);
    }

    private List<String> discoverOneShot(String keyExpr, int optionBit, Duration timeout) {
        ensureOpen();
        long iid = interestSeq.getAndIncrement();
        List<String> keys = Collections.synchronizedList(new ArrayList<>());
        LocalInterestListener lil = new LocalInterestListener(decl -> {
            switch (decl.body().kind()) {
                case DECLARE_SUBSCRIBER -> {
                    String k = decl.body().asDeclareSubscriber().keySuffix();
                    if (k != null && !keys.contains(k)) keys.add(k);
                }
                case DECLARE_QUERYABLE -> {
                    String k = decl.body().asDeclareQueryable().keySuffix();
                    if (k != null && !keys.contains(k)) keys.add(k);
                }
                case DECLARE_TOKEN -> {
                    String k = decl.body().asDeclareToken().keySuffix();
                    if (k != null && !keys.contains(k)) keys.add(k);
                }
                default -> {}
            }
        });
        interests.put(iid, lil);
        Interest interest = new Interest(iid, Interest.Mode.CURRENT, optionBit, 0, keyExpr, List.of());
        dispatcher.onInterest(face, interest, keyExpr);
        try {
            lil.currentDone.get(timeout == null ? 5_000L : Math.max(50L, timeout.toMillis()), TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
        } finally {
            interests.remove(iid);
        }
        return List.copyOf(keys);
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("LocalZenohSession is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        subs.clear();
        qbls.clear();
        for (PendingGet pg : pendingGets.values()) {
            pg.done().complete(null);
        }
        pendingGets.clear();
        interests.clear();
        dispatcher.onFaceClosed(face);
    }

    // ---- Internal in-JVM Face implementation ---------------------------

    private final class LocalFace implements Face {
        private final long         faceId;
        private final FaceIdentity identity;

        LocalFace(long faceId, ZenohId zid) {
            this.faceId = faceId;
            this.identity = new FaceIdentity(
                    faceId, zid, WhatAmI.CLIENT, "in-jvm", "local://in-jvm", null, true, false);
        }

        @Override public long faceId()           { return faceId; }
        @Override public FaceIdentity identity() { return identity; }
        @Override public boolean isOpen()        { return !closed.get(); }
        @Override public long rxBytes()          { return 0L; }
        @Override public long txBytes()          { return 0L; }

        @Override
        public void sendPush(String fullKeyExpr, Push push, Qos qos, boolean reliable) {
            if (closed.get()) return;
            RouterSample sample = RouterSample.fromPush(fullKeyExpr, push);
            KeyExpr pubKe = KeyExpr.of(fullKeyExpr);
            for (LocalSub sub : subs) {
                if (sub.keyExpr().intersects(pubKe)) {
                    virtualExecutor.submit(() -> sub.callback().accept(sample));
                }
            }
        }

        @Override
        public void sendDeclare(Declare declare) {
            if (closed.get()) return;
            Long iid = declare.interestId();
            if (iid == null) return;
            LocalInterestListener lil = interests.get(iid);
            if (lil == null) return;
            if (declare.body().kind() == Declare.Body.BodyKind.DECLARE_FINAL) {
                lil.currentDone.complete(null);
            } else {
                lil.onDeclare.accept(declare);
            }
        }

        @Override
        public void sendRequest(long outboundRequestId, String fullKeyExpr, Request request) {
            if (closed.get()) return;
            KeyExpr reqKe = KeyExpr.of(fullKeyExpr);
            List<LocalQbl> matching = new ArrayList<>();
            for (LocalQbl q : qbls) {
                if (q.keyExpr().intersects(reqKe)) {
                    matching.add(q);
                }
            }
            if (matching.isEmpty()) {
                dispatcher.onResponseFinal(this, ResponseFinal.of(outboundRequestId));
                return;
            }
            virtualExecutor.submit(() -> {
                ReceivedQuery rq = new ReceivedQuery(this, dispatcher, outboundRequestId, fullKeyExpr, request);
                try {
                    for (LocalQbl q : matching) {
                        q.handler().accept(rq);
                    }
                } catch (RuntimeException e) {
                    if (!rq.isDeferred()) {
                        try { rq.replyError("Queryable threw exception: " + e.getMessage()); }
                        catch (RuntimeException ignored) {}
                    }
                } finally {
                    if (!rq.isDeferred()) {
                        rq.close();
                    }
                }
            });
        }

        @Override
        public void sendResponse(long outboundRequestId, String fullKeyExpr, Response response) {
            PendingGet pg = pendingGets.get(outboundRequestId);
            if (pg != null) {
                pg.onReply().accept(QueryReply.fromResponse(fullKeyExpr, response));
            }
        }

        @Override
        public void sendResponseFinal(long outboundRequestId, ResponseFinal responseFinal) {
            PendingGet pg = pendingGets.remove(outboundRequestId);
            if (pg != null) {
                pg.done().complete(null);
            }
        }

        @Override
        public void close() {
            LocalZenohSession.this.close();
        }
    }
}
