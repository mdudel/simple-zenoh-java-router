/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.PushExts;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.TimestampStack;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.DeclareFinal;
import io.mdudel.zenoh.router.wire.messages.DeclareKeyExpr;
import io.mdudel.zenoh.router.wire.messages.DeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.DeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.DeclareToken;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Interest;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Put;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;
import io.mdudel.zenoh.router.wire.messages.UndeclareQueryable;
import io.mdudel.zenoh.router.wire.messages.UndeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.UndeclareToken;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Core Zenoh "Broker Hat" routing engine implementing {@link RouterDispatcher}.
 *
 * <p>Manages active {@link Face}s, routes {@link Push} ({@link Put} and {@link Del})
 * messages via an intersection route cache, tracks {@code Subscriber},
 * {@code Queryable}, and {@code Token} declarations, answers {@link Interest}
 * current/future discovery subscriptions, enforces {@link RouterAcl}, feeds
 * {@link InMemoryStorage}, serves {@link AdminSpace}, and notifies outbound
 * {@code UpstreamBridge} listeners of local/downstream declaration deltas.</p>
 */
public final class RoutingEngine implements RouterDispatcher {

    public record ScopedEntityKey(long faceId, long peerEntityId) {}

    public record SubscriberRecord(long routerId, Face face, long peerId, KeyExpr keyExpr) {}

    public record QueryableRecord(
            long routerId,
            Face face,
            long peerId,
            KeyExpr keyExpr,
            DeclareQueryable.QueryableInfo info) {}

    public record TokenRecord(long routerId, Face face, long peerId, KeyExpr keyExpr) {}

    public record MetricsSnapshot(
            long routedPuts,
            long routedDeletes,
            long routedQueries,
            long aclDenials) {}

    /** Listener hook notified when non-bridge declarations change so upstream bridges can propagate them. */
    public interface BridgeDeclarationObserver {
        void onSubscriberAdded(SubscriberRecord rec);
        void onSubscriberRemoved(SubscriberRecord rec);
        void onQueryableAdded(QueryableRecord rec);
        void onQueryableRemoved(QueryableRecord rec);
        void onTokenAdded(TokenRecord rec);
        void onTokenRemoved(TokenRecord rec);
    }

    private record InterestKey(long faceId, long interestId) {}

    private static final class InterestRecord {
        final Face      face;
        final long      interestId;
        final int       options;
        final KeyExpr   filterOrNull;
        final Set<Long> deliveredRouterIds = ConcurrentHashMap.newKeySet();

        InterestRecord(Face face, long interestId, int options, KeyExpr filterOrNull) {
            this.face         = face;
            this.interestId   = interestId;
            this.options      = options;
            this.filterOrNull = filterOrNull;
        }

        boolean matchesKey(KeyExpr candidate) {
            return filterOrNull == null || filterOrNull.intersects(candidate);
        }
    }

    private final ZenohId          routerZid;
    private final boolean          timestamping;
    private final HlcClock         hlc;
    private final RouterAcl        acl;
    private final InMemoryStorage  storage;
    private final AdminSpace       adminSpace;
    private final QueryMultiplexer queryMultiplexer;

    private final AtomicLong nextRouterEntityId = new AtomicLong(1);
    private final AtomicLong routedPuts         = new AtomicLong(0);
    private final AtomicLong routedDeletes      = new AtomicLong(0);
    private final AtomicLong routedQueries      = new AtomicLong(0);
    private final AtomicLong aclDenials         = new AtomicLong(0);

    private final ConcurrentHashMap<Long, Face>                         faces          = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ScopedEntityKey, SubscriberRecord>  subscribers    = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ScopedEntityKey, QueryableRecord>   queryables     = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ScopedEntityKey, TokenRecord>       tokens         = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<InterestKey, InterestRecord>        interests      = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, List<Face>>                 pubRouteCache  = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<BridgeDeclarationObserver>       bridgeObservers = new CopyOnWriteArrayList<>();

    public RoutingEngine(
            ZenohId routerZid,
            boolean timestamping,
            RouterAcl acl,
            InMemoryStorage storage,
            AdminSpace adminSpace,
            ScheduledExecutorService scheduler,
            long defaultQueryTimeoutMs) {
        this.routerZid        = Objects.requireNonNull(routerZid, "routerZid");
        this.timestamping     = timestamping;
        this.hlc              = new HlcClock(routerZid);
        this.acl              = acl == null ? RouterAcl.allowAll() : acl;
        this.storage          = storage;
        this.adminSpace       = adminSpace;
        this.queryMultiplexer = new QueryMultiplexer(scheduler, defaultQueryTimeoutMs);
    }

    public void addBridgeObserver(BridgeDeclarationObserver observer) {
        if (observer != null) {
            bridgeObservers.add(observer);
        }
    }

    public void removeBridgeObserver(BridgeDeclarationObserver observer) {
        bridgeObservers.remove(observer);
    }

    public Collection<Face> activeFaces() {
        return List.copyOf(faces.values());
    }

    public List<SubscriberRecord> nonBridgeSubscribers() {
        List<SubscriberRecord> out = new ArrayList<>();
        for (SubscriberRecord s : subscribers.values()) {
            if (!s.face().isBridge()) out.add(s);
        }
        return out;
    }

    public List<QueryableRecord> nonBridgeQueryables() {
        List<QueryableRecord> out = new ArrayList<>();
        for (QueryableRecord q : queryables.values()) {
            if (!q.face().isBridge()) out.add(q);
        }
        return out;
    }

    public List<TokenRecord> nonBridgeTokens() {
        List<TokenRecord> out = new ArrayList<>();
        for (TokenRecord t : tokens.values()) {
            if (!t.face().isBridge()) out.add(t);
        }
        return out;
    }

    public MetricsSnapshot metricsSnapshot() {
        return new MetricsSnapshot(
                routedPuts.get(),
                routedDeletes.get(),
                routedQueries.get(),
                aclDenials.get());
    }

    @Override
    public void onFaceOpened(Face face) {
        faces.put(face.faceId(), face);
    }

    @Override
    public void onFaceClosed(Face face) {
        long fid = face.faceId();
        faces.remove(fid);

        // Clean up active interests owned by the closed face.
        interests.keySet().removeIf(k -> k.faceId() == fid);

        // Clean up subscribers owned by the closed face.
        boolean removedAnySub = false;
        for (var entry : subscribers.entrySet()) {
            if (entry.getKey().faceId() == fid) {
                SubscriberRecord removed = subscribers.remove(entry.getKey());
                if (removed != null) {
                    removedAnySub = true;
                    notifyInterestsSubscriberRemoved(removed);
                    if (!face.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onSubscriberRemoved(removed);
                    }
                }
            }
        }
        if (removedAnySub) {
            pubRouteCache.clear();
        }

        // Clean up queryables owned by the closed face.
        for (var entry : queryables.entrySet()) {
            if (entry.getKey().faceId() == fid) {
                QueryableRecord removed = queryables.remove(entry.getKey());
                if (removed != null) {
                    notifyInterestsQueryableRemoved(removed);
                    if (!face.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onQueryableRemoved(removed);
                    }
                }
            }
        }

        // Clean up liveliness tokens owned by the closed face (auto-expire on disconnect!).
        for (var entry : tokens.entrySet()) {
            if (entry.getKey().faceId() == fid) {
                TokenRecord removed = tokens.remove(entry.getKey());
                if (removed != null) {
                    notifyInterestsTokenRemoved(removed);
                    if (!face.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onTokenRemoved(removed);
                    }
                }
            }
        }

        queryMultiplexer.onFaceClosed(face);
    }

    @Override
    public void onPush(Face ingressFace, String fullKeyExpr, Push push, boolean reliable) {
        boolean isPut = push.isPut();
        RouterAcl.Action action = isPut ? RouterAcl.Action.PUBLISH : RouterAcl.Action.DELETE;
        if (!checkAcl(ingressFace, action, fullKeyExpr)) {
            return;
        }

        Push effectivePush = enrichPushIfConfigured(push, isPut);
        if (isPut) {
            routedPuts.incrementAndGet();
            if (storage != null) {
                storage.onPut(fullKeyExpr, effectivePush.decodePut());
            }
        } else if (push.isDel()) {
            routedDeletes.incrementAndGet();
            if (storage != null) {
                storage.onDel(fullKeyExpr, effectivePush.decodeDel());
            }
        }

        Qos qos = PushExts.extractQos(effectivePush.extensions());
        List<Face> matchedFaces = pubRouteCache.computeIfAbsent(fullKeyExpr, this::computeMatchingSubscriberFaces);
        for (Face target : matchedFaces) {
            if (!target.isOpen()) continue;
            // Remote and bridge faces never receive their own publications back; LocalFace allows intra-JVM subscribers.
            if (target.faceId() == ingressFace.faceId() && !target.isLocal()) continue;
            // Do not bounce a publication received from one upstream bridge directly back to another bridge unless distinct.
            target.sendPush(fullKeyExpr, effectivePush, qos, reliable);
        }
    }

    private Push enrichPushIfConfigured(Push push, boolean isPut) {
        Timestamp netTs = PushExts.extractTimestamp(push.extensions());
        if (netTs != null) {
            hlc.observe(netTs);
        }
        TimestampStack stack = PushExts.extractTimestampStack(push.extensions());
        boolean needStackHop = stack != null
                && stack.isRouteEnabled()
                && stack.records().size() < TimestampStack.MAX_STACK_SIZE;

        byte[] newBody = push.body();
        if (timestamping) {
            if (isPut) {
                Put put = push.decodePut();
                if (put.timestamp() != null) {
                    hlc.observe(put.timestamp());
                } else {
                    Put stamped = new Put(hlc.now(), put.encoding(), put.extensions(), put.payload());
                    newBody = stamped.encode();
                }
            } else if (push.isDel()) {
                Del del = push.decodeDel();
                if (del.timestamp() != null) {
                    hlc.observe(del.timestamp());
                } else {
                    Del stamped = new Del(hlc.now(), del.extensions());
                    newBody = stamped.encode();
                }
            }
        }

        List<Extension> exts = push.extensions();
        if (needStackHop) {
            Timestamp hopTs = hlc.now();
            List<TimestampStack.Interception> records = new ArrayList<>(stack.records().size() + 1);
            records.addAll(stack.records());
            records.add(TimestampStack.Interception.ofUhlc(TimestampStack.POINT_ROUTE, hopTs));
            TimestampStack updatedStack = new TimestampStack(stack.confFlags(), records);
            Qos q = PushExts.extractQos(exts);
            long nodeId = PushExts.extractNodeId(exts);
            exts = PushExts.buildPushExtensions(q, netTs, nodeId, updatedStack);
        }

        if (newBody == push.body() && exts == push.extensions()) {
            return push;
        }
        return new Push(push.keyScope(), push.keySuffix(), push.senderMapping(), exts, newBody);
    }

    private List<Face> computeMatchingSubscriberFaces(String publishedKey) {
        KeyExpr pubKe = KeyExpr.of(publishedKey);
        List<Face> targets = new ArrayList<>();
        for (SubscriberRecord sub : subscribers.values()) {
            if (sub.face().isOpen() && sub.keyExpr().intersects(pubKe)) {
                if (!targets.contains(sub.face())) {
                    targets.add(sub.face());
                }
            }
        }
        return List.copyOf(targets);
    }

    @Override
    public void onDeclare(Face ingressFace, Declare declare, String resolvedKeyExprOrNull) {
        Declare.Body b = declare.body();
        switch (b.kind()) {
            case DECLARE_SUBSCRIBER -> {
                if (resolvedKeyExprOrNull == null || resolvedKeyExprOrNull.isEmpty()) return;
                if (!checkAcl(ingressFace, RouterAcl.Action.SUBSCRIBE, resolvedKeyExprOrNull)) return;
                DeclareSubscriber ds = b.asDeclareSubscriber();
                KeyExpr ke = KeyExpr.of(resolvedKeyExprOrNull);
                ScopedEntityKey key = new ScopedEntityKey(ingressFace.faceId(), ds.id());
                SubscriberRecord rec = new SubscriberRecord(
                        nextRouterEntityId.getAndIncrement(), ingressFace, ds.id(), ke);
                SubscriberRecord prev = subscribers.put(key, rec);
                if (prev != null) {
                    notifyInterestsSubscriberRemoved(prev);
                }
                pubRouteCache.clear();
                notifyInterestsSubscriberAdded(rec);
                if (!ingressFace.isBridge()) {
                    for (BridgeDeclarationObserver obs : bridgeObservers) obs.onSubscriberAdded(rec);
                }
            }
            case UNDECLARE_SUBSCRIBER -> {
                UndeclareSubscriber us = b.asUndeclareSubscriber();
                SubscriberRecord removed = subscribers.remove(new ScopedEntityKey(ingressFace.faceId(), us.id()));
                if (removed != null) {
                    pubRouteCache.clear();
                    notifyInterestsSubscriberRemoved(removed);
                    if (!ingressFace.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onSubscriberRemoved(removed);
                    }
                }
            }
            case DECLARE_QUERYABLE -> {
                if (resolvedKeyExprOrNull == null || resolvedKeyExprOrNull.isEmpty()) return;
                if (!checkAcl(ingressFace, RouterAcl.Action.DECLARE_QUERYABLE, resolvedKeyExprOrNull)) return;
                DeclareQueryable dq = b.asDeclareQueryable();
                KeyExpr ke = KeyExpr.of(resolvedKeyExprOrNull);
                ScopedEntityKey key = new ScopedEntityKey(ingressFace.faceId(), dq.id());
                QueryableRecord rec = new QueryableRecord(
                        nextRouterEntityId.getAndIncrement(), ingressFace, dq.id(), ke, dq.queryableInfo());
                QueryableRecord prev = queryables.put(key, rec);
                if (prev != null) {
                    notifyInterestsQueryableRemoved(prev);
                }
                notifyInterestsQueryableAdded(rec);
                if (!ingressFace.isBridge()) {
                    for (BridgeDeclarationObserver obs : bridgeObservers) obs.onQueryableAdded(rec);
                }
            }
            case UNDECLARE_QUERYABLE -> {
                UndeclareQueryable uq = b.asUndeclareQueryable();
                QueryableRecord removed = queryables.remove(new ScopedEntityKey(ingressFace.faceId(), uq.id()));
                if (removed != null) {
                    notifyInterestsQueryableRemoved(removed);
                    if (!ingressFace.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onQueryableRemoved(removed);
                    }
                }
            }
            case DECLARE_TOKEN -> {
                if (resolvedKeyExprOrNull == null || resolvedKeyExprOrNull.isEmpty()) return;
                if (!checkAcl(ingressFace, RouterAcl.Action.DECLARE_TOKEN, resolvedKeyExprOrNull)) return;
                DeclareToken dt = b.asDeclareToken();
                KeyExpr ke = KeyExpr.of(resolvedKeyExprOrNull);
                ScopedEntityKey key = new ScopedEntityKey(ingressFace.faceId(), dt.id());
                TokenRecord rec = new TokenRecord(
                        nextRouterEntityId.getAndIncrement(), ingressFace, dt.id(), ke);
                TokenRecord prev = tokens.put(key, rec);
                if (prev != null) {
                    notifyInterestsTokenRemoved(prev);
                }
                notifyInterestsTokenAdded(rec);
                if (!ingressFace.isBridge()) {
                    for (BridgeDeclarationObserver obs : bridgeObservers) obs.onTokenAdded(rec);
                }
            }
            case UNDECLARE_TOKEN -> {
                UndeclareToken ut = b.asUndeclareToken();
                TokenRecord removed = tokens.remove(new ScopedEntityKey(ingressFace.faceId(), ut.id()));
                if (removed != null) {
                    notifyInterestsTokenRemoved(removed);
                    if (!ingressFace.isBridge()) {
                        for (BridgeDeclarationObserver obs : bridgeObservers) obs.onTokenRemoved(removed);
                    }
                }
            }
            default -> {
                // DeclareKeyExpr/UndeclareKeyExpr already handled per-face; DeclareFinal handled by bridges/sessions.
            }
        }
    }

    @Override
    public void onInterest(Face ingressFace, Interest interest, String resolvedKeyExprOrNull) {
        InterestKey iKey = new InterestKey(ingressFace.faceId(), interest.id());
        if (interest.mode() == Interest.Mode.FINAL) {
            interests.remove(iKey);
            return;
        }

        String aclTarget = resolvedKeyExprOrNull != null ? resolvedKeyExprOrNull : "**";
        if (!checkAcl(ingressFace, RouterAcl.Action.INTEREST, aclTarget)) {
            if (interest.mode() == Interest.Mode.CURRENT || interest.mode() == Interest.Mode.CURRENT_FUTURE) {
                ingressFace.sendDeclare(Declare.ofDeclareFinal(interest.id()));
            }
            return;
        }

        KeyExpr filter = (interest.isRestricted() && resolvedKeyExprOrNull != null && !resolvedKeyExprOrNull.isEmpty())
                ? KeyExpr.of(resolvedKeyExprOrNull)
                : null;

        InterestRecord rec = new InterestRecord(ingressFace, interest.id(), interest.options(), filter);
        if (interest.mode() == Interest.Mode.FUTURE || interest.mode() == Interest.Mode.CURRENT_FUTURE) {
            interests.put(iKey, rec);
        }

        if (interest.mode() == Interest.Mode.CURRENT || interest.mode() == Interest.Mode.CURRENT_FUTURE) {
            if (interest.wantsSubscribers()) {
                for (SubscriberRecord s : subscribers.values()) {
                    if (shouldDeliverToInterest(rec, s.face(), s.keyExpr())) {
                        rec.deliveredRouterIds.add(s.routerId());
                        ingressFace.sendDeclare(new Declare(
                                interest.id(),
                                List.of(),
                                Declare.Body.of(DeclareSubscriber.ofKeyExpr(s.routerId(), s.keyExpr().value()))));
                    }
                }
            }
            if (interest.wantsQueryables()) {
                for (QueryableRecord q : queryables.values()) {
                    if (shouldDeliverToInterest(rec, q.face(), q.keyExpr())) {
                        rec.deliveredRouterIds.add(q.routerId());
                        ingressFace.sendDeclare(new Declare(
                                interest.id(),
                                List.of(),
                                Declare.Body.of(DeclareQueryable.ofKeyExpr(
                                        q.routerId(), q.keyExpr().value(), q.info().complete(), q.info().distance()))));
                    }
                }
            }
            if (interest.wantsTokens()) {
                for (TokenRecord t : tokens.values()) {
                    if (shouldDeliverToInterest(rec, t.face(), t.keyExpr())) {
                        rec.deliveredRouterIds.add(t.routerId());
                        ingressFace.sendDeclare(new Declare(
                                interest.id(),
                                List.of(),
                                Declare.Body.of(DeclareToken.ofKeyExpr(t.routerId(), t.keyExpr().value()))));
                    }
                }
            }
            if (interest.wantsKeyExprs() && filter != null) {
                // Optional key-expr replay from active subscribers/queryables when OPT_KEYEXPRS requested.
                for (SubscriberRecord s : subscribers.values()) {
                    if (shouldDeliverToInterest(rec, s.face(), s.keyExpr()) && s.routerId() <= 0xFFFFL) {
                        ingressFace.sendDeclare(new Declare(
                                interest.id(),
                                List.of(),
                                Declare.Body.of(DeclareKeyExpr.ofKeyExpr(s.routerId(), s.keyExpr().value()))));
                    }
                }
            }
            ingressFace.sendDeclare(Declare.ofDeclareFinal(interest.id()));
        }
    }

    private static boolean shouldDeliverToInterest(InterestRecord rec, Face ownerFace, KeyExpr entityKe) {
        if (!rec.face.isOpen()) return false;
        // Remote and bridge faces do not discover their own declarations; LocalFace allows full visibility.
        if (rec.face.faceId() == ownerFace.faceId() && !rec.face.isLocal()) return false;
        return rec.matchesKey(entityKe);
    }

    private void notifyInterestsSubscriberAdded(SubscriberRecord s) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_SUBSCRIBERS) != 0
                    && shouldDeliverToInterest(ir, s.face(), s.keyExpr())
                    && ir.deliveredRouterIds.add(s.routerId())) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(DeclareSubscriber.ofKeyExpr(s.routerId(), s.keyExpr().value()))));
            }
        }
    }

    private void notifyInterestsSubscriberRemoved(SubscriberRecord s) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_SUBSCRIBERS) != 0
                    && ir.deliveredRouterIds.remove(s.routerId())
                    && ir.face.isOpen()) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(UndeclareSubscriber.of(s.routerId()))));
            }
        }
    }

    private void notifyInterestsQueryableAdded(QueryableRecord q) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_QUERYABLES) != 0
                    && shouldDeliverToInterest(ir, q.face(), q.keyExpr())
                    && ir.deliveredRouterIds.add(q.routerId())) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(DeclareQueryable.ofKeyExpr(
                                q.routerId(), q.keyExpr().value(), q.info().complete(), q.info().distance()))));
            }
        }
    }

    private void notifyInterestsQueryableRemoved(QueryableRecord q) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_QUERYABLES) != 0
                    && ir.deliveredRouterIds.remove(q.routerId())
                    && ir.face.isOpen()) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(UndeclareQueryable.of(q.routerId()))));
            }
        }
    }

    private void notifyInterestsTokenAdded(TokenRecord t) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_TOKENS) != 0
                    && shouldDeliverToInterest(ir, t.face(), t.keyExpr())
                    && ir.deliveredRouterIds.add(t.routerId())) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(DeclareToken.ofKeyExpr(t.routerId(), t.keyExpr().value()))));
            }
        }
    }

    private void notifyInterestsTokenRemoved(TokenRecord t) {
        for (InterestRecord ir : interests.values()) {
            if ((ir.options & Interest.OPT_TOKENS) != 0
                    && ir.deliveredRouterIds.remove(t.routerId())
                    && ir.face.isOpen()) {
                ir.face.sendDeclare(new Declare(
                        ir.interestId,
                        List.of(),
                        Declare.Body.of(UndeclareToken.of(t.routerId()))));
            }
        }
    }

    @Override
    public void onRequest(Face ingressFace, String fullKeyExpr, Request request) {
        if (!checkAcl(ingressFace, RouterAcl.Action.QUERY, fullKeyExpr)) {
            ingressFace.sendResponseFinal(request.requestId(), ResponseFinal.of(request.requestId()));
            return;
        }
        routedQueries.incrementAndGet();
        queryMultiplexer.dispatchRequest(
                ingressFace,
                fullKeyExpr,
                request,
                queryables.values(),
                faces.values(),
                storage,
                adminSpace,
                subscribers.values(),
                tokens.values(),
                metricsSnapshot());
    }

    @Override
    public void onResponse(Face ingressFace, String fullKeyExpr, Response response) {
        queryMultiplexer.onResponse(ingressFace, fullKeyExpr, response);
    }

    @Override
    public void onResponseFinal(Face ingressFace, ResponseFinal responseFinal) {
        queryMultiplexer.onResponseFinal(ingressFace, responseFinal);
    }

    private boolean checkAcl(Face face, RouterAcl.Action action, String keyExpr) {
        FaceIdentity id = face.identity();
        if (id != null && id.local()) {
            // Local in-JVM application API is trusted unless ACL explicitly denies local faces too.
            boolean ok = acl.allow(id, action, keyExpr);
            if (!ok) aclDenials.incrementAndGet();
            return ok;
        }
        boolean ok = acl.allow(id, action, keyExpr);
        if (!ok) {
            aclDenials.incrementAndGet();
        }
        return ok;
    }
}
