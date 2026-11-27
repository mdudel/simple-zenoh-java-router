/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.QueryTarget;
import io.mdudel.zenoh.router.wire.messages.Reply;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multiplexes Zenoh {@link Request} queries across matching declared queryables,
 * built-in {@link InMemoryStorage}, virtual {@link AdminSpace}, and optional
 * upstream bridges, streaming {@link Response}s back to the requester and
 * guaranteeing a terminal {@link ResponseFinal}.
 */
public final class QueryMultiplexer {

    public static final long DEFAULT_QUERY_TIMEOUT_MS = 10_000L;

    private record OutboundKey(long responderFaceId, long outboundRequestId) {}

    private static final class PendingQuery {
        final Face             requesterFace;
        final long             requesterRequestId;
        final long             budget;
        final AtomicLong       forwardedCount   = new AtomicLong(0);
        final Set<OutboundKey> remainingTargets = ConcurrentHashMap.newKeySet();
        final AtomicBoolean    completed        = new AtomicBoolean(false);
        volatile ScheduledFuture<?> timeoutFuture;

        PendingQuery(Face requesterFace, long requesterRequestId, long budget) {
            this.requesterFace      = requesterFace;
            this.requesterRequestId = requesterRequestId;
            this.budget             = budget;
        }
    }

    private final ScheduledExecutorService scheduler;
    private final long                     defaultTimeoutMs;
    private final AtomicLong               outboundRidSeq = new AtomicLong(1);
    private final ConcurrentHashMap<OutboundKey, PendingQuery> activeByTarget = new ConcurrentHashMap<>();

    public QueryMultiplexer(ScheduledExecutorService scheduler, long defaultTimeoutMs) {
        this.scheduler        = scheduler;
        this.defaultTimeoutMs = defaultTimeoutMs > 0 ? defaultTimeoutMs : DEFAULT_QUERY_TIMEOUT_MS;
    }

    /** Route an inbound {@link Request} to all selected targets and/or virtual responders. */
    public void dispatchRequest(
            Face ingressFace,
            String fullKeyExpr,
            Request request,
            Collection<RoutingEngine.QueryableRecord> declaredQueryables,
            Collection<Face> allFaces,
            InMemoryStorage storage,
            AdminSpace adminSpace,
            Collection<RoutingEngine.SubscriberRecord> subscribers,
            Collection<RoutingEngine.TokenRecord> tokens,
            RoutingEngine.MetricsSnapshot metrics) {

        KeyExpr reqKey = KeyExpr.of(fullKeyExpr);
        long budget = request.budgetOrZero();
        long sentSync = 0;

        // 1. Virtual Admin Space (@/<zid>/router/**)
        if (adminSpace != null && adminSpace.matches(reqKey)) {
            int storedCount = storage == null ? 0 : storage.liveKeyCount();
            for (AdminSpace.AdminEntry entry : adminSpace.query(
                    reqKey, allFaces, subscribers, declaredQueryables, tokens, metrics, storedCount)) {
                Response resp = Response.ofReply(request.requestId(), entry.keyExpr(), Reply.ofPut(entry.put()));
                ingressFace.sendResponse(request.requestId(), entry.keyExpr(), resp);
                sentSync++;
                if (budget > 0 && sentSync >= budget) {
                    ingressFace.sendResponseFinal(request.requestId(), ResponseFinal.of(request.requestId()));
                    return;
                }
            }
        }

        // 2. Built-in InMemoryStorage
        boolean storageAnsweredComplete = false;
        if (storage != null && storage.intersectsQuery(reqKey)) {
            for (InMemoryStorage.StoredEntry entry : storage.query(reqKey)) {
                Response resp = Response.ofReply(request.requestId(), entry.keyExpr(), Reply.ofPut(entry.put()));
                ingressFace.sendResponse(request.requestId(), entry.keyExpr(), resp);
                sentSync++;
                if (budget > 0 && sentSync >= budget) {
                    ingressFace.sendResponseFinal(request.requestId(), ResponseFinal.of(request.requestId()));
                    return;
                }
            }
            if (request.target() == QueryTarget.BEST_MATCHING && storage.coversCompletely(reqKey)) {
                storageAnsweredComplete = true;
            }
        }

        // 3. Select matching Face queryables (deduplicating to at most 1 forwarded Request per target Face)
        List<Face> selectedFaces = storageAnsweredComplete
                ? List.of()
                : selectTargetFaces(ingressFace, reqKey, request.target(), declaredQueryables, allFaces);

        if (selectedFaces.isEmpty()) {
            ingressFace.sendResponseFinal(request.requestId(), ResponseFinal.of(request.requestId()));
            return;
        }

        long remainingBudget = budget > 0 ? Math.max(1L, budget - sentSync) : 0L;
        PendingQuery pending = new PendingQuery(ingressFace, request.requestId(), remainingBudget);

        List<OutboundPair> toSend = new ArrayList<>(selectedFaces.size());
        for (Face target : selectedFaces) {
            if (!target.isOpen()) continue;
            long outRid = nextOutboundRid();
            OutboundKey key = new OutboundKey(target.faceId(), outRid);
            pending.remainingTargets.add(key);
            activeByTarget.put(key, pending);
            toSend.add(new OutboundPair(target, outRid));
        }

        if (toSend.isEmpty()) {
            ingressFace.sendResponseFinal(request.requestId(), ResponseFinal.of(request.requestId()));
            return;
        }

        long timeoutMs = request.timeoutMillisOrDefault(defaultTimeoutMs);
        pending.timeoutFuture = scheduler.schedule(
                () -> completePending(pending),
                Math.max(10L, timeoutMs),
                TimeUnit.MILLISECONDS);

        for (OutboundPair pair : toSend) {
            pair.face().sendRequest(pair.outboundRid(), fullKeyExpr, request);
        }
    }

    private record OutboundPair(Face face, long outboundRid) {}

    private List<Face> selectTargetFaces(
            Face ingressFace,
            KeyExpr reqKey,
            QueryTarget target,
            Collection<RoutingEngine.QueryableRecord> declared,
            Collection<Face> allFaces) {

        List<RoutingEngine.QueryableRecord> matching = new ArrayList<>();
        for (RoutingEngine.QueryableRecord q : declared) {
            Face f = q.face();
            if (!f.isOpen()) continue;
            // Remote and bridge faces never receive their own queries back; LocalFace allows self-query.
            if (f.faceId() == ingressFace.faceId() && !f.isLocal()) continue;
            if (!q.keyExpr().intersects(reqKey)) continue;
            if (target == QueryTarget.ALL_COMPLETE && !q.info().complete()) continue;
            matching.add(q);
        }

        List<RoutingEngine.QueryableRecord> chosen = matching;
        if (target == QueryTarget.BEST_MATCHING && !matching.isEmpty()) {
            int minCompleteDist = Integer.MAX_VALUE;
            for (RoutingEngine.QueryableRecord q : matching) {
                if (q.info().complete() && q.info().distance() < minCompleteDist) {
                    minCompleteDist = q.info().distance();
                }
            }
            if (minCompleteDist != Integer.MAX_VALUE) {
                int best = minCompleteDist;
                List<RoutingEngine.QueryableRecord> bestComplete = new ArrayList<>();
                for (RoutingEngine.QueryableRecord q : matching) {
                    if (q.info().complete() && q.info().distance() == best) {
                        bestComplete.add(q);
                    }
                }
                chosen = bestComplete;
            }
        }

        List<Face> uniqueFaces = new ArrayList<>(chosen.size());
        for (RoutingEngine.QueryableRecord q : chosen) {
            if (!uniqueFaces.contains(q.face())) {
                uniqueFaces.add(q.face());
            }
        }

        // Fallback for cross-router admin queries (e.g. @/<upstreamZid>/router) or bridges when no local match:
        if (uniqueFaces.isEmpty() && reqKey.value().startsWith("@/")) {
            for (Face f : allFaces) {
                if (f.isBridge() && f.isOpen() && f.faceId() != ingressFace.faceId()) {
                    uniqueFaces.add(f);
                }
            }
        }
        return uniqueFaces;
    }

    /** Handle an inbound {@link Response} from a queryable face. */
    public void onResponse(Face responderFace, String fullKeyExpr, Response response) {
        OutboundKey key = new OutboundKey(responderFace.faceId(), response.requestId());
        PendingQuery pending = activeByTarget.get(key);
        if (pending == null || pending.completed.get()) return;

        if (!pending.requesterFace.isOpen()) {
            completePending(pending);
            return;
        }
        pending.requesterFace.sendResponse(pending.requesterRequestId, fullKeyExpr, response);
        if (pending.budget > 0 && pending.forwardedCount.incrementAndGet() >= pending.budget) {
            completePending(pending);
        }
    }

    /** Handle an inbound {@link ResponseFinal} from a queryable face. */
    public void onResponseFinal(Face responderFace, ResponseFinal responseFinal) {
        OutboundKey key = new OutboundKey(responderFace.faceId(), responseFinal.requestId());
        PendingQuery pending = activeByTarget.remove(key);
        if (pending == null) return;
        pending.remainingTargets.remove(key);
        if (pending.remainingTargets.isEmpty()) {
            completePending(pending);
        }
    }

    /** Fail-fast or clean up any in-flight queries referencing a closed face. */
    public void onFaceClosed(Face closedFace) {
        long closedId = closedFace.faceId();
        for (var entry : activeByTarget.entrySet()) {
            OutboundKey key = entry.getKey();
            PendingQuery pending = entry.getValue();
            if (pending.requesterFace.faceId() == closedId) {
                completePending(pending);
            } else if (key.responderFaceId() == closedId) {
                activeByTarget.remove(key);
                pending.remainingTargets.remove(key);
                if (pending.remainingTargets.isEmpty()) {
                    completePending(pending);
                }
            }
        }
    }

    private void completePending(PendingQuery pending) {
        if (!pending.completed.compareAndSet(false, true)) return;
        ScheduledFuture<?> tf = pending.timeoutFuture;
        if (tf != null) tf.cancel(false);
        for (OutboundKey key : pending.remainingTargets) {
            activeByTarget.remove(key);
        }
        pending.remainingTargets.clear();
        if (pending.requesterFace.isOpen()) {
            pending.requesterFace.sendResponseFinal(
                    pending.requesterRequestId,
                    ResponseFinal.of(pending.requesterRequestId));
        }
    }

    private long nextOutboundRid() {
        return outboundRidSeq.getAndIncrement() & 0x7FFFFFFFL;
    }
}
