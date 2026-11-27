/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.core.RouterDispatcher;
import io.mdudel.zenoh.router.core.Face;
import io.mdudel.zenoh.router.wire.ConsolidationMode;
import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Err;
import io.mdudel.zenoh.router.wire.messages.Put;
import io.mdudel.zenoh.router.wire.messages.Query;
import io.mdudel.zenoh.router.wire.messages.Reply;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Inbound query context delivered to an in-JVM queryable handler registered via
 * {@link LocalZenohSession#declareQueryable}.
 *
 * <p>Handlers may call {@link #reply}, {@link #replyString}, {@link #replyJson},
 * {@link #replyDelete}, or {@link #replyError} zero or more times. When the
 * synchronous callback returns, the query is finalized automatically unless the
 * handler called {@link #deferFinal()} to complete it asynchronously via
 * {@link #close()}.</p>
 */
public final class ReceivedQuery implements AutoCloseable {

    private final Face             localFace;
    private final RouterDispatcher dispatcher;
    private final long             requestId;
    private final String           keyExpr;
    private final Query            query;
    private final AtomicBoolean    deferred  = new AtomicBoolean(false);
    private final AtomicBoolean    finalized = new AtomicBoolean(false);

    ReceivedQuery(Face localFace, RouterDispatcher dispatcher, long requestId, String keyExpr, Request request) {
        this.localFace  = localFace;
        this.dispatcher = dispatcher;
        this.requestId  = requestId;
        this.keyExpr    = keyExpr;
        this.query      = request.query();
    }

    public String keyExpr() {
        return keyExpr;
    }

    public String parameters() {
        return query.parameters();
    }

    public String selector() {
        return query.parameters().isEmpty() ? keyExpr : (keyExpr + "?" + query.parameters());
    }

    public ConsolidationMode consolidation() {
        return query.consolidation();
    }

    public Query.QueryValue bodyValue() {
        return query.bodyValue();
    }

    /** Opt into asynchronous completion; caller MUST later invoke {@link #close()} to emit {@code ResponseFinal}. */
    public ReceivedQuery deferFinal() {
        deferred.set(true);
        return this;
    }

    boolean isDeferred() {
        return deferred.get();
    }

    public void reply(String sampleKeyExpr, byte[] payload, Encoding encoding) {
        ensureActive();
        Put put = new Put(null, encoding == null ? Encoding.EMPTY : encoding, java.util.List.of(), payload);
        Response resp = Response.ofReply(requestId, sampleKeyExpr, Reply.ofPut(put));
        dispatcher.onResponse(localFace, sampleKeyExpr, resp);
    }

    public void replyString(String sampleKeyExpr, String utf8Value) {
        reply(sampleKeyExpr,
                utf8Value == null ? new byte[0] : utf8Value.getBytes(StandardCharsets.UTF_8),
                Encoding.of(Encoding.ID_ZENOH_STRING));
    }

    public void replyJson(String sampleKeyExpr, String jsonValue) {
        reply(sampleKeyExpr,
                jsonValue == null ? new byte[0] : jsonValue.getBytes(StandardCharsets.UTF_8),
                Encoding.of(Encoding.ID_APPLICATION_JSON));
    }

    public void replyDelete(String sampleKeyExpr) {
        ensureActive();
        Response resp = Response.ofReply(requestId, sampleKeyExpr, Reply.ofDel(Del.EMPTY));
        dispatcher.onResponse(localFace, sampleKeyExpr, resp);
    }

    public void replyError(String errorMessage) {
        ensureActive();
        Response resp = Response.ofErr(requestId, keyExpr, Err.ofString(errorMessage));
        dispatcher.onResponse(localFace, keyExpr, resp);
    }

    public void replyError(byte[] payload, Encoding encoding) {
        ensureActive();
        Err err = new Err(encoding == null ? Encoding.EMPTY : encoding, java.util.List.of(), payload);
        Response resp = Response.ofErr(requestId, keyExpr, err);
        dispatcher.onResponse(localFace, keyExpr, resp);
    }

    private void ensureActive() {
        if (finalized.get()) {
            throw new IllegalStateException("ReceivedQuery already finalized");
        }
    }

    @Override
    public void close() {
        if (finalized.compareAndSet(false, true)) {
            dispatcher.onResponseFinal(localFace, ResponseFinal.of(requestId));
        }
    }
}
