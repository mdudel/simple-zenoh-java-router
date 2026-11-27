/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.messages.Err;
import io.mdudel.zenoh.router.wire.messages.Reply;
import io.mdudel.zenoh.router.wire.messages.Response;

import java.nio.charset.StandardCharsets;

/**
 * Single reply item returned from a Zenoh {@code get(...)} query: either a normal
 * {@link RouterSample} ({@link #isOk()}) or a queryable error ({@link #isError()}).
 */
public final class QueryReply {

    private final RouterSample sample;
    private final byte[]       errorPayload;
    private final Encoding     errorEncoding;

    private QueryReply(RouterSample sample, byte[] errorPayload, Encoding errorEncoding) {
        this.sample        = sample;
        this.errorPayload  = errorPayload == null ? null : errorPayload.clone();
        this.errorEncoding = errorEncoding;
    }

    public static QueryReply ok(RouterSample sample) {
        return new QueryReply(sample, null, null);
    }

    public static QueryReply error(byte[] payload, Encoding encoding) {
        return new QueryReply(null, payload == null ? new byte[0] : payload,
                encoding == null ? Encoding.EMPTY : encoding);
    }

    public static QueryReply fromResponse(String fullKeyExpr, Response response) {
        if (response.isReply()) {
            Reply rep = response.reply();
            Qos qos = response.qos();
            if (rep.isPut()) {
                return ok(RouterSample.fromPut(fullKeyExpr, rep.put(), qos, response.timestampStack()));
            }
            return ok(RouterSample.fromDel(fullKeyExpr, rep.del(), qos, response.timestampStack()));
        }
        Err err = response.err();
        return error(err.payload(), err.encoding());
    }

    public boolean isOk()    { return sample != null; }
    public boolean isError() { return sample == null; }

    public RouterSample sample() {
        if (sample == null) throw new IllegalStateException("QueryReply is an error, not a sample");
        return sample;
    }

    public byte[] errorPayload() {
        return errorPayload == null ? new byte[0] : errorPayload.clone();
    }

    public String errorUtf8() {
        return errorPayload == null ? "" : new String(errorPayload, StandardCharsets.UTF_8);
    }

    public Encoding errorEncoding() {
        return errorEncoding == null ? Encoding.EMPTY : errorEncoding;
    }
}
