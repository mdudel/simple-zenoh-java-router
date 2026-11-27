/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.PushExts;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.TimestampStack;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Put;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Immutable data sample delivered to subscribers and query callers, representing
 * either a {@link Kind#PUT} value update or a {@link Kind#DELETE} key removal.
 */
public record RouterSample(
        Kind           kind,
        String         keyExpr,
        byte[]         payload,
        Encoding       encoding,
        Qos            qos,
        Timestamp      timestamp,
        TimestampStack timestampStack) {

    public enum Kind {
        PUT,
        DELETE
    }

    public RouterSample {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(keyExpr, "keyExpr");
        payload  = payload  == null ? new byte[0]    : payload.clone();
        encoding = encoding == null ? Encoding.EMPTY : encoding;
        qos      = qos      == null ? Qos.DEFAULT    : qos;
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    /** Decode {@link #payload()} as UTF-8 text. */
    public String payloadUtf8() {
        return new String(payload, StandardCharsets.UTF_8);
    }

    public static RouterSample fromPush(String fullKeyExpr, Push push) {
        Qos qos = PushExts.extractQos(push.extensions());
        Timestamp netTs = PushExts.extractTimestamp(push.extensions());
        TimestampStack stack = PushExts.extractTimestampStack(push.extensions());
        if (push.isDel()) {
            Del del = push.decodeDel();
            Timestamp ts = del.timestamp() != null ? del.timestamp() : netTs;
            return new RouterSample(Kind.DELETE, fullKeyExpr, new byte[0], Encoding.EMPTY, qos, ts, stack);
        }
        Put put = push.decodePut();
        Timestamp ts = put.timestamp() != null ? put.timestamp() : netTs;
        return new RouterSample(Kind.PUT, fullKeyExpr, put.payload(), put.encoding(), qos, ts, stack);
    }

    public static RouterSample fromPut(String fullKeyExpr, Put put, Qos qos, TimestampStack stack) {
        return new RouterSample(
                Kind.PUT, fullKeyExpr, put.payload(), put.encoding(),
                qos == null ? Qos.DEFAULT : qos, put.timestamp(), stack);
    }

    public static RouterSample fromDel(String fullKeyExpr, Del del, Qos qos, TimestampStack stack) {
        return new RouterSample(
                Kind.DELETE, fullKeyExpr, new byte[0], Encoding.EMPTY,
                qos == null ? Qos.DEFAULT : qos, del.timestamp(), stack);
    }
}
