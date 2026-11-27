/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.PushExts;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.TimestampStack;
import io.mdudel.zenoh.router.wire.WBuf;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * The Zenoh network-level RESPONSE message ({@code id = 0x1B}), carrying either
 * a {@link Reply} ({@code 0x04}) or an {@link Err} ({@code 0x05}) payload for an
 * in-flight {@link Request}.
 */
public record Response(
        long            requestId,
        int             keyScope,
        String          keySuffix,
        boolean         senderMapping,
        List<Extension> extensions,
        Reply           reply,
        Err             err) {

    /** Network-message id byte for RESPONSE. */
    public static final int ID     = 0x1B;
    /** N flag: 1 = key expr carries a name/suffix. */
    public static final int FLAG_N = 0x20;
    /** M flag: 1 = key-expr mapping declared by sender; 0 = by receiver. */
    public static final int FLAG_M = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    /** Extension id for ResponderId (ZBuf, non-mandatory). */
    public static final int EXT_RESPONDER_ID = 0x03;

    public Response {
        if (requestId < 0 || requestId > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("requestId must fit in u32: " + requestId);
        }
        if (keyScope < 0 || keyScope > 0xFFFF) {
            throw new IllegalArgumentException("keyScope must fit in u16: " + keyScope);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        if ((reply == null) == (err == null)) {
            throw new IllegalArgumentException("Response requires exactly one of reply or err");
        }
    }

    public static Response ofReply(long requestId, String keyExpr, Reply reply) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        return new Response(requestId, 0, keyExpr, false, List.of(), Objects.requireNonNull(reply, "reply"), null);
    }

    public static Response ofErr(long requestId, String keyExpr, Err err) {
        String key = keyExpr == null ? "" : keyExpr;
        return new Response(requestId, 0, key.isEmpty() ? null : key, false, List.of(), null, Objects.requireNonNull(err, "err"));
    }

    public boolean isReply() { return reply != null; }
    public boolean isErr()   { return err != null; }

    public Qos qos() { return PushExts.extractQos(extensions); }
    public Timestamp timestamp() { return PushExts.extractTimestamp(extensions); }
    public TimestampStack timestampStack() { return PushExts.extractTimestampStack(extensions); }

    /** Return a copy of this Response rewritten with a new {@code requestId} and resolved full {@code keyExpr}. */
    public Response withRouting(long newRequestId, String resolvedKeyExpr) {
        String suffix = (resolvedKeyExpr == null || resolvedKeyExpr.isEmpty()) ? null : resolvedKeyExpr;
        return new Response(newRequestId, 0, suffix, false, extensions, reply, err);
    }

    public void encode(WBuf w) {
        boolean n = (keySuffix != null);
        boolean m = senderMapping;
        boolean z = !extensions.isEmpty();
        int header = ID
                | (n ? FLAG_N : 0)
                | (m ? FLAG_M : 0)
                | (z ? FLAG_Z : 0);
        w.u8(header);
        w.varInt(requestId);
        w.varInt(keyScope);
        if (n) {
            w.lenBytes(keySuffix.getBytes(StandardCharsets.UTF_8));
        }
        if (z) Extension.writeAll(extensions, w);
        if (reply != null) {
            reply.encode(w);
        } else {
            err.encode(w);
        }
    }

    public byte[] encode() {
        WBuf w = new WBuf(96);
        encode(w);
        return w.toByteArray();
    }

    public static Response decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static Response decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Response.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasN = (header & FLAG_N) != 0;
        boolean hasM = (header & FLAG_M) != 0;
        boolean hasZ = (header & FLAG_Z) != 0;
        long rid = r.varInt();
        if (rid < 0 || rid > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("Response.decode: requestId out of u32 range: " + rid);
        }
        long scope = r.varInt();
        if (scope < 0 || scope > 0xFFFFL) {
            throw new IllegalArgumentException("Response.decode: keyScope out of u16 range: " + scope);
        }
        String suffix = hasN ? new String(r.lenBytes(), StandardCharsets.UTF_8) : null;
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        int bodyId = r.peekU8() & 0x1F;
        return switch (bodyId) {
            case Reply.ID -> new Response(rid, (int) scope, suffix, hasM, exts, Reply.decode(r), null);
            case Err.ID   -> new Response(rid, (int) scope, suffix, hasM, exts, null, Err.decode(r));
            default -> throw new IllegalArgumentException(
                    "Response.decode: unsupported ResponseBody id 0x" + Integer.toHexString(bodyId));
        };
    }
}
