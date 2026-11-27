/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.PushExts;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.QueryTarget;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.TimestampStack;
import io.mdudel.zenoh.router.wire.WBuf;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The Zenoh network-level REQUEST message ({@code id = 0x1C}), carrying a
 * {@link Query} ({@code 0x03}) body and routing extensions.
 */
public record Request(
        long            requestId,
        int             keyScope,
        String          keySuffix,
        boolean         senderMapping,
        List<Extension> extensions,
        Query           query) {

    /** Network-message id byte for REQUEST. */
    public static final int ID     = 0x1C;
    /** N flag: 1 = key expr carries a name/suffix. */
    public static final int FLAG_N = 0x20;
    /** M flag: 1 = key-expr mapping declared by sender; 0 = by receiver. */
    public static final int FLAG_M = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    public static final int EXT_QOS       = 0x01;
    public static final int EXT_TIMESTAMP = 0x02;
    public static final int EXT_NODE_ID   = 0x03;
    /** Target extension (Z64, mandatory=true per reference {@code zextz64!(0x4, true)}). */
    public static final int EXT_TARGET    = 0x04;
    /** Budget extension (Z64, non-mandatory, maximum response count u32). */
    public static final int EXT_BUDGET    = 0x05;
    /** Timeout extension (Z64, non-mandatory, duration in milliseconds). */
    public static final int EXT_TIMEOUT   = 0x06;
    public static final int EXT_TS_STACK  = 0x07;

    public Request {
        if (requestId < 0 || requestId > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("requestId must fit in u32: " + requestId);
        }
        if (keyScope < 0 || keyScope > 0xFFFF) {
            throw new IllegalArgumentException("keyScope must fit in u16: " + keyScope);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        Objects.requireNonNull(query, "query");
    }

    public static Request ofQuery(long requestId, String keyExpr, Query query) {
        return ofQuery(requestId, keyExpr, query, QueryTarget.DEFAULT, 0L);
    }

    public static Request ofQuery(
            long requestId,
            String keyExpr,
            Query query,
            QueryTarget target,
            long timeoutMillis) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        List<Extension> exts = new ArrayList<>(2);
        if (target != null && !target.isDefault()) {
            exts.add(Extension.z64(EXT_TARGET, true, target.wireValue));
        }
        if (timeoutMillis > 0) {
            exts.add(Extension.z64(EXT_TIMEOUT, false, timeoutMillis));
        }
        return new Request(requestId, 0, keyExpr, false, exts, query);
    }

    public Qos qos() { return PushExts.extractQos(extensions); }
    public Timestamp timestamp() { return PushExts.extractTimestamp(extensions); }
    public long nodeId() { return PushExts.extractNodeId(extensions); }
    public TimestampStack timestampStack() { return PushExts.extractTimestampStack(extensions); }

    public QueryTarget target() {
        for (Extension e : extensions) {
            if (e.id() == EXT_TARGET && e.encoding() == Extension.Encoding.Z64) {
                return QueryTarget.fromWire(e.asZ64());
            }
        }
        return QueryTarget.DEFAULT;
    }

    /** Return optional budget (> 0) or 0 if unlimited. */
    public long budgetOrZero() {
        for (Extension e : extensions) {
            if (e.id() == EXT_BUDGET && e.encoding() == Extension.Encoding.Z64) {
                return e.asZ64() & 0xFFFFFFFFL;
            }
        }
        return 0L;
    }

    /** Return request timeout in milliseconds, or {@code defaultMillis} if unset. */
    public long timeoutMillisOrDefault(long defaultMillis) {
        for (Extension e : extensions) {
            if (e.id() == EXT_TIMEOUT && e.encoding() == Extension.Encoding.Z64) {
                return e.asZ64();
            }
        }
        return defaultMillis;
    }

    /** Return a copy of this Request rewritten with a new {@code requestId} and full {@code keyExpr}. */
    public Request withRouting(long newRequestId, String resolvedKeyExpr) {
        return new Request(newRequestId, 0, resolvedKeyExpr, false, extensions, query);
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
        query.encode(w);
    }

    public byte[] encode() {
        WBuf w = new WBuf(64);
        encode(w);
        return w.toByteArray();
    }

    public static Request decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static Request decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Request.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasN = (header & FLAG_N) != 0;
        boolean hasM = (header & FLAG_M) != 0;
        boolean hasZ = (header & FLAG_Z) != 0;
        long rid = r.varInt();
        if (rid < 0 || rid > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("Request.decode: requestId out of u32 range: " + rid);
        }
        long scope = r.varInt();
        if (scope < 0 || scope > 0xFFFFL) {
            throw new IllegalArgumentException("Request.decode: keyScope out of u16 range: " + scope);
        }
        String suffix = hasN ? new String(r.lenBytes(), StandardCharsets.UTF_8) : null;
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        int bodyId = r.peekU8() & 0x1F;
        if (bodyId != Query.ID) {
            throw new IllegalArgumentException(
                    "Request.decode: unsupported RequestBody id 0x" + Integer.toHexString(bodyId));
        }
        Query q = Query.decode(r);
        return new Request(rid, (int) scope, suffix, hasM, exts, q);
    }
}
