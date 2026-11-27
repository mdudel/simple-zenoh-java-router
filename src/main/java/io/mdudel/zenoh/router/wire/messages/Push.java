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

/**
 * The Zenoh network-level PUSH message ({@code id = 0x1D}), carrying either a
 * {@link Put} ({@code 0x01}) or a {@link Del} ({@code 0x02}) body.
 */
public record Push(
        int             keyScope,
        String          keySuffix,
        boolean         senderMapping,
        List<Extension> extensions,
        byte[]          body) {

    /** Network-message id byte for PUSH. */
    public static final int ID     = 0x1d;
    /** N flag: 1 = key expr carries a name/suffix. */
    public static final int FLAG_N = 0x20;
    /** M flag: 1 = key-expr mapping declared by sender; 0 = by receiver. */
    public static final int FLAG_M = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    public Push {
        if (keyScope < 0 || keyScope > 0xFFFF) {
            throw new IllegalArgumentException(
                    "keyScope must fit in u16: " + keyScope);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        body       = body       == null ? new byte[0] : body.clone();
    }

    public static Push ofPut(String keyExpr, Put put) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        return new Push(0, keyExpr, false, List.of(), put.encode());
    }

    public static Push ofPut(String keyExpr, Put put, Qos qos, Timestamp ts, long nodeId) {
        return ofPut(keyExpr, put, qos, ts, nodeId, null);
    }

    public static Push ofPut(String keyExpr, Put put, Qos qos, Timestamp ts,
                             long nodeId, TimestampStack tsStack) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        return new Push(0, keyExpr, false,
                PushExts.buildPushExtensions(qos, ts, nodeId, tsStack),
                put.encode());
    }

    public static Push ofDel(String keyExpr, Del del) {
        return ofDel(keyExpr, del, null, null, 0L, null);
    }

    public static Push ofDel(String keyExpr, Del del, Qos qos, Timestamp ts,
                             long nodeId, TimestampStack tsStack) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        return new Push(0, keyExpr, false,
                PushExts.buildPushExtensions(qos, ts, nodeId, tsStack),
                del.encode());
    }

    /** Return the PushBody sub-message id ({@link Put#ID} or {@link Del#ID}), or -1 if empty. */
    public int bodyId() {
        return body.length == 0 ? -1 : (body[0] & 0x1F);
    }

    public boolean isPut() { return bodyId() == Put.ID; }
    public boolean isDel() { return bodyId() == Del.ID; }

    public Put decodePut() { return Put.decode(body); }
    public Del decodeDel() { return Del.decode(body); }

    /** Encode this Push to bytes. */
    public byte[] encode() {
        WBuf w = new WBuf(body.length + 16);
        encode(w);
        return w.toByteArray();
    }

    /** Encode this Push onto an existing {@link WBuf}. */
    public void encode(WBuf w) {
        boolean n = (keySuffix != null);
        boolean m = senderMapping;
        boolean z = !extensions.isEmpty();
        int header = ID
                | (n ? FLAG_N : 0)
                | (m ? FLAG_M : 0)
                | (z ? FLAG_Z : 0);
        w.u8(header);
        w.varInt(keyScope);
        if (n) {
            byte[] suffixBytes = keySuffix.getBytes(StandardCharsets.UTF_8);
            w.lenBytes(suffixBytes);
        }
        if (z) Extension.writeAll(extensions, w);
        w.bytes(body);
    }

    /** Parse a Push from bytes; the tail is treated as opaque body. */
    public static Push decode(byte[] data) {
        RBuf r = new RBuf(data);
        Header h = decodeHeader(r);
        byte[] body = r.bytes(r.remaining());
        return new Push(h.scope, h.suffix, h.hasM, h.exts, body);
    }

    /** Decode one PUSH from a shared frame cursor, leaving following messages unread. */
    public static Push decode(RBuf r) {
        Header h = decodeHeader(r);
        if (!r.hasMore()) throw new IllegalArgumentException("Push.decode: missing PushBody");
        int bodyId = r.peekU8() & 0x1F;
        byte[] body = switch (bodyId) {
            case Put.ID -> Put.decode(r).encode();
            case Del.ID -> Del.decode(r).encode();
            default -> throw new IllegalArgumentException(
                    "Push.decode: unsupported PushBody id 0x" + Integer.toHexString(bodyId));
        };
        return new Push(h.scope, h.suffix, h.hasM, h.exts, body);
    }

    private record Header(int scope, String suffix, boolean hasM, List<Extension> exts) {}

    private static Header decodeHeader(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Push.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasN = (header & FLAG_N) != 0;
        boolean hasM = (header & FLAG_M) != 0;
        boolean hasZ = (header & FLAG_Z) != 0;
        long scope = r.varInt();
        if (scope < 0 || scope > 0xFFFF) {
            throw new IllegalArgumentException(
                    "Push.decode: keyScope out of u16 range: " + scope);
        }
        String suffix = null;
        if (hasN) {
            suffix = new String(r.lenBytes(), StandardCharsets.UTF_8);
        }
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        return new Header((int) scope, suffix, hasM, exts);
    }

    @Override public String toString() {
        return "Push{scope=" + keyScope
                + ", suffix=" + (keySuffix == null ? "<mapping-only>" : "'" + keySuffix + "'")
                + ", mapping=" + (senderMapping ? "SENDER" : "RECEIVER")
                + ", extensions=" + extensions.size()
                + ", body=" + body.length + "B}";
    }
}
