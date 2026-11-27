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
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.List;

/**
 * The Zenoh network-level RESPONSE_FINAL message ({@code id = 0x1A}), signaling
 * that no further {@link Response} messages will arrive for {@code requestId}.
 */
public record ResponseFinal(
        long            requestId,
        List<Extension> extensions) {

    /** Network-message id byte for RESPONSE_FINAL. */
    public static final int ID     = 0x1A;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    public ResponseFinal {
        if (requestId < 0 || requestId > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("requestId must fit in u32: " + requestId);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
    }

    public static ResponseFinal of(long requestId) {
        return new ResponseFinal(requestId, List.of());
    }

    public Qos qos() {
        return PushExts.extractQos(extensions);
    }

    public Timestamp timestamp() {
        return PushExts.extractTimestamp(extensions);
    }

    public void encode(WBuf w) {
        boolean z = !extensions.isEmpty();
        w.u8(ID | (z ? FLAG_Z : 0));
        w.varInt(requestId);
        if (z) Extension.writeAll(extensions, w);
    }

    public byte[] encode() {
        WBuf w = new WBuf(12);
        encode(w);
        return w.toByteArray();
    }

    public static ResponseFinal decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static ResponseFinal decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "ResponseFinal.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasZ = (header & FLAG_Z) != 0;
        long rid = r.varInt();
        if (rid < 0 || rid > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("ResponseFinal.decode: requestId out of u32 range: " + rid);
        }
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        return new ResponseFinal(rid, exts);
    }
}
