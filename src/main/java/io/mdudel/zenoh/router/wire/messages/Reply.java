/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.ConsolidationMode;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.List;
import java.util.Objects;

/**
 * The Zenoh zenoh-level REPLY message ({@code id = 0x04}), carried inside a
 * {@link Response} and wrapping either a {@link Put} or a {@link Del} sample.
 */
public record Reply(
        ConsolidationMode consolidation,
        List<Extension>   extensions,
        Put               put,
        Del               del) {

    /** Body id byte for REPLY. */
    public static final int ID     = 0x04;
    /** C flag: 1 = non-default ConsolidationMode present. */
    public static final int FLAG_C = 0x20;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    public Reply {
        consolidation = consolidation == null ? ConsolidationMode.DEFAULT : consolidation;
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        if ((put == null) == (del == null)) {
            throw new IllegalArgumentException("Reply requires exactly one of put or del");
        }
    }

    public static Reply ofPut(Put put) {
        return new Reply(ConsolidationMode.DEFAULT, List.of(), Objects.requireNonNull(put, "put"), null);
    }

    public static Reply ofDel(Del del) {
        return new Reply(ConsolidationMode.DEFAULT, List.of(), null, Objects.requireNonNull(del, "del"));
    }

    public boolean isPut() { return put != null; }
    public boolean isDel() { return del != null; }

    public void encode(WBuf w) {
        boolean c = !consolidation.isDefault();
        boolean z = !extensions.isEmpty();
        w.u8(ID | (c ? FLAG_C : 0) | (z ? FLAG_Z : 0));
        if (c) w.varInt(consolidation.wireValue);
        if (z) Extension.writeAll(extensions, w);
        if (put != null) {
            w.bytes(put.encode());
        } else {
            del.encode(w);
        }
    }

    public byte[] encode() {
        WBuf w = new WBuf(64);
        encode(w);
        return w.toByteArray();
    }

    public static Reply decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static Reply decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Reply.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        ConsolidationMode cons = (header & FLAG_C) != 0
                ? ConsolidationMode.fromWire(r.varInt())
                : ConsolidationMode.DEFAULT;
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        int bodyId = r.peekU8() & 0x1F;
        return switch (bodyId) {
            case Put.ID -> new Reply(cons, exts, Put.decode(r), null);
            case Del.ID -> new Reply(cons, exts, null, Del.decode(r));
            default -> throw new IllegalArgumentException(
                    "Reply.decode: unsupported ReplyBody id 0x" + Integer.toHexString(bodyId));
        };
    }
}
