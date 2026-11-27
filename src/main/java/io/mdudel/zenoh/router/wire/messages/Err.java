/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * The Zenoh zenoh-level ERR message ({@code id = 0x05}), carried inside a
 * {@link Response} when a queryable returns a structured error reply.
 */
public record Err(
        Encoding        encoding,
        List<Extension> extensions,
        byte[]          payload) {

    /** Body id byte for ERR. */
    public static final int ID     = 0x05;
    /** E flag: 1 = non-empty Encoding present. */
    public static final int FLAG_E = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    public Err {
        encoding   = encoding   == null ? Encoding.EMPTY : encoding;
        extensions = extensions == null ? List.of()      : List.copyOf(extensions);
        payload    = payload    == null ? new byte[0]    : payload.clone();
    }

    public static Err ofBytes(byte[] payload) {
        return new Err(Encoding.EMPTY, List.of(), payload);
    }

    public static Err ofString(String message) {
        return new Err(
                Encoding.of(Encoding.ID_ZENOH_STRING),
                List.of(),
                message == null ? new byte[0] : message.getBytes(StandardCharsets.UTF_8));
    }

    public void encode(WBuf w) {
        boolean e = !encoding.isEmpty();
        boolean z = !extensions.isEmpty();
        w.u8(ID | (e ? FLAG_E : 0) | (z ? FLAG_Z : 0));
        if (e) encoding.encode(w);
        if (z) Extension.writeAll(extensions, w);
        w.lenBytes(payload);
    }

    public byte[] encode() {
        WBuf w = new WBuf(payload.length + 16);
        encode(w);
        return w.toByteArray();
    }

    public static Err decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static Err decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Err.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        Encoding enc = (header & FLAG_E) != 0 ? Encoding.decode(r) : Encoding.EMPTY;
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        byte[] payload = r.lenBytes();
        return new Err(enc, exts, payload);
    }
}
