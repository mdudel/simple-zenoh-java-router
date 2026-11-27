/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.List;

/**
 * Zenoh network-level OAM message ({@code id = 0x1F}). Self-delimiting inside a
 * multi-message {@link Frame} so peer-mode gossip/OAM messages can be consumed
 * cleanly without corrupting subsequent messages in the same frame.
 */
public record NetworkOam(
        long               oamId,
        Extension.Encoding bodyEncoding,
        long               z64Body,
        byte[]             zbufBody,
        List<Extension>    extensions) {

    public static final int ID     = 0x1F;
    public static final int FLAG_Z = 0x80;

    public NetworkOam {
        if (bodyEncoding == null) throw new IllegalArgumentException("bodyEncoding is null");
        zbufBody   = zbufBody   == null ? new byte[0] : zbufBody.clone();
        extensions = extensions == null ? List.of()   : List.copyOf(extensions);
    }

    public void encode(WBuf w) {
        boolean z = !extensions.isEmpty();
        w.u8(ID | bodyEncoding.bits | (z ? FLAG_Z : 0));
        w.varInt(oamId);
        if (z) Extension.writeAll(extensions, w);
        switch (bodyEncoding) {
            case UNIT -> {}
            case Z64  -> w.varInt(z64Body);
            case ZBUF -> w.lenBytes(zbufBody);
        }
    }

    public byte[] encode() {
        WBuf w = new WBuf(16 + zbufBody.length);
        encode(w);
        return w.toByteArray();
    }

    public static NetworkOam decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static NetworkOam decode(RBuf r) {
        int header = r.u8();
        if ((header & 0x1F) != ID) {
            throw new IllegalArgumentException("NetworkOam.decode: bad id");
        }
        Extension.Encoding enc = switch (header & Extension.ENC_MASK) {
            case Extension.ENC_UNIT -> Extension.Encoding.UNIT;
            case Extension.ENC_Z64  -> Extension.Encoding.Z64;
            case Extension.ENC_ZBUF -> Extension.Encoding.ZBUF;
            default -> throw new IllegalArgumentException("NetworkOam.decode: reserved ENC");
        };
        long oamId = r.varInt();
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        long z64 = 0L;
        byte[] zbuf = new byte[0];
        switch (enc) {
            case UNIT -> {}
            case Z64  -> z64  = r.varInt();
            case ZBUF -> zbuf = r.lenBytes();
        }
        return new NetworkOam(oamId, enc, z64, zbuf, exts);
    }
}
