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
 * Zenoh {@code UndeclareKeyExpr} sub-message ({@code id = 0x01} inside {@link Declare.Body}).
 */
public record UndeclareKeyExpr(long id, List<Extension> extensions) {

    public static final int ID     = 0x01;
    public static final int FLAG_Z = 0x80;

    public UndeclareKeyExpr {
        if (id < 0 || id > 0xFFFFL) {
            throw new IllegalArgumentException("id must fit in u16: " + id);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
    }

    public static UndeclareKeyExpr of(long id) {
        return new UndeclareKeyExpr(id, List.of());
    }

    public void encode(WBuf w) {
        boolean z = !extensions.isEmpty();
        w.u8(ID | (z ? FLAG_Z : 0));
        w.varInt(id);
        if (z) Extension.writeAll(extensions, w);
    }

    public static UndeclareKeyExpr decode(int header, RBuf r) {
        long exprId = r.varInt();
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        return new UndeclareKeyExpr(exprId, exts);
    }
}
