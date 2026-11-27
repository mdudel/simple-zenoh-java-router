/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Zenoh {@code DeclareKeyExpr} sub-message ({@code id = 0x00} inside {@link Declare.Body}),
 * binding a per-link {@code ExprId} ({@code u16}) to a key expression or scoped suffix.
 */
public record DeclareKeyExpr(
        long            id,
        int             keyScope,
        String          keySuffix,
        List<Extension> extensions) {

    public static final int ID     = 0x00;
    public static final int FLAG_N = 0x20;
    public static final int FLAG_Z = 0x80;

    public DeclareKeyExpr {
        if (id < 0 || id > 0xFFFFL) {
            throw new IllegalArgumentException("id must fit in u16: " + id);
        }
        if (keyScope < 0 || keyScope > 0xFFFF) {
            throw new IllegalArgumentException("keyScope must fit in u16: " + keyScope);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
    }

    /** Convenience factory binding {@code id} directly to a full {@code keyExpr} string. */
    public static DeclareKeyExpr ofKeyExpr(long id, String keyExpr) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        return new DeclareKeyExpr(id, 0, keyExpr, List.of());
    }

    public void encode(WBuf w) {
        boolean n = keySuffix != null;
        boolean z = !extensions.isEmpty();
        w.u8(ID | (n ? FLAG_N : 0) | (z ? FLAG_Z : 0));
        w.varInt(id);
        w.varInt(keyScope);
        if (n) w.lenBytes(keySuffix.getBytes(StandardCharsets.UTF_8));
        if (z) Extension.writeAll(extensions, w);
    }

    public static DeclareKeyExpr decode(int header, RBuf r) {
        long exprId = r.varInt();
        long scope = r.varInt();
        if (scope < 0 || scope > 0xFFFFL) {
            throw new IllegalArgumentException("keyScope must fit in u16: " + scope);
        }
        String suffix = (header & FLAG_N) != 0
                ? new String(r.lenBytes(), StandardCharsets.UTF_8)
                : null;
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        return new DeclareKeyExpr(exprId, (int) scope, suffix, exts);
    }
}
