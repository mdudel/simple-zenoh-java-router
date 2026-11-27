/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * The Zenoh {@code DeclareQueryable} sub-message ({@code id = 0x04} inside {@link Declare.Body}).
 *
 * <p>Supports decoding and encoding the {@code QueryableInfo} extension
 * ({@code id = 0x01}, Z64, non-mandatory) where bit 0 is {@code complete} and
 * bits 8..23 carry the unsigned 16-bit routing {@code distance}.</p>
 */
public record DeclareQueryable(
        long            id,
        int             keyScope,
        String          keySuffix,
        boolean         senderMapping,
        List<Extension> extensions) {

    /** Sub-message id within DeclareBody. */
    public static final int ID     = 0x04;
    /** N flag: 1 = key expr carries a name/suffix. */
    public static final int FLAG_N = 0x20;
    /** M flag: 1 = key-expr mapping declared by sender; 0 = by receiver. */
    public static final int FLAG_M = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;
    /** Extension id for QueryableInfo (Z64, non-mandatory). */
    public static final int EXT_QUERYABLE_INFO = 0x01;

    /** Decoded {@code QueryableInfo} metadata (completeness and routing distance). */
    public record QueryableInfo(boolean complete, int distance) {
        public static final QueryableInfo DEFAULT = new QueryableInfo(false, 0);

        public QueryableInfo {
            if (distance < 0 || distance > 0xFFFF) {
                throw new IllegalArgumentException("distance must fit in u16: " + distance);
            }
        }

        public boolean isDefault() {
            return !complete && distance == 0;
        }

        public Extension toExtension() {
            long packed = (complete ? 1L : 0L) | ((distance & 0xFFFFL) << 8);
            return Extension.z64(EXT_QUERYABLE_INFO, false, packed);
        }

        public static QueryableInfo fromExtensionValue(long v) {
            boolean complete = (v & 0x01L) != 0;
            int distance = (int) ((v >>> 8) & 0xFFFFL);
            return new QueryableInfo(complete, distance);
        }
    }

    public DeclareQueryable {
        if (id < 0 || id > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("id must fit in u32: " + id);
        }
        if (keyScope < 0 || keyScope > 0xFFFF) {
            throw new IllegalArgumentException("keyScope must fit in u16: " + keyScope);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
    }

    /** Convenience: standard incomplete queryable at distance 0. */
    public static DeclareQueryable ofKeyExpr(long id, String keyExpr) {
        return ofKeyExpr(id, keyExpr, false, 0);
    }

    /** Convenience: queryable with explicit {@code complete} and {@code distance} metadata. */
    public static DeclareQueryable ofKeyExpr(long id, String keyExpr, boolean complete, int distance) {
        if (keyExpr == null || keyExpr.isEmpty()) {
            throw new IllegalArgumentException("keyExpr must be non-empty");
        }
        QueryableInfo info = new QueryableInfo(complete, distance);
        List<Extension> exts = info.isDefault() ? List.of() : List.of(info.toExtension());
        return new DeclareQueryable(id, 0, keyExpr, false, exts);
    }

    /** Extract {@link QueryableInfo} from {@link #extensions()}, defaulting to {@link QueryableInfo#DEFAULT}. */
    public QueryableInfo queryableInfo() {
        for (Extension e : extensions) {
            if (e.id() == EXT_QUERYABLE_INFO && e.encoding() == Extension.Encoding.Z64) {
                return QueryableInfo.fromExtensionValue(e.asZ64());
            }
        }
        return QueryableInfo.DEFAULT;
    }

    /** Encode into the supplied buffer (used as the DeclareBody payload). */
    public void encode(WBuf w) {
        boolean n = (keySuffix != null);
        boolean m = senderMapping;
        boolean z = !extensions.isEmpty();
        int header = ID
                | (n ? FLAG_N : 0)
                | (m ? FLAG_M : 0)
                | (z ? FLAG_Z : 0);
        w.u8(header);
        w.varInt(id);
        w.varInt(keyScope);
        if (n) {
            byte[] suffixBytes = keySuffix.getBytes(StandardCharsets.UTF_8);
            w.lenBytes(suffixBytes);
        }
        if (z) Extension.writeAll(extensions, w);
    }

    /** Decode from the supplied buffer, given the header byte already read. */
    public static DeclareQueryable decode(int header, RBuf r) {
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "DeclareQueryable.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasN = (header & FLAG_N) != 0;
        boolean hasM = (header & FLAG_M) != 0;
        boolean hasZ = (header & FLAG_Z) != 0;
        long qblId = r.varInt();
        long scope = r.varInt();
        if (scope < 0 || scope > 0xFFFF) {
            throw new IllegalArgumentException(
                    "DeclareQueryable.decode: keyScope out of u16 range: " + scope);
        }
        String suffix = hasN ? new String(r.lenBytes(), StandardCharsets.UTF_8) : null;
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        return new DeclareQueryable(qblId, (int) scope, suffix, hasM, exts);
    }

    @Override public String toString() {
        return "DeclareQueryable{id=" + id
                + ", scope=" + keyScope
                + ", suffix=" + (keySuffix == null ? "<mapping-only>" : "'" + keySuffix + "'")
                + ", mapping=" + (senderMapping ? "SENDER" : "RECEIVER")
                + ", info=" + queryableInfo() + "}";
    }
}
