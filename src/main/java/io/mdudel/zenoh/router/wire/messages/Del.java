/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.List;

/**
 * The Zenoh zenoh-level DEL message ({@code id = 0x02}), carried as the body of
 * a {@link Push} or {@link Reply} to delete/tombstone a key expression.
 *
 * <p>Wire layout ({@code commons/zenoh-protocol/src/zenoh/del.rs}):</p>
 * <pre>
 *  7 6 5 4 3 2 1 0
 * +-+-+-+-+-+-+-+-+
 * |Z|X|T|   DEL   |    header byte: id=0x02 | T(0x20) | Z(0x80)
 * +-+-+-+---------+
 * ~ ts: &lt;u8;z16&gt;  ~    if T==1: Timestamp
 * +---------------+
 * ~  [del_exts]   ~    if Z==1: extension chain (SourceInfo 0x1, Attachment 0x3)
 * +---------------+
 * </pre>
 */
public record Del(
        Timestamp       timestamp,
        List<Extension> extensions) {

    /** Body id byte for DEL. */
    public static final int ID     = 0x02;
    /** T flag: 1 = timestamp present. */
    public static final int FLAG_T = 0x20;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    /** Default empty DEL with no timestamp or extensions. */
    public static final Del EMPTY = new Del(null, List.of());

    public Del {
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
    }

    public static Del ofTimestamp(Timestamp ts) {
        return new Del(ts, List.of());
    }

    public void encode(WBuf w) {
        boolean t = (timestamp != null);
        boolean z = !extensions.isEmpty();
        int header = ID | (t ? FLAG_T : 0) | (z ? FLAG_Z : 0);
        w.u8(header);
        if (t) timestamp.encode(w);
        if (z) Extension.writeAll(extensions, w);
    }

    public byte[] encode() {
        WBuf w = new WBuf(24);
        encode(w);
        return w.toByteArray();
    }

    public static Del decode(byte[] data) {
        return decode(new RBuf(data));
    }

    /** Decode one self-delimiting DEL from a shared cursor. */
    public static Del decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Del.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean hasT = (header & FLAG_T) != 0;
        boolean hasZ = (header & FLAG_Z) != 0;
        Timestamp ts = hasT ? Timestamp.decode(r) : null;
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        return new Del(ts, exts);
    }
}
