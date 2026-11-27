/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.ArrayList;
import java.util.List;

/**
 * The Zenoh transport-level FRAGMENT message ({@code id = 0x06}), used to split
 * serialized network messages that exceed the negotiated transport batch size.
 *
 * <p>Wire layout ({@code commons/zenoh-protocol/src/transport/fragment.rs}):</p>
 * <pre>
 *  7 6 5 4 3 2 1 0
 * +-+-+-+-+-+-+-+-+
 * |Z|M|R| FRAGMENT|    header byte: id=0x06 | R(0x20) | M(0x40) | Z(0x80)
 * +-+-+-+---------+
 * %    seq num    %    varint TransportSn
 * +---------------+
 * ~   [FragExts]  ~    if Z==1: QoS(0x1 Z64 M=1), First(0x2 Unit), Drop(0x3 Unit)
 * +---------------+
 * ~      [u8]     ~    raw slice occupying the rest of the transport batch
 * +---------------+
 * </pre>
 */
public record Fragment(
        long            sn,
        boolean         reliable,
        boolean         more,
        List<Extension> extensions,
        byte[]          payload) {

    /** Transport-message id byte for FRAGMENT. */
    public static final int ID     = 0x06;
    /** R flag: 1 = reliable channel, 0 = best-effort channel. */
    public static final int FLAG_R = 0x20;
    /** M flag: 1 = another fragment follows; 0 = final fragment of this message. */
    public static final int FLAG_M = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    /** Extension id for transport QoS (Z64, mandatory=true). */
    public static final int EXT_QOS   = 0x01;
    /** Extension id marking the first fragment in a fragmented sequence (Unit, mandatory=false). */
    public static final int EXT_FIRST = 0x02;
    /** Extension id indicating remaining fragments were dropped (Unit, mandatory=false). */
    public static final int EXT_DROP  = 0x03;

    public Fragment {
        if (sn < 0) {
            throw new IllegalArgumentException("sn must be non-negative: " + sn);
        }
        extensions = extensions == null ? List.of() : List.copyOf(extensions);
        payload    = payload    == null ? new byte[0] : payload.clone();
    }

    /** Convenience factory for outbound fragment slices. */
    public static Fragment ofSlice(long sn, boolean reliable, boolean more, boolean first, byte[] slice) {
        List<Extension> exts = first
                ? List.of(Extension.unit(EXT_FIRST, false))
                : List.of();
        return new Fragment(sn, reliable, more, exts, slice);
    }

    public boolean isFirst() {
        for (Extension e : extensions) {
            if (e.id() == EXT_FIRST && e.encoding() == Extension.Encoding.UNIT) return true;
        }
        return false;
    }

    public boolean isDrop() {
        for (Extension e : extensions) {
            if (e.id() == EXT_DROP && e.encoding() == Extension.Encoding.UNIT) return true;
        }
        return false;
    }

    public byte[] encode() {
        WBuf w = new WBuf(payload.length + 12);
        boolean z = !extensions.isEmpty();
        int header = ID
                | (reliable ? FLAG_R : 0)
                | (more ? FLAG_M : 0)
                | (z ? FLAG_Z : 0);
        w.u8(header);
        w.varInt(sn);
        if (z) Extension.writeAll(extensions, w);
        w.bytes(payload);
        return w.toByteArray();
    }

    public static Fragment decode(byte[] data) {
        RBuf r = new RBuf(data);
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Fragment.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        boolean reliable = (header & FLAG_R) != 0;
        boolean more     = (header & FLAG_M) != 0;
        boolean hasZ     = (header & FLAG_Z) != 0;
        long sn = r.varInt();
        List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
        byte[] payload = r.bytes(r.remaining());
        return new Fragment(sn, reliable, more, exts, payload);
    }

    /**
     * Split a large serialized network message into sequential {@link Fragment}s
     * whose encoded wire sizes each fit within {@code maxBatchBytes}.
     *
     * @param networkMsgBytes serialized network message bytes
     * @param maxBatchBytes   maximum encoded size of each Fragment batch (must be &gt;= 32)
     * @param reliable        reliable channel flag
     * @param emitPatchFirst  true to emit {@link #EXT_FIRST} on the first fragment
     * @param nextSnSupplier  sequence-number allocator invoked once per emitted fragment
     * @return ordered list of encoded Fragment batches
     */
    public static List<byte[]> split(
            byte[] networkMsgBytes,
            int maxBatchBytes,
            boolean reliable,
            boolean emitPatchFirst,
            java.util.function.LongSupplier nextSnSupplier) {
        if (maxBatchBytes < 32) {
            throw new IllegalArgumentException("maxBatchBytes must be >= 32: " + maxBatchBytes);
        }
        // Worst-case header overhead: 1B header + 10B varint SN + 2B extensions = 13B; reserve 16B safely.
        int maxPayloadChunk = maxBatchBytes - 16;
        List<byte[]> batches = new ArrayList<>();
        int offset = 0;
        boolean first = true;
        while (offset < networkMsgBytes.length || first) {
            int remaining = networkMsgBytes.length - offset;
            int chunkLen = Math.min(remaining, maxPayloadChunk);
            byte[] slice = new byte[chunkLen];
            System.arraycopy(networkMsgBytes, offset, slice, 0, chunkLen);
            offset += chunkLen;
            boolean more = offset < networkMsgBytes.length;
            long sn = nextSnSupplier.getAsLong();
            Fragment frag = ofSlice(sn, reliable, more, first && emitPatchFirst, slice);
            batches.add(frag.encode());
            first = false;
        }
        return batches;
    }
}
