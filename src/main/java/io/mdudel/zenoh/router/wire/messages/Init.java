/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The Zenoh transport-level INIT message ({@code id = 0x01}).
 *
 * <p>Supports full bidirectional encoding and decoding of both {@link InitSyn}
 * (initiator to responder, {@code A = 0}) and {@link InitAck} (responder to
 * initiator, {@code A = 1}), including optional {@code FLAG_S} sequence-number
 * resolution and batch-size negotiation.</p>
 */
public final class Init {

    /** Transport-message id byte for INIT. */
    public static final int ID     = 0x01;
    /** A flag: 0 = InitSyn (request), 1 = InitAck (response). */
    public static final int FLAG_A = 0x20;
    /** S flag: 1 = size params (SN resolutions + batch size) follow. */
    public static final int FLAG_S = 0x40;
    /** Z flag: 1 = extension chain follows the rest of the fixed body. */
    public static final int FLAG_Z = 0x80;

    /** Default Zenoh 1.x protocol version ({@code 0x09}). */
    public static final int PROTOCOL_VERSION = 0x09;
    /** Default SN/RequestID resolution byte: U32 frame SN (2) | U32 request ID (2 &lt;&lt; 2) = 0x0A. */
    public static final int DEFAULT_RESOLUTION_BYTE = 0x0A;
    /** Default maximum transport batch size in bytes (65535). */
    public static final int DEFAULT_BATCH_SIZE = 65_535;

    /** Extension id for Patch negotiation (Z64, patch version >= 1 enables Fragment First/Drop). */
    public static final int EXT_PATCH = 0x07;
    /** Patch version emitted by Zenoh 1.10.2. */
    public static final long PATCH_CURRENT = 1L;

    private Init() {}

    /** Extract 2-bit FrameSN resolution enum (0=U8, 1=U16, 2=U32, 3=U64) from SNI byte. */
    public static int frameSnResolution(int sniByte) {
        return sniByte < 0 ? 2 : (sniByte & 0x03);
    }

    /** Extract 2-bit RequestID resolution enum (0=U8, 1=U16, 2=U32, 3=U64) from SNI byte. */
    public static int requestIdResolution(int sniByte) {
        return sniByte < 0 ? 2 : ((sniByte >>> 2) & 0x03);
    }

    /** Pack FrameSN and RequestID 2-bit resolution codes into an SNI byte. */
    public static int packResolutionByte(int frameSnRes, int reqIdRes) {
        return ((reqIdRes & 0x03) << 2) | (frameSnRes & 0x03);
    }

    /** Bitmask for sequence numbers or request IDs at the given 2-bit resolution code. */
    public static long resolutionMask(int resBits) {
        return switch (resBits & 0x03) {
            case 0 -> 0xFFL;
            case 1 -> 0xFFFFL;
            case 2 -> 0xFFFFFFFFL;
            default -> -1L;
        };
    }

    // ---- InitSyn (initiator -> responder) ------------------------------

    /** Immutable value carrier for an InitSyn. */
    public record InitSyn(
            int             version,
            WhatAmI         whatAmI,
            ZenohId         zid,
            int             sniByteOrMinus1,
            int             batchSizeOrMinus1,
            List<Extension> extensions) {

        public InitSyn {
            if (version < 0 || version > 0xFF) {
                throw new IllegalArgumentException("version must fit in u8: " + version);
            }
            if (whatAmI == null) throw new IllegalArgumentException("whatAmI is null");
            if (zid == null)     throw new IllegalArgumentException("zid is null");
            if ((sniByteOrMinus1 < 0) != (batchSizeOrMinus1 < 0)) {
                throw new IllegalArgumentException("sniByte and batchSize must both be set or both be -1");
            }
            extensions = extensions == null
                    ? Collections.emptyList()
                    : List.copyOf(extensions);
        }

        /** Convenience constructor omitting size negotiation (S=0). */
        public InitSyn(int version, WhatAmI whatAmI, ZenohId zid, List<Extension> extensions) {
            this(version, whatAmI, zid, -1, -1, extensions);
        }

        /** Convenience: build a client-mode InitSyn with a random ZID and no extensions. */
        public static InitSyn clientDefault(int version) {
            return new InitSyn(version, WhatAmI.CLIENT, ZenohId.random(), List.of());
        }

        /** Encode this InitSyn to bytes. */
        public byte[] encode() {
            WBuf w = new WBuf(32);
            boolean s = sniByteOrMinus1 >= 0;
            boolean z = !extensions.isEmpty();
            int header = ID | (s ? FLAG_S : 0) | (z ? FLAG_Z : 0);
            w.u8(header);
            w.u8(version);
            int lenNibble = zid.encodedLenNibble();
            int lenWai = ((lenNibble & 0x0F) << 4) | (whatAmI.bits & 0x03);
            w.u8(lenWai);
            w.bytes(zid.bytes());
            if (s) {
                w.u8(sniByteOrMinus1 & 0xFF);
                w.u16le(batchSizeOrMinus1 & 0xFFFF);
            }
            if (z) Extension.writeAll(extensions, w);
            return w.toByteArray();
        }

        /** Parse an InitSyn from bytes. Throws if the header id is wrong or A=1. */
        public static InitSyn decode(byte[] data) {
            RBuf r = new RBuf(data);
            int header = r.u8();
            int id = header & 0x1F;
            if (id != ID) {
                throw new IllegalArgumentException(
                        "InitSyn.decode: expected id 0x" + Integer.toHexString(ID)
                                + " got 0x" + Integer.toHexString(id));
            }
            if ((header & FLAG_A) != 0) {
                throw new IllegalArgumentException(
                        "InitSyn.decode: A flag is set (looks like InitAck)");
            }
            boolean hasS = (header & FLAG_S) != 0;
            boolean hasZ = (header & FLAG_Z) != 0;

            int version = r.u8();
            int lenWai  = r.u8();
            int lenNib  = (lenWai >>> 4) & 0x0F;
            WhatAmI wai = WhatAmI.fromBits(lenWai & 0x03);
            ZenohId zid = ZenohId.readAfterLenNibble(lenNib, r);

            int sni       = hasS ? r.u8()    : -1;
            int batchSize = hasS ? r.u16le() : -1;
            List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
            return new InitSyn(version, wai, zid, sni, batchSize, exts);
        }
    }

    // ---- InitAck (responder -> initiator) ------------------------------

    /** Immutable value carrier for the responder's InitAck reply. */
    public record InitAck(
            int             version,
            WhatAmI         whatAmI,
            ZenohId         zid,
            int             sniByteOrMinus1,
            int             batchSizeOrMinus1,
            byte[]          cookie,
            List<Extension> extensions) {

        public InitAck {
            if (version < 0 || version > 0xFF) {
                throw new IllegalArgumentException("version must fit in u8: " + version);
            }
            if (whatAmI == null) throw new IllegalArgumentException("whatAmI is null");
            if (zid == null)     throw new IllegalArgumentException("zid is null");
            if ((sniByteOrMinus1 < 0) != (batchSizeOrMinus1 < 0)) {
                throw new IllegalArgumentException("sniByte and batchSize must both be set or both be -1");
            }
            extensions = extensions == null ? List.of() : List.copyOf(extensions);
            cookie = cookie == null ? new byte[0] : cookie.clone();
        }

        /** Encode this InitAck to bytes. */
        public byte[] encode() {
            WBuf w = new WBuf(32 + cookie.length);
            boolean s = sniByteOrMinus1 >= 0;
            boolean z = !extensions.isEmpty();
            int header = ID | FLAG_A | (s ? FLAG_S : 0) | (z ? FLAG_Z : 0);
            w.u8(header);
            w.u8(version);
            int lenNibble = zid.encodedLenNibble();
            int lenWai = ((lenNibble & 0x0F) << 4) | (whatAmI.bits & 0x03);
            w.u8(lenWai);
            w.bytes(zid.bytes());
            if (s) {
                w.u8(sniByteOrMinus1 & 0xFF);
                w.u16le(batchSizeOrMinus1 & 0xFFFF);
            }
            w.lenBytes(cookie);
            if (z) Extension.writeAll(extensions, w);
            return w.toByteArray();
        }

        /** Parse an InitAck from bytes. Throws if the header id or A flag are wrong. */
        public static InitAck decode(byte[] data) {
            RBuf r = new RBuf(data);
            int header = r.u8();
            int id     = header & 0x1F;
            if (id != ID) {
                throw new IllegalArgumentException(
                        "InitAck.decode: expected id 0x" + Integer.toHexString(ID)
                                + " got 0x" + Integer.toHexString(id));
            }
            if ((header & FLAG_A) == 0) {
                throw new IllegalArgumentException(
                        "InitAck.decode: A flag not set - looks like an InitSyn, not an InitAck");
            }
            boolean hasS = (header & FLAG_S) != 0;
            boolean hasZ = (header & FLAG_Z) != 0;

            int version = r.u8();
            int lenWai  = r.u8();
            int lenNib  = (lenWai >>> 4) & 0x0F;
            WhatAmI wai = WhatAmI.fromBits(lenWai & 0x03);
            ZenohId zid = ZenohId.readAfterLenNibble(lenNib, r);

            int sni       = hasS ? r.u8()    : -1;
            int batchSize = hasS ? r.u16le() : -1;

            byte[] cookie = r.lenBytes();
            List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();

            return new InitAck(version, wai, zid, sni, batchSize, cookie, exts);
        }
    }

    static List<Extension> copy(List<Extension> in) {
        return in == null ? List.of() : new ArrayList<>(in);
    }
}
