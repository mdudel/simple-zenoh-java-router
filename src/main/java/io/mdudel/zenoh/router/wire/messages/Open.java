/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.Collections;
import java.util.List;

/**
 * The Zenoh transport-level OPEN message ({@code id = 0x02}).
 *
 * <p>Supports full bidirectional encoding and decoding of both {@link OpenSyn}
 * (initiator to responder, {@code A = 0}) and {@link OpenAck} (responder to
 * initiator, {@code A = 1}).</p>
 */
public final class Open {

    /** Transport-message id byte for OPEN. */
    public static final int ID     = 0x02;
    /** A flag: 0 = OpenSyn, 1 = OpenAck. */
    public static final int FLAG_A = 0x20;
    /** T flag: 0 = lease in ms, 1 = lease in seconds. */
    public static final int FLAG_T = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    private Open() {}

    // ---- OpenSyn (initiator -> responder) ------------------------------

    /** Immutable value carrier for an OpenSyn. */
    public record OpenSyn(
            long            leaseMillis,
            long            initialSn,
            byte[]          cookie,
            List<Extension> extensions) {

        public OpenSyn {
            if (leaseMillis < 0) {
                throw new IllegalArgumentException("leaseMillis must be >= 0: " + leaseMillis);
            }
            if (initialSn < 0) {
                throw new IllegalArgumentException("initialSn must be >= 0: " + initialSn);
            }
            if (cookie == null) {
                throw new IllegalArgumentException("cookie is null (must be echoed from InitAck)");
            }
            cookie = cookie.clone();
            extensions = extensions == null ? Collections.emptyList() : List.copyOf(extensions);
        }

        /** Encode this OpenSyn to bytes. Uses T=0 (milliseconds). */
        public byte[] encode() {
            WBuf w = new WBuf(16 + cookie.length);
            boolean z = !extensions.isEmpty();
            int header = ID | (z ? FLAG_Z : 0);
            w.u8(header);
            w.varInt(leaseMillis);
            w.varInt(initialSn);
            w.lenBytes(cookie);
            if (z) Extension.writeAll(extensions, w);
            return w.toByteArray();
        }

        /** Parse an OpenSyn from bytes. Normalises T=1 (seconds) lease values to milliseconds. */
        public static OpenSyn decode(byte[] data) {
            RBuf r = new RBuf(data);
            int header = r.u8();
            int id = header & 0x1F;
            if (id != ID) {
                throw new IllegalArgumentException(
                        "OpenSyn.decode: expected id 0x" + Integer.toHexString(ID)
                                + " got 0x" + Integer.toHexString(id));
            }
            if ((header & FLAG_A) != 0) {
                throw new IllegalArgumentException(
                        "OpenSyn.decode: A flag is set (looks like OpenAck)");
            }
            boolean tSeconds = (header & FLAG_T) != 0;
            boolean hasZ     = (header & FLAG_Z) != 0;

            long rawLease  = r.varInt();
            long leaseMs   = tSeconds ? Math.multiplyExact(rawLease, 1_000L) : rawLease;
            long initialSn = r.varInt();
            byte[] cookie  = r.lenBytes();
            List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();
            return new OpenSyn(leaseMs, initialSn, cookie, exts);
        }
    }

    // ---- OpenAck (responder -> initiator) ------------------------------

    /** Immutable value carrier for the responder's OpenAck reply. */
    public record OpenAck(
            long            lease,
            boolean         leaseInSeconds,
            long            initialSn,
            List<Extension> extensions) {

        public OpenAck {
            if (lease < 0) throw new IllegalArgumentException("lease must be >= 0: " + lease);
            if (initialSn < 0) throw new IllegalArgumentException("initialSn must be >= 0: " + initialSn);
            extensions = extensions == null ? List.of() : List.copyOf(extensions);
        }

        /** Convenience factory using milliseconds (T=0). */
        public static OpenAck ofMillis(long leaseMillis, long initialSn, List<Extension> extensions) {
            return new OpenAck(leaseMillis, false, initialSn, extensions);
        }

        /** Responder's lease normalised to milliseconds. */
        public long leaseMillis() {
            return leaseInSeconds ? lease * 1_000L : lease;
        }

        /** Encode this OpenAck to bytes. */
        public byte[] encode() {
            WBuf w = new WBuf(16);
            boolean z = !extensions.isEmpty();
            int header = ID | FLAG_A | (leaseInSeconds ? FLAG_T : 0) | (z ? FLAG_Z : 0);
            w.u8(header);
            w.varInt(lease);
            w.varInt(initialSn);
            if (z) Extension.writeAll(extensions, w);
            return w.toByteArray();
        }

        /** Parse an OpenAck from bytes. */
        public static OpenAck decode(byte[] data) {
            RBuf r = new RBuf(data);
            int header = r.u8();
            int id = header & 0x1F;
            if (id != ID) {
                throw new IllegalArgumentException(
                        "OpenAck.decode: expected id 0x" + Integer.toHexString(ID)
                                + " got 0x" + Integer.toHexString(id));
            }
            if ((header & FLAG_A) == 0) {
                throw new IllegalArgumentException(
                        "OpenAck.decode: A flag not set - looks like an OpenSyn, not an OpenAck");
            }
            boolean tSeconds = (header & FLAG_T) != 0;
            boolean hasZ     = (header & FLAG_Z) != 0;

            long lease     = r.varInt();
            long initialSn = r.varInt();
            List<Extension> exts = hasZ ? Extension.readAll(r) : List.of();

            return new OpenAck(lease, tSeconds, initialSn, exts);
        }
    }
}
