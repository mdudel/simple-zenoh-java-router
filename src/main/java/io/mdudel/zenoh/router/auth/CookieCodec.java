/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.auth;

import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;

import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;

/**
 * Stateless AES-256-GCM cookie sealer and verifier used between {@code InitAck}
 * and {@code OpenSyn} so the router holds zero per-client memory prior to cookie
 * proof.
 */
public final class CookieCodec {

    private static final int GCM_IV_LEN_BYTES = 12;
    private static final int GCM_TAG_BITS     = 128;

    /** Decoded and authenticated cookie state sealed during {@code InitAck}. */
    public record CookieState(
            ZenohId clientZid,
            WhatAmI whatAmI,
            int     sniByte,
            int     batchSize,
            long    patchVersion,
            long    issuedAtMillis,
            byte[]  authNonce) {

        public CookieState {
            authNonce = authNonce == null ? new byte[0] : authNonce.clone();
        }
    }

    private final SecretKey    secretKey;
    private final SecureRandom random = new SecureRandom();

    public CookieCodec() {
        try {
            KeyGenerator kg = KeyGenerator.getInstance("AES");
            kg.init(256, random);
            this.secretKey = kg.generateKey();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to initialize AES-256 cookie key", e);
        }
    }

    /** Seal {@code state} into an authenticated, encrypted opaque cookie byte array. */
    public byte[] seal(CookieState state) {
        WBuf plain = new WBuf(64);
        plain.u8(state.clientZid().encodedLenNibble());
        plain.bytes(state.clientZid().bytes());
        plain.u8(state.whatAmI().bits);
        plain.u8(state.sniByte() & 0xFF);
        plain.u16le(state.batchSize() & 0xFFFF);
        plain.varInt(state.patchVersion());
        plain.varInt(state.issuedAtMillis());
        plain.lenBytes(state.authNonce());

        byte[] iv = new byte[GCM_IV_LEN_BYTES];
        random.nextBytes(iv);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] ct = cipher.doFinal(plain.toByteArray());
            byte[] out = new byte[GCM_IV_LEN_BYTES + ct.length];
            System.arraycopy(iv, 0, out, 0, GCM_IV_LEN_BYTES);
            System.arraycopy(ct, 0, out, GCM_IV_LEN_BYTES, ct.length);
            return out;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cookie seal failed", e);
        }
    }

    /**
     * Open and authenticate {@code cookieBytes}, rejecting tampered or expired cookies.
     *
     * @param cookieBytes raw cookie echoed in {@code OpenSyn}
     * @param maxAgeMs    maximum allowed cookie age in milliseconds
     * @param nowMillis   current wall-clock time in milliseconds
     * @return verified {@link CookieState}
     * @throws SecurityException if authentication fails or the cookie has expired
     */
    public CookieState open(byte[] cookieBytes, long maxAgeMs, long nowMillis) {
        if (cookieBytes == null || cookieBytes.length <= GCM_IV_LEN_BYTES + 16) {
            throw new SecurityException("Malformed or truncated InitAck cookie");
        }
        byte[] iv = new byte[GCM_IV_LEN_BYTES];
        System.arraycopy(cookieBytes, 0, iv, 0, GCM_IV_LEN_BYTES);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] plain = cipher.doFinal(
                    cookieBytes, GCM_IV_LEN_BYTES, cookieBytes.length - GCM_IV_LEN_BYTES);
            RBuf r = new RBuf(plain);
            int lenNib = r.u8();
            ZenohId zid = ZenohId.readAfterLenNibble(lenNib, r);
            WhatAmI wai = WhatAmI.fromBits(r.u8());
            int sniByte = r.u8();
            int batchSize = r.u16le();
            long patch = r.varInt();
            long issuedAt = r.varInt();
            byte[] authNonce = r.lenBytes();
            if (maxAgeMs > 0 && (nowMillis - issuedAt) > maxAgeMs) {
                throw new SecurityException("InitAck cookie expired");
            }
            return new CookieState(zid, wai, sniByte, batchSize, patch, issuedAt, authNonce);
        } catch (SecurityException se) {
            throw se;
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SecurityException("Invalid InitAck cookie: " + e.getMessage(), e);
        }
    }
}
