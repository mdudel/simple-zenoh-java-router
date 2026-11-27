/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.auth;

import io.mdudel.zenoh.router.session.SessionException;
import io.mdudel.zenoh.router.transport.PemLoader;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import javax.crypto.Cipher;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.RSAPublicKeySpec;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Server-side Zenoh 1.x RSA PKCS#1 v1.5 pubkey transport authenticator
 * (responder counterpart to {@link ZenohRsaAuthenticator}).
 *
 * <p>Stateless across {@code InitSyn} and {@code OpenSyn}: the 32-byte random
 * challenge nonce generated during {@code InitSyn} is returned to the caller so
 * {@link CookieCodec} can seal it inside the encrypted {@code InitAck} cookie.</p>
 */
public final class ZenohRsaServerAuthenticator {

    private static final int NONCE_LEN_BYTES = 32;

    /** Challenge produced on {@code InitSyn}: extension to include in {@code InitAck} plus raw nonce to seal in cookie. */
    public record InitChallenge(Extension initAckAuthExtension, byte[] rawNonce) {
        public InitChallenge {
            rawNonce = rawNonce.clone();
        }
    }

    private final RSAPublicKey                      routerPublicKey;
    private final RSAPrivateKey                     routerPrivateKey;
    private final Set<ZenohRsaAuthenticator.RsaIdentity> trustedClients;
    private final SecureRandom                      random = new SecureRandom();

    public ZenohRsaServerAuthenticator(
            Path routerPublicKeyPath,
            Path routerPrivateKeyPath,
            Path... trustedClientPublicKeys) throws IOException {
        this(
                asRsaPublic(PemLoader.readPublicKey(routerPublicKeyPath), routerPublicKeyPath),
                asRsaPrivate(PemLoader.readPrivateKey(routerPrivateKeyPath), routerPrivateKeyPath),
                loadTrusted(trustedClientPublicKeys),
                true);
    }

    public ZenohRsaServerAuthenticator(
            RSAPublicKey routerPublicKey,
            RSAPrivateKey routerPrivateKey,
            Set<RSAPublicKey> trustedClientKeys) {
        this(
                routerPublicKey,
                routerPrivateKey,
                toIdentities(trustedClientKeys),
                true);
    }

    private ZenohRsaServerAuthenticator(
            RSAPublicKey routerPublicKey,
            RSAPrivateKey routerPrivateKey,
            Set<ZenohRsaAuthenticator.RsaIdentity> trustedClients,
            boolean internalMarker) {
        this.routerPublicKey  = Objects.requireNonNull(routerPublicKey, "routerPublicKey");
        this.routerPrivateKey = Objects.requireNonNull(routerPrivateKey, "routerPrivateKey");
        if (!routerPublicKey.getModulus().equals(routerPrivateKey.getModulus())) {
            throw new IllegalArgumentException("Router RSA public/private keys do not match");
        }
        this.trustedClients = Set.copyOf(trustedClients);
    }

    /**
     * Validate client RSA public key in {@code InitSyn} extensions and generate
     * the encrypted challenge for {@code InitAck}.
     */
    public InitChallenge verifyInitSynAndCreateChallenge(List<Extension> initSynExtensions)
            throws SessionException {
        byte[] payload = extractInnerPayload(initSynExtensions, "InitSyn", Extension.Encoding.ZBUF);
        try {
            RBuf r = new RBuf(payload);
            BigInteger clientMod = ZenohRsaAuthenticator.fromLittleEndian(r.lenBytes());
            BigInteger clientExp = ZenohRsaAuthenticator.fromLittleEndian(r.lenBytes());
            if (r.hasMore()) {
                throw new IllegalArgumentException("Trailing bytes in InitSyn RSA pubkey payload");
            }
            if (!trustedClients.isEmpty()
                    && !trustedClients.contains(new ZenohRsaAuthenticator.RsaIdentity(clientMod, clientExp))) {
                throw new SessionException("Client RSA public key is not in trusted allowlist");
            }
            RSAPublicKey clientPub = (RSAPublicKey) KeyFactory.getInstance("RSA")
                    .generatePublic(new RSAPublicKeySpec(clientMod, clientExp));

            byte[] nonce = new byte[NONCE_LEN_BYTES];
            random.nextBytes(nonce);

            Cipher encrypt = Cipher.getInstance("RSA/ECB/PKCS1Padding");
            encrypt.init(Cipher.ENCRYPT_MODE, clientPub, random);
            byte[] encryptedForClient = encrypt.doFinal(nonce);

            WBuf ackInner = new WBuf(512);
            ackInner.lenBytes(ZenohRsaAuthenticator.toLittleEndian(routerPublicKey.getModulus()));
            ackInner.lenBytes(ZenohRsaAuthenticator.toLittleEndian(routerPublicKey.getPublicExponent()));
            ackInner.lenBytes(encryptedForClient);

            Extension ext = outerAuth(innerMechanism(
                    Extension.zbuf(ZenohRsaAuthenticator.PUBKEY_AUTH_ID, false, ackInner.toByteArray())));
            return new InitChallenge(ext, nonce);
        } catch (SessionException se) {
            throw se;
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SessionException("Server RSA InitSyn authentication failed: " + e.getMessage(), e);
        }
    }

    /**
     * Verify the client's encrypted nonce response in {@code OpenSyn} against the
     * {@code expectedNonce} recovered from the verified {@code InitAck} cookie, and
     * return the {@code OpenAck} acknowledgment extension.
     */
    public Extension verifyOpenSynAndCreateAck(List<Extension> openSynExtensions, byte[] expectedNonce)
            throws SessionException {
        if (expectedNonce == null || expectedNonce.length != NONCE_LEN_BYTES) {
            throw new SessionException("Missing RSA challenge nonce in verified cookie");
        }
        byte[] payload = extractInnerPayload(openSynExtensions, "OpenSyn", Extension.Encoding.ZBUF);
        try {
            RBuf r = new RBuf(payload);
            byte[] encryptedForRouter = r.lenBytes();
            if (r.hasMore()) {
                throw new IllegalArgumentException("Trailing bytes in OpenSyn RSA response");
            }
            Cipher decrypt = Cipher.getInstance("RSA/ECB/PKCS1Padding");
            decrypt.init(Cipher.DECRYPT_MODE, routerPrivateKey);
            byte[] recovered = decrypt.doFinal(encryptedForRouter);
            if (!MessageDigest.isEqual(recovered, expectedNonce)) {
                throw new SessionException("RSA challenge-response nonce mismatch");
            }
            return outerAuth(innerMechanism(
                    Extension.unit(ZenohRsaAuthenticator.PUBKEY_AUTH_ID, false)));
        } catch (SessionException se) {
            throw se;
        } catch (GeneralSecurityException | RuntimeException e) {
            throw new SessionException("Server RSA OpenSyn verification failed: " + e.getMessage(), e);
        }
    }

    private static Extension outerAuth(byte[] innerBytes) {
        return Extension.zbuf(ZenohRsaAuthenticator.OUTER_AUTH_ID, false, innerBytes);
    }

    private static byte[] innerMechanism(Extension mech) {
        WBuf w = new WBuf(mech.encoding() == Extension.Encoding.ZBUF ? 512 : 8);
        w.varInt(1);
        Extension.writeAll(List.of(mech), w);
        return w.toByteArray();
    }

    private static byte[] extractInnerPayload(
            List<Extension> exts, String phase, Extension.Encoding expected) throws SessionException {
        Extension outer = exts.stream()
                .filter(e -> e.id() == ZenohRsaAuthenticator.OUTER_AUTH_ID
                        && e.encoding() == Extension.Encoding.ZBUF)
                .findFirst()
                .orElseThrow(() -> new SessionException(phase + " missing Zenoh RSA auth extension"));
        try {
            RBuf list = new RBuf(outer.asZBuf());
            long count = list.varInt();
            if (count < 1 || count > 16) {
                throw new IllegalArgumentException("Invalid auth mechanism count: " + count);
            }
            List<Extension> mechs = Extension.readAll(list);
            if (mechs.size() != count || list.hasMore()) {
                throw new IllegalArgumentException("Malformed auth mechanism list");
            }
            Extension pubkey = mechs.stream()
                    .filter(e -> e.id() == ZenohRsaAuthenticator.PUBKEY_AUTH_ID)
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("Missing RSA pubkey mechanism"));
            if (pubkey.encoding() != expected) {
                throw new IllegalArgumentException("Unexpected RSA auth encoding: " + pubkey.encoding());
            }
            return expected == Extension.Encoding.ZBUF ? pubkey.asZBuf() : new byte[0];
        } catch (IllegalArgumentException e) {
            throw new SessionException("Invalid auth extension in " + phase + ": " + e.getMessage(), e);
        }
    }

    private static Set<ZenohRsaAuthenticator.RsaIdentity> toIdentities(Set<RSAPublicKey> keys) {
        Set<ZenohRsaAuthenticator.RsaIdentity> out = new HashSet<>();
        if (keys == null) return out;
        for (RSAPublicKey k : keys) {
            out.add(new ZenohRsaAuthenticator.RsaIdentity(k.getModulus(), k.getPublicExponent()));
        }
        return out;
    }

    private static Set<ZenohRsaAuthenticator.RsaIdentity> loadTrusted(Path[] paths) throws IOException {
        Set<ZenohRsaAuthenticator.RsaIdentity> out = new HashSet<>();
        if (paths == null) return out;
        for (Path p : paths) {
            RSAPublicKey k = asRsaPublic(PemLoader.readPublicKey(Objects.requireNonNull(p)), p);
            out.add(new ZenohRsaAuthenticator.RsaIdentity(k.getModulus(), k.getPublicExponent()));
        }
        return out;
    }

    private static RSAPublicKey asRsaPublic(PublicKey key, Path src) throws IOException {
        if (key instanceof RSAPublicKey rsa) return rsa;
        throw new IOException("Expected RSA public key: " + src);
    }

    private static RSAPrivateKey asRsaPrivate(PrivateKey key, Path src) throws IOException {
        if (key instanceof RSAPrivateKey rsa) return rsa;
        throw new IOException("Expected RSA private key: " + src);
    }
}
