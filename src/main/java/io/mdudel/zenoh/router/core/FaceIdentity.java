/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;

import java.security.cert.X509Certificate;
import java.util.Optional;

/**
 * Authenticated identity and transport metadata for a connected Zenoh {@link Face}
 * (remote client/peer, local in-JVM session, or outbound upstream bridge).
 */
public record FaceIdentity(
        long            faceId,
        ZenohId         zid,
        WhatAmI         whatAmI,
        String          remoteAddress,
        String          localLocator,
        X509Certificate peerCertificate,
        boolean         local,
        boolean         bridge) {

    /** Return the verified mTLS X.509 client/peer certificate if present. */
    public Optional<X509Certificate> peerCertificateOpt() {
        return Optional.ofNullable(peerCertificate);
    }

    /** Return the verified RFC 2253 X.509 Subject DN when authenticated over mTLS. */
    public Optional<String> peerSubjectDn() {
        return peerCertificate == null
                ? Optional.empty()
                : Optional.of(peerCertificate.getSubjectX500Principal().getName());
    }
}
