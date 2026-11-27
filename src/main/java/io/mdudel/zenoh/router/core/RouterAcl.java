/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

/**
 * Pluggable Access Control List (ACL) policy evaluated on router operations.
 *
 * <p>Implementations may inspect {@link FaceIdentity#peerCertificateOpt()},
 * {@link FaceIdentity#peerSubjectDn()}, {@link FaceIdentity#zid()},
 * {@link FaceIdentity#local()}, or network addresses to authorize or deny
 * specific key expressions.</p>
 */
@FunctionalInterface
public interface RouterAcl {

    enum Action {
        PUBLISH,
        DELETE,
        SUBSCRIBE,
        DECLARE_QUERYABLE,
        QUERY,
        DECLARE_TOKEN,
        INTEREST
    }

    /**
     * Return {@code true} if {@code identity} is permitted to perform {@code action}
     * on {@code keyExpr} (which may be {@code "**"} for unrestricted interests).
     */
    boolean allow(FaceIdentity identity, Action action, String keyExpr);

    /** Permissive default ACL allowing all operations. */
    static RouterAcl allowAll() {
        return (identity, action, keyExpr) -> true;
    }
}
