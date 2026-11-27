/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KeyExprVerbatimAndWildcardTest {

    @Test
    void verbatimAtChunksDoNotMatchUserWildcards() {
        KeyExpr adminRoot = KeyExpr.of("@/0102030405060708/router");
        KeyExpr adminSub  = KeyExpr.of("@/0102030405060708/router/faces");
        KeyExpr midAt     = KeyExpr.of("demo/@internal/state");

        assertFalse(KeyExpr.of("**").intersects(adminRoot));
        assertFalse(KeyExpr.of("**").intersects(adminSub));
        assertFalse(KeyExpr.of("**").intersects(midAt));
        assertFalse(KeyExpr.of("*").intersects(KeyExpr.of("@chunk")));
        assertFalse(KeyExpr.of("$*").intersects(KeyExpr.of("@chunk")));
        assertFalse(KeyExpr.of("demo/*/state").intersects(midAt));
        assertFalse(KeyExpr.of("demo/**/state").intersects(midAt));
    }

    @Test
    void explicitAtExpressionsMatchAdminSpaceCleanly() {
        KeyExpr adminRoot = KeyExpr.of("@/0102030405060708/router");
        KeyExpr adminSub  = KeyExpr.of("@/0102030405060708/router/metrics");

        assertTrue(KeyExpr.of("@/**").intersects(adminRoot));
        assertTrue(KeyExpr.of("@/**").intersects(adminSub));
        assertTrue(KeyExpr.of("@/*/router").intersects(adminRoot));
        assertTrue(KeyExpr.of("@/*/router/**").intersects(adminRoot));
        assertTrue(KeyExpr.of("@/*/router/**").intersects(adminSub));
        assertTrue(KeyExpr.of("@/0102030405060708/router").matches("@/0102030405060708/router"));
    }

    @Test
    void standardWildcardIntersectionsRemainSymmetric() {
        KeyExpr a = KeyExpr.of("robot/*/joint$*/pos");
        KeyExpr b = KeyExpr.of("robot/arm1/joint3/pos");
        KeyExpr c = KeyExpr.of("**/pos");

        assertTrue(a.intersects(b));
        assertTrue(b.intersects(a));
        assertTrue(a.intersects(c));
        assertTrue(c.intersects(a));
    }
}
