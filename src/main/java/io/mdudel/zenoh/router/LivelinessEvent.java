/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

/**
 * Notification emitted to liveliness subscribers when a matching liveliness
 * token is declared ({@link Kind#ALIVE}) or withdrawn/disconnected ({@link Kind#EXPIRED}).
 */
public record LivelinessEvent(Kind kind, String keyExpr) {

    public enum Kind {
        ALIVE,
        EXPIRED
    }
}
