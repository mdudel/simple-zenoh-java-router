/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire;

/**
 * Target queryable selection policy carried on {@code Request} extension {@code 0x04}.
 */
public enum QueryTarget {
    BEST_MATCHING(0),
    ALL(1),
    ALL_COMPLETE(2);

    public static final QueryTarget DEFAULT = BEST_MATCHING;

    public final int wireValue;

    QueryTarget(int wireValue) {
        this.wireValue = wireValue;
    }

    public boolean isDefault() {
        return this == DEFAULT;
    }

    public static QueryTarget fromWire(long v) {
        if (v == 0L) return BEST_MATCHING;
        if (v == 1L) return ALL;
        if (v == 2L) return ALL_COMPLETE;
        throw new IllegalArgumentException("Unknown QueryTarget wire value: " + v);
    }
}
