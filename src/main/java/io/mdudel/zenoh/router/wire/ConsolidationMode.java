/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire;

/**
 * Zenoh query consolidation modes (wire values {@code 0..3} in {@code Query} and {@code Reply}).
 */
public enum ConsolidationMode {
    AUTO(0),
    NONE(1),
    MONOTONIC(2),
    LATEST(3);

    public static final ConsolidationMode DEFAULT = AUTO;

    public final int wireValue;

    ConsolidationMode(int wireValue) {
        this.wireValue = wireValue;
    }

    public boolean isDefault() {
        return this == DEFAULT;
    }

    /** Decode wire varint value; unknown values fall back to {@link #AUTO} per reference codec. */
    public static ConsolidationMode fromWire(long v) {
        if (v == 0L) return AUTO;
        if (v == 1L) return NONE;
        if (v == 2L) return MONOTONIC;
        if (v == 3L) return LATEST;
        return AUTO;
    }
}
