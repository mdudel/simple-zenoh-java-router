/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.ZenohId;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Monotonic Hybrid Logical Clock (NTP64 format) used by the router to stamp
 * untimestamped samples and hop-by-hop {@code TimestampStack} records.
 */
public final class HlcClock {

    private final ZenohId    zid;
    private final AtomicLong lastNtp64 = new AtomicLong(0L);

    public HlcClock(ZenohId zid) {
        this.zid = Objects.requireNonNull(zid, "zid");
    }

    /** Produce a strictly increasing NTP64 {@link Timestamp} tagged with this router's ZID. */
    public Timestamp now() {
        long millis = System.currentTimeMillis();
        long secs = millis / 1_000L;
        long remMs = millis % 1_000L;
        long frac = (remMs << 32) / 1_000L;
        long candidate = (secs << 32) | (frac & 0xFFFFFFFFL);

        while (true) {
            long prev = lastNtp64.get();
            long next = Long.compareUnsigned(candidate, prev) > 0 ? candidate : (prev + 1L);
            if (lastNtp64.compareAndSet(prev, next)) {
                return new Timestamp(next, zid);
            }
        }
    }

    /** Observe an external timestamp to keep local HLC monotonic with causal inputs. */
    public void observe(Timestamp incoming) {
        if (incoming == null) return;
        long ext = incoming.ntp64();
        while (true) {
            long prev = lastNtp64.get();
            if (Long.compareUnsigned(ext, prev) <= 0) return;
            if (lastNtp64.compareAndSet(prev, ext)) return;
        }
    }
}
