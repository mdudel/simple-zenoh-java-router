/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Put;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Optional built-in in-memory storage and late-joiner cache.
 *
 * <p>Retains the latest {@link Put} sample per concrete key matching any
 * configured storage {@link KeyExpr} selector, honors {@link Del} removals with
 * HLC timestamp ordering, and answers incoming {@code Query} requests directly
 * inside the router.</p>
 */
public final class InMemoryStorage {

    /** Stored key-value entry returned on storage queries. */
    public record StoredEntry(String keyExpr, Put put) {}

    private record Cell(Put put, Timestamp timestamp, boolean deleted) {}

    private final List<KeyExpr>             selectors = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, Cell> store = new ConcurrentHashMap<>();

    public void addSelector(KeyExpr selector) {
        if (selector != null && !selectors.contains(selector)) {
            selectors.add(selector);
        }
    }

    public List<KeyExpr> selectors() {
        return List.copyOf(selectors);
    }

    public boolean isEmptyConfig() {
        return selectors.isEmpty();
    }

    /** True if any configured storage selector intersects {@code querySelector}. */
    public boolean intersectsQuery(KeyExpr querySelector) {
        for (KeyExpr s : selectors) {
            if (s.intersects(querySelector)) return true;
        }
        return false;
    }

    /** True if {@code querySelector} is completely covered by a single concrete or wildcard storage selector. */
    public boolean coversCompletely(KeyExpr querySelector) {
        for (KeyExpr s : selectors) {
            if (s.value().equals("**") || s.equals(querySelector)) return true;
        }
        return false;
    }

    /** Record an inbound {@link Put} if its key matches at least one configured storage selector. */
    public void onPut(String fullKeyExpr, Put put) {
        if (selectors.isEmpty()) return;
        KeyExpr incomingKe = KeyExpr.of(fullKeyExpr);
        boolean matched = false;
        for (KeyExpr sel : selectors) {
            if (sel.intersects(incomingKe)) {
                matched = true;
                break;
            }
        }
        if (!matched) return;

        store.compute(fullKeyExpr, (k, existing) -> {
            if (existing != null && existing.timestamp() != null && put.timestamp() != null) {
                if (compareTimestamps(put.timestamp(), existing.timestamp()) < 0) {
                    return existing;
                }
            }
            return new Cell(put, put.timestamp(), false);
        });
    }

    /** Apply an inbound {@link Del} against stored keys matching {@code keyOrPattern}. */
    public void onDel(String keyOrPattern, Del del) {
        if (selectors.isEmpty() || store.isEmpty()) return;
        KeyExpr delKe = KeyExpr.of(keyOrPattern);
        if (delKe.isConcrete()) {
            applyDeleteToKey(keyOrPattern, del.timestamp());
        } else {
            for (String k : store.keySet()) {
                if (delKe.matches(k)) {
                    applyDeleteToKey(k, del.timestamp());
                }
            }
        }
    }

    private void applyDeleteToKey(String key, Timestamp delTs) {
        store.computeIfPresent(key, (k, existing) -> {
            if (existing.timestamp() != null && delTs != null) {
                if (compareTimestamps(delTs, existing.timestamp()) < 0) {
                    return existing;
                }
            }
            return delTs != null ? new Cell(null, delTs, true) : null;
        });
    }

    /** Return all live {@link StoredEntry} records matching {@code queryKeyExpr}. */
    public List<StoredEntry> query(KeyExpr queryKeyExpr) {
        if (selectors.isEmpty() || store.isEmpty()) return List.of();
        List<StoredEntry> hits = new ArrayList<>();
        for (Map.Entry<String, Cell> e : store.entrySet()) {
            Cell c = e.getValue();
            if (c == null || c.deleted() || c.put() == null) continue;
            if (queryKeyExpr.intersects(KeyExpr.of(e.getKey()))) {
                hits.add(new StoredEntry(e.getKey(), c.put()));
            }
        }
        return hits;
    }

    public int liveKeyCount() {
        int n = 0;
        for (Cell c : store.values()) {
            if (c != null && !c.deleted() && c.put() != null) n++;
        }
        return n;
    }

    private static int compareTimestamps(Timestamp a, Timestamp b) {
        int cmp = Long.compareUnsigned(a.ntp64(), b.ntp64());
        if (cmp != 0) return cmp;
        return Arrays.compareUnsigned(a.id().bytes(), b.id().bytes());
    }
}
