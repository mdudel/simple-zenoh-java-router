/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.KeyExpr;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Init;
import io.mdudel.zenoh.router.wire.messages.Put;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;

/**
 * Virtual Zenoh admin space responder serving router diagnostics as JSON under
 * {@code @/<routerZid>/router} and {@code @/<routerZid>/router/**}.
 */
public final class AdminSpace {

    public static final String ROUTER_SOFTWARE_VERSION = "1.10.2-purejava";

    /** One synthesized admin-space key-value reply. */
    public record AdminEntry(String keyExpr, Put put) {}

    private final ZenohId                routerZid;
    private final long                   startedAtMillis;
    private final KeyExpr                rootKey;
    private final KeyExpr                facesKey;
    private final KeyExpr                subscribersKey;
    private final KeyExpr                queryablesKey;
    private final KeyExpr                tokensKey;
    private final KeyExpr                metricsKey;
    private final Supplier<List<String>> locatorsSupplier;

    public AdminSpace(ZenohId routerZid, Supplier<List<String>> locatorsSupplier) {
        this.routerZid        = routerZid;
        this.startedAtMillis  = System.currentTimeMillis();
        this.locatorsSupplier = locatorsSupplier;
        String base = "@/" + routerZid.toHex() + "/router";
        this.rootKey        = KeyExpr.of(base);
        this.facesKey       = KeyExpr.of(base + "/faces");
        this.subscribersKey = KeyExpr.of(base + "/subscribers");
        this.queryablesKey  = KeyExpr.of(base + "/queryables");
        this.tokensKey      = KeyExpr.of(base + "/tokens");
        this.metricsKey     = KeyExpr.of(base + "/metrics");
    }

    public KeyExpr rootKeyExpr() {
        return rootKey;
    }

    public KeyExpr subtreeKeyExpr() {
        return KeyExpr.of(rootKey.value() + "/**");
    }

    /** True if {@code selector} intersects any admin key owned by this router. */
    public boolean matches(KeyExpr selector) {
        return selector.intersects(rootKey) || selector.intersects(subtreeKeyExpr());
    }

    /** Evaluate {@code selector} and synthesize matching JSON admin entries. */
    public List<AdminEntry> query(
            KeyExpr selector,
            Collection<Face> faces,
            Collection<RoutingEngine.SubscriberRecord> subscribers,
            Collection<RoutingEngine.QueryableRecord> queryables,
            Collection<RoutingEngine.TokenRecord> tokens,
            RoutingEngine.MetricsSnapshot metrics,
            int storedKeys) {
        List<AdminEntry> out = new ArrayList<>(6);
        if (selector.intersects(rootKey)) {
            out.add(new AdminEntry(rootKey.value(), Put.ofJson(
                    buildOverviewJson(faces, subscribers, queryables, tokens, metrics, storedKeys))));
        }
        if (selector.intersects(facesKey)) {
            out.add(new AdminEntry(facesKey.value(), Put.ofJson(buildFacesJson(faces))));
        }
        if (selector.intersects(subscribersKey)) {
            out.add(new AdminEntry(subscribersKey.value(), Put.ofJson(buildSubscribersJson(subscribers))));
        }
        if (selector.intersects(queryablesKey)) {
            out.add(new AdminEntry(queryablesKey.value(), Put.ofJson(buildQueryablesJson(queryables))));
        }
        if (selector.intersects(tokensKey)) {
            out.add(new AdminEntry(tokensKey.value(), Put.ofJson(buildTokensJson(tokens))));
        }
        if (selector.intersects(metricsKey)) {
            out.add(new AdminEntry(metricsKey.value(), Put.ofJson(buildMetricsJson(metrics, storedKeys))));
        }
        return out;
    }

    private String buildOverviewJson(
            Collection<Face> faces,
            Collection<RoutingEngine.SubscriberRecord> subscribers,
            Collection<RoutingEngine.QueryableRecord> queryables,
            Collection<RoutingEngine.TokenRecord> tokens,
            RoutingEngine.MetricsSnapshot metrics,
            int storedKeys) {
        long uptimeMs = Math.max(0L, System.currentTimeMillis() - startedAtMillis);
        StringBuilder sb = new StringBuilder(512);
        sb.append('{');
        field(sb, "zid", routerZid.toHex()).append(',');
        field(sb, "version", ROUTER_SOFTWARE_VERSION).append(',');
        sb.append("\"protocolVersion\":").append(Init.PROTOCOL_VERSION).append(',');
        sb.append("\"uptimeMs\":").append(uptimeMs).append(',');
        sb.append("\"locators\":[");
        List<String> locs = locatorsSupplier.get();
        for (int i = 0; i < locs.size(); i++) {
            if (i > 0) sb.append(',');
            quote(sb, locs.get(i));
        }
        sb.append("],");
        sb.append("\"sessionsCount\":").append(faces.size()).append(',');
        sb.append("\"subscribersCount\":").append(subscribers.size()).append(',');
        sb.append("\"queryablesCount\":").append(queryables.size()).append(',');
        sb.append("\"tokensCount\":").append(tokens.size()).append(',');
        sb.append("\"storedKeysCount\":").append(storedKeys).append(',');
        sb.append("\"metrics\":").append(buildMetricsJson(metrics, storedKeys));
        sb.append('}');
        return sb.toString();
    }

    private static String buildFacesJson(Collection<Face> faces) {
        StringBuilder sb = new StringBuilder(256);
        sb.append('[');
        boolean first = true;
        for (Face f : faces) {
            FaceIdentity id = f.identity();
            if (id == null) continue;
            if (!first) sb.append(',');
            first = false;
            sb.append('{');
            sb.append("\"faceId\":").append(f.faceId()).append(',');
            field(sb, "zid", id.zid().toHex()).append(',');
            field(sb, "whatAmI", id.whatAmI().name().toLowerCase()).append(',');
            field(sb, "remoteAddress", id.remoteAddress()).append(',');
            field(sb, "localLocator", id.localLocator()).append(',');
            sb.append("\"local\":").append(id.local()).append(',');
            sb.append("\"bridge\":").append(id.bridge()).append(',');
            sb.append("\"rxBytes\":").append(f.rxBytes()).append(',');
            sb.append("\"txBytes\":").append(f.txBytes());
            id.peerSubjectDn().ifPresent(dn -> {
                sb.append(',');
                field(sb, "tlsSubject", dn);
            });
            sb.append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    private static String buildSubscribersJson(Collection<RoutingEngine.SubscriberRecord> subs) {
        StringBuilder sb = new StringBuilder(128);
        sb.append('[');
        boolean first = true;
        for (RoutingEngine.SubscriberRecord s : subs) {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"routerId\":").append(s.routerId())
              .append(",\"faceId\":").append(s.face().faceId()).append(',');
            field(sb, "keyExpr", s.keyExpr().value()).append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    private static String buildQueryablesJson(Collection<RoutingEngine.QueryableRecord> qbls) {
        StringBuilder sb = new StringBuilder(128);
        sb.append('[');
        boolean first = true;
        for (RoutingEngine.QueryableRecord q : qbls) {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"routerId\":").append(q.routerId())
              .append(",\"faceId\":").append(q.face().faceId())
              .append(",\"complete\":").append(q.info().complete())
              .append(",\"distance\":").append(q.info().distance()).append(',');
            field(sb, "keyExpr", q.keyExpr().value()).append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    private static String buildTokensJson(Collection<RoutingEngine.TokenRecord> tokens) {
        StringBuilder sb = new StringBuilder(128);
        sb.append('[');
        boolean first = true;
        for (RoutingEngine.TokenRecord t : tokens) {
            if (!first) sb.append(',');
            first = false;
            sb.append("{\"routerId\":").append(t.routerId())
              .append(",\"faceId\":").append(t.face().faceId()).append(',');
            field(sb, "keyExpr", t.keyExpr().value()).append('}');
        }
        sb.append(']');
        return sb.toString();
    }

    private static String buildMetricsJson(RoutingEngine.MetricsSnapshot m, int storedKeys) {
        return "{\"routedPuts\":" + m.routedPuts()
                + ",\"routedDeletes\":" + m.routedDeletes()
                + ",\"routedQueries\":" + m.routedQueries()
                + ",\"aclDenials\":" + m.aclDenials()
                + ",\"storedKeys\":" + storedKeys + "}";
    }

    private static StringBuilder field(StringBuilder sb, String key, String val) {
        quote(sb, key).append(':');
        return quote(sb, val == null ? "" : val);
    }

    private static StringBuilder quote(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"'  -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb;
    }
}
