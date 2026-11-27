/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.cli;

import io.mdudel.zenoh.router.ZenohRouter;
import io.mdudel.zenoh.router.bridge.UpstreamBridgeConfig;
import io.mdudel.zenoh.router.scouting.RouterScoutResponder;
import io.mdudel.zenoh.router.transport.TlsConfig;
import io.mdudel.zenoh.router.wire.ZenohId;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Standalone command-line entry point for {@link ZenohRouter}.
 */
public final class ZenohJavaRouterMain {

    private ZenohJavaRouterMain() {}

    public static void main(String[] args) throws Exception {
        ZenohRouter.Builder builder = parseArgs(args);
        if (builder == null) {
            return; // --help printed
        }
        CountDownLatch stopLatch = new CountDownLatch(1);
        try (ZenohRouter router = builder.build().start()) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                router.close();
                stopLatch.countDown();
            }, "zenoh-router-shutdown"));

            System.out.println("Pure-Java Zenoh Router started");
            System.out.println("  ZID:       " + router.zid().toHex());
            System.out.println("  Listeners: " + router.boundLocators());
            if (router.boundScoutPort() > 0) {
                System.out.println("  Scouting:  UDP port " + router.boundScoutPort());
            }
            if (!router.bridges().isEmpty()) {
                System.out.println("  Bridges:   " + router.bridges().size() + " outbound upstream connector(s)");
            }
            System.out.println("  Admin key: @/" + router.zid().toHex() + "/router");
            stopLatch.await();
        }
    }

    /** Parse CLI flags and optional {@code .properties} file into a configured {@link ZenohRouter.Builder}. */
    public static ZenohRouter.Builder parseArgs(String[] args) throws IOException {
        List<String> listens = new ArrayList<>();
        List<String> connects = new ArrayList<>();
        List<String> storages = new ArrayList<>();
        String zidHex = null;

        Path serverCert = null;
        Path serverKey = null;
        Path serverCa = null;
        boolean needClientAuth = false;
        boolean wantClientAuth = false;

        Path bridgeCert = null;
        Path bridgeKey = null;
        Path bridgeCa = null;
        boolean bridgeTrustAll = false;

        boolean scouting = true;
        int scoutPort = RouterScoutResponder.DEFAULT_SCOUT_PORT;
        boolean adminSpace = true;
        boolean timestamping = true;

        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "-h", "--help" -> {
                    printUsage();
                    return null;
                }
                case "-c", "--config" -> {
                    Properties props = new Properties();
                    try (InputStream in = Files.newInputStream(Path.of(requireNext(args, ++i, a)))) {
                        props.load(in);
                    }
                    applyProperties(props, listens, connects, storages);
                    if (props.containsKey("zid")) zidHex = props.getProperty("zid").trim();
                    if (props.containsKey("tls.cert")) serverCert = Path.of(props.getProperty("tls.cert").trim());
                    if (props.containsKey("tls.key")) serverKey = Path.of(props.getProperty("tls.key").trim());
                    if (props.containsKey("tls.ca")) serverCa = Path.of(props.getProperty("tls.ca").trim());
                    if ("true".equalsIgnoreCase(props.getProperty("tls.mtls"))) needClientAuth = true;
                    if ("false".equalsIgnoreCase(props.getProperty("scouting"))) scouting = false;
                    if ("false".equalsIgnoreCase(props.getProperty("adminSpace"))) adminSpace = false;
                }
                case "-l", "--listen" -> listens.add(requireNext(args, ++i, a));
                case "-e", "--connect" -> connects.add(requireNext(args, ++i, a));
                case "--storage" -> storages.add(requireNext(args, ++i, a));
                case "--zid" -> zidHex = requireNext(args, ++i, a);
                case "--tls-cert" -> serverCert = Path.of(requireNext(args, ++i, a));
                case "--tls-key" -> serverKey = Path.of(requireNext(args, ++i, a));
                case "--tls-ca" -> serverCa = Path.of(requireNext(args, ++i, a));
                case "--mtls" -> needClientAuth = true;
                case "--want-client-auth" -> wantClientAuth = true;
                case "--connect-tls-cert" -> bridgeCert = Path.of(requireNext(args, ++i, a));
                case "--connect-tls-key" -> bridgeKey = Path.of(requireNext(args, ++i, a));
                case "--connect-tls-ca" -> bridgeCa = Path.of(requireNext(args, ++i, a));
                case "--connect-trust-all-servers" -> bridgeTrustAll = true;
                case "--no-multicast-scouting" -> scouting = false;
                case "--scout-port" -> scoutPort = Integer.parseInt(requireNext(args, ++i, a));
                case "--no-admin-space" -> adminSpace = false;
                case "--no-timestamping" -> timestamping = false;
                default -> throw new IllegalArgumentException("Unknown CLI option: " + a);
            }
        }

        if (listens.isEmpty()) {
            listens.add("tcp/0.0.0.0:7447");
        }

        ZenohRouter.Builder b = ZenohRouter.builder()
                .multicastScouting(scouting)
                .multicastAddress(RouterScoutResponder.DEFAULT_MULTICAST_GROUP, scoutPort)
                .adminSpace(adminSpace)
                .timestamping(timestamping);

        if (zidHex != null && !zidHex.isEmpty()) {
            b.zid(ZenohId.fromHex(zidHex));
        }

        if (serverCert != null && serverKey != null) {
            TlsConfig.Builder tb = TlsConfig.builder().keyStorePem(serverCert, serverKey);
            if (serverCa != null) {
                tb.trustStorePem(serverCa);
            } else {
                tb.trustSystem();
            }
            if (needClientAuth) tb.needClientAuth(true);
            else if (wantClientAuth) tb.wantClientAuth(true);
            b.serverTls(tb.build());
        }

        for (String loc : listens) {
            b.addListen(loc);
        }
        for (String st : storages) {
            b.addInMemoryStorage(st);
        }

        TlsConfig bridgeTls = null;
        if (bridgeTrustAll || bridgeCa != null || (bridgeCert != null && bridgeKey != null)) {
            TlsConfig.Builder btb = TlsConfig.builder();
            if (bridgeTrustAll) {
                btb.trustAllServers(true);
            } else if (bridgeCa != null) {
                btb.trustStorePem(bridgeCa);
            } else {
                btb.trustSystem();
            }
            if (bridgeCert != null && bridgeKey != null) {
                btb.keyStorePem(bridgeCert, bridgeKey);
            }
            bridgeTls = btb.build();
        }

        for (String ep : connects) {
            UpstreamBridgeConfig.Builder ubb = UpstreamBridgeConfig.builder(ep);
            if (ep.startsWith("tls/") || ep.startsWith("wss/")) {
                ubb.tlsConfig(bridgeTls != null ? bridgeTls : TlsConfig.builder().trustSystem().build());
            }
            b.addUpstreamBridge(ubb.build());
        }

        return b;
    }

    private static void applyProperties(
            Properties props, List<String> listens, List<String> connects, List<String> storages) {
        splitCsvInto(props.getProperty("listen"), listens);
        splitCsvInto(props.getProperty("connect"), connects);
        splitCsvInto(props.getProperty("storage"), storages);
    }

    private static void splitCsvInto(String csv, List<String> out) {
        if (csv == null || csv.isBlank()) return;
        for (String s : csv.split(",")) {
            String trimmed = s.trim();
            if (!trimmed.isEmpty()) out.add(trimmed);
        }
    }

    private static String requireNext(String[] args, int idx, String flag) {
        if (idx >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[idx];
    }

    private static void printUsage() {
        System.out.println("""
                Usage: java -jar simple-zenoh-java-router-1.0-SNAPSHOT.jar [options]
                  -l, --listen <locator>             Listen locator (tcp/tls/ws/wss, default tcp/0.0.0.0:7447)
                  -e, --connect <locator>            Bridge outbound to an upstream Zenoh router
                  -c, --config <file.properties>     Load router settings from a properties file
                  --zid <hex>                        Explicit 1..16 byte router ZenohId in hex
                  --tls-cert <cert.pem>              Server TLS certificate chain PEM
                  --tls-key <key.pem>                Server TLS private key PEM
                  --tls-ca <ca.pem>                  Trusted CA PEM for client mTLS verification
                  --mtls                             Require client certificate authentication
                  --want-client-auth                 Request optional client certificate authentication
                  --connect-tls-cert <cert.pem>      Client certificate PEM for outbound TLS/WSS bridges
                  --connect-tls-key <key.pem>        Client private key PEM for outbound TLS/WSS bridges
                  --connect-tls-ca <ca.pem>          Trusted CA PEM for outbound TLS/WSS bridges
                  --connect-trust-all-servers        Skip server CA validation on outbound TLS/WSS bridges
                  --storage <keyExpr>                Retain latest Put values in memory for matching keys
                  --no-multicast-scouting            Disable UDP multicast SCOUT responder
                  --scout-port <port>                UDP scouting port (default 7446)
                  --no-admin-space                   Disable @/<zid>/router JSON admin space
                  --no-timestamping                  Do not stamp HLC timestamps on untimestamped Puts
                  -h, --help                         Show this help message
                """);
    }
}
