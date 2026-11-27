/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.bridge.UpstreamBridge;
import io.mdudel.zenoh.router.bridge.UpstreamBridgeConfig;
import io.mdudel.zenoh.router.cli.ZenohJavaRouterMain;
import io.mdudel.zenoh.router.transport.PemLoaderTest;
import io.mdudel.zenoh.router.transport.TlsConfig;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UpstreamBridgeIntegrationTest {

    @Test
    void tcpUpstreamBridgeRoutesPubSubDeletesQueriesAdminAndLivelinessBidirectionally() throws Exception {
        try (ZenohRouter cloud = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .build()
                .start();
             LocalZenohSession cloudSession = cloud.openLocalSession()) {

            String cloudLocator = cloud.boundLocators().getFirst();

            try (ZenohRouter edge = ZenohRouter.builder()
                    .addListen("tcp/127.0.0.1:0")
                    .addUpstreamBridge(UpstreamBridgeConfig.builder(cloudLocator).build())
                    .build()
                    .start();
                 LocalZenohSession edgeSession = edge.openLocalSession()) {

                UpstreamBridge bridge = edge.bridges().getFirst();
                assertTrue(bridge.awaitConnected(3_000));

                try (LocalZenohSession.BlockingSubscription cloudSub = cloudSession.subscribe("telemetry/**");
                     LocalZenohSession.BlockingSubscription edgeSub  = edgeSession.subscribe("commands/**")) {

                    // Allow subscription declarations to propagate across the bridge
                    Thread.sleep(100);

                    // 1. Edge -> Cloud publish & delete
                    edgeSession.publishString("telemetry/drone1/alt", "120m");
                    RouterSample sCloud = cloudSub.receive(3, TimeUnit.SECONDS);
                    assertNotNull(sCloud);
                    assertEquals("telemetry/drone1/alt", sCloud.keyExpr());
                    assertEquals("120m", sCloud.payloadUtf8());

                    edgeSession.delete("telemetry/drone1/alt");
                    RouterSample delCloud = cloudSub.receive(3, TimeUnit.SECONDS);
                    assertNotNull(delCloud);
                    assertEquals(RouterSample.Kind.DELETE, delCloud.kind());

                    // 2. Cloud -> Edge publish
                    cloudSession.publishString("commands/drone1", "RTL");
                    RouterSample sEdge = edgeSub.receive(3, TimeUnit.SECONDS);
                    assertNotNull(sEdge);
                    assertEquals("RTL", sEdge.payloadUtf8());

                    // 3. Queryable on Cloud answered for caller on Edge
                    cloudSession.declareQueryable("cloud/time", true, 0,
                            q -> q.replyString("cloud/time", "utc:12:00:" + q.parameters()));
                    // Queryable on Edge answered for caller on Cloud
                    edgeSession.declareQueryable("edge/status", true, 0,
                            q -> q.replyString("edge/status", "nominal"));
                    Thread.sleep(100);

                    List<QueryReply> fromCloud = edgeSession.get("cloud/time?tz=Z", Duration.ofSeconds(3));
                    assertEquals(1, fromCloud.size());
                    assertEquals("utc:12:00:tz=Z", fromCloud.getFirst().sample().payloadUtf8());

                    List<QueryReply> fromEdge = cloudSession.get("edge/status", Duration.ofSeconds(3));
                    assertEquals(1, fromEdge.size());
                    assertEquals("nominal", fromEdge.getFirst().sample().payloadUtf8());

                    // 4. Cross-router admin space query: Edge queries Cloud's @/<cloudZid>/router!
                    List<QueryReply> cloudAdmin = edgeSession.get(
                            "@/" + cloud.zid().toHex() + "/router", Duration.ofSeconds(3));
                    assertEquals(1, cloudAdmin.size());
                    assertTrue(cloudAdmin.getFirst().sample().payloadUtf8().contains(cloud.zid().toHex()));

                    // 5. Cross-router liveliness token propagation
                    BlockingQueue<LivelinessEvent> cloudLive = new LinkedBlockingQueue<>();
                    try (AutoCloseable ls = cloudSession.livelinessSubscribe("fleet/**", true, cloudLive::add)) {
                        try (AutoCloseable tok = edgeSession.declareLivelinessToken("fleet/edge-01")) {
                            LivelinessEvent ev = cloudLive.poll(3, TimeUnit.SECONDS);
                            assertNotNull(ev);
                            assertEquals(LivelinessEvent.Kind.ALIVE, ev.kind());
                            assertEquals("fleet/edge-01", ev.keyExpr());
                        }
                        LivelinessEvent exp = cloudLive.poll(3, TimeUnit.SECONDS);
                        assertNotNull(exp);
                        assertEquals(LivelinessEvent.Kind.EXPIRED, exp.kind());
                    }
                }
            }
        }
    }

    @Test
    void wssUpstreamBridgeWithTrustAllServersMtlsAndCliParserWork() throws Exception {
        KeyPair cloudKp = genRsa();
        X509Certificate cloudCert = PemLoaderTest.SelfSignedCerts.rsaSelfSigned(cloudKp, "CN=cloud-router");
        KeyPair edgeKp = genRsa();
        X509Certificate edgeCert = PemLoaderTest.SelfSignedCerts.rsaSelfSigned(edgeKp, "CN=edge-bridge");

        Path cCert = writeTempPem("cc-", "CERTIFICATE", cloudCert.getEncoded());
        Path cKey  = writeTempPem("ck-", "PRIVATE KEY", cloudKp.getPrivate().getEncoded());
        Path eCert = writeTempPem("ec-", "CERTIFICATE", edgeCert.getEncoded());
        Path eKey  = writeTempPem("ek-", "PRIVATE KEY", edgeKp.getPrivate().getEncoded());

        TlsConfig cloudTls = TlsConfig.builder()
                .keyStorePem(cCert, cKey)
                .trustStorePem(eCert)
                .needClientAuth(true)
                .build();

        TlsConfig edgeBridgeTls = TlsConfig.builder()
                .trustAllServers()
                .keyStorePem(eCert, eKey)
                .build();

        try (ZenohRouter cloud = ZenohRouter.builder()
                .serverTls(cloudTls)
                .addListen("wss/127.0.0.1:0")
                .build()
                .start();
             LocalZenohSession cloudSession = cloud.openLocalSession();
             LocalZenohSession.BlockingSubscription cloudSub = cloudSession.subscribe("wssbridge/**")) {

            String wssLocator = cloud.boundLocators().getFirst();
            try (ZenohRouter edge = ZenohRouter.builder()
                    .addUpstreamBridge(UpstreamBridgeConfig.builder(wssLocator).tlsConfig(edgeBridgeTls).build())
                    .build()
                    .start();
                 LocalZenohSession edgeSession = edge.openLocalSession()) {

                assertTrue(edge.bridges().getFirst().awaitConnected(5_000));
                Thread.sleep(100);

                edgeSession.publishString("wssbridge/hello", "secure-ws-bridge");
                RouterSample sample = cloudSub.receive(3, TimeUnit.SECONDS);
                assertNotNull(sample);
                assertEquals("secure-ws-bridge", sample.payloadUtf8());
            }
        }

        // Verify CLI help returns null builder and CLI flags parse cleanly
        assertNull(ZenohJavaRouterMain.parseArgs(new String[]{"--help"}));
        assertNotNull(ZenohJavaRouterMain.parseArgs(new String[]{
                "--listen", "tcp/127.0.0.1:0",
                "--storage", "state/**",
                "--no-multicast-scouting"
        }));
    }

    private static KeyPair genRsa() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        return kpg.generateKeyPair();
    }

    private static Path writeTempPem(String prefix, String type, byte[] der) throws Exception {
        String b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der);
        String pem = "-----BEGIN " + type + "-----\n" + b64 + "\n-----END " + type + "-----\n";
        Path p = Files.createTempFile(prefix, ".pem");
        p.toFile().deleteOnExit();
        Files.writeString(p, pem, StandardCharsets.US_ASCII);
        return p;
    }
}
