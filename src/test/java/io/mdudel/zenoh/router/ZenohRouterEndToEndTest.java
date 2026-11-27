/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.auth.ZenohRsaAuthenticator;
import io.mdudel.zenoh.router.auth.ZenohRsaServerAuthenticator;
import io.mdudel.zenoh.router.session.Sample;
import io.mdudel.zenoh.router.session.SessionException;
import io.mdudel.zenoh.router.session.Subscription;
import io.mdudel.zenoh.router.session.ZenohSession;
import io.mdudel.zenoh.router.transport.PemLoaderTest;
import io.mdudel.zenoh.router.transport.TcpTransport;
import io.mdudel.zenoh.router.transport.TlsConfig;
import io.mdudel.zenoh.router.transport.TlsTransport;
import io.mdudel.zenoh.router.transport.Transport;
import io.mdudel.zenoh.router.transport.WsTransport;
import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.TimestampStack;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.DeclareKeyExpr;
import io.mdudel.zenoh.router.wire.messages.DeclareSubscriber;
import io.mdudel.zenoh.router.wire.messages.Del;
import io.mdudel.zenoh.router.wire.messages.Fragment;
import io.mdudel.zenoh.router.wire.messages.Frame;
import io.mdudel.zenoh.router.wire.messages.Init;
import io.mdudel.zenoh.router.wire.messages.Open;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Put;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZenohRouterEndToEndTest {

    private static int portOf(ZenohRouter router, int index) {
        String loc = router.boundLocators().get(index);
        return Integer.parseInt(loc.substring(loc.lastIndexOf(':') + 1));
    }

    @Test
    void tcpPubSubWildcardsTimestampStampingAndTsStackHop() throws Exception {
        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .timestamping(true)
                .build()
                .start();
             LocalZenohSession local = router.openLocalSession();
             LocalZenohSession.BlockingSubscription localSub = local.subscribe("plant/*/temp")) {

            int port = portOf(router, 0);
            try (ZenohSession pub = ZenohSession.builder(new TcpTransport("127.0.0.1", port)).autoConnect(true).build();
                 ZenohSession sub = ZenohSession.builder(new TcpTransport("127.0.0.1", port)).autoConnect(true).build()) {
                pub.open();
                sub.open();

                try (Subscription remoteSub = sub.declareSubscriber("plant/**")) {
                    // Brief pause so DeclareSubscriber reaches router before publish
                    Thread.sleep(50);

                    TimestampStack initialStack = new TimestampStack(
                            TimestampStack.POINT_SEND | TimestampStack.POINT_ROUTE,
                            List.of(TimestampStack.Interception.ofUhlc(
                                    TimestampStack.POINT_SEND,
                                    new io.mdudel.zenoh.router.wire.Timestamp(1000L, ZenohId.random()))));
                    pub.publish("plant/boiler1/temp",
                            "98.6C".getBytes(StandardCharsets.UTF_8),
                            Encoding.of(Encoding.ID_ZENOH_STRING),
                            Qos.DEFAULT,
                            null,
                            0L,
                            initialStack);

                    Sample remoteSample = remoteSub.poll(3, TimeUnit.SECONDS);
                    assertNotNull(remoteSample);
                    assertEquals("plant/boiler1/temp", remoteSample.key());
                    assertEquals("98.6C", new String(remoteSample.payload(), StandardCharsets.UTF_8));
                    assertNotNull(remoteSample.timestamp()); // stamped by router HLC!

                    RouterSample inJvmSample = localSub.receive(3, TimeUnit.SECONDS);
                    assertNotNull(inJvmSample);
                    assertEquals(RouterSample.Kind.PUT, inJvmSample.kind());
                    assertEquals("98.6C", inJvmSample.payloadUtf8());
                    assertNotNull(inJvmSample.timestampStack());
                    assertEquals(2, inJvmSample.timestampStack().records().size());
                    assertTrue(inJvmSample.timestampStack().records().get(1).isRoute());
                    assertEquals(router.zid(), inJvmSample.timestampStack().records().get(1).asUhlcTimestamp().id());
                }
            }
        }
    }

    @Test
    void deleteAndDeclareKeyExprInterningWorkEndToEnd() throws Exception {
        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .build()
                .start();
             LocalZenohSession local = router.openLocalSession();
             LocalZenohSession.BlockingSubscription localSub = local.subscribe("factory/**")) {

            int port = portOf(router, 0);
            try (Transport raw = new TcpTransport("127.0.0.1", port)) {
                raw.connect();
                openRawClient(raw);

                // Declare hierarchical key mappings: 7 -> "factory/line1", 8 -> scope=7 + "/rpm"
                Declare d1 = new Declare(null, List.of(), Declare.Body.of(DeclareKeyExpr.ofKeyExpr(7L, "factory/line1")));
                Declare d2 = new Declare(null, List.of(), Declare.Body.of(new DeclareKeyExpr(8L, 7, "/rpm", List.of())));
                raw.send(new Frame(0L, true, List.of(), d1.encode()).encode());
                raw.send(new Frame(1L, true, List.of(), d2.encode()).encode());

                // Send sender-mapped Push(Put) using scope=8, suffix=null, M=true
                Push mappedPut = new Push(8, null, true, List.of(), Put.ofString("1450").encode());
                raw.send(new Frame(2L, true, List.of(), mappedPut.encode()).encode());

                RouterSample s1 = localSub.receive(3, TimeUnit.SECONDS);
                assertNotNull(s1);
                assertEquals(RouterSample.Kind.PUT, s1.kind());
                assertEquals("factory/line1/rpm", s1.keyExpr());
                assertEquals("1450", s1.payloadUtf8());

                // Send sender-mapped Push(Del) using scope=8
                Push mappedDel = new Push(8, null, true, List.of(), Del.EMPTY.encode());
                raw.send(new Frame(3L, true, List.of(), mappedDel.encode()).encode());

                RouterSample s2 = localSub.receive(3, TimeUnit.SECONDS);
                assertNotNull(s2);
                assertEquals(RouterSample.Kind.DELETE, s2.kind());
                assertEquals("factory/line1/rpm", s2.keyExpr());

                // Also verify router compresses outbound Push back to a client that declared DeclareKeyExpr!
                Declare subDecl = Declare.ofDeclareSubscriber(DeclareSubscriber.ofKeyExpr(1L, "factory/line1/rpm"));
                raw.send(new Frame(4L, true, List.of(), subDecl.encode()).encode());
                Thread.sleep(50);

                local.publishString("factory/line1/rpm", "1500");
                byte[] inboundBatch = awaitNonKeepAlive(raw);
                Frame f = Frame.decode(inboundBatch);
                Push echoed = Push.decode(f.payload());
                assertEquals(8, echoed.keyScope());
                assertEquals("1500", new String(echoed.decodePut().payload(), StandardCharsets.UTF_8));
            }
        }
    }

    @Test
    void fragmentReassemblyAndOutboundSplittingTransfersLargePayload() throws Exception {
        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .maxBatchSize(8_192)
                .build()
                .start();
             LocalZenohSession local = router.openLocalSession();
             LocalZenohSession.BlockingSubscription localSub = local.subscribe("blob/**")) {

            int port = portOf(router, 0);
            byte[] largePayload = new byte[180_000];
            for (int i = 0; i < largePayload.length; i++) {
                largePayload[i] = (byte) ((i * 17) ^ 0x5A);
            }

            try (Transport rawPub = new TcpTransport("127.0.0.1", port);
                 Transport rawSub = new TcpTransport("127.0.0.1", port)) {
                rawPub.connect();
                openRawClient(rawPub);

                rawSub.connect();
                openRawClient(rawSub);
                Declare subDecl = Declare.ofDeclareSubscriber(DeclareSubscriber.ofKeyExpr(1L, "blob/**"));
                rawSub.send(new Frame(0L, true, List.of(), subDecl.encode()).encode());
                Thread.sleep(50);

                Push bigPush = Push.ofPut("blob/image", Put.ofBytes(largePayload));
                AtomicLong sn = new AtomicLong(1L);
                for (byte[] frag : Fragment.split(bigPush.encode(), 8_192, true, true, sn::getAndIncrement)) {
                    rawPub.send(frag);
                }

                // 1. Verify LocalZenohSession received reassembled 180 KB payload intact
                RouterSample localSample = localSub.receive(5, TimeUnit.SECONDS);
                assertNotNull(localSample);
                assertArrayEquals(largePayload, localSample.payload());

                // 2. Verify remote subscriber receives fragmented sequence and reassembles 180 KB payload intact
                java.io.ByteArrayOutputStream reassembled = new java.io.ByteArrayOutputStream();
                while (true) {
                    byte[] batch = awaitNonKeepAlive(rawSub);
                    assertEquals(Fragment.ID, batch[0] & 0x1F);
                    Fragment frag = Fragment.decode(batch);
                    reassembled.write(frag.payload());
                    if (!frag.more()) break;
                }
                Push receivedPush = Push.decode(reassembled.toByteArray());
                assertArrayEquals(largePayload, receivedPush.decodePut().payload());
            }
        }
    }

    @Test
    void mtlsAndTrustAllServersAndWsAndWssListenersWorkEndToEnd() throws Exception {
        KeyPair srvKp = genRsa();
        X509Certificate srvCert = PemLoaderTest.SelfSignedCerts.rsaSelfSigned(srvKp, "CN=router.local");
        KeyPair cliKp = genRsa();
        X509Certificate cliCert = PemLoaderTest.SelfSignedCerts.rsaSelfSigned(cliKp, "CN=sensor-client-01");

        Path srvCertPem = writeTempPem("srv-c-", "CERTIFICATE", srvCert.getEncoded());
        Path srvKeyPem  = writeTempPem("srv-k-", "PRIVATE KEY", srvKp.getPrivate().getEncoded());
        Path cliCertPem = writeTempPem("cli-c-", "CERTIFICATE", cliCert.getEncoded());
        Path cliKeyPem  = writeTempPem("cli-k-", "PRIVATE KEY", cliKp.getPrivate().getEncoded());

        TlsConfig routerTls = TlsConfig.builder()
                .keyStorePem(srvCertPem, srvKeyPem)
                .trustStorePem(cliCertPem)
                .needClientAuth(true)
                .build();

        // Client trusts ALL server certs (no server CA needed!) while presenting its mTLS client cert
        TlsConfig clientMtlsNoCa = TlsConfig.builder()
                .trustAllServers()
                .keyStorePem(cliCertPem, cliKeyPem)
                .build();

        try (ZenohRouter router = ZenohRouter.builder()
                .serverTls(routerTls)
                .addListen("tls/127.0.0.1:0")
                .addListen("ws/127.0.0.1:0")
                .addListen("wss/127.0.0.1:0")
                .build()
                .start()) {

            int tlsPort = portOf(router, 0);
            int wsPort  = portOf(router, 1);
            int wssPort = portOf(router, 2);

            // Unauthenticated client without client cert is rejected by strict mTLS
            TlsConfig unauthClient = TlsConfig.builder().trustAllServers().build();
            try (ZenohSession bad = ZenohSession.builder(new TlsTransport("127.0.0.1", tlsPort, unauthClient))
                    .autoConnect(true).handshakeTimeoutMs(2000).build()) {
                assertThrows(SessionException.class, bad::open);
            }

            // Connect TLS mTLS publisher, WS subscriber, and WSS mTLS subscriber simultaneously!
            try (ZenohSession tlsPub = ZenohSession.builder(new TlsTransport("127.0.0.1", tlsPort, clientMtlsNoCa)).autoConnect(true).build();
                 ZenohSession wsSub  = ZenohSession.builder(new WsTransport(URI.create("ws://127.0.0.1:" + wsPort), null)).autoConnect(true).build();
                 ZenohSession wssSub = ZenohSession.builder(new WsTransport(URI.create("wss://127.0.0.1:" + wssPort), clientMtlsNoCa)).autoConnect(true).build()) {

                tlsPub.open();
                wsSub.open();
                wssSub.open();

                // Verify router captured mTLS client certificate Subject DN
                assertTrue(router.activeFaceIdentities().stream()
                        .anyMatch(id -> id.peerSubjectDn().orElse("").contains("CN=sensor-client-01")));

                try (Subscription sWs = wsSub.declareSubscriber("multi/proto/**");
                     Subscription sWss = wssSub.declareSubscriber("multi/proto/**")) {
                    Thread.sleep(60);
                    tlsPub.publish("multi/proto/ping", "over-all-three".getBytes(StandardCharsets.UTF_8));

                    Sample r1 = sWs.poll(3, TimeUnit.SECONDS);
                    Sample r2 = sWss.poll(3, TimeUnit.SECONDS);
                    assertNotNull(r1);
                    assertNotNull(r2);
                    assertEquals("over-all-three", new String(r1.payload(), StandardCharsets.UTF_8));
                    assertEquals("over-all-three", new String(r2.payload(), StandardCharsets.UTF_8));
                }
            }
        }
    }

    @Test
    void rsaPubkeyTransportAuthenticationVerifiesAndRejectsUntrusted() throws Exception {
        KeyPair routerRsa = genRsa();
        KeyPair trustedClientRsa = genRsa();
        KeyPair untrustedClientRsa = genRsa();

        Path rPub = writeTempPem("r-pub-", "PUBLIC KEY", routerRsa.getPublic().getEncoded());
        Path rKey = writeTempPem("r-key-", "PRIVATE KEY", routerRsa.getPrivate().getEncoded());
        Path cPub = writeTempPem("c-pub-", "PUBLIC KEY", trustedClientRsa.getPublic().getEncoded());
        Path cKey = writeTempPem("c-key-", "PRIVATE KEY", trustedClientRsa.getPrivate().getEncoded());
        Path uPub = writeTempPem("u-pub-", "PUBLIC KEY", untrustedClientRsa.getPublic().getEncoded());
        Path uKey = writeTempPem("u-key-", "PRIVATE KEY", untrustedClientRsa.getPrivate().getEncoded());

        ZenohRsaServerAuthenticator serverAuth = new ZenohRsaServerAuthenticator(rPub, rKey, cPub);

        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .rsaAuthenticator(serverAuth)
                .build()
                .start()) {

            int port = portOf(router, 0);

            ZenohRsaAuthenticator goodClientAuth = new ZenohRsaAuthenticator(cPub, cKey, rPub);
            try (ZenohSession good = ZenohSession.builder(new TcpTransport("127.0.0.1", port))
                    .autoConnect(true).authenticator(goodClientAuth).build()) {
                good.open();
                good.publish("auth/ok", "hi".getBytes(StandardCharsets.UTF_8));
            }

            ZenohRsaAuthenticator badClientAuth = new ZenohRsaAuthenticator(uPub, uKey, rPub);
            try (ZenohSession bad = ZenohSession.builder(new TcpTransport("127.0.0.1", port))
                    .autoConnect(true).authenticator(badClientAuth).handshakeTimeoutMs(2000).build()) {
                assertThrows(SessionException.class, bad::open);
            }
        }
    }

    static void openRawClient(Transport t) throws Exception {
        Init.InitSyn syn = new Init.InitSyn(
                Init.PROTOCOL_VERSION,
                WhatAmI.CLIENT,
                ZenohId.random(),
                Init.DEFAULT_RESOLUTION_BYTE,
                Init.DEFAULT_BATCH_SIZE,
                List.of(io.mdudel.zenoh.router.wire.Extension.z64(Init.EXT_PATCH, false, 1L)));
        t.send(syn.encode());
        Init.InitAck ack = Init.InitAck.decode(t.receive(3, TimeUnit.SECONDS));
        Open.OpenSyn open = new Open.OpenSyn(10_000L, 0L, ack.cookie(), List.of());
        t.send(open.encode());
        Open.OpenAck.decode(t.receive(3, TimeUnit.SECONDS));
    }

    static byte[] awaitNonKeepAlive(Transport t) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            byte[] b = t.receive(500, TimeUnit.MILLISECONDS);
            if (b == null || b.length == 0) continue;
            if ((b[0] & 0x1F) == io.mdudel.zenoh.router.wire.messages.KeepAlive.ID) continue;
            return b;
        }
        throw new AssertionError("Timed out waiting for non-KeepAlive batch");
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
