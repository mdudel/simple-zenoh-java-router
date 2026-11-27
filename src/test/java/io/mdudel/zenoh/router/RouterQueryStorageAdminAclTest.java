/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router;

import io.mdudel.zenoh.router.core.RouterAcl;
import io.mdudel.zenoh.router.transport.TcpTransport;
import io.mdudel.zenoh.router.transport.Transport;
import io.mdudel.zenoh.router.wire.QueryTarget;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.WhatAmIMatcher;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.DeclareToken;
import io.mdudel.zenoh.router.wire.messages.Frame;
import io.mdudel.zenoh.router.wire.messages.Hello;
import io.mdudel.zenoh.router.wire.messages.Init;
import io.mdudel.zenoh.router.wire.messages.Query;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;
import io.mdudel.zenoh.router.wire.messages.Scout;
import org.junit.jupiter.api.Test;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RouterQueryStorageAdminAclTest {

    @Test
    void queryMultiplexingTargetsErrorsZeroMatchesAndWireRequest() throws Exception {
        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .build()
                .start();
             LocalZenohSession s1 = router.openLocalSession();
             LocalZenohSession s2 = router.openLocalSession();
             LocalZenohSession caller = router.openLocalSession()) {

            // Zero-match query returns empty list immediately without hanging for timeout
            long t0 = System.nanoTime();
            List<QueryReply> empty = caller.get("nobody/here", Duration.ofSeconds(5));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            assertTrue(empty.isEmpty());
            assertTrue(elapsedMs < 1_000L, "Zero-match query should finalize immediately");

            // Two complete queryables at different distances (s1 distance=0, s2 distance=5)
            s1.declareQueryable("svc/calc", true, 0, q -> q.replyString("svc/calc", "near:" + q.parameters()));
            s2.declareQueryable("svc/calc", true, 5, q -> q.replyString("svc/calc", "far:" + q.parameters()));
            s2.declareQueryable("svc/fail", true, 0, q -> q.replyError("invalid input"));

            // BEST_MATCHING picks closest complete queryable (distance 0 -> near)
            List<QueryReply> best = caller.get("svc/calc", "x=7", QueryTarget.BEST_MATCHING, Duration.ofSeconds(2));
            assertEquals(1, best.size());
            assertEquals("near:x=7", best.getFirst().sample().payloadUtf8());

            // ALL fans out to both queryables
            List<QueryReply> all = caller.get("svc/calc", "x=7", QueryTarget.ALL, Duration.ofSeconds(2));
            assertEquals(2, all.size());

            // Structured Err reply propagates cleanly
            List<QueryReply> errReplies = caller.get("svc/fail", Duration.ofSeconds(2));
            assertEquals(1, errReplies.size());
            assertTrue(errReplies.getFirst().isError());
            assertEquals("invalid input", errReplies.getFirst().errorUtf8());

            // Remote TCP wire client sending Request receives Response + ResponseFinal
            String loc = router.boundLocators().getFirst();
            int port = Integer.parseInt(loc.substring(loc.lastIndexOf(':') + 1));
            try (Transport raw = new TcpTransport("127.0.0.1", port)) {
                raw.connect();
                ZenohRouterEndToEndTest.openRawClient(raw);
                Request wireReq = Request.ofQuery(55L, "svc/calc", Query.ofParameters("wire=1"));
                raw.send(new Frame(1L, true, List.of(), wireReq.encode()).encode());

                boolean gotReply = false;
                boolean gotFinal = false;
                while (!gotFinal) {
                    byte[] batch = ZenohRouterEndToEndTest.awaitNonKeepAlive(raw);
                    Frame f = Frame.decode(batch);
                    io.mdudel.zenoh.router.wire.RBuf r = new io.mdudel.zenoh.router.wire.RBuf(f.payload());
                    while (r.hasMore()) {
                        int id = r.peekU8() & 0x1F;
                        if (id == Response.ID) {
                            Response resp = Response.decode(r);
                            assertEquals(55L, resp.requestId());
                            assertEquals("near:wire=1", new String(resp.reply().put().payload()));
                            gotReply = true;
                        } else if (id == ResponseFinal.ID) {
                            ResponseFinal rf = ResponseFinal.decode(r);
                            assertEquals(55L, rf.requestId());
                            gotFinal = true;
                        }
                    }
                }
                assertTrue(gotReply);
            }
        }
    }

    @Test
    void adminSpaceStorageLivelinessDiscoveryScoutingAndAclAllWork() throws Exception {
        RouterAcl acl = (identity, action, keyExpr) -> {
            if (identity != null && !identity.local() && keyExpr.startsWith("secret/")) {
                return false;
            }
            return true;
        };

        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .multicastScouting(true)
                .multicastAddress("224.0.0.224", 0)
                .addInMemoryStorage("cache/**")
                .acl(acl)
                .build()
                .start();
             LocalZenohSession local = router.openLocalSession();
             LocalZenohSession.BlockingSubscription wildcardSub = local.subscribe("**")) {

            // 1. InMemoryStorage retains Put and answers late-joiner queries; Del removes
            local.publishString("cache/k1", "v1");
            local.publishString("cache/k2", "v2");
            // Drain the 2 published samples from wildcardSub
            assertNotNull(wildcardSub.receive(2, TimeUnit.SECONDS));
            assertNotNull(wildcardSub.receive(2, TimeUnit.SECONDS));

            local.delete("cache/k2");
            assertNotNull(wildcardSub.receive(2, TimeUnit.SECONDS)); // delete sample

            List<QueryReply> cached = local.get("cache/**", Duration.ofSeconds(2));
            assertEquals(1, cached.size());
            assertEquals("cache/k1", cached.getFirst().sample().keyExpr());
            assertEquals("v1", cached.getFirst().sample().payloadUtf8());

            // 2. Admin space answers @/<zid>/router and @/**, and ** subscriber NEVER sees @/ traffic
            List<QueryReply> admin = local.get("@/" + router.zid().toHex() + "/router", Duration.ofSeconds(2));
            assertEquals(1, admin.size());
            String json = admin.getFirst().sample().payloadUtf8();
            assertTrue(json.contains(router.zid().toHex()));
            assertTrue(json.contains("\"storedKeysCount\":1"));
            assertNull(wildcardSub.receive(100, TimeUnit.MILLISECONDS));

            // 3. UDP Scouting responder answers Scout with Hello carrying router ZID + locators
            try (DatagramSocket udp = new DatagramSocket()) {
                udp.setSoTimeout(2_000);
                byte[] scoutBytes = new Scout(Init.PROTOCOL_VERSION, WhatAmIMatcher.of(WhatAmI.ROUTER)).encode();
                DatagramPacket req = new DatagramPacket(
                        scoutBytes, scoutBytes.length,
                        new InetSocketAddress("127.0.0.1", router.boundScoutPort()));
                udp.send(req);

                byte[] buf = new byte[1024];
                DatagramPacket resp = new DatagramPacket(buf, buf.length);
                udp.receive(resp);
                byte[] slice = new byte[resp.getLength()];
                System.arraycopy(buf, 0, slice, 0, resp.getLength());
                Hello hello = Hello.decode(slice);
                assertEquals(WhatAmI.ROUTER, hello.whatAmI());
                assertEquals(router.zid(), hello.zid());
                assertEquals(router.boundLocators(), hello.locators());
            }

            // 4. Liveliness token ALIVE on connect + auto-EXPIRED on remote client disconnect + ACL check
            BlockingQueue<LivelinessEvent> livelinessEvents = new LinkedBlockingQueue<>();
            try (AutoCloseable liveSub = local.livelinessSubscribe("nodes/**", true, livelinessEvents::add)) {
                String loc = router.boundLocators().getFirst();
                int port = Integer.parseInt(loc.substring(loc.lastIndexOf(':') + 1));

                try (Transport raw = new TcpTransport("127.0.0.1", port)) {
                    raw.connect();
                    ZenohRouterEndToEndTest.openRawClient(raw);

                    // Remote client declares liveliness token "nodes/worker-1"
                    Declare tok = new Declare(null, List.of(), Declare.Body.of(DeclareToken.ofKeyExpr(10L, "nodes/worker-1")));
                    raw.send(new Frame(1L, true, List.of(), tok.encode()).encode());

                    LivelinessEvent alive = livelinessEvents.poll(3, TimeUnit.SECONDS);
                    assertNotNull(alive);
                    assertEquals(LivelinessEvent.Kind.ALIVE, alive.kind());
                    assertEquals("nodes/worker-1", alive.keyExpr());

                    // Verify Interest one-shot discovery sees the active token
                    assertEquals(List.of("nodes/worker-1"), local.discoverTokens("nodes/**", Duration.ofSeconds(2)));

                    // Remote client attempts unauthorized publish to secret/top -> denied by ACL!
                    io.mdudel.zenoh.router.wire.messages.Push deniedPush =
                            io.mdudel.zenoh.router.wire.messages.Push.ofPut("secret/top",
                                    io.mdudel.zenoh.router.wire.messages.Put.ofString("nope"));
                    raw.send(new Frame(2L, true, List.of(), deniedPush.encode()).encode());
                    assertNull(wildcardSub.receive(150, TimeUnit.MILLISECONDS));
                    assertTrue(router.metrics().aclDenials() >= 1);
                }

                // Once raw transport closes, router automatically withdraws token and notifies subscriber!
                LivelinessEvent expired = livelinessEvents.poll(3, TimeUnit.SECONDS);
                assertNotNull(expired);
                assertEquals(LivelinessEvent.Kind.EXPIRED, expired.kind());
                assertEquals("nodes/worker-1", expired.keyExpr());
            }
        }
    }
}
