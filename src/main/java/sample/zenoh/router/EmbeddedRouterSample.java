/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package sample.zenoh.router;

import io.mdudel.zenoh.router.LocalZenohSession;
import io.mdudel.zenoh.router.QueryReply;
import io.mdudel.zenoh.router.ZenohRouter;
import io.mdudel.zenoh.router.session.Subscription;
import io.mdudel.zenoh.router.session.ZenohSession;
import io.mdudel.zenoh.router.transport.TcpTransport;
import io.mdudel.zenoh.router.wire.KeyExpr;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runnable demonstration embedding {@link ZenohRouter} inside a Java process,
 * pairing an in-JVM {@link LocalZenohSession} with an external TCP client
 * {@link ZenohSession}.
 */
public final class EmbeddedRouterSample {

    private EmbeddedRouterSample() {}

    public static void main(String[] args) throws Exception {
        try (ZenohRouter router = ZenohRouter.builder()
                .addListen("tcp/127.0.0.1:0")
                .addInMemoryStorage("demo/config/**")
                .build()
                .start();
             LocalZenohSession local = router.openLocalSession()) {

            String locator = router.boundLocators().getFirst();
            int port = Integer.parseInt(locator.substring(locator.lastIndexOf(':') + 1));
            System.out.println("Embedded router listening on " + locator + " (zid=" + router.zid().toHex() + ")");

            // Seed in-memory storage and register an in-JVM queryable service
            local.publishString("demo/config/region", "us-east");
            local.declareQueryable("demo/service/echo", true, 0, q ->
                    q.replyString("demo/service/echo", "echo:" + q.parameters()));

            // Connect a remote TCP client session and subscribe to demo/telemetry/**
            try (ZenohSession remoteClient = ZenohSession.builder(new TcpTransport("127.0.0.1", port))
                    .autoConnect(true)
                    .build()) {
                remoteClient.open();
                try (Subscription remoteSub = remoteClient.declareSubscriber(KeyExpr.of("demo/telemetry/**"))) {
                    // Wait until the remote TCP subscription declaration lands on the router
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (local.discoverSubscribers("demo/telemetry/**", Duration.ofMillis(200)).isEmpty()
                            && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    local.publishString("demo/telemetry/temp", "22.4C");
                    var sample = remoteSub.poll(3, TimeUnit.SECONDS);
                    if (sample != null) {
                        System.out.println("Remote TCP client received: "
                                + sample.key() + " = "
                                + new String(sample.payload(), StandardCharsets.UTF_8));
                    }
                }
            }

            // Query our in-JVM echo service and router admin space
            List<QueryReply> echoReplies = local.get("demo/service/echo?hello=world", Duration.ofSeconds(2));
            System.out.println("Echo reply: " + echoReplies.getFirst().sample().payloadUtf8());

            List<QueryReply> adminReplies = local.get("@/" + router.zid().toHex() + "/router", Duration.ofSeconds(2));
            System.out.println("Admin JSON: " + adminReplies.getFirst().sample().payloadUtf8());
        }
    }
}
