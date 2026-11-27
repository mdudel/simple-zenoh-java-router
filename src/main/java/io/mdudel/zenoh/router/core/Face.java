/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.Qos;
import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;

/**
 * Internal router representation of a session endpoint ("Face" in Zenoh
 * architecture): a remote network client/peer, an in-JVM {@code LocalZenohSession},
 * or an outbound {@code UpstreamBridge}.
 */
public interface Face extends AutoCloseable {

    long faceId();

    FaceIdentity identity();

    boolean isOpen();

    default boolean isLocal()  { return identity().local(); }
    default boolean isBridge() { return identity().bridge(); }

    /** Deliver a routed {@link Push} ({@code Put} or {@code Del}) resolved to {@code fullKeyExpr}. */
    void sendPush(String fullKeyExpr, Push push, Qos qos, boolean reliable);

    /** Deliver a {@link Declare} notification (e.g. {@code Interest} replay/delta or bridge propagation). */
    void sendDeclare(Declare declare);

    /** Deliver a routed {@link Request} rewritten to {@code outboundRequestId} and {@code fullKeyExpr}. */
    void sendRequest(long outboundRequestId, String fullKeyExpr, Request request);

    /** Deliver a routed {@link Response} rewritten to {@code outboundRequestId} and {@code fullKeyExpr}. */
    void sendResponse(long outboundRequestId, String fullKeyExpr, Response response);

    /** Deliver a terminal {@link ResponseFinal} for {@code outboundRequestId}. */
    void sendResponseFinal(long outboundRequestId, ResponseFinal responseFinal);

    long rxBytes();
    long txBytes();

    @Override
    void close();
}
