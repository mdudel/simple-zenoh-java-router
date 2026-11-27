/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.core;

import io.mdudel.zenoh.router.wire.messages.Declare;
import io.mdudel.zenoh.router.wire.messages.Interest;
import io.mdudel.zenoh.router.wire.messages.Push;
import io.mdudel.zenoh.router.wire.messages.Request;
import io.mdudel.zenoh.router.wire.messages.Response;
import io.mdudel.zenoh.router.wire.messages.ResponseFinal;

/**
 * Ingress callback contract implemented by the core routing engine to process
 * lifecycle and network messages arriving from any {@link Face}.
 */
public interface RouterDispatcher {

    void onFaceOpened(Face face);

    void onFaceClosed(Face face);

    void onPush(Face ingressFace, String fullKeyExpr, Push push, boolean reliable);

    void onDeclare(Face ingressFace, Declare declare, String resolvedKeyExprOrNull);

    void onInterest(Face ingressFace, Interest interest, String resolvedKeyExprOrNull);

    void onRequest(Face ingressFace, String fullKeyExpr, Request request);

    void onResponse(Face ingressFace, String fullKeyExpr, Response response);

    void onResponseFinal(Face ingressFace, ResponseFinal responseFinal);
}
