/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.scouting;

import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;
import io.mdudel.zenoh.router.wire.messages.Hello;
import io.mdudel.zenoh.router.wire.messages.Init;
import io.mdudel.zenoh.router.wire.messages.Scout;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.SocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * UDP multicast and unicast {@link Scout} responder that advertises this router's
 * {@link ZenohId} and active session locators via {@link Hello} datagrams.
 */
public final class RouterScoutResponder implements AutoCloseable {

    private static final Logger LOG = System.getLogger(RouterScoutResponder.class.getName());

    public static final String DEFAULT_MULTICAST_GROUP = "224.0.0.224";
    public static final int    DEFAULT_SCOUT_PORT      = 7446;

    private final ZenohId              routerZid;
    private final String               multicastGroup;
    private final int                  port;
    private final Supplier<List<String>> locatorsSupplier;
    private final ExecutorService      virtualExecutor;
    private final AtomicBoolean        closed = new AtomicBoolean(false);

    private MulticastSocket socket;

    public RouterScoutResponder(
            ZenohId routerZid,
            String multicastGroup,
            int port,
            Supplier<List<String>> locatorsSupplier,
            ExecutorService virtualExecutor) {
        this.routerZid        = Objects.requireNonNull(routerZid, "routerZid");
        this.multicastGroup   = multicastGroup == null ? DEFAULT_MULTICAST_GROUP : multicastGroup;
        this.port             = port;
        this.locatorsSupplier = Objects.requireNonNull(locatorsSupplier, "locatorsSupplier");
        this.virtualExecutor  = Objects.requireNonNull(virtualExecutor, "virtualExecutor");
    }

    /** Bind UDP/multicast socket, join multicast group on eligible interfaces, and start responder loop. */
    public void start() throws IOException {
        MulticastSocket ms = new MulticastSocket(null);
        ms.setReuseAddress(true);
        ms.bind(new InetSocketAddress(port));

        InetAddress groupAddr = InetAddress.getByName(multicastGroup);
        if (groupAddr.isMulticastAddress()) {
            InetSocketAddress groupSockAddr = new InetSocketAddress(groupAddr, boundPortOf(ms));
            for (NetworkInterface nif : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                try {
                    if (nif.isUp() && nif.supportsMulticast()) {
                        ms.joinGroup(groupSockAddr, nif);
                    }
                } catch (IOException ignored) {
                    // Best-effort join across virtual/tunnel interfaces.
                }
            }
        }
        this.socket = ms;
        virtualExecutor.submit(this::receiveLoop);
    }

    public int boundPort() {
        return socket == null ? -1 : socket.getLocalPort();
    }

    /** Emit an unsolicited {@link Hello} datagram to the given target address (or multicast group). */
    public void sendHello(SocketAddress target) throws IOException {
        MulticastSocket ms = socket;
        if (ms == null || closed.get()) return;
        byte[] helloBytes = buildHelloBytes();
        DatagramPacket pkt = new DatagramPacket(helloBytes, helloBytes.length, target);
        ms.send(pkt);
    }

    private static int boundPortOf(MulticastSocket ms) {
        return ms.getLocalPort();
    }

    private byte[] buildHelloBytes() {
        Hello hello = new Hello(
                Init.PROTOCOL_VERSION,
                WhatAmI.ROUTER,
                routerZid,
                locatorsSupplier.get(),
                List.of());
        return hello.encode();
    }

    private void receiveLoop() {
        byte[] buf = new byte[2048];
        while (!closed.get()) {
            DatagramPacket pkt = new DatagramPacket(buf, buf.length);
            try {
                socket.receive(pkt);
            } catch (IOException e) {
                if (!closed.get()) {
                    LOG.log(Level.DEBUG, "Scout responder receive ended: " + e.getMessage());
                }
                return;
            }
            if (pkt.getLength() <= 0) continue;
            int id = buf[pkt.getOffset()] & 0x1F;
            if (id != Scout.ID) continue;
            byte[] slice = new byte[pkt.getLength()];
            System.arraycopy(buf, pkt.getOffset(), slice, 0, pkt.getLength());
            try {
                Scout scout = Scout.decode(slice);
                if (scout.what().matches(WhatAmI.ROUTER)) {
                    byte[] reply = buildHelloBytes();
                    DatagramPacket out = new DatagramPacket(reply, reply.length, pkt.getSocketAddress());
                    socket.send(out);
                }
            } catch (IOException | RuntimeException e) {
                LOG.log(Level.DEBUG, "Ignored malformed SCOUT packet: " + e.getMessage());
            }
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        MulticastSocket ms = socket;
        if (ms != null) {
            ms.close();
        }
    }
}
