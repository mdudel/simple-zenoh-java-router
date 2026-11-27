/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.transport;

import javax.net.ssl.SSLServerSocket;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Multi-protocol Zenoh server listener supporting {@code tcp/host:port},
 * {@code tls/host:port}, {@code ws/host:port}, and {@code wss/host:port}
 * endpoints using JDK 21 virtual threads.
 */
public final class RouterListener implements AutoCloseable {

    private static final Logger LOG = System.getLogger(RouterListener.class.getName());

    public enum Scheme {
        TCP("tcp", false, false),
        TLS("tls", true,  false),
        WS ("ws",  false, true),
        WSS("wss", true,  true);

        public final String  prefix;
        public final boolean secure;
        public final boolean webSocket;

        Scheme(String prefix, boolean secure, boolean webSocket) {
            this.prefix    = prefix;
            this.secure    = secure;
            this.webSocket = webSocket;
        }
    }

    /** Parsed Zenoh locator {@code <scheme>/<host>:<port>}. */
    public record ParsedLocator(Scheme scheme, String host, int port) {
        public static ParsedLocator parse(String locator) {
            Objects.requireNonNull(locator, "locator");
            int slash = locator.indexOf('/');
            if (slash <= 0) {
                throw new IllegalArgumentException("Locator must be <scheme>/<host>:<port>: " + locator);
            }
            String schemeStr = locator.substring(0, slash).toLowerCase(Locale.ROOT);
            Scheme scheme = switch (schemeStr) {
                case "tcp" -> Scheme.TCP;
                case "tls" -> Scheme.TLS;
                case "ws"  -> Scheme.WS;
                case "wss" -> Scheme.WSS;
                default -> throw new IllegalArgumentException("Unsupported listener scheme: " + schemeStr);
            };
            String addr = locator.substring(slash + 1);
            // Strip any trailing URL path (e.g. ws/0.0.0.0:8000/)
            int pathSlash = addr.indexOf('/');
            if (pathSlash >= 0) {
                addr = addr.substring(0, pathSlash);
            }
            int colon = addr.lastIndexOf(':');
            if (colon <= 0 || colon == addr.length() - 1) {
                throw new IllegalArgumentException("Locator missing host:port: " + locator);
            }
            String host = addr.substring(0, colon);
            if (host.startsWith("[") && host.endsWith("]")) {
                host = host.substring(1, host.length() - 1);
            }
            int port = Integer.parseInt(addr.substring(colon + 1));
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("Port out of range (0..65535): " + port);
            }
            return new ParsedLocator(scheme, host, port);
        }
    }

    private final ParsedLocator        spec;
    private final TlsConfig            tlsConfig;
    private final ExecutorService      virtualExecutor;
    private final Consumer<ServerLink> onAccepted;
    private final AtomicBoolean        closed = new AtomicBoolean(false);

    private ServerSocket serverSocket;
    private String       advertisedLocator;

    public RouterListener(
            String locator,
            TlsConfig tlsConfig,
            ExecutorService virtualExecutor,
            Consumer<ServerLink> onAccepted) {
        this.spec            = ParsedLocator.parse(locator);
        this.tlsConfig       = tlsConfig;
        this.virtualExecutor = Objects.requireNonNull(virtualExecutor, "virtualExecutor");
        this.onAccepted      = Objects.requireNonNull(onAccepted, "onAccepted");
        if (spec.scheme().secure && tlsConfig == null) {
            throw new IllegalArgumentException(
                    spec.scheme().prefix + "/ listener requires a non-null server TlsConfig");
        }
    }

    /** Bind socket and start the virtual-thread accept loop. */
    public void start() throws IOException {
        InetAddress bindAddr = InetAddress.getByName(spec.host());
        if (spec.scheme().secure) {
            SSLServerSocket sslSrv = (SSLServerSocket) tlsConfig.serverSocketFactory().createServerSocket();
            sslSrv.setReuseAddress(true);
            if (!tlsConfig.enabledProtocols().isEmpty()) {
                sslSrv.setEnabledProtocols(tlsConfig.enabledProtocols().toArray(new String[0]));
            }
            if (tlsConfig.enabledCipherSuites() != null) {
                sslSrv.setEnabledCipherSuites(tlsConfig.enabledCipherSuites().toArray(new String[0]));
            }
            if (tlsConfig.needClientAuth()) {
                sslSrv.setNeedClientAuth(true);
            } else if (tlsConfig.wantClientAuth()) {
                sslSrv.setWantClientAuth(true);
            }
            sslSrv.bind(new InetSocketAddress(bindAddr, spec.port()), 128);
            this.serverSocket = sslSrv;
        } else {
            ServerSocket srv = new ServerSocket();
            srv.setReuseAddress(true);
            srv.bind(new InetSocketAddress(bindAddr, spec.port()), 128);
            this.serverSocket = srv;
        }

        int boundPort = serverSocket.getLocalPort();
        String advHost = bindAddr.isAnyLocalAddress()
                ? InetAddress.getLoopbackAddress().getHostAddress()
                : spec.host();
        this.advertisedLocator = spec.scheme().prefix + "/" + advHost + ":" + boundPort;

        virtualExecutor.submit(this::acceptLoop);
    }

    public int boundPort() {
        return serverSocket == null ? -1 : serverSocket.getLocalPort();
    }

    public String advertisedLocator() {
        return advertisedLocator;
    }

    public Scheme scheme() {
        return spec.scheme();
    }

    private void acceptLoop() {
        while (!closed.get()) {
            Socket sock;
            try {
                sock = serverSocket.accept();
            } catch (IOException e) {
                if (!closed.get()) {
                    LOG.log(Level.WARNING, "Accept error on " + advertisedLocator + ": " + e.getMessage());
                }
                return;
            }
            virtualExecutor.submit(() -> handleSocket(sock));
        }
    }

    private void handleSocket(Socket sock) {
        try {
            ServerLink link = spec.scheme().webSocket
                    ? new WsServerLink(sock, advertisedLocator, spec.scheme().secure ? tlsConfig : null)
                    : new StreamServerLink(sock, advertisedLocator, spec.scheme().secure ? tlsConfig : null);
            onAccepted.accept(link);
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.DEBUG, "Handshake rejected on " + advertisedLocator + ": " + e.getMessage());
            try { sock.close(); } catch (IOException ignored) {}
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        ServerSocket s = serverSocket;
        if (s != null) {
            try { s.close(); } catch (IOException ignored) {}
        }
    }
}
