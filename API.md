# API Guide

Everything public lives under `io.mdudel.zenoh.router` (plus `.bridge`, `.core`, `.transport`, `.auth`, and `.wire`). The package namespace doesn't overlap with `simple-zenoh-java-client`, so you can keep both JARs on the same classpath without split-package trouble.

## 1. Starting and configuring `ZenohRouter`

`ZenohRouter` implements `AutoCloseable`. Build one, call `.start()`, and close it when your application shuts down.

```java
ZenohRouter router = ZenohRouter.builder()
        .addListen("tcp/0.0.0.0:7447")
        .addListen("ws/0.0.0.0:8080")
        .multicastScouting(true)
        .adminSpace(true)
        .timestamping(true)
        .addInMemoryStorage("state/**")
        .build()
        .start();
```

If you're writing tests or embedding on dynamic ports, pass port `0` (`tcp/127.0.0.1:0`) and read `router.boundLocators()` right after `.start()`. Note that `multicastScouting` defaults to `false` on the programmatic builder so embedded tests don't grab UDP `7446` unless you ask for it (the CLI turns it on by default).

## 2. Using `LocalZenohSession` inside the host JVM

Calling `router.openLocalSession()` attaches a local `Face` straight to the routing tables. Nothing hits a socket unless a matching remote subscriber or queryable is on the other end.

### Pub/Sub and Delete

```java
LocalZenohSession session = router.openLocalSession();

// Callback subscriber (runs on virtual threads)
AutoCloseable sub = session.subscribe("telemetry/**", sample -> {
    if (sample.kind() == RouterSample.Kind.PUT) {
        System.out.println("PUT " + sample.keyExpr() + " = " + sample.payloadUtf8());
    } else {
        System.out.println("DEL " + sample.keyExpr());
    }
});

// Or pull-style blocking queue subscriber
try (LocalZenohSession.BlockingSubscription pull = session.subscribe("alerts/*")) {
    session.publishString("alerts/cpu", "high");
    RouterSample next = pull.receive(1, TimeUnit.SECONDS);
}

session.publishJson("telemetry/node1", "{\"ok\":true}");
session.delete("telemetry/node1");
```

### Queries (`get`) and Queryables

```java
// Serve queries inside your Java app
AutoCloseable qbl = session.declareQueryable("math/double", true, 0, query -> {
    try {
        int x = Integer.parseInt(query.parameters());
        query.replyString("math/double", Integer.toString(x * 2));
    } catch (NumberFormatException e) {
        query.replyError("expected an integer query parameter");
    }
});

// Call any queryable (local, remote client, storage, admin space, or bridged router)
List<QueryReply> replies = session.get("math/double?21", Duration.ofSeconds(2));
for (QueryReply r : replies) {
    if (r.isOk()) {
        System.out.println(r.sample().payloadUtf8()); // "42"
    } else {
        System.err.println("Queryable error: " + r.errorUtf8());
    }
}
```

If your queryable needs to finish work asynchronously on another future before sending `ResponseFinal`, call `query.deferFinal()` inside the handler and then `query.close()` when all replies are sent.

### Liveliness tokens and topic discovery

```java
AutoCloseable watch = session.livelinessSubscribe("services/**", true, event -> {
    System.out.println(event.kind() + ": " + event.keyExpr());
});

AutoCloseable token = session.declareLivelinessToken("services/order-engine");
// Closing token (or a remote client dropping its TCP/WS socket) fires EXPIRED.
```

You can also grab a one-shot snapshot of active declarations with `discoverSubscribers`, `discoverQueryables`, and `discoverTokens`.

## 3. TLS, mTLS, and CA-less `trustAllServers`

`TlsConfig` handles PEM chains, PKCS#8 / PKCS#1 RSA / SEC1 EC / Ed25519 private keys, and PKCS#12 keystores.

### Server mTLS on `tls/` and `wss/`

```java
TlsConfig serverTls = TlsConfig.builder()
        .keyStorePem(Path.of("router-cert.pem"), Path.of("router-key.pem"))
        .trustStorePem(Path.of("client-ca.pem"))
        .needClientAuth(true) // or .wantClientAuth(true) for optional client certs
        .build();

ZenohRouter router = ZenohRouter.builder()
        .serverTls(serverTls)
        .addListen("tls/0.0.0.0:7448")
        .addListen("wss/0.0.0.0:8443")
        .build()
        .start();
```

### Access control (`RouterAcl`) with mTLS identities

```java
RouterAcl acl = (identity, action, keyExpr) -> {
    if (identity.local()) return true;
    if (keyExpr.startsWith("admin/")) {
        return identity.peerSubjectDn()
                .map(dn -> dn.contains("CN=ops-console"))
                .orElse(false);
    }
    return true;
};
```

Pass `.acl(acl)` on `ZenohRouter.builder()`. Denied publications are dropped, denied queries immediately receive `ResponseFinal` so callers don't stall, and `router.metrics().aclDenials()` tracks the count.

## 4. Outbound bridging to upstream routers

When your embedded Java router needs to federate with an upstream `zenohd` router (or another `ZenohRouter`), add an `UpstreamBridgeConfig`:

```java
TlsConfig bridgeTls = TlsConfig.builder()
        .trustAllServers() // handy when mTLS client auth is used without a local server CA
        .keyStorePem(Path.of("edge-cert.pem"), Path.of("edge-key.pem"))
        .build();

UpstreamBridgeConfig bridge = UpstreamBridgeConfig.builder("tls/cloud-router.internal:7447")
        .tlsConfig(bridgeTls)
        .autoReconnect(true)
        .build();

ZenohRouter edgeRouter = ZenohRouter.builder()
        .addListen("tcp/127.0.0.1:7447")
        .addUpstreamBridge(bridge)
        .build()
        .start();
```

What the bridge does automatically:
- Subscribes to upstream subscribers, queryables (incrementing routing distance by `+1` so local queryables win `BEST_MATCHING` ties), and liveliness tokens via `Interest`.
- Propagates local and downstream client subscriptions, queryables, and tokens upstream without bouncing upstream declarations back in a loop.
- Reconnects with exponential backoff and re-syncs active declarations if the upstream link drops.

## 5. Admin space (`@/<zid>/router/**`)

When `adminSpace(true)` is active (the default), you can query:
- `@/<zid>/router` (or `@/*/router`) for router ZID, version, uptime, bound locators, entity counts, and traffic counters.
- `@/<zid>/router/faces` for active sessions, remote addresses, RX/TX bytes, and mTLS Subject DNs.
- `@/<zid>/router/subscribers`, `/queryables`, `/tokens`, and `/metrics`.

Because `KeyExpr` enforces Zenoh's verbatim `@` chunk rules, wildcard user subscribers on `**` never accidentally receive `@/...` admin keys.
