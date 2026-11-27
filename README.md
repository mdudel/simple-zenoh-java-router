# simple-zenoh-java-router

Need a Zenoh 1.x router inside a Java process without shipping a native `zenohd` binary or JNI libraries? That's what this repo is.

It's pure Java 21 with zero runtime dependencies. You can run it standalone from the command line, or drop `ZenohRouter` straight into an existing Spring, Quarkus, or plain JVM app and talk to external Rust, C, Python, ROS 2, and Java Zenoh clients over the real Zenoh 1.x wire protocol (`VERSION = 0x09`).

## Zenoh version alignment

We track upstream [eclipse-zenoh/zenoh](https://github.com/eclipse-zenoh/zenoh) releases with matching git branches:

- `main` always matches the newest supported Zenoh release (currently **Zenoh `1.10.2`**).
- Version branches like `1.10.2` stay pinned to that specific Zenoh release so you can check out an older version any time you need it.

## What's in the box

- **Listeners:** `tcp/host:port`, `tls/host:port` (one-way TLS, optional client cert, or strict mTLS), `ws/host:port`, and `wss/host:port` (pure-JDK RFC 6455 server framing, no Netty or Jetty).
- **Scouting:** UDP multicast `SCOUT` (`224.0.0.224:7446`) responder replying with `HELLO` locators.
- **Session layer:** 4-way handshake (`InitSyn` / `InitAck` / `OpenSyn` / `OpenAck`) with stateless AES-256-GCM cookies, optional RSA PKCS#1 v1.5 transport authentication, `DeclareKeyExpr` scope interning, `Fragment` splitting and reassembly for payloads larger than 64 KB, 8-level QoS priority queues (`DROP` and `BLOCK`), and `KeepAlive` lease watchdogs. Every connection runs on JDK 21 virtual threads.
- **Broker routing:** Wildcard `KeyExpr` pub/sub (`Put` and `Del`) with route caching and verbatim `@` chunk isolation, `Query` / `Queryable` multiplexing (`BEST_MATCHING`, `ALL`, `ALL_COMPLETE`, structured `Err` replies, and instant `ResponseFinal` when nothing matches), `Interest` discovery (`CURRENT`, `FUTURE`, `CURRENT_FUTURE`), and `Liveliness` tokens with automatic expiry on disconnect.
- **Embeddable in-JVM API:** `router.openLocalSession()` gives your Java code a direct in-memory `LocalZenohSession` (no loopback sockets, no wire serialization) for `publish`, `delete`, `subscribe`, `declareQueryable`, `get`, and liveliness.
- **Outbound upstream bridging:** Connect your Java router outbound to one or more upstream `zenohd` (or Java) routers over `tcp/`, `tls/`, `ws/`, or `wss/` (including CA-less mTLS via `trustAllServers()`), with auto-reconnect and loop-free declaration forwarding.
- **Built-in extras:** `@/<zid>/router/**` JSON admin space, optional `InMemoryStorage` late-joiner cache, and a `RouterAcl` hook that can inspect mTLS client certificates.

What we intentionally skip: native shared memory (`SHM`), QUIC, and cyclic link-state mesh gossip (`OAM` Dijkstra trees). Native Zenoh clients automatically fall back to normal socket payloads when `SHM` isn't advertised, and `UpstreamBridge` handles connecting out to an existing `zenohd` mesh.

## Build and run standalone

You'll need **JDK 21+** and Maven 3.9+.

```bash
mvn package
```

Start the router on the default `tcp/0.0.0.0:7447` listener with UDP multicast scouting on port `7446`:

```bash
runRouter.bat
```

Or pass listeners, in-memory storage prefixes, TLS/mTLS keys, and upstream bridges right on the command line:

```bash
java -jar target/simple-zenoh-java-router-1.0-SNAPSHOT.jar \
  --listen tcp/0.0.0.0:7447 \
  --listen wss/0.0.0.0:8443 \
  --tls-cert server-cert.pem --tls-key server-key.pem \
  --tls-ca client-ca.pem --mtls \
  --storage "app/config/**" \
  --connect tls/upstream.example.com:7447 \
  --connect-tls-cert bridge-cert.pem --connect-tls-key bridge-key.pem \
  --connect-trust-all-servers
```

Run `--help` to see every flag, or pass `--config router.properties` if you'd rather keep settings in a file.

## Embed it in 15 lines of Java

```java
try (ZenohRouter router = ZenohRouter.builder()
        .addListen("tcp/0.0.0.0:7447")
        .addInMemoryStorage("app/config/**")
        .build()
        .start();
     LocalZenohSession session = router.openLocalSession()) {

    session.declareQueryable("app/echo", true, 0, query ->
            query.replyString("app/echo", "got: " + query.parameters()));

    session.subscribe("sensors/**", sample ->
            System.out.println(sample.keyExpr() + " -> " + sample.payloadUtf8()));

    session.publishString("app/config/mode", "active");
}
```

Check out [API.md](API.md) for the full builder, TLS/mTLS, ACL, storage, query, and bridging walkthrough, or run `sample.zenoh.router.EmbeddedRouterSample` to see an embedded router talking to a TCP client live.
