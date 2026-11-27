# Pure-Java Zenoh Router: Feasibility & Architecture Assessment

**Target repository:** `D:\DEV\PROJECTS\simple-zenoh-java-router`  
**Reference baseline:** [eclipse-zenoh/zenoh](https://github.com/eclipse-zenoh/zenoh) `1.10.2` (wire protocol `VERSION = 0x09`)  
**Sibling client baseline:** `D:\DEV\PROJECTS\simple-zenoh-java-client` (pure JDK, zero runtime dependencies)

---

## 1. Executive Summary

Building a **pure-Java, zero-dependency Zenoh 1.x router** that runs standalone (like `zenohd`) **and** embeds directly inside any Java application is **practical and well-scoped**, provided we draw the same architectural boundary that upstream Rust Zenoh draws internally between a **Broker/Hub Router** and a **Full Link-State Mesh Router**:

1. **What Java applications actually need ("Broker Hat" + Optional Upstream Bridge):**
   In upstream `eclipse-zenoh/zenoh` (`zenoh/src/net/routing/hat/`), routing is split into pluggable "hats": `client`, `broker`, `peer`, and `router`.
   - The **`broker` hat** is a full Zenoh router for star/hub and embedded deployments: it accepts connections from any Zenoh client (Rust, C/C++, Python, Go, ROS 2 `rmw_zenoh_cpp`, Kotlin, and `simple-zenoh-java-client`) over TCP, TLS/mTLS, WS, and WSS; routes **Pub/Sub** (`PUT` + `DEL`), **Queries/Replies** (`get()` / `Queryable`), **Topic/Entity Discovery** (`INTEREST` / `DECLARE`), and **Liveliness Tokens**; answers **UDP Multicast Scouting** (`SCOUT` / `HELLO`); exposes the **`@/<zid>/router/**` admin space**; and provides an **in-process Java API** for the host JVM.
   - Adding an **Outbound Bridge Connector** lets the embedded/standalone Java router dial one or more upstream `zenohd` routers as a client session and forward declarations, pub/sub, and queries across the boundary.
   - **Estimated size:** **~6,500 to 9,000 new lines of Java** (on top of **~4,200 lines of wire/TLS/PEM code reusable directly** from `simple-zenoh-java-client`).

2. **What drives massive complexity in upstream `zenoh` (and is NOT needed in v1):**
   Upstream `eclipse-zenoh/zenoh` is >120k lines of Rust largely because of native POSIX/Windows shared-memory (`SHM`) zero-copy ring buffers, `io_uring`, QUIC/serial/Unix-pipe/VSOCK links, dynamic `.so`/`.dll` plugin loading, and the **`router` mesh hat** (`OAM` `LinkStateList` flooding, Dijkstra shortest-path spanning trees per `NodeId`, and Zenoh 1.9+ multi-region north/south gateways). None of those are required for a standalone hub router or an embedded Java router, and omitting `SHM` is 100% spec-compliant (native Zenoh clients automatically fall back to standard socket payloads when `ext_shm` is absent during `INIT`/`OPEN`).

---

## 2. Reuse Inventory from `simple-zenoh-java-client`

Roughly **40% to 45% of the low-level foundation already exists** and is battle-tested in `simple-zenoh-java-client`:

| Existing Component | Reuse Status | Router Notes |
| :--- | :--- | :--- |
| `VarInt`, `WBuf`, `RBuf`, `Extension` | **100% ready** | Full unsigned `u64` LEB128 + Z64/ZBuf/Unit TLV skipping. |
| `KeyExpr` (`ClassicIntersector`) | **95% ready** | Already implements symmetric wildcard `intersects(KeyExpr)` (`*`, `**`, `$*`) ported from Rust `classical.rs`. Needs one small addition: verbatim `@` chunk isolation so wildcard `**` subscribers do not match `@/**` admin keys unless explicitly prefixed with `@`. |
| `PemLoader` & `TlsConfig` | **95% ready** | Supports RSA/EC/Ed25519 PEM & PKCS12, mTLS, and `trustAllServers`. Needs `SSLServerSocketFactory` exposure and `needClientAuth` / `wantClientAuth` wiring on accepted sockets. |
| `StreamFramer` | **100% ready** | 2-byte little-endian `u16` batch framing (`<= 65,535` B). |
| `Qos`, `Priority`, `CongestionControl`, `Timestamp`, `TimestampStack`, `Encoding`, `ZenohId` | **100% ready** | Exact wire parity with Zenoh `1.10.2` (`VERSION = 0x09`), including `TsStack` (`0x07`). |
| `Scout` & `Hello` codecs | **100% ready** | Router flips the roles: listen for `Scout` on `224.0.0.224:7446`, reply with `Hello`. |
| `Declare` & all 9 `DeclareBody` codecs | **100% ready** | `DeclareKeyExpr`, `DeclareSubscriber`, `DeclareQueryable`, `DeclareToken`, `Undeclare*`, and `DeclareFinal` (`0x1A`) are all implemented. |
| `Interest`, `Push`, `Put`, `Close`, `KeepAlive`, `Frame` | **90% ready** | Needs `Del` (`0x02`) added alongside `Put` (`0x01`) inside `PushBody`, plus preservation of `Put` `SourceInfo`/`Attachment` extensions when forwarding. |
| `LoopbackZenohRouter` (test harness) | **Prototype reference** | Already demonstrates `InitSyn -> InitAck -> OpenSyn -> OpenAck` and `StreamFramer` accept loops in ~400 lines. |

---

## 3. Gap Analysis: What Must Be Built

### Layer A: Missing Wire Protocol Codecs (~1,200 LOC)

To interoperate with arbitrary Zenoh 1.x clients (which use queries, deletes, attachments, key interning, and payloads larger than 64 KB), the wire package needs:

1. **Transport Messages (`commons/zenoh-protocol/src/transport/`):**
   - **`Fragment` (`0x06`, flags `R | M | Z`)**: Mandatory whenever a serialized network message exceeds the negotiated `BatchSize` (max `65,535` bytes). Supports slicing outbound large payloads into sequential `Fragment` frames (`M=1` more fragments, `M=0` final fragment, plus `Patch >= 1` first/drop extensions) and per-channel reassembly on inbound links.
   - **Full `Init` / `Open` Server Codecs**:
     - `InitSyn.decode` + `InitAck.encode` supporting `FLAG_S` (`Resolution` for `FrameSN`/`RequestID` bit-widths and `BatchSize` negotiation), `ext_qos` (`0x01`), `ext_patch` (`0x07`), `ext_auth` (`0x03`), and stateless encrypted/HMAC `Cookie` generation (`AES/GCM/NoPadding` with an ephemeral router key, matching Rust `Zenoh080Cookie`).
     - `OpenSyn.decode` + `OpenAck.encode` supporting both millisecond (`T=0`) and second (`T=1`) lease encodings.
   - **Transport `Oam` (`0x00`)**: Decode and safely ignore/log link-level OAM messages.

2. **Network Messages (`commons/zenoh-protocol/src/network/`):**
   - **`Request` (`0x1C`, flags `N | M | Z`)**: Carries `request_id: z32`, `WireExpr` (`scope` + `suffix`), extensions (`QoS 0x1`, `Timestamp 0x2`, `NodeId 0x3`, `Target 0x4`, `Budget 0x5`, `Timeout 0x6`, `TsStack 0x7`), and `RequestBody`.
   - **`Response` (`0x1B`, flags `N | M | Z`)**: Carries `request_id: z32`, `WireExpr`, extensions (`QoS 0x1`, `Timestamp 0x2`, `ResponderId 0x3`, `TsStack 0x7`), and `ResponseBody`.
   - **`ResponseFinal` (`0x1A`, flag `Z`)**: Carries `request_id: z32` + optional extensions. Required to close every `get()` query lifecycle cleanly.
   - **Network `Oam` (`0x1F`)**: Decode envelope so peer-mode clients sending gossip/OAM do not trip frame decoding.

3. **Zenoh Payload Bodies (`commons/zenoh-protocol/src/zenoh/`):**
   - **`Del` (`0x02`)**: Companion to `Put` (`0x01`) inside `PushBody` and `ReplyBody` (carries optional `Timestamp`, `SourceInfo`, `Attachment`).
   - **`Query` (`0x03`)**: Inside `RequestBody` (carries `ConsolidationMode`, URL-style selector `parameters` e.g. `_time=[..]`, optional `SourceInfo`, optional payload value + `Encoding`, and `Attachment`).
   - **`Reply` (`0x04`) & `Err` (`0x05`)**: Inside `ResponseBody` (`Reply` wraps `Put` or `Del` with `ConsolidationMode`; `Err` carries query failure payload + `Encoding`).

---

### Layer B: Server Listeners & Transports (~1,500 LOC)

All four session transports can be implemented with **zero third-party JARs** using the standard JDK:

1. **TCP Listener (`tcp/host:port`)**: `ServerSocket` accept loop + `TCP_NODELAY` + `StreamFramer`.
2. **TLS / mTLS Listener (`tls/host:port`)**: `SSLServerSocket` configured from `TlsConfig`:
   - Supports server TLS only (`needClientAuth = false`), strict mTLS (`setNeedClientAuth(true)`), or optional mTLS (`setWantClientAuth(true)`).
   - Extracts verified peer `X509Certificate` Subject DN / SANs onto the session context for optional ACL authorization.
   - Server-side `ZenohRsaAuthenticator` (`AcceptFsm` mirror of our existing client RSA challenge-response) for transport-layer RSA pubkey auth.
3. **WebSocket & Secure WebSocket Listener (`ws/host:port`, `wss/host:port`)**:
   - Note: JDK's `java.net.http.WebSocket` is client-only. However, RFC 6455 server framing over an existing `Socket` / `SSLSocket` is ~250 lines of pure JDK code (HTTP/1.1 `Upgrade: websocket` header parse, `SHA-1` `Sec-WebSocket-Accept` key, client-to-server 4-byte XOR unmasking, binary frame read/write, Ping/Pong/Close control frames). This keeps runtime dependencies at **zero** while supporting browser/WSS Zenoh clients.
4. **UDP Multicast Scouting Responder (`224.0.0.224:7446`)**:
   - Listens for `SCOUT` packets where `whatAmIMatcher` includes `ROUTER` and replies unicast to the sender's UDP source with a `HELLO` listing the router's active `locators`. Optional periodic multicast `HELLO` beacon on startup/interval.

---

### Layer C: Link & Session ("Face") Management (~1,500 LOC)

In upstream Zenoh terminology, every connected client (and every in-JVM local client) is a **Face** (`FaceState`):

1. **Bidirectional `WireExpr` Interning (`DeclareKeyExpr` / `UndeclareKeyExpr`)**:
   - Official Rust/C/Python Zenoh clients routinely intern long key expressions (`DeclareKeyExpr(exprId = 1, "robot/arm/joint_states")`) and then send `PUSH(scope = 1, suffix = "", M = 1)`.
   - The router **must** maintain per-face `inboundKeyMappings` (`exprId -> prefix`) to resolve incoming keys into canonical full strings, and translate them back to full keys (or target-face-specific `ExprId`s) on egress. Without this, official Zenoh publishers with declared publishers will fail on their first mapped `PUSH`.
2. **Sequence Numbers, Reassembly & Priority Queues**:
   - Separate reliable and best-effort sequence counters per face, clamped to the negotiated `FrameSN` resolution (`u8`/`u16`/`u32`/`u64`).
   - Outbound writer per face supporting micro-batching (packing multiple pending `PUSH`/`DECLARE`/`RESPONSE` messages into a single `<= BatchSize` `FRAME`) and Zenoh's 8 QoS priorities (`CONTROL` through `BACKGROUND`), honoring `CongestionControl.DROP` vs `BLOCK` when a slow subscriber's outbound queue fills.
3. **Lease Watchdog & Clean Disconnect**:
   - Send `KEEP_ALIVE` at `lease / 4` when outbound traffic is idle; close unresponsive faces if silent past `lease`.
   - On face close, atomically remove all `Subscriber`, `Queryable`, `Token`, `KeyExpr`, and `Interest` state owned by that face, emit `Undeclare*` notifications to any other faces holding matching `FUTURE` interests, and fail-fast any in-flight `PendingQuery` waiting on that face so callers never hang.

---

### Layer D: Core Routing Engine (`Tables`) (~2,200 LOC)

```mermaid
flowchart LR
    subgraph Remote["Remote Zenoh Clients (TCP / TLS / mTLS / WS / WSS)"]
        C1["Rust / C / Python / ROS 2 Client"]
        C2["Pure-Java Zenoh Client"]
    end

    subgraph JVM["Host Java Application (or Standalone CLI Process)"]
        API["In-JVM ZenohNode API\n(Zero-Serialization Local Face)"]
        subgraph Router["Pure-Java Zenoh Router Core"]
            F["Face Manager\n(KeyExpr Interning, Batching, QoS, Fragment)"]
            T["Routing Tables\n(PubSub Trie + Intersection Cache)"]
            Q["Query Multiplexer\n(Request Fan-out & ResponseFinal)"]
            I["Interest & Liveliness Engine\n(CURRENT / FUTURE Replay)"]
            A["Admin Space\n(@/<zid>/router/**)"]
        end
    end

    U["Optional Upstream zenohd Bridge"]

    C1 <--> F
    C2 <--> F
    API <--> T
    API <--> Q
    API <--> I
    F <--> T
    F <--> Q
    F <--> I
    Q <--> A
    Router <--> U
```

1. **Pub/Sub Dispatcher (`PUT` & `DEL`)**:
   - Chunk-based prefix tree + `ConcurrentHashMap<String, RouteTarget[]>` route cache (mirroring Rust `Tables`).
   - First `PUSH` on a concrete key evaluates `KeyExpr.intersects` against declared subscribers and caches the target face list; subsequent `PUSH`es on that key route in `O(1)` hash lookup with zero wildcard recomputation. Any `DeclareSubscriber` / `UndeclareSubscriber` bumps the route-cache generation.
   - Loop suppression: do not route a `PUSH` back to its ingress `Face`.
   - Optional router HLC timestamping (`uhlc` monotonic `Timestamp` stamped if `Put.timestamp` is null and `timestamping = true`) + `TimestampStack` (`POINT_ROUTE` hop append if `TsStack` is present and route instrumentation is enabled).
2. **Query / Queryable Multiplexer (`Request` -> `Response`* -> `ResponseFinal`)**:
   - Essential for Java RPC/request-reply patterns, configuration fetches, late-joiner storage queries, and ROS 2 services.
   - Evaluates `QueryTarget` (`BEST_MATCHING` using `QueryableInfo.complete` + `distance`, `ALL`, `ALL_COMPLETE`).
   - Immediately returns `ResponseFinal` when zero queryables match (preventing client timeouts).
   - Tracks `PendingQuery` state: fans out `Request` with per-target rewritten `requestId`s, streams `Response` (`Reply` / `Err`) frames back to the requester face as they arrive, enforces query timeout, and emits the single terminal `ResponseFinal` once every target queryable has finalized (or disconnected/timed out).
3. **Interest & Declaration Replay (`CURRENT` / `FUTURE` / `CURRENT_FUTURE`)**:
   - Supports `OPT_KEYEXPRS`, `OPT_SUBSCRIBERS`, `OPT_QUERYABLES`, `OPT_TOKENS`, and `OPT_AGGREGATE`.
   - Replays matching declarations carrying `interest_id`, sends `DeclareFinal(interest_id)`, and forwards live `Declare` / `Undeclare` deltas for `FUTURE` / `CURRENT_FUTURE` interests until `Interest(Mode.FINAL)` arrives.
4. **Liveliness Tokens**:
   - Maintains active `DeclareToken` table per face; notifies liveliness subscribers via `DECLARE` / `UNDECLARE` on connect and abrupt disconnect.

---

### Layer E: Embeddable Java API, Admin Space & Optional Features (~1,200 LOC)

To make "adding Zenoh support to a Java application" effortless, the router should ship two entry points over the exact same engine:

1. **Embeddable In-Process API (`ZenohRouter` + `LocalZenohSession`)**:
   - Builder-configured lifecycle (`AutoCloseable`), embeddable in Spring Boot, Quarkus, Jakarta EE, desktop apps, or Android/edge services with zero external config files required.
   - Exposes `router.newLocalSession()` (an in-memory `Face` bypassing sockets/TLS/framing entirely):
     - `publish(keyExpr, payload, encoding, qos)` and `delete(keyExpr)`
     - `subscribe(keyExpr, callback)` / pull `Subscription`
     - `declareQueryable(keyExpr, complete, query -> query.reply(...) / query.replyErr(...))`
     - `get(selector, callbackOrFuture, timeout)` (client-side query execution!)
     - `declareLivelinessToken(keyExpr)` and `livelinessSubscribe(keyExpr, listener)`
2. **Standalone CLI Runner (`ZenohJavaRouterMain`)**:
   - Flags / `.properties` or minimal JSON config for `--listen tcp/0.0.0.0:7447`, `--listen tls/0.0.0.0:7448`, server cert/key, CA/mTLS mode, `--connect` upstream bridge endpoints, `--no-multicast-scouting`, and `--admin-space`.
3. **Admin Space (`@/<zid>/router/**`)**:
   - Virtual internal `Queryable` answering `@/<zid>/router` (and `@/*/router/**`) with JSON status: ZID, Zenoh protocol version, uptime, active listeners, connected client sessions (ZID, role, remote address, mTLS subject), declared subscribers/queryables/tokens, and RX/TX counters.
4. **Optional Value-Add Interceptors (Clean Java SPI)**:
   - **In-Memory Storage / Late-Joiner Cache**: Optional key-expression rules (e.g. `config/**`, `state/**`) where the router retains the latest `Put` (and honors `Del` tombstones by HLC timestamp), answering both `get()` queries and late-joining queries just like `zenoh-plugin-storage-manager`'s memory backend.
   - **Access Control (ACL) Interceptor**: Optional rule callbacks inspecting `(FaceIdentity, Action[PUT|DEL|SUB|QUERY|QUERYABLE|TOKEN], keyExpr)` using mTLS certificate CN/SANs or network interface.

---

## 4. Explicit Non-Goals for v1 (and Why)

| Upstream `zenohd` Feature | Recommendation for Pure-Java Router | Rationale |
| :--- | :--- | :--- |
| **Shared Memory (`SHM`)** | **Omit** | Native OS mmap/shm ABI; omitting `ext_shm` in `InitAck`/`OpenAck` makes every Zenoh client use standard socket buffers automatically. |
| **QUIC / Serial / Unix-Pipe / VSOCK** | **Omit in Core** | JDK has no stdlib QUIC stack. TCP + TLS/mTLS + WS + WSS keep runtime dependencies at zero. (QUIC could live in an optional separate adapter JAR later if ever needed.) |
| **Full Link-State Mesh (`hat/router` + `OAM` Dijkstra + Regions)** | **Defer (Use Upstream Bridge first)** | Arbitrary cyclic router-mesh graphs (`LinkStateList`, per-node spanning trees, Zenoh 1.9 Regions) add ~7,000+ LOC of distributed-graph protocol. A northbound bridge session to an existing `zenohd` mesh covers multi-node federation with a fraction of the complexity. |
| **JSON5 Config Parser** | **Keep Optional / Minimal** | Full `zenohd.json5` has hundreds of Rust-internal knobs. Prefer a fluent Java `Builder` + clean `.properties` / minimal JSON loader with zero external parser dependencies. |

---

## 5. Effort & Phased Implementation Roadmap

Total estimated scope for a complete, production-clean, pure-Java standalone + embeddable router: **~7,600 LOC of main code + ~3,000 LOC of unit & interoperability tests**, broken into 5 self-contained phases:

| Phase | Deliverable | Est. LOC | Verification Gate |
| :--- | :--- | :---: | :--- |
| **Phase 1: Core Broker & Session Faces (Pub/Sub + Delete + Key Interning)** | Project skeleton, `Init`/`Open` server handshake + cookie + `BatchSize`/`Resolution` negotiation, `Fragment` split/reassembly, `Del` codec, TCP + TLS/mTLS listeners, `DeclareKeyExpr` mapping table, `Pub/Sub` routing table + route cache, `KeepAlive`/lease reaper. | ~2,600 | Multi-client pub/sub, wildcard matching, >64 KB fragmented payloads, and mTLS verified against `simple-zenoh-java-client` and official Rust/Python Zenoh clients. |
| **Phase 2: Embeddable In-JVM API + Discovery (`INTEREST` / `DECLARE` / `Tokens` / `Scout`)** | Zero-socket `LocalZenohSession`, full `CURRENT`/`FUTURE`/`CURRENT_FUTURE` `Interest` replay + live updates, `Liveliness` tokens + disconnect undeclare, UDP multicast `SCOUT` -> `HELLO` responder. | ~1,600 | Host Java app embeds router, discovers topics/tokens, scouts router via `PureJavaZenohScout`, and exchanges live traffic with external TCP/TLS clients. |
| **Phase 3: Queries & Queryables (`Request` / `Response` / `ResponseFinal`) + Admin Space** | `Request`/`Response`/`ResponseFinal`/`Query`/`Reply`/`Err` codecs, `PendingQuery` fan-out/aggregation/timeout state machine, `get()` + `declareQueryable()` on the Java API, and `@/<zid>/router/**` JSON admin space. | ~1,800 | End-to-end `get()` queries (`BEST_MATCHING` and `ALL`), empty-match instant `ResponseFinal`, timeout/disconnect handling, and admin-space inspection. |
| **Phase 4: WebSocket (`ws` / `wss`) Listener + Upstream Router Bridge** | Pure-JDK RFC 6455 WebSocket/WSS server listener + outbound bridge connector forwarding subscriptions/publications/queries to an upstream `zenohd`. | ~1,000 | WSS client connects through router to upstream `zenohd` and exchanges pub/sub + queries bidirectionally. |
| **Phase 5: Operational Polish (Standalone CLI, ACLs, In-Memory Storage Cache)** | Standalone `main` CLI + config loader, optional mTLS-identity ACL interceptor, optional in-memory key-value storage/late-joiner queryable, priority congestion queues. | ~600 | Standalone `.jar` soak test, ACL allow/deny tests, late-joiner storage query tests. |

---

## 6. Key Design Decisions to Confirm Before Writing Code

1. **JDK Target (`17` vs `21`):**
   - **JDK 17** matches `simple-zenoh-java-client` (`pom.xml`) for maximum deployment compatibility, using daemon thread pools for accepted connections.
   - **JDK 21** unlocks **Virtual Threads** (`Executors.newVirtualThreadPerTaskExecutor()`), letting simple blocking `SSLSocket` / `ServerSocket` reader and writer loops scale to thousands of concurrent client sessions with minimal memory overhead and zero `SSLEngine` NIO complexity.
2. **Code Sharing with `simple-zenoh-java-client`:**
   - **Option A (Self-contained sibling repo, recommended for simplicity):** Copy/seed the `wire` and `transport` packages (`PemLoader`, `TlsConfig`, `StreamFramer`, `VarInt`, `KeyExpr`, message codecs) into `io.mdudel.zenoh.router.*` (or keep `io.mdudel.zenoh.purejava.wire.*`) so `simple-zenoh-java-router` builds standalone with zero external Maven coordinates, just like `simple-zenoh-java-client`.
   - **Option B (Maven dependency):** Depend on `io.mdudel.zenoh:simple-zenoh-java-client` or extract a shared `zenoh-purejava-wire` artifact.
3. **Queryables & `get()` in Phase 1 vs Phase 3:**
   - Confirm whether your target Java applications need **Pub/Sub + Discovery** first (fastest path to a working router) or also rely heavily on **`get()` / `Queryable` request-reply** from day one.
4. **Upstream Bridging vs Single-Node Hub:**
   - Confirm whether the Java router will mostly operate as a **single-node hub / embedded application gateway** for connected clients, or if **bridging to an external `zenohd` mesh** is an immediate requirement.
