# quicksilver-ADR-001: Pure Velocity Fork for Zero-Loading-Screen GoldLeaf Sharding

- **Status:** Accepted
- **Date:** 2026-11-29
- **Related ADRs:** `goldleaf-ADR-001` (Stage 4 native GoldLeaf sharding), `goldleaf-ADR-036` (spatial placement, crowd offload, elastic & multi-proxy scaling), `rtp-proxy-ADR-021` (seamless in-play Velocity transfers), `leafshard-ADR-004` (brokerless `N:M` proxy control ring), `leafshard-ADR-005` (geo-locale affinity & two-regime spillover)

## 1. Context

`GoldLeaf` provides native multi-node Folia region sharding (`dev.leafcraft.goldleaf.sharding`, opt-in via `goldleaf.yml`) and emits `LSHD` v1 (`0x4C534844`) UDP control-plane frames (`0x13` `FRAME_LEASE_SYNC` and `0x14` `FRAME_PLAYER_HANDOFF`) when a player crosses a remotely leased Folia region seam.

Stock Velocity `createConnectionRequest().connect()` transitions Minecraft `1.20.2+` clients back into `StateRegistry.CONFIG` (`ClientboundStartConfigurationPacket`), which wipes the client's chunk cache and displays the **"Downloading terrain..."** screen on every shard crossing. Requiring operators to install both a patched Velocity jar *and* a separate proxy plugin adds unnecessary deployment friction.

## 2. Decision

`Quicksilver` is a pure Velocity fork (`LeafCraftDev/Quicksilver`, based on `dev/4.0.0`) structured in two clean internal layers inside a single proxy jar (mirroring `GoldLeaf`'s two-layer fork architecture):

1. **Layer 1 — Thin Velocity Core Patch (`com.velocitypowered.proxy.connection.*`):**
   - `VelocityServerConnection` carries `seamlessTransfer` and a SHA-256 `registryFingerprint` computed from `RegistrySyncPacket` payloads during `ConfigSessionHandler`.
   - `ClientConfigSessionHandler` caches the client's `KnownPacksPacket` on `ConnectedPlayer` so proxy-side `CONFIG` handshakes replay identical known-pack responses.
   - `LoginSessionHandler` skips `ClientPlaySessionHandler#doSwitch()` when `seamlessTransfer` is active, keeping the client permanently in `StateRegistry.PLAY`.
   - `ConfigSessionHandler` completes the target backend's `CONFIG` phase proxy-side (answering `KeepAlivePacket`, `KnownPacksPacket`, and `ResourcePackRequestPacket` directly on the backend channel), verifies exact SHA-256 registry parity against the origin backend, and aborts fail-closed (`S-004`) for fallback to standard `createConnectionRequest()` on mismatch.
   - `SeamlessTransferGateHandler` installs a zero-trust Netty inbound gate during `SWAPPING_PIPES` that forwards only `KeepAlivePacket`, `PingIdentifyPacket`, and `ClientSettingsPacket` while dropping and `ReferenceCountUtil.release(...)`-ing all movement/interact/container packets (`rtp-proxy-ADR-021 §4`), guarded by a Netty event-loop timeout watchdog (`S-002`).
   - `TransitionSessionHandler` & `ClientPlaySessionHandler#handleSeamlessBackendJoinGame` atomically swap `ConnectedPlayer#connectedServer` without emitting `JoinGamePacket` (emitting a sanitized `RespawnPacket` with `dataToKeep = 0x03` only on dimension change), letting the target GoldLeaf shard stream ready chunks naturally.

2. **Layer 2 — Built-in GoldLeaf Shard Router (`dev.leafcraft.quicksilver.*`):**
   - `QuicksilverConfig` (`quicksilver.toml`, `enabled = false` by default, fail-closed validation per `S-004`).
   - `QuicksilverLshdCodec` & `QuicksilverLshdListener` (dedicated off-event-loop UDP `DatagramChannel` daemon thread per `S-005`, deterministic `AutoCloseable` teardown per `S-002`).
   - `QuicksilverShardRouter` maintaining an atomic CAS epoch-fenced lease table, per-player handoff deduplication and cooldown throttling, and invoking `ConnectedPlayer#connectSeamless(...)`.
   - `QuicksilverChunkFanOutStore` (opt-in via `chunk-fanout-dedup-enabled = false` default): deterministic **viewer-reference-counted** shared compressed chunk store keyed by `(worldId, chunkX, chunkZ, contentHash)` with **zero LRU cache**. Each unique chunk payload `ByteBuf` is retained once across all concurrent viewers (`1x` memory instead of `Nx` for `N` players at the same border), skips resending chunks a transferring player already holds (view-stitching in `BackendPlaySessionHandler#handleUnknown`), and deterministically frees the pooled `ByteBuf` immediately when the last viewer forgets the chunk (`ForgetLevelChunk`), switches dimension, or disconnects (`S-002`). An LRU cache was explicitly rejected to avoid eviction thrashing and memory-budget tuning loops.
   - Wired directly into `VelocityServer` startup and shutdown.

3. **Multi-Proxy Balancing (`M >= 2` Active-Active Instances) & Geo-Localized Edge Routing (`goldleaf-ADR-036`, `leafshard-ADR-004`, `leafshard-ADR-005`):**
   - **Soft-State Edge Replicas (Zero Redis / Zero etcd):** Each `Quicksilver` instance acts as an independent soft-state control-plane replica mirroring `0x13` leases, `0x1D` shard loads (`localeGroup`, `msptMeanMicros`, `msptP95Micros`, `activePlayers`), `0x1E` crowd-offload rosters, and `0x1F` (`FRAME_CLUSTER_MEMBERSHIP_SYNC`) peer tables directly over authenticated `LSHD` v1 UDP.
   - **Ingress Load Distribution:**
     - *Single-DC / LAN:* Front `M` `Quicksilver` instances behind an L4 TCP load balancer (HAProxy with `PROXY` protocol v2, NGINX stream, Envoy, or BGP ECMP/IPVS) or DNS Round-Robin / SRV records. Once connected, each player's TCP socket stays pinned to its ingress proxy, and all seamless backend switches (`ConnectedPlayer#connectSeamless`) execute locally inside that proxy.
     - *Geo-Distributed Edge PoPs:* Route players via GeoDNS / Anycast to their nearest regional `Quicksilver` proxy configured with a normalized lowercase `locale-group` (e.g., `"na-east"`, `"eu-central"`, `"cn-east"`, `"apac"`, defaulting to `"global"`).
   - **Brokerless Proxy-to-Proxy Gossip (`0x1F`) & Dynamic Shard Registration (`0x1D`):** Peer `Quicksilver` proxies share `cluster-secret` and gossip `0x1F` (`membershipEpoch`, `activeShards[]`, `activeProxies[]`, global player counts, and duplicate-UUID kick notices) off-event-loop (`S-005`), rejecting unauthenticated frames or stale `membershipEpoch` values fail-closed (`S-004`). Joining `GoldLeaf` shards register dynamically via `0x1D` against any seed proxy without editing `quicksilver.toml` or restarting proxies.
   - **Owner-Proxy `0x14` Delivery & `localeGroup` Forwarding:** On backend login, `Quicksilver` tags its `proxyId` and `locale-group` in forwarded metadata so `GoldLeafShardEngine` unicasts `0x14` (`FRAME_PLAYER_HANDOFF`) directly to the player's owning proxy in $O(1)$ and tracks per-region `localeGroup` occupancy for combat-frozen majority-locale lease migration (`leafshard-ADR-005`). When an owner-proxy tag is absent, `QuicksilverShardRouter` accepts all-proxy `0x14` fanout (`M <= 8`), acting only if `server.getPlayer(uuid)` is connected locally and ignoring unknown UUIDs in $O(1)$.
   - **Localized Two-Regime Co-Location & Spillover Routing:** When routing a player into a leased region whose primary shard is alive and unsaturated, `QuicksilverShardRouter` shall co-locate the player onto that primary shard (zero cross-shard overhead). For unleased wilderness regions, saturated primaries, or `0x1E` crowd-offload spillover, `QuicksilverShardRouter` shall select the lowest composite-load unsaturated shard in the proxy's own `locale-group` first — keeping `0x10`/`0x1C` traffic on local LAN and avoiding `80–160 ms` trans-oceanic RTT — falling back to global unsaturated shards only when all local-PoP shards are saturated.
   - **Zero-Downtime Proxy Drain & Upgrade:** Removing or upgrading a `Quicksilver` instance shall support both L4 health-check drain (stop accepting new logins) and active client evacuation via Minecraft `1.20.5+` native `TransferPacket` to another healthy `Quicksilver` proxy in the same `locale-group`.
   - **`quicksilver.toml` Multi-Proxy Keys (dormant when `enabled = false`):**
     ```toml
     proxy-id = "auto"               # Stable proxy ID for owner-proxy 0x14 tagging
     locale-group = "global"         # Normalized lowercase PoP tag (e.g. "na-east", "eu-central")
     cluster-secret = ""             # Shared secret authenticating 0x1D/0x1F frames fail-closed (S-004)
     peer-proxies = []               # Optional seed list of peer Quicksilver LSHD endpoints (host:port)
     ```

## 3. Consequences

- **Single-jar deployment:** Running a multi-node, multi-proxy GoldLeaf cluster requires only `Quicksilver` + `GoldLeaf` jars — zero plugins and zero external Redis/etcd brokers.
- **Zero overhead when disabled:** With `quicksilver.toml` `enabled = false` (default), `Quicksilver` behaves identically to stock Velocity.
- **Horizontal proxy & geo-edge scaling:** `M >= 2` active-active `Quicksilver` instances scale ingress bandwidth, DDoS resilience, and regional PoP latency linearly while preserving zero-loading-screen `ConnectedPlayer#connectSeamless` handoffs and localized shard affinity.
- **Fail-closed safety (`S-002`, `S-004`, `S-005`):** Registry mismatches, hung backends, unauthenticated `0x1D`/`0x1F` frames, stale `membershipEpoch` updates, or malformed UDP datagrams never deadlock client channels or corrupt state; eligible failures automatically fall back to standard Velocity transfers.
