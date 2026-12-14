/*
 * Copyright (C) 2026 LeafCraftDev / Quicksilver Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package dev.leafcraft.quicksilver;

import com.velocitypowered.api.proxy.ConnectionRequestBuilder;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.ToIntFunction;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Built-in Layer 2 GoldLeaf shard router for Quicksilver ({@code quicksilver-ADR-001}).
 *
 * <p>Consumes {@code LSHD} v1 {@code 0x13} ({@code FRAME_LEASE_SYNC}) and {@code 0x14}
 * ({@code FRAME_PLAYER_HANDOFF}) datagrams via {@link QuicksilverLshdListener}, maintains an
 * epoch-fenced region lease table for initial-login routing, and drives zero-loading-screen
 * {@link ConnectedPlayer#connectSeamless(RegisteredServer, long, boolean)} switches with
 * per-player deduplication, cooldown throttling, and fail-closed logging ({@code S-002},
 * {@code S-004}, {@code S-005}).</p>
 */
public final class QuicksilverShardRouter implements AutoCloseable {

  private static final Logger LOGGER = LogManager.getLogger(QuicksilverShardRouter.class);
  private static final byte[] EHRW_DOMAIN_PREFIX = "GL-HRW-v1\0".getBytes(StandardCharsets.UTF_8);
  private static final double TWO_POW_53 = (double) (1L << 53);
  private static final double MAX_STRICT_UNIT = Math.nextDown(1.0D);
  private static final int SUPER_REGION_SIZE = 4;
  private static final int HANDOFF_COOLDOWN_PRUNE_THRESHOLD = 1_024;

  /**
   * Key for an epoch-fenced region lease entry, scoped by multi-realm {@code serverGroup}
   * ({@code goldleaf-ADR-036} §3.10).
   */
  public record LeaseKey(String serverGroup, String worldId, int sectionX, int sectionZ) {
    /**
     * Normalizes {@code serverGroup} to lowercase, defaulting blank values to
     * {@link QuicksilverConfig#DEFAULT_SERVER_GROUP}.
     */
    public LeaseKey {
      serverGroup = normalizeServerGroup(serverGroup);
    }

    /**
     * Backward-compatible constructor defaulting {@code serverGroup} to
     * {@link QuicksilverConfig#DEFAULT_SERVER_GROUP}.
     */
    public LeaseKey(final String worldId, final int sectionX, final int sectionZ) {
      this(QuicksilverConfig.DEFAULT_SERVER_GROUP, worldId, sectionX, sectionZ);
    }
  }

  /**
   * Seam for executing a seamless player handoff (wired to {@link ConnectedPlayer#connectSeamless}
   * in production and injectable for deterministic unit tests).
   */
  @FunctionalInterface
  public interface HandoffExecutor {
    CompletableFuture<Boolean> executeHandoff(
        UUID playerId,
        String targetServerName,
        long gateTimeoutMs,
        boolean fallbackToStandard
    );
  }

  /**
   * Seam for dynamically registering discovered GoldLeaf backend shards in Velocity
   * ({@code goldleaf-ADR-036} §3.8).
   */
  @FunctionalInterface
  public interface ServerRegistrar {
    void registerServer(String serverName, InetSocketAddress address);
  }

  /**
   * Structured outcome of proxy-initiated backend crash failover and lease evacuation
   * ({@code goldleaf-ADR-036} §3.6, {@code leafshard-ADR-004}).
   */
  public record FailoverEvacuationResult(
      String failedShardId,
      @Nullable String targetShardId,
      @Nullable String targetServerName,
      int evacuatedLeaseCount,
      long membershipEpoch
  ) {
  }

  private record ShardHeartbeatState(
      QuicksilverLshdCodec.ShardHeartbeatLoad heartbeat,
      long receivedAtMillis
  ) {
  }

  private final QuicksilverConfig config;
  private final HandoffExecutor handoffExecutor;
  private final ServerRegistrar serverRegistrar;
  private final ToIntFunction<String> liveConnectedPlayersLookup;
  private final LongSupplier clockMillis;
  private final ConcurrentHashMap<String, AtomicInteger> pendingLoginsSinceHeartbeat =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<LeaseKey, QuicksilverLshdCodec.LeaseSync> leases =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<LeaseKey, QuicksilverLshdCodec.CrowdOffloadSync>
      crowdOffloadRosters = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ShardHeartbeatState> shardHeartbeats =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, String> shardServerGroups =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Long> lastHeartbeatSeqByOrigin =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, QuicksilverLshdCodec.ShardMemberRecord> shardMembers =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, QuicksilverLshdCodec.ProxyMemberRecord> proxyMembers =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Long> lastMembershipSeqByProxy =
      new ConcurrentHashMap<>();
  private final AtomicLong membershipEpoch = new AtomicLong(1L);
  private final AtomicLong membershipFrameSeq = new AtomicLong(0L);
  private final Object gossipSendLock = new Object();
  private final Set<UUID> inFlightHandoffs = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<UUID, Long> lastHandoffMillis = new ConcurrentHashMap<>();
  private final @Nullable QuicksilverChunkFanOutStore chunkFanOutStore;
  private final @Nullable QuicksilverEntityFanOutRouter entityFanOutRouter;
  private final @Nullable QuicksilverGlobalTabListManager globalTabListManager;
  private volatile @Nullable QuicksilverLshdListener listener;
  private volatile @Nullable ScheduledExecutorService gossipExecutor;

  /**
   * Creates a router wired to a live {@link VelocityServer}.
   *
   * @param server Velocity proxy server
   * @param config validated Quicksilver configuration
   */
  public QuicksilverShardRouter(final VelocityServer server, final QuicksilverConfig config) {
    this(
        config,
        createVelocityExecutor(Objects.requireNonNull(server, "server")),
        createVelocityServerRegistrar(server),
        serverName -> server.getServer(serverName)
            .map(s -> s.getPlayersConnected().size())
            .orElse(0),
        System::currentTimeMillis
    );
  }

  /**
   * Creates a router with an injectable handoff executor and clock for deterministic tests.
   *
   * @param config          validated Quicksilver configuration
   * @param handoffExecutor handoff executor seam
   * @param clockMillis     monotonic/wall clock in milliseconds
   */
  public QuicksilverShardRouter(
      final QuicksilverConfig config,
      final HandoffExecutor handoffExecutor,
      final LongSupplier clockMillis
  ) {
    this(config, handoffExecutor, (ignoredName, ignoredAddr) -> {
    }, ignored -> 0, clockMillis);
  }

  /**
   * Creates a router with injectable handoff executor, dynamic server registrar, and clock.
   *
   * @param config          validated Quicksilver configuration
   * @param handoffExecutor handoff executor seam
   * @param serverRegistrar dynamic backend registration seam
   * @param clockMillis     monotonic/wall clock in milliseconds
   */
  public QuicksilverShardRouter(
      final QuicksilverConfig config,
      final HandoffExecutor handoffExecutor,
      final ServerRegistrar serverRegistrar,
      final LongSupplier clockMillis
  ) {
    this(config, handoffExecutor, serverRegistrar, ignored -> 0, clockMillis);
  }

  /**
   * Creates a router with injectable handoff executor, dynamic server registrar, live connected
   * player lookup, and clock.
   *
   * @param config                     validated Quicksilver configuration
   * @param handoffExecutor            handoff executor seam
   * @param serverRegistrar            dynamic backend registration seam
   * @param liveConnectedPlayersLookup live per-server connected player count lookup
   * @param clockMillis                monotonic/wall clock in milliseconds
   */
  public QuicksilverShardRouter(
      final QuicksilverConfig config,
      final HandoffExecutor handoffExecutor,
      final ServerRegistrar serverRegistrar,
      final ToIntFunction<String> liveConnectedPlayersLookup,
      final LongSupplier clockMillis
  ) {
    this.config = Objects.requireNonNull(config, "config");
    this.handoffExecutor = Objects.requireNonNull(handoffExecutor, "handoffExecutor");
    this.serverRegistrar = Objects.requireNonNull(serverRegistrar, "serverRegistrar");
    this.liveConnectedPlayersLookup =
        Objects.requireNonNull(liveConnectedPlayersLookup, "liveConnectedPlayersLookup");
    this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
    this.chunkFanOutStore = config.chunkFanoutDedupEnabled()
        ? new QuicksilverChunkFanOutStore()
        : null;
    this.entityFanOutRouter = config.enabled()
        ? new QuicksilverEntityFanOutRouter()
        : null;
    this.globalTabListManager = (config.enabled() && config.globalTabListEnabled())
        ? new QuicksilverGlobalTabListManager()
        : null;
    this.shardServerGroups.putAll(config.shardToServerGroup());
  }

  /**
   * Resolves the normalized multi-realm {@code serverGroup} for {@code shardId}
   * ({@code goldleaf-ADR-036} §3.10).
   *
   * @param shardId GoldLeaf shard identifier
   * @return normalized lowercase server group
   */
  public String resolveServerGroupForShard(final String shardId) {
    if (shardId == null || shardId.isBlank()) {
      return QuicksilverConfig.DEFAULT_SERVER_GROUP;
    }
    final String learned = this.shardServerGroups.get(shardId);
    if (learned != null) {
      return learned;
    }
    return this.config.resolveServerGroup(shardId);
  }

  /**
   * Returns {@code true} when {@code shardId} is known to the active Quicksilver shard router
   * (via config, heartbeats, membership gossip, or active leases).
   *
   * @param shardId backend server name
   * @return {@code true} if managed as a GoldLeaf shard
   */
  public boolean isManagedShard(final @Nullable String shardId) {
    if (!this.config.enabled() || shardId == null || shardId.isBlank()) {
      return false;
    }
    if (shardId.equals(this.config.defaultShard())
        || this.shardHeartbeats.containsKey(shardId)
        || this.shardMembers.containsKey(shardId)
        || this.shardServerGroups.containsKey(shardId)) {
      return true;
    }
    for (final QuicksilverLshdCodec.LeaseSync lease : this.leases.values()) {
      if (shardId.equals(lease.ownerShardId())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns {@code true} when both {@code fromShardId} and {@code toShardId} are distinct managed
   * shards belonging to the same sharded {@code server-group}.
   *
   * <p>Manual {@code /server} jumps between two shards of the same spatial realm conflict with
   * lease ownership and immediately bounce the player back; cross-realm switches (e.g. survival to
   * factions or an unmanaged lobby) remain allowed.</p>
   *
   * @param fromShardId player's current backend server name
   * @param toShardId   requested target backend server name
   * @return {@code true} if both are distinct managed shards in the same realm
   */
  public boolean isSameManagedShardGroup(
      final @Nullable String fromShardId,
      final @Nullable String toShardId
  ) {
    if (fromShardId == null || toShardId == null || fromShardId.equals(toShardId)) {
      return false;
    }
    if (!this.isManagedShard(fromShardId) || !this.isManagedShard(toShardId)) {
      return false;
    }
    return this.resolveServerGroupForShard(fromShardId)
        .equals(this.resolveServerGroupForShard(toShardId));
  }

  private static String normalizeServerGroup(final @Nullable String raw) {
    if (raw == null || raw.isBlank()) {
      return QuicksilverConfig.DEFAULT_SERVER_GROUP;
    }
    return raw.trim().toLowerCase(Locale.ROOT);
  }

  /**
   * Returns the deterministic viewer-reference-counted chunk fan-out store when
   * {@code chunk-fanout-dedup-enabled = true}, or {@code null} when disabled.
   *
   * @return active chunk fan-out store, or {@code null}
   */
  public @Nullable QuicksilverChunkFanOutStore getChunkFanOutStore() {
    return this.chunkFanOutStore;
  }

  /**
   * Returns the proxy-side hotspot entity broadcast fan-out router when sharding is enabled,
   * or {@code null} when disabled.
   *
   * @return active entity fan-out router, or {@code null}
   */
  public @Nullable QuicksilverEntityFanOutRouter getEntityFanOutRouter() {
    return this.entityFanOutRouter;
  }

  /**
   * Returns the proxy-owned global tab list manager when sharding and
   * {@code global-tab-list-enabled = true}, or {@code null} when disabled.
   *
   * @return active global tab list manager, or {@code null}
   */
  public @Nullable QuicksilverGlobalTabListManager getGlobalTabListManager() {
    return this.globalTabListManager;
  }

  /**
   * Starts the UDP {@code LSHD} control-plane listener if {@link QuicksilverConfig#enabled()} is
   * {@code true}.
   *
   * @throws IOException if binding the UDP socket fails
   */
  public void start() throws IOException {
    if (!this.config.enabled()) {
      return;
    }
    if (this.listener != null) {
      return;
    }
    this.listener = QuicksilverLshdListener.bind(
        this.config.bindHost(),
        this.config.bindPort(),
        this::onLeaseSync,
        this::onPlayerHandoff,
        this::onShardHeartbeat,
        this::onClusterMembershipSync,
        this::onCrowdOffloadSync,
        this.config.clusterSecret()
    );
    final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(runnable -> {
      final Thread t = new Thread(runnable, "quicksilver-lshd-gossip");
      t.setDaemon(true);
      return t;
    });
    this.gossipExecutor = exec;
    final long intervalMs = this.config.membershipGossipIntervalMs();
    exec.scheduleAtFixedRate(() -> {
      try {
        this.sweepSuspectShards();
        this.broadcastMembershipGossip();
      } catch (final RuntimeException ex) {
        LOGGER.warn("[Quicksilver S-004] Periodic 0x1F gossip tick failed: {}", ex.getMessage(), ex);
      }
    }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    LOGGER.info("[Quicksilver] Built-in GoldLeaf shard router listening for LSHD UDP on {}",
        this.listener.getBoundAddress());
  }

  public @Nullable QuicksilverLshdListener getListener() {
    return this.listener;
  }

  public QuicksilverConfig getConfig() {
    return this.config;
  }

  /**
   * Applies an inbound {@code 0x13} {@link QuicksilverLshdCodec.LeaseSync} using atomic CAS
   * epoch fencing so stale lease epochs are always rejected.
   *
   * @param incoming lease announcement
   * @return {@code true} if the lease was installed or updated, {@code false} if rejected as stale
   */
  public boolean onLeaseSync(final QuicksilverLshdCodec.LeaseSync incoming) {
    Objects.requireNonNull(incoming, "incoming");
    final String serverGroup = this.resolveServerGroupForShard(incoming.ownerShardId());
    final LeaseKey key = new LeaseKey(
        serverGroup, incoming.worldId(), incoming.sectionX(), incoming.sectionZ());
    final boolean[] accepted = {false};
    this.leases.compute(key, (ignored, existing) -> {
      if (existing != null && incoming.leaseEpoch() < existing.leaseEpoch()) {
        return existing;
      }
      accepted[0] = true;
      return incoming;
    });
    return accepted[0];
  }

  /**
   * Ingests an authenticated {@code 0x1D} shard heartbeat with anti-replay clock-skew and
   * monotonic sequence verification ({@code goldleaf-ADR-036} A.1.1, A.1.2, {@code S-004}).
   *
   * @param heartbeat decoded shard heartbeat
   * @return {@code true} if accepted, {@code false} if rejected as stale or skewed
   */
  public boolean onShardHeartbeat(final QuicksilverLshdCodec.ShardHeartbeatLoad heartbeat) {
    Objects.requireNonNull(heartbeat, "heartbeat");
    final long now = this.clockMillis.getAsLong();
    final long skew = Math.abs(now - heartbeat.timestampMillis());
    if (skew > this.config.clockSkewMaxMs()) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x1D heartbeat from '{}' due to clock skew "
          + "({} ms > {} ms)", heartbeat.nodeId(), skew, this.config.clockSkewMaxMs());
      return false;
    }
    final boolean[] accepted = {false};
    this.lastHeartbeatSeqByOrigin.compute(heartbeat.nodeId(), (ignored, lastSeq) -> {
      if (lastSeq != null && heartbeat.frameSeq() <= lastSeq) {
        return lastSeq;
      }
      accepted[0] = true;
      return heartbeat.frameSeq();
    });
    if (!accepted[0]) {
      LOGGER.warn("[Quicksilver S-004] Rejected replayed 0x1D heartbeat from '{}' (frameSeq={})",
          heartbeat.nodeId(), heartbeat.frameSeq());
      return false;
    }
    this.shardHeartbeats.put(heartbeat.nodeId(), new ShardHeartbeatState(heartbeat, now));
    this.pendingLoginsSinceHeartbeat.remove(this.config.resolveServerName(heartbeat.nodeId()));
    this.shardServerGroups.put(heartbeat.nodeId(), normalizeServerGroup(heartbeat.serverGroup()));
    final int state = heartbeat.isDraining()
        ? QuicksilverLshdCodec.MEMBER_STATE_DRAINING
        : QuicksilverLshdCodec.MEMBER_STATE_ACTIVE;
    final QuicksilverLshdCodec.ShardMemberRecord record = new QuicksilverLshdCodec.ShardMemberRecord(
        heartbeat.nodeId(),
        heartbeat.localeGroup().toLowerCase(Locale.ROOT),
        heartbeat.mcHost(),
        heartbeat.mcPort(),
        heartbeat.lshdHost(),
        heartbeat.lshdPort(),
        heartbeat.capacityWeightMilli(),
        state,
        now
    );
    final QuicksilverLshdCodec.ShardMemberRecord prev =
        this.shardMembers.put(heartbeat.nodeId(), record);
    final boolean endpointChanged = prev == null
        || !prev.mcHost().equals(record.mcHost())
        || prev.mcPort() != record.mcPort();
    if (endpointChanged && !record.mcHost().isBlank() && record.mcPort() > 0) {
      this.serverRegistrar.registerServer(
          this.config.resolveServerName(record.nodeId()),
          new InetSocketAddress(record.mcHost(), record.mcPort())
      );
    }
    if (prev == null || prev.state() != record.state() || endpointChanged) {
      this.membershipEpoch.incrementAndGet();
      this.broadcastMembershipGossip();
    }
    return true;
  }

  /**
   * Ingests an authenticated {@code 0x1F} {@link QuicksilverLshdCodec.ClusterMembershipSync} frame
   * using {@code goldleaf-ADR-036} A.4 Equal-Epoch LWW-Element-Set merge and stale-epoch
   * rejection ({@code S-004}).
   *
   * @param incoming decoded membership sync payload
   * @return {@code true} if accepted, {@code false} if self-originated, skewed, replayed, or stale
   */
  public boolean onClusterMembershipSync(
      final QuicksilverLshdCodec.ClusterMembershipSync incoming
  ) {
    Objects.requireNonNull(incoming, "incoming");
    if (this.config.proxyId().equals(incoming.originProxyId())) {
      return false;
    }
    final long now = this.clockMillis.getAsLong();
    final long skew = Math.abs(now - incoming.timestampMillis());
    if (skew > this.config.clockSkewMaxMs()) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x1F membership sync from '{}' due to clock skew "
          + "({} ms > {} ms)", incoming.originProxyId(), skew, this.config.clockSkewMaxMs());
      return false;
    }
    final boolean[] seqAccepted = {false};
    this.lastMembershipSeqByProxy.compute(incoming.originProxyId(), (ignored, lastSeq) -> {
      if (lastSeq != null && incoming.frameSeq() <= lastSeq) {
        return lastSeq;
      }
      seqAccepted[0] = true;
      return incoming.frameSeq();
    });
    if (!seqAccepted[0]) {
      LOGGER.warn("[Quicksilver S-004] Rejected replayed 0x1F membership sync from '{}' "
          + "(frameSeq={})", incoming.originProxyId(), incoming.frameSeq());
      return false;
    }

    final long localEpoch = this.membershipEpoch.get();
    if (incoming.membershipEpoch() < localEpoch) {
      LOGGER.warn("[Quicksilver S-004] Rejected stale 0x1F membership sync from '{}' "
          + "(incomingEpoch={} < localEpoch={})",
          incoming.originProxyId(), incoming.membershipEpoch(), localEpoch);
      return false;
    }

    boolean changed = false;
    if (incoming.membershipEpoch() > localEpoch) {
      this.membershipEpoch.accumulateAndGet(incoming.membershipEpoch(), Math::max);
    }

    for (final QuicksilverLshdCodec.ShardMemberRecord incShard : incoming.activeShards()) {
      final boolean[] updated = {false};
      final QuicksilverLshdCodec.ShardMemberRecord merged =
          this.shardMembers.compute(incShard.nodeId(), (ignored, existing) -> {
            if (existing == null) {
              updated[0] = true;
              return incShard;
            }
            if (incoming.membershipEpoch() > localEpoch) {
              if (incShard.lastHeartbeatMillis() >= existing.lastHeartbeatMillis()) {
                updated[0] = !existing.equals(incShard);
                return incShard;
              }
              return existing;
            }
            // Equal-epoch LWW-Element-Set merge (goldleaf-ADR-036 A.4):
            // (lastHeartbeatMillis DESC, stateOrdinal DESC [SUSPECT > DRAINING > ACTIVE],
            //  originProxyId ASC)
            if (shouldIncomingShardWinEqualEpoch(existing, incShard, incoming.originProxyId())) {
              updated[0] = !existing.equals(incShard);
              return incShard;
            }
            return existing;
          });
      if (updated[0]) {
        changed = true;
        if (merged != null && !merged.mcHost().isBlank() && merged.mcPort() > 0) {
          this.serverRegistrar.registerServer(
              this.config.resolveServerName(merged.nodeId()),
              new InetSocketAddress(merged.mcHost(), merged.mcPort())
          );
        }
      }
    }

    for (final QuicksilverLshdCodec.ProxyMemberRecord incProxy : incoming.activeProxies()) {
      if (this.config.proxyId().equals(incProxy.proxyId())) {
        continue;
      }
      final boolean[] updated = {false};
      this.proxyMembers.compute(incProxy.proxyId(), (ignored, existing) -> {
        if (existing == null) {
          updated[0] = true;
          return incProxy;
        }
        if (incoming.membershipEpoch() > localEpoch) {
          if (incProxy.lastHeartbeatMillis() >= existing.lastHeartbeatMillis()) {
            updated[0] = !existing.equals(incProxy);
            return incProxy;
          }
          return existing;
        }
        if (shouldIncomingProxyWinEqualEpoch(existing, incProxy, incoming.originProxyId())) {
          updated[0] = !existing.equals(incProxy);
          return incProxy;
        }
        return existing;
      });
      if (updated[0]) {
        changed = true;
      }
    }

    if (incoming.membershipEpoch() == localEpoch && changed) {
      this.membershipEpoch.incrementAndGet();
      this.broadcastMembershipGossip();
    }
    return true;
  }

  private boolean shouldIncomingShardWinEqualEpoch(
      final QuicksilverLshdCodec.ShardMemberRecord existing,
      final QuicksilverLshdCodec.ShardMemberRecord incoming,
      final String incomingOriginProxyId
  ) {
    if (incoming.lastHeartbeatMillis() != existing.lastHeartbeatMillis()) {
      return incoming.lastHeartbeatMillis() > existing.lastHeartbeatMillis();
    }
    if (incoming.state() != existing.state()) {
      return incoming.state() > existing.state();
    }
    return incomingOriginProxyId.compareTo(this.config.proxyId()) < 0;
  }

  private boolean shouldIncomingProxyWinEqualEpoch(
      final QuicksilverLshdCodec.ProxyMemberRecord existing,
      final QuicksilverLshdCodec.ProxyMemberRecord incoming,
      final String incomingOriginProxyId
  ) {
    if (incoming.lastHeartbeatMillis() != existing.lastHeartbeatMillis()) {
      return incoming.lastHeartbeatMillis() > existing.lastHeartbeatMillis();
    }
    if (incoming.state() != existing.state()) {
      return incoming.state() > existing.state();
    }
    return incomingOriginProxyId.compareTo(this.config.proxyId()) < 0;
  }

  /**
   * Sweeps registered shards and marks any shard silent for at least
   * {@link QuicksilverConfig#shardEvictTimeoutMs()} as {@code SUSPECT} ({@code goldleaf-ADR-036}).
   *
   * @return number of shards newly transitioned to {@code SUSPECT}
   */
  public int sweepSuspectShards() {
    final long now = this.clockMillis.getAsLong();
    final long evictTimeoutMs = this.config.shardEvictTimeoutMs();
    int newlySuspect = 0;
    for (final Map.Entry<String, QuicksilverLshdCodec.ShardMemberRecord> entry
        : this.shardMembers.entrySet()) {
      final QuicksilverLshdCodec.ShardMemberRecord rec = entry.getValue();
      if (rec.state() != QuicksilverLshdCodec.MEMBER_STATE_SUSPECT
          && (now - rec.lastHeartbeatMillis()) >= evictTimeoutMs) {
        final QuicksilverLshdCodec.ShardMemberRecord suspect =
            new QuicksilverLshdCodec.ShardMemberRecord(
                rec.nodeId(),
                rec.localeGroup(),
                rec.mcHost(),
                rec.mcPort(),
                rec.lshdHost(),
                rec.lshdPort(),
                rec.capacityWeightMilli(),
                QuicksilverLshdCodec.MEMBER_STATE_SUSPECT,
                now
            );
        if (this.shardMembers.replace(entry.getKey(), rec, suspect)) {
          newlySuspect++;
        }
      }
    }
    if (newlySuspect > 0) {
      this.membershipEpoch.incrementAndGet();
      this.broadcastMembershipGossip();
    }
    this.pruneExpiredHandoffCooldowns();
    return newlySuspect;
  }

  /**
   * Builds a {@code 0x1F} {@link QuicksilverLshdCodec.ClusterMembershipSync} snapshot representing
   * this proxy's current cluster view.
   *
   * @return current membership sync payload
   */
  public QuicksilverLshdCodec.ClusterMembershipSync buildMembershipSync() {
    final long now = this.clockMillis.getAsLong();
    final List<QuicksilverLshdCodec.ProxyMemberRecord> proxies = new ArrayList<>();
    final QuicksilverLshdListener active = this.listener;
    final int localLshdPort = active != null
        ? active.getBoundAddress().getPort()
        : (this.config.bindPort() > 0 ? this.config.bindPort() : QuicksilverConfig.DEFAULT_BIND_PORT);
    String publicHost = "";
    int publicPort = 0;
    if (!this.config.publicAddress().isEmpty()) {
      final InetSocketAddress parsed = parseHostPort(this.config.publicAddress());
      if (parsed != null) {
        publicHost = parsed.getHostString();
        publicPort = parsed.getPort();
      }
    }
    proxies.add(new QuicksilverLshdCodec.ProxyMemberRecord(
        this.config.proxyId(),
        this.config.localeGroup(),
        this.config.bindHost(),
        localLshdPort,
        publicHost,
        publicPort,
        0,
        QuicksilverLshdCodec.MEMBER_STATE_ACTIVE,
        now
    ));
    proxies.addAll(this.proxyMembers.values());
    final List<QuicksilverLshdCodec.ShardMemberRecord> shards =
        new ArrayList<>(this.shardMembers.values());
    return new QuicksilverLshdCodec.ClusterMembershipSync(
        this.config.proxyId(),
        this.membershipEpoch.get(),
        this.membershipFrameSeq.updateAndGet(prev -> Math.max(prev + 1L, now)),
        0,
        now,
        shards,
        proxies,
        List.of()
    );
  }

  /**
   * Broadcasts an authenticated {@code 0x1F} membership gossip datagram to all peer proxies and
   * known shards when the UDP listener is active ({@code S-005}).
   *
   * @return number of datagrams sent
   */
  public int broadcastMembershipGossip() {
    synchronized (this.gossipSendLock) {
      final QuicksilverLshdListener active = this.listener;
      if (active == null || active.isClosed()) {
        return 0;
      }
      final byte[] frameBytes;
      try {
        frameBytes = QuicksilverLshdCodec.encodeClusterMembershipSync(
            this.buildMembershipSync(), this.config.clusterSecret());
      } catch (final IOException ex) {
        LOGGER.warn("[Quicksilver S-004] Failed to encode 0x1F membership gossip: {}",
            ex.getMessage());
        return 0;
      }
      int sent = 0;
      final Set<InetSocketAddress> sentTargets = new java.util.HashSet<>();
      for (final String peerEndpoint : this.config.peerProxies()) {
        final InetSocketAddress addr = parseHostPort(peerEndpoint);
        if (addr != null && !addr.isUnresolved() && sentTargets.add(addr)
            && active.sendFrame(addr, frameBytes)) {
          sent++;
        }
      }
      for (final QuicksilverLshdCodec.ProxyMemberRecord proxy : this.proxyMembers.values()) {
        if (!proxy.lshdHost().isBlank() && proxy.lshdPort() > 0) {
          final InetSocketAddress addr = new InetSocketAddress(proxy.lshdHost(), proxy.lshdPort());
          if (!addr.isUnresolved() && sentTargets.add(addr) && active.sendFrame(addr, frameBytes)) {
            sent++;
          }
        }
      }
      for (final QuicksilverLshdCodec.ShardMemberRecord shard : this.shardMembers.values()) {
        if (shard.state() != QuicksilverLshdCodec.MEMBER_STATE_SUSPECT
            && !shard.lshdHost().isBlank() && shard.lshdPort() > 0) {
          final InetSocketAddress addr = new InetSocketAddress(shard.lshdHost(), shard.lshdPort());
          if (!addr.isUnresolved() && sentTargets.add(addr) && active.sendFrame(addr, frameBytes)) {
            sent++;
          }
        }
      }
      return sent;
    }
  }

  /**
   * Handles a backend shard disconnect or crash (porting {@code VelocityLeafShardPlugin#onKickedFromServer}):
   * marks {@code failedShardId} as {@code SUSPECT}, selects the healthiest locale-compatible
   * surviving shard, evacuates all leases owned by {@code failedShardId} with {@code epoch + 1},
   * and broadcasts {@code 0x13} + {@code 0x1F} to surviving shards and peer proxies
   * ({@code goldleaf-ADR-036} §3.6, {@code leafshard-ADR-004}).
   *
   * @param failedShardId disconnected or crashed GoldLeaf shard ID
   * @return structured failover evacuation result
   */
  public FailoverEvacuationResult onBackendDisconnected(final String failedShardId) {
    Objects.requireNonNull(failedShardId, "failedShardId");
    final long now = this.clockMillis.getAsLong();
    this.shardMembers.computeIfPresent(failedShardId, (ignored, rec) ->
        new QuicksilverLshdCodec.ShardMemberRecord(
            rec.nodeId(),
            rec.localeGroup(),
            rec.mcHost(),
            rec.mcPort(),
            rec.lshdHost(),
            rec.lshdPort(),
            rec.capacityWeightMilli(),
            QuicksilverLshdCodec.MEMBER_STATE_SUSPECT,
            now
        ));

    final String failedServerGroup = this.resolveServerGroupForShard(failedShardId);
    final Optional<String> targetShardOpt = this.selectPreferredActiveShardId(
        this.config.localeGroup(), failedShardId, failedServerGroup);
    if (targetShardOpt.isEmpty()) {
      final long epoch = this.membershipEpoch.incrementAndGet();
      this.broadcastMembershipGossip();
      LOGGER.warn("[Quicksilver S-004] Backend '{}' disconnected with no surviving healthy shard "
          + "available for failover evacuation", failedShardId);
      return new FailoverEvacuationResult(failedShardId, null, null, 0, epoch);
    }

    final String targetShardId = targetShardOpt.get();
    final List<QuicksilverLshdCodec.LeaseSync> evacuated = new ArrayList<>();
    for (final Map.Entry<LeaseKey, QuicksilverLshdCodec.LeaseSync> entry : this.leases.entrySet()) {
      if (!failedServerGroup.equals(entry.getKey().serverGroup())) {
        continue;
      }
      final QuicksilverLshdCodec.LeaseSync updated = this.leases.computeIfPresent(
          entry.getKey(),
          (ignored, existing) -> {
            if (!failedShardId.equals(existing.ownerShardId())) {
              return existing;
            }
            return new QuicksilverLshdCodec.LeaseSync(
                existing.worldId(),
                existing.sectionX(),
                existing.sectionZ(),
                targetShardId,
                existing.leaseEpoch() + 1L,
                now + 60_000L
            );
          }
      );
      if (updated != null && targetShardId.equals(updated.ownerShardId())
          && updated.leaseEpoch() > entry.getValue().leaseEpoch()) {
        evacuated.add(updated);
      }
    }

    final QuicksilverLshdListener active = this.listener;
    if (active != null && !active.isClosed() && !evacuated.isEmpty()) {
      for (final QuicksilverLshdCodec.LeaseSync lease : evacuated) {
        final byte[] leaseBytes = QuicksilverLshdCodec.encodeLeaseSync(lease);
        for (final QuicksilverLshdCodec.ShardMemberRecord shard : this.shardMembers.values()) {
          if (!failedShardId.equals(shard.nodeId())
              && shard.state() != QuicksilverLshdCodec.MEMBER_STATE_SUSPECT
              && !shard.lshdHost().isBlank() && shard.lshdPort() > 0) {
            active.sendFrame(new InetSocketAddress(shard.lshdHost(), shard.lshdPort()),
                leaseBytes);
          }
        }
        for (final String peerEndpoint : this.config.peerProxies()) {
          final InetSocketAddress addr = parseHostPort(peerEndpoint);
          if (addr != null) {
            active.sendFrame(addr, leaseBytes);
          }
        }
      }
    }

    final long epoch = this.membershipEpoch.incrementAndGet();
    this.broadcastMembershipGossip();
    return new FailoverEvacuationResult(
        failedShardId,
        targetShardId,
        this.config.resolveServerName(targetShardId),
        evacuated.size(),
        epoch
    );
  }

  public long getMembershipEpoch() {
    return this.membershipEpoch.get();
  }

  public Map<String, QuicksilverLshdCodec.ShardMemberRecord> getShardMembers() {
    return Map.copyOf(this.shardMembers);
  }

  public Map<String, QuicksilverLshdCodec.ProxyMemberRecord> getProxyMembers() {
    return Map.copyOf(this.proxyMembers);
  }

  /**
   * Returns {@code true} if {@code shardId} is currently marked {@code SUSPECT} in the cluster
   * membership roster ({@code goldleaf-ADR-036} §3.6, A.1.4).
   *
   * @param shardId GoldLeaf shard identifier
   * @return {@code true} if suspect
   */
  public boolean isShardSuspect(final String shardId) {
    if (shardId == null || shardId.isBlank()) {
      return false;
    }
    final QuicksilverLshdCodec.ShardMemberRecord rec = this.shardMembers.get(shardId);
    return rec != null && rec.state() == QuicksilverLshdCodec.MEMBER_STATE_SUSPECT;
  }

  /**
   * Returns {@code true} if {@code shardId} is currently advertised as {@code DRAINING} via
   * {@code 0x1D} heartbeat telemetry.
   *
   * @param shardId GoldLeaf shard identifier
   * @return {@code true} if draining
   */
  public boolean isShardDraining(final String shardId) {
    if (shardId == null || shardId.isBlank()) {
      return false;
    }
    final ShardHeartbeatState state = this.shardHeartbeats.get(shardId);
    return state != null && state.heartbeat().isDraining();
  }

  /**
   * Ingests an authenticated {@code 0x1E} {@link QuicksilverLshdCodec.CrowdOffloadSync} frame,
   * rejecting fail-closed when wall-clock skew exceeds {@code clockSkewMaxMs} or when
   * {@code leaseEpoch}/{@code primaryShardId} does not match the active {@code 0x13} lease
   * ({@code goldleaf-ADR-036} §3.3.2, {@code S-004}).
   *
   * @param sync decoded crowd-offload roster
   * @return {@code true} if accepted, {@code false} if rejected fail-closed
   */
  public boolean onCrowdOffloadSync(final QuicksilverLshdCodec.CrowdOffloadSync sync) {
    Objects.requireNonNull(sync, "sync");
    final long now = this.clockMillis.getAsLong();
    final long skew = Math.abs(now - sync.timestampMillis());
    if (this.config.clockSkewMaxMs() > 0L && skew > this.config.clockSkewMaxMs()) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x1E crowd-offload sync for {}({},{}) due to "
          + "clock skew {} ms", sync.worldId(), sync.sectionX(), sync.sectionZ(), skew);
      return false;
    }
    final String serverGroup = this.resolveServerGroupForShard(sync.primaryShardId());
    final LeaseKey key = new LeaseKey(serverGroup, sync.worldId(), sync.sectionX(), sync.sectionZ());
    final QuicksilverLshdCodec.LeaseSync activeLease = this.leases.get(key);
    if (activeLease == null
        || !activeLease.ownerShardId().equals(sync.primaryShardId())
        || activeLease.leaseEpoch() != sync.leaseEpoch()) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x1E crowd-offload sync for {}({},{}): "
          + "leaseEpoch/primary mismatch (got {}@{})",
          sync.worldId(), sync.sectionX(), sync.sectionZ(),
          sync.primaryShardId(), sync.leaseEpoch());
      return false;
    }
    if (sync.offloadShardIds().isEmpty()
        || (sync.expiresAtMillis() > 0L && sync.expiresAtMillis() <= now)) {
      this.crowdOffloadRosters.remove(key);
      return true;
    }
    this.crowdOffloadRosters.put(key, sync);
    return true;
  }

  /**
   * Returns the unexpired {@code 0x1E} crowd-offload roster for a section, if any.
   *
   * @param worldId  Minecraft world ID
   * @param sectionX region section X
   * @param sectionZ region section Z
   * @return active crowd-offload roster, if any
   */
  public Optional<QuicksilverLshdCodec.CrowdOffloadSync> getCrowdOffloadRoster(
      final String worldId,
      final int sectionX,
      final int sectionZ
  ) {
    return this.getCrowdOffloadRoster(
        worldId, sectionX, sectionZ, QuicksilverConfig.DEFAULT_SERVER_GROUP);
  }

  /**
   * Returns the unexpired {@code 0x1E} crowd-offload roster for a section within
   * {@code serverGroup}, if any.
   */
  public Optional<QuicksilverLshdCodec.CrowdOffloadSync> getCrowdOffloadRoster(
      final String worldId,
      final int sectionX,
      final int sectionZ,
      final @Nullable String serverGroup
  ) {
    final long now = this.clockMillis.getAsLong();
    final LeaseKey key = new LeaseKey(
        normalizeServerGroup(serverGroup), worldId, sectionX, sectionZ);
    final QuicksilverLshdCodec.CrowdOffloadSync roster = this.crowdOffloadRosters.get(key);
    if (roster == null) {
      return Optional.empty();
    }
    if (roster.expiresAtMillis() > 0L && roster.expiresAtMillis() <= now) {
      this.crowdOffloadRosters.remove(key, roster);
      return Optional.empty();
    }
    return Optional.of(roster);
  }

  /**
   * Resolves the owning Velocity server name for a region section if a non-expired lease exists,
   * otherwise falls back to {@link QuicksilverConfig#defaultShard()} if configured. Avoids routing
   * new logins onto shards marked {@code DRAINING} via {@code 0x1D} when a healthy non-draining
   * shard is available ({@code goldleaf-ADR-036} §3.8.2).
   *
   * @param worldId  Minecraft dimension/world ID
   * @param sectionX region section X
   * @param sectionZ region section Z
   * @return resolved Velocity server name, if any
   */
  public Optional<String> resolveServerForSection(
      final String worldId,
      final int sectionX,
      final int sectionZ
  ) {
    return this.resolveServerForSection(worldId, sectionX, sectionZ, this.config.localeGroup());
  }

  /**
   * Resolves the owning Velocity server name for a region section using Two-Regime Geo-Localized
   * Co-Location &amp; Spillover ({@code goldleaf-ADR-036} §3.9.4, {@code leafshard-ADR-005}).
   *
   * <p>Co-locates players onto an unexpired, healthy, unsaturated lease owner; otherwise selects
   * the lowest composite-load healthy shard prioritizing unsaturated same-{@code localeGroup}
   * shards, then global unsaturated shards, then same-{@code localeGroup}, then global.</p>
   *
   * @param worldId             Minecraft dimension/world ID
   * @param sectionX            region section X
   * @param sectionZ            region section Z
   * @param preferredLocaleGroup normalized ingress PoP locale group
   * @return resolved Velocity server name, if any
   */
  public Optional<String> resolveServerForSection(
      final String worldId,
      final int sectionX,
      final int sectionZ,
      final String preferredLocaleGroup
  ) {
    return this.resolveServerForSection(
        worldId, sectionX, sectionZ, preferredLocaleGroup, QuicksilverConfig.DEFAULT_SERVER_GROUP);
  }

  /**
   * Records that an incoming login was dispatched to {@code serverName} so subsequent logins
   * arriving within the {@code 0x1D} heartbeat interval account for in-flight population and
   * avoid blind single-shard burst overshoot ({@code goldleaf-ADR-036} §3.3.2).
   *
   * @param serverName Velocity backend server name selected for initial login
   */
  public void recordInitialRouteSelection(final @Nullable String serverName) {
    if (serverName == null || serverName.isBlank()) {
      return;
    }
    this.pendingLoginsSinceHeartbeat
        .computeIfAbsent(serverName, ignored -> new AtomicInteger())
        .incrementAndGet();
  }

  private int effectivePlayerCount(
      final String shardId,
      final QuicksilverLshdCodec.@Nullable ShardHeartbeatLoad hb
  ) {
    final String serverName = this.config.resolveServerName(shardId);
    final int hbPlayers = hb != null ? Math.max(0, hb.activePlayers()) : 0;
    final int livePlayers = Math.max(0, this.liveConnectedPlayersLookup.applyAsInt(serverName));
    final AtomicInteger pending = this.pendingLoginsSinceHeartbeat.get(serverName);
    final int pendingCount = pending != null ? Math.max(0, pending.get()) : 0;
    return Math.max(livePlayers, hbPlayers + pendingCount);
  }

  /**
   * Resolves the owning Velocity server name for a region section strictly within
   * {@code serverGroup} ({@code goldleaf-ADR-036} §3.9.4, §3.10).
   */
  public Optional<String> resolveServerForSection(
      final String worldId,
      final int sectionX,
      final int sectionZ,
      final String preferredLocaleGroup,
      final @Nullable String serverGroup
  ) {
    final long now = this.clockMillis.getAsLong();
    final String normGroup = normalizeServerGroup(serverGroup);
    final LeaseKey leaseKey = new LeaseKey(normGroup, worldId, sectionX, sectionZ);
    final QuicksilverLshdCodec.LeaseSync lease = this.leases.get(leaseKey);
    if (lease != null && (lease.expiresAtMillis() == 0L || lease.expiresAtMillis() > now)) {
      final String ownerId = lease.ownerShardId();
      final boolean ownerHealthyAndUnsaturated = this.isShardHealthyAndUnsaturated(ownerId);
      final Optional<String> crowdOffload = this.selectCrowdOffloadShard(
          leaseKey, lease, preferredLocaleGroup, now, ownerHealthyAndUnsaturated);
      if (crowdOffload.isPresent()) {
        return Optional.of(this.config.resolveServerName(crowdOffload.get()));
      }
      if (ownerHealthyAndUnsaturated) {
        return Optional.of(this.config.resolveServerName(ownerId));
      }
      final Optional<String> preferred =
          this.selectPreferredActiveShardId(preferredLocaleGroup, null, normGroup);
      if (preferred.isPresent()) {
        return Optional.of(this.config.resolveServerName(preferred.get()));
      }
      if (!this.isShardSuspect(ownerId)) {
        return Optional.of(this.config.resolveServerName(ownerId));
      }
    }
    final Optional<String> consolidated =
        this.selectConsolidatedLowLoadShard(preferredLocaleGroup, normGroup);
    if (consolidated.isPresent()) {
      return Optional.of(this.config.resolveServerName(consolidated.get()));
    }
    final Optional<String> ehrwPrimary = this.selectPrimaryForUnleasedRegion(
        worldId,
        sectionX >> 1,
        sectionZ >> 1,
        preferredLocaleGroup,
        normGroup
    );
    if (ehrwPrimary.isPresent()) {
      return Optional.of(this.config.resolveServerName(ehrwPrimary.get()));
    }
    final Optional<String> preferred =
        this.selectPreferredActiveShardId(preferredLocaleGroup, null, normGroup);
    if (preferred.isPresent()) {
      return Optional.of(this.config.resolveServerName(preferred.get()));
    }
    if (!this.config.defaultShard().isEmpty()
        && normGroup.equals(this.resolveServerGroupForShard(this.config.defaultShard()))
        && !this.isShardDraining(this.config.defaultShard())
        && !this.isShardSuspect(this.config.defaultShard())) {
      return Optional.of(this.config.resolveServerName(this.config.defaultShard()));
    }
    return Optional.empty();
  }

  private Optional<String> selectCrowdOffloadShard(
      final LeaseKey leaseKey,
      final QuicksilverLshdCodec.LeaseSync lease,
      final String preferredLocaleGroup,
      final long now,
      final boolean ownerHealthyAndUnsaturated
  ) {
    final QuicksilverLshdCodec.CrowdOffloadSync roster = this.crowdOffloadRosters.get(leaseKey);
    if (roster == null) {
      return Optional.empty();
    }
    if (roster.expiresAtMillis() > 0L && roster.expiresAtMillis() <= now) {
      this.crowdOffloadRosters.remove(leaseKey, roster);
      return Optional.empty();
    }
    if (!lease.ownerShardId().equals(roster.primaryShardId())
        || lease.leaseEpoch() != roster.leaseEpoch()) {
      return Optional.empty();
    }
    final ShardHeartbeatState ownerHbState = this.shardHeartbeats.get(lease.ownerShardId());
    final int ownerEffectivePlayers = this.effectivePlayerCount(
        lease.ownerShardId(),
        ownerHbState != null ? ownerHbState.heartbeat() : null
    );
    final String normLocale = normalizeLocale(preferredLocaleGroup);
    final boolean hasLocalePref = !"global".equals(normLocale);
    String bestSamePop = null;
    double bestSamePopHeadroom = Double.NEGATIVE_INFINITY;
    int bestSamePopPlayers = Integer.MAX_VALUE;
    String bestGlobal = null;
    double bestGlobalHeadroom = Double.NEGATIVE_INFINITY;
    int bestGlobalPlayers = Integer.MAX_VALUE;
    for (final String shardId : roster.offloadShardIds()) {
      if (this.isShardDraining(shardId) || this.isShardSuspect(shardId)) {
        continue;
      }
      final ShardHeartbeatState hbState = this.shardHeartbeats.get(shardId);
      final QuicksilverLshdCodec.ShardHeartbeatLoad hb = hbState != null ? hbState.heartbeat() : null;
      final int players = this.effectivePlayerCount(shardId, hb);
      if (players >= roster.maxPlayersPerOffload()) {
        continue;
      }
      if (ownerHealthyAndUnsaturated && players >= ownerEffectivePlayers) {
        continue;
      }
      final double mspt = hb != null ? hb.msptMeanMicros() / 1_000.0D : 0.0D;
      final int weightMilli = hb != null ? hb.capacityWeightMilli() : 1_000;
      final double headroom = ((roster.maxPlayersPerOffload() - players) * (weightMilli / 1_000.0D))
          - (mspt * 0.25D);
      final String shardLocale = hb != null
          ? normalizeLocale(hb.localeGroup())
          : "global";
      if (hasLocalePref && normLocale.equals(shardLocale) && headroom > bestSamePopHeadroom) {
        bestSamePopHeadroom = headroom;
        bestSamePop = shardId;
        bestSamePopPlayers = players;
      }
      if (headroom > bestGlobalHeadroom) {
        bestGlobalHeadroom = headroom;
        bestGlobal = shardId;
        bestGlobalPlayers = players;
      }
    }
    if (bestSamePop != null && bestGlobal != null && !bestSamePop.equals(bestGlobal)) {
      final int halfCap = Math.max(1, roster.maxPlayersPerOffload() / 2);
      if (bestSamePopPlayers >= halfCap && (bestSamePopPlayers - bestGlobalPlayers) >= 24) {
        return Optional.of(bestGlobal);
      }
    }
    return Optional.ofNullable(bestSamePop != null ? bestSamePop : bestGlobal);
  }

  /**
   * Consolidates unleased login/section routing onto a single unsaturated primary shard when
   * cluster load is low (at most one active shard has players and it is well below saturation, or
   * the cluster is idle and {@code defaultShard} is healthy in the preferred locale), preventing
   * unnecessary cross-shard splits for a single player while idle peers act as warm RAID-1 backups
   * ({@code goldleaf-ADR-036} §3.1.2).
   */
  private Optional<String> selectConsolidatedLowLoadShard(
      final @Nullable String preferredLocaleGroup,
      final String requiredServerGroup
  ) {
    final String normLocale = normalizeLocale(preferredLocaleGroup);
    final boolean hasLocalePref = !QuicksilverConfig.DEFAULT_LOCALE_GROUP.equals(normLocale);
    String singleActiveShard = null;
    int activeShardsWithPlayers = 0;

    for (final var entry : this.shardHeartbeats.entrySet()) {
      final QuicksilverLshdCodec.ShardHeartbeatLoad hb = entry.getValue().heartbeat();
      final String shardId = hb.nodeId();
      if (!requiredServerGroup.equals(this.resolveServerGroupForShard(shardId))) {
        continue;
      }
      if (hb.isDraining() || this.isShardSuspect(shardId)) {
        continue;
      }
      if (hb.activePlayers() > 0) {
        activeShardsWithPlayers++;
        if (activeShardsWithPlayers > 1) {
          return Optional.empty();
        }
        final int cap = Math.max(1, hb.softPlayerCap());
        final double msptMean = hb.msptMeanMicros() / 1_000.0D;
        final double msptCeiling = Math.max(1.0D, hb.msptSoftCeilingMicros() / 1_000.0D);
        final boolean lowLoad = hb.activePlayers() <= Math.max(1, cap / 2)
            && msptMean < (msptCeiling * 0.75D);
        final boolean localeMatch = !hasLocalePref
            || normLocale.equalsIgnoreCase(normalizeLocale(hb.localeGroup()));
        if (lowLoad && localeMatch) {
          singleActiveShard = shardId;
        }
      }
    }

    if (activeShardsWithPlayers == 1) {
      return Optional.ofNullable(singleActiveShard);
    }

    // Idle cluster (0 active players): consolidate initial login on defaultShard if healthy,
    // unsaturated, and locale-compatible.
    final String defaultShard = this.config.defaultShard();
    if (!defaultShard.isEmpty()
        && requiredServerGroup.equals(this.resolveServerGroupForShard(defaultShard))
        && !this.isShardDraining(defaultShard)
        && !this.isShardSuspect(defaultShard)) {
      final ShardHeartbeatState hbState = this.shardHeartbeats.get(defaultShard);
      if (hbState != null && !this.isHeartbeatSaturated(hbState.heartbeat())) {
        final boolean localeMatch = !hasLocalePref
            || normLocale.equalsIgnoreCase(normalizeLocale(hbState.heartbeat().localeGroup()));
        if (localeMatch) {
          return Optional.of(defaultShard);
        }
      }
    }
    return Optional.empty();
  }

  private static String normalizeLocale(final @Nullable String raw) {
    if (raw == null || raw.isBlank()) {
      return "global";
    }
    return raw.trim().toLowerCase(Locale.ROOT);
  }

  /**
   * Computes the deterministic 64-bit unsigned E-HRW hash ({@code goldleaf-ADR-036} A.3.1),
   * matching GoldLeaf's {@code ShardPlacementPolicy#computeEhrwHash64} byte-for-byte.
   *
   * @param worldId Minecraft world ID
   * @param rx      region or super-region X coordinate
   * @param rz      region or super-region Z coordinate
   * @param shardId candidate shard ID
   * @return unsigned 64-bit hash prefix of SHA-256
   */
  public static long computeEhrwHash64(
      final String worldId,
      final int rx,
      final int rz,
      final String shardId
  ) {
    Objects.requireNonNull(worldId, "worldId");
    Objects.requireNonNull(shardId, "shardId");
    final byte[] worldBytes = worldId.getBytes(StandardCharsets.UTF_8);
    final byte[] shardBytes = shardId.getBytes(StandardCharsets.UTF_8);
    final ByteBuffer input = ByteBuffer.allocate(
        EHRW_DOMAIN_PREFIX.length + worldBytes.length + 1 + 8 + 1 + shardBytes.length);
    input.put(EHRW_DOMAIN_PREFIX);
    input.put(worldBytes);
    input.put((byte) 0);
    input.putInt(rx);
    input.putInt(rz);
    input.put((byte) 0);
    input.put(shardBytes);
    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      final byte[] hash = digest.digest(input.array());
      return ((hash[0] & 0xFFL) << 56)
          | ((hash[1] & 0xFFL) << 48)
          | ((hash[2] & 0xFFL) << 40)
          | ((hash[3] & 0xFFL) << 32)
          | ((hash[4] & 0xFFL) << 24)
          | ((hash[5] & 0xFFL) << 16)
          | ((hash[6] & 0xFFL) << 8)
          | (hash[7] & 0xFFL);
    } catch (final NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable in JVM", ex);
    }
  }

  /**
   * Computes the exact {@code goldleaf-ADR-036} A.3.1 E-HRW score {@code -w_s / ln(u)}, matching
   * GoldLeaf's {@code ShardPlacementPolicy#computeEhrwScore}.
   *
   * @param hash64              unsigned 64-bit hash from {@link #computeEhrwHash64}
   * @param capacityWeightMilli shard weight in milli-units (clamped to {@code [250, 16000]})
   * @return positive E-HRW score
   */
  public static double computeEhrwScore(final long hash64, final int capacityWeightMilli) {
    final int clamped = capacityWeightMilli <= 0
        ? 1_000
        : Math.max(250, Math.min(16_000, capacityWeightMilli));
    final double weight = clamped / 1_000.0D;
    final double rawU = ((double) (hash64 >>> 11) + 1.0D) / TWO_POW_53;
    final double u = Math.min(rawU, MAX_STRICT_UNIT);
    return -weight / Math.log(u);
  }

  /**
   * Resolves primary shard ownership for an unleased {@code .lca} region using the exact
   * {@code goldleaf-ADR-036} A.3.2 coarse-grid {@code 4x4} super-region E-HRW partitioner
   * (same-{@code localeGroup} unsaturated -&gt; global unsaturated -&gt; global active).
   *
   * @param worldId              Minecraft dimension/world ID
   * @param regionX              {@code .lca} region X coordinate
   * @param regionZ              {@code .lca} region Z coordinate
   * @param preferredLocaleGroup normalized ingress PoP locale group
   * @return winning active shard ID, if any healthy shards are known
   */
  public Optional<String> selectPrimaryForUnleasedRegion(
      final String worldId,
      final int regionX,
      final int regionZ,
      final @Nullable String preferredLocaleGroup
  ) {
    return this.selectPrimaryForUnleasedRegion(
        worldId, regionX, regionZ, preferredLocaleGroup, QuicksilverConfig.DEFAULT_SERVER_GROUP);
  }

  /**
   * Resolves primary shard ownership for an unleased {@code .lca} region strictly within
   * {@code serverGroup} ({@code goldleaf-ADR-036} A.3.2, §3.10).
   */
  public Optional<String> selectPrimaryForUnleasedRegion(
      final String worldId,
      final int regionX,
      final int regionZ,
      final @Nullable String preferredLocaleGroup,
      final @Nullable String serverGroup
  ) {
    Objects.requireNonNull(worldId, "worldId");
    final String normGroup = normalizeServerGroup(serverGroup);
    final Map<String, QuicksilverLshdCodec.ShardMemberRecord> candidates = new LinkedHashMap<>();
    for (final var entry : this.shardHeartbeats.entrySet()) {
      final QuicksilverLshdCodec.ShardHeartbeatLoad hb = entry.getValue().heartbeat();
      if (!normGroup.equals(this.resolveServerGroupForShard(hb.nodeId()))) {
        continue;
      }
      if (hb.isDraining() || this.isShardSuspect(hb.nodeId())) {
        continue;
      }
      candidates.put(hb.nodeId(), new QuicksilverLshdCodec.ShardMemberRecord(
          hb.nodeId(),
          hb.localeGroup(),
          hb.mcHost(),
          hb.mcPort(),
          hb.lshdHost(),
          hb.lshdPort(),
          hb.capacityWeightMilli(),
          QuicksilverLshdCodec.MEMBER_STATE_ACTIVE,
          hb.timestampMillis()
      ));
    }
    for (final var entry : this.shardMembers.entrySet()) {
      final QuicksilverLshdCodec.ShardMemberRecord rec = entry.getValue();
      if (rec.state() != QuicksilverLshdCodec.MEMBER_STATE_ACTIVE
          || this.isShardDraining(rec.nodeId())
          || this.isShardSuspect(rec.nodeId())) {
        continue;
      }
      candidates.putIfAbsent(rec.nodeId(), rec);
    }
    if (candidates.isEmpty()) {
      return Optional.empty();
    }

    final String normLocale =
        (preferredLocaleGroup == null || preferredLocaleGroup.isBlank())
            ? QuicksilverConfig.DEFAULT_LOCALE_GROUP
            : preferredLocaleGroup.trim().toLowerCase(Locale.ROOT);
    final boolean isGlobalLocale = QuicksilverConfig.DEFAULT_LOCALE_GROUP.equals(normLocale);

    final List<QuicksilverLshdCodec.ShardMemberRecord> sameLocaleUnsaturated = new ArrayList<>();
    final List<QuicksilverLshdCodec.ShardMemberRecord> globalUnsaturated = new ArrayList<>();
    final List<QuicksilverLshdCodec.ShardMemberRecord> allActive =
        new ArrayList<>(candidates.values());

    for (final QuicksilverLshdCodec.ShardMemberRecord rec : allActive) {
      final ShardHeartbeatState hbState = this.shardHeartbeats.get(rec.nodeId());
      final boolean unsaturated =
          hbState == null || !this.isHeartbeatSaturated(hbState.heartbeat());
      if (unsaturated) {
        globalUnsaturated.add(rec);
        if (!isGlobalLocale && normLocale.equalsIgnoreCase(rec.localeGroup())) {
          sameLocaleUnsaturated.add(rec);
        }
      }
    }

    final List<QuicksilverLshdCodec.ShardMemberRecord> pool;
    if (!sameLocaleUnsaturated.isEmpty()) {
      pool = sameLocaleUnsaturated;
    } else if (!globalUnsaturated.isEmpty()) {
      pool = globalUnsaturated;
    } else {
      pool = allActive;
    }

    final int superX = Math.floorDiv(regionX, SUPER_REGION_SIZE);
    final int superZ = Math.floorDiv(regionZ, SUPER_REGION_SIZE);

    record RankedShard(String shardId, double score, long hash64) {
    }

    final List<RankedShard> ranked = new ArrayList<>(pool.size());
    for (final QuicksilverLshdCodec.ShardMemberRecord rec : pool) {
      final long h64 = computeEhrwHash64(worldId, superX, superZ, rec.nodeId());
      final double score = computeEhrwScore(h64, rec.capacityWeightMilli());
      ranked.add(new RankedShard(rec.nodeId(), score, h64));
    }
    ranked.sort(Comparator.comparingDouble(RankedShard::score).reversed()
        .thenComparing((a, b) -> Long.compareUnsigned(b.hash64(), a.hash64()))
        .thenComparing(RankedShard::shardId));
    return ranked.isEmpty() ? Optional.empty() : Optional.of(ranked.get(0).shardId());
  }

  private boolean isShardHealthyAndUnsaturated(final String shardId) {
    if (this.isShardDraining(shardId) || this.isShardSuspect(shardId)) {
      return false;
    }
    final ShardHeartbeatState state = this.shardHeartbeats.get(shardId);
    return state == null || !this.isHeartbeatSaturated(state.heartbeat());
  }

  private boolean isHeartbeatSaturated(final QuicksilverLshdCodec.ShardHeartbeatLoad hb) {
    final int effectivePlayerCap = Math.min(hb.softPlayerCap(), this.config.softPlayerCap());
    final double effectiveMsptCeiling = Math.min(
        hb.msptSoftCeilingMicros() / 1_000.0D,
        this.config.msptSoftCeiling()
    );
    final double msptMean = hb.msptMeanMicros() / 1_000.0D;
    final int effectivePlayers = this.effectivePlayerCount(hb.nodeId(), hb);
    return effectivePlayers >= effectivePlayerCap || msptMean >= effectiveMsptCeiling;
  }

  private Optional<String> selectPreferredActiveShardId(
      final @Nullable String preferredLocaleGroup,
      final @Nullable String excludedShardId,
      final String requiredServerGroup
  ) {
    final String normalizedLocale =
        (preferredLocaleGroup == null || preferredLocaleGroup.isBlank())
            ? QuicksilverConfig.DEFAULT_LOCALE_GROUP
            : preferredLocaleGroup.trim().toLowerCase(Locale.ROOT);
    final boolean filterByLocale = !QuicksilverConfig.DEFAULT_LOCALE_GROUP.equals(normalizedLocale);

    // Tier 1: matching localeGroup & unsaturated
    if (filterByLocale) {
      final Optional<String> tier1 = this.selectBestShardId(
          normalizedLocale, true, excludedShardId, requiredServerGroup);
      if (tier1.isPresent()) {
        return tier1;
      }
    }
    // Tier 2: global unsaturated
    final Optional<String> tier2 =
        this.selectBestShardId(null, true, excludedShardId, requiredServerGroup);
    if (tier2.isPresent()) {
      return tier2;
    }
    // Tier 3: matching localeGroup (even if saturated)
    if (filterByLocale) {
      final Optional<String> tier3 = this.selectBestShardId(
          normalizedLocale, false, excludedShardId, requiredServerGroup);
      if (tier3.isPresent()) {
        return tier3;
      }
    }
    // Tier 4: global lowest composite load
    return this.selectBestShardId(null, false, excludedShardId, requiredServerGroup);
  }

  private Optional<String> selectBestShardId(
      final @Nullable String requiredLocale,
      final boolean requireUnsaturated,
      final @Nullable String excludedShardId,
      final String requiredServerGroup
  ) {
    String bestShardId = null;
    double bestScore = Double.POSITIVE_INFINITY;
    for (final var entry : this.shardHeartbeats.entrySet()) {
      final QuicksilverLshdCodec.ShardHeartbeatLoad hb = entry.getValue().heartbeat();
      if (!requiredServerGroup.equals(this.resolveServerGroupForShard(hb.nodeId()))) {
        continue;
      }
      if (excludedShardId != null && excludedShardId.equals(hb.nodeId())) {
        continue;
      }
      if (hb.isDraining() || this.isShardSuspect(hb.nodeId())) {
        continue;
      }
      if (requiredLocale != null && !requiredLocale.equalsIgnoreCase(hb.localeGroup())) {
        continue;
      }
      if (requireUnsaturated && this.isHeartbeatSaturated(hb)) {
        continue;
      }
      final int effectivePlayers = this.effectivePlayerCount(hb.nodeId(), hb);
      final double pendingDelta = Math.max(0, effectivePlayers - hb.activePlayers());
      final double score = hb.computeLoadScore()
          + (pendingDelta / Math.max(1.0D, Math.min(hb.softPlayerCap(), this.config.softPlayerCap())));
      if (bestShardId == null
          || score < bestScore
          || (Double.compare(score, bestScore) == 0
              && hb.nodeId().compareTo(bestShardId) < 0)) {
        bestShardId = hb.nodeId();
        bestScore = score;
      }
    }
    return Optional.ofNullable(bestShardId);
  }

  /**
   * Handles an inbound {@code 0x14} {@link QuicksilverLshdCodec.PlayerHandoff} request with
   * per-player deduplication, cooldown throttling, and fail-closed rejection of draining targets.
   *
   * @param handoff decoded player handoff request
   * @return {@code true} if a handoff was dispatched, {@code false} if deduplicated/throttled/rejected
   */
  public boolean onPlayerHandoff(final QuicksilverLshdCodec.PlayerHandoff handoff) {
    Objects.requireNonNull(handoff, "handoff");
    if (handoff.sourceShardId().equals(handoff.targetShardId())) {
      return false;
    }
    final String sourceGroup = this.resolveServerGroupForShard(handoff.sourceShardId());
    final String targetGroup = this.resolveServerGroupForShard(handoff.targetShardId());
    if (!sourceGroup.equals(targetGroup)) {
      LOGGER.warn(
          "[Quicksilver S-004] Rejected cross-realm 0x14 handoff for {} from '{}' ({}) to '{}' ({})",
          handoff.playerId(),
          handoff.sourceShardId(),
          sourceGroup,
          handoff.targetShardId(),
          targetGroup
      );
      return false;
    }
    if (this.isShardDraining(handoff.targetShardId())
        || this.isShardSuspect(handoff.targetShardId())) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x14 handoff for player {} -> '{}' because target "
          + "shard is DRAINING or SUSPECT", handoff.playerId(), handoff.targetShardId());
      return false;
    }
    final UUID playerId = handoff.playerId();
    final long now = this.clockMillis.getAsLong();
    final long cooldownMs = this.config.handoffCooldownMs();
    if (cooldownMs > 0L) {
      final Long previous = this.lastHandoffMillis.get(playerId);
      if (previous != null && (now - previous) < cooldownMs) {
        return false;
      }
    }
    if (!this.inFlightHandoffs.add(playerId)) {
      return false;
    }
    if (cooldownMs > 0L) {
      if (this.lastHandoffMillis.size() >= HANDOFF_COOLDOWN_PRUNE_THRESHOLD) {
        this.pruneExpiredHandoffCooldowns();
      }
      this.lastHandoffMillis.put(playerId, now);
    }
    final String targetServerName = this.config.resolveServerName(handoff.targetShardId());
    try {
      this.handoffExecutor.executeHandoff(
          playerId,
          targetServerName,
          this.config.gateTimeoutMs(),
          this.config.fallbackToStandardOnMismatch()
      ).whenComplete((ok, ex) -> {
        this.inFlightHandoffs.remove(playerId);
        if (ex != null) {
          LOGGER.warn("[Quicksilver S-004] Seamless handoff failed for player {} -> {}: {}",
              playerId, targetServerName, ex.getMessage(), ex);
        }
      });
      return true;
    } catch (final RuntimeException ex) {
      this.inFlightHandoffs.remove(playerId);
      LOGGER.warn("[Quicksilver S-004] Handoff executor threw for player {} -> {}: {}",
          playerId, targetServerName, ex.getMessage(), ex);
      return false;
    }
  }

  public int getActiveLeaseCount() {
    return this.leases.size();
  }

  public int getInFlightHandoffCount() {
    return this.inFlightHandoffs.size();
  }

  /**
   * Returns the current number of tracked per-player handoff cooldown entries ({@code S-002}).
   *
   * @return number of tracked cooldown timestamps
   */
  public int getTrackedHandoffCooldownCount() {
    return this.lastHandoffMillis.size();
  }

  /**
   * Evicts per-player handoff cooldown state when a player disconnects ({@code S-002}).
   *
   * @param playerId disconnected player UUID
   */
  public void onPlayerDisconnected(final @Nullable UUID playerId) {
    if (playerId != null) {
      this.lastHandoffMillis.remove(playerId);
    }
  }

  /**
   * Evicts expired per-player handoff cooldown entries whose cooldown window has elapsed so
   * long-running proxies do not retain unbounded entries after player churn ({@code S-002}).
   *
   * @return number of expired entries evicted
   */
  public int pruneExpiredHandoffCooldowns() {
    final long now = this.clockMillis.getAsLong();
    final long cooldownMs = this.config.handoffCooldownMs();
    int evicted = 0;
    for (final Map.Entry<UUID, Long> entry : this.lastHandoffMillis.entrySet()) {
      final Long recordedAt = entry.getValue();
      if (recordedAt != null && (now - recordedAt) >= cooldownMs) {
        if (this.lastHandoffMillis.remove(entry.getKey(), recordedAt)) {
          evicted++;
        }
      }
    }
    return evicted;
  }

  /**
   * Immutable runtime telemetry snapshot for {@link QuicksilverChunkFanOutStore} and router state
   * ({@code quicksilver-ADR-001}, {@code S-002}).
   */
  public record FanOutMetricsSnapshot(
      boolean enabled,
      long acquires,
      long fanOutDedupHits,
      long digestRefHits,
      long digestRefMisses,
      long viewStitchSkips,
      long releases,
      int activeSharedChunks,
      int activePlayers,
      int activeLeases,
      int inFlightHandoffs,
      int activeCrowdOffloadZones
  ) {
    /**
     * Serializes this snapshot to a compact single-line JSON object for live benchmark scrapers.
     *
     * @return single-line JSON representation
     */
    public String toJson() {
      return "{"
          + "\"enabled\":" + this.enabled
          + ",\"acquires\":" + this.acquires
          + ",\"fanOutDedupHits\":" + this.fanOutDedupHits
          + ",\"digestRefHits\":" + this.digestRefHits
          + ",\"digestRefMisses\":" + this.digestRefMisses
          + ",\"viewStitchSkips\":" + this.viewStitchSkips
          + ",\"releases\":" + this.releases
          + ",\"activeSharedChunks\":" + this.activeSharedChunks
          + ",\"activePlayers\":" + this.activePlayers
          + ",\"activeLeases\":" + this.activeLeases
          + ",\"inFlightHandoffs\":" + this.inFlightHandoffs
          + ",\"activeCrowdOffloadZones\":" + this.activeCrowdOffloadZones
          + "}";
    }
  }

  /**
   * Captures a non-destructive live snapshot of {@link QuicksilverChunkFanOutStore} and router
   * counters without requiring proxy shutdown.
   *
   * @return live telemetry snapshot
   */
  public FanOutMetricsSnapshot snapshotFanOutMetrics() {
    final QuicksilverChunkFanOutStore store = this.chunkFanOutStore;
    if (store == null) {
      return new FanOutMetricsSnapshot(
          false,
          0L, 0L, 0L, 0L, 0L, 0L,
          0, 0,
          this.leases.size(),
          this.inFlightHandoffs.size(),
          this.crowdOffloadRosters.size()
      );
    }
    return new FanOutMetricsSnapshot(
        true,
        store.totalAcquires(),
        store.fanOutDedupHits(),
        store.digestRefHits(),
        store.digestRefMisses(),
        store.viewStitchSkips(),
        store.totalReleases(),
        store.activeSharedChunkCount(),
        store.activePlayerCount(),
        this.leases.size(),
        this.inFlightHandoffs.size(),
        this.crowdOffloadRosters.size()
    );
  }

  /**
   * Formats live fan-out and router telemetry as a single-line JSON string.
   *
   * @return single-line JSON metrics string
   */
  public String formatFanOutMetricsJson() {
    return this.snapshotFanOutMetrics().toJson();
  }

  /**
   * Emits a parseable {@code [Quicksilver-Metrics] <json>} log line and returns the JSON payload.
   *
   * @return single-line JSON metrics string
   */
  public String logFanOutMetricsSnapshot() {
    final String json = this.formatFanOutMetricsJson();
    LOGGER.info("[Quicksilver-Metrics] {}", json);
    return json;
  }

  @Override
  public void close() {
    final ScheduledExecutorService exec = this.gossipExecutor;
    this.gossipExecutor = null;
    if (exec != null) {
      exec.shutdownNow();
    }
    final QuicksilverLshdListener active = this.listener;
    this.listener = null;
    if (active != null) {
      active.close();
    }
    if (this.chunkFanOutStore != null) {
      LOGGER.info(
          "[Quicksilver-ChunkFanOut] Shutdown metrics: acquires={}, fanOutDedupHits={}, "
              + "digestRefHits={}, digestRefMisses={}, viewStitchSkips={}, releases={}",
          this.chunkFanOutStore.totalAcquires(),
          this.chunkFanOutStore.fanOutDedupHits(),
          this.chunkFanOutStore.digestRefHits(),
          this.chunkFanOutStore.digestRefMisses(),
          this.chunkFanOutStore.viewStitchSkips(),
          this.chunkFanOutStore.totalReleases()
      );
      this.chunkFanOutStore.close();
    }
    if (this.entityFanOutRouter != null) {
      LOGGER.info(
          "[Quicksilver-EntityFanOut] Shutdown metrics: waves={}, packetsDelivered={}, "
              + "bytesFromShards={}, bytesToClients={}, malformed={}",
          this.entityFanOutRouter.wavesReceived(),
          this.entityFanOutRouter.packetsDelivered(),
          this.entityFanOutRouter.bytesReceivedFromShards(),
          this.entityFanOutRouter.bytesFannedOutToClients(),
          this.entityFanOutRouter.malformedFrames()
      );
      this.entityFanOutRouter.close();
    }
    if (this.globalTabListManager != null) {
      this.globalTabListManager.clear();
    }
    this.inFlightHandoffs.clear();
    this.lastHandoffMillis.clear();
    this.pendingLoginsSinceHeartbeat.clear();
  }

  private static ServerRegistrar createVelocityServerRegistrar(final VelocityServer server) {
    return (serverName, address) -> {
      final Optional<RegisteredServer> existing = server.getServer(serverName);
      if (existing.isPresent()) {
        if (existing.get().getServerInfo().getAddress().equals(address)) {
          return;
        }
        server.unregisterServer(existing.get().getServerInfo());
      }
      server.registerServer(new ServerInfo(serverName, address));
      LOGGER.info("[Quicksilver] Dynamically registered GoldLeaf shard '{}' at {}",
          serverName, address);
    };
  }

  private static @Nullable InetSocketAddress parseHostPort(final String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    final String trimmed = raw.trim();
    final int idx = trimmed.lastIndexOf(':');
    if (idx <= 0 || idx >= trimmed.length() - 1) {
      return null;
    }
    try {
      final String host = trimmed.substring(0, idx).replace("[", "").replace("]", "");
      final int port = Integer.parseInt(trimmed.substring(idx + 1));
      if (port < 1 || port > 65_535) {
        return null;
      }
      return new InetSocketAddress(host, port);
    } catch (final NumberFormatException ex) {
      LOGGER.warn("[Quicksilver S-004] Invalid host:port endpoint '{}': {}", raw, ex.getMessage());
      return null;
    }
  }

  private static HandoffExecutor createVelocityExecutor(final VelocityServer server) {
    return (playerId, targetServerName, gateTimeoutMs, fallbackToStandard) -> {
      final Optional<Player> playerOpt = server.getPlayer(playerId);
      if (playerOpt.isEmpty() || !(playerOpt.get() instanceof ConnectedPlayer connectedPlayer)) {
        LOGGER.debug("[Quicksilver] Ignoring handoff for offline player {} -> {}",
            playerId, targetServerName);
        return CompletableFuture.completedFuture(false);
      }
      final Optional<RegisteredServer> targetOpt = server.getServer(targetServerName);
      if (targetOpt.isEmpty()) {
        LOGGER.warn("[Quicksilver S-004] Target shard server '{}' is not registered in Velocity "
            + "(player={}); leaving player on origin shard", targetServerName, connectedPlayer.getUsername());
        return CompletableFuture.completedFuture(false);
      }
      return connectedPlayer.connectSeamless(targetOpt.get(), gateTimeoutMs, fallbackToStandard)
          .thenApply(ConnectionRequestBuilder.Result::isSuccessful);
    };
  }
}
