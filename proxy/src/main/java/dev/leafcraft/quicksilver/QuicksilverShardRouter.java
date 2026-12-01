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
import java.util.ArrayList;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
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

  /**
   * Key for an epoch-fenced region lease entry.
   */
  public record LeaseKey(String worldId, int sectionX, int sectionZ) {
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
  private final LongSupplier clockMillis;
  private final ConcurrentHashMap<LeaseKey, QuicksilverLshdCodec.LeaseSync> leases =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, ShardHeartbeatState> shardHeartbeats =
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
  private final Set<UUID> inFlightHandoffs = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<UUID, Long> lastHandoffMillis = new ConcurrentHashMap<>();
  private final @Nullable QuicksilverChunkFanOutStore chunkFanOutStore;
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
    }, clockMillis);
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
    this.config = Objects.requireNonNull(config, "config");
    this.handoffExecutor = Objects.requireNonNull(handoffExecutor, "handoffExecutor");
    this.serverRegistrar = Objects.requireNonNull(serverRegistrar, "serverRegistrar");
    this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
    this.chunkFanOutStore = config.chunkFanoutDedupEnabled()
        ? new QuicksilverChunkFanOutStore()
        : null;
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
    final LeaseKey key = new LeaseKey(incoming.worldId(), incoming.sectionX(), incoming.sectionZ());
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
        this.membershipFrameSeq.incrementAndGet(),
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
    for (final String peerEndpoint : this.config.peerProxies()) {
      final InetSocketAddress addr = parseHostPort(peerEndpoint);
      if (addr != null && active.sendFrame(addr, frameBytes)) {
        sent++;
      }
    }
    for (final QuicksilverLshdCodec.ProxyMemberRecord proxy : this.proxyMembers.values()) {
      if (!proxy.lshdHost().isBlank() && proxy.lshdPort() > 0) {
        if (active.sendFrame(new InetSocketAddress(proxy.lshdHost(), proxy.lshdPort()), frameBytes)) {
          sent++;
        }
      }
    }
    for (final QuicksilverLshdCodec.ShardMemberRecord shard : this.shardMembers.values()) {
      if (shard.state() != QuicksilverLshdCodec.MEMBER_STATE_SUSPECT
          && !shard.lshdHost().isBlank() && shard.lshdPort() > 0) {
        if (active.sendFrame(new InetSocketAddress(shard.lshdHost(), shard.lshdPort()), frameBytes)) {
          sent++;
        }
      }
    }
    return sent;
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

    final Optional<String> targetShardOpt =
        this.selectPreferredActiveShardId(this.config.localeGroup(), failedShardId);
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
    final long now = this.clockMillis.getAsLong();
    final QuicksilverLshdCodec.LeaseSync lease =
        this.leases.get(new LeaseKey(worldId, sectionX, sectionZ));
    if (lease != null && (lease.expiresAtMillis() == 0L || lease.expiresAtMillis() > now)) {
      final String ownerId = lease.ownerShardId();
      if (this.isShardHealthyAndUnsaturated(ownerId)) {
        return Optional.of(this.config.resolveServerName(ownerId));
      }
      final Optional<String> preferred =
          this.selectPreferredActiveShardId(preferredLocaleGroup, null);
      if (preferred.isPresent()) {
        return Optional.of(this.config.resolveServerName(preferred.get()));
      }
      if (!this.isShardSuspect(ownerId)) {
        return Optional.of(this.config.resolveServerName(ownerId));
      }
    }
    final Optional<String> preferred =
        this.selectPreferredActiveShardId(preferredLocaleGroup, null);
    if (preferred.isPresent()) {
      return Optional.of(this.config.resolveServerName(preferred.get()));
    }
    if (!this.config.defaultShard().isEmpty()
        && !this.isShardDraining(this.config.defaultShard())
        && !this.isShardSuspect(this.config.defaultShard())) {
      return Optional.of(this.config.resolveServerName(this.config.defaultShard()));
    }
    return Optional.empty();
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
    return hb.activePlayers() >= effectivePlayerCap || msptMean >= effectiveMsptCeiling;
  }

  private Optional<String> selectPreferredActiveShardId(
      final @Nullable String preferredLocaleGroup,
      final @Nullable String excludedShardId
  ) {
    final String normalizedLocale =
        (preferredLocaleGroup == null || preferredLocaleGroup.isBlank())
            ? QuicksilverConfig.DEFAULT_LOCALE_GROUP
            : preferredLocaleGroup.trim().toLowerCase(Locale.ROOT);
    final boolean filterByLocale = !QuicksilverConfig.DEFAULT_LOCALE_GROUP.equals(normalizedLocale);

    // Tier 1: matching localeGroup & unsaturated
    if (filterByLocale) {
      final Optional<String> tier1 =
          this.selectBestShardId(normalizedLocale, true, excludedShardId);
      if (tier1.isPresent()) {
        return tier1;
      }
    }
    // Tier 2: global unsaturated
    final Optional<String> tier2 = this.selectBestShardId(null, true, excludedShardId);
    if (tier2.isPresent()) {
      return tier2;
    }
    // Tier 3: matching localeGroup (even if saturated)
    if (filterByLocale) {
      final Optional<String> tier3 =
          this.selectBestShardId(normalizedLocale, false, excludedShardId);
      if (tier3.isPresent()) {
        return tier3;
      }
    }
    // Tier 4: global lowest composite load
    return this.selectBestShardId(null, false, excludedShardId);
  }

  private Optional<String> selectBestShardId(
      final @Nullable String requiredLocale,
      final boolean requireUnsaturated,
      final @Nullable String excludedShardId
  ) {
    String bestShardId = null;
    double bestScore = Double.POSITIVE_INFINITY;
    for (final var entry : this.shardHeartbeats.entrySet()) {
      final QuicksilverLshdCodec.ShardHeartbeatLoad hb = entry.getValue().heartbeat();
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
      final double score = hb.computeLoadScore();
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
    if (this.isShardDraining(handoff.targetShardId())
        || this.isShardSuspect(handoff.targetShardId())) {
      LOGGER.warn("[Quicksilver S-004] Rejected 0x14 handoff for player {} -> '{}' because target "
          + "shard is DRAINING or SUSPECT", handoff.playerId(), handoff.targetShardId());
      return false;
    }
    final UUID playerId = handoff.playerId();
    final long now = this.clockMillis.getAsLong();
    final Long previous = this.lastHandoffMillis.get(playerId);
    if (previous != null && (now - previous) < this.config.handoffCooldownMs()) {
      return false;
    }
    if (!this.inFlightHandoffs.add(playerId)) {
      return false;
    }
    this.lastHandoffMillis.put(playerId, now);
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
    this.inFlightHandoffs.clear();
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
