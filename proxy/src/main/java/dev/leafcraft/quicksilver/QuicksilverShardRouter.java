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
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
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

  private final QuicksilverConfig config;
  private final HandoffExecutor handoffExecutor;
  private final LongSupplier clockMillis;
  private final ConcurrentHashMap<LeaseKey, QuicksilverLshdCodec.LeaseSync> leases =
      new ConcurrentHashMap<>();
  private final Set<UUID> inFlightHandoffs = ConcurrentHashMap.newKeySet();
  private final ConcurrentHashMap<UUID, Long> lastHandoffMillis = new ConcurrentHashMap<>();
  private final @Nullable QuicksilverChunkFanOutStore chunkFanOutStore;
  private volatile @Nullable QuicksilverLshdListener listener;

  /**
   * Creates a router wired to a live {@link VelocityServer}.
   *
   * @param server Velocity proxy server
   * @param config validated Quicksilver configuration
   */
  public QuicksilverShardRouter(final VelocityServer server, final QuicksilverConfig config) {
    this(config, createVelocityExecutor(Objects.requireNonNull(server, "server")),
        System::currentTimeMillis);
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
    this.config = Objects.requireNonNull(config, "config");
    this.handoffExecutor = Objects.requireNonNull(handoffExecutor, "handoffExecutor");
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
        this::onPlayerHandoff
    );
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
   * Resolves the owning Velocity server name for a region section if a non-expired lease exists,
   * otherwise falls back to {@link QuicksilverConfig#defaultShard()} if configured.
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
    final long now = this.clockMillis.getAsLong();
    final QuicksilverLshdCodec.LeaseSync lease =
        this.leases.get(new LeaseKey(worldId, sectionX, sectionZ));
    if (lease != null && (lease.expiresAtMillis() == 0L || lease.expiresAtMillis() > now)) {
      return Optional.of(this.config.resolveServerName(lease.ownerShardId()));
    }
    if (!this.config.defaultShard().isEmpty()) {
      return Optional.of(this.config.resolveServerName(this.config.defaultShard()));
    }
    return Optional.empty();
  }

  /**
   * Handles an inbound {@code 0x14} {@link QuicksilverLshdCodec.PlayerHandoff} request with
   * per-player deduplication and cooldown throttling.
   *
   * @param handoff decoded player handoff request
   * @return {@code true} if a handoff was dispatched, {@code false} if deduplicated/throttled
   */
  public boolean onPlayerHandoff(final QuicksilverLshdCodec.PlayerHandoff handoff) {
    Objects.requireNonNull(handoff, "handoff");
    if (handoff.sourceShardId().equals(handoff.targetShardId())) {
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
