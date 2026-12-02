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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.zip.CRC32C;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Binary {@code LSHD} v1 ({@code 0x4C534844}) frame codec wire-compatible with GoldLeaf's
 * {@code GoldLeafShardPeerTransport} for {@code 0x13} ({@link #FRAME_LEASE_SYNC}) and
 * {@code 0x14} ({@link #FRAME_PLAYER_HANDOFF}) control-plane frames ({@code quicksilver-ADR-001},
 * {@code S-004}).
 */
public final class QuicksilverLshdCodec {

  public static final int PEER_FRAME_MAGIC = 0x4C534844; // "LSHD"
  public static final byte PEER_FRAME_VERSION = 1;
  public static final byte FRAME_LEASE_SYNC = 0x13;
  public static final byte FRAME_PLAYER_HANDOFF = 0x14;
  public static final byte FRAME_SHARD_HEARTBEAT_LOAD = 0x1D;
  public static final byte FRAME_CROWD_OFFLOAD_SYNC = 0x1E;
  public static final byte FRAME_CLUSTER_MEMBERSHIP_SYNC = 0x1F;
  public static final int AUTH_HMAC_TAG_BYTES = 16;
  public static final int NODE_FLAG_DRAINING = 1 << 0;
  public static final int NODE_FLAG_EMPTY_DISK_BOOTSTRAP = 1 << 1;
  public static final int TOPOLOGY_STAR_AGGREGATOR = 0;
  public static final int TOPOLOGY_LAN_MULTICAST = 1;
  public static final int MAX_CROWD_OFFLOAD_SHARDS = 16;
  public static final int MEMBER_STATE_ACTIVE = 0;
  public static final int MEMBER_STATE_DRAINING = 1;
  public static final int MEMBER_STATE_SUSPECT = 2;
  public static final int MAX_SHARD_MEMBERS = 512;
  public static final int MAX_PROXY_MEMBERS = 64;
  public static final int MAX_DUPLICATE_KICKS = 128;
  public static final int MAX_UDP_DATAGRAM_BYTES = 65_507;

  private QuicksilverLshdCodec() {
  }

  /**
   * Decoded {@code 0x13} region-lease announcement from a GoldLeaf shard.
   */
  public record LeaseSync(
      String worldId,
      int sectionX,
      int sectionZ,
      String ownerShardId,
      long leaseEpoch,
      long expiresAtMillis
  ) {
    /**
     * Validates non-blank world/shard identifiers and non-negative lease epoch.
     */
    public LeaseSync {
      if (worldId == null || worldId.isBlank()) {
        throw new IllegalArgumentException("worldId must not be blank");
      }
      if (ownerShardId == null || ownerShardId.isBlank()) {
        throw new IllegalArgumentException("ownerShardId must not be blank");
      }
      if (leaseEpoch < 0L) {
        throw new IllegalArgumentException("leaseEpoch must be >= 0: " + leaseEpoch);
      }
    }
  }

  /**
   * Decoded {@code 0x14} cross-shard player handoff request from a GoldLeaf shard.
   */
  public record PlayerHandoff(
      String worldId,
      UUID playerId,
      String sourceShardId,
      String targetShardId,
      int targetChunkX,
      int targetChunkZ
  ) {
    /**
     * Validates non-blank world/shard identifiers and non-null player UUID.
     */
    public PlayerHandoff {
      if (worldId == null || worldId.isBlank()) {
        throw new IllegalArgumentException("worldId must not be blank");
      }
      Objects.requireNonNull(playerId, "playerId");
      if (sourceShardId == null || sourceShardId.isBlank()) {
        throw new IllegalArgumentException("sourceShardId must not be blank");
      }
      if (targetShardId == null || targetShardId.isBlank()) {
        throw new IllegalArgumentException("targetShardId must not be blank");
      }
    }
  }

  /**
   * Validates the 6-byte {@code LSHD} v1 header and returns the frame type byte.
   *
   * @param frameBytes raw datagram bytes
   * @return frame type byte
   * @throws IOException if the header is truncated, has bad magic, or unsupported version
   */
  public static byte peekFrameType(final byte[] frameBytes) throws IOException {
    Objects.requireNonNull(frameBytes, "frameBytes");
    if (frameBytes.length < 6) {
      throw new IOException("Truncated LSHD frame header: " + frameBytes.length + " bytes");
    }
    final int magic = ((frameBytes[0] & 0xFF) << 24)
        | ((frameBytes[1] & 0xFF) << 16)
        | ((frameBytes[2] & 0xFF) << 8)
        | (frameBytes[3] & 0xFF);
    if (magic != PEER_FRAME_MAGIC) {
      throw new IOException("Invalid LSHD magic: 0x" + Integer.toHexString(magic));
    }
    if (frameBytes[4] != PEER_FRAME_VERSION) {
      throw new IOException("Unsupported LSHD version: " + frameBytes[4]);
    }
    return frameBytes[5];
  }

  /**
   * Encodes a {@code 0x13} {@link LeaseSync} frame in GoldLeaf wire format.
   *
   * @param lease lease announcement
   * @return encoded frame bytes
   */
  public static byte[] encodeLeaseSync(final LeaseSync lease) {
    Objects.requireNonNull(lease, "lease");
    final ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
    try (DataOutputStream out = new DataOutputStream(baos)) {
      writeHeader(out, FRAME_LEASE_SYNC);
      out.writeUTF(lease.worldId());
      out.writeInt(lease.sectionX());
      out.writeInt(lease.sectionZ());
      out.writeUTF(lease.ownerShardId());
      out.writeLong(lease.leaseEpoch());
      out.writeLong(lease.expiresAtMillis());
    } catch (final IOException impossible) {
      throw new IllegalStateException(impossible);
    }
    return baos.toByteArray();
  }

  /**
   * Decodes a {@code 0x13} {@link LeaseSync} frame with fail-closed trailing-byte verification.
   *
   * @param frameBytes raw datagram bytes
   * @return decoded lease sync
   * @throws IOException if malformed or invalid
   */
  public static LeaseSync decodeLeaseSync(final byte[] frameBytes) throws IOException {
    final ByteArrayInputStream bais = openValidatedBody(frameBytes, FRAME_LEASE_SYNC);
    try (DataInputStream in = new DataInputStream(bais)) {
      final String worldId = in.readUTF();
      final int sectionX = in.readInt();
      final int sectionZ = in.readInt();
      final String ownerShardId = in.readUTF();
      final long leaseEpoch = in.readLong();
      final long expiresAtMillis = in.readLong();
      if (bais.available() != 0) {
        throw new IOException("Unexpected trailing bytes in LSHD LeaseSync: " + bais.available());
      }
      return new LeaseSync(worldId, sectionX, sectionZ, ownerShardId, leaseEpoch, expiresAtMillis);
    } catch (final IllegalArgumentException ex) {
      throw new IOException("Invalid LSHD LeaseSync payload: " + ex.getMessage(), ex);
    }
  }

  /**
   * Encodes a {@code 0x14} {@link PlayerHandoff} frame in GoldLeaf wire format.
   *
   * @param handoff player handoff request
   * @return encoded frame bytes
   */
  public static byte[] encodePlayerHandoff(final PlayerHandoff handoff) {
    Objects.requireNonNull(handoff, "handoff");
    final ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
    try (DataOutputStream out = new DataOutputStream(baos)) {
      writeHeader(out, FRAME_PLAYER_HANDOFF);
      out.writeUTF(handoff.worldId());
      out.writeLong(handoff.playerId().getMostSignificantBits());
      out.writeLong(handoff.playerId().getLeastSignificantBits());
      out.writeUTF(handoff.sourceShardId());
      out.writeUTF(handoff.targetShardId());
      out.writeInt(handoff.targetChunkX());
      out.writeInt(handoff.targetChunkZ());
    } catch (final IOException impossible) {
      throw new IllegalStateException(impossible);
    }
    return baos.toByteArray();
  }

  /**
   * Decodes a {@code 0x14} {@link PlayerHandoff} frame with fail-closed trailing-byte verification.
   *
   * @param frameBytes raw datagram bytes
   * @return decoded player handoff
   * @throws IOException if malformed or invalid
   */
  public static PlayerHandoff decodePlayerHandoff(final byte[] frameBytes) throws IOException {
    final ByteArrayInputStream bais = openValidatedBody(frameBytes, FRAME_PLAYER_HANDOFF);
    try (DataInputStream in = new DataInputStream(bais)) {
      final String worldId = in.readUTF();
      final UUID playerId = new UUID(in.readLong(), in.readLong());
      final String sourceShardId = in.readUTF();
      final String targetShardId = in.readUTF();
      final int targetChunkX = in.readInt();
      final int targetChunkZ = in.readInt();
      if (bais.available() != 0) {
        throw new IOException("Unexpected trailing bytes in LSHD PlayerHandoff: " + bais.available());
      }
      return new PlayerHandoff(
          worldId, playerId, sourceShardId, targetShardId, targetChunkX, targetChunkZ);
    } catch (final IllegalArgumentException ex) {
      throw new IOException("Invalid LSHD PlayerHandoff payload: " + ex.getMessage(), ex);
    }
  }

  /**
   * Decoded {@code 0x1D} shard heartbeat and load telemetry frame wire-compatible with
   * GoldLeaf's {@code goldleaf-ADR-036} A.1.2 layout.
   */
  public record ShardHeartbeatLoad(
      String nodeId,
      String localeGroup,
      String mcHost,
      int mcPort,
      String lshdHost,
      int lshdPort,
      long membershipEpoch,
      long frameSeq,
      int msptMeanMicros,
      int msptP95Micros,
      int activePlayers,
      int localRegionsOwned,
      long nvmeFreeMb,
      int capacityWeightMilli,
      int softPlayerCap,
      int msptSoftCeilingMicros,
      int nodeFlags,
      long timestampMillis,
      String serverGroup
  ) {
    /**
     * Normalizes {@code serverGroup} to lowercase, defaulting blank values to {@code "default"}.
     */
    public ShardHeartbeatLoad {
      serverGroup = (serverGroup == null || serverGroup.isBlank())
          ? "default"
          : serverGroup.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * Backward-compatible constructor defaulting {@code serverGroup} to {@code "default"}.
     */
    public ShardHeartbeatLoad(
        final String nodeId,
        final String localeGroup,
        final String mcHost,
        final int mcPort,
        final String lshdHost,
        final int lshdPort,
        final long membershipEpoch,
        final long frameSeq,
        final int msptMeanMicros,
        final int msptP95Micros,
        final int activePlayers,
        final int localRegionsOwned,
        final long nvmeFreeMb,
        final int capacityWeightMilli,
        final int softPlayerCap,
        final int msptSoftCeilingMicros,
        final int nodeFlags,
        final long timestampMillis
    ) {
      this(
          nodeId, localeGroup, mcHost, mcPort, lshdHost, lshdPort,
          membershipEpoch, frameSeq, msptMeanMicros, msptP95Micros,
          activePlayers, localRegionsOwned, nvmeFreeMb, capacityWeightMilli,
          softPlayerCap, msptSoftCeilingMicros, nodeFlags, timestampMillis, "default"
      );
    }

    /**
     * Returns {@code true} if the shard advertised {@code NODE_FLAG_DRAINING}.
     */
    public boolean isDraining() {
      return (this.nodeFlags & NODE_FLAG_DRAINING) != 0;
    }

    /**
     * Composite load score per {@code goldleaf-ADR-036} §3.1.3.
     */
    public double computeLoadScore() {
      final double msptMean = this.msptMeanMicros / 1_000.0D;
      final double msptP95 = this.msptP95Micros / 1_000.0D;
      final double msptCeiling = this.msptSoftCeilingMicros / 1_000.0D;
      double score = msptMean + 0.35D * msptP95 + 0.25D * this.activePlayers;
      if (this.activePlayers >= this.softPlayerCap || msptMean >= msptCeiling) {
        score += 100.0D;
      }
      return score;
    }
  }

  /**
   * Encodes a {@code 0x1D} {@link ShardHeartbeatLoad} frame wrapped in the {@code A.1.1}
   * CRC-32C + HMAC-SHA256 authenticated envelope.
   *
   * @param heartbeat     heartbeat payload
   * @param clusterSecret shared cluster secret (empty permitted only for static loopback)
   * @return encoded frame bytes
   * @throws IOException if validation or encoding fails
   */
  public static byte[] encodeShardHeartbeatLoad(
      final ShardHeartbeatLoad heartbeat,
      final @Nullable String clusterSecret
  ) throws IOException {
    Objects.requireNonNull(heartbeat, "heartbeat");
    validateHeartbeat(heartbeat);
    final ByteArrayOutputStream bodyBuf = new ByteArrayOutputStream(160);
    try (DataOutputStream body = new DataOutputStream(bodyBuf)) {
      body.writeUTF(heartbeat.nodeId());
      body.writeUTF(heartbeat.localeGroup().toLowerCase(Locale.ROOT));
      body.writeUTF(heartbeat.mcHost());
      body.writeShort(heartbeat.mcPort());
      body.writeUTF(heartbeat.lshdHost());
      body.writeShort(heartbeat.lshdPort());
      body.writeLong(heartbeat.membershipEpoch());
      body.writeLong(heartbeat.frameSeq());
      body.writeInt(heartbeat.msptMeanMicros());
      body.writeInt(heartbeat.msptP95Micros());
      body.writeInt(heartbeat.activePlayers());
      body.writeInt(heartbeat.localRegionsOwned());
      body.writeLong(heartbeat.nvmeFreeMb());
      body.writeInt(heartbeat.capacityWeightMilli());
      body.writeInt(heartbeat.softPlayerCap());
      body.writeInt(heartbeat.msptSoftCeilingMicros());
      body.writeByte(heartbeat.nodeFlags() & 0xFF);
      body.writeLong(heartbeat.timestampMillis());
      if (!"default".equals(heartbeat.serverGroup())) {
        body.writeUTF(heartbeat.serverGroup());
      }
    }
    return wrapAuthenticatedEnvelope(FRAME_SHARD_HEARTBEAT_LOAD, bodyBuf.toByteArray(), clusterSecret);
  }

  /**
   * Decodes and authenticates a {@code 0x1D} {@link ShardHeartbeatLoad} frame fail-closed
   * ({@code S-004}).
   *
   * @param frameBytes    raw datagram bytes
   * @param clusterSecret expected shared cluster secret
   * @return decoded heartbeat
   * @throws IOException if malformed, CRC mismatch, or HMAC verification fails
   */
  public static ShardHeartbeatLoad decodeShardHeartbeatLoad(
      final byte[] frameBytes,
      final @Nullable String clusterSecret
  ) throws IOException {
    final byte[] bodyBytes = unwrapAuthenticatedEnvelope(
        frameBytes, FRAME_SHARD_HEARTBEAT_LOAD, clusterSecret);
    final ByteArrayInputStream bais = new ByteArrayInputStream(bodyBytes);
    try (DataInputStream body = new DataInputStream(bais)) {
      final String nodeId = body.readUTF();
      final String localeGroup = body.readUTF();
      final String mcHost = body.readUTF();
      final int mcPort = body.readUnsignedShort();
      final String lshdHost = body.readUTF();
      final int lshdPort = body.readUnsignedShort();
      final long membershipEpoch = body.readLong();
      final long frameSeq = body.readLong();
      final int msptMeanMicros = body.readInt();
      final int msptP95Micros = body.readInt();
      final int activePlayers = body.readInt();
      final int localRegionsOwned = body.readInt();
      final long nvmeFreeMb = body.readLong();
      final int capacityWeightMilli = body.readInt();
      final int softPlayerCap = body.readInt();
      final int msptSoftCeilingMicros = body.readInt();
      final int nodeFlags = body.readUnsignedByte();
      final long timestampMillis = body.readLong();
      final String serverGroup = bais.available() > 0 ? body.readUTF() : "default";
      if (bais.available() != 0) {
        throw new IOException("Unexpected trailing bytes in 0x1D heartbeat: " + bais.available());
      }
      final ShardHeartbeatLoad decoded = new ShardHeartbeatLoad(
          nodeId, localeGroup, mcHost, mcPort, lshdHost, lshdPort,
          membershipEpoch, frameSeq, msptMeanMicros, msptP95Micros,
          activePlayers, localRegionsOwned, nvmeFreeMb, capacityWeightMilli,
          softPlayerCap, msptSoftCeilingMicros, nodeFlags, timestampMillis, serverGroup);
      validateHeartbeat(decoded);
      return decoded;
    }
  }

  private static void validateHeartbeat(final ShardHeartbeatLoad hb) throws IOException {
    if (hb.nodeId() == null || hb.nodeId().isBlank() || hb.nodeId().length() > 64) {
      throw new IOException("Invalid 0x1D nodeId: " + hb.nodeId());
    }
    if (hb.localeGroup() == null || hb.localeGroup().isBlank() || hb.localeGroup().length() > 32) {
      throw new IOException("Invalid 0x1D localeGroup: " + hb.localeGroup());
    }
    if (hb.mcHost() == null || hb.lshdHost() == null) {
      throw new IOException("0x1D host fields must not be null");
    }
    if (hb.mcPort() < 1 || hb.mcPort() > 65_535 || hb.lshdPort() < 1 || hb.lshdPort() > 65_535) {
      throw new IOException("Invalid 0x1D port");
    }
    if (hb.membershipEpoch() < 0L || hb.frameSeq() <= 0L) {
      throw new IOException("Invalid 0x1D epoch/seq");
    }
    if (hb.msptMeanMicros() < 0 || hb.msptP95Micros() < 0 || hb.activePlayers() < 0
        || hb.localRegionsOwned() < 0 || hb.nvmeFreeMb() < 0L) {
      throw new IOException("Invalid 0x1D negative load metric");
    }
    if (hb.capacityWeightMilli() < 250 || hb.capacityWeightMilli() > 16_000) {
      throw new IOException("Invalid 0x1D capacityWeightMilli: " + hb.capacityWeightMilli());
    }
    if (hb.softPlayerCap() <= 0 || hb.msptSoftCeilingMicros() <= 0) {
      throw new IOException("Invalid 0x1D saturation caps");
    }
    if (hb.serverGroup().length() > 32) {
      throw new IOException("Invalid 0x1D serverGroup: " + hb.serverGroup());
    }
  }

  /**
   * Shard member record carried in {@code 0x1F} ({@code goldleaf-ADR-036} A.1.4).
   */
  public record ShardMemberRecord(
      String nodeId,
      String localeGroup,
      String mcHost,
      int mcPort,
      String lshdHost,
      int lshdPort,
      int capacityWeightMilli,
      int state,
      long lastHeartbeatMillis
  ) {
  }

  /**
   * Proxy member record carried in {@code 0x1F} ({@code goldleaf-ADR-036} A.1.4).
   */
  public record ProxyMemberRecord(
      String proxyId,
      String localeGroup,
      String lshdHost,
      int lshdPort,
      String publicHost,
      int publicPort,
      int activePlayers,
      int state,
      long lastHeartbeatMillis
  ) {
  }

  /**
   * Cross-proxy duplicate login kick notice carried in {@code 0x1F} ({@code goldleaf-ADR-036} A.1.4).
   */
  public record DuplicateKickNotice(
      UUID playerId,
      String winningProxyId,
      long loginEpochMs
  ) {
  }

  /**
   * Decoded {@code 0x1F} ({@link #FRAME_CLUSTER_MEMBERSHIP_SYNC}) payload
   * ({@code goldleaf-ADR-036} A.1.4).
   */
  public record ClusterMembershipSync(
      String originProxyId,
      long membershipEpoch,
      long frameSeq,
      int globalPlayerCount,
      long timestampMillis,
      List<ShardMemberRecord> activeShards,
      List<ProxyMemberRecord> activeProxies,
      List<DuplicateKickNotice> duplicateKicks
  ) {
    /**
     * Copies member lists defensively.
     */
    public ClusterMembershipSync {
      activeShards = activeShards == null ? List.of() : List.copyOf(activeShards);
      activeProxies = activeProxies == null ? List.of() : List.copyOf(activeProxies);
      duplicateKicks = duplicateKicks == null ? List.of() : List.copyOf(duplicateKicks);
    }
  }

  /**
   * Encodes an authenticated {@code 0x1F} {@link ClusterMembershipSync} datagram.
   *
   * @param sync          membership gossip payload
   * @param clusterSecret shared secret (empty permitted only for static loopback)
   * @return serialized {@code LSHD} v1 datagram
   * @throws IOException if validation or serialization fails
   */
  public static byte[] encodeClusterMembershipSync(
      final ClusterMembershipSync sync,
      final @Nullable String clusterSecret
  ) throws IOException {
    Objects.requireNonNull(sync, "sync");
    validateClusterMembershipSync(sync);
    final ByteArrayOutputStream bodyBuf = new ByteArrayOutputStream(256);
    try (DataOutputStream body = new DataOutputStream(bodyBuf)) {
      body.writeUTF(sync.originProxyId());
      body.writeLong(sync.membershipEpoch());
      body.writeLong(sync.frameSeq());
      body.writeInt(sync.globalPlayerCount());
      body.writeLong(sync.timestampMillis());
      body.writeShort(sync.activeShards().size());
      for (final ShardMemberRecord shard : sync.activeShards()) {
        body.writeUTF(shard.nodeId());
        body.writeUTF(shard.localeGroup().toLowerCase(Locale.ROOT));
        body.writeUTF(shard.mcHost());
        body.writeShort(shard.mcPort());
        body.writeUTF(shard.lshdHost());
        body.writeShort(shard.lshdPort());
        body.writeInt(shard.capacityWeightMilli());
        body.writeByte(shard.state() & 0xFF);
        body.writeLong(shard.lastHeartbeatMillis());
      }
      body.writeShort(sync.activeProxies().size());
      for (final ProxyMemberRecord proxy : sync.activeProxies()) {
        body.writeUTF(proxy.proxyId());
        body.writeUTF(proxy.localeGroup().toLowerCase(Locale.ROOT));
        body.writeUTF(proxy.lshdHost());
        body.writeShort(proxy.lshdPort());
        body.writeUTF(proxy.publicHost());
        body.writeShort(proxy.publicPort());
        body.writeInt(proxy.activePlayers());
        body.writeByte(proxy.state() & 0xFF);
        body.writeLong(proxy.lastHeartbeatMillis());
      }
      body.writeShort(sync.duplicateKicks().size());
      for (final DuplicateKickNotice kick : sync.duplicateKicks()) {
        body.writeLong(kick.playerId().getMostSignificantBits());
        body.writeLong(kick.playerId().getLeastSignificantBits());
        body.writeUTF(kick.winningProxyId());
        body.writeLong(kick.loginEpochMs());
      }
    }
    return wrapAuthenticatedEnvelope(
        FRAME_CLUSTER_MEMBERSHIP_SYNC, bodyBuf.toByteArray(), clusterSecret);
  }

  /**
   * Decodes and authenticates a {@code 0x1F} {@link ClusterMembershipSync} datagram.
   *
   * @param frameBytes    raw UDP datagram bytes
   * @param clusterSecret shared secret authenticating the frame
   * @return decoded membership gossip payload
   * @throws IOException if CRC-32C, HMAC-SHA256, or field bounds fail
   */
  public static ClusterMembershipSync decodeClusterMembershipSync(
      final byte[] frameBytes,
      final @Nullable String clusterSecret
  ) throws IOException {
    final byte[] bodyBytes = unwrapAuthenticatedEnvelope(
        frameBytes, FRAME_CLUSTER_MEMBERSHIP_SYNC, clusterSecret);
    final ByteArrayInputStream bais = new ByteArrayInputStream(bodyBytes);
    try (DataInputStream body = new DataInputStream(bais)) {
      final String originProxyId = body.readUTF();
      final long membershipEpoch = body.readLong();
      final long frameSeq = body.readLong();
      final int globalPlayerCount = body.readInt();
      final long timestampMillis = body.readLong();

      final int shardCount = body.readUnsignedShort();
      if (shardCount > MAX_SHARD_MEMBERS) {
        throw new IOException("0x1F shardCount exceeds max: " + shardCount);
      }
      final List<ShardMemberRecord> shards = new ArrayList<>(shardCount);
      for (int i = 0; i < shardCount; i++) {
        shards.add(new ShardMemberRecord(
            body.readUTF(),
            body.readUTF(),
            body.readUTF(),
            body.readUnsignedShort(),
            body.readUTF(),
            body.readUnsignedShort(),
            body.readInt(),
            body.readUnsignedByte(),
            body.readLong()
        ));
      }

      final int proxyCount = body.readUnsignedShort();
      if (proxyCount > MAX_PROXY_MEMBERS) {
        throw new IOException("0x1F proxyCount exceeds max: " + proxyCount);
      }
      final List<ProxyMemberRecord> proxies = new ArrayList<>(proxyCount);
      for (int i = 0; i < proxyCount; i++) {
        proxies.add(new ProxyMemberRecord(
            body.readUTF(),
            body.readUTF(),
            body.readUTF(),
            body.readUnsignedShort(),
            body.readUTF(),
            body.readUnsignedShort(),
            body.readInt(),
            body.readUnsignedByte(),
            body.readLong()
        ));
      }

      final int kickCount = body.readUnsignedShort();
      if (kickCount > MAX_DUPLICATE_KICKS) {
        throw new IOException("0x1F kickCount exceeds max: " + kickCount);
      }
      final List<DuplicateKickNotice> kicks = new ArrayList<>(kickCount);
      for (int i = 0; i < kickCount; i++) {
        kicks.add(new DuplicateKickNotice(
            new UUID(body.readLong(), body.readLong()),
            body.readUTF(),
            body.readLong()
        ));
      }

      if (bais.available() != 0) {
        throw new IOException("Unexpected trailing bytes in 0x1F membership sync: "
            + bais.available());
      }
      final ClusterMembershipSync decoded = new ClusterMembershipSync(
          originProxyId,
          membershipEpoch,
          frameSeq,
          globalPlayerCount,
          timestampMillis,
          shards,
          proxies,
          kicks
      );
      validateClusterMembershipSync(decoded);
      return decoded;
    }
  }

  private static void validateClusterMembershipSync(final ClusterMembershipSync sync)
      throws IOException {
    if (sync.originProxyId() == null || sync.originProxyId().isBlank()
        || sync.originProxyId().length() > 64) {
      throw new IOException("Invalid 0x1F originProxyId: " + sync.originProxyId());
    }
    if (sync.membershipEpoch() < 1L || sync.frameSeq() <= 0L) {
      throw new IOException("Invalid 0x1F epoch/seq: epoch=" + sync.membershipEpoch()
          + ", seq=" + sync.frameSeq());
    }
    if (sync.globalPlayerCount() < 0) {
      throw new IOException("Invalid 0x1F globalPlayerCount: " + sync.globalPlayerCount());
    }
    if (sync.activeShards().size() > MAX_SHARD_MEMBERS) {
      throw new IOException("0x1F shardCount exceeds max: " + sync.activeShards().size());
    }
    if (sync.activeProxies().size() > MAX_PROXY_MEMBERS) {
      throw new IOException("0x1F proxyCount exceeds max: " + sync.activeProxies().size());
    }
    if (sync.duplicateKicks().size() > MAX_DUPLICATE_KICKS) {
      throw new IOException("0x1F kickCount exceeds max: " + sync.duplicateKicks().size());
    }
    for (final ShardMemberRecord shard : sync.activeShards()) {
      if (shard.nodeId() == null || shard.nodeId().isBlank() || shard.nodeId().length() > 64) {
        throw new IOException("Invalid 0x1F shard nodeId: " + shard.nodeId());
      }
      if (shard.localeGroup() == null || shard.localeGroup().isBlank()
          || shard.localeGroup().length() > 32) {
        throw new IOException("Invalid 0x1F shard localeGroup: " + shard.localeGroup());
      }
      if (shard.mcHost() == null || shard.lshdHost() == null) {
        throw new IOException("0x1F shard host fields must not be null");
      }
      if (shard.mcPort() < 1 || shard.mcPort() > 65_535
          || shard.lshdPort() < 1 || shard.lshdPort() > 65_535) {
        throw new IOException("Invalid 0x1F shard port");
      }
      if (shard.capacityWeightMilli() < 250 || shard.capacityWeightMilli() > 16_000) {
        throw new IOException("Invalid 0x1F shard capacityWeightMilli: "
            + shard.capacityWeightMilli());
      }
      if (shard.state() < MEMBER_STATE_ACTIVE || shard.state() > MEMBER_STATE_SUSPECT) {
        throw new IOException("Invalid 0x1F shard state: " + shard.state());
      }
    }
    for (final ProxyMemberRecord proxy : sync.activeProxies()) {
      if (proxy.proxyId() == null || proxy.proxyId().isBlank() || proxy.proxyId().length() > 64) {
        throw new IOException("Invalid 0x1F proxyId: " + proxy.proxyId());
      }
      if (proxy.localeGroup() == null || proxy.localeGroup().isBlank()
          || proxy.localeGroup().length() > 32) {
        throw new IOException("Invalid 0x1F proxy localeGroup: " + proxy.localeGroup());
      }
      if (proxy.lshdHost() == null || proxy.publicHost() == null) {
        throw new IOException("0x1F proxy host fields must not be null");
      }
      if (proxy.lshdPort() < 1 || proxy.lshdPort() > 65_535
          || proxy.publicPort() < 0 || proxy.publicPort() > 65_535) {
        throw new IOException("Invalid 0x1F proxy port");
      }
      if (proxy.activePlayers() < 0) {
        throw new IOException("Invalid 0x1F proxy activePlayers: " + proxy.activePlayers());
      }
      if (proxy.state() < MEMBER_STATE_ACTIVE || proxy.state() > MEMBER_STATE_SUSPECT) {
        throw new IOException("Invalid 0x1F proxy state: " + proxy.state());
      }
    }
    for (final DuplicateKickNotice kick : sync.duplicateKicks()) {
      if (kick.playerId() == null || kick.winningProxyId() == null
          || kick.winningProxyId().isBlank()) {
        throw new IOException("Invalid 0x1F duplicate kick notice");
      }
    }
  }

  /**
   * Decoded {@code 0x1E} same-section Shared-World Crowd Offload roster sync wire-compatible with
   * GoldLeaf's {@code goldleaf-ADR-036} A.1.3 layout.
   */
  public record CrowdOffloadSync(
      String worldId,
      int sectionX,
      int sectionZ,
      String primaryShardId,
      long leaseEpoch,
      int maxPlayersPerOffload,
      long expiresAtMillis,
      List<String> offloadShardIds,
      int topologyMode,
      String multicastGroup,
      int multicastPort,
      long timestampMillis
  ) {
    /**
     * Normalizes immutable list and optional multicast group string.
     */
    public CrowdOffloadSync {
      offloadShardIds = offloadShardIds == null ? List.of() : List.copyOf(offloadShardIds);
      multicastGroup = multicastGroup == null ? "" : multicastGroup;
    }
  }

  /**
   * Encodes a {@code 0x1E} {@link CrowdOffloadSync} frame wrapped in the {@code A.1.1}
   * CRC-32C + HMAC-SHA256 authenticated envelope.
   *
   * @param sync          crowd-offload roster payload
   * @param clusterSecret shared secret (empty allowed for loopback/static)
   * @return serialized {@code LSHD} datagram
   * @throws IOException if validation or encoding fails
   */
  public static byte[] encodeCrowdOffloadSync(
      final CrowdOffloadSync sync,
      final @Nullable String clusterSecret
  ) throws IOException {
    Objects.requireNonNull(sync, "sync");
    validateCrowdOffloadSync(sync);
    final ByteArrayOutputStream bodyBuf =
        new ByteArrayOutputStream(96 + sync.offloadShardIds().size() * 24);
    try (DataOutputStream out = new DataOutputStream(bodyBuf)) {
      out.writeUTF(sync.worldId());
      out.writeInt(sync.sectionX());
      out.writeInt(sync.sectionZ());
      out.writeUTF(sync.primaryShardId());
      out.writeLong(sync.leaseEpoch());
      out.writeInt(sync.maxPlayersPerOffload());
      out.writeLong(sync.expiresAtMillis());
      out.writeByte(sync.offloadShardIds().size());
      for (final String offloadId : sync.offloadShardIds()) {
        out.writeUTF(offloadId);
      }
      out.writeByte(sync.topologyMode());
      out.writeUTF(sync.topologyMode() == TOPOLOGY_LAN_MULTICAST ? sync.multicastGroup() : "");
      out.writeShort(sync.topologyMode() == TOPOLOGY_LAN_MULTICAST ? sync.multicastPort() : 0);
      out.writeLong(sync.timestampMillis());
    }
    return wrapAuthenticatedEnvelope(FRAME_CROWD_OFFLOAD_SYNC, bodyBuf.toByteArray(), clusterSecret);
  }

  /**
   * Decodes and authenticates a {@code 0x1E} {@link CrowdOffloadSync} frame fail-closed
   * ({@code S-004}).
   *
   * @param frameBytes    raw datagram bytes
   * @param clusterSecret shared secret
   * @return decoded crowd-offload roster
   * @throws IOException if CRC-32C, HMAC-SHA256, or payload validation fails
   */
  public static CrowdOffloadSync decodeCrowdOffloadSync(
      final byte[] frameBytes,
      final @Nullable String clusterSecret
  ) throws IOException {
    final byte[] bodyBytes =
        unwrapAuthenticatedEnvelope(frameBytes, FRAME_CROWD_OFFLOAD_SYNC, clusterSecret);
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bodyBytes))) {
      final String worldId = in.readUTF();
      final int sectionX = in.readInt();
      final int sectionZ = in.readInt();
      final String primaryShardId = in.readUTF();
      final long leaseEpoch = in.readLong();
      final int maxPlayersPerOffload = in.readInt();
      final long expiresAtMillis = in.readLong();
      final int offloadCount = in.readUnsignedByte();
      if (offloadCount > MAX_CROWD_OFFLOAD_SHARDS) {
        throw new IOException("Invalid 0x1E offloadCount: " + offloadCount);
      }
      final List<String> offloadShardIds = new ArrayList<>(offloadCount);
      for (int i = 0; i < offloadCount; i++) {
        offloadShardIds.add(in.readUTF());
      }
      final int topologyMode = in.readUnsignedByte();
      final String multicastGroup = in.readUTF();
      final int multicastPort = in.readUnsignedShort();
      final long timestampMillis = in.readLong();
      final CrowdOffloadSync sync = new CrowdOffloadSync(
          worldId,
          sectionX,
          sectionZ,
          primaryShardId,
          leaseEpoch,
          maxPlayersPerOffload,
          expiresAtMillis,
          offloadShardIds,
          topologyMode,
          multicastGroup,
          multicastPort,
          timestampMillis
      );
      validateCrowdOffloadSync(sync);
      return sync;
    }
  }

  private static void validateCrowdOffloadSync(final CrowdOffloadSync sync) throws IOException {
    if (sync.worldId() == null || sync.worldId().isBlank()
        || sync.primaryShardId() == null || sync.primaryShardId().isBlank()) {
      throw new IOException("0x1E worldId and primaryShardId must not be blank");
    }
    if (sync.leaseEpoch() <= 0L) {
      throw new IOException("0x1E leaseEpoch must be > 0, got " + sync.leaseEpoch());
    }
    if (sync.maxPlayersPerOffload() <= 0) {
      throw new IOException("0x1E maxPlayersPerOffload must be > 0");
    }
    if (sync.offloadShardIds().size() > MAX_CROWD_OFFLOAD_SHARDS) {
      throw new IOException("0x1E offloadShardIds exceeds max " + MAX_CROWD_OFFLOAD_SHARDS);
    }
    for (final String offloadId : sync.offloadShardIds()) {
      if (offloadId == null || offloadId.isBlank() || offloadId.equals(sync.primaryShardId())) {
        throw new IOException("0x1E invalid offloadShardId: " + offloadId);
      }
    }
    if (sync.topologyMode() != TOPOLOGY_STAR_AGGREGATOR
        && sync.topologyMode() != TOPOLOGY_LAN_MULTICAST) {
      throw new IOException("0x1E invalid topologyMode: " + sync.topologyMode());
    }
    if (sync.topologyMode() == TOPOLOGY_LAN_MULTICAST
        && (sync.multicastGroup().isBlank() || sync.multicastPort() < 1
        || sync.multicastPort() > 65_535)) {
      throw new IOException("0x1E LAN_MULTICAST requires valid multicastGroup and multicastPort");
    }
  }

  private static byte[] wrapAuthenticatedEnvelope(
      final byte frameType,
      final byte[] bodyBytes,
      final @Nullable String clusterSecret
  ) throws IOException {
    if (bodyBytes.length > MAX_UDP_DATAGRAM_BYTES - 30) {
      throw new IOException("Authenticated LSHD body exceeds UDP datagram limit");
    }
    final byte[] header = buildHeaderBytes(frameType);
    final int crc = computeCrc32c(bodyBytes);
    final byte[] hmacTag = computeTruncatedHmac(header, bodyBytes, clusterSecret);
    final ByteArrayOutputStream frameBuf = new ByteArrayOutputStream(30 + bodyBytes.length);
    try (DataOutputStream out = new DataOutputStream(frameBuf)) {
      out.write(header);
      out.writeInt(crc);
      out.write(hmacTag);
      out.writeInt(bodyBytes.length);
      out.write(bodyBytes);
    }
    return frameBuf.toByteArray();
  }

  private static byte[] unwrapAuthenticatedEnvelope(
      final byte[] frameBytes,
      final byte expectedType,
      final @Nullable String clusterSecret
  ) throws IOException {
    final ByteArrayInputStream bais = openValidatedBody(frameBytes, expectedType);
    try (DataInputStream in = new DataInputStream(bais)) {
      final int expectedCrc = in.readInt();
      final byte[] receivedTag = in.readNBytes(AUTH_HMAC_TAG_BYTES);
      if (receivedTag.length != AUTH_HMAC_TAG_BYTES) {
        throw new IOException("Truncated LSHD A.1.1 HMAC tag");
      }
      final int bodyLen = in.readInt();
      if (bodyLen <= 0 || bodyLen > MAX_UDP_DATAGRAM_BYTES - 30) {
        throw new IOException("Invalid LSHD A.1.1 body length: " + bodyLen);
      }
      final byte[] bodyBytes = in.readNBytes(bodyLen);
      if (bodyBytes.length != bodyLen) {
        throw new IOException("Truncated LSHD A.1.1 body");
      }
      if (bais.available() != 0) {
        throw new IOException("Unexpected trailing bytes after LSHD A.1.1 body: " + bais.available());
      }
      final int actualCrc = computeCrc32c(bodyBytes);
      if (actualCrc != expectedCrc) {
        throw new IOException("CRC-32C mismatch on LSHD frame 0x"
            + Integer.toHexString(expectedType & 0xFF));
      }
      final byte[] header = buildHeaderBytes(expectedType);
      final byte[] expectedTag = computeTruncatedHmac(header, bodyBytes, clusterSecret);
      if (!MessageDigest.isEqual(expectedTag, receivedTag)) {
        throw new IOException("HMAC-SHA256 authentication failed on LSHD frame 0x"
            + Integer.toHexString(expectedType & 0xFF));
      }
      return bodyBytes;
    }
  }

  private static int computeCrc32c(final byte[] bytes) {
    final CRC32C crc = new CRC32C();
    crc.update(bytes, 0, bytes.length);
    return (int) crc.getValue();
  }

  private static byte[] buildHeaderBytes(final byte frameType) {
    final byte[] header = new byte[6];
    header[0] = (byte) ((PEER_FRAME_MAGIC >>> 24) & 0xFF);
    header[1] = (byte) ((PEER_FRAME_MAGIC >>> 16) & 0xFF);
    header[2] = (byte) ((PEER_FRAME_MAGIC >>> 8) & 0xFF);
    header[3] = (byte) (PEER_FRAME_MAGIC & 0xFF);
    header[4] = PEER_FRAME_VERSION;
    header[5] = frameType;
    return header;
  }

  private static byte[] computeTruncatedHmac(
      final byte[] header,
      final byte[] bodyBytes,
      final @Nullable String clusterSecret
  ) throws IOException {
    if (clusterSecret == null || clusterSecret.isEmpty()) {
      return new byte[AUTH_HMAC_TAG_BYTES];
    }
    try {
      final Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(clusterSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      mac.update(header);
      mac.update(bodyBytes);
      return Arrays.copyOf(mac.doFinal(), AUTH_HMAC_TAG_BYTES);
    } catch (final GeneralSecurityException ex) {
      throw new IOException("Failed to compute LSHD HMAC-SHA256 tag", ex);
    }
  }

  private static void writeHeader(final DataOutputStream out, final byte frameType)
      throws IOException {
    out.writeInt(PEER_FRAME_MAGIC);
    out.writeByte(PEER_FRAME_VERSION);
    out.writeByte(frameType);
  }

  private static ByteArrayInputStream openValidatedBody(
      final byte[] frameBytes,
      final byte expectedType
  ) throws IOException {
    final byte actualType = peekFrameType(frameBytes);
    if (actualType != expectedType) {
      throw new IOException(
          "Unexpected LSHD frame type: expected 0x" + Integer.toHexString(expectedType & 0xFF)
              + ", got 0x" + Integer.toHexString(actualType & 0xFF));
    }
    return new ByteArrayInputStream(frameBytes, 6, frameBytes.length - 6);
  }
}
