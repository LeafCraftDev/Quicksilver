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
import java.util.Objects;
import java.util.UUID;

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
