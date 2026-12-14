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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Binary wire codec for the {@code quicksilver:entity_fanout} shard-to-proxy hotspot entity
 * broadcast fan-out channel ({@code quicksilver-ADR-001}, {@code goldleaf-ADR-036}, {@code S-004}).
 *
 * <p>Mirrors {@link QuicksilverChunkRefCodec} so crowded hotspot cosmetic entity waves transmit
 * once per viewer group ({@code O(N)}) from {@code GoldLeaf} to {@code Quicksilver} instead of
 * {@code O(N^2)} per-viewer copies, while {@code Quicksilver} performs per-channel framing and
 * TLS encryption on its Netty EventLoops.</p>
 */
public final class QuicksilverEntityFanOutCodec {

  public static final String CHANNEL = "quicksilver:entity_fanout";
  public static final byte PROTOCOL_VERSION = 0x01;

  /** Proxy -> Shard: advertises proxy entity fan-out support and maximum wave byte size. */
  public static final byte OP_CAPABILITY_HELLO = 0x01;
  /** Shard -> Proxy: replaces the viewer UUID set for a shard-scoped {@code groupId}. */
  public static final byte OP_GROUP_UPSERT = 0x02;
  /** Shard -> Proxy: applies incremental viewer UUID additions/removals to {@code groupId}. */
  public static final byte OP_GROUP_DELTA = 0x03;
  /** Shard -> Proxy: delivers a batch of raw Play packets to fan out to {@code groupId}. */
  public static final byte OP_FANOUT_WAVE = 0x04;
  /** Shard -> Proxy: deletes a shard-scoped {@code groupId}. */
  public static final byte OP_GROUP_REMOVE = 0x05;
  /** Shard -> Proxy: delivers a coalesced batch of raw Play packets with optional per-packet exclusion. */
  public static final byte OP_FANOUT_BATCH = 0x06;

  public static final int DEFAULT_MAX_WAVE_BYTES = 262_144;
  public static final int MAX_ALLOWED_WAVE_BYTES = 900_000;
  public static final int MAX_VIEWERS_PER_GROUP = 4096;
  public static final int MAX_PACKETS_PER_WAVE = 2048;

  private QuicksilverEntityFanOutCodec() {
  }

  /** Base type for decoded {@code quicksilver:entity_fanout} frames. */
  public sealed interface Frame permits CapabilityHello, GroupUpsert, GroupDelta, FanOutWave, GroupRemove, FanOutBatch {
    byte opcode();
  }

  public record CapabilityHello(int maxWaveBytes, byte flags) implements Frame {
    @Override
    public byte opcode() {
      return OP_CAPABILITY_HELLO;
    }
  }

  public record GroupUpsert(int groupId, List<UUID> viewers) implements Frame {
    public GroupUpsert {
      Objects.requireNonNull(viewers, "viewers");
    }

    @Override
    public byte opcode() {
      return OP_GROUP_UPSERT;
    }
  }

  public record GroupDelta(int groupId, List<UUID> added, List<UUID> removed) implements Frame {
    public GroupDelta {
      Objects.requireNonNull(added, "added");
      Objects.requireNonNull(removed, "removed");
    }

    @Override
    public byte opcode() {
      return OP_GROUP_DELTA;
    }
  }

  public record FanOutWave(
      int groupId,
      @Nullable UUID excludeViewerUuid,
      List<byte[]> rawPlayPackets
  ) implements Frame {
    public FanOutWave {
      Objects.requireNonNull(rawPlayPackets, "rawPlayPackets");
    }

    @Override
    public byte opcode() {
      return OP_FANOUT_WAVE;
    }
  }

  public record GroupRemove(int groupId) implements Frame {
    @Override
    public byte opcode() {
      return OP_GROUP_REMOVE;
    }
  }

  public record ExcludedPacket(@Nullable UUID excludeViewerUuid, byte[] rawPlayPacket) {
    public ExcludedPacket {
      Objects.requireNonNull(rawPlayPacket, "rawPlayPacket");
    }
  }

  public record FanOutBatch(int groupId, List<ExcludedPacket> packets) implements Frame {
    public FanOutBatch {
      Objects.requireNonNull(packets, "packets");
    }

    @Override
    public byte opcode() {
      return OP_FANOUT_BATCH;
    }
  }

  /** Encodes a {@code Proxy -> Shard} {@link #OP_CAPABILITY_HELLO} frame. */
  public static ByteBuf encodeCapabilityHello(final int maxWaveBytes, final byte flags) {
    final int clamped = Math.max(4096, Math.min(maxWaveBytes, MAX_ALLOWED_WAVE_BYTES));
    final ByteBuf buf = Unpooled.buffer(7);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_CAPABILITY_HELLO);
    buf.writeInt(clamped);
    buf.writeByte(flags);
    return buf;
  }

  /** Encodes an {@link #OP_GROUP_UPSERT} frame. */
  public static ByteBuf encodeGroupUpsert(final int groupId, final List<UUID> viewers) {
    Objects.requireNonNull(viewers, "viewers");
    if (viewers.size() > MAX_VIEWERS_PER_GROUP) {
      throw new IllegalArgumentException("Viewer group exceeds max size: " + viewers.size());
    }
    final ByteBuf buf = Unpooled.buffer(8 + viewers.size() * 16);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_GROUP_UPSERT);
    buf.writeInt(groupId);
    buf.writeShort(viewers.size());
    for (final UUID id : viewers) {
      buf.writeLong(id.getMostSignificantBits());
      buf.writeLong(id.getLeastSignificantBits());
    }
    return buf;
  }

  /** Encodes an {@link #OP_GROUP_DELTA} frame. */
  public static ByteBuf encodeGroupDelta(
      final int groupId,
      final List<UUID> added,
      final List<UUID> removed
  ) {
    Objects.requireNonNull(added, "added");
    Objects.requireNonNull(removed, "removed");
    if (added.size() > MAX_VIEWERS_PER_GROUP || removed.size() > MAX_VIEWERS_PER_GROUP) {
      throw new IllegalArgumentException("Group delta exceeds max size");
    }
    final ByteBuf buf = Unpooled.buffer(10 + (added.size() + removed.size()) * 16);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_GROUP_DELTA);
    buf.writeInt(groupId);
    buf.writeShort(added.size());
    for (final UUID id : added) {
      buf.writeLong(id.getMostSignificantBits());
      buf.writeLong(id.getLeastSignificantBits());
    }
    buf.writeShort(removed.size());
    for (final UUID id : removed) {
      buf.writeLong(id.getMostSignificantBits());
      buf.writeLong(id.getLeastSignificantBits());
    }
    return buf;
  }

  /** Encodes an {@link #OP_GROUP_REMOVE} frame. */
  public static ByteBuf encodeGroupRemove(final int groupId) {
    final ByteBuf buf = Unpooled.buffer(6);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_GROUP_REMOVE);
    buf.writeInt(groupId);
    return buf;
  }

  /** Encodes an {@link #OP_FANOUT_WAVE} frame containing raw serialized Play packets. */
  public static ByteBuf encodeFanOutWave(
      final int groupId,
      final @Nullable UUID excludeViewerUuid,
      final List<byte[]> rawPlayPackets
  ) {
    Objects.requireNonNull(rawPlayPackets, "rawPlayPackets");
    if (rawPlayPackets.size() > MAX_PACKETS_PER_WAVE) {
      throw new IllegalArgumentException("Fan-out wave packet count exceeds max: " + rawPlayPackets.size());
    }
    int payloadBytes = 9 + (excludeViewerUuid != null ? 16 : 0);
    for (final byte[] pkt : rawPlayPackets) {
      if (pkt == null || pkt.length == 0) {
        throw new IllegalArgumentException("Fan-out wave packet must be non-empty");
      }
      payloadBytes += 4 + pkt.length;
    }
    if (payloadBytes > MAX_ALLOWED_WAVE_BYTES) {
      throw new IllegalArgumentException("Fan-out wave exceeds max bytes: " + payloadBytes);
    }
    final ByteBuf buf = Unpooled.buffer(payloadBytes);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_FANOUT_WAVE);
    buf.writeInt(groupId);
    if (excludeViewerUuid != null) {
      buf.writeByte(1);
      buf.writeLong(excludeViewerUuid.getMostSignificantBits());
      buf.writeLong(excludeViewerUuid.getLeastSignificantBits());
    } else {
      buf.writeByte(0);
    }
    buf.writeShort(rawPlayPackets.size());
    for (final byte[] pkt : rawPlayPackets) {
      buf.writeInt(pkt.length);
      buf.writeBytes(pkt);
    }
    return buf;
  }

  /** Encodes an {@link #OP_FANOUT_BATCH} frame with optional per-packet viewer exclusion. */
  public static ByteBuf encodeFanOutBatch(final int groupId, final List<ExcludedPacket> packets) {
    Objects.requireNonNull(packets, "packets");
    if (packets.size() > MAX_PACKETS_PER_WAVE) {
      throw new IllegalArgumentException("Fan-out batch packet count exceeds max: " + packets.size());
    }
    int payloadBytes = 8;
    for (final ExcludedPacket ep : packets) {
      if (ep == null || ep.rawPlayPacket().length == 0) {
        throw new IllegalArgumentException("Fan-out batch packet must be non-empty");
      }
      payloadBytes += 1 + (ep.excludeViewerUuid() != null ? 16 : 0) + 4 + ep.rawPlayPacket().length;
    }
    if (payloadBytes > MAX_ALLOWED_WAVE_BYTES) {
      throw new IllegalArgumentException("Fan-out batch exceeds max bytes: " + payloadBytes);
    }
    final ByteBuf buf = Unpooled.buffer(payloadBytes);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_FANOUT_BATCH);
    buf.writeInt(groupId);
    buf.writeShort(packets.size());
    for (final ExcludedPacket ep : packets) {
      final UUID excl = ep.excludeViewerUuid();
      if (excl != null) {
        buf.writeByte(1);
        buf.writeLong(excl.getMostSignificantBits());
        buf.writeLong(excl.getLeastSignificantBits());
      } else {
        buf.writeByte(0);
      }
      buf.writeInt(ep.rawPlayPacket().length);
      buf.writeBytes(ep.rawPlayPacket());
    }
    return buf;
  }

  /**
   * Decodes any {@code quicksilver:entity_fanout} frame without mutating {@code buf}'s reader
   * index. Returns {@code null} on malformed, unsupported, or out-of-bounds input ({@code S-004}).
   */
  public static @Nullable Frame decode(final @Nullable ByteBuf buf) {
    if (buf == null || buf.readableBytes() < 6 || buf.readableBytes() > MAX_ALLOWED_WAVE_BYTES) {
      return null;
    }
    final int start = buf.readerIndex();
    try {
      final byte version = buf.readByte();
      if (version != PROTOCOL_VERSION) {
        return null;
      }
      final byte op = buf.readByte();
      switch (op) {
        case OP_CAPABILITY_HELLO -> {
          if (buf.readableBytes() != 5) {
            return null;
          }
          final int maxBytes = buf.readInt();
          final byte flags = buf.readByte();
          if (maxBytes < 4096 || maxBytes > MAX_ALLOWED_WAVE_BYTES) {
            return null;
          }
          return new CapabilityHello(maxBytes, flags);
        }
        case OP_GROUP_UPSERT -> {
          if (buf.readableBytes() < 6) {
            return null;
          }
          final int groupId = buf.readInt();
          final int count = buf.readUnsignedShort();
          if (count > MAX_VIEWERS_PER_GROUP || buf.readableBytes() != count * 16) {
            return null;
          }
          final List<UUID> viewers = new ArrayList<>(count);
          for (int i = 0; i < count; i++) {
            viewers.add(new UUID(buf.readLong(), buf.readLong()));
          }
          return new GroupUpsert(groupId, viewers);
        }
        case OP_GROUP_DELTA -> {
          if (buf.readableBytes() < 8) {
            return null;
          }
          final int groupId = buf.readInt();
          final int addCount = buf.readUnsignedShort();
          if (addCount > MAX_VIEWERS_PER_GROUP || buf.readableBytes() < addCount * 16 + 2) {
            return null;
          }
          final List<UUID> added = new ArrayList<>(addCount);
          for (int i = 0; i < addCount; i++) {
            added.add(new UUID(buf.readLong(), buf.readLong()));
          }
          final int remCount = buf.readUnsignedShort();
          if (remCount > MAX_VIEWERS_PER_GROUP || buf.readableBytes() != remCount * 16) {
            return null;
          }
          final List<UUID> removed = new ArrayList<>(remCount);
          for (int i = 0; i < remCount; i++) {
            removed.add(new UUID(buf.readLong(), buf.readLong()));
          }
          return new GroupDelta(groupId, added, removed);
        }
        case OP_GROUP_REMOVE -> {
          if (buf.readableBytes() != 4) {
            return null;
          }
          return new GroupRemove(buf.readInt());
        }
        case OP_FANOUT_WAVE -> {
          if (buf.readableBytes() < 7) {
            return null;
          }
          final int groupId = buf.readInt();
          final byte hasExclude = buf.readByte();
          if (hasExclude != 0 && hasExclude != 1) {
            return null;
          }
          UUID exclude = null;
          if (hasExclude == 1) {
            if (buf.readableBytes() < 18) {
              return null;
            }
            exclude = new UUID(buf.readLong(), buf.readLong());
          }
          if (buf.readableBytes() < 2) {
            return null;
          }
          final int pktCount = buf.readUnsignedShort();
          if (pktCount == 0 || pktCount > MAX_PACKETS_PER_WAVE) {
            return null;
          }
          final List<byte[]> packets = new ArrayList<>(pktCount);
          for (int i = 0; i < pktCount; i++) {
            if (buf.readableBytes() < 4) {
              return null;
            }
            final int len = buf.readInt();
            if (len <= 0 || len > buf.readableBytes()) {
              return null;
            }
            final byte[] raw = new byte[len];
            buf.readBytes(raw);
            packets.add(raw);
          }
          if (buf.readableBytes() != 0) {
            return null;
          }
          return new FanOutWave(groupId, exclude, packets);
        }
        case OP_FANOUT_BATCH -> {
          if (buf.readableBytes() < 6) {
            return null;
          }
          final int groupId = buf.readInt();
          final int pktCount = buf.readUnsignedShort();
          if (pktCount == 0 || pktCount > MAX_PACKETS_PER_WAVE) {
            return null;
          }
          final List<ExcludedPacket> packets = new ArrayList<>(pktCount);
          for (int i = 0; i < pktCount; i++) {
            if (buf.readableBytes() < 5) {
              return null;
            }
            final byte hasExcl = buf.readByte();
            if (hasExcl != 0 && hasExcl != 1) {
              return null;
            }
            UUID excl = null;
            if (hasExcl == 1) {
              if (buf.readableBytes() < 20) {
                return null;
              }
              excl = new UUID(buf.readLong(), buf.readLong());
            }
            if (buf.readableBytes() < 4) {
              return null;
            }
            final int len = buf.readInt();
            if (len <= 0 || len > buf.readableBytes()) {
              return null;
            }
            final byte[] raw = new byte[len];
            buf.readBytes(raw);
            packets.add(new ExcludedPacket(excl, raw));
          }
          if (buf.readableBytes() != 0) {
            return null;
          }
          return new FanOutBatch(groupId, packets);
        }
        default -> {
          return null;
        }
      }
    } finally {
      buf.readerIndex(start);
    }
  }
}
