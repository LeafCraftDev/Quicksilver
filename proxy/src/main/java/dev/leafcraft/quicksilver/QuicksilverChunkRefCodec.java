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
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Binary wire codec for the {@code quicksilver:chunk_ref} shard-to-proxy chunk-digest referencing
 * channel ({@code quicksilver-ADR-001}, {@code S-004}).
 *
 * <p>All messages travel in strict FIFO order on the existing backend-to-proxy TCP connection via
 * Minecraft plugin messages and are intercepted by Quicksilver before reaching the client.</p>
 */
public final class QuicksilverChunkRefCodec {

  public static final String CHANNEL = "quicksilver:chunk_ref";
  public static final byte PROTOCOL_VERSION = 0x01;

  /** Proxy -> Shard: advertises that Quicksilver's chunk fan-out store is active. */
  public static final byte OP_CAPABILITY_HELLO = 0x01;
  /** Shard -> Proxy: tags the immediately following {@code ClientboundLevelChunkWithLightPacket}. */
  public static final byte OP_CHUNK_TAG = 0x02;
  /** Shard -> Proxy: references a chunk already stored in {@link QuicksilverChunkFanOutStore}. */
  public static final byte OP_CHUNK_REF = 0x03;
  /** Proxy -> Shard: notifies that an {@link #OP_CHUNK_REF} missed and requests a full resend. */
  public static final byte OP_CHUNK_MISS = 0x04;

  public static final int MAX_WORLD_ID_BYTES = 128;
  private static final int MIN_CHUNK_FRAME_BYTES = 1 + 1 + 4 + 4 + 8 + 2 + 1;

  private QuicksilverChunkRefCodec() {
  }

  /**
   * Decoded chunk tag, digest reference, or miss notification frame.
   */
  public record ChunkRefFrame(
      byte opcode,
      int chunkX,
      int chunkZ,
      long contentHash,
      String worldId
  ) {
    public ChunkRefFrame {
      Objects.requireNonNull(worldId, "worldId");
    }
  }

  /**
   * Encodes a 2-byte {@link #OP_CAPABILITY_HELLO} buffer for {@code Proxy -> Shard}.
   *
   * @return newly allocated {@link ByteBuf}
   */
  public static ByteBuf encodeCapabilityHello() {
    final ByteBuf buf = Unpooled.buffer(2);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(OP_CAPABILITY_HELLO);
    return buf;
  }

  /**
   * Encodes a chunk tag, digest reference, or miss frame.
   *
   * @param opcode      {@link #OP_CHUNK_TAG}, {@link #OP_CHUNK_REF}, or {@link #OP_CHUNK_MISS}
   * @param chunkX      chunk X coordinate
   * @param chunkZ      chunk Z coordinate
   * @param contentHash 64-bit chunk content digest
   * @param worldId     world/dimension identifier (non-blank, {@code <= 128} UTF-8 bytes)
   * @return newly allocated {@link ByteBuf}
   */
  public static ByteBuf encodeChunkFrame(
      final byte opcode,
      final int chunkX,
      final int chunkZ,
      final long contentHash,
      final String worldId
  ) {
    if (opcode != OP_CHUNK_TAG && opcode != OP_CHUNK_REF && opcode != OP_CHUNK_MISS) {
      throw new IllegalArgumentException("Unsupported chunk_ref opcode: " + opcode);
    }
    Objects.requireNonNull(worldId, "worldId");
    final byte[] worldBytes = worldId.getBytes(StandardCharsets.UTF_8);
    if (worldBytes.length == 0 || worldBytes.length > MAX_WORLD_ID_BYTES) {
      throw new IllegalArgumentException(
          "chunk_ref worldId UTF-8 length out of range [1, " + MAX_WORLD_ID_BYTES + "]: "
              + worldBytes.length
      );
    }
    final ByteBuf buf = Unpooled.buffer(20 + worldBytes.length);
    buf.writeByte(PROTOCOL_VERSION);
    buf.writeByte(opcode);
    buf.writeInt(chunkX);
    buf.writeInt(chunkZ);
    buf.writeLong(contentHash);
    buf.writeShort(worldBytes.length);
    buf.writeBytes(worldBytes);
    return buf;
  }

  /**
   * Decodes a chunk tag, digest reference, or miss frame without mutating {@code buf}'s reader
   * index. Returns {@code null} on malformed, unsupported, or out-of-bounds payloads ({@code S-004}).
   *
   * @param buf incoming plugin message payload
   * @return decoded frame, or {@code null} if invalid
   */
  public static @Nullable ChunkRefFrame decodeChunkFrame(final ByteBuf buf) {
    if (buf == null || buf.readableBytes() < MIN_CHUNK_FRAME_BYTES) {
      return null;
    }
    final int start = buf.readerIndex();
    try {
      final byte version = buf.readByte();
      if (version != PROTOCOL_VERSION) {
        return null;
      }
      final byte opcode = buf.readByte();
      if (opcode != OP_CHUNK_TAG && opcode != OP_CHUNK_REF && opcode != OP_CHUNK_MISS) {
        return null;
      }
      final int chunkX = buf.readInt();
      final int chunkZ = buf.readInt();
      final long contentHash = buf.readLong();
      final int worldLen = buf.readUnsignedShort();
      if (worldLen <= 0 || worldLen > MAX_WORLD_ID_BYTES || buf.readableBytes() != worldLen) {
        return null;
      }
      final byte[] worldBytes = new byte[worldLen];
      buf.readBytes(worldBytes);
      final String worldId = new String(worldBytes, StandardCharsets.UTF_8);
      if (worldId.isBlank()) {
        return null;
      }
      return new ChunkRefFrame(opcode, chunkX, chunkZ, contentHash, worldId);
    } finally {
      buf.readerIndex(start);
    }
  }
}
