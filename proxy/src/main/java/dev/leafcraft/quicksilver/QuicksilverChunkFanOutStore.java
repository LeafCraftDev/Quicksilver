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
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.zip.CRC32C;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Deterministic viewer-reference-counted shared compressed chunk store for Quicksilver
 * ({@code quicksilver-ADR-001}, {@code S-002}, {@code S-005}).
 *
 * <p>Intentionally avoids any size-bounded LRU cache so memory never thrashes or requires tuning.
 * Each unique compressed chunk payload is retained once in {@link #sharedChunks} strictly while
 * {@code viewerCount > 0}, and its pooled Netty {@link ByteBuf} is released immediately when the
 * last viewer forgets the chunk, switches dimension, or disconnects.</p>
 */
public final class QuicksilverChunkFanOutStore implements AutoCloseable {

  /**
   * Coordinates of a chunk slot held by a player.
   */
  public record ChunkCoord(String worldId, int chunkX, int chunkZ) {
    public ChunkCoord {
      Objects.requireNonNull(worldId, "worldId");
    }
  }

  /**
   * Content-addressed key for a shared compressed chunk payload.
   */
  public record ChunkContentKey(String worldId, int chunkX, int chunkZ, long contentHash) {
    public ChunkContentKey {
      Objects.requireNonNull(worldId, "worldId");
    }

    public ChunkCoord coord() {
      return new ChunkCoord(this.worldId, this.chunkX, this.chunkZ);
    }
  }

  /**
   * Outcome of {@link #acquireOrReuse(UUID, ChunkContentKey, ByteBuf)}.
   *
   * @param alreadyHeldByPlayer {@code true} if the player already holds this exact chunk hash
   *                            (caller should skip resending to the client for view-stitching)
   * @param sharedSlice         retained slice of the single shared {@link ByteBuf} to write to the
   *                            client when {@code !alreadyHeldByPlayer}, or {@code null} if skipped
   *                            or on a digest-only miss
   */
  public record AcquireResult(boolean alreadyHeldByPlayer, @Nullable ByteBuf sharedSlice) {
  }

  private static final class SharedChunkEntry {
    final ByteBuf sharedPayload;
    int viewerCount;

    SharedChunkEntry(final ByteBuf sharedPayload) {
      this.sharedPayload = sharedPayload;
      this.viewerCount = 1;
    }
  }

  private final ConcurrentHashMap<ChunkContentKey, SharedChunkEntry> sharedChunks =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<UUID, ConcurrentHashMap<ChunkCoord, ChunkContentKey>>
      playerHeldChunks = new ConcurrentHashMap<>();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private final LongAdder fanOutDedupHits = new LongAdder();
  private final LongAdder viewStitchSkips = new LongAdder();
  private final LongAdder digestRefHits = new LongAdder();
  private final LongAdder digestRefMisses = new LongAdder();
  private final LongAdder totalAcquires = new LongAdder();
  private final LongAdder totalReleases = new LongAdder();

  /**
   * Computes a deterministic, non-mutating 64-bit content hash over {@code buf}'s readable bytes
   * using hardware-accelerated {@link CRC32C} mixed with payload length and edge words.
   *
   * @param buf Netty buffer whose readable bytes are hashed without altering reader/writer indices
   * @return 64-bit content hash
   */
  public static long computeBufHash64(final ByteBuf buf) {
    Objects.requireNonNull(buf, "buf");
    final int len = buf.readableBytes();
    final CRC32C crc = new CRC32C();
    if (len > 0) {
      final int nioCount = buf.nioBufferCount();
      if (nioCount == 1) {
        crc.update(buf.nioBuffer());
      } else if (nioCount > 1) {
        for (final ByteBuffer nio : buf.nioBuffers()) {
          crc.update(nio);
        }
      } else {
        final byte[] copy = new byte[len];
        buf.getBytes(buf.readerIndex(), copy);
        crc.update(copy);
      }
    }
    final long crcVal = crc.getValue();
    final int start = buf.readerIndex();
    final long head = len >= 8 ? buf.getLong(start) : (len >= 4 ? buf.getInt(start) : len);
    final long tail = len >= 8 ? buf.getLong(start + len - 8) : crcVal;
    long h = (crcVal << 32) ^ (len * 0x9e3779b97f4a7c15L) ^ head ^ Long.rotateLeft(tail, 27);
    h ^= (h >>> 33);
    h *= 0xff51afd7ed558ccdL;
    h ^= (h >>> 33);
    h *= 0xc4ceb9fe1a85ec53L;
    h ^= (h >>> 33);
    return h;
  }

  /**
   * Acquires or reuses a viewer-reference-counted shared chunk payload for {@code playerId}.
   *
   * <p>When {@code playerId} already holds the exact {@code key}, returns
   * {@code AcquireResult(true, null)} so the caller can skip resending the chunk (view-stitching).
   * Otherwise retains a single shared {@link ByteBuf} across all concurrent viewers and returns a
   * retained slice for the caller to write to the client channel.</p>
   *
   * @param playerId        viewer player UUID
   * @param key             content-addressed chunk key
   * @param incomingPayload full chunk packet payload (retained by the store only if not yet present),
   *                        or {@code null} for a digest-reference lookup
   * @return acquire result; {@code sharedSlice} is owned by the caller when non-null
   */
  public AcquireResult acquireOrReuse(
      final UUID playerId,
      final ChunkContentKey key,
      final @Nullable ByteBuf incomingPayload
  ) {
    Objects.requireNonNull(playerId, "playerId");
    Objects.requireNonNull(key, "key");
    if (this.closed.get()) {
      return new AcquireResult(false, incomingPayload != null ? incomingPayload.retainedSlice() : null);
    }

    final ConcurrentHashMap<ChunkCoord, ChunkContentKey> heldMap =
        this.playerHeldChunks.computeIfAbsent(playerId, ignored -> new ConcurrentHashMap<>());
    final ChunkCoord coord = key.coord();
    final ChunkContentKey existingForPlayer = heldMap.get(coord);
    if (key.equals(existingForPlayer)) {
      this.viewStitchSkips.increment();
      if (incomingPayload == null) {
        this.digestRefHits.increment();
      }
      return new AcquireResult(true, null);
    }

    final ByteBuf[] sliceOut = new ByteBuf[1];
    final boolean[] hitExisting = new boolean[1];
    this.sharedChunks.compute(key, (ignored, entry) -> {
      if (entry != null) {
        entry.viewerCount++;
        hitExisting[0] = true;
        sliceOut[0] = entry.sharedPayload.retainedSlice();
        return entry;
      }
      if (incomingPayload == null) {
        return null;
      }
      final ByteBuf stored = incomingPayload.retainedSlice();
      final SharedChunkEntry created = new SharedChunkEntry(stored);
      sliceOut[0] = stored.retainedSlice();
      return created;
    });

    if (sliceOut[0] == null) {
      if (incomingPayload == null) {
        this.digestRefMisses.increment();
      }
      return new AcquireResult(false, null);
    }

    final ChunkContentKey replaced = heldMap.put(coord, key);
    if (replaced != null && !replaced.equals(key)) {
      decrementAndReleaseIfZero(replaced);
    }
    this.totalAcquires.increment();
    if (hitExisting[0]) {
      this.fanOutDedupHits.increment();
      if (incomingPayload == null) {
        this.digestRefHits.increment();
      }
    }
    return new AcquireResult(false, sliceOut[0]);
  }

  /**
   * Returns {@code true} if {@code playerId} currently holds the exact {@code key}.
   *
   * @param playerId player UUID
   * @param key      chunk content key
   * @return {@code true} if already held by the player
   */
  public boolean hasPlayerChunk(final UUID playerId, final ChunkContentKey key) {
    Objects.requireNonNull(playerId, "playerId");
    Objects.requireNonNull(key, "key");
    final ConcurrentHashMap<ChunkCoord, ChunkContentKey> heldMap = this.playerHeldChunks.get(playerId);
    return heldMap != null && key.equals(heldMap.get(key.coord()));
  }

  /**
   * Idempotently releases the chunk slot {@code (worldId, chunkX, chunkZ)} for {@code playerId},
   * immediately freeing the shared {@link ByteBuf} if no viewers remain ({@code S-002}).
   *
   * @param playerId player UUID
   * @param worldId  world/dimension identifier
   * @param chunkX   chunk X coordinate
   * @param chunkZ   chunk Z coordinate
   * @return {@code true} if the player held a chunk at that coordinate and it was released
   */
  public boolean release(
      final UUID playerId,
      final String worldId,
      final int chunkX,
      final int chunkZ
  ) {
    Objects.requireNonNull(playerId, "playerId");
    Objects.requireNonNull(worldId, "worldId");
    final ConcurrentHashMap<ChunkCoord, ChunkContentKey> heldMap = this.playerHeldChunks.get(playerId);
    if (heldMap == null) {
      return false;
    }
    final ChunkContentKey removedKey = heldMap.remove(new ChunkCoord(worldId, chunkX, chunkZ));
    if (removedKey == null) {
      return false;
    }
    if (heldMap.isEmpty()) {
      this.playerHeldChunks.remove(playerId, heldMap);
    }
    decrementAndReleaseIfZero(removedKey);
    return true;
  }

  /**
   * Idempotently releases every chunk held by {@code playerId} (invoked on disconnect, dimension
   * change, or full config switch per {@code S-002}).
   *
   * @param playerId player UUID
   * @return number of chunk references released for this player
   */
  public int releaseAllForPlayer(final UUID playerId) {
    Objects.requireNonNull(playerId, "playerId");
    final ConcurrentHashMap<ChunkCoord, ChunkContentKey> heldMap =
        this.playerHeldChunks.remove(playerId);
    if (heldMap == null || heldMap.isEmpty()) {
      return 0;
    }
    int count = 0;
    for (final ChunkContentKey key : heldMap.values()) {
      decrementAndReleaseIfZero(key);
      count++;
    }
    heldMap.clear();
    return count;
  }

  private void decrementAndReleaseIfZero(final ChunkContentKey key) {
    this.sharedChunks.computeIfPresent(key, (ignored, entry) -> {
      entry.viewerCount--;
      this.totalReleases.increment();
      if (entry.viewerCount <= 0) {
        entry.sharedPayload.release();
        return null;
      }
      return entry;
    });
  }

  public int activeSharedChunkCount() {
    return this.sharedChunks.size();
  }

  public int activePlayerCount() {
    return this.playerHeldChunks.size();
  }

  public long fanOutDedupHits() {
    return this.fanOutDedupHits.sum();
  }

  public long viewStitchSkips() {
    return this.viewStitchSkips.sum();
  }

  public long digestRefHits() {
    return this.digestRefHits.sum();
  }

  public long digestRefMisses() {
    return this.digestRefMisses.sum();
  }

  public long totalAcquires() {
    return this.totalAcquires.sum();
  }

  public long totalReleases() {
    return this.totalReleases.sum();
  }

  @Override
  public void close() {
    if (!this.closed.compareAndSet(false, true)) {
      return;
    }
    for (final UUID playerId : this.playerHeldChunks.keySet()) {
      releaseAllForPlayer(playerId);
    }
    for (final Map.Entry<ChunkContentKey, SharedChunkEntry> entry : this.sharedChunks.entrySet()) {
      this.sharedChunks.computeIfPresent(entry.getKey(), (k, v) -> {
        v.sharedPayload.release();
        return null;
      });
    }
  }
}
