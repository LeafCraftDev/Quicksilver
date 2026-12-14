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

import com.velocitypowered.proxy.connection.MinecraftConnection;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Proxy-side viewer-group registry and Netty EventLoop entity broadcast fan-out router for
 * {@code quicksilver:entity_fanout} ({@code quicksilver-ADR-001}, {@code goldleaf-ADR-036}).
 *
 * <p>Receives single-copy {@code O(N)} {@link QuicksilverEntityFanOutCodec.FanOutWave} frames from
 * {@code GoldLeaf} shards and fans them out to each target client's Netty {@code EventLoop} using
 * unshared ({@code refCnt == 1}) buffers so per-channel compression and AES-CFB8 encryption run
 * safely without aliasing ({@code S-001}, {@code S-002}). Immediately removes viewers on disconnect
 * or shard switch ({@code S-002}).</p>
 */
public final class QuicksilverEntityFanOutRouter implements AutoCloseable {

  private static final Logger LOGGER = LogManager.getLogger(QuicksilverEntityFanOutRouter.class);

  /** Abstraction over a connected client's Netty write path for clean production and test use. */
  public interface ViewerSink {
    boolean isActive();

    void deliverRawPlayWave(List<byte[]> rawPlayPackets);

    default void deliverBatchForViewer(
        final UUID viewerId,
        final List<QuicksilverEntityFanOutCodec.ExcludedPacket> packets
    ) {
      final java.util.ArrayList<byte[]> filtered = new java.util.ArrayList<>(packets.size());
      for (int i = 0, n = packets.size(); i < n; i++) {
        final QuicksilverEntityFanOutCodec.ExcludedPacket ep = packets.get(i);
        if (ep.excludeViewerUuid() == null || !viewerId.equals(ep.excludeViewerUuid())) {
          filtered.add(ep.rawPlayPacket());
        }
      }
      if (!filtered.isEmpty()) {
        this.deliverRawPlayWave(filtered);
      }
    }
  }

  private static final class ShardRegistry {
    final ConcurrentHashMap<UUID, ViewerSink> viewers = new ConcurrentHashMap<>();
    final ConcurrentHashMap<Integer, Set<UUID>> groups = new ConcurrentHashMap<>();
  }

  private final ConcurrentHashMap<String, ShardRegistry> shards = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<UUID, String> playerToShard = new ConcurrentHashMap<>();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private final LongAdder wavesReceived = new LongAdder();
  private final LongAdder packetsDelivered = new LongAdder();
  private final LongAdder bytesReceivedFromShards = new LongAdder();
  private final LongAdder bytesFannedOutToClients = new LongAdder();
  private final LongAdder malformedFrames = new LongAdder();

  /** Wraps a live {@link MinecraftConnection} as a thread-safe {@link ViewerSink}. */
  public static ViewerSink sinkForConnection(final MinecraftConnection mcConn) {
    Objects.requireNonNull(mcConn, "mcConn");
    return new ViewerSink() {
      @Override
      public boolean isActive() {
        return !mcConn.isClosed() && mcConn.getChannel().isActive();
      }

      @Override
      public void deliverRawPlayWave(final List<byte[]> rawPlayPackets) {
        if (mcConn.isClosed() || !mcConn.getChannel().isActive() || rawPlayPackets.isEmpty()) {
          return;
        }
        final Runnable task = () -> {
          if (mcConn.isClosed() || !mcConn.getChannel().isActive()) {
            return;
          }
          final ByteBufAllocator alloc = mcConn.getChannel().alloc();
          boolean wroteAny = false;
          for (int i = 0, n = rawPlayPackets.size(); i < n; i++) {
            final byte[] raw = rawPlayPackets.get(i);
            final ByteBuf buf = alloc.buffer(raw.length);
            boolean handedOff = false;
            try {
              buf.writeBytes(raw);
              mcConn.delayedWrite(buf);
              handedOff = true;
              wroteAny = true;
            } catch (final Throwable t) {
              if (t instanceof Error err) {
                throw err;
              }
              LOGGER.warn("[Quicksilver-EntityFanOut S-004] Failed writing fan-out packet to client", t);
              break;
            } finally {
              if (!handedOff) {
                ReferenceCountUtil.safeRelease(buf);
              }
            }
          }
          if (wroteAny && !mcConn.isClosed()) {
            mcConn.flush();
          }
        };
        if (mcConn.eventLoop().inEventLoop()) {
          task.run();
        } else {
          mcConn.eventLoop().execute(task);
        }
      }

      @Override
      public void deliverBatchForViewer(
          final UUID viewerId,
          final List<QuicksilverEntityFanOutCodec.ExcludedPacket> packets
      ) {
        if (mcConn.isClosed() || !mcConn.getChannel().isActive() || packets.isEmpty()) {
          return;
        }
        final Runnable task = () -> {
          if (mcConn.isClosed() || !mcConn.getChannel().isActive()) {
            return;
          }
          final ByteBufAllocator alloc = mcConn.getChannel().alloc();
          boolean wroteAny = false;
          for (int i = 0, n = packets.size(); i < n; i++) {
            final QuicksilverEntityFanOutCodec.ExcludedPacket ep = packets.get(i);
            if (ep.excludeViewerUuid() != null && viewerId.equals(ep.excludeViewerUuid())) {
              continue;
            }
            final byte[] raw = ep.rawPlayPacket();
            final ByteBuf buf = alloc.buffer(raw.length);
            boolean handedOff = false;
            try {
              buf.writeBytes(raw);
              mcConn.delayedWrite(buf);
              handedOff = true;
              wroteAny = true;
            } catch (final Throwable t) {
              if (t instanceof Error err) {
                throw err;
              }
              LOGGER.warn("[Quicksilver-EntityFanOut S-004] Failed writing fan-out batch packet to client", t);
              break;
            } finally {
              if (!handedOff) {
                ReferenceCountUtil.safeRelease(buf);
              }
            }
          }
          if (wroteAny && !mcConn.isClosed()) {
            mcConn.flush();
          }
        };
        if (mcConn.eventLoop().inEventLoop()) {
          task.run();
        } else {
          mcConn.eventLoop().execute(task);
        }
      }
    };
  }

  /**
   * Registers a connected player under {@code shardId}, automatically cleaning up any prior shard
   * registration on shard handoff ({@code S-002}).
   */
  public void registerViewer(final String shardId, final UUID playerId, final ViewerSink sink) {
    Objects.requireNonNull(shardId, "shardId");
    Objects.requireNonNull(playerId, "playerId");
    Objects.requireNonNull(sink, "sink");
    if (this.closed.get()) {
      return;
    }
    final String prevShard = this.playerToShard.put(playerId, shardId);
    if (prevShard != null && !prevShard.equals(shardId)) {
      this.removeFromShard(prevShard, playerId);
    }
    final ShardRegistry reg = this.shards.computeIfAbsent(shardId, ignored -> new ShardRegistry());
    reg.viewers.put(playerId, sink);
  }

  /** Convenience overload registering a live {@link MinecraftConnection}. */
  public void registerConnection(
      final String shardId,
      final UUID playerId,
      final MinecraftConnection mcConn
  ) {
    this.registerViewer(shardId, playerId, sinkForConnection(mcConn));
  }

  /** Immediately removes {@code playerId} from all shard viewer maps and groups ({@code S-002}). */
  public void unregisterViewer(final UUID playerId) {
    if (playerId == null) {
      return;
    }
    final String shardId = this.playerToShard.remove(playerId);
    if (shardId != null) {
      this.removeFromShard(shardId, playerId);
    }
  }

  /** Unregisters {@code playerId} only if currently mapped to {@code expectedShardId}. */
  public void unregisterViewerFromShard(final String expectedShardId, final UUID playerId) {
    if (expectedShardId == null || playerId == null) {
      return;
    }
    if (this.playerToShard.remove(playerId, expectedShardId)) {
      this.removeFromShard(expectedShardId, playerId);
    }
  }

  private void removeFromShard(final String shardId, final UUID playerId) {
    final ShardRegistry reg = this.shards.get(shardId);
    if (reg == null) {
      return;
    }
    reg.viewers.remove(playerId);
    for (final Set<UUID> members : reg.groups.values()) {
      members.remove(playerId);
    }
  }

  /**
   * Decodes and executes a backend {@code quicksilver:entity_fanout} plugin message frame.
   *
   * @return {@code true} if the frame was valid and processed, {@code false} if malformed ({@code S-004})
   */
  public boolean handleBackendFrame(final String shardId, final ByteBuf payload) {
    if (this.closed.get() || shardId == null || payload == null) {
      return false;
    }
    final int inboundBytes = payload.readableBytes();
    final QuicksilverEntityFanOutCodec.Frame frame = QuicksilverEntityFanOutCodec.decode(payload);
    if (frame == null) {
      this.malformedFrames.increment();
      LOGGER.warn("[Quicksilver-EntityFanOut S-004] Ignoring malformed entity_fanout frame from {}", shardId);
      return false;
    }
    this.bytesReceivedFromShards.add(inboundBytes);
    final ShardRegistry reg = this.shards.computeIfAbsent(shardId, ignored -> new ShardRegistry());

    if (frame instanceof QuicksilverEntityFanOutCodec.GroupUpsert upsert) {
      if (upsert.viewers().isEmpty()) {
        reg.groups.remove(upsert.groupId());
      } else {
        final Set<UUID> set = ConcurrentHashMap.newKeySet(upsert.viewers().size());
        set.addAll(upsert.viewers());
        reg.groups.put(upsert.groupId(), set);
      }
      return true;
    }

    if (frame instanceof QuicksilverEntityFanOutCodec.GroupDelta delta) {
      final Set<UUID> members = reg.groups.computeIfAbsent(
          delta.groupId(), ignored -> ConcurrentHashMap.newKeySet());
      members.addAll(delta.added());
      members.removeAll(delta.removed());
      if (members.isEmpty()) {
        reg.groups.remove(delta.groupId(), members);
      }
      return true;
    }

    if (frame instanceof QuicksilverEntityFanOutCodec.GroupRemove remove) {
      reg.groups.remove(remove.groupId());
      return true;
    }

    if (frame instanceof QuicksilverEntityFanOutCodec.FanOutWave wave) {
      this.wavesReceived.increment();
      final Set<UUID> members = reg.groups.get(wave.groupId());
      if (members == null || members.isEmpty()) {
        return true;
      }
      final List<byte[]> packets = wave.rawPlayPackets();
      long wavePacketBytes = 0L;
      for (int i = 0, n = packets.size(); i < n; i++) {
        wavePacketBytes += packets.get(i).length;
      }
      final @Nullable UUID exclude = wave.excludeViewerUuid();
      int deliveredViewers = 0;
      for (final UUID viewerId : members) {
        if (exclude != null && exclude.equals(viewerId)) {
          continue;
        }
        final ViewerSink sink = reg.viewers.get(viewerId);
        if (sink == null || !sink.isActive()) {
          continue;
        }
        sink.deliverRawPlayWave(packets);
        deliveredViewers++;
      }
      if (deliveredViewers > 0) {
        this.packetsDelivered.add((long) deliveredViewers * packets.size());
        this.bytesFannedOutToClients.add((long) deliveredViewers * wavePacketBytes);
      }
      return true;
    }

    if (frame instanceof QuicksilverEntityFanOutCodec.FanOutBatch batch) {
      this.wavesReceived.increment();
      final Set<UUID> members = reg.groups.get(batch.groupId());
      if (members == null || members.isEmpty()) {
        return true;
      }
      final List<QuicksilverEntityFanOutCodec.ExcludedPacket> packets = batch.packets();
      long batchBytes = 0L;
      for (int i = 0, n = packets.size(); i < n; i++) {
        batchBytes += packets.get(i).rawPlayPacket().length;
      }
      int deliveredViewers = 0;
      for (final UUID viewerId : members) {
        final ViewerSink sink = reg.viewers.get(viewerId);
        if (sink == null || !sink.isActive()) {
          continue;
        }
        sink.deliverBatchForViewer(viewerId, packets);
        deliveredViewers++;
      }
      if (deliveredViewers > 0) {
        this.packetsDelivered.add((long) deliveredViewers * packets.size());
        this.bytesFannedOutToClients.add((long) deliveredViewers * batchBytes);
      }
      return true;
    }

    return false;
  }

  public int activeViewerCount() {
    return this.playerToShard.size();
  }

  public int activeGroupCount(final String shardId) {
    final ShardRegistry reg = this.shards.get(shardId);
    return reg == null ? 0 : reg.groups.size();
  }

  public long wavesReceived() {
    return this.wavesReceived.sum();
  }

  public long packetsDelivered() {
    return this.packetsDelivered.sum();
  }

  public long bytesReceivedFromShards() {
    return this.bytesReceivedFromShards.sum();
  }

  public long bytesFannedOutToClients() {
    return this.bytesFannedOutToClients.sum();
  }

  public long malformedFrames() {
    return this.malformedFrames.sum();
  }

  @Override
  public void close() {
    if (this.closed.compareAndSet(false, true)) {
      this.playerToShard.clear();
      for (final ShardRegistry reg : this.shards.values()) {
        reg.viewers.clear();
        reg.groups.clear();
      }
      this.shards.clear();
    }
  }
}
