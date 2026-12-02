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

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.DatagramChannel;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Dedicated off-event-loop UDP {@link DatagramChannel} listener for GoldLeaf {@code LSHD} v1
 * control-plane datagrams ({@code 0x13} lease sync and {@code 0x14} player handoff,
 * {@code quicksilver-ADR-001}, {@code S-002}, {@code S-004}, {@code S-005}).
 */
public final class QuicksilverLshdListener implements AutoCloseable {

  private static final Logger LOGGER = LogManager.getLogger(QuicksilverLshdListener.class);

  private final DatagramChannel channel;
  private final InetSocketAddress boundAddress;
  private final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler;
  private final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler;
  private final @Nullable Consumer<QuicksilverLshdCodec.ShardHeartbeatLoad> heartbeatHandler;
  private final @Nullable Consumer<QuicksilverLshdCodec.ClusterMembershipSync> membershipHandler;
  private final @Nullable Consumer<QuicksilverLshdCodec.CrowdOffloadSync> crowdOffloadHandler;
  private final String clusterSecret;
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final Thread ioThread;

  private QuicksilverLshdListener(
      final DatagramChannel channel,
      final InetSocketAddress boundAddress,
      final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler,
      final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ShardHeartbeatLoad> heartbeatHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ClusterMembershipSync> membershipHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.CrowdOffloadSync> crowdOffloadHandler,
      final String clusterSecret
  ) {
    this.channel = channel;
    this.boundAddress = boundAddress;
    this.leaseHandler = Objects.requireNonNull(leaseHandler, "leaseHandler");
    this.handoffHandler = Objects.requireNonNull(handoffHandler, "handoffHandler");
    this.heartbeatHandler = heartbeatHandler;
    this.membershipHandler = membershipHandler;
    this.crowdOffloadHandler = crowdOffloadHandler;
    this.clusterSecret = clusterSecret == null ? "" : clusterSecret;
    this.ioThread = new Thread(this::receiveLoop, "quicksilver-lshd-io");
    this.ioThread.setDaemon(true);
    this.ioThread.start();
  }

  /**
   * Opens and binds a UDP {@link DatagramChannel} on {@code (bindHost, bindPort)} and starts the
   * daemon receive loop.
   *
   * @param bindHost       bind host address
   * @param bindPort       bind UDP port ({@code 0} for ephemeral port)
   * @param leaseHandler   callback for decoded {@code 0x13} lease frames
   * @param handoffHandler callback for decoded {@code 0x14} player handoff frames
   * @return started listener
   * @throws IOException if binding fails
   */
  public static QuicksilverLshdListener bind(
      final String bindHost,
      final int bindPort,
      final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler,
      final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler
  ) throws IOException {
    return bind(bindHost, bindPort, leaseHandler, handoffHandler, null, "");
  }

  /**
   * Opens and binds a UDP {@link DatagramChannel} on {@code (bindHost, bindPort)} with optional
   * authenticated {@code 0x1D} shard heartbeat dispatch ({@code goldleaf-ADR-036}).
   *
   * @param bindHost         bind host address
   * @param bindPort         bind UDP port ({@code 0} for ephemeral port)
   * @param leaseHandler     callback for decoded {@code 0x13} lease frames
   * @param handoffHandler   callback for decoded {@code 0x14} player handoff frames
   * @param heartbeatHandler optional callback for authenticated {@code 0x1D} heartbeat frames
   * @param clusterSecret    shared secret authenticating {@code 0x1D} frames
   * @return started listener
   * @throws IOException if binding fails
   */
  public static QuicksilverLshdListener bind(
      final String bindHost,
      final int bindPort,
      final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler,
      final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ShardHeartbeatLoad> heartbeatHandler,
      final String clusterSecret
  ) throws IOException {
    return bind(bindHost, bindPort, leaseHandler, handoffHandler, heartbeatHandler, null,
        clusterSecret);
  }

  /**
   * Opens and binds a UDP {@link DatagramChannel} on {@code (bindHost, bindPort)} with optional
   * authenticated {@code 0x1D} shard heartbeat and {@code 0x1F} cluster membership gossip
   * dispatch ({@code goldleaf-ADR-036}).
   *
   * @param bindHost          bind host address
   * @param bindPort          bind UDP port ({@code 0} for ephemeral port)
   * @param leaseHandler      callback for decoded {@code 0x13} lease frames
   * @param handoffHandler    callback for decoded {@code 0x14} player handoff frames
   * @param heartbeatHandler  optional callback for authenticated {@code 0x1D} heartbeat frames
   * @param membershipHandler optional callback for authenticated {@code 0x1F} membership frames
   * @param clusterSecret     shared secret authenticating {@code 0x1D}/{@code 0x1F} frames
   * @return started listener
   * @throws IOException if binding fails
   */
  public static QuicksilverLshdListener bind(
      final String bindHost,
      final int bindPort,
      final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler,
      final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ShardHeartbeatLoad> heartbeatHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ClusterMembershipSync> membershipHandler,
      final String clusterSecret
  ) throws IOException {
    return bind(bindHost, bindPort, leaseHandler, handoffHandler, heartbeatHandler,
        membershipHandler, null, clusterSecret);
  }

  /**
   * Opens and binds a UDP {@link DatagramChannel} on {@code (bindHost, bindPort)} with optional
   * authenticated {@code 0x1D}, {@code 0x1E}, and {@code 0x1F} dispatch ({@code goldleaf-ADR-036}).
   *
   * @param bindHost            bind host address
   * @param bindPort            bind UDP port ({@code 0} for ephemeral port)
   * @param leaseHandler        callback for decoded {@code 0x13} lease frames
   * @param handoffHandler      callback for decoded {@code 0x14} player handoff frames
   * @param heartbeatHandler    optional callback for authenticated {@code 0x1D} heartbeat frames
   * @param membershipHandler   optional callback for authenticated {@code 0x1F} membership frames
   * @param crowdOffloadHandler optional callback for authenticated {@code 0x1E} offload frames
   * @param clusterSecret       shared secret authenticating {@code 0x1D}/{@code 0x1E}/{@code 0x1F}
   * @return started listener
   * @throws IOException if binding fails
   */
  public static QuicksilverLshdListener bind(
      final String bindHost,
      final int bindPort,
      final Consumer<QuicksilverLshdCodec.LeaseSync> leaseHandler,
      final Consumer<QuicksilverLshdCodec.PlayerHandoff> handoffHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ShardHeartbeatLoad> heartbeatHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.ClusterMembershipSync> membershipHandler,
      final @Nullable Consumer<QuicksilverLshdCodec.CrowdOffloadSync> crowdOffloadHandler,
      final String clusterSecret
  ) throws IOException {
    final DatagramChannel channel = DatagramChannel.open();
    try {
      channel.configureBlocking(true);
      channel.bind(new InetSocketAddress(bindHost, bindPort));
      final InetSocketAddress local = (InetSocketAddress) channel.getLocalAddress();
      return new QuicksilverLshdListener(
          channel, local, leaseHandler, handoffHandler, heartbeatHandler, membershipHandler,
          crowdOffloadHandler, clusterSecret);
    } catch (final IOException ex) {
      try {
        channel.close();
      } catch (final IOException suppressed) {
        ex.addSuppressed(suppressed);
      }
      throw ex;
    }
  }

  /**
   * Sends a raw {@code LSHD} UDP datagram to {@code target} without blocking event loops
   * ({@code S-004}, {@code S-005}).
   *
   * @param target  destination UDP socket address
   * @param payload serialized {@code LSHD} datagram
   * @return {@code true} if sent, {@code false} if closed or I/O failed
   */
  public boolean sendFrame(final InetSocketAddress target, final byte[] payload) {
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(payload, "payload");
    if (this.closed.get() || !this.channel.isOpen()) {
      return false;
    }
    try {
      this.channel.send(ByteBuffer.wrap(payload), target);
      return true;
    } catch (final IOException ex) {
      if (!this.closed.get()) {
        LOGGER.warn("[Quicksilver S-004] Failed to send LSHD datagram to {}: {}",
            target, ex.getMessage());
      }
      return false;
    }
  }

  public InetSocketAddress getBoundAddress() {
    return this.boundAddress;
  }

  public boolean isClosed() {
    return this.closed.get();
  }

  private void receiveLoop() {
    final ByteBuffer buffer = ByteBuffer.allocate(QuicksilverLshdCodec.MAX_UDP_DATAGRAM_BYTES);
    while (!this.closed.get() && this.channel.isOpen()) {
      buffer.clear();
      final SocketAddress remote;
      try {
        remote = this.channel.receive(buffer);
      } catch (final AsynchronousCloseException ex) {
        break;
      } catch (final IOException ex) {
        if (!this.closed.get()) {
          LOGGER.warn("[Quicksilver S-004] UDP receive error on {}: {}",
              this.boundAddress, ex.getMessage(), ex);
        }
        continue;
      }
      if (remote == null) {
        continue;
      }
      buffer.flip();
      final byte[] payload = new byte[buffer.remaining()];
      buffer.get(payload);
      this.dispatchFrame(payload, remote);
    }
  }

  void dispatchFrame(final byte[] payload, final SocketAddress remote) {
    try {
      final byte frameType = QuicksilverLshdCodec.peekFrameType(payload);
      switch (frameType) {
        case QuicksilverLshdCodec.FRAME_LEASE_SYNC ->
            this.leaseHandler.accept(QuicksilverLshdCodec.decodeLeaseSync(payload));
        case QuicksilverLshdCodec.FRAME_PLAYER_HANDOFF ->
            this.handoffHandler.accept(QuicksilverLshdCodec.decodePlayerHandoff(payload));
        case QuicksilverLshdCodec.FRAME_SHARD_HEARTBEAT_LOAD -> {
          if (this.heartbeatHandler != null) {
            this.heartbeatHandler.accept(
                QuicksilverLshdCodec.decodeShardHeartbeatLoad(payload, this.clusterSecret));
          }
        }
        case QuicksilverLshdCodec.FRAME_CROWD_OFFLOAD_SYNC -> {
          if (this.crowdOffloadHandler != null) {
            this.crowdOffloadHandler.accept(
                QuicksilverLshdCodec.decodeCrowdOffloadSync(payload, this.clusterSecret));
          }
        }
        case QuicksilverLshdCodec.FRAME_CLUSTER_MEMBERSHIP_SYNC -> {
          if (this.membershipHandler != null) {
            this.membershipHandler.accept(
                QuicksilverLshdCodec.decodeClusterMembershipSync(payload, this.clusterSecret));
          }
        }
        default -> LOGGER.debug("[Quicksilver] Ignoring non-proxy LSHD frame 0x{} from {}",
            Integer.toHexString(frameType & 0xFF), remote);
      }
    } catch (final IOException ex) {
      LOGGER.warn("[Quicksilver S-004] Rejected malformed LSHD datagram from {}: {}",
          remote, ex.getMessage());
    }
  }

  @Override
  public void close() {
    if (!this.closed.compareAndSet(false, true)) {
      return;
    }
    try {
      this.channel.close();
    } catch (final IOException ex) {
      LOGGER.warn("[Quicksilver S-002] Error closing LSHD UDP channel {}", this.boundAddress, ex);
    }
    this.ioThread.interrupt();
  }
}
