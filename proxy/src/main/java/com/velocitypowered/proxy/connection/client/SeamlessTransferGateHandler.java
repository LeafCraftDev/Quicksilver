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

package com.velocitypowered.proxy.connection.client;

import com.velocitypowered.proxy.protocol.packet.ClientSettingsPacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.PingIdentifyPacket;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.ScheduledFuture;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Zero-trust Netty inbound packet gate installed on a client pipeline during a Quicksilver
 * seamless in-play backend pipe swap ({@code quicksilver-ADR-001}, {@code rtp-proxy-ADR-021 §4}).
 *
 * <p>While in {@link GateState#SWAPPING_PIPES}, this handler forwards only liveness/settings
 * packets ({@link KeepAlivePacket}, {@link PingIdentifyPacket}, {@link ClientSettingsPacket}) and
 * drops + releases all other {@code PLAY}-state inbound packets (movement, interact, container
 * mutations) so neither shard observes duplicate actions. A Netty event-loop timeout watchdog
 * guarantees the channel is never deadlocked if the target backend hangs or fails.</p>
 */
public final class SeamlessTransferGateHandler extends ChannelInboundHandlerAdapter {

  /**
   * Lifecycle state of the seamless transfer gate.
   */
  public enum GateState {
    NORMAL,
    SWAPPING_PIPES
  }

  private final AtomicReference<GateState> state = new AtomicReference<>(GateState.NORMAL);
  private final AtomicLong droppedPackets = new AtomicLong();
  private final AtomicLong passedPackets = new AtomicLong();
  private volatile @Nullable ScheduledFuture<?> timeoutFuture;
  private volatile @Nullable Channel attachedChannel;

  /**
   * Transitions the gate into {@link GateState#SWAPPING_PIPES} and schedules an event-loop
   * watchdog that automatically restores {@link GateState#NORMAL}, removes this handler from the
   * pipeline, and invokes {@code onTimeout} if the swap does not finish within {@code timeoutMs}.
   *
   * @param channel   the client Netty channel
   * @param timeoutMs strict positive timeout in milliseconds
   * @param onTimeout callback invoked on the channel event loop if the timeout expires
   * @return {@code true} if the gate transitioned from {@code NORMAL} to {@code SWAPPING_PIPES}
   */
  public boolean enterSwappingPipes(
      final Channel channel,
      final long timeoutMs,
      final Runnable onTimeout
  ) {
    Objects.requireNonNull(channel, "channel");
    Objects.requireNonNull(onTimeout, "onTimeout");
    if (timeoutMs <= 0L) {
      throw new IllegalArgumentException("timeoutMs must be > 0, got " + timeoutMs);
    }
    if (!this.state.compareAndSet(GateState.NORMAL, GateState.SWAPPING_PIPES)) {
      return false;
    }
    this.attachedChannel = channel;
    this.timeoutFuture = channel.eventLoop().schedule(() -> {
      if (this.state.compareAndSet(GateState.SWAPPING_PIPES, GateState.NORMAL)) {
        this.timeoutFuture = null;
        this.removeFromPipelineIfPresent(channel);
        onTimeout.run();
      }
    }, timeoutMs, TimeUnit.MILLISECONDS);
    return true;
  }

  /**
   * Atomically exits {@link GateState#SWAPPING_PIPES}, cancels the watchdog timer, and removes
   * this handler from the channel pipeline if still attached.
   */
  public void exitSwappingPipes() {
    this.state.set(GateState.NORMAL);
    this.cancelTimeout();
    final Channel channel = this.attachedChannel;
    if (channel != null) {
      this.removeFromPipelineIfPresent(channel);
    }
  }

  public GateState getState() {
    return this.state.get();
  }

  public long getDroppedPackets() {
    return this.droppedPackets.get();
  }

  public long getPassedPackets() {
    return this.passedPackets.get();
  }

  @Override
  public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
    if (this.state.get() != GateState.SWAPPING_PIPES || isAllowedDuringSwap(msg)) {
      this.passedPackets.incrementAndGet();
      ctx.fireChannelRead(msg);
      return;
    }
    this.droppedPackets.incrementAndGet();
    ReferenceCountUtil.release(msg);
  }

  @Override
  public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
    this.state.set(GateState.NORMAL);
    this.cancelTimeout();
    super.channelInactive(ctx);
  }

  @Override
  public void handlerRemoved(final ChannelHandlerContext ctx) throws Exception {
    this.state.set(GateState.NORMAL);
    this.cancelTimeout();
    super.handlerRemoved(ctx);
  }

  private static boolean isAllowedDuringSwap(final Object msg) {
    return msg instanceof KeepAlivePacket
        || msg instanceof PingIdentifyPacket
        || msg instanceof ClientSettingsPacket;
  }

  private void cancelTimeout() {
    final ScheduledFuture<?> future = this.timeoutFuture;
    this.timeoutFuture = null;
    if (future != null) {
      future.cancel(false);
    }
  }

  private void removeFromPipelineIfPresent(final Channel channel) {
    if (channel.pipeline().context(this) != null) {
      channel.pipeline().remove(this);
    }
  }
}
