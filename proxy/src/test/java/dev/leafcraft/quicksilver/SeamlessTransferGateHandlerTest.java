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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.velocitypowered.proxy.connection.client.SeamlessTransferGateHandler;
import com.velocitypowered.proxy.connection.client.SeamlessTransferGateHandler.GateState;
import com.velocitypowered.proxy.protocol.packet.ClientSettingsPacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.PingIdentifyPacket;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class SeamlessTransferGateHandlerTest {

  @Test
  void dropsAndReleasesGameplayBuffersWhileForwardingKeepAliveAndSettings() {
    final SeamlessTransferGateHandler gate = new SeamlessTransferGateHandler();
    final EmbeddedChannel channel = new EmbeddedChannel(gate);
    try {
      assertTrue(gate.enterSwappingPipes(channel, 5_000L, () -> { }));
      assertEquals(GateState.SWAPPING_PIPES, gate.getState());

      final KeepAlivePacket keepAlive = new KeepAlivePacket();
      keepAlive.setRandomId(42L);
      assertTrue(channel.writeInbound(keepAlive));
      assertSame(keepAlive, channel.readInbound());

      final PingIdentifyPacket ping = new PingIdentifyPacket();
      assertTrue(channel.writeInbound(ping));
      assertSame(ping, channel.readInbound());

      final ClientSettingsPacket settings = new ClientSettingsPacket();
      assertTrue(channel.writeInbound(settings));
      assertSame(settings, channel.readInbound());

      // Raw movement/interact/container ByteBuf must be dropped AND released (zero leak).
      final ByteBuf gameplayPacket = Unpooled.buffer(16).writeInt(12345);
      channel.writeInbound(gameplayPacket);
      assertNull(channel.readInbound());
      assertEquals(0, gameplayPacket.refCnt());
      assertEquals(1L, gate.getDroppedPackets());
      assertEquals(3L, gate.getPassedPackets());

      gate.exitSwappingPipes();
      assertEquals(GateState.NORMAL, gate.getState());
      assertNull(channel.pipeline().context(gate));
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  void watchdogTimeoutRestoresNormalStateAndRemovesHandler() throws InterruptedException {
    final SeamlessTransferGateHandler gate = new SeamlessTransferGateHandler();
    final EmbeddedChannel channel = new EmbeddedChannel(gate);
    final AtomicBoolean timedOut = new AtomicBoolean(false);
    try {
      assertTrue(gate.enterSwappingPipes(channel, 25L, () -> timedOut.set(true)));
      assertNotNull(channel.pipeline().context(gate));

      Thread.sleep(60L);
      channel.runScheduledPendingTasks();

      assertTrue(timedOut.get());
      assertEquals(GateState.NORMAL, gate.getState());
      assertNull(channel.pipeline().context(gate));
    } finally {
      channel.finishAndReleaseAll();
    }
  }
}
