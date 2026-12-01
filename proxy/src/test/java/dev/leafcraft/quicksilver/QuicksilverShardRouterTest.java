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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuicksilverShardRouterTest {

  @Test
  void epochFencesLeasesAndRespectsExpiration() {
    final AtomicLong clock = new AtomicLong(1_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "fallback-shard",
        Map.of("shard-b", "backend-b"));

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      assertTrue(router.onLeaseSync(
          new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 2, 3, "shard-a", 5L, 5_000L)));
      assertEquals(Optional.of("shard-a"),
          router.resolveServerForSection("minecraft:overworld", 2, 3));

      // Stale epoch must be rejected.
      assertFalse(router.onLeaseSync(
          new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 2, 3, "shard-b", 4L, 5_000L)));
      assertEquals(Optional.of("shard-a"),
          router.resolveServerForSection("minecraft:overworld", 2, 3));

      // Higher epoch updates lease and resolves configured server alias.
      assertTrue(router.onLeaseSync(
          new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 2, 3, "shard-b", 6L, 5_000L)));
      assertEquals(Optional.of("backend-b"),
          router.resolveServerForSection("minecraft:overworld", 2, 3));

      // Expired lease falls back to default-shard.
      clock.set(6_000L);
      assertEquals(Optional.of("fallback-shard"),
          router.resolveServerForSection("minecraft:overworld", 2, 3));
    }
  }

  @Test
  void deduplicatesInFlightAndThrottlesHandoffs() {
    final AtomicLong clock = new AtomicLong(10_000L);
    final AtomicInteger dispatches = new AtomicInteger();
    final AtomicReference<CompletableFuture<Boolean>> pending = new AtomicReference<>();
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_500L, 3_000L, true, "", Map.of("shard-west", "west-srv"));

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config,
        (id, srv, timeout, fb) -> {
          dispatches.incrementAndGet();
          final CompletableFuture<Boolean> fut = new CompletableFuture<>();
          pending.set(fut);
          return fut;
        },
        clock::get
    )) {
      final UUID playerId = UUID.randomUUID();
      final QuicksilverLshdCodec.PlayerHandoff selfHandoff = new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", playerId, "shard-east", "shard-east", 0, 0);
      assertFalse(router.onPlayerHandoff(selfHandoff));

      final QuicksilverLshdCodec.PlayerHandoff handoff = new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", playerId, "shard-east", "shard-west", 16, 0);
      assertTrue(router.onPlayerHandoff(handoff));
      assertEquals(1, dispatches.get());
      assertEquals(1, router.getInFlightHandoffCount());

      // Duplicate while in-flight is suppressed even if clock advances.
      clock.addAndGet(5_000L);
      assertFalse(router.onPlayerHandoff(handoff));

      // Complete first handoff; immediately after, cooldown still applies if clock didn't advance past it.
      clock.set(10_500L);
      pending.get().complete(true);
      assertEquals(0, router.getInFlightHandoffCount());
      assertFalse(router.onPlayerHandoff(handoff));

      // After cooldown elapses, next handoff dispatches.
      clock.set(12_000L);
      assertTrue(router.onPlayerHandoff(handoff));
      assertEquals(2, dispatches.get());
      pending.get().complete(true);
    }
  }

  @Test
  void liveUdpLoopbackReceivesLeaseAndHandoffDatagrams() throws IOException, InterruptedException {
    final CountDownLatch handoffLatch = new CountDownLatch(1);
    final AtomicReference<String> receivedTarget = new AtomicReference<>();
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 0L, 4_000L, true, "", Map.of("shard-2", "goldleaf-2"));

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config,
        (id, srv, timeout, fb) -> {
          receivedTarget.set(srv);
          handoffLatch.countDown();
          return CompletableFuture.completedFuture(true);
        },
        System::currentTimeMillis
    )) {
      router.start();
      assertNotNull(router.getListener());
      final InetSocketAddress targetAddr = router.getListener().getBoundAddress();

      try (DatagramChannel sender = DatagramChannel.open()) {
        final byte[] leaseFrame = QuicksilverLshdCodec.encodeLeaseSync(
            new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 9, -4, "shard-2", 7L, 0L));
        sender.send(ByteBuffer.wrap(leaseFrame), targetAddr);

        final byte[] handoffFrame = QuicksilverLshdCodec.encodePlayerHandoff(
            new QuicksilverLshdCodec.PlayerHandoff(
                "minecraft:overworld", UUID.randomUUID(), "shard-1", "shard-2", 144, -64));
        sender.send(ByteBuffer.wrap(handoffFrame), targetAddr);
      }

      assertTrue(handoffLatch.await(3, TimeUnit.SECONDS));
      assertEquals("goldleaf-2", receivedTarget.get());
      assertEquals(Optional.of("goldleaf-2"),
          router.resolveServerForSection("minecraft:overworld", 9, -4));
    }
  }
}
