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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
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

  @Test
  void avoidsDrainingShardForNewLoginsAndRejectsHandoffsToDrainingTarget() {
    final AtomicLong clock = new AtomicLong(100_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "shard-a",
        Map.of("shard-a", "backend-a", "shard-b", "backend-b", "shard-c", "backend-c"),
        false, "qs-secret", 5_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      router.onLeaseSync(
          new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 1, 1, "shard-a", 1L, 0L));

      // Healthy shard-b (low load) and shard-c (higher load).
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "global", "127.0.0.1", 25566, "127.0.0.1", 25591,
          0L, 1L, 8_000, 10_000, 5, 1, 10_000L, 1_000, 100, 40_000, 0, 100_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-c", "global", "127.0.0.1", 25567, "127.0.0.1", 25592,
          0L, 1L, 25_000, 30_000, 40, 3, 10_000L, 1_000, 100, 40_000, 0, 100_000L)));

      // Replay and clock skew rejected fail-closed.
      assertFalse(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "global", "127.0.0.1", 25566, "127.0.0.1", 25591,
          0L, 1L, 8_000, 10_000, 5, 1, 10_000L, 1_000, 100, 40_000, 0, 100_000L)));
      assertFalse(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "global", "127.0.0.1", 25566, "127.0.0.1", 25591,
          0L, 2L, 8_000, 10_000, 5, 1, 10_000L, 1_000, 100, 40_000, 0, 120_000L)));

      // Mark shard-a as DRAINING -> new logins divert to lowest-load healthy shard-b.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-a", "global", "127.0.0.1", 25565, "127.0.0.1", 25590,
          0L, 1L, 10_000, 12_000, 10, 2, 10_000L, 1_000, 100, 40_000,
          QuicksilverLshdCodec.NODE_FLAG_DRAINING, 100_000L)));
      assertTrue(router.isShardDraining("shard-a"));
      assertEquals(Optional.of("backend-b"),
          router.resolveServerForSection("minecraft:overworld", 1, 1));
      final Optional<String> unleasedResolved =
          router.resolveServerForSection("minecraft:overworld", 99, 99);
      assertTrue(unleasedResolved.isPresent());
      assertNotEquals("backend-a", unleasedResolved.get());
      assertEquals(
          router.selectPrimaryForUnleasedRegion("minecraft:overworld", 99 >> 1, 99 >> 1, "global")
              .map(config::resolveServerName),
          unleasedResolved
      );

      // Handoffs targeting draining shard-a are rejected fail-closed; handoffs to shard-b succeed.
      final UUID playerId = UUID.randomUUID();
      assertFalse(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", playerId, "shard-c", "shard-a", 16, 16)));
      assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", playerId, "shard-a", "shard-b", 16, 16)));
    }
  }

  @Test
  void zeroTouchJoinAndEqualEpochLwwMembershipMerge() {
    final AtomicLong clock = new AtomicLong(500_000L);
    final Map<String, InetSocketAddress> registered = new ConcurrentHashMap<>();
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-b", "eu-central", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config,
        (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true),
        registered::put,
        clock::get
    )) {
      // Zero-touch 0x1D heartbeat dynamically registers shard-1 and bumps membershipEpoch.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-1", "eu-central", "10.0.0.11", 25565, "10.0.0.11", 25590,
          0L, 1L, 10_000, 12_000, 5, 1, 10_000L, 1_000, 100, 40_000, 0, 500_000L)));
      assertEquals(new InetSocketAddress("10.0.0.11", 25565), registered.get("shard-1"));
      final long epochAfterJoin = router.getMembershipEpoch();
      assertEquals(2L, epochAfterJoin);

      // Equal-epoch 0x1F from proxy-a marks shard-1 DRAINING at same timestamp -> stateOrdinal
      // (DRAINING=1 > ACTIVE=0) wins and triggers convergence epoch bump (+1).
      final QuicksilverLshdCodec.ClusterMembershipSync equalEpochSync =
          new QuicksilverLshdCodec.ClusterMembershipSync(
              "proxy-a",
              epochAfterJoin,
              1L,
              5,
              500_000L,
              List.of(
                  new QuicksilverLshdCodec.ShardMemberRecord(
                      "shard-1", "eu-central", "10.0.0.11", 25565, "10.0.0.11", 25590,
                      1_000, QuicksilverLshdCodec.MEMBER_STATE_DRAINING, 500_000L),
                  new QuicksilverLshdCodec.ShardMemberRecord(
                      "shard-2", "na-east", "10.0.0.12", 25565, "10.0.0.12", 25590,
                      1_000, QuicksilverLshdCodec.MEMBER_STATE_ACTIVE, 500_000L)
              ),
              List.of(new QuicksilverLshdCodec.ProxyMemberRecord(
                  "proxy-a", "na-east", "10.0.0.1", 25585, "", 0, 5,
                  QuicksilverLshdCodec.MEMBER_STATE_ACTIVE, 500_000L)),
              List.of()
          );
      assertTrue(router.onClusterMembershipSync(equalEpochSync));
      assertEquals(epochAfterJoin + 1L, router.getMembershipEpoch());
      assertEquals(QuicksilverLshdCodec.MEMBER_STATE_DRAINING,
          router.getShardMembers().get("shard-1").state());
      assertEquals(new InetSocketAddress("10.0.0.12", 25565), registered.get("shard-2"));
      assertTrue(router.getProxyMembers().containsKey("proxy-a"));

      // Stale membershipEpoch is rejected fail-closed (S-004).
      final QuicksilverLshdCodec.ClusterMembershipSync staleSync =
          new QuicksilverLshdCodec.ClusterMembershipSync(
              "proxy-a", 1L, 2L, 5, 500_000L, List.of(), List.of(), List.of());
      assertFalse(router.onClusterMembershipSync(staleSync));

      // Silent shard transitions to SUSPECT after shardEvictTimeoutMs.
      clock.addAndGet(11_000L);
      assertEquals(2, router.sweepSuspectShards());
      assertTrue(router.isShardSuspect("shard-1"));
      assertTrue(router.isShardSuspect("shard-2"));
    }
  }

  @Test
  void twoRegimeGeoLocaleRoutingAndSpillover() {
    final AtomicLong clock = new AtomicLong(600_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-eu", "eu-central", "",
        List.of(), 50, 35.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      // na-1 has lower load than eu-1, but both are unsaturated.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-na-1", "na-east", "10.0.0.21", 25565, "10.0.0.21", 25590,
          0L, 1L, 5_000, 7_000, 2, 1, 10_000L, 1_000, 50, 35_000, 0, 600_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-eu-1", "eu-central", "10.0.0.22", 25565, "10.0.0.22", 25590,
          0L, 1L, 15_000, 18_000, 10, 1, 10_000L, 1_000, 50, 35_000, 0, 600_000L)));

      // Unleased section for eu-central proxy prefers unsaturated same-locale shard-eu-1.
      assertEquals(Optional.of("shard-eu-1"),
          router.resolveServerForSection("minecraft:overworld", 5, 5));

      // Co-location regime: existing lease on unsaturated shard-na-1 keeps players co-located.
      router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 2, 2, "shard-na-1", 1L, 0L));
      assertEquals(Optional.of("shard-na-1"),
          router.resolveServerForSection("minecraft:overworld", 2, 2));

      // Saturate shard-eu-1 -> unleased eu-central request spills over to global unsaturated na-1.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-eu-1", "eu-central", "10.0.0.22", 25565, "10.0.0.22", 25590,
          0L, 2L, 38_000, 42_000, 55, 1, 10_000L, 1_000, 50, 35_000, 0, 600_000L)));
      assertEquals(Optional.of("shard-na-1"),
          router.resolveServerForSection("minecraft:overworld", 9, 9));
    }
  }

  @Test
  void backendDisconnectEvacuatesLeasesWithBumpedEpoch() {
    final AtomicLong clock = new AtomicLong(700_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-eu", "eu-central", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-a", "eu-central", "10.0.0.31", 25565, "10.0.0.31", 25590,
          0L, 1L, 10_000, 12_000, 10, 2, 10_000L, 1_000, 100, 40_000, 0, 700_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "eu-central", "10.0.0.32", 25565, "10.0.0.32", 25590,
          0L, 1L, 12_000, 15_000, 8, 1, 10_000L, 1_000, 100, 40_000, 0, 700_000L)));

      router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "shard-a", 3L, 0L));
      router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 1, 0, "shard-a", 5L, 0L));

      final QuicksilverShardRouter.FailoverEvacuationResult result =
          router.onBackendDisconnected("shard-a");
      assertEquals("shard-b", result.targetShardId());
      assertEquals("shard-b", result.targetServerName());
      assertEquals(2, result.evacuatedLeaseCount());
      assertTrue(router.isShardSuspect("shard-a"));

      // Evacuated sections now resolve to shard-b and reject stale pre-evacuation epoch 3.
      assertEquals(Optional.of("shard-b"),
          router.resolveServerForSection("minecraft:overworld", 0, 0));
      assertFalse(router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "shard-a", 3L, 0L)));
      // Handoffs targeting suspect shard-a are rejected fail-closed.
      assertFalse(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", UUID.randomUUID(), "shard-b", "shard-a", 0, 0)));
    }
  }

  @Test
  void unleasedRegionsUseDeterministicSuperRegionEhrwMatchingGoldLeaf() {
    final AtomicLong clock = new AtomicLong(800_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-eu", "eu-central", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-a", "eu-central", "10.0.0.41", 25565, "10.0.0.41", 25590,
          0L, 1L, 10_000, 12_000, 5, 0, 10_000L, 1_000, 100, 40_000, 0, 800_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "eu-central", "10.0.0.42", 25565, "10.0.0.42", 25590,
          0L, 1L, 10_000, 12_000, 5, 0, 10_000L, 1_000, 100, 40_000, 0, 800_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-c", "na-east", "10.0.0.43", 25565, "10.0.0.43", 25590,
          0L, 1L, 10_000, 12_000, 5, 0, 10_000L, 1_000, 100, 40_000, 0, 800_000L)));

      // All 16 regions in 4x4 super-region (0, 0) must resolve to the exact same eu-central shard.
      final Optional<String> expected = router.selectPrimaryForUnleasedRegion(
          "minecraft:overworld", 0, 0, "eu-central");
      assertTrue(expected.isPresent());
      assertTrue("shard-a".equals(expected.get()) || "shard-b".equals(expected.get()));
      for (int rx = 0; rx < 4; rx++) {
        for (int rz = 0; rz < 4; rz++) {
          assertEquals(expected, router.selectPrimaryForUnleasedRegion(
              "minecraft:overworld", rx, rz, "eu-central"));
        }
      }

      // Guard IEEE-754 u == 1.0 boundary (hash64 == -1L) produces finite positive score.
      final double maxScore = QuicksilverShardRouter.computeEhrwScore(-1L, 1_000);
      assertTrue(Double.isFinite(maxScore) && maxScore > 0.0D);
    }
  }

  @Test
  void crowdOffloadRoutingEnforcesLeaseEpochFenceAndSelectsSamePopHeadroom() {
    final AtomicLong clock = new AtomicLong(900_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-eu", "eu-central", "",
        List.of(), 80, 35.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      // Primary is saturated (85 players >= softPlayerCap 80); two offload shards available.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-primary", "eu-central", "10.0.0.51", 25565, "10.0.0.51", 25590,
          0L, 1L, 38_000, 42_000, 85, 1, 10_000L, 1_000, 80, 35_000, 0, 900_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-offload-eu", "eu-central", "10.0.0.52", 25565, "10.0.0.52", 25590,
          0L, 1L, 12_000, 14_000, 15, 0, 10_000L, 1_000, 80, 35_000, 0, 900_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-offload-na", "na-east", "10.0.0.53", 25565, "10.0.0.53", 25590,
          0L, 1L, 5_000, 6_000, 2, 0, 10_000L, 1_000, 80, 35_000, 0, 900_000L)));

      router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "shard-primary", 4L, 950_000L));

      // Stale/mismatched leaseEpoch 0x1E is rejected fail-closed (S-004).
      assertFalse(router.onCrowdOffloadSync(new QuicksilverLshdCodec.CrowdOffloadSync(
          "minecraft:overworld", 0, 0, "shard-primary", 3L, 80, 950_000L,
          List.of("shard-offload-eu"), QuicksilverLshdCodec.TOPOLOGY_STAR_AGGREGATOR, "", 0,
          900_000L)));

      // Matching leaseEpoch 4 is accepted and routes saturated primary overflow to same-PoP offload.
      assertTrue(router.onCrowdOffloadSync(new QuicksilverLshdCodec.CrowdOffloadSync(
          "minecraft:overworld", 0, 0, "shard-primary", 4L, 80, 950_000L,
          List.of("shard-offload-na", "shard-offload-eu"),
          QuicksilverLshdCodec.TOPOLOGY_STAR_AGGREGATOR, "", 0, 900_000L)));
      assertTrue(router.getCrowdOffloadRoster("minecraft:overworld", 0, 0).isPresent());
      assertEquals(Optional.of("shard-offload-eu"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "eu-central"));

      // Mark shard-offload-eu DRAINING -> overflow automatically falls back to shard-offload-na.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-offload-eu", "eu-central", "10.0.0.52", 25565, "10.0.0.52", 25590,
          0L, 2L, 12_000, 14_000, 15, 0, 10_000L, 1_000, 80, 35_000,
          QuicksilverLshdCodec.NODE_FLAG_DRAINING, 900_000L)));
      assertEquals(Optional.of("shard-offload-na"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "eu-central"));
    }
  }

  @Test
  void lowLoadSinglePlayerConsolidatesOnUnsaturatedSameLocaleShard() {
    final AtomicLong clock = new AtomicLong(950_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "shard-fedora", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-na", "na-east", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      // Idle cluster: both shards healthy in na-east with 0 players -> consolidates on defaultShard.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-fedora", "na-east", "10.0.0.61", 25571, "10.0.0.61", 25591,
          0L, 1L, 3_000, 4_000, 0, 0, 10_000L, 1_000, 100, 40_000, 0, 950_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-bamboo", "na-east", "10.0.0.62", 25572, "10.0.0.62", 25592,
          0L, 1L, 2_000, 3_000, 0, 0, 10_000L, 1_000, 100, 40_000, 0, 950_000L)));

      for (int sx = -4; sx <= 8; sx += 2) {
        assertEquals(Optional.of("shard-fedora"),
            router.resolveServerForSection("minecraft:overworld", sx, 0, "na-east"));
      }

      // Single player active on shard-bamboo (low load) -> subsequent unleased logins consolidate
      // onto shard-bamboo instead of splitting across idle shard-fedora.
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-bamboo", "na-east", "10.0.0.62", 25572, "10.0.0.62", 25592,
          0L, 2L, 5_000, 6_000, 1, 2, 10_000L, 1_000, 100, 40_000, 0, 950_000L)));
      for (int sx = -4; sx <= 8; sx += 2) {
        assertEquals(Optional.of("shard-bamboo"),
            router.resolveServerForSection("minecraft:overworld", sx, 0, "na-east"));
      }
    }
  }

  @Test
  void seamlessCrashFailoverResolvesOriginRegistryFingerprintsWhenConnectedServerCleared() {
    final Map<String, byte[]> originDigests = Map.of(
        "minecraft:dimension_type", new byte[]{1, 2, 3, 4},
        "minecraft:worldgen/biome", new byte[]{5, 6, 7, 8}
    );
    final Map<String, byte[]> matchingTarget = Map.of(
        "minecraft:dimension_type", new byte[]{1, 2, 3, 4},
        "minecraft:worldgen/biome", new byte[]{5, 6, 7, 8}
    );
    final Map<String, byte[]> mismatchedTarget = Map.of(
        "minecraft:dimension_type", new byte[]{1, 2, 3, 4},
        "minecraft:worldgen/biome", new byte[]{9, 9, 9, 9}
    );

    final com.velocitypowered.proxy.connection.backend.VelocityServerConnection incoming =
        new com.velocitypowered.proxy.connection.backend.VelocityServerConnection(
            null, null, null, null);
    incoming.setSeamlessTransfer(true);
    incoming.setOriginRegistryFingerprints(originDigests);
    incoming.setOriginEntityId(777);

    // When connectedServer is null (SIGKILL crash failover), origin fingerprints fall back to incoming.
    final Map<String, byte[]> resolved =
        com.velocitypowered.proxy.connection.backend.ConfigSessionHandler
            .resolveOriginRegistryFingerprints(null, incoming);
    assertEquals(originDigests, resolved);
    assertEquals(777, incoming.getOriginEntityId());
    assertTrue(com.velocitypowered.proxy.connection.backend.ConfigSessionHandler
        .findRegistryMismatches(resolved, matchingTarget).isEmpty());
    assertEquals(List.of("minecraft:worldgen/biome"),
        com.velocitypowered.proxy.connection.backend.ConfigSessionHandler
            .findRegistryMismatches(resolved, mismatchedTarget));

    // When origin fingerprints are absent, fail closed (S-004).
    final com.velocitypowered.proxy.connection.backend.VelocityServerConnection unprimed =
        new com.velocitypowered.proxy.connection.backend.VelocityServerConnection(
            null, null, null, null);
    assertEquals(List.of("origin=null"),
        com.velocitypowered.proxy.connection.backend.ConfigSessionHandler.findRegistryMismatches(
            com.velocitypowered.proxy.connection.backend.ConfigSessionHandler
                .resolveOriginRegistryFingerprints(null, unprimed),
            matchingTarget));
  }

  @Test
  void crowdOffloadBalancesBurstAcrossPrimaryAndOffloadsUsingPendingRouteAccounting() {
    final AtomicLong clock = new AtomicLong(1_000_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "shard-a", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-na", "na-east", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get)) {
      // Primary shard-a has 30 players (unsaturated < 100) and active 0x1E roster [shard-b, shard-c].
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-a", "na-east", "10.0.0.1", 25571, "10.0.0.1", 25591,
          0L, 1L, 18_000, 22_000, 30, 1, 10_000L, 1_000, 100, 40_000, 0, 1_000_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-b", "na-east", "10.0.0.2", 25572, "10.0.0.2", 25592,
          0L, 1L, 4_000, 5_000, 0, 0, 10_000L, 1_000, 100, 40_000, 0, 1_000_000L)));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "shard-c", "eu-west", "10.0.0.3", 25573, "10.0.0.3", 25593,
          0L, 1L, 4_000, 5_000, 0, 0, 10_000L, 1_000, 100, 40_000, 0, 1_000_000L)));

      router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "shard-a", 1L, 1_060_000L));
      assertTrue(router.onCrowdOffloadSync(new QuicksilverLshdCodec.CrowdOffloadSync(
          "minecraft:overworld", 0, 0, "shard-a", 1L, 100, 1_060_000L,
          List.of("shard-b", "shard-c"), QuicksilverLshdCodec.TOPOLOGY_STAR_AGGREGATOR, "", 0,
          1_000_000L)));

      // Simulate a 210-player burst arriving between 2-second 0x1D heartbeats (total 240 with shard-a's 30).
      final Map<String, Integer> assigned = new java.util.HashMap<>();
      assigned.put("shard-a", 30);
      assigned.put("shard-b", 0);
      assigned.put("shard-c", 0);
      for (int i = 0; i < 210; i++) {
        final String target = router.resolveServerForSection("minecraft:overworld", 0, 0, "na-east")
            .orElseThrow();
        router.recordInitialRouteSelection(target);
        assigned.merge(target, 1, Integer::sum);
      }

      // Every shard must receive substantial load instead of piling >100 onto shard-a.
      assertTrue(assigned.get("shard-a") <= 100,
          "shard-a must not overshoot softPlayerCap during burst: " + assigned);
      assertTrue(assigned.get("shard-b") >= 60,
          "shard-b must receive balanced crowd-offload share: " + assigned);
      assertTrue(assigned.get("shard-c") >= 50,
          "shard-c must receive spillover once same-PoP shard-b exceeds 50% cap: " + assigned);
    }
  }

  @Test
  void handoffCooldownEntriesAreEvictedOnSweepDisconnectThresholdAndClose() {
    final AtomicLong clock = new AtomicLong(2_000_000L);
    final QuicksilverConfig config = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_000L, 4_000L, true, "shard-a", Map.of(),
        false, "mesh-secret", 5_000L, "proxy-na", "na-east", "",
        List.of(), 100, 40.0D, 2_000L, 10_000L);

    final QuicksilverShardRouter router = new QuicksilverShardRouter(
        config, (id, srv, timeout, fb) -> CompletableFuture.completedFuture(true), clock::get);
    try {
      final UUID p1 = UUID.randomUUID();
      final UUID p2 = UUID.randomUUID();
      final UUID p3 = UUID.randomUUID();

      assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", p1, "shard-a", "shard-b", 0, 0)));
      assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", p2, "shard-a", "shard-b", 0, 0)));
      assertEquals(2, router.getTrackedHandoffCooldownCount());

      // Active cooldown must still throttle p1 before expiry.
      assertFalse(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", p1, "shard-b", "shard-a", 0, 0)));

      // Explicit disconnect evicts p1 immediately (S-002).
      router.onPlayerDisconnected(p1);
      assertEquals(1, router.getTrackedHandoffCooldownCount());

      // Advance past cooldown and dispatch p3 so p2 is expired while p3 is still active.
      clock.addAndGet(1_200L);
      assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", p3, "shard-a", "shard-b", 0, 0)));
      assertEquals(2, router.getTrackedHandoffCooldownCount());

      // Periodic sweepSuspectShards() must evict expired p2 while keeping active p3.
      router.sweepSuspectShards();
      assertEquals(1, router.getTrackedHandoffCooldownCount());
      assertFalse(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", p3, "shard-b", "shard-a", 0, 0)));

      // High-churn burst above threshold lazily prunes expired entries even without sweep.
      for (int i = 0; i < 1_024; i++) {
        assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
            "minecraft:overworld", UUID.randomUUID(), "shard-a", "shard-b", 0, 0)));
      }
      clock.addAndGet(1_200L);
      assertTrue(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", UUID.randomUUID(), "shard-a", "shard-b", 0, 0)));
      assertEquals(1, router.getTrackedHandoffCooldownCount(),
          "Lazy threshold prune must evict expired cooldowns during high churn (S-002)");
    } finally {
      router.close();
    }
    assertEquals(0, router.getTrackedHandoffCooldownCount(),
        "close() must clear all handoff cooldown tracking entries (S-002)");
  }
}
