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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.util.GameProfile;
import com.velocitypowered.proxy.connection.backend.BackendPlaySessionHandler;
import com.velocitypowered.proxy.connection.registry.DimensionInfo;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.packet.RemovePlayerInfoPacket;
import com.velocitypowered.proxy.protocol.packet.UpsertPlayerInfoPacket;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Gate 1 tests for {@code goldleaf-ADR-036} A.5 ({@code goldleaf:proxy_tag}), §3.10 (multi-realm
 * {@code server-group} isolation), and A.7 (proxy-owned global tab list).
 */
class QuicksilverAdr036ExtensionsTest {

  @Test
  void proxyTagRoundTripsAndRejectsTamperingOrClockSkewFailClosed() throws Exception {
    final UUID playerId = UUID.randomUUID();
    final long now = 1_700_000_000_000L;
    final byte[] encoded = QuicksilverProxyTagCodec.encode(
        "qs-eu-1", "EU-Central", playerId, now, "cluster-secret-xyz");

    final QuicksilverProxyTagCodec.ProxyTag decoded = QuicksilverProxyTagCodec.decodeAndVerify(
        encoded, playerId, "cluster-secret-xyz", now + 500L, 30_000L);
    assertEquals(1, decoded.version());
    assertEquals("qs-eu-1", decoded.proxyId());
    assertEquals("eu-central", decoded.localeGroup());
    assertEquals(now, decoded.timestampMillis());
    assertEquals(QuicksilverProxyTagCodec.NO_ORIGIN_ENTITY_ID, decoded.originEntityId());

    // v2 carries HMAC-bound originEntityId for abrupt SIGKILL failover self-entityId preservation
    final int originEntityId = 0x4123_4567;
    final byte[] encodedV2 = QuicksilverProxyTagCodec.encode(
        "qs-eu-1", "EU-Central", playerId, now, originEntityId, "cluster-secret-xyz");
    final QuicksilverProxyTagCodec.ProxyTag decodedV2 = QuicksilverProxyTagCodec.decodeAndVerify(
        encodedV2, playerId, "cluster-secret-xyz", now + 250L, 30_000L);
    assertEquals(QuicksilverProxyTagCodec.VERSION_2, decodedV2.version());
    assertEquals("qs-eu-1", decodedV2.proxyId());
    assertEquals("eu-central", decodedV2.localeGroup());
    assertEquals(now, decodedV2.timestampMillis());
    assertEquals(originEntityId, decodedV2.originEntityId());

    // Tampering originEntityId invalidates HMAC fail-closed (S-004)
    final byte[] tamperedV2 = encodedV2.clone();
    tamperedV2[tamperedV2.length - QuicksilverProxyTagCodec.HMAC_TAG_LENGTH - 1] ^= 0x01;
    assertThrows(IOException.class, () -> QuicksilverProxyTagCodec.decodeAndVerify(
        tamperedV2, playerId, "cluster-secret-xyz", now + 250L, 30_000L));

    // v2 with non-positive originEntityId must fail closed (S-004)
    final java.io.ByteArrayOutputStream badV2Out = new java.io.ByteArrayOutputStream();
    try (java.io.DataOutputStream dos = new java.io.DataOutputStream(badV2Out)) {
      dos.writeByte(QuicksilverProxyTagCodec.VERSION_2);
      dos.writeUTF("qs-eu-1");
      dos.writeUTF("eu-central");
      dos.writeLong(now);
      dos.writeInt(0);
      dos.write(new byte[QuicksilverProxyTagCodec.HMAC_TAG_LENGTH]);
    }
    assertThrows(IOException.class, () -> QuicksilverProxyTagCodec.decodeAndVerify(
        badV2Out.toByteArray(), playerId, "", now, 30_000L));

    // Wrong secret rejected fail-closed (S-004)
    assertThrows(IOException.class, () -> QuicksilverProxyTagCodec.decodeAndVerify(
        encoded, playerId, "wrong-secret", now + 500L, 30_000L));

    // Bound to player UUID: different UUID rejected fail-closed
    assertThrows(IOException.class, () -> QuicksilverProxyTagCodec.decodeAndVerify(
        encoded, UUID.randomUUID(), "cluster-secret-xyz", now + 500L, 30_000L));

    // Clock skew > max rejected fail-closed
    assertThrows(IOException.class, () -> QuicksilverProxyTagCodec.decodeAndVerify(
        encoded, playerId, "cluster-secret-xyz", now + 60_000L, 30_000L));
  }

  @Test
  void serverGroupHeartbeatWireRoundTripsAndIsolatesLeasesRoutingAndFailover() throws Exception {
    final AtomicLong clock = new AtomicLong(1_700_000_100_000L);
    final QuicksilverLshdCodec.ShardHeartbeatLoad survivalHb =
        new QuicksilverLshdCodec.ShardHeartbeatLoad(
            "surv-1", "na-east", "10.0.0.1", 25565, "10.0.0.1", 25575,
            1L, 1L, 10_000, 14_000, 5, 2, 100_000L, 1_000, 100, 40_000, 0, clock.get(), "Survival"
        );
    final byte[] encoded = QuicksilverLshdCodec.encodeShardHeartbeatLoad(survivalHb, "sec");
    final QuicksilverLshdCodec.ShardHeartbeatLoad decoded =
        QuicksilverLshdCodec.decodeShardHeartbeatLoad(encoded, "sec");
    assertEquals("survival", decoded.serverGroup());

    final QuicksilverConfig cfg = new QuicksilverConfig(
        true, "127.0.0.1", 0, 1_500L, 4_000L, true, "", Map.of(), false,
        "sec", 30_000L, "qs-1", "na-east", "", List.of(), 100, 40.0D, 2_000L, 10_000L,
        true, Map.of("surv-1", "survival", "surv-2", "survival", "fac-1", "factions")
    );
    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        cfg, (p, s, t, f) -> CompletableFuture.completedFuture(true), (n, a) -> { }, clock::get)) {

      assertTrue(router.onShardHeartbeat(decoded));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "surv-2", "na-east", "10.0.0.2", 25565, "10.0.0.2", 25575,
          1L, 1L, 12_000, 15_000, 3, 1, 100_000L, 1_000, 100, 40_000, 0, clock.get(), "survival")));
      assertTrue(router.onShardHeartbeat(new QuicksilverLshdCodec.ShardHeartbeatLoad(
          "fac-1", "na-east", "10.0.0.3", 25565, "10.0.0.3", 25575,
          1L, 1L, 8_000, 10_000, 2, 1, 100_000L, 1_000, 100, 40_000, 0, clock.get(), "factions")));

      // Same coordinates (overworld 0,0) leased independently in survival vs factions
      assertTrue(router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "surv-1", 1L, clock.get() + 60_000L)));
      assertTrue(router.onLeaseSync(new QuicksilverLshdCodec.LeaseSync(
          "minecraft:overworld", 0, 0, "fac-1", 1L, clock.get() + 60_000L)));

      assertEquals(Optional.of("surv-1"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "na-east", "survival"));
      assertEquals(Optional.of("fac-1"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "na-east", "factions"));

      // Cross-realm 0x14 handoff rejected fail-closed (S-004)
      assertFalse(router.onPlayerHandoff(new QuicksilverLshdCodec.PlayerHandoff(
          "minecraft:overworld", UUID.randomUUID(), "surv-1", "fac-1", 0, 0)));

      // Failover of surv-1 evacuates ONLY to surv-2 (never fac-1) and leaves factions untouched
      final QuicksilverShardRouter.FailoverEvacuationResult ev =
          router.onBackendDisconnected("surv-1");
      assertEquals("surv-2", ev.targetShardId());
      assertEquals(1, ev.evacuatedLeaseCount());
      assertEquals(Optional.of("surv-2"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "na-east", "survival"));
      assertEquals(Optional.of("fac-1"),
          router.resolveServerForSection("minecraft:overworld", 0, 0, "na-east", "factions"));

      // Same-realm managed shard switches are blocked for manual /server, while cross-realm &
      // unmanaged lobby switches remain allowed.
      assertTrue(router.isSameManagedShardGroup("surv-1", "surv-2"));
      assertFalse(router.isSameManagedShardGroup("surv-1", "surv-1"));
      assertFalse(router.isSameManagedShardGroup("surv-1", "fac-1"));
      assertFalse(router.isSameManagedShardGroup("surv-1", "unmanaged-lobby"));
    }
  }

  @Test
  void levelChunksLoadStartSuppressionNeverStallsClientOnReceivingLevelScreen() {
    // Seamless swap when client is already in-world -> suppress to prevent loading screen flash
    assertTrue(BackendPlaySessionHandler.shouldSuppressLevelChunksLoadStart(true, false));
    // Seamless bounce-back while client still awaits event 13 (e.g. after non-seamless JoinGame)
    // -> MUST NOT suppress, otherwise client hangs on "Loading terrain..." indefinitely
    assertFalse(BackendPlaySessionHandler.shouldSuppressLevelChunksLoadStart(true, true));
    // Non-seamless connections never suppress
    assertFalse(BackendPlaySessionHandler.shouldSuppressLevelChunksLoadStart(false, true));
    assertFalse(BackendPlaySessionHandler.shouldSuppressLevelChunksLoadStart(false, false));
  }

  @Test
  void globalTabListSyncsPerServerGroupAndSuppressesSeamlessTransferRemovals() {
    final QuicksilverGlobalTabListManager tab = new QuicksilverGlobalTabListManager();
    final UUID aliceId = UUID.randomUUID();
    final UUID bobId = UUID.randomUUID();
    final UUID charlieId = UUID.randomUUID();
    final UUID npcId = UUID.randomUUID();

    final List<MinecraftPacket> aliceInbox = new ArrayList<>();
    final List<MinecraftPacket> bobInbox = new ArrayList<>();
    final List<MinecraftPacket> charlieInbox = new ArrayList<>();

    tab.onPlayerJoinedGroup(aliceId, new GameProfile(aliceId, "Alice", List.of()),
        "survival", 20, 0, aliceInbox::add);
    tab.onPlayerJoinedGroup(bobId, new GameProfile(bobId, "Bob", List.of()),
        "survival", 35, 0, bobInbox::add);
    tab.onPlayerJoinedGroup(charlieId, new GameProfile(charlieId, "Charlie", List.of()),
        "factions", 15, 0, charlieInbox::add);

    assertEquals(3, tab.trackedPlayerCount());
    assertEquals(2, tab.trackedPlayerCount("survival"));
    assertEquals(1, tab.trackedPlayerCount("factions"));

    // Bob joining survival pushes Bob to Alice, and sends [Alice, Bob] to Bob (never Charlie)
    assertTrue(aliceInbox.stream().anyMatch(p -> p instanceof UpsertPlayerInfoPacket up
        && up.getEntries().stream().anyMatch(e -> bobId.equals(e.getProfileId()))));
    assertTrue(bobInbox.stream().anyMatch(p -> p instanceof UpsertPlayerInfoPacket up
        && up.getEntries().size() == 2));
    assertTrue(charlieInbox.stream().noneMatch(p -> p instanceof UpsertPlayerInfoPacket up
        && up.getEntries().stream().anyMatch(e -> aliceId.equals(e.getProfileId()))));

    // Backend removal of still-online Bob during seamless switch is suppressed; NPC passes through
    final List<UUID> filtered = tab.filterBackendRemovals("survival", List.of(bobId, npcId));
    assertEquals(List.of(npcId), filtered);

    // Full disconnect of Bob notifies Alice in survival
    tab.onPlayerDisconnected(bobId);
    assertEquals(1, tab.trackedPlayerCount("survival"));
    assertTrue(aliceInbox.stream().anyMatch(p -> p instanceof RemovePlayerInfoPacket rp
        && rp.getProfilesToRemove().contains(bobId)));
  }

  @Test
  void dimensionInfoEqualityPreventsBogusRespawnOnSameDimensionSeamlessTransfer() {
    final DimensionInfo shardA = new DimensionInfo(
        "", "minecraft:overworld", false, false, ProtocolVersion.MINECRAFT_26_3);
    final DimensionInfo shardB = new DimensionInfo(
        "", "minecraft:overworld", false, false, ProtocolVersion.MINECRAFT_26_3);
    final DimensionInfo nether = new DimensionInfo(
        "", "minecraft:the_nether", false, false, ProtocolVersion.MINECRAFT_26_3);
    final DimensionInfo flatOverworld = new DimensionInfo(
        "", "minecraft:overworld", true, false, ProtocolVersion.MINECRAFT_26_3);

    assertEquals(shardA, shardB);
    assertEquals(shardA.hashCode(), shardB.hashCode());
    assertNotEquals(shardA, nether);
    assertNotEquals(shardA, flatOverworld);
  }

  @Test
  void chunkFanOutDeduplicatesCrossShardOverlapByWirePayloadHash() {
    final UUID playerId = UUID.randomUUID();
    final byte[] chunkWireBytes = new byte[128];
    for (int i = 0; i < chunkWireBytes.length; i++) {
      chunkWireBytes[i] = (byte) (i * 31 + 7);
    }
    final ByteBuf shardOneBuf = Unpooled.copiedBuffer(chunkWireBytes);
    final ByteBuf shardTwoBuf = Unpooled.copiedBuffer(chunkWireBytes);
    final ByteBuf mutatedBuf = Unpooled.copiedBuffer(chunkWireBytes);
    mutatedBuf.setByte(64, mutatedBuf.getByte(64) ^ 0x5A);

    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      final QuicksilverChunkFanOutStore.ChunkContentKey keyShardOne =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 32, 0, 0xAAAA_1111L);
      final QuicksilverChunkFanOutStore.AcquireResult first =
          store.acquireOrReuse(playerId, keyShardOne, shardOneBuf);
      assertFalse(first.alreadyHeldByPlayer());
      assertTrue(first.sharedSlice() != null);
      first.sharedSlice().release();

      // Target shard sends identical chunk wire bytes tagged with its own JVM-local epoch hash:
      // must be suppressed by wireHash so the client does not reload/re-mesh the chunk.
      final QuicksilverChunkFanOutStore.ChunkContentKey keyShardTwo =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 32, 0, 0xBBBB_2222L);
      final QuicksilverChunkFanOutStore.AcquireResult crossShard =
          store.acquireOrReuse(playerId, keyShardTwo, shardTwoBuf);
      assertTrue(crossShard.alreadyHeldByPlayer());
      assertNull(crossShard.sharedSlice());
      assertEquals(1L, store.viewStitchSkips());

      // Genuine chunk edit (different wire bytes) must NOT be suppressed.
      final QuicksilverChunkFanOutStore.ChunkContentKey keyMutated =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 32, 0, 0xCCCC_3333L);
      final QuicksilverChunkFanOutStore.AcquireResult updated =
          store.acquireOrReuse(playerId, keyMutated, mutatedBuf);
      assertFalse(updated.alreadyHeldByPlayer());
      assertTrue(updated.sharedSlice() != null);
      updated.sharedSlice().release();

      assertEquals(1, store.releaseAllForPlayer(playerId));
      assertEquals(0, store.activeSharedChunkCount());
    } finally {
      shardOneBuf.release();
      shardTwoBuf.release();
      mutatedBuf.release();
    }
  }

  @Test
  void seamlessOverlapWindowSuppressesDifferentPaletteBytesAndEncodesStaleEntityRemoval() {
    final UUID playerId = UUID.randomUUID();
    final ByteBuf shardOneBuf = Unpooled.copiedBuffer(new byte[]{1, 2, 3, 4, 5, 6, 7, 8});
    final ByteBuf shardTwoPaletteBuf = Unpooled.copiedBuffer(new byte[]{1, 2, 9, 9, 5, 6, 7, 8});
    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      final QuicksilverChunkFanOutStore.ChunkContentKey keyOne =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 34, 1, 0x1111L);
      final QuicksilverChunkFanOutStore.AcquireResult first =
          store.acquireOrReuse(playerId, keyOne, shardOneBuf, false);
      assertFalse(first.alreadyHeldByPlayer());
      assertTrue(first.sharedSlice() != null);
      first.sharedSlice().release();

      // Arm one-shot overlap suppression (zero wall-clock race): first resend for an already-held
      // ChunkCoord is suppressed even if palette wire bytes differ; a subsequent update passes.
      assertEquals(1, store.armSeamlessOverlapSuppression(playerId));
      final QuicksilverChunkFanOutStore.ChunkContentKey keyTwo =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 34, 1, 0x2222L);
      final QuicksilverChunkFanOutStore.AcquireResult suppressed =
          store.acquireOrReuse(playerId, keyTwo, shardTwoPaletteBuf, false);
      assertTrue(suppressed.alreadyHeldByPlayer());
      assertNull(suppressed.sharedSlice());
      assertEquals(1L, store.viewStitchSkips());

      // Second update for the same coord with different bytes is NOT suppressed (one-shot consumed)
      final QuicksilverChunkFanOutStore.AcquireResult secondUpdate =
          store.acquireOrReuse(playerId, keyTwo, shardTwoPaletteBuf, false);
      assertFalse(secondUpdate.alreadyHeldByPlayer());
      assertTrue(secondUpdate.sharedSlice() != null);
      secondUpdate.sharedSlice().release();
    } finally {
      shardOneBuf.release();
      shardTwoPaletteBuf.release();
    }

    // Verify batched MC 26.3 0x4E RemoveEntities encoding
    final ByteBuf pkt = com.velocitypowered.proxy.connection.client.ClientPlaySessionHandler
        .encodeRemoveEntities26_3(List.of(12, 42, 300));
    assertTrue(pkt != null);
    try {
      assertEquals(0x4E, com.velocitypowered.proxy.protocol.ProtocolUtils.readVarInt(pkt));
      assertEquals(3, com.velocitypowered.proxy.protocol.ProtocolUtils.readVarInt(pkt));
      assertEquals(12, com.velocitypowered.proxy.protocol.ProtocolUtils.readVarInt(pkt));
      assertEquals(42, com.velocitypowered.proxy.protocol.ProtocolUtils.readVarInt(pkt));
      assertEquals(300, com.velocitypowered.proxy.protocol.ProtocolUtils.readVarInt(pkt));
    } finally {
      pkt.release();
    }
  }

  @Test
  void clientChunkViewStateDeduplicatesRedundantRadiusSimDistAndCenterAcrossSeamlessSwaps() {
    final com.velocitypowered.proxy.VelocityServer server =
        org.mockito.Mockito.mock(com.velocitypowered.proxy.VelocityServer.class);
    final com.velocitypowered.proxy.connection.client.ConnectedPlayer player =
        org.mockito.Mockito.mock(com.velocitypowered.proxy.connection.client.ConnectedPlayer.class);
    org.mockito.Mockito.when(player.getProtocolVersion()).thenReturn(ProtocolVersion.MINECRAFT_26_3);
    final com.velocitypowered.proxy.connection.client.ClientPlaySessionHandler handler =
        new com.velocitypowered.proxy.connection.client.ClientPlaySessionHandler(server, player);

    assertTrue(handler.shouldForwardChunkCacheRadius(8));
    assertFalse(handler.shouldForwardChunkCacheRadius(8));
    assertTrue(handler.shouldForwardChunkCacheRadius(10));

    assertTrue(handler.shouldForwardSimulationDistance(6));
    assertFalse(handler.shouldForwardSimulationDistance(6));
    assertTrue(handler.shouldForwardSimulationDistance(8));

    assertTrue(handler.shouldForwardChunkCacheCenter(32, 1));
    assertFalse(handler.shouldForwardChunkCacheCenter(32, 1));
    assertTrue(handler.shouldForwardChunkCacheCenter(33, 1));

    // Full join / dimension change resets tracked view state so next backend packet forwards.
    handler.resetClientChunkViewState();
    assertTrue(handler.shouldForwardChunkCacheRadius(10));
    assertTrue(handler.shouldForwardSimulationDistance(8));
    assertTrue(handler.shouldForwardChunkCacheCenter(33, 1));
  }

  @Test
  void releasePrunesPendingSeamlessOverlapCoordsSoUnloadedChunksReloadCleanly() {
    final UUID playerId = UUID.randomUUID();
    final ByteBuf chunkBuf = Unpooled.copiedBuffer(new byte[]{10, 20, 30, 40, 50, 60});
    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      final QuicksilverChunkFanOutStore.ChunkContentKey key =
          new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 31, -26, 0x3333L);
      final QuicksilverChunkFanOutStore.AcquireResult first =
          store.acquireOrReuse(playerId, key, chunkBuf);
      assertFalse(first.alreadyHeldByPlayer());
      assertTrue(first.sharedSlice() != null);
      first.sharedSlice().release();

      assertEquals(1, store.armSeamlessOverlapSuppression(playerId));
      // Player flies far away and forgets chunk (31, -26) before target shard ever resends it
      assertTrue(store.release(playerId, "minecraft:overworld", 31, -26));

      // Returning later must NOT be suppressed as a stale seamless overlap entry
      final QuicksilverChunkFanOutStore.AcquireResult reloaded =
          store.acquireOrReuse(playerId, key, chunkBuf);
      assertFalse(reloaded.alreadyHeldByPlayer());
      assertTrue(reloaded.sharedSlice() != null);
      reloaded.sharedSlice().release();
      assertEquals(0L, store.viewStitchSkips());

      // Moving SetChunkCacheCenter far away evicts out-of-range chunks + overlap entries
      assertEquals(1, store.armSeamlessOverlapSuppression(playerId));
      assertEquals(1, store.evictOutsideView(playerId, "minecraft:overworld", 46, -26, 9));
      assertEquals(0, store.activeSharedChunkCount());
      final QuicksilverChunkFanOutStore.AcquireResult afterEvict =
          store.acquireOrReuse(playerId, key, chunkBuf);
      assertFalse(afterEvict.alreadyHeldByPlayer());
      assertTrue(afterEvict.sharedSlice() != null);
      afterEvict.sharedSlice().release();
    } finally {
      chunkBuf.release();
    }
  }
}
