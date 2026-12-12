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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class QuicksilverChunkFanOutMetricsTest {

  private static QuicksilverConfig config(final boolean fanOutEnabled) {
    return new QuicksilverConfig(
        true,
        "127.0.0.1",
        0,
        250L,
        4000L,
        true,
        "shard-a",
        Map.of(),
        fanOutEnabled,
        "",
        30000L,
        "quicksilver-test",
        "global",
        "127.0.0.1:25577",
        List.of(),
        100,
        40.0D,
        2000L,
        10000L,
        true,
        Map.of()
    );
  }

  @Test
  void liveMetricsSnapshotReflectsActiveFanOutAndReleasesWithoutShutdown() {
    final QuicksilverConfig cfg = config(true);
    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        cfg,
        (playerId, target, timeoutMs, fallback) -> CompletableFuture.completedFuture(true),
        System::currentTimeMillis
    )) {
      final QuicksilverChunkFanOutStore store = router.getChunkFanOutStore();
      assertNotNull(store);

      final ByteBuf payload = Unpooled.wrappedBuffer(new byte[]{1, 2, 3, 4, 5, 6, 7, 8});
      final long hash = QuicksilverChunkFanOutStore.computeBufHash64(payload);
      final var key = new QuicksilverChunkFanOutStore.ChunkContentKey(
          "minecraft:overworld", 2, 3, hash);
      final UUID p1 = UUID.randomUUID();
      final UUID p2 = UUID.randomUUID();

      // Digest miss before initial acquire.
      store.acquireOrReuse(p2, key, null);
      // Initial acquire + fan-out digest hit + view-stitch skip.
      final var r1 = store.acquireOrReuse(p1, key, payload);
      assertNotNull(r1.sharedSlice());
      r1.sharedSlice().release();
      final var r2 = store.acquireOrReuse(p2, key, null);
      assertNotNull(r2.sharedSlice());
      r2.sharedSlice().release();
      final var r3 = store.acquireOrReuse(p1, key, null);
      assertTrue(r3.alreadyHeldByPlayer());
      payload.release();

      final QuicksilverShardRouter.FanOutMetricsSnapshot midRun = router.snapshotFanOutMetrics();
      assertTrue(midRun.enabled());
      assertEquals(2L, midRun.acquires());
      assertEquals(1L, midRun.fanOutDedupHits());
      assertEquals(2L, midRun.digestRefHits());
      assertEquals(1L, midRun.digestRefMisses());
      assertEquals(1L, midRun.viewStitchSkips());
      assertEquals(0L, midRun.releases());
      assertEquals(1, midRun.activeSharedChunks());
      assertEquals(2, midRun.activePlayers());

      final String json = router.logFanOutMetricsSnapshot();
      assertTrue(json.contains("\"enabled\":true"));
      assertTrue(json.contains("\"acquires\":2"));
      assertTrue(json.contains("\"fanOutDedupHits\":1"));
      assertTrue(json.contains("\"digestRefHits\":2"));
      assertTrue(json.contains("\"viewStitchSkips\":1"));

      // Release both viewers and confirm live snapshot reaches acquires == releases without close().
      store.releaseAllForPlayer(p1);
      store.releaseAllForPlayer(p2);
      final QuicksilverShardRouter.FanOutMetricsSnapshot postRelease = router.snapshotFanOutMetrics();
      assertEquals(2L, postRelease.acquires());
      assertEquals(2L, postRelease.releases());
      assertEquals(0, postRelease.activeSharedChunks());
      assertEquals(0, postRelease.activePlayers());
      assertEquals(0, payload.refCnt());
    }
  }

  @Test
  void disabledFanOutStoreReportsDisabledJsonMetricsCleanly() {
    final QuicksilverConfig cfg = config(false);
    try (QuicksilverShardRouter router = new QuicksilverShardRouter(
        cfg,
        (playerId, target, timeoutMs, fallback) -> CompletableFuture.completedFuture(true),
        System::currentTimeMillis
    )) {
      final QuicksilverShardRouter.FanOutMetricsSnapshot snap = router.snapshotFanOutMetrics();
      assertFalse(snap.enabled());
      assertEquals(0L, snap.acquires());
      assertEquals(0L, snap.releases());
      assertTrue(router.formatFanOutMetricsJson().contains("\"enabled\":false"));
    }
  }
}
