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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class QuicksilverChunkFanOutStoreTest {

  @Test
  void fiftyViewersShareSingleRetainedBufAndReleaseDeterministicallyToZeroRefCnt() {
    final ByteBuf originBuf = Unpooled.buffer(64);
    for (int i = 0; i < 64; i++) {
      originBuf.writeByte(i ^ 0x5A);
    }
    final long hash = QuicksilverChunkFanOutStore.computeBufHash64(originBuf);
    final QuicksilverChunkFanOutStore.ChunkContentKey key =
        new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", 4, -2, hash);

    final List<UUID> viewers = new ArrayList<>();
    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      for (int i = 0; i < 50; i++) {
        final UUID playerId = UUID.randomUUID();
        viewers.add(playerId);
        final EmbeddedChannel ch = new EmbeddedChannel();
        final QuicksilverChunkFanOutStore.AcquireResult res =
            store.acquireOrReuse(playerId, key, i == 0 ? originBuf : null);
        assertFalse(res.alreadyHeldByPlayer());
        assertNotNull(res.sharedSlice());
        assertTrue(ch.writeOutbound(res.sharedSlice()));
        final ByteBuf flushed = ch.readOutbound();
        assertNotNull(flushed);
        assertEquals(64, flushed.readableBytes());
        flushed.release();
        ch.finishAndReleaseAll();
      }

      // Origin caller releases its own reference; store holds exactly 1 reference for all 50 viewers
      originBuf.release();
      assertEquals(1, originBuf.refCnt(), "Store must retain exactly 1 shared ByteBuf across 50 viewers");
      assertEquals(1, store.activeSharedChunkCount());
      assertEquals(50, store.activePlayerCount());
      assertEquals(49L, store.fanOutDedupHits());

      // View-stitching skip: transferring player already holding identical hash skips resend
      final UUID transferringPlayer = viewers.get(0);
      assertTrue(store.hasPlayerChunk(transferringPlayer, key));
      final QuicksilverChunkFanOutStore.AcquireResult stitchRes =
          store.acquireOrReuse(transferringPlayer, key, null);
      assertTrue(stitchRes.alreadyHeldByPlayer());
      assertNull(stitchRes.sharedSlice());
      assertEquals(1L, store.viewStitchSkips());

      // Release 25 viewers via ForgetLevelChunk (duplicate forget is idempotent, no double-release)
      for (int i = 0; i < 25; i++) {
        assertTrue(store.release(viewers.get(i), "minecraft:overworld", 4, -2));
        assertFalse(store.release(viewers.get(i), "minecraft:overworld", 4, -2),
            "Duplicate ForgetLevelChunk release must be idempotent");
      }
      assertEquals(1, originBuf.refCnt(), "Shared ByteBuf stays alive while 25 viewers remain");

      // Release remaining 25 viewers via disconnect / dimension switch (duplicate call is idempotent)
      for (int i = 25; i < 50; i++) {
        assertEquals(1, store.releaseAllForPlayer(viewers.get(i)));
        assertEquals(0, store.releaseAllForPlayer(viewers.get(i)),
            "Double-disconnect releaseAllForPlayer must be idempotent");
      }

      assertEquals(0, store.activeSharedChunkCount());
      assertEquals(0, store.activePlayerCount());
      assertEquals(0, originBuf.refCnt(), "ByteBuf refCnt must drop to 0 immediately at viewerCount == 0 (S-002)");
    }
  }

  @Test
  void chunkReplacementReleasesOldVersionImmediatelyWhenUnreferenced() {
    final ByteBuf v1 = Unpooled.wrappedBuffer(new byte[]{1, 2, 3, 4});
    final ByteBuf v2 = Unpooled.wrappedBuffer(new byte[]{5, 6, 7, 8});
    final UUID playerId = UUID.randomUUID();
    final var keyV1 = new QuicksilverChunkFanOutStore.ChunkContentKey(
        "minecraft:overworld", 0, 0, QuicksilverChunkFanOutStore.computeBufHash64(v1));
    final var keyV2 = new QuicksilverChunkFanOutStore.ChunkContentKey(
        "minecraft:overworld", 0, 0, QuicksilverChunkFanOutStore.computeBufHash64(v2));

    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      final var res1 = store.acquireOrReuse(playerId, keyV1, v1);
      assertNotNull(res1.sharedSlice());
      res1.sharedSlice().release();
      v1.release();
      assertEquals(1, v1.refCnt());

      final var res2 = store.acquireOrReuse(playerId, keyV2, v2);
      assertNotNull(res2.sharedSlice());
      res2.sharedSlice().release();
      v2.release();

      assertEquals(0, v1.refCnt(), "Replaced chunk version must be freed immediately");
      assertEquals(1, v2.refCnt());
      assertEquals(1, store.activeSharedChunkCount());
    }
    assertEquals(0, v2.refCnt(), "close() must release all remaining shared ByteBufs (S-002)");
  }

  @Test
  void chunkRefCodecRoundTripsAndRejectsMalformedFramesAndTracksDigestRefMetrics() {
    final ByteBuf hello = QuicksilverChunkRefCodec.encodeCapabilityHello();
    assertEquals(2, hello.readableBytes());
    assertEquals(QuicksilverChunkRefCodec.PROTOCOL_VERSION, hello.getByte(0));
    assertEquals(QuicksilverChunkRefCodec.OP_CAPABILITY_HELLO, hello.getByte(1));
    hello.release();

    final long digest = 0x1234_5678_9ABC_DEF0L;
    final ByteBuf refBuf = QuicksilverChunkRefCodec.encodeChunkFrame(
        QuicksilverChunkRefCodec.OP_CHUNK_REF, -7, 14, digest, "minecraft:overworld");
    final QuicksilverChunkRefCodec.ChunkRefFrame decoded =
        QuicksilverChunkRefCodec.decodeChunkFrame(refBuf);
    assertNotNull(decoded);
    assertEquals(QuicksilverChunkRefCodec.OP_CHUNK_REF, decoded.opcode());
    assertEquals(-7, decoded.chunkX());
    assertEquals(14, decoded.chunkZ());
    assertEquals(digest, decoded.contentHash());
    assertEquals("minecraft:overworld", decoded.worldId());
    assertEquals(0, refBuf.readerIndex(), "decodeChunkFrame must not mutate readerIndex");
    refBuf.release();

    // Malformed: wrong version, truncated, or trailing garbage -> fail-closed null (S-004)
    final ByteBuf badVer = Unpooled.wrappedBuffer(new byte[]{0x02, 0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 'a'});
    assertNull(QuicksilverChunkRefCodec.decodeChunkFrame(badVer));
    badVer.release();

    final ByteBuf truncated = Unpooled.wrappedBuffer(new byte[]{0x01, 0x03, 0, 0});
    assertNull(QuicksilverChunkRefCodec.decodeChunkFrame(truncated));
    truncated.release();

    // Digest-ref hit + miss counters on QuicksilverChunkFanOutStore
    final UUID p1 = UUID.randomUUID();
    final UUID p2 = UUID.randomUUID();
    final ByteBuf payload = Unpooled.wrappedBuffer(new byte[]{9, 8, 7, 6, 5, 4, 3, 2, 1, 0});
    final var key = new QuicksilverChunkFanOutStore.ChunkContentKey("minecraft:overworld", -7, 14, digest);
    try (QuicksilverChunkFanOutStore store = new QuicksilverChunkFanOutStore()) {
      final var miss = store.acquireOrReuse(p2, key, null);
      assertFalse(miss.alreadyHeldByPlayer());
      assertNull(miss.sharedSlice());
      assertEquals(1L, store.digestRefMisses());

      final var initial = store.acquireOrReuse(p1, key, payload);
      assertNotNull(initial.sharedSlice());
      initial.sharedSlice().release();

      final var hit = store.acquireOrReuse(p2, key, null);
      assertFalse(hit.alreadyHeldByPlayer());
      assertNotNull(hit.sharedSlice());
      hit.sharedSlice().release();
      assertEquals(1L, store.digestRefHits());
      assertEquals(1L, store.fanOutDedupHits());
    }
    payload.release();
  }
}
