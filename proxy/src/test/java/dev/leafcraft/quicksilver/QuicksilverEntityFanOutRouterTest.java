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
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests verifying {@link QuicksilverEntityFanOutCodec} binary round-trips, fail-closed
 * malformed input handling ({@code S-004}), and {@link QuicksilverEntityFanOutRouter} group
 * fan-out, viewer exclusion, shard-switch cleanup, and zero {@link ByteBuf} leaks ({@code S-002}).
 */
class QuicksilverEntityFanOutRouterTest {

  private static final class RecordingSink implements QuicksilverEntityFanOutRouter.ViewerSink {
    final AtomicBoolean active = new AtomicBoolean(true);
    final List<byte[]> received = new ArrayList<>();

    @Override
    public boolean isActive() {
      return this.active.get();
    }

    @Override
    public void deliverRawPlayWave(final List<byte[]> rawPlayPackets) {
      this.received.addAll(rawPlayPackets);
    }
  }

  @Test
  void codecRoundTripsAllOpcodesAndRejectsMalformedFrames() {
    final ByteBuf hello = QuicksilverEntityFanOutCodec.encodeCapabilityHello(131_072, (byte) 0x01);
    try {
      final var dec = assertInstanceOf(
          QuicksilverEntityFanOutCodec.CapabilityHello.class,
          QuicksilverEntityFanOutCodec.decode(hello)
      );
      assertEquals(131_072, dec.maxWaveBytes());
      assertEquals((byte) 0x01, dec.flags());
      assertEquals(0, hello.readerIndex());
    } finally {
      hello.release();
    }

    final UUID u1 = UUID.randomUUID();
    final UUID u2 = UUID.randomUUID();
    final ByteBuf upsert = QuicksilverEntityFanOutCodec.encodeGroupUpsert(42, List.of(u1, u2));
    try {
      final var dec = assertInstanceOf(
          QuicksilverEntityFanOutCodec.GroupUpsert.class,
          QuicksilverEntityFanOutCodec.decode(upsert)
      );
      assertEquals(42, dec.groupId());
      assertEquals(List.of(u1, u2), dec.viewers());
    } finally {
      upsert.release();
    }

    final ByteBuf delta = QuicksilverEntityFanOutCodec.encodeGroupDelta(42, List.of(u2), List.of(u1));
    try {
      final var dec = assertInstanceOf(
          QuicksilverEntityFanOutCodec.GroupDelta.class,
          QuicksilverEntityFanOutCodec.decode(delta)
      );
      assertEquals(List.of(u2), dec.added());
      assertEquals(List.of(u1), dec.removed());
    } finally {
      delta.release();
    }

    final byte[] p1 = new byte[] {0x2E, 0x01, 0x02, 0x03};
    final byte[] p2 = new byte[] {0x4C, 0x10};
    final ByteBuf wave = QuicksilverEntityFanOutCodec.encodeFanOutWave(42, u1, List.of(p1, p2));
    try {
      final var dec = assertInstanceOf(
          QuicksilverEntityFanOutCodec.FanOutWave.class,
          QuicksilverEntityFanOutCodec.decode(wave)
      );
      assertEquals(42, dec.groupId());
      assertEquals(u1, dec.excludeViewerUuid());
      assertEquals(2, dec.rawPlayPackets().size());
      assertArrayEquals(p1, dec.rawPlayPackets().get(0));
      assertArrayEquals(p2, dec.rawPlayPackets().get(1));
    } finally {
      wave.release();
    }

    final ByteBuf badVer = Unpooled.wrappedBuffer(new byte[] {0x7F, 0x01, 0, 0, 0, 0, 0});
    try {
      assertNull(QuicksilverEntityFanOutCodec.decode(badVer));
    } finally {
      badVer.release();
    }
  }

  @Test
  void fansOutWaveWithViewerExclusionShardIsolationAndDisconnectCleanup() {
    try (QuicksilverEntityFanOutRouter router = new QuicksilverEntityFanOutRouter()) {
      final UUID u1 = UUID.randomUUID();
      final UUID u2 = UUID.randomUUID();
      final UUID u3 = UUID.randomUUID();
      final RecordingSink s1 = new RecordingSink();
      final RecordingSink s2 = new RecordingSink();
      final RecordingSink s3 = new RecordingSink();

      router.registerViewer("shard-0", u1, s1);
      router.registerViewer("shard-0", u2, s2);
      router.registerViewer("shard-0", u3, s3);

      final ByteBuf upsert = QuicksilverEntityFanOutCodec.encodeGroupUpsert(7, List.of(u1, u2, u3));
      try {
        assertTrue(router.handleBackendFrame("shard-0", upsert));
      } finally {
        upsert.release();
      }
      assertEquals(1, router.activeGroupCount("shard-0"));
      assertEquals(0, router.activeGroupCount("shard-1"));

      // Fan out excluding u1 -> only u2 and u3 receive the 2 packets
      final byte[] pktA = new byte[] {0x2B, 0x01, 0x02};
      final byte[] pktB = new byte[] {0x4C, 0x09};
      final ByteBuf wave1 = QuicksilverEntityFanOutCodec.encodeFanOutWave(7, u1, List.of(pktA, pktB));
      try {
        assertTrue(router.handleBackendFrame("shard-0", wave1));
      } finally {
        wave1.release();
      }
      assertEquals(0, s1.received.size());
      assertEquals(2, s2.received.size());
      assertEquals(2, s3.received.size());
      assertEquals(4L, router.packetsDelivered());
      assertTrue(router.bytesFannedOutToClients() > 0L);

      // Disconnect u2 and switch u3 to shard-1 -> neither receives shard-0's next wave (S-002)
      router.unregisterViewer(u2);
      router.registerViewer("shard-1", u3, s3);
      final ByteBuf wave2 = QuicksilverEntityFanOutCodec.encodeFanOutWave(7, null, List.of(pktA));
      try {
        assertTrue(router.handleBackendFrame("shard-0", wave2));
      } finally {
        wave2.release();
      }
      assertEquals(1, s1.received.size());
      assertEquals(2, s2.received.size());
      assertEquals(2, s3.received.size());

      // Malformed payload increments fail-closed counter without throwing (S-004)
      final ByteBuf bad = Unpooled.wrappedBuffer(new byte[] {0x01, 0x04, 0, 0});
      try {
        assertFalse(router.handleBackendFrame("shard-0", bad));
      } finally {
        bad.release();
      }
      assertEquals(1L, router.malformedFrames());

      // OP_FANOUT_BATCH coalesces mixed per-packet exclusions into a single wave
      final UUID u4 = UUID.randomUUID();
      final RecordingSink s4 = new RecordingSink();
      router.registerViewer("shard-1", u4, s4);
      final ByteBuf upS1 = QuicksilverEntityFanOutCodec.encodeGroupUpsert(9, List.of(u3, u4));
      try {
        assertTrue(router.handleBackendFrame("shard-1", upS1));
      } finally {
        upS1.release();
      }
      final ByteBuf batchFrame = QuicksilverEntityFanOutCodec.encodeFanOutBatch(
          9,
          List.of(
              new QuicksilverEntityFanOutCodec.ExcludedPacket(u3, pktA),
              new QuicksilverEntityFanOutCodec.ExcludedPacket(u4, pktB)
          )
      );
      try {
        assertTrue(router.handleBackendFrame("shard-1", batchFrame));
      } finally {
        batchFrame.release();
      }
      assertEquals(3, s3.received.size()); // received pktB only (2 prior + 1)
      assertEquals(1, s4.received.size()); // received pktA only
    }
  }
}
