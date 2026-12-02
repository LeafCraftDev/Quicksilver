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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class QuicksilverLshdCodecTest {

  @Test
  void leaseSyncRoundTripMatchesGoldLeafWireFormat() throws IOException {
    final QuicksilverLshdCodec.LeaseSync lease = new QuicksilverLshdCodec.LeaseSync(
        "minecraft:overworld", 4, -7, "shard-west", 42L, 9_999_999L);
    final byte[] encoded = QuicksilverLshdCodec.encodeLeaseSync(lease);

    assertEquals(QuicksilverLshdCodec.FRAME_LEASE_SYNC, QuicksilverLshdCodec.peekFrameType(encoded));
    assertEquals(lease, QuicksilverLshdCodec.decodeLeaseSync(encoded));
  }

  @Test
  void playerHandoffRoundTripMatchesGoldLeafWireFormat() throws IOException {
    final UUID playerId = UUID.fromString("12345678-1234-5678-9abc-def012345678");
    final QuicksilverLshdCodec.PlayerHandoff handoff = new QuicksilverLshdCodec.PlayerHandoff(
        "minecraft:the_nether", playerId, "shard-east", "shard-west", 128, -64);
    final byte[] encoded = QuicksilverLshdCodec.encodePlayerHandoff(handoff);

    assertEquals(QuicksilverLshdCodec.FRAME_PLAYER_HANDOFF,
        QuicksilverLshdCodec.peekFrameType(encoded));
    assertEquals(handoff, QuicksilverLshdCodec.decodePlayerHandoff(encoded));
  }

  @Test
  void rejectsMalformedHeadersWrongTypeAndTrailingBytesFailClosed() {
    assertThrows(IOException.class, () -> QuicksilverLshdCodec.peekFrameType(new byte[3]));

    final byte[] badMagic = new byte[] {0x00, 0x01, 0x02, 0x03, 0x01, 0x13};
    assertThrows(IOException.class, () -> QuicksilverLshdCodec.peekFrameType(badMagic));

    final byte[] badVersion = new byte[] {'L', 'S', 'H', 'D', 0x02, 0x13};
    assertThrows(IOException.class, () -> QuicksilverLshdCodec.peekFrameType(badVersion));

    final byte[] leaseBytes = QuicksilverLshdCodec.encodeLeaseSync(
        new QuicksilverLshdCodec.LeaseSync("minecraft:overworld", 1, 2, "shard-a", 1L, 0L));
    assertThrows(IOException.class, () -> QuicksilverLshdCodec.decodePlayerHandoff(leaseBytes));

    final byte[] trailing = Arrays.copyOf(leaseBytes, leaseBytes.length + 1);
    assertThrows(IOException.class, () -> QuicksilverLshdCodec.decodeLeaseSync(trailing));
  }

  @Test
  void shardHeartbeatLoadRoundTripAndHmacFailClosed() throws IOException {
    final QuicksilverLshdCodec.ShardHeartbeatLoad hb = new QuicksilverLshdCodec.ShardHeartbeatLoad(
        "shard-a", "na-east", "10.0.0.2", 25565, "10.0.0.2", 25590,
        2L, 11L, 14_000, 21_000, 30, 4, 32_768L, 1_000, 100, 40_000,
        QuicksilverLshdCodec.NODE_FLAG_DRAINING, 200_000L);
    final byte[] encoded = QuicksilverLshdCodec.encodeShardHeartbeatLoad(hb, "qs-secret");

    assertEquals(QuicksilverLshdCodec.FRAME_SHARD_HEARTBEAT_LOAD,
        QuicksilverLshdCodec.peekFrameType(encoded));
    final QuicksilverLshdCodec.ShardHeartbeatLoad decoded =
        QuicksilverLshdCodec.decodeShardHeartbeatLoad(encoded, "qs-secret");
    assertEquals(hb, decoded);

    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeShardHeartbeatLoad(encoded, "wrong-secret"));

    final byte[] tampered = encoded.clone();
    tampered[tampered.length - 1] ^= 0x33;
    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeShardHeartbeatLoad(tampered, "qs-secret"));
  }

  @Test
  void clusterMembershipSyncRoundTripAndHmacFailClosed() throws IOException {
    final UUID dupPlayer = UUID.randomUUID();
    final QuicksilverLshdCodec.ClusterMembershipSync sync =
        new QuicksilverLshdCodec.ClusterMembershipSync(
            "proxy-eu-1",
            4L,
            9L,
            42,
            300_000L,
            List.of(new QuicksilverLshdCodec.ShardMemberRecord(
                "shard-eu-1", "eu-central", "10.0.1.5", 25565, "10.0.1.5", 25590,
                1_500, QuicksilverLshdCodec.MEMBER_STATE_ACTIVE, 299_500L)),
            List.of(new QuicksilverLshdCodec.ProxyMemberRecord(
                "proxy-eu-1", "eu-central", "10.0.1.1", 25585, "eu.example.com", 25565,
                42, QuicksilverLshdCodec.MEMBER_STATE_ACTIVE, 300_000L)),
            List.of(new QuicksilverLshdCodec.DuplicateKickNotice(
                dupPlayer, "proxy-eu-1", 299_900L))
        );
    final byte[] encoded = QuicksilverLshdCodec.encodeClusterMembershipSync(sync, "mesh-secret");

    assertEquals(QuicksilverLshdCodec.FRAME_CLUSTER_MEMBERSHIP_SYNC,
        QuicksilverLshdCodec.peekFrameType(encoded));
    assertEquals(sync, QuicksilverLshdCodec.decodeClusterMembershipSync(encoded, "mesh-secret"));

    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeClusterMembershipSync(encoded, "wrong-secret"));

    final byte[] tampered = encoded.clone();
    tampered[tampered.length - 2] ^= 0x55;
    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeClusterMembershipSync(tampered, "mesh-secret"));
  }

  @Test
  void crowdOffloadSyncRoundTripAndHmacFailClosed() throws IOException {
    final QuicksilverLshdCodec.CrowdOffloadSync sync = new QuicksilverLshdCodec.CrowdOffloadSync(
        "minecraft:overworld",
        2,
        -3,
        "shard-primary",
        7L,
        80,
        500_000L,
        List.of("shard-offload-1", "shard-offload-2"),
        QuicksilverLshdCodec.TOPOLOGY_STAR_AGGREGATOR,
        "",
        0,
        400_000L
    );
    final byte[] encoded = QuicksilverLshdCodec.encodeCrowdOffloadSync(sync, "crowd-secret");

    assertEquals(QuicksilverLshdCodec.FRAME_CROWD_OFFLOAD_SYNC,
        QuicksilverLshdCodec.peekFrameType(encoded));
    assertEquals(sync, QuicksilverLshdCodec.decodeCrowdOffloadSync(encoded, "crowd-secret"));

    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeCrowdOffloadSync(encoded, "wrong-secret"));

    final byte[] tampered = encoded.clone();
    tampered[tampered.length - 1] ^= 0x2A;
    assertThrows(IOException.class,
        () -> QuicksilverLshdCodec.decodeCrowdOffloadSync(tampered, "crowd-secret"));
  }
}
