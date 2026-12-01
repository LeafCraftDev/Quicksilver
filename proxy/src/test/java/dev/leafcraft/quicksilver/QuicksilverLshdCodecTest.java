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
}
