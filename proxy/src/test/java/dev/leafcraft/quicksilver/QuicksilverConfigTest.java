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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QuicksilverConfigTest {

  @Test
  void loadOrCreateGeneratesDisabledDefaultAndParsesCustomToml(@TempDir final Path tempDir)
      throws IOException {
    final Path configPath = tempDir.resolve("quicksilver.toml");
    final QuicksilverConfig created = QuicksilverConfig.loadOrCreate(configPath);
    assertFalse(created.enabled());
    assertFalse(created.chunkFanoutDedupEnabled());
    assertTrue(Files.exists(configPath));

    Files.writeString(configPath, """
        enabled = true
        bind-host = "127.0.0.1"
        bind-port = 26600
        handoff-cooldown-ms = 500
        gate-timeout-ms = 2500
        fallback-to-standard-on-mismatch = false
        default-shard = "shard-alpha"
        chunk-fanout-dedup-enabled = true

        [shard-to-server]
        shard-alpha = "alpha-backend"
        """, StandardCharsets.UTF_8);

    final QuicksilverConfig loaded = QuicksilverConfig.loadOrCreate(configPath);
    assertTrue(loaded.enabled());
    assertTrue(loaded.chunkFanoutDedupEnabled());
    assertEquals("127.0.0.1", loaded.bindHost());
    assertEquals(26600, loaded.bindPort());
    assertEquals(500L, loaded.handoffCooldownMs());
    assertEquals(2500L, loaded.gateTimeoutMs());
    assertFalse(loaded.fallbackToStandardOnMismatch());
    assertEquals("shard-alpha", loaded.defaultShard());
    assertEquals("alpha-backend", loaded.resolveServerName("shard-alpha"));
    assertEquals("shard-beta", loaded.resolveServerName("shard-beta"));
  }

  @Test
  void rejectsInvalidFieldsFailClosed() {
    assertThrows(IllegalArgumentException.class, () -> new QuicksilverConfig(
        true, "", 25585, 1000L, 4000L, true, "", Map.of()));
    assertThrows(IllegalArgumentException.class, () -> new QuicksilverConfig(
        true, "0.0.0.0", 70_000, 1000L, 4000L, true, "", Map.of()));
    assertThrows(IllegalArgumentException.class, () -> new QuicksilverConfig(
        true, "0.0.0.0", 25585, -1L, 4000L, true, "", Map.of()));
    assertThrows(IllegalArgumentException.class, () -> new QuicksilverConfig(
        true, "0.0.0.0", 25585, 1000L, 0L, true, "", Map.of()));
    assertThrows(IllegalArgumentException.class, () -> new QuicksilverConfig(
        true, "0.0.0.0", 25585, 1000L, 4000L, true, "", Map.of("shard-a", " ")));
  }
}
