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

import com.electronwill.nightconfig.core.CommentedConfig;
import com.electronwill.nightconfig.core.file.CommentedFileConfig;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Fail-closed configuration for Quicksilver's built-in GoldLeaf sharding router
 * ({@code quicksilver.toml}, {@code quicksilver-ADR-001}, {@code S-004}).
 *
 * <p>Defaults to {@code enabled = false} so Quicksilver behaves identically to stock Velocity
 * unless an operator explicitly enables GoldLeaf sharding.</p>
 */
public record QuicksilverConfig(
    boolean enabled,
    String bindHost,
    int bindPort,
    long handoffCooldownMs,
    long gateTimeoutMs,
    boolean fallbackToStandardOnMismatch,
    String defaultShard,
    Map<String, String> shardToServer,
    boolean chunkFanoutDedupEnabled
) {

  public static final String DEFAULT_FILE_NAME = "quicksilver.toml";
  public static final String DEFAULT_BIND_HOST = "0.0.0.0";
  public static final int DEFAULT_BIND_PORT = 25585;
  public static final long DEFAULT_HANDOFF_COOLDOWN_MS = 1_500L;
  public static final long DEFAULT_GATE_TIMEOUT_MS = 4_000L;

  /**
   * Canonical constructor enforcing fail-closed invariants ({@code S-004}).
   */
  public QuicksilverConfig {
    if (bindHost == null || bindHost.isBlank()) {
      throw new IllegalArgumentException("quicksilver.bind-host must not be blank");
    }
    if (bindPort < 0 || bindPort > 65_535) {
      throw new IllegalArgumentException("quicksilver.bind-port out of range [0, 65535]: " + bindPort);
    }
    if (handoffCooldownMs < 0L) {
      throw new IllegalArgumentException("quicksilver.handoff-cooldown-ms must be >= 0: " + handoffCooldownMs);
    }
    if (gateTimeoutMs <= 0L) {
      throw new IllegalArgumentException("quicksilver.gate-timeout-ms must be > 0: " + gateTimeoutMs);
    }
    defaultShard = defaultShard == null ? "" : defaultShard.trim();
    final Map<String, String> normalized = new LinkedHashMap<>();
    if (shardToServer != null) {
      for (final Map.Entry<String, String> entry : shardToServer.entrySet()) {
        final String shardId = entry.getKey() == null ? "" : entry.getKey().trim();
        final String serverName = entry.getValue() == null ? "" : entry.getValue().trim();
        if (shardId.isEmpty() || serverName.isEmpty()) {
          throw new IllegalArgumentException(
              "quicksilver.shard-to-server entries must have non-blank shardId and serverName");
        }
        normalized.put(shardId, serverName);
      }
    }
    shardToServer = Collections.unmodifiableMap(normalized);
  }

  /**
   * Backward-compatible constructor defaulting {@code chunkFanoutDedupEnabled} to {@code false}.
   */
  public QuicksilverConfig(
      final boolean enabled,
      final String bindHost,
      final int bindPort,
      final long handoffCooldownMs,
      final long gateTimeoutMs,
      final boolean fallbackToStandardOnMismatch,
      final String defaultShard,
      final Map<String, String> shardToServer
  ) {
    this(
        enabled,
        bindHost,
        bindPort,
        handoffCooldownMs,
        gateTimeoutMs,
        fallbackToStandardOnMismatch,
        defaultShard,
        shardToServer,
        false
    );
  }

  /**
   * Returns a disabled default configuration with zero runtime overhead.
   *
   * @return disabled default configuration
   */
  public static QuicksilverConfig disabledDefault() {
    return new QuicksilverConfig(
        false,
        DEFAULT_BIND_HOST,
        DEFAULT_BIND_PORT,
        DEFAULT_HANDOFF_COOLDOWN_MS,
        DEFAULT_GATE_TIMEOUT_MS,
        true,
        "",
        Map.of(),
        false
    );
  }

  /**
   * Resolves a GoldLeaf shard ID to its configured Velocity server name, defaulting to the shard
   * ID itself when no explicit alias is configured.
   *
   * @param shardId GoldLeaf shard identifier
   * @return target Velocity registered server name
   */
  public String resolveServerName(final String shardId) {
    Objects.requireNonNull(shardId, "shardId");
    return this.shardToServer.getOrDefault(shardId, shardId);
  }

  /**
   * Loads {@code quicksilver.toml} from {@code path}, creating a commented default file (with
   * {@code enabled = false}) if it does not yet exist.
   *
   * @param path path to {@code quicksilver.toml}
   * @return validated configuration
   * @throws IOException if reading or writing the config file fails
   */
  public static QuicksilverConfig loadOrCreate(final Path path) throws IOException {
    Objects.requireNonNull(path, "path");
    if (!Files.exists(path)) {
      if (path.getParent() != null) {
        Files.createDirectories(path.getParent());
      }
      Files.writeString(path, defaultTomlContent(), StandardCharsets.UTF_8);
      return disabledDefault();
    }
    try (CommentedFileConfig fileConfig = CommentedFileConfig.builder(path).build()) {
      fileConfig.load();
      final boolean enabled = fileConfig.getOrElse("enabled", false);
      final String bindHost = fileConfig.getOrElse("bind-host", DEFAULT_BIND_HOST);
      final Number bindPortNum = fileConfig.getOrElse("bind-port", DEFAULT_BIND_PORT);
      final Number cooldownNum = fileConfig.getOrElse("handoff-cooldown-ms", DEFAULT_HANDOFF_COOLDOWN_MS);
      final Number gateTimeoutNum = fileConfig.getOrElse("gate-timeout-ms", DEFAULT_GATE_TIMEOUT_MS);
      final boolean fallback = fileConfig.getOrElse("fallback-to-standard-on-mismatch", true);
      final String defaultShard = fileConfig.getOrElse("default-shard", "");
      final boolean chunkFanoutDedupEnabled =
          fileConfig.getOrElse("chunk-fanout-dedup-enabled", false);

      final Map<String, String> mapping = new LinkedHashMap<>();
      final Object rawMap = fileConfig.get("shard-to-server");
      if (rawMap instanceof CommentedConfig subConfig) {
        for (final CommentedConfig.Entry entry : subConfig.entrySet()) {
          final Object val = entry.getValue();
          mapping.put(entry.getKey(), val == null ? "" : String.valueOf(val));
        }
      }
      return new QuicksilverConfig(
          enabled,
          bindHost,
          bindPortNum.intValue(),
          cooldownNum.longValue(),
          gateTimeoutNum.longValue(),
          fallback,
          defaultShard,
          mapping,
          chunkFanoutDedupEnabled
      );
    }
  }

  private static String defaultTomlContent() {
    return """
        # Quicksilver native GoldLeaf sharding router configuration (quicksilver-ADR-001).
        # Keep enabled = false for stock Velocity behavior.
        enabled = false
        bind-host = "0.0.0.0"
        bind-port = 25585
        handoff-cooldown-ms = 1500
        gate-timeout-ms = 4000
        fallback-to-standard-on-mismatch = true
        default-shard = ""
        chunk-fanout-dedup-enabled = false

        # Optional explicit GoldLeaf shardId -> Velocity registered server name mapping.
        # Unmapped shard IDs resolve directly to a Velocity server with the same name.
        [shard-to-server]
        """;
  }
}
