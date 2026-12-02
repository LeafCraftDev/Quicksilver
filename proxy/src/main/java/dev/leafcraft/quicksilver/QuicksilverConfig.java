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
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Fail-closed configuration for Quicksilver's built-in GoldLeaf sharding router
 * ({@code quicksilver.toml}, {@code quicksilver-ADR-001}, {@code goldleaf-ADR-036}, {@code S-004}).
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
    boolean chunkFanoutDedupEnabled,
    String clusterSecret,
    long clockSkewMaxMs,
    String proxyId,
    String localeGroup,
    String publicAddress,
    List<String> peerProxies,
    int softPlayerCap,
    double msptSoftCeiling,
    long membershipGossipIntervalMs,
    long shardEvictTimeoutMs,
    boolean globalTabListEnabled,
    Map<String, String> shardToServerGroup
) {

  public static final String DEFAULT_FILE_NAME = "quicksilver.toml";
  public static final String DEFAULT_SERVER_GROUP = "default";
  public static final String DEFAULT_BIND_HOST = "0.0.0.0";
  public static final int DEFAULT_BIND_PORT = 25585;
  public static final long DEFAULT_HANDOFF_COOLDOWN_MS = 1_500L;
  public static final long DEFAULT_GATE_TIMEOUT_MS = 4_000L;
  public static final long DEFAULT_CLOCK_SKEW_MAX_MS = 30_000L;
  public static final String DEFAULT_PROXY_ID = "quicksilver-proxy-0";
  public static final String DEFAULT_LOCALE_GROUP = "global";
  public static final int DEFAULT_SOFT_PLAYER_CAP = 100;
  public static final double DEFAULT_MSPT_SOFT_CEILING = 40.0D;
  public static final long DEFAULT_MEMBERSHIP_GOSSIP_INTERVAL_MS = 2_000L;
  public static final long DEFAULT_SHARD_EVICT_TIMEOUT_MS = 10_000L;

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
    clusterSecret = clusterSecret == null ? "" : clusterSecret;
    if (clockSkewMaxMs <= 0L) {
      throw new IllegalArgumentException(
          "quicksilver.clock-skew-max-ms must be > 0: " + clockSkewMaxMs);
    }
    if (proxyId == null || proxyId.isBlank() || "auto".equalsIgnoreCase(proxyId.trim())) {
      proxyId = DEFAULT_PROXY_ID;
    } else {
      proxyId = proxyId.trim();
    }
    if (localeGroup == null || localeGroup.isBlank()) {
      localeGroup = DEFAULT_LOCALE_GROUP;
    } else {
      localeGroup = localeGroup.trim().toLowerCase(Locale.ROOT);
    }
    publicAddress = publicAddress == null ? "" : publicAddress.trim();
    final List<String> normalizedPeers = new ArrayList<>();
    if (peerProxies != null) {
      for (final String peer : peerProxies) {
        if (peer != null && !peer.isBlank()) {
          normalizedPeers.add(peer.trim());
        }
      }
    }
    peerProxies = List.copyOf(normalizedPeers);
    if (!peerProxies.isEmpty() && clusterSecret.isBlank()) {
      throw new IllegalArgumentException(
          "quicksilver.cluster-secret must not be blank when quicksilver.peer-proxies is non-empty");
    }
    if (softPlayerCap <= 0) {
      throw new IllegalArgumentException(
          "quicksilver.soft-player-cap must be > 0: " + softPlayerCap);
    }
    if (!Double.isFinite(msptSoftCeiling) || msptSoftCeiling <= 0.0D) {
      throw new IllegalArgumentException(
          "quicksilver.mspt-soft-ceiling must be finite and > 0: " + msptSoftCeiling);
    }
    if (membershipGossipIntervalMs <= 0L) {
      throw new IllegalArgumentException(
          "quicksilver.membership-gossip-interval-ms must be > 0: " + membershipGossipIntervalMs);
    }
    if (shardEvictTimeoutMs <= membershipGossipIntervalMs) {
      throw new IllegalArgumentException(
          "quicksilver.shard-evict-timeout-ms (" + shardEvictTimeoutMs
              + ") must be > membership-gossip-interval-ms (" + membershipGossipIntervalMs + ")");
    }
    final Map<String, String> normalizedGroups = new LinkedHashMap<>();
    if (shardToServerGroup != null) {
      for (final Map.Entry<String, String> entry : shardToServerGroup.entrySet()) {
        final String shardId = entry.getKey() == null ? "" : entry.getKey().trim();
        final String group = entry.getValue() == null ? "" : entry.getValue().trim().toLowerCase(Locale.ROOT);
        if (shardId.isEmpty() || group.isEmpty() || group.length() > 32) {
          throw new IllegalArgumentException(
              "quicksilver.shard-to-server-group entries must have non-blank shardId and group (<= 32 chars)");
        }
        normalizedGroups.put(shardId, group);
      }
    }
    shardToServerGroup = Collections.unmodifiableMap(normalizedGroups);
  }

  /**
   * Backward-compatible constructor defaulting {@code globalTabListEnabled} to {@code true} and
   * {@code shardToServerGroup} to empty.
   */
  public QuicksilverConfig(
      final boolean enabled,
      final String bindHost,
      final int bindPort,
      final long handoffCooldownMs,
      final long gateTimeoutMs,
      final boolean fallbackToStandardOnMismatch,
      final String defaultShard,
      final Map<String, String> shardToServer,
      final boolean chunkFanoutDedupEnabled,
      final String clusterSecret,
      final long clockSkewMaxMs,
      final String proxyId,
      final String localeGroup,
      final String publicAddress,
      final List<String> peerProxies,
      final int softPlayerCap,
      final double msptSoftCeiling,
      final long membershipGossipIntervalMs,
      final long shardEvictTimeoutMs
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
        chunkFanoutDedupEnabled,
        clusterSecret,
        clockSkewMaxMs,
        proxyId,
        localeGroup,
        publicAddress,
        peerProxies,
        softPlayerCap,
        msptSoftCeiling,
        membershipGossipIntervalMs,
        shardEvictTimeoutMs,
        true,
        Map.of()
    );
  }

  /**
   * Backward-compatible constructor defaulting multi-proxy and geo-locale fields.
   */
  public QuicksilverConfig(
      final boolean enabled,
      final String bindHost,
      final int bindPort,
      final long handoffCooldownMs,
      final long gateTimeoutMs,
      final boolean fallbackToStandardOnMismatch,
      final String defaultShard,
      final Map<String, String> shardToServer,
      final boolean chunkFanoutDedupEnabled,
      final String clusterSecret,
      final long clockSkewMaxMs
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
        chunkFanoutDedupEnabled,
        clusterSecret,
        clockSkewMaxMs,
        DEFAULT_PROXY_ID,
        DEFAULT_LOCALE_GROUP,
        "",
        List.of(),
        DEFAULT_SOFT_PLAYER_CAP,
        DEFAULT_MSPT_SOFT_CEILING,
        DEFAULT_MEMBERSHIP_GOSSIP_INTERVAL_MS,
        DEFAULT_SHARD_EVICT_TIMEOUT_MS
    );
  }

  /**
   * Backward-compatible constructor defaulting {@code clusterSecret} and {@code clockSkewMaxMs}.
   */
  public QuicksilverConfig(
      final boolean enabled,
      final String bindHost,
      final int bindPort,
      final long handoffCooldownMs,
      final long gateTimeoutMs,
      final boolean fallbackToStandardOnMismatch,
      final String defaultShard,
      final Map<String, String> shardToServer,
      final boolean chunkFanoutDedupEnabled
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
        chunkFanoutDedupEnabled,
        "",
        DEFAULT_CLOCK_SKEW_MAX_MS
    );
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
        false,
        "",
        DEFAULT_CLOCK_SKEW_MAX_MS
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
   * Resolves the configured realm / server group for {@code shardId}, defaulting to
   * {@link #DEFAULT_SERVER_GROUP}.
   *
   * @param shardId GoldLeaf shard identifier
   * @return normalized lowercase server group
   */
  public String resolveServerGroup(final String shardId) {
    Objects.requireNonNull(shardId, "shardId");
    return this.shardToServerGroup.getOrDefault(shardId, DEFAULT_SERVER_GROUP);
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
      final String clusterSecret = fileConfig.getOrElse("cluster-secret", "");
      final Number clockSkewNum =
          fileConfig.getOrElse("clock-skew-max-ms", DEFAULT_CLOCK_SKEW_MAX_MS);
      final String proxyId = fileConfig.getOrElse("proxy-id", DEFAULT_PROXY_ID);
      final String localeGroup = fileConfig.getOrElse("locale-group", DEFAULT_LOCALE_GROUP);
      final String publicAddress = fileConfig.getOrElse("public-address", "");
      final List<String> peerProxies = new ArrayList<>();
      final Object rawPeerProxies = fileConfig.get("peer-proxies");
      if (rawPeerProxies instanceof List<?> list) {
        for (final Object item : list) {
          if (item != null) {
            peerProxies.add(String.valueOf(item));
          }
        }
      }
      final Number softPlayerCapNum =
          fileConfig.getOrElse("soft-player-cap", DEFAULT_SOFT_PLAYER_CAP);
      final Number msptSoftCeilingNum =
          fileConfig.getOrElse("mspt-soft-ceiling", DEFAULT_MSPT_SOFT_CEILING);
      final Number gossipIntervalNum = fileConfig.getOrElse(
          "membership-gossip-interval-ms", DEFAULT_MEMBERSHIP_GOSSIP_INTERVAL_MS);
      final Number evictTimeoutNum =
          fileConfig.getOrElse("shard-evict-timeout-ms", DEFAULT_SHARD_EVICT_TIMEOUT_MS);
      final boolean globalTabListEnabled =
          fileConfig.getOrElse("global-tab-list-enabled", true);

      final Map<String, String> mapping = new LinkedHashMap<>();
      final Object rawMap = fileConfig.get("shard-to-server");
      if (rawMap instanceof CommentedConfig subConfig) {
        for (final CommentedConfig.Entry entry : subConfig.entrySet()) {
          final Object val = entry.getValue();
          mapping.put(entry.getKey(), val == null ? "" : String.valueOf(val));
        }
      }
      final Map<String, String> groupMapping = new LinkedHashMap<>();
      final Object rawGroupMap = fileConfig.get("shard-to-server-group");
      if (rawGroupMap instanceof CommentedConfig subGroupConfig) {
        for (final CommentedConfig.Entry entry : subGroupConfig.entrySet()) {
          final Object val = entry.getValue();
          groupMapping.put(entry.getKey(), val == null ? "" : String.valueOf(val));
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
          chunkFanoutDedupEnabled,
          clusterSecret,
          clockSkewNum.longValue(),
          proxyId,
          localeGroup,
          publicAddress,
          peerProxies,
          softPlayerCapNum.intValue(),
          msptSoftCeilingNum.doubleValue(),
          gossipIntervalNum.longValue(),
          evictTimeoutNum.longValue(),
          globalTabListEnabled,
          groupMapping
      );
    }
  }

  private static String defaultTomlContent() {
    return """
        # Quicksilver native GoldLeaf sharding router configuration (quicksilver-ADR-001, goldleaf-ADR-036).
        # Keep enabled = false for stock Velocity behavior.
        enabled = false
        proxy-id = "auto"
        locale-group = "global"
        bind-host = "0.0.0.0"
        bind-port = 25585
        public-address = ""
        handoff-cooldown-ms = 1500
        gate-timeout-ms = 4000
        fallback-to-standard-on-mismatch = true
        default-shard = ""
        chunk-fanout-dedup-enabled = false
        cluster-secret = ""
        peer-proxies = []
        soft-player-cap = 100
        mspt-soft-ceiling = 40.0
        clock-skew-max-ms = 30000
        membership-gossip-interval-ms = 2000
        shard-evict-timeout-ms = 10000
        global-tab-list-enabled = true

        # Optional explicit GoldLeaf shardId -> Velocity registered server name mapping.
        # Unmapped shard IDs resolve directly to a Velocity server with the same name.
        [shard-to-server]

        # Optional explicit GoldLeaf shardId -> multi-realm server-group mapping (goldleaf-ADR-036 §3.10).
        # Dynamic 0x1D heartbeats also advertise each shard's server-group automatically.
        [shard-to-server-group]
        """;
  }
}
