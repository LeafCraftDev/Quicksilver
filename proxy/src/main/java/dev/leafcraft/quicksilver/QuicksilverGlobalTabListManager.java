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

import com.velocitypowered.api.util.GameProfile;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.packet.RemovePlayerInfoPacket;
import com.velocitypowered.proxy.protocol.packet.UpsertPlayerInfoPacket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Proxy-owned unified global tab list manager scoped by multi-realm {@code serverGroup}
 * ({@code goldleaf-ADR-036} A.7, §3.10, {@code S-002}).
 *
 * <p>Keeps every connected player's tab list synchronized across primary, border, and crowd-offload
 * shards within the same {@code serverGroup}, and suppresses conflicting backend
 * {@link RemovePlayerInfoPacket} removals during seamless shard transfers so players never flicker
 * out of the tab list.</p>
 */
public final class QuicksilverGlobalTabListManager {

  private static final EnumSet<UpsertPlayerInfoPacket.Action> FULL_ADD_ACTIONS = EnumSet.of(
      UpsertPlayerInfoPacket.Action.ADD_PLAYER,
      UpsertPlayerInfoPacket.Action.UPDATE_GAME_MODE,
      UpsertPlayerInfoPacket.Action.UPDATE_LISTED,
      UpsertPlayerInfoPacket.Action.UPDATE_LATENCY
  );

  /**
   * Delivery seam for sending player-info packets to a player's client connection (wired to
   * {@link ConnectedPlayer#getConnection()} in production and injectable in unit tests).
   */
  @FunctionalInterface
  public interface PacketSink {
    void send(MinecraftPacket packet);
  }

  /**
   * Snapshot of a player tracked in the proxy-owned global tab list.
   */
  public record GlobalTabEntry(
      UUID playerId,
      GameProfile profile,
      String serverGroup,
      int latency,
      int gameMode,
      boolean listed,
      PacketSink sink
  ) {
  }

  private final ConcurrentHashMap<UUID, GlobalTabEntry> onlinePlayers = new ConcurrentHashMap<>();

  /**
   * Registers or moves a live {@link ConnectedPlayer} into {@code serverGroup}.
   */
  public void onPlayerConnectedToShard(
      final ConnectedPlayer player,
      final @Nullable String serverGroup
  ) {
    Objects.requireNonNull(player, "player");
    final int latency = (int) Math.max(0L, Math.min(Integer.MAX_VALUE, player.getPing()));
    this.onPlayerJoinedGroup(
        player.getUniqueId(),
        player.getGameProfile(),
        serverGroup,
        latency,
        0,
        packet -> {
          if (!player.getConnection().isClosed()) {
            player.getConnection().write(packet);
          }
        }
    );
  }

  /**
   * Registers or moves a player into {@code serverGroup}, pushing the full group roster to the
   * joining player and broadcasting their entry to peers in the same {@code serverGroup}.
   */
  public void onPlayerJoinedGroup(
      final UUID playerId,
      final GameProfile profile,
      final @Nullable String serverGroup,
      final int latency,
      final int gameMode,
      final PacketSink sink
  ) {
    Objects.requireNonNull(playerId, "playerId");
    Objects.requireNonNull(profile, "profile");
    Objects.requireNonNull(sink, "sink");
    final String normGroup = normalizeGroup(serverGroup);
    final GlobalTabEntry nextEntry = new GlobalTabEntry(
        playerId, profile, normGroup, Math.max(0, latency), gameMode, true, sink);
    final GlobalTabEntry previous = this.onlinePlayers.put(playerId, nextEntry);

    // If moving between different realms/server-groups, remove from old group and clear old peers.
    if (previous != null && !previous.serverGroup().equals(normGroup)) {
      final List<UUID> oldPeersToRemoveFromMover = new ArrayList<>();
      final RemovePlayerInfoPacket removeMover = new RemovePlayerInfoPacket(List.of(playerId));
      for (final GlobalTabEntry peer : this.onlinePlayers.values()) {
        if (!peer.playerId().equals(playerId)
            && previous.serverGroup().equals(peer.serverGroup())) {
          peer.sink().send(removeMover);
          oldPeersToRemoveFromMover.add(peer.playerId());
        }
      }
      if (!oldPeersToRemoveFromMover.isEmpty()) {
        sink.send(new RemovePlayerInfoPacket(oldPeersToRemoveFromMover));
      }
    }

    // Send full roster of peers in normGroup to the joining/switching player.
    final List<UpsertPlayerInfoPacket.Entry> peerEntries = new ArrayList<>();
    final UpsertPlayerInfoPacket selfBroadcast =
        new UpsertPlayerInfoPacket(EnumSet.copyOf(FULL_ADD_ACTIONS), List.of(toPacketEntry(nextEntry)));
    for (final GlobalTabEntry peer : this.onlinePlayers.values()) {
      if (!normGroup.equals(peer.serverGroup())) {
        continue;
      }
      peerEntries.add(toPacketEntry(peer));
      if (!peer.playerId().equals(playerId)) {
        peer.sink().send(selfBroadcast);
      }
    }
    if (!peerEntries.isEmpty()) {
      sink.send(new UpsertPlayerInfoPacket(EnumSet.copyOf(FULL_ADD_ACTIONS), peerEntries));
    }
  }

  /**
   * Removes a player on full proxy disconnect and notifies all remaining players in their
   * {@code serverGroup} ({@code S-002}).
   */
  public void onPlayerDisconnected(final UUID playerId) {
    if (playerId == null) {
      return;
    }
    final GlobalTabEntry removed = this.onlinePlayers.remove(playerId);
    if (removed == null) {
      return;
    }
    final RemovePlayerInfoPacket removePacket = new RemovePlayerInfoPacket(List.of(playerId));
    for (final GlobalTabEntry peer : this.onlinePlayers.values()) {
      if (removed.serverGroup().equals(peer.serverGroup())) {
        peer.sink().send(removePacket);
      }
    }
  }

  /**
   * Filters a backend {@link RemovePlayerInfoPacket}'s UUID list so players who are still online
   * in {@code serverGroup} (e.g., on another shard or mid-seamless-handoff) are NOT removed from
   * the client's tab list.
   *
   * @param serverGroup       active server group of the observing player
   * @param profilesToRemove  UUIDs the backend server requested to remove
   * @return filtered list of UUIDs that are safe to remove (empty if all were suppressed)
   */
  public List<UUID> filterBackendRemovals(
      final @Nullable String serverGroup,
      final Collection<UUID> profilesToRemove
  ) {
    if (profilesToRemove == null || profilesToRemove.isEmpty()) {
      return List.of();
    }
    final String normGroup = normalizeGroup(serverGroup);
    final List<UUID> allowed = new ArrayList<>(profilesToRemove.size());
    for (final UUID id : profilesToRemove) {
      final GlobalTabEntry tracked = this.onlinePlayers.get(id);
      if (tracked == null || !normGroup.equals(tracked.serverGroup())) {
        allowed.add(id);
      }
    }
    return allowed;
  }

  /**
   * Returns the number of online players currently tracked across all server groups.
   */
  public int trackedPlayerCount() {
    return this.onlinePlayers.size();
  }

  /**
   * Returns the number of online players currently tracked in {@code serverGroup}.
   */
  public int trackedPlayerCount(final @Nullable String serverGroup) {
    final String normGroup = normalizeGroup(serverGroup);
    int count = 0;
    for (final GlobalTabEntry entry : this.onlinePlayers.values()) {
      if (normGroup.equals(entry.serverGroup())) {
        count++;
      }
    }
    return count;
  }

  /**
   * Clears all tracked state on router shutdown ({@code S-002}).
   */
  public void clear() {
    this.onlinePlayers.clear();
  }

  private static UpsertPlayerInfoPacket.Entry toPacketEntry(final GlobalTabEntry entry) {
    final UpsertPlayerInfoPacket.Entry pktEntry = new UpsertPlayerInfoPacket.Entry(entry.playerId());
    pktEntry.setProfile(entry.profile());
    pktEntry.setListed(entry.listed());
    pktEntry.setLatency(entry.latency());
    pktEntry.setGameMode(entry.gameMode());
    return pktEntry;
  }

  private static String normalizeGroup(final @Nullable String raw) {
    if (raw == null || raw.isBlank()) {
      return QuicksilverConfig.DEFAULT_SERVER_GROUP;
    }
    return raw.trim().toLowerCase(Locale.ROOT);
  }
}
