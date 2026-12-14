/*
 * Copyright (C) 2019-2023 Velocity Contributors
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

package com.velocitypowered.proxy.connection.backend;

import com.velocitypowered.api.event.connection.PluginMessageEvent;
import com.velocitypowered.api.event.connection.PreTransferEvent;
import com.velocitypowered.api.event.player.CookieRequestEvent;
import com.velocitypowered.api.event.player.CookieStoreEvent;
import com.velocitypowered.api.event.player.PlayerResourcePackStatusEvent;
import com.velocitypowered.api.event.player.ServerResourcePackRemoveEvent;
import com.velocitypowered.api.event.player.ServerResourcePackSendEvent;
import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.proxy.messages.ChannelIdentifier;
import com.velocitypowered.api.proxy.player.ResourcePackInfo;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.connection.MinecraftSessionHandler;
import com.velocitypowered.proxy.connection.client.ClientConfigSessionHandler;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.connection.player.resourcepack.VelocityResourcePackInfo;
import com.velocitypowered.proxy.connection.player.resourcepack.handler.ResourcePackHandler;
import com.velocitypowered.proxy.connection.util.ConnectionMessages;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults;
import com.velocitypowered.proxy.connection.util.ConnectionRequestResults.Impl;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import com.velocitypowered.proxy.protocol.StateRegistry;
import com.velocitypowered.proxy.protocol.netty.MinecraftDecoder;
import com.velocitypowered.proxy.protocol.netty.MinecraftVarintFrameDecoder;
import com.velocitypowered.proxy.protocol.packet.ClientboundCookieRequestPacket;
import com.velocitypowered.proxy.protocol.packet.ClientboundStoreCookiePacket;
import com.velocitypowered.proxy.protocol.packet.DisconnectPacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.PluginMessagePacket;
import com.velocitypowered.proxy.protocol.packet.RemoveResourcePackPacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackRequestPacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackResponsePacket;
import com.velocitypowered.proxy.protocol.packet.TransferPacket;
import com.velocitypowered.proxy.protocol.packet.config.ClientboundCustomReportDetailsPacket;
import com.velocitypowered.proxy.protocol.packet.config.ClientboundServerLinksPacket;
import com.velocitypowered.proxy.protocol.packet.config.CodeOfConductPacket;
import com.velocitypowered.proxy.protocol.packet.config.FinishedUpdatePacket;
import com.velocitypowered.proxy.protocol.packet.config.KnownPacksPacket;
import com.velocitypowered.proxy.protocol.packet.config.RegistrySyncPacket;
import com.velocitypowered.proxy.protocol.packet.config.StartUpdatePacket;
import com.velocitypowered.proxy.protocol.packet.config.TagsUpdatePacket;
import com.velocitypowered.proxy.protocol.util.PluginMessageUtil;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import net.kyori.adventure.key.Key;
import net.kyori.adventure.nbt.BinaryTag;
import net.kyori.adventure.nbt.BinaryTagIO;
import net.kyori.adventure.nbt.ByteArrayBinaryTag;
import net.kyori.adventure.nbt.ByteBinaryTag;
import net.kyori.adventure.nbt.CompoundBinaryTag;
import net.kyori.adventure.nbt.DoubleBinaryTag;
import net.kyori.adventure.nbt.FloatBinaryTag;
import net.kyori.adventure.nbt.IntArrayBinaryTag;
import net.kyori.adventure.nbt.IntBinaryTag;
import net.kyori.adventure.nbt.ListBinaryTag;
import net.kyori.adventure.nbt.LongArrayBinaryTag;
import net.kyori.adventure.nbt.LongBinaryTag;
import net.kyori.adventure.nbt.ShortBinaryTag;
import net.kyori.adventure.nbt.StringBinaryTag;
import net.kyori.adventure.text.Component;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A special session handler that catches "last minute" disconnects. This version is to accommodate
 * 1.20.2+ switching. Yes, some of this is exceptionally stupid.
 */
public class ConfigSessionHandler implements MinecraftSessionHandler {
  private static final boolean BACKPRESSURE_LOG =
      Boolean.getBoolean("velocity.log-server-backpressure");

  private static final Logger logger = LogManager.getLogger(ConfigSessionHandler.class);
  private static final BinaryTagIO.Reader REGISTRY_NBT_READER = BinaryTagIO.reader(4 * 1024 * 1024);
  private final VelocityServer server;
  private final VelocityServerConnection serverConn;
  private final CompletableFuture<Impl> resultFuture;

  private ResourcePackInfo resourcePackToApply;

  private State state;
  private final Map<String, byte[]> registryPacketDigests = new LinkedHashMap<>();

  /**
   * Creates the new transition handler.
   *
   * @param server       the Velocity server instance
   * @param serverConn   the server connection
   * @param resultFuture the result future
   */
  ConfigSessionHandler(VelocityServer server, VelocityServerConnection serverConn,
                       CompletableFuture<Impl> resultFuture) {
    this.server = server;
    this.serverConn = serverConn;
    this.resultFuture = resultFuture;
    this.state = State.START;
  }

  @Override
  public void activated() {
    ConnectedPlayer player = serverConn.getPlayer();
    if (player.getProtocolVersion() == ProtocolVersion.MINECRAFT_1_20_2) {
      resourcePackToApply = player.resourcePackHandler().getFirstAppliedPack();
      player.resourcePackHandler().clearAppliedResourcePacks();
    }
  }

  @Override
  public boolean beforeHandle() {
    if (!serverConn.isActive()) {
      // Obsolete connection
      serverConn.disconnect();
      return true;
    }
    return false;
  }

  @Override
  public boolean handle(StartUpdatePacket packet) {
    serverConn.ensureConnected().write(packet);
    return true;
  }

  @Override
  public boolean handle(TagsUpdatePacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    serverConn.getPlayer().getConnection().write(packet);
    return true;
  }

  @Override
  public boolean handle(ClientboundCustomReportDetailsPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    serverConn.getPlayer().getConnection().write(packet);
    return true;
  }

  @Override
  public boolean handle(ClientboundServerLinksPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    serverConn.getPlayer().getConnection().write(packet);
    return true;
  }

  @Override
  public boolean handle(KeepAlivePacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      serverConn.ensureConnected().write(packet);
      return true;
    }
    serverConn.getPendingPings().put(packet.getRandomId(), System.nanoTime());
    serverConn.getPlayer().getConnection().write(packet);
    return true;
  }

  @Override
  public boolean handle(KnownPacksPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      final KnownPacksPacket cached = serverConn.getPlayer().getKnownPacksPacket();
      logger.debug("[Quicksilver] Seamless KnownPacks for {} -> {} (cached={})",
          serverConn.getPlayer().getUsername(), serverConn.getServerInfo().getName(), cached != null);
      serverConn.ensureConnected().write(cached != null ? cached : packet);
      return true;
    }
    serverConn.getPlayer().getConnection().write(packet);
    return true;
  }

  @Override
  public boolean handle(final ResourcePackRequestPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      final MinecraftConnection smc = serverConn.getConnection();
      if (smc != null) {
        final ResourcePackInfo packInfo = packet.toServerPromptedPack();
        if (serverConn.getPlayer().resourcePackHandler().hasPackAppliedByHash(packInfo.getHash())) {
          smc.write(new ResourcePackResponsePacket(
              packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.ACCEPTED));
          smc.write(new ResourcePackResponsePacket(
              packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.DOWNLOADED));
          smc.write(new ResourcePackResponsePacket(
              packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.SUCCESSFUL));
        } else {
          smc.write(new ResourcePackResponsePacket(
              packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.DECLINED));
        }
      }
      return true;
    }
    final MinecraftConnection playerConnection = serverConn.getPlayer().getConnection();

    final ResourcePackInfo resourcePackInfo = packet.toServerPromptedPack();
    final ServerResourcePackSendEvent event =
        new ServerResourcePackSendEvent(resourcePackInfo, this.serverConn);

    server.getEventManager().fire(event).thenAcceptAsync(serverResourcePackSendEvent -> {
      if (playerConnection.isClosed()) {
        return;
      }
      if (serverResourcePackSendEvent.getResult().isAllowed()) {
        final ResourcePackInfo toSend = serverResourcePackSendEvent.getProvidedResourcePack();
        boolean modifiedPack = false;
        if (toSend != serverResourcePackSendEvent.getReceivedResourcePack()) {
          ((VelocityResourcePackInfo) toSend).setOriginalOrigin(
              ResourcePackInfo.Origin.DOWNSTREAM_SERVER);
          modifiedPack = true;
        }
        if (serverConn.getPlayer().resourcePackHandler().hasPackAppliedByHash(toSend.getHash())) {
          // Do not apply a resource pack that has already been applied
          if (serverConn.getConnection() != null) {
            // We can technically skip these first 2 states, however, for conformity to normal state flow expectations...
            serverConn.getConnection().write(new ResourcePackResponsePacket(
                    packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.ACCEPTED));
            serverConn.getConnection().write(new ResourcePackResponsePacket(
                packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.DOWNLOADED));
            serverConn.getConnection().write(new ResourcePackResponsePacket(
                packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.SUCCESSFUL));
          }
          if (modifiedPack) {
            logger.warn("A plugin has tried to modify a ResourcePack provided by the backend server "
                    + "with a ResourcePack already applied, the applying of the resource pack will be skipped.");
          }
        } else {
          resourcePackToApply = null;
          serverConn.getPlayer().resourcePackHandler().queueResourcePack(toSend);
        }
      } else if (serverConn.getConnection() != null) {
        serverConn.getConnection().write(new ResourcePackResponsePacket(
                packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.DECLINED));
      }
    }, playerConnection.eventLoop()).exceptionally((ex) -> {
      if (serverConn.getConnection() != null) {
        serverConn.getConnection().write(new ResourcePackResponsePacket(
                packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.DECLINED));
      }
      logger.error("Exception while handling resource pack send for {}", playerConnection, ex);
      return null;
    });

    return true;
  }

  @Override
  public boolean handle(RemoveResourcePackPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    final MinecraftConnection playerConnection = this.serverConn.getPlayer().getConnection();

    final ServerResourcePackRemoveEvent event = new ServerResourcePackRemoveEvent(
            packet.getId(), this.serverConn);
    server.getEventManager().fire(event).thenAcceptAsync(serverResourcePackRemoveEvent -> {
      if (playerConnection.isClosed()) {
        return;
      }
      if (serverResourcePackRemoveEvent.getResult().isAllowed()) {
        final ConnectedPlayer player = serverConn.getPlayer();
        final ResourcePackHandler handler = player.resourcePackHandler();
        if (packet.getId() != null) {
          handler.remove(packet.getId());
        } else {
          handler.clearAppliedResourcePacks();
        }
        playerConnection.write(packet);
      }
    }, playerConnection.eventLoop()).exceptionally((ex) -> {
      logger.error("Exception while handling resource pack remove for {}", playerConnection, ex);
      return null;
    });
    return true;
  }

  @Override
  public boolean handle(FinishedUpdatePacket packet) {
    final MinecraftConnection smc = serverConn.ensureConnected();
    final ConnectedPlayer player = serverConn.getPlayer();
    final Map<String, byte[]> targetFingerprints = this.registryPacketDigests.isEmpty()
        ? null : Collections.unmodifiableMap(new LinkedHashMap<>(this.registryPacketDigests));
    serverConn.setRegistryFingerprints(targetFingerprints);

    if (serverConn.isSeamlessTransfer()) {
      final VelocityServerConnection existing = player.getConnectedServer();
      final Map<String, byte[]> originFingerprints =
          resolveOriginRegistryFingerprints(existing, serverConn);
      final List<String> mismatches = findRegistryMismatches(originFingerprints, targetFingerprints);
      if (!mismatches.isEmpty()) {
        logger.warn("[Quicksilver] Registry fingerprint mismatch on seamless transfer for {} -> {} "
                + "(packets={}, mismatched={}); aborting seamless swap for fail-closed fallback",
            player.getUsername(),
            serverConn.getServerInfo().getName(),
            this.registryPacketDigests.size(),
            mismatches);
        serverConn.disconnect();
        resultFuture.complete(ConnectionRequestResults.forDisconnect(
            Component.text("Quicksilver seamless registry mismatch"), serverConn.getServer()));
        return true;
      }
      logger.debug("[Quicksilver] Seamless CONFIG registry parity verified for {} -> {} (packets={}); entering PLAY",
          player.getUsername(), serverConn.getServerInfo().getName(), this.registryPacketDigests.size());
      smc.getChannel().pipeline().get(MinecraftVarintFrameDecoder.class).setState(StateRegistry.PLAY);
      smc.getChannel().pipeline().get(MinecraftDecoder.class).setState(StateRegistry.PLAY);
      smc.write(FinishedUpdatePacket.INSTANCE);
      smc.setActiveSessionHandler(StateRegistry.PLAY,
          new TransitionSessionHandler(server, serverConn, resultFuture));
      return true;
    }

    final ClientConfigSessionHandler configHandler = (ClientConfigSessionHandler) player.getConnection().getActiveSessionHandler();

    smc.getChannel().pipeline().get(MinecraftVarintFrameDecoder.class).setState(StateRegistry.PLAY);
    smc.getChannel().pipeline().get(MinecraftDecoder.class).setState(StateRegistry.PLAY);
    //noinspection DataFlowIssue
    configHandler.handleBackendFinishUpdate(serverConn).thenRunAsync(() -> {
      smc.write(FinishedUpdatePacket.INSTANCE);
      if (serverConn == player.getConnectedServer()) {
        smc.setActiveSessionHandler(StateRegistry.PLAY);
        player.sendPlayerListHeaderAndFooter(player.getPlayerListHeader(), player.getPlayerListFooter());
        // The client cleared the tab list. TODO: Restore changes done via TabList API
        player.getTabList().clearAllSilent();
      } else {
        smc.setActiveSessionHandler(StateRegistry.PLAY, new TransitionSessionHandler(server, serverConn, resultFuture));
      }
      if (player.resourcePackHandler().getFirstAppliedPack() == null && resourcePackToApply != null) {
        player.resourcePackHandler().queueResourcePack(resourcePackToApply);
      }
    }, smc.eventLoop());
    return true;
  }

  @Override
  public boolean handle(DisconnectPacket packet) {
    serverConn.disconnect();
    // If the player receives a DisconnectPacket without a connection to a server in progress,
    // it means that the backend server has kicked the player during reconfiguration
    if (serverConn.getPlayer().getConnectionInFlight() != null) {
      resultFuture.complete(ConnectionRequestResults.forDisconnect(packet, serverConn.getServer()));
    } else {
      serverConn.getPlayer().handleConnectionException(serverConn.getServer(), packet, true);
    }
    return true;
  }

  @Override
  public boolean handle(PluginMessagePacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    if (PluginMessageUtil.isMcBrand(packet)) {
      serverConn.getPlayer().getConnection().write(
          PluginMessageUtil.rewriteMinecraftBrand(packet, server.getVersion(),
              serverConn.getPlayer().getProtocolVersion()));
    } else {
      ChannelIdentifier id = this.server.getChannelRegistrar().getFromId(packet.getChannel());

      if (id == null) {
        serverConn.getPlayer().getConnection().write(packet.retain());
        return true;
      }

      // Handling this stuff async means that we should probably pause
      // the connection while we toss this off into another pool
      byte[] bytes = ByteBufUtil.getBytes(packet.content());
      this.serverConn.getConnection().setAutoReading(false);
      this.server.getEventManager()
          .fire(new PluginMessageEvent(serverConn, serverConn.getPlayer(), id, bytes))
          .thenAcceptAsync(pme -> {
            if (pme.getResult().isAllowed() && !serverConn.getPlayer().getConnection().isClosed()) {
              serverConn.getPlayer().getConnection().write(new PluginMessagePacket(
                  pme.getIdentifier().getId(), Unpooled.wrappedBuffer(bytes)));
            }
            this.serverConn.getConnection().setAutoReading(true);
          },  serverConn.ensureConnected().eventLoop()).exceptionally((ex) -> {
            logger.error("Exception while handling plugin message {}", packet, ex);
            return null;
          });
    }
    return true;
  }

  @Override
  public boolean handle(RegistrySyncPacket packet) {
    final ByteBuf content = packet.content();
    if (content != null && content.isReadable()) {
      final ByteBuf slice = content.slice();
      final String registryId = readRegistryId(slice.slice());
      final ProtocolVersion version = serverConn.getPlayer().getProtocolVersion();
      this.registryPacketDigests.put(registryId, canonicalRegistryDigest(slice, content, version));
    }
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    serverConn.getPlayer().getConnection().write(packet.retain());
    return true;
  }

  @Override
  public boolean handle(TransferPacket packet) {
    final InetSocketAddress originalAddress = packet.address();
    if (originalAddress == null) {
      logger.error("""
          Unexpected nullable address received in TransferPacket \
          from Backend Server in Configuration State""");
      return true;
    }
    this.server.getEventManager()
            .fire(new PreTransferEvent(this.serverConn.getPlayer(), originalAddress))
            .thenAcceptAsync(event -> {
              if (event.getResult().isAllowed()) {
                InetSocketAddress resultedAddress = event.getResult().address();
                if (resultedAddress == null) {
                  resultedAddress = originalAddress;
                }
                serverConn.getPlayer().getConnection().write(new TransferPacket(
                    resultedAddress.getHostString(), resultedAddress.getPort(),
                    packet.properties()));
              }
            }, serverConn.ensureConnected().eventLoop());
    return true;
  }

  @Override
  public boolean handle(ClientboundStoreCookiePacket packet) {
    server.getEventManager()
        .fire(new CookieStoreEvent(serverConn.getPlayer(), packet.getKey(), packet.getPayload()))
        .thenAcceptAsync(event -> {
          if (event.getResult().isAllowed()) {
            final Key resultedKey = event.getResult().getKey() == null
                ? event.getOriginalKey() : event.getResult().getKey();
            final byte[] resultedData = event.getResult().getData() == null
                ? event.getOriginalData() : event.getResult().getData();

            serverConn.getPlayer().getConnection()
                .write(new ClientboundStoreCookiePacket(resultedKey, resultedData));
          }
        }, serverConn.ensureConnected().eventLoop());

    return true;
  }

  @Override
  public boolean handle(ClientboundCookieRequestPacket packet) {
    server.getEventManager().fire(new CookieRequestEvent(serverConn.getPlayer(), packet.getKey()))
        .thenAcceptAsync(event -> {
          if (event.getResult().isAllowed()) {
            final Key resultedKey = event.getResult().getKey() == null
                ? event.getOriginalKey() : event.getResult().getKey();

            serverConn.getPlayer().getConnection().write(new ClientboundCookieRequestPacket(resultedKey));
          }
        }, serverConn.ensureConnected().eventLoop());

    return true;
  }

  @Override
  public boolean handle(CodeOfConductPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return true;
    }
    this.serverConn.getPlayer().getConnection().write(packet.retain());
    return true;
  }

  @Override
  public void disconnected() {
    resultFuture.complete(ConnectionRequestResults.forDisconnect(
        ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR, serverConn.getServer()));
  }

  @Override
  public void handleGeneric(MinecraftPacket packet) {
    if (serverConn.isSeamlessTransfer()) {
      return;
    }
    serverConn.getPlayer().getConnection().write(packet);
  }

  @Override
  public void writabilityChanged() {
    Channel serverChan = serverConn.ensureConnected().getChannel();
    boolean writable = serverChan.isWritable();

    if (BACKPRESSURE_LOG) {
      if (writable) {
        logger.info("{} is writable, will auto-read player connection data", this.serverConn);
      } else {
        logger.info("{} is not writable, not auto-reading player connection data", this.serverConn);
      }
    }

    serverConn.getPlayer().getConnection().setAutoReading(writable);
  }

  private void switchFailure(Throwable cause) {
    logger.error("Unable to switch to new server {} for {}", serverConn.getServerInfo().getName(),
        serverConn.getPlayer().getUsername(), cause);
    serverConn.getPlayer().disconnect(ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR);
    resultFuture.completeExceptionally(cause);
  }

  private static String readRegistryId(final ByteBuf slice) {
    try {
      return ProtocolUtils.readString(slice);
    } catch (final RuntimeException ex) {
      return "unknown-" + slice.readableBytes();
    }
  }

  public static @Nullable Map<String, byte[]> resolveOriginRegistryFingerprints(
      final @Nullable VelocityServerConnection existing,
      final VelocityServerConnection incoming
  ) {
    if (existing != null) {
      return existing.getRegistryFingerprints();
    }
    return incoming != null ? incoming.getOriginRegistryFingerprints() : null;
  }

  public static List<String> findRegistryMismatches(
      final Map<String, byte[]> origin,
      final Map<String, byte[]> target
  ) {
    if (origin == null || target == null) {
      return List.of(origin == null ? "origin=null" : "target=null");
    }
    final List<String> mismatches = new ArrayList<>();
    for (final Map.Entry<String, byte[]> entry : origin.entrySet()) {
      final byte[] other = target.get(entry.getKey());
      if (other == null) {
        mismatches.add("missing:" + entry.getKey());
      } else if (!Arrays.equals(entry.getValue(), other)) {
        mismatches.add(entry.getKey());
      }
    }
    for (final String key : target.keySet()) {
      if (!origin.containsKey(key)) {
        mismatches.add("extra:" + key);
      }
    }
    return mismatches;
  }

  private static byte[] canonicalRegistryDigest(
      final ByteBuf slice,
      final ByteBuf rawContent,
      final ProtocolVersion version
  ) {
    if (version.noLessThan(ProtocolVersion.MINECRAFT_1_20_5)) {
      try {
        final MessageDigest digest = MessageDigest.getInstance("SHA-256");
        final String registryId = ProtocolUtils.readString(slice);
        updateUtf8(digest, registryId);
        final int entryCount = ProtocolUtils.readVarInt(slice);
        updateInt(digest, entryCount);
        for (int i = 0; i < entryCount; i++) {
          final String entryId = ProtocolUtils.readString(slice);
          updateUtf8(digest, entryId);
          final boolean hasData = slice.readBoolean();
          digest.update((byte) (hasData ? 1 : 0));
          if (hasData) {
            final BinaryTag tag = ProtocolUtils.readBinaryTag(slice, version, REGISTRY_NBT_READER);
            updateCanonicalTag(digest, tag);
          }
        }
        return digest.digest();
      } catch (final RuntimeException ex) {
        // Fall back to raw byte hash (fail-closed) if wire format differs unexpectedly.
      } catch (final NoSuchAlgorithmException ex) {
        throw new IllegalStateException("SHA-256 unavailable", ex);
      }
    }
    final byte[] bytes = ByteBufUtil.getBytes(
        rawContent, rawContent.readerIndex(), rawContent.readableBytes(), false);
    return sha256(bytes);
  }

  private static void updateCanonicalTag(final MessageDigest digest, final BinaryTag tag) {
    digest.update(tag.type().id());
    if (tag instanceof CompoundBinaryTag compound) {
      final TreeSet<String> sortedKeys = new TreeSet<>(compound.keySet());
      updateInt(digest, sortedKeys.size());
      for (final String key : sortedKeys) {
        updateUtf8(digest, key);
        final BinaryTag child = compound.get(key);
        if (child != null) {
          updateCanonicalTag(digest, child);
        }
      }
    } else if (tag instanceof ListBinaryTag list) {
      updateInt(digest, list.size());
      for (final BinaryTag element : list) {
        updateCanonicalTag(digest, element);
      }
    } else if (tag instanceof StringBinaryTag str) {
      updateUtf8(digest, str.value());
    } else if (tag instanceof ByteBinaryTag b) {
      digest.update(b.value());
    } else if (tag instanceof ShortBinaryTag s) {
      updateShort(digest, s.value());
    } else if (tag instanceof IntBinaryTag i) {
      updateInt(digest, i.value());
    } else if (tag instanceof LongBinaryTag l) {
      updateLong(digest, l.value());
    } else if (tag instanceof FloatBinaryTag f) {
      updateInt(digest, Float.floatToRawIntBits(f.value()));
    } else if (tag instanceof DoubleBinaryTag d) {
      updateLong(digest, Double.doubleToRawLongBits(d.value()));
    } else if (tag instanceof ByteArrayBinaryTag ba) {
      final byte[] arr = ba.value();
      updateInt(digest, arr.length);
      digest.update(arr);
    } else if (tag instanceof IntArrayBinaryTag ia) {
      final int[] arr = ia.value();
      updateInt(digest, arr.length);
      for (final int v : arr) {
        updateInt(digest, v);
      }
    } else if (tag instanceof LongArrayBinaryTag la) {
      final long[] arr = la.value();
      updateInt(digest, arr.length);
      for (final long v : arr) {
        updateLong(digest, v);
      }
    }
  }

  private static void updateUtf8(final MessageDigest digest, final String value) {
    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    updateInt(digest, bytes.length);
    digest.update(bytes);
  }

  private static void updateShort(final MessageDigest digest, final short value) {
    digest.update((byte) (value >>> 8));
    digest.update((byte) value);
  }

  private static void updateInt(final MessageDigest digest, final int value) {
    digest.update(ByteBuffer.allocate(4).putInt(value).array());
  }

  private static void updateLong(final MessageDigest digest, final long value) {
    digest.update(ByteBuffer.allocate(8).putLong(value).array());
  }

  private static byte[] sha256(final byte[] bytes) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(bytes);
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException("SHA-256 unavailable", ex);
    }
  }

  /**
   * Represents the state of the configuration stage.
   */
  public enum State {
    START, NEGOTIATING, PLUGIN_MESSAGE_INTERRUPT, RESOURCE_PACK_INTERRUPT, COMPLETE
  }
}
