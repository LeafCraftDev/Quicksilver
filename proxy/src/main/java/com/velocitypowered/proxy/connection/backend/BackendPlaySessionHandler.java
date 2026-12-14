/*
 * Copyright (C) 2018-2023 Velocity Contributors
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

import static com.velocitypowered.proxy.connection.backend.BungeeCordMessageResponder.getBungeeCordChannel;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.mojang.brigadier.tree.RootCommandNode;
import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.event.command.PlayerAvailableCommandsEvent;
import com.velocitypowered.api.event.connection.PluginMessageEvent;
import com.velocitypowered.api.event.connection.PreTransferEvent;
import com.velocitypowered.api.event.player.CookieRequestEvent;
import com.velocitypowered.api.event.player.CookieStoreEvent;
import com.velocitypowered.api.event.player.PlayerResourcePackStatusEvent;
import com.velocitypowered.api.event.player.ServerResourcePackRemoveEvent;
import com.velocitypowered.api.event.player.ServerResourcePackSendEvent;
import com.velocitypowered.api.event.proxy.ProxyPingEvent;
import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.proxy.messages.ChannelIdentifier;
import com.velocitypowered.api.proxy.player.ResourcePackInfo;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.command.CommandGraphInjector;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.connection.MinecraftSessionHandler;
import com.velocitypowered.proxy.connection.client.ClientPlaySessionHandler;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.connection.player.resourcepack.VelocityResourcePackInfo;
import com.velocitypowered.proxy.connection.player.resourcepack.handler.ResourcePackHandler;
import com.velocitypowered.proxy.connection.util.ConnectionMessages;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import com.velocitypowered.proxy.protocol.StateRegistry;
import com.velocitypowered.proxy.protocol.netty.MinecraftDecoder;
import com.velocitypowered.proxy.protocol.netty.MinecraftVarintFrameDecoder;
import com.velocitypowered.proxy.protocol.packet.AvailableCommandsPacket;
import com.velocitypowered.proxy.protocol.packet.BossBarPacket;
import com.velocitypowered.proxy.protocol.packet.BundleDelimiterPacket;
import com.velocitypowered.proxy.protocol.packet.ClientSettingsPacket;
import com.velocitypowered.proxy.protocol.packet.ClientboundCookieRequestPacket;
import com.velocitypowered.proxy.protocol.packet.ClientboundStoreCookiePacket;
import com.velocitypowered.proxy.protocol.packet.DisconnectPacket;
import com.velocitypowered.proxy.protocol.packet.JoinGamePacket;
import com.velocitypowered.proxy.protocol.packet.KeepAlivePacket;
import com.velocitypowered.proxy.protocol.packet.LegacyPlayerListItemPacket;
import com.velocitypowered.proxy.protocol.packet.PluginMessagePacket;
import com.velocitypowered.proxy.protocol.packet.RemovePlayerInfoPacket;
import com.velocitypowered.proxy.protocol.packet.RemoveResourcePackPacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackRequestPacket;
import com.velocitypowered.proxy.protocol.packet.ResourcePackResponsePacket;
import com.velocitypowered.proxy.protocol.packet.ServerDataPacket;
import com.velocitypowered.proxy.protocol.packet.TabCompleteResponsePacket;
import com.velocitypowered.proxy.protocol.packet.TransferPacket;
import com.velocitypowered.proxy.protocol.packet.UpsertPlayerInfoPacket;
import com.velocitypowered.proxy.protocol.packet.chat.ComponentHolder;
import com.velocitypowered.proxy.protocol.packet.config.StartUpdatePacket;
import com.velocitypowered.proxy.protocol.util.DeferredByteBufHolder;
import com.velocitypowered.proxy.protocol.util.PluginMessageUtil;
import dev.leafcraft.quicksilver.QuicksilverChunkFanOutStore;
import dev.leafcraft.quicksilver.QuicksilverChunkRefCodec;
import dev.leafcraft.quicksilver.QuicksilverEntityFanOutCodec;
import dev.leafcraft.quicksilver.QuicksilverEntityFanOutRouter;
import dev.leafcraft.quicksilver.QuicksilverShardRouter;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.handler.timeout.ReadTimeoutException;
import java.net.InetSocketAddress;
import java.util.regex.Pattern;
import net.kyori.adventure.key.Key;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Handles a connected player.
 */
public class BackendPlaySessionHandler implements MinecraftSessionHandler {

  private static final Pattern PLAUSIBLE_SHA1_HASH = Pattern.compile("^[a-z0-9]{40}$");
  private static final Logger logger = LogManager.getLogger(BackendPlaySessionHandler.class);
  private static final boolean BACKPRESSURE_LOG =
      Boolean.getBoolean("velocity.log-server-backpressure");
  private static final int MAXIMUM_PACKETS_TO_FLUSH =
      Integer.getInteger("velocity.max-packets-per-flush", 8192);
  private static final int LARGE_PACKET_THRESHOLD = 1024 * 128;
  private static final int PACKET_ID_ADD_ENTITY_26_3 = 0x01;
  private static final int PACKET_ID_FORGET_LEVEL_CHUNK_26_3 = 0x26;
  private static final int PACKET_ID_GAME_EVENT_26_3 = 0x27;
  private static final int PACKET_ID_LEVEL_CHUNK_WITH_LIGHT_26_3 = 0x2E;
  private static final int PACKET_ID_REMOVE_ENTITIES_26_3 = 0x4E;
  private static final int PACKET_ID_SET_CHUNK_CACHE_CENTER_26_3 = 0x60;
  private static final int PACKET_ID_SET_CHUNK_CACHE_RADIUS_26_3 = 0x61;
  private static final int PACKET_ID_SET_SIMULATION_DISTANCE_26_3 = 0x71;
  private static final int GAME_EVENT_LEVEL_CHUNKS_LOAD_START = 13;

  private final VelocityServer server;
  private final VelocityServerConnection serverConn;
  private final ClientPlaySessionHandler playerSessionHandler;
  private final MinecraftConnection playerConnection;
  private final BungeeCordMessageResponder bungeecordMessageResponder;
  private boolean exceptionTriggered = false;
  private int packetsFlushed;
  private QuicksilverChunkRefCodec.ChunkRefFrame pendingChunkTag;
  private boolean suppressInitialLevelChunksLoadStart;

  BackendPlaySessionHandler(VelocityServer server, VelocityServerConnection serverConn) {
    this.server = server;
    this.serverConn = serverConn;
    this.playerConnection = serverConn.getPlayer().getConnection();
    this.suppressInitialLevelChunksLoadStart = serverConn.isSeamlessTransfer();

    MinecraftSessionHandler psh = playerConnection.getActiveSessionHandler();
    if (!(psh instanceof ClientPlaySessionHandler)) {
      throw new IllegalStateException(
          "Initializing BackendPlaySessionHandler with no backing client play session handler!");
    }
    this.playerSessionHandler = (ClientPlaySessionHandler) psh;

    this.bungeecordMessageResponder = new BungeeCordMessageResponder(server,
        serverConn.getPlayer());
  }

  @Override
  public void activated() {
    serverConn.getServer().addPlayer(serverConn.getPlayer());

    MinecraftConnection serverMc = serverConn.ensureConnected();
    if (server.getConfiguration().isBungeePluginChannelEnabled()) {
      serverMc.write(PluginMessageUtil.constructChannelsPacket(serverMc.getProtocolVersion(),
          ImmutableList.of(getBungeeCordChannel(serverMc.getProtocolVersion()))
      ));
    }

    final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
    if (qsRouter != null && qsRouter.getGlobalTabListManager() != null) {
      final String serverGroup =
          qsRouter.resolveServerGroupForShard(serverConn.getServerInfo().getName());
      qsRouter.getGlobalTabListManager().onPlayerConnectedToShard(
          serverConn.getPlayer(), serverGroup);
    }
    if (qsRouter != null && qsRouter.getChunkFanOutStore() != null
        && playerConnection.getProtocolVersion().noLessThan(ProtocolVersion.MINECRAFT_26_3)) {
      serverMc.write(new PluginMessagePacket(
          QuicksilverChunkRefCodec.CHANNEL,
          QuicksilverChunkRefCodec.encodeCapabilityHello()
      ));
    }
    if (qsRouter != null && qsRouter.getEntityFanOutRouter() != null
        && playerConnection.getProtocolVersion().noLessThan(ProtocolVersion.MINECRAFT_26_3)) {
      qsRouter.getEntityFanOutRouter().registerConnection(
          serverConn.getServerInfo().getName(),
          serverConn.getPlayer().getUniqueId(),
          playerConnection
      );
      serverMc.write(new PluginMessagePacket(
          QuicksilverEntityFanOutCodec.CHANNEL,
          QuicksilverEntityFanOutCodec.encodeCapabilityHello(
              QuicksilverEntityFanOutCodec.DEFAULT_MAX_WAVE_BYTES, (byte) 0x01)
      ));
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
  public boolean handle(BundleDelimiterPacket bundleDelimiterPacket) {
    serverConn.getPlayer().getBundleHandler().toggleBundleSession();
    return false;
  }

  @Override
  public boolean handle(StartUpdatePacket packet) {
    MinecraftConnection smc = serverConn.ensureConnected();
    smc.setAutoReading(false);
    // Even when not auto reading messages are still decoded. Decode them with the correct state
    smc.getChannel().pipeline().get(MinecraftVarintFrameDecoder.class).setState(StateRegistry.CONFIG);
    smc.getChannel().pipeline().get(MinecraftDecoder.class).setState(StateRegistry.CONFIG);
    serverConn.getPlayer().switchToConfigState();
    return true;
  }

  @Override
  public boolean handle(KeepAlivePacket packet) {
    serverConn.getPendingPings().put(packet.getRandomId(), System.nanoTime());
    return false; // forwards on
  }

  @Override
  public boolean handle(JoinGamePacket packet) {
    // We receive this if the connection is reconfigured
    packet.setOnlineMode(serverConn.getPlayer().isOnlineMode());
    if (playerSessionHandler != null) {
      playerSessionHandler.updateDimensionInfo(packet.getDimension(), packet.getDimensionInfo());
      playerSessionHandler.markAwaitingLevelChunksLoadStart();
      playerSessionHandler.resetClientChunkViewState();
    }
    return false; // forward
  }

  @Override
  public boolean handle(com.velocitypowered.proxy.protocol.packet.RespawnPacket packet) {
    this.suppressInitialLevelChunksLoadStart = false;
    if (playerSessionHandler != null) {
      playerSessionHandler.updateDimensionInfo(packet.getDimension(), packet.getDimensionInfo());
      playerSessionHandler.markAwaitingLevelChunksLoadStart();
      playerSessionHandler.resetClientChunkViewState();
    }
    // The Minecraft client clears its local chunk cache on RespawnPacket; release proxy tracking
    // so subsequent chunks in the new (or respawned) dimension are never suppressed (S-002/S-004).
    final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
    final QuicksilverChunkFanOutStore fanOut =
        qsRouter != null ? qsRouter.getChunkFanOutStore() : null;
    if (fanOut != null) {
      fanOut.releaseAllForPlayer(serverConn.getPlayer().getUniqueId());
    }
    return false; // forward
  }

  @Override
  public boolean handle(ClientSettingsPacket packet) {
    serverConn.ensureConnected().write(packet);
    return true;
  }

  @Override
  public boolean handle(DisconnectPacket packet) {
    serverConn.disconnect();
    serverConn.getPlayer().handleConnectionException(serverConn.getServer(), packet, true);
    return true;
  }

  @Override
  public boolean handle(BossBarPacket packet) {
    if (serverConn.getPlayer().getProtocolVersion().lessThan(ProtocolVersion.MINECRAFT_1_20_2)) {
      if (packet.getAction() == BossBarPacket.ADD) {
        playerSessionHandler.getServerBossBars().add(packet.getUuid());
      } else if (packet.getAction() == BossBarPacket.REMOVE) {
        playerSessionHandler.getServerBossBars().remove(packet.getUuid());
      }
    }
    return false; // forward
  }

  @Override
  public boolean handle(final ResourcePackRequestPacket packet) {
    final ResourcePackInfo.Builder builder = new VelocityResourcePackInfo.BuilderImpl(
        Preconditions.checkNotNull(packet.getUrl()))
        .setId(packet.getId())
        .setPrompt(packet.getPrompt() == null ? null : packet.getPrompt().getComponent())
        .setShouldForce(packet.isRequired())
        .setOrigin(ResourcePackInfo.Origin.DOWNSTREAM_SERVER);

    final String hash = packet.getHash();
    if (hash != null && !hash.isEmpty()) {
      if (PLAUSIBLE_SHA1_HASH.matcher(hash).matches()) {
        builder.setHash(ByteBufUtil.decodeHexDump(hash));
      }
    }

    final ResourcePackInfo resourcePackInfo = builder.build();
    final ServerResourcePackSendEvent event = new ServerResourcePackSendEvent(
            resourcePackInfo, this.serverConn);
    server.getEventManager().fire(event).thenAcceptAsync(serverResourcePackSendEvent -> {
      if (playerConnection.isClosed()) {
        return;
      }
      if (serverResourcePackSendEvent.getResult().isAllowed()) {
        final ResourcePackInfo toSend = serverResourcePackSendEvent.getProvidedResourcePack();
        boolean modifiedPack = false;
        if (toSend != serverResourcePackSendEvent.getReceivedResourcePack()) {
          ((VelocityResourcePackInfo) toSend)
              .setOriginalOrigin(ResourcePackInfo.Origin.DOWNSTREAM_SERVER);
          modifiedPack = true;
        }
        if (serverConn.getPlayer().resourcePackHandler().hasPackAppliedByHash(toSend.getHash())) {
          // Do not apply a resource pack that has already been applied
          if (serverConn.getConnection() != null) {
            serverConn.getConnection().write(new ResourcePackResponsePacket(
                    packet.getId(), packet.getHash(), PlayerResourcePackStatusEvent.Status.ACCEPTED));
            if (serverConn.getConnection().getProtocolVersion().noLessThan(ProtocolVersion.MINECRAFT_1_20_3)) {
              serverConn.getConnection().write(new ResourcePackResponsePacket(
                  packet.getId(), packet.getHash(),
                  PlayerResourcePackStatusEvent.Status.DOWNLOADED));
            }
            serverConn.getConnection().write(new ResourcePackResponsePacket(
                packet.getId(), packet.getHash(),
                PlayerResourcePackStatusEvent.Status.SUCCESSFUL));
          }
          if (modifiedPack) {
            logger.warn("A plugin has tried to modify a ResourcePack provided by the backend server "
                    + "with a ResourcePack already applied, the applying of the resource pack will be skipped.");
          }
        } else {
          serverConn.getPlayer().resourcePackHandler().queueResourcePack(toSend);
        }
      } else if (serverConn.getConnection() != null) {
        serverConn.getConnection().write(new ResourcePackResponsePacket(
            packet.getId(),
            packet.getHash(),
            PlayerResourcePackStatusEvent.Status.DECLINED
        ));
      }
    }, playerConnection.eventLoop()).exceptionally((ex) -> {
      if (serverConn.getConnection() != null) {
        serverConn.getConnection().write(new ResourcePackResponsePacket(
            packet.getId(),
            packet.getHash(),
            PlayerResourcePackStatusEvent.Status.DECLINED
        ));
      }
      logger.error("Exception while handling resource pack send for {}", playerConnection, ex);
      return null;
    });

    return true;
  }

  @Override
  public boolean handle(RemoveResourcePackPacket packet) {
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
  public boolean handle(PluginMessagePacket packet) {
    if (QuicksilverChunkRefCodec.CHANNEL.equals(packet.getChannel())) {
      handleQuicksilverChunkRef(packet);
      return true;
    }
    if (QuicksilverEntityFanOutCodec.CHANNEL.equals(packet.getChannel())) {
      final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
      final QuicksilverEntityFanOutRouter efRouter =
          qsRouter != null ? qsRouter.getEntityFanOutRouter() : null;
      if (efRouter != null) {
        efRouter.handleBackendFrame(serverConn.getServerInfo().getName(), packet.content());
      }
      return true;
    }

    if (bungeecordMessageResponder.process(packet)) {
      return true;
    }

    // Register and unregister packets are simply forwarded to the client as-is.
    if (PluginMessageUtil.isRegister(packet) || PluginMessageUtil.isUnregister(packet)) {
      return false;
    }

    if (PluginMessageUtil.isMcBrand(packet)) {
      PluginMessagePacket rewritten = PluginMessageUtil
              .rewriteMinecraftBrand(packet,
                      server.getVersion(), playerConnection.getProtocolVersion());
      playerConnection.write(rewritten);
      return true;
    }

    if (serverConn.getPhase().handle(serverConn, serverConn.getPlayer(), packet)) {
      // Handled.
      return true;
    }

    ChannelIdentifier id = server.getChannelRegistrar().getFromId(packet.getChannel());
    if (id == null) {
      return false;
    }

    byte[] copy = ByteBufUtil.getBytes(packet.content());
    PluginMessageEvent event = new PluginMessageEvent(serverConn, serverConn.getPlayer(), id, copy);
    server.getEventManager().fire(event).thenAcceptAsync(pme -> {
      if (pme.getResult().isAllowed() && !playerConnection.isClosed()) {
        PluginMessagePacket copied = new PluginMessagePacket(
                packet.getChannel(), Unpooled.wrappedBuffer(copy));
        playerConnection.write(copied);
      }
    }, playerConnection.eventLoop()).exceptionally((ex) -> {
      logger.error("Exception while handling plugin message {}", packet, ex);
      return null;
    });
    return true;
  }

  @Override
  public boolean handle(TabCompleteResponsePacket packet) {
    playerSessionHandler.handleTabCompleteResponse(packet);
    return true;
  }

  @Override
  public boolean handle(LegacyPlayerListItemPacket packet) {
    serverConn.getPlayer().getTabList().processLegacy(packet);
    return false;
  }

  @Override
  public boolean handle(UpsertPlayerInfoPacket packet) {
    serverConn.getPlayer().getTabList().processUpdate(packet);
    return false;
  }

  @Override
  public boolean handle(RemovePlayerInfoPacket packet) {
    final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
    if (qsRouter != null && qsRouter.getGlobalTabListManager() != null) {
      final String serverGroup =
          qsRouter.resolveServerGroupForShard(serverConn.getServerInfo().getName());
      final java.util.List<java.util.UUID> filtered = qsRouter.getGlobalTabListManager()
          .filterBackendRemovals(serverGroup, packet.getProfilesToRemove());
      if (filtered.isEmpty()) {
        return true;
      }
      if (filtered.size() != packet.getProfilesToRemove().size()) {
        packet.setProfilesToRemove(filtered);
      }
    }
    serverConn.getPlayer().getTabList().processRemove(packet);
    return false;
  }

  @Override
  public boolean handle(AvailableCommandsPacket commands) {
    RootCommandNode<CommandSource> rootNode = commands.getRootNode();
    if (server.getConfiguration().isAnnounceProxyCommands()) {
      // Inject commands from the proxy.
      final CommandGraphInjector<CommandSource> injector = server.getCommandManager().getInjector();
      injector.inject(rootNode, serverConn.getPlayer());

      // In 1.21.6 a confirmation prompt was added when executing a command via `run_command` click
      // action if the command is unknown. To prevent this prompt we have to send the command.
      if (this.playerConnection.getProtocolVersion().lessThan(ProtocolVersion.MINECRAFT_1_21_6)) {
        rootNode.removeChildByName("velocity:callback");
      }
    }

    server.getEventManager().fire(
            new PlayerAvailableCommandsEvent(serverConn.getPlayer(), rootNode))
        .thenAcceptAsync(event -> playerConnection.write(commands), playerConnection.eventLoop())
        .exceptionally((ex) -> {
          logger.error("Exception while handling available commands for {}", playerConnection, ex);
          return null;
        });
    return true;
  }

  @Override
  public boolean handle(ServerDataPacket packet) {
    server.getServerListPingHandler().getInitialPing(this.serverConn.getPlayer()).thenComposeAsync(
        ping -> server.getEventManager()
            .fire(new ProxyPingEvent(this.serverConn.getPlayer(), ping)),
        playerConnection.eventLoop()).thenAcceptAsync(pingEvent -> this.playerConnection.write(
            new ServerDataPacket(new ComponentHolder(
                this.serverConn.ensureConnected().getProtocolVersion(),
                pingEvent.getPing().getDescriptionComponent()),
                pingEvent.getPing().getFavicon().orElse(null), packet.isSecureChatEnforced())),
        playerConnection.eventLoop());
    return true;
  }

  @Override
  public boolean handle(TransferPacket packet) {
    final InetSocketAddress originalAddress = packet.address();
    if (originalAddress == null) {
      logger.error("""
          Unexpected nullable address received in TransferPacket \
          from Backend Server in Play State""");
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
            this.playerConnection.write(new TransferPacket(
                resultedAddress.getHostString(), resultedAddress.getPort(),
                packet.properties()));
          }
        }, playerConnection.eventLoop());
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

            playerConnection.write(new ClientboundStoreCookiePacket(resultedKey, resultedData));
          }
        }, playerConnection.eventLoop());

    return true;
  }

  @Override
  public boolean handle(ClientboundCookieRequestPacket packet) {
    server.getEventManager().fire(new CookieRequestEvent(serverConn.getPlayer(), packet.getKey()))
        .thenAcceptAsync(event -> {
          if (event.getResult().isAllowed()) {
            final Key resultedKey = event.getResult().getKey() == null
                ? event.getOriginalKey() : event.getResult().getKey();

            playerConnection.write(new ClientboundCookieRequestPacket(resultedKey));
          }
        }, playerConnection.eventLoop());

    return true;
  }

  @Override
  public void handleGeneric(MinecraftPacket packet) {
    if (packet instanceof PluginMessagePacket pluginMessage) {
      pluginMessage.retain();
    }
    boolean huge = packet instanceof DeferredByteBufHolder def && def.content().readableBytes() > LARGE_PACKET_THRESHOLD;
    playerConnection.delayedWrite(packet);
    if (huge || ++packetsFlushed >= MAXIMUM_PACKETS_TO_FLUSH) {
      playerConnection.flush();
      packetsFlushed = 0;
    }
  }

  private void handleQuicksilverChunkRef(final PluginMessagePacket packet) {
    final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
    final QuicksilverChunkFanOutStore fanOut =
        qsRouter != null ? qsRouter.getChunkFanOutStore() : null;
    if (fanOut == null) {
      return;
    }
    final QuicksilverChunkRefCodec.ChunkRefFrame frame =
        QuicksilverChunkRefCodec.decodeChunkFrame(packet.content());
    if (frame == null) {
      logger.warn(
          "[Quicksilver-ChunkRef S-004] Ignoring malformed quicksilver:chunk_ref frame from {}",
          serverConn.getServerInfo().getName()
      );
      return;
    }
    if (frame.opcode() == QuicksilverChunkRefCodec.OP_CHUNK_TAG) {
      this.pendingChunkTag = frame;
      return;
    }
    if (frame.opcode() == QuicksilverChunkRefCodec.OP_CHUNK_REF) {
      final QuicksilverChunkFanOutStore.ChunkContentKey key =
          new QuicksilverChunkFanOutStore.ChunkContentKey(
              frame.worldId(), frame.chunkX(), frame.chunkZ(), frame.contentHash());
      final QuicksilverChunkFanOutStore.AcquireResult res =
          fanOut.acquireOrReuse(serverConn.getPlayer().getUniqueId(), key, null);
      if (res.alreadyHeldByPlayer()) {
        return;
      }
      if (res.sharedSlice() != null) {
        final boolean huge = res.sharedSlice().readableBytes() > LARGE_PACKET_THRESHOLD;
        playerConnection.delayedWrite(res.sharedSlice());
        if (huge || ++packetsFlushed >= MAXIMUM_PACKETS_TO_FLUSH) {
          playerConnection.flush();
          packetsFlushed = 0;
        }
        return;
      }
      // Digest miss race: request a full chunk resend from the backend shard
      final MinecraftConnection serverMc = serverConn.getConnection();
      if (serverMc != null && !serverMc.isClosed()) {
        serverMc.write(new PluginMessagePacket(
            QuicksilverChunkRefCodec.CHANNEL,
            QuicksilverChunkRefCodec.encodeChunkFrame(
                QuicksilverChunkRefCodec.OP_CHUNK_MISS,
                frame.chunkX(),
                frame.chunkZ(),
                frame.contentHash(),
                frame.worldId()
            )
        ));
      }
    }
  }

  @Override
  public void handleUnknown(ByteBuf buf) {
    final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
    final QuicksilverChunkFanOutStore fanOut =
        qsRouter != null ? qsRouter.getChunkFanOutStore() : null;
    if (buf.isReadable()
        && playerConnection.getProtocolVersion().noLessThan(ProtocolVersion.MINECRAFT_26_3)) {
      final int readerIdx = buf.readerIndex();
      try {
        final int packetId = ProtocolUtils.readVarInt(buf);
        if (packetId == PACKET_ID_GAME_EVENT_26_3 && buf.readableBytes() >= 1) {
          final int eventId = buf.readUnsignedByte();
          buf.readerIndex(readerIdx);
          if (eventId == GAME_EVENT_LEVEL_CHUNKS_LOAD_START) {
            final boolean clientAwaiting = this.playerSessionHandler != null
                && this.playerSessionHandler.isAwaitingLevelChunksLoadStart();
            final boolean suppress = shouldSuppressLevelChunksLoadStart(
                this.suppressInitialLevelChunksLoadStart, clientAwaiting);
            this.suppressInitialLevelChunksLoadStart = false;
            if (suppress) {
              // Suppress vanilla LEVEL_CHUNKS_LOAD_START during seamless same-dimension shard swaps
              // only when the client is NOT currently stuck on ReceivingLevelScreen.
              return;
            }
            if (this.playerSessionHandler != null) {
              this.playerSessionHandler.onLevelChunksLoadStartForwarded();
            }
          }
        } else if (fanOut != null
            && packetId == PACKET_ID_LEVEL_CHUNK_WITH_LIGHT_26_3
            && buf.readableBytes() >= 8) {
          final int chunkX = buf.readInt();
          final int chunkZ = buf.readInt();
          buf.readerIndex(readerIdx);
          final QuicksilverChunkRefCodec.ChunkRefFrame tag = this.pendingChunkTag;
          this.pendingChunkTag = null;
          final String worldId;
          final long contentHash;
          if (tag != null && tag.chunkX() == chunkX && tag.chunkZ() == chunkZ) {
            worldId = tag.worldId();
            contentHash = tag.contentHash();
          } else {
            worldId = resolveCurrentWorldId();
            contentHash = QuicksilverChunkFanOutStore.computeBufHash64(buf);
          }
          final QuicksilverChunkFanOutStore.ChunkContentKey key =
              new QuicksilverChunkFanOutStore.ChunkContentKey(
                  worldId, chunkX, chunkZ, contentHash);
          final QuicksilverChunkFanOutStore.AcquireResult res = fanOut.acquireOrReuse(
              serverConn.getPlayer().getUniqueId(), key, buf);
          if (res.alreadyHeldByPlayer()) {
            return;
          }
          if (res.sharedSlice() != null) {
            final boolean huge = res.sharedSlice().readableBytes() > LARGE_PACKET_THRESHOLD;
            playerConnection.delayedWrite(res.sharedSlice());
            if (huge || ++packetsFlushed >= MAXIMUM_PACKETS_TO_FLUSH) {
              playerConnection.flush();
              packetsFlushed = 0;
            }
            return;
          }
        } else if (fanOut != null
            && packetId == PACKET_ID_FORGET_LEVEL_CHUNK_26_3
            && buf.readableBytes() >= 8) {
          final long packedPos = buf.readLong();
          final int chunkX = (int) packedPos;
          final int chunkZ = (int) (packedPos >> 32);
          buf.readerIndex(readerIdx);
          fanOut.release(serverConn.getPlayer().getUniqueId(), resolveCurrentWorldId(),
              chunkX, chunkZ);
        } else if (packetId == PACKET_ID_ADD_ENTITY_26_3
            && this.playerSessionHandler != null
            && buf.readableBytes() >= 18) {
          final int entityId = ProtocolUtils.readVarInt(buf);
          final java.util.UUID entityUuid = ProtocolUtils.readUuid(buf);
          buf.readerIndex(readerIdx);
          if (server.getPlayer(entityUuid).isEmpty()) {
            this.playerSessionHandler.trackSpawnedNonPlayerEntity(entityId);
          }
        } else if (packetId == PACKET_ID_REMOVE_ENTITIES_26_3
            && this.playerSessionHandler != null
            && buf.readableBytes() >= 1) {
          final int count = ProtocolUtils.readVarInt(buf);
          if (count > 0 && count <= 4_096) {
            for (int i = 0; i < count && buf.isReadable(); i++) {
              this.playerSessionHandler.untrackNonPlayerEntity(ProtocolUtils.readVarInt(buf));
            }
          }
          buf.readerIndex(readerIdx);
        } else if (packetId == PACKET_ID_SET_CHUNK_CACHE_RADIUS_26_3
            && this.playerSessionHandler != null
            && buf.isReadable()) {
          final int radius = ProtocolUtils.readVarInt(buf);
          buf.readerIndex(readerIdx);
          if (!this.playerSessionHandler.shouldForwardChunkCacheRadius(radius)) {
            return;
          }
        } else if (packetId == PACKET_ID_SET_SIMULATION_DISTANCE_26_3
            && this.playerSessionHandler != null
            && buf.isReadable()) {
          final int distance = ProtocolUtils.readVarInt(buf);
          buf.readerIndex(readerIdx);
          if (!this.playerSessionHandler.shouldForwardSimulationDistance(distance)) {
            return;
          }
        } else if (packetId == PACKET_ID_SET_CHUNK_CACHE_CENTER_26_3
            && this.playerSessionHandler != null
            && buf.readableBytes() >= 2) {
          final int centerX = ProtocolUtils.readVarInt(buf);
          final int centerZ = ProtocolUtils.readVarInt(buf);
          buf.readerIndex(readerIdx);
          if (!this.playerSessionHandler.shouldForwardChunkCacheCenter(centerX, centerZ)) {
            return;
          }
          final int knownRadius = this.playerSessionHandler.getLastSentChunkCacheRadius();
          if (fanOut != null && knownRadius > 0) {
            fanOut.evictOutsideView(
                serverConn.getPlayer().getUniqueId(),
                resolveCurrentWorldId(),
                centerX,
                centerZ,
                knownRadius + 1
            );
          }
        } else {
          buf.readerIndex(readerIdx);
        }
      } catch (final RuntimeException ex) {
        buf.readerIndex(readerIdx);
      }
    }
    boolean huge = buf.readableBytes() > LARGE_PACKET_THRESHOLD;
    playerConnection.delayedWrite(buf.retain());
    if (huge || ++packetsFlushed >= MAXIMUM_PACKETS_TO_FLUSH) {
      playerConnection.flush();
      packetsFlushed = 0;
    }
  }

  /**
   * Determines whether an inbound {@code LEVEL_CHUNKS_LOAD_START} (game event 13) packet should be
   * suppressed during a seamless shard swap.
   *
   * <p>Suppression is only safe when the client is already in-world ({@code !clientAwaiting}). If
   * a prior non-seamless switch or dimension change left the client on {@code ReceivingLevelScreen}
   * before a seamless bounce-back arrived, the packet MUST be forwarded so the client closes the
   * loading screen.</p>
   *
   * @param suppressInitialForConn whether this backend connection is a seamless transfer
   * @param clientAwaiting         whether the client still awaits {@code LEVEL_CHUNKS_LOAD_START}
   * @return {@code true} if safe to suppress, {@code false} if it must be forwarded
   */
  public static boolean shouldSuppressLevelChunksLoadStart(
      final boolean suppressInitialForConn,
      final boolean clientAwaiting
  ) {
    return suppressInitialForConn && !clientAwaiting;
  }

  private String resolveCurrentWorldId() {
    if (playerSessionHandler != null) {
      final String dim = playerSessionHandler.getCurrentDimensionId();
      if (dim != null && !dim.isBlank()) {
        return dim;
      }
    }
    return "minecraft:overworld";
  }

  @Override
  public void readCompleted() {
    playerConnection.flush();
    packetsFlushed = 0;
  }

  @Override
  public void exception(Throwable throwable) {
    exceptionTriggered = true;
    serverConn.getPlayer().handleConnectionException(serverConn.getServer(), throwable,
        !(throwable instanceof ReadTimeoutException));
  }

  public VelocityServer getServer() {
    return server;
  }

  @Override
  public void disconnected() {
    serverConn.getServer().removePlayer(serverConn.getPlayer());
    final QuicksilverShardRouter qsRouterDisc = server.getQuicksilverShardRouter();
    if (qsRouterDisc != null && qsRouterDisc.getEntityFanOutRouter() != null) {
      qsRouterDisc.getEntityFanOutRouter().unregisterViewerFromShard(
          serverConn.getServerInfo().getName(),
          serverConn.getPlayer().getUniqueId()
      );
    }
    if (!serverConn.isGracefulDisconnect()) {
      final QuicksilverShardRouter qsRouter = server.getQuicksilverShardRouter();
      final QuicksilverChunkFanOutStore fanOut =
          qsRouter != null ? qsRouter.getChunkFanOutStore() : null;
      if (fanOut != null) {
        fanOut.releaseAllForPlayer(serverConn.getPlayer().getUniqueId());
      }
    }
    if (!serverConn.isGracefulDisconnect() && !exceptionTriggered) {
      if (server.getConfiguration().isFailoverOnUnexpectedServerDisconnect()) {
        serverConn.getPlayer().handleConnectionException(serverConn.getServer(),
            DisconnectPacket.create(ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR,
                serverConn.getPlayer().getProtocolVersion(),
                    serverConn.getPlayer().getConnection().getState()), true);
      } else {
        serverConn.getPlayer().disconnect(ConnectionMessages.INTERNAL_SERVER_CONNECTION_ERROR);
      }
    }
  }

  @Override
  public void writabilityChanged() {
    Channel serverChan = serverConn.ensureConnected().getChannel();
    boolean writable = serverChan.isWritable();

    if (BACKPRESSURE_LOG) {
      if (writable) {
        logger.info("{} is not writable, not auto-reading player connection data", this.serverConn);
      } else {
        logger.info("{} is writable, will auto-read player connection data", this.serverConn);
      }
    }

    playerConnection.setAutoReading(writable);
  }
}
