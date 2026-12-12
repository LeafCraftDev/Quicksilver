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

import com.mojang.brigadier.Command;
import com.mojang.brigadier.tree.LiteralCommandNode;
import com.velocitypowered.api.command.BrigadierCommand;
import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.permission.Tristate;
import com.velocitypowered.proxy.VelocityServer;
import java.util.Objects;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.format.NamedTextColor;

/**
 * Built-in {@code /quicksilver} command exposing live runtime {@link QuicksilverChunkFanOutStore}
 * and shard router telemetry without requiring proxy shutdown ({@code quicksilver-ADR-001}).
 */
public final class QuicksilverCommand {

  private static final String PERMISSION_METRICS = "quicksilver.command.metrics";

  private QuicksilverCommand() {
  }

  /**
   * Builds the {@code /quicksilver} Brigadier command tree.
   *
   * @param server active Velocity/Quicksilver proxy server
   * @return registered command
   */
  public static BrigadierCommand create(final VelocityServer server) {
    Objects.requireNonNull(server, "server");

    final LiteralCommandNode<CommandSource> metrics = BrigadierCommand
        .literalArgumentBuilder("metrics")
        .requires(source -> source.getPermissionValue(PERMISSION_METRICS) != Tristate.FALSE)
        .executes(ctx -> executeMetrics(server, ctx.getSource()))
        .build();

    final LiteralCommandNode<CommandSource> status = BrigadierCommand
        .literalArgumentBuilder("status")
        .requires(source -> source.getPermissionValue(PERMISSION_METRICS) != Tristate.FALSE)
        .executes(ctx -> executeMetrics(server, ctx.getSource()))
        .build();

    final LiteralCommandNode<CommandSource> root = BrigadierCommand
        .literalArgumentBuilder("quicksilver")
        .requires(source -> source.getPermissionValue(PERMISSION_METRICS) != Tristate.FALSE)
        .executes(ctx -> executeMetrics(server, ctx.getSource()))
        .then(metrics)
        .then(status)
        .build();

    return new BrigadierCommand(root);
  }

  private static int executeMetrics(final VelocityServer server, final CommandSource source) {
    final QuicksilverShardRouter router = server.getQuicksilverShardRouter();
    if (router == null) {
      final String disabledJson = "{\"routerActive\":false,\"enabled\":false}";
      source.sendMessage(Component.text("[Quicksilver-Metrics] " + disabledJson,
          NamedTextColor.YELLOW));
      return Command.SINGLE_SUCCESS;
    }
    final String json = router.logFanOutMetricsSnapshot();
    source.sendMessage(Component.text("[Quicksilver-Metrics] " + json, NamedTextColor.GREEN));
    return Command.SINGLE_SUCCESS;
  }
}
