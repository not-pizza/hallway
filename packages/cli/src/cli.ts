#!/usr/bin/env node
import { existsSync } from "node:fs";
import { homedir, hostname } from "node:os";
import { join } from "node:path";
import { createRoomInvite, parseRoomInvite } from "@hallway/p2p";
import {
  formatInboundMessage,
  type EndpointMode,
  type EndpointStatus,
} from "@hallway/protocol";
import {
  DEFAULT_P2P_PORT,
  getConfigPath,
  loadConfig,
  loadIdentity,
  loadOrCreateIdentity,
  saveConfig,
} from "./config.js";
import {
  ensureBackgroundDaemon,
  getRunningDaemonStatus,
  resolveClient,
  startForegroundDaemon,
  stopBackgroundDaemon,
} from "./daemon.js";
import { MCP_SERVER_VERSION, runMcpServer } from "./mcp.js";
import { renderMcpConfigSnippet } from "./mcp-config.js";
import { runWatch, type WatchAdapter } from "./watch.js";

function parseArgs(argv: string[]): {
  positionals: string[];
  flags: Record<string, string | boolean>;
} {
  const positionals: string[] = [];
  const flags: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg.startsWith("--")) {
      const eq = arg.indexOf("=");
      if (eq !== -1) {
        flags[arg.slice(2, eq)] = arg.slice(eq + 1);
      } else {
        const key = arg.slice(2);
        const next = argv[i + 1];
        if (next !== undefined && !next.startsWith("--")) {
          flags[key] = next;
          i++;
        } else {
          flags[key] = true;
        }
      }
    } else {
      positionals.push(arg);
    }
  }
  return { positionals, flags };
}

function flagStr(flags: Record<string, string | boolean>, key: string): string | undefined {
  const v = flags[key];
  return typeof v === "string" ? v : undefined;
}

function flagBool(flags: Record<string, string | boolean>, key: string): boolean {
  return flags[key] === true || flags[key] === "true" || flags[key] === "1";
}

function usage(): string {
  return `hallway — cross-person coding agent messaging

Usage:
  Zero-admin P2P (WebRTC — no server needed):
    hallway room create [--name <team>] [--handle <you>] [--signaling <urls>] [--ice <urls>]
    hallway room join <hlw_room_...> [--handle <you>]
    hallway room show [--json]
    hallway room leave
    hallway peers [--json]
    hallway daemon [start | stop | status | run]

  Agents & messaging (works in both P2P and Relay mode):
    hallway whoami [--json]
    hallway config [show | set url <url> | set token <token> | set mode <p2p|relay>]
    hallway agents [--owner <handle>] [--q <query>] [--online] [--json]
    hallway advertise <slug> --title <title> [--desc <text>] [--allow <a,b|*>]
                      [--mode ask-only|collaborate] [--status idle|working]
                      [--agent-kind <kind>] [--project <name>] [--branch <name>]
    hallway unadvertise <slug>
    hallway status <slug> <idle|working|waiting-on-human|offline> [--note <text>]
    hallway send <owner/slug> <message> [--from <owner/slug>] [--conv <id>] [--wait [sec]] [--json]
    hallway reply <message-id> <message> [--from <owner/slug>] [--json]
    hallway inbox <slug-or-owner/slug> [--after <seq>] [--all] [--ack] [--json]
    hallway approvals [--endpoint <owner/slug>] [--json]
    hallway approve <message-id> [--allow-user]
    hallway reject <message-id>
    hallway conv <conversation-id> [--extend <turns>] [--json]
    hallway audit [--limit <n>] [--json]
    hallway watch <slug-or-owner/slug> --adapter <codex|exec|stdout> [--thread <id>] [--exec <cmd>] [--mode ask-only|collaborate]
    hallway mcp [--endpoint <owner/slug>] [--mode ask-only|collaborate] [--channel]
    hallway doctor [--json]
    hallway mcp-config [--client <claude-code|cursor|claude-desktop|codex|vscode|json>] [--channel] [--endpoint <slug>]
    hallway --version

Environment overrides:
  HALLWAY_URL       Relay URL (forces relay mode; overrides P2P config)
  HALLWAY_TOKEN     Optional bearer token
  HALLWAY_DEV_USER  Dev handle (only if relay enables HALLWAY_ALLOW_DEV_AUTH=1)
`;
}

async function resolveFullEndpoint(
  client: Awaited<ReturnType<typeof resolveClient>>["client"],
  slugOrFull: string,
): Promise<string> {
  if (slugOrFull.includes("/")) return slugOrFull;
  const me = await client.whoami();
  return `${me.handle}/${slugOrFull}`;
}

async function main() {
  const argv = process.argv.slice(2);
  const cmd = argv[0];
  if (!cmd || cmd === "-h" || cmd === "--help" || cmd === "help") {
    console.log(usage());
    return;
  }
  if (cmd === "-v" || cmd === "--version" || cmd === "version") {
    console.log(`hallway ${MCP_SERVER_VERSION}`);
    return;
  }

  const { positionals, flags } = parseArgs(argv.slice(1));
  const asJson = flagBool(flags, "json");

  // Commands that don't require starting/connecting to a daemon or relay first
  if (cmd === "mcp-config") {
    const targetClient = (flagStr(flags, "client") ?? "all").toLowerCase();
    const localBin = join(homedir(), ".local", "bin", "hallway");
    const command = flagStr(flags, "command") ?? (existsSync(localBin) ? localBin : "hallway");
    console.log(
      renderMcpConfigSnippet({
        client: targetClient,
        command,
        endpoint: flagStr(flags, "endpoint"),
        channel: flagBool(flags, "channel"),
        url: flagStr(flags, "url"),
      }),
    );
    return;
  }

  if (cmd === "config") {
    const sub = positionals[0] ?? "show";
    const cfg = loadConfig();
    if (sub === "show") {
      console.log(JSON.stringify(cfg, null, 2));
      return;
    }
    if (sub === "set") {
      const key = positionals[1];
      const val = positionals[2];
      if (!key || !val) {
        throw new Error("Usage: hallway config set <url|token|mode> <value>");
      }
      if (key === "url") {
        cfg.url = val;
        cfg.mode = "relay";
      } else if (key === "token") {
        cfg.token = val;
      } else if (key === "mode") {
        if (val !== "p2p" && val !== "relay") {
          throw new Error(`Invalid mode "${val}" — expected "p2p" or "relay"`);
        }
        cfg.mode = val;
      } else {
        throw new Error(`Unknown config key: ${key}`);
      }
      saveConfig(cfg);
      console.log(`Saved ${key}.`);
      return;
    }
    throw new Error(`Unknown config subcommand: ${sub}`);
  }

  if (cmd === "room") {
    const sub = positionals[0] ?? "show";
    if (sub === "create") {
      const name = flagStr(flags, "name") ?? positionals[1] ?? "my-team";
      const handleArg = flagStr(flags, "handle");
      const signalingRaw = flagStr(flags, "signaling");
      const iceRaw = flagStr(flags, "ice");
      const portArg = flagStr(flags, "port");
      const signaling = signalingRaw
        ? signalingRaw.split(",").map((s) => s.trim()).filter(Boolean)
        : undefined;
      const iceServers = iceRaw
        ? iceRaw.split(",").map((s) => s.trim()).filter(Boolean)
        : undefined;

      const identity = loadOrCreateIdentity(handleArg);
      const { payload, inviteCode, keys } = createRoomInvite({
        name,
        signaling,
        iceServers,
      });

      const cfg = loadConfig();
      cfg.mode = "p2p";
      const parsedPort = portArg !== undefined ? Number(portArg) : undefined;
      cfg.p2p = {
        roomName: payload.name,
        inviteCode,
        port:
          parsedPort !== undefined && Number.isFinite(parsedPort)
            ? parsedPort
            : cfg.p2p?.port ?? DEFAULT_P2P_PORT,
      };
      saveConfig(cfg);

      await stopBackgroundDaemon();
      const daemon = flagBool(flags, "no-daemon") ? null : await ensureBackgroundDaemon();

      if (asJson) {
        console.log(
          JSON.stringify(
            {
              roomName: payload.name,
              roomId: keys.roomId,
              inviteCode,
              handle: identity.handle,
              peerId: identity.peerId,
              daemon,
            },
            null,
            2,
          ),
        );
        return;
      }

      console.log(`Created P2P room "${payload.name}" as ${identity.handle} (peer=${identity.peerId})`);
      if (daemon) {
        console.log(`Local P2P daemon running on ${daemon.url} (pid=${daemon.pid})`);
      }
      console.log("");
      console.log("Share this invite command with teammates (zero server/admin needed):");
      console.log(`  hallway room join ${inviteCode} --handle <their-name>`);
      console.log("");
      console.log("Wire up your MCP client:");
      console.log("  hallway mcp-config");
      return;
    }

    if (sub === "join") {
      const inviteCode = positionals[1];
      if (!inviteCode) {
        throw new Error("Usage: hallway room join <hlw_room_...> [--handle <your-name>]");
      }
      const { payload, keys } = parseRoomInvite(inviteCode);
      const identity = loadOrCreateIdentity(flagStr(flags, "handle"));
      const portArg = flagStr(flags, "port");

      const cfg = loadConfig();
      cfg.mode = "p2p";
      const parsedPort = portArg !== undefined ? Number(portArg) : undefined;
      cfg.p2p = {
        roomName: payload.name,
        inviteCode: inviteCode.trim(),
        port:
          parsedPort !== undefined && Number.isFinite(parsedPort)
            ? parsedPort
            : cfg.p2p?.port ?? DEFAULT_P2P_PORT,
      };
      saveConfig(cfg);

      await stopBackgroundDaemon();
      const daemon = flagBool(flags, "no-daemon") ? null : await ensureBackgroundDaemon();

      if (asJson) {
        console.log(
          JSON.stringify(
            {
              roomName: payload.name,
              roomId: keys.roomId,
              handle: identity.handle,
              peerId: identity.peerId,
              daemon,
            },
            null,
            2,
          ),
        );
        return;
      }

      console.log(`Joined P2P room "${payload.name}" as ${identity.handle} (peer=${identity.peerId})`);
      if (daemon) {
        console.log(`Local P2P daemon running on ${daemon.url} (pid=${daemon.pid})`);
      }
      console.log("Discover teammates with `hallway peers` or `hallway agents`, or wire up MCP with `hallway mcp-config`.");
      return;
    }

    if (sub === "show") {
      const cfg = loadConfig();
      const identity = loadIdentity();
      const running = await getRunningDaemonStatus();
      const info = {
        mode: cfg.mode ?? "relay",
        roomName: cfg.p2p?.roomName ?? null,
        inviteCode: cfg.p2p?.inviteCode ?? null,
        handle: identity?.handle ?? null,
        peerId: identity?.peerId ?? null,
        daemonRunning: Boolean(running),
        connectedPeers: running?.status.connectedPeers ?? [],
      };
      if (asJson) {
        console.log(JSON.stringify(info, null, 2));
        return;
      }
      if (!cfg.p2p) {
        console.log(`No P2P room configured (current mode: ${cfg.mode ?? "relay"}).`);
        console.log("Run `hallway room create --name <team>` or `hallway room join <invite-code>`.");
        return;
      }
      console.log(`Room:    ${cfg.p2p.roomName}`);
      console.log(`Handle:  ${identity?.handle ?? "(not set)"} (peer=${identity?.peerId ?? "-"})`);
      console.log(`Daemon:  ${running ? `running on ${running.state.url} (pid=${running.state.pid})` : "stopped (auto-starts on demand)"}`);
      console.log(`Peers:   ${running ? running.status.connectedPeers.map((p) => `${p.handle} (${p.peerId})`).join(", ") || "none connected yet" : "-"}`);
      console.log(`Invite:  ${cfg.p2p.inviteCode}`);
      return;
    }

    if (sub === "leave") {
      await stopBackgroundDaemon();
      const cfg = loadConfig();
      delete cfg.p2p;
      cfg.mode = "relay";
      saveConfig(cfg);
      console.log("Left P2P room and stopped local daemon.");
      return;
    }

    throw new Error(`Unknown room subcommand: ${sub}. Expected create, join, show, or leave.`);
  }

  if (cmd === "daemon") {
    const sub = positionals[0] ?? "status";
    if (sub === "run") {
      const portArg = flagStr(flags, "port");
      const node = await startForegroundDaemon({
        port: portArg ? Number(portArg) : undefined,
        logToStderr: true,
      });
      console.error(
        `[hallway-p2p] room="${node.roomName}" handle=${node.identity.handle} peer=${node.identity.peerId} listening on ${node.url}`,
      );
      await new Promise<void>((resolve) => {
        const shutdown = async () => {
          await node.close();
          resolve();
        };
        process.once("SIGINT", () => void shutdown());
        process.once("SIGTERM", () => void shutdown());
      });
      return;
    }

    if (sub === "start") {
      const state = await ensureBackgroundDaemon();
      if (asJson) console.log(JSON.stringify(state, null, 2));
      else console.log(`Hallway P2P daemon running on ${state.url} (pid=${state.pid}, room=${state.roomName})`);
      return;
    }

    if (sub === "stop") {
      const stopped = await stopBackgroundDaemon();
      console.log(stopped ? "Stopped Hallway P2P daemon." : "No running Hallway P2P daemon.");
      return;
    }

    if (sub === "status") {
      const running = await getRunningDaemonStatus();
      if (asJson) {
        console.log(JSON.stringify(running ?? { running: false }, null, 2));
        return;
      }
      if (!running) {
        console.log("Hallway P2P daemon is not running.");
        return;
      }
      const s = running.status;
      console.log(`Hallway P2P daemon running on ${running.state.url} (pid=${running.state.pid})`);
      console.log(`  Room:    ${s.roomName} (id=${s.roomId.slice(0, 12)}…)`);
      console.log(`  Me:      ${s.handle} (peer=${s.peerId})`);
      console.log(`  Peers:   ${s.connectedPeers.length} connected${s.connectedPeers.length ? ` (${s.connectedPeers.map((p) => p.handle).join(", ")})` : ""}`);
      console.log(`  Agents:  ${s.localEndpoints} local, ${s.remoteEndpoints} remote, ${s.pendingOutbox} queued outbox`);
      return;
    }

    throw new Error(`Unknown daemon subcommand: ${sub}. Expected start, stop, status, or run.`);
  }

  const resolved = await resolveClient({
    url: flagStr(flags, "url"),
    token: flagStr(flags, "token"),
    devUser: flagStr(flags, "dev-user"),
  });
  const client = resolved.client;

  if (cmd === "peers") {
    const status = await client.p2pStatus();
    if (!status) {
      throw new Error("Not in P2P mode (connected to a central relay). Run `hallway room create` or `hallway room join` for P2P mode.");
    }
    if (asJson) {
      console.log(JSON.stringify(status, null, 2));
      return;
    }
    console.log(`Room "${status.roomName}" — ${status.handle} (peer=${status.peerId})`);
    if (status.connectedPeers.length === 0) {
      console.log("No teammates connected yet. Share your invite with `hallway room show`.");
      return;
    }
    for (const p of status.connectedPeers) {
      console.log(`  ${p.handle.padEnd(20)} peer=${p.peerId}  connected=${new Date(p.connectedAt).toISOString()}`);
    }
    return;
  }

  if (cmd === "whoami") {
    const me = await client.whoami();
    if (asJson) console.log(JSON.stringify(me, null, 2));
    else console.log(`${me.handle} (${me.login}, auth=${me.authMethod}) @ ${client.baseUrl}`);
    return;
  }

  if (cmd === "agents") {
    const endpoints = await client.listEndpoints({
      owner: flagStr(flags, "owner"),
      q: flagStr(flags, "q"),
      includeOffline: !flagBool(flags, "online"),
    });
    if (asJson) {
      console.log(JSON.stringify(endpoints, null, 2));
      return;
    }
    if (endpoints.length === 0) {
      console.log("No advertised agents.");
      return;
    }
    for (const ep of endpoints) {
      const state = ep.presence === "machine-offline" ? "machine-offline" : ep.status;
      const allow = ep.allowlist.length ? ep.allowlist.join(",") : "approval";
      console.log(
        `${ep.id.padEnd(28)} ${state.padEnd(16)} ${ep.mode.padEnd(11)} ${ep.title} [allow=${allow}]${ep.statusNote ? ` — ${ep.statusNote}` : ""}`,
      );
    }
    return;
  }

  if (cmd === "advertise") {
    const slug = positionals[0];
    const title = flagStr(flags, "title");
    if (!slug || !title) {
      throw new Error("Usage: hallway advertise <slug> --title <title> [--allow a,b|*] [--mode ask-only|collaborate]");
    }
    const allowRaw = flagStr(flags, "allow");
    const allowlist = allowRaw
      ? allowRaw.split(",").map((s) => s.trim()).filter(Boolean)
      : [];
    const ep = await client.advertiseEndpoint({
      slug,
      title,
      description: flagStr(flags, "desc") ?? "",
      agentKind: flagStr(flags, "agent-kind") ?? "cli",
      machine: flagStr(flags, "machine") ?? hostname(),
      project: flagStr(flags, "project") ?? "",
      branch: flagStr(flags, "branch") ?? "",
      status: (flagStr(flags, "status") as EndpointStatus | undefined) ?? "idle",
      statusNote: flagStr(flags, "note") ?? "",
      allowlist,
      mode: (flagStr(flags, "mode") as EndpointMode | undefined) ?? "ask-only",
    });
    if (asJson) console.log(JSON.stringify(ep, null, 2));
    else console.log(`Advertised ${ep.id} (${ep.mode}, allow=[${ep.allowlist.join(", ")}])`);
    return;
  }

  if (cmd === "unadvertise") {
    const slug = positionals[0];
    if (!slug) throw new Error("Usage: hallway unadvertise <slug>");
    const epId = await resolveFullEndpoint(client, slug);
    await client.unadvertiseEndpoint(epId);
    console.log(`Unadvertised ${epId}`);
    return;
  }

  if (cmd === "status") {
    const slug = positionals[0];
    const st = positionals[1] as EndpointStatus | undefined;
    if (!slug || !st) {
      throw new Error("Usage: hallway status <slug> <idle|working|waiting-on-human|offline> [--note <text>]");
    }
    const epId = await resolveFullEndpoint(client, slug);
    const ep = await client.heartbeat(epId, st, flagStr(flags, "note"));
    if (asJson) console.log(JSON.stringify(ep, null, 2));
    else console.log(`${ep.id}: ${ep.status} (${ep.presence})${ep.statusNote ? ` — ${ep.statusNote}` : ""}`);
    return;
  }

  if (cmd === "send") {
    const target = positionals[0];
    const body = positionals.slice(1).join(" ").trim();
    if (!target || !body) {
      throw new Error("Usage: hallway send <owner/slug> <message> [--from <owner/slug>] [--conv <id>] [--wait [sec]]");
    }
    const fromArg = flagStr(flags, "from");
    const fromEndpoint = fromArg ? await resolveFullEndpoint(client, fromArg) : undefined;
    const res = await client.sendMessage({
      toEndpoint: target,
      fromEndpoint,
      conversationId: flagStr(flags, "conv"),
      body,
    });

    const waitFlag = flags["wait"];
    if (waitFlag !== undefined && !res.requiresApproval && res.targetPresence === "online") {
      const waitSec =
        typeof waitFlag === "string" ? Math.min(Math.max(Number(waitFlag) || 30, 1), 60) : 30;
      const waited = await client.waitForReply(res.conversation.id, {
        afterSeq: res.message.seq,
        replyTo: res.message.id,
        timeoutMs: waitSec * 1000,
      });
      if (asJson) {
        console.log(JSON.stringify({ sent: res, waited }, null, 2));
      } else if (waited.reply) {
        console.log(
          `[${waited.reply.fromEndpoint} msg=${waited.reply.id} conv=${res.conversation.id}]:\n${waited.reply.body}`,
        );
      } else {
        console.log(
          `Sent ${res.message.id} (conv=${res.conversation.id}); no reply within ${waitSec}s.`,
        );
      }
      return;
    }

    if (asJson) {
      console.log(JSON.stringify(res, null, 2));
    } else {
      const extra = res.requiresApproval
        ? " [PENDING OWNER APPROVAL]"
        : res.targetPresence === "machine-offline"
          ? " [TARGET MACHINE OFFLINE — QUEUED]"
          : "";
      console.log(
        `Sent ${res.message.id} → ${target} (conv=${res.conversation.id}, turn=${res.conversation.turnCount}/${res.conversation.turnBudget})${extra}`,
      );
    }
    return;
  }

  if (cmd === "reply") {
    const msgId = positionals[0];
    const body = positionals.slice(1).join(" ").trim();
    if (!msgId || !body) {
      throw new Error("Usage: hallway reply <message-id> <message> [--from <owner/slug>]");
    }
    const fromArg = flagStr(flags, "from");
    const fromEndpoint = fromArg ? await resolveFullEndpoint(client, fromArg) : undefined;
    const res = await client.replyMessage(msgId, body, fromEndpoint);
    if (asJson) console.log(JSON.stringify(res, null, 2));
    else {
      console.log(
        `Replied ${res.message.id} → ${res.message.toEndpoint} (conv=${res.conversation.id}, turn=${res.conversation.turnCount}/${res.conversation.turnBudget})`,
      );
    }
    return;
  }

  if (cmd === "inbox") {
    const slug = positionals[0];
    if (!slug) throw new Error("Usage: hallway inbox <slug-or-owner/slug> [--after <seq>] [--all] [--ack]");
    const epId = await resolveFullEndpoint(client, slug);
    const inbox = await client.getInbox(epId, {
      afterSeq: Number(flagStr(flags, "after") ?? "0") || 0,
      includeAcked: flagBool(flags, "all"),
    });
    if (flagBool(flags, "ack")) {
      for (const m of inbox.messages) {
        await client.ackMessage(m.id);
      }
    }
    if (asJson) {
      console.log(JSON.stringify(inbox, null, 2));
      return;
    }
    if (inbox.messages.length === 0) {
      console.log(`Inbox ${epId} is empty (cursor=${inbox.cursor}).`);
      return;
    }
    for (const m of inbox.messages) {
      console.log(formatInboundMessage(m, { mode: "ask-only" }));
      console.log("");
    }
    console.log(`cursor=${inbox.cursor}`);
    return;
  }

  if (cmd === "approvals") {
    const epArg = flagStr(flags, "endpoint");
    const epId = epArg ? await resolveFullEndpoint(client, epArg) : undefined;
    const msgs = await client.listApprovals(epId);
    if (asJson) {
      console.log(JSON.stringify(msgs, null, 2));
      return;
    }
    if (msgs.length === 0) {
      console.log("No pending approvals.");
      return;
    }
    for (const m of msgs) {
      console.log(`${m.id}  from=${m.fromEndpoint} -> ${m.toEndpoint}  ${m.body.slice(0, 100)}`);
    }
    return;
  }

  if (cmd === "approve") {
    const msgId = positionals[0];
    if (!msgId) throw new Error("Usage: hallway approve <message-id> [--allow-user]");
    const msg = await client.approveMessage(msgId, {
      addToAllowlist: flagBool(flags, "allow-user"),
    });
    console.log(`Approved ${msg.id} (state=${msg.state})`);
    return;
  }

  if (cmd === "reject") {
    const msgId = positionals[0];
    if (!msgId) throw new Error("Usage: hallway reject <message-id>");
    const msg = await client.rejectMessage(msgId);
    console.log(`Rejected ${msg.id}`);
    return;
  }

  if (cmd === "conv") {
    const convId = positionals[0];
    if (!convId) throw new Error("Usage: hallway conv <conversation-id> [--extend <turns>]");
    const extendRaw = flagStr(flags, "extend");
    if (extendRaw) {
      const extraTurns = Number(extendRaw) || 10;
      const updated = await client.extendConversation(convId, { extraTurns });
      if (asJson) console.log(JSON.stringify(updated, null, 2));
      else console.log(`Extended ${updated.id}: budget is now ${updated.turnCount}/${updated.turnBudget}`);
      return;
    }
    const detail = await client.getConversation(convId);
    if (asJson) {
      console.log(JSON.stringify(detail, null, 2));
      return;
    }
    console.log(
      `Conversation ${detail.conversation.id} (${detail.conversation.state}, turns=${detail.conversation.turnCount}/${detail.conversation.turnBudget})`,
    );
    for (const m of detail.messages) {
      console.log(`  [${m.seq}] ${m.id} ${m.fromEndpoint} -> ${m.toEndpoint} (${m.state}): ${m.body}`);
    }
    return;
  }

  if (cmd === "audit") {
    const limit = Number(flagStr(flags, "limit") ?? "30") || 30;
    const entries = await client.listAudit(limit);
    if (asJson) {
      console.log(JSON.stringify(entries, null, 2));
      return;
    }
    for (const e of entries) {
      console.log(
        `${e.seq}\t${new Date(e.createdAt).toISOString()}\t${e.eventType}\tactor=${e.actor}${e.endpointId ? ` ep=${e.endpointId}` : ""}${e.messageId ? ` msg=${e.messageId}` : ""}`,
      );
    }
    return;
  }

  if (cmd === "watch") {
    const slug = positionals[0];
    if (!slug) {
      throw new Error("Usage: hallway watch <slug-or-owner/slug> --adapter <codex|exec|stdout>");
    }
    const epId = await resolveFullEndpoint(client, slug);
    const adapter = (flagStr(flags, "adapter") as WatchAdapter | undefined) ?? "stdout";
    const mode = (flagStr(flags, "mode") as EndpointMode | undefined) ?? "ask-only";
    await runWatch({
      client,
      endpointId: epId,
      mode,
      adapter,
      codexThread: flagStr(flags, "thread"),
      execCmd: flagStr(flags, "exec"),
    });
    return;
  }

  if (cmd === "doctor") {
    const cfgPath = getConfigPath();
    const cfgExists = existsSync(cfgPath);
    const loaded = loadConfig();
    const nodeVersion = process.versions.node;
    const nodeMajor = Number(nodeVersion.split(".")[0] ?? "0");
    const report: Record<string, unknown> = {
      version: MCP_SERVER_VERSION,
      transportMode: resolved.mode,
      nodeVersion,
      nodeOk: nodeMajor >= 22,
      configPath: cfgPath,
      configExists: cfgExists,
      relayUrl: client.baseUrl,
      hasToken: Boolean(flagStr(flags, "token") ?? loaded.token),
      hasDevUser: Boolean(flagStr(flags, "dev-user") ?? loaded.devUser),
      relayReachable: false,
      authenticated: false,
    };

    const start = Date.now();
    try {
      const health = await client.health({ signal: AbortSignal.timeout(5000) });
      report.relayReachable = health.ok;
      report.relayVersion = health.version;
      report.latencyMs = Date.now() - start;
    } catch (err) {
      report.healthError = err instanceof Error ? err.message : String(err);
    }

    if (report.relayReachable) {
      try {
        const [me, p2p] = await Promise.all([
          client.whoami({ signal: AbortSignal.timeout(5000) }),
          client.p2pStatus({ signal: AbortSignal.timeout(5000) }).catch(() => null),
        ]);
        report.authenticated = true;
        report.user = me;
        if (p2p) report.p2p = p2p;
        const [endpoints, approvals] = await Promise.all([
          client.listEndpoints({ includeOffline: true }).catch(() => []),
          client.listApprovals().catch(() => []),
        ]);
        report.totalEndpoints = endpoints.length;
        report.onlineEndpoints = endpoints.filter((e) => e.presence === "online").length;
        report.pendingApprovals = approvals.length;
      } catch (err) {
        report.authError = err instanceof Error ? err.message : String(err);
      }
    }

    if (asJson) {
      console.log(JSON.stringify(report, null, 2));
      if (!report.relayReachable || !report.authenticated) process.exitCode = 1;
      return;
    }

    const mark = (ok: boolean) => (ok ? "✓" : "✗");
    console.log(`Hallway Doctor (v${MCP_SERVER_VERSION}, mode=${resolved.mode})`);
    console.log(`  ${mark(Boolean(report.nodeOk))} Node.js: ${nodeVersion} (requires 22+)`);
    console.log(`  ${mark(true)} Config:  ${cfgPath} (${cfgExists ? "found" : "using defaults/env"})`);
    console.log(`  ${mark(Boolean(report.relayReachable))} ${resolved.mode === "p2p" ? "Daemon" : "Relay"}:   ${client.baseUrl}${report.relayReachable ? ` (v${String(report.relayVersion)}, ${String(report.latencyMs)}ms)` : ` — ${String(report.healthError ?? "unreachable")}`}`);
    if (report.authenticated) {
      const u = report.user as { handle: string; login: string; authMethod: string };
      console.log(`  ✓ Auth:    ${u.handle} (${u.login}, method=${u.authMethod})`);
      if (report.p2p) {
        const p2p = report.p2p as {
          roomName: string;
          peerId: string;
          connectedPeers: Array<{ handle: string }>;
          pendingOutbox: number;
        };
        console.log(
          `  ✓ P2P:     room="${p2p.roomName}" peer=${p2p.peerId}, ${p2p.connectedPeers.length} connected peer(s)${p2p.connectedPeers.length ? ` (${p2p.connectedPeers.map((p) => p.handle).join(", ")})` : ""}, ${p2p.pendingOutbox} queued outbox`,
        );
      }
      console.log(`  ✓ Agents:  ${String(report.onlineEndpoints)} online / ${String(report.totalEndpoints)} total, ${String(report.pendingApprovals)} pending approvals`);
      console.log("");
      console.log("Everything looks ready! Run `hallway mcp-config` to wire up Claude Code, Cursor, or Codex.");
    } else {
      console.log(`  ✗ Auth:    ${String(report.authError ?? "not checked (unreachable)")}`);
      console.log("");
      console.log("Troubleshooting:");
      if (!report.relayReachable) {
        console.log(`  - For zero-admin P2P: run \`hallway room create --name my-team\``);
        console.log(`  - For a central relay: check Tailscale or run \`hallway config set url <relay-url>\``);
      } else {
        console.log(`  - Connect via Tailscale Serve, or set a bearer token: hallway config set token <token>`);
      }
      process.exitCode = 1;
    }
    return;
  }

  if (cmd === "mcp") {
    const epArg = flagStr(flags, "endpoint");
    const mode = flagStr(flags, "mode") as EndpointMode | undefined;
    const ac = new AbortController();
    const onSignal = () => ac.abort();
    process.once("SIGINT", onSignal);
    process.once("SIGTERM", onSignal);
    try {
      await runMcpServer({
        client,
        endpointId: epArg,
        mode,
        enableChannel: flagBool(flags, "channel"),
        signal: ac.signal,
      });
    } finally {
      process.off("SIGINT", onSignal);
      process.off("SIGTERM", onSignal);
    }
    return;
  }

  throw new Error(`Unknown command "${cmd}". Run \`hallway --help\`.`);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
