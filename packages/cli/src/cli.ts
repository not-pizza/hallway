#!/usr/bin/env node
import { hostname } from "node:os";
import {
  formatInboundMessage,
  type EndpointMode,
  type EndpointStatus,
} from "@hallway/protocol";
import { createClientFromConfig, loadConfig, saveConfig } from "./config.js";
import { runMcpServer } from "./mcp.js";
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
  hallway whoami [--json]
  hallway config [show | set url <url> | set token <token>]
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

Environment overrides:
  HALLWAY_URL       Relay URL (default: https://vanilla.tail1fe69a.ts.net:8844)
  HALLWAY_TOKEN     Optional bearer token
  HALLWAY_DEV_USER  Dev handle (only if relay enables HALLWAY_ALLOW_DEV_AUTH=1)
`;
}

async function resolveFullEndpoint(
  client: ReturnType<typeof createClientFromConfig>,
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

  const { positionals, flags } = parseArgs(argv.slice(1));
  const asJson = flagBool(flags, "json");
  const client = createClientFromConfig({
    url: flagStr(flags, "url"),
    token: flagStr(flags, "token"),
    devUser: flagStr(flags, "dev-user"),
  });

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
        throw new Error("Usage: hallway config set <url|token> <value>");
      }
      if (key === "url") cfg.url = val;
      else if (key === "token") cfg.token = val;
      else throw new Error(`Unknown config key: ${key}`);
      saveConfig(cfg);
      console.log(`Saved ${key}.`);
      return;
    }
    throw new Error(`Unknown config subcommand: ${sub}`);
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

  if (cmd === "mcp") {
    const epArg = flagStr(flags, "endpoint");
    const epId = epArg ? await resolveFullEndpoint(client, epArg) : undefined;
    const mode = (flagStr(flags, "mode") as EndpointMode | undefined) ?? "ask-only";
    await runMcpServer({
      client,
      endpointId: epId,
      mode,
      enableChannel: flagBool(flags, "channel"),
    });
    return;
  }

  throw new Error(`Unknown command "${cmd}". Run \`hallway --help\`.`);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
