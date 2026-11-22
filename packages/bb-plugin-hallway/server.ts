import { hostname } from "node:os";
import {
  PluginCliError,
  cliCommand,
  defineCli,
  type BbPluginApi,
} from "@get-bb/plugin-sdk";
import { z } from "zod";
import {
  RelayHttpClient,
  formatUntrustedInbound,
  type EndpointMode,
  type EndpointStatus,
  type RelayMessage,
} from "./relay-client.js";

interface SharedThreadRow {
  thread_id: string;
  endpoint_id: string;
  owner: string;
  slug: string;
  title: string;
  mode: EndpointMode;
  allowlist_json: string;
  status_note: string;
  cursor: number;
  created_at: number;
  updated_at: number;
}

function slugify(input: string, fallback: string): string {
  const cleaned = input
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, "")
    .slice(0, 48);
  return cleaned || fallback;
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

export default async function plugin(bb: BbPluginApi) {
  const settings = bb.settings.define({
    relayUrl: {
      type: "string",
      label: "Hallway Relay URL",
      default: "https://vanilla.tail1fe69a.ts.net:8844",
    },
    token: {
      type: "string",
      label: "Bearer token (optional — not needed over Tailscale Serve)",
      secret: true,
    },
    defaultAllowlist: {
      type: "string",
      label: "Default allowlist (comma-separated coworker handles, or *)",
      default: "",
    },
    defaultMode: {
      type: "select",
      label: "Default incoming message mode",
      options: ["ask-only", "collaborate"],
      experimental_optionLabels: {
        "ask-only": "Ask-only (isolated forked side-chat)",
        collaborate: "Collaborate (queue into main thread)",
      },
      default: "ask-only",
    },
  });

  const db = bb.storage.database();
  bb.storage.migrate(db, [
    `CREATE TABLE IF NOT EXISTS shared_threads (
      thread_id TEXT PRIMARY KEY,
      endpoint_id TEXT NOT NULL UNIQUE,
      owner TEXT NOT NULL,
      slug TEXT NOT NULL,
      title TEXT NOT NULL,
      mode TEXT NOT NULL DEFAULT 'ask-only',
      allowlist_json TEXT NOT NULL DEFAULT '[]',
      status_note TEXT NOT NULL DEFAULT '',
      cursor INTEGER NOT NULL DEFAULT 0,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    )`,
    `CREATE TABLE IF NOT EXISTS handled_messages (
      message_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      fork_thread_id TEXT,
      replied INTEGER NOT NULL DEFAULT 0,
      created_at INTEGER NOT NULL
    )`,
  ]);

  const relay = new RelayHttpClient(async () => {
    const s = await settings.get();
    return {
      url: s.relayUrl,
      token: s.token?.trim() || undefined,
    };
  });

  function listSharedRows(): SharedThreadRow[] {
    return db
      .prepare(`SELECT * FROM shared_threads ORDER BY updated_at DESC`)
      .all() as SharedThreadRow[];
  }

  function getSharedByThread(threadId: string): SharedThreadRow | undefined {
    return db
      .prepare(`SELECT * FROM shared_threads WHERE thread_id = ?`)
      .get(threadId) as SharedThreadRow | undefined;
  }

  function getSharedByEndpoint(endpointId: string): SharedThreadRow | undefined {
    return db
      .prepare(`SELECT * FROM shared_threads WHERE endpoint_id = ?`)
      .get(endpointId) as SharedThreadRow | undefined;
  }

  function markMessageReplied(messageId: string): void {
    db.prepare(`UPDATE handled_messages SET replied = 1 WHERE message_id = ?`).run(messageId);
  }

  function isMessageReplied(messageId: string): boolean {
    const row = db
      .prepare(`SELECT replied FROM handled_messages WHERE message_id = ?`)
      .get(messageId) as { replied: number } | undefined;
    return row?.replied === 1;
  }

  function updateCursor(threadId: string, seq: number): void {
    db.prepare(
      `UPDATE shared_threads SET cursor = MAX(cursor, ?), updated_at = ? WHERE thread_id = ?`,
    ).run(seq, Date.now(), threadId);
  }

  async function syncThreadStatus(threadId: string, status: EndpointStatus): Promise<void> {
    const shared = getSharedByThread(threadId);
    if (!shared) return;
    try {
      await relay.updateEndpoint(shared.endpoint_id, { status });
    } catch (err) {
      bb.log.warn(
        `Failed to update status for ${shared.endpoint_id}: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  async function deliverInboundMessage(shared: SharedThreadRow, msg: RelayMessage): Promise<void> {
    const existing = db
      .prepare(`SELECT message_id FROM handled_messages WHERE message_id = ?`)
      .get(msg.id);
    if (existing) {
      await relay.ackMessage(msg.id).catch(() => {});
      updateCursor(shared.thread_id, msg.seq);
      return;
    }

    db.prepare(
      `INSERT OR IGNORE INTO handled_messages (message_id, thread_id, fork_thread_id, replied, created_at)
       VALUES (?, ?, NULL, 0, ?)`,
    ).run(msg.id, shared.thread_id, Date.now());

    if (shared.mode === "ask-only") {
      // Isolated forked side-chat: reads the shared thread's context, answers the question,
      // and never mutates the main thread's transcript or working tree.
      const prompt = formatUntrustedInbound(msg, "ask-only", true);
      let forkId: string | null = null;
      try {
        const fork = await bb.sdk.threads.fork({
          sourceThreadId: shared.thread_id,
          title: `Hallway Q&A from ${msg.fromEndpoint}`,
          visibility: "hidden",
          permissionMode: "auto",
          input: [{ type: "text", text: prompt, mentions: [] }],
          pluginMetadata: {
            hallwayMessageId: msg.id,
            hallwayConversationId: msg.conversationId,
            hallwayFromEndpoint: msg.fromEndpoint,
            hallwayMode: "ask-only",
          },
        });
        forkId = fork.id;
        db.prepare(`UPDATE handled_messages SET fork_thread_id = ? WHERE message_id = ?`).run(
          forkId,
          msg.id,
        );

        await bb.sdk.threads.wait({
          threadId: forkId,
          status: "idle",
          timeoutMs: 120_000,
        });

        if (!isMessageReplied(msg.id)) {
          const out = await bb.sdk.threads.output({ threadId: forkId });
          const answer = out.output?.trim();
          if (answer) {
            await relay.replyMessage(msg.id, answer, shared.endpoint_id);
            markMessageReplied(msg.id);
          }
        }
      } catch (err) {
        bb.log.error(
          `ask-only fork handling failed for ${msg.id} on ${shared.endpoint_id}: ${err instanceof Error ? err.message : String(err)}`,
        );
      } finally {
        if (forkId) {
          await bb.sdk.threads.archive({ threadId: forkId }).catch(() => {});
          await bb.sdk.threads.stop({ threadId: forkId }).catch(() => {});
        }
      }
    } else {
      // Opt-in collaborate mode: queue directly into main thread without interrupting active turn.
      const prompt = formatUntrustedInbound(msg, "collaborate", false);
      await bb.sdk.threads.send({
        threadId: shared.thread_id,
        mode: "queue-if-active",
        input: [{ type: "text", text: prompt, mentions: [] }],
      });
    }

    await relay.ackMessage(msg.id).catch(() => {});
    updateCursor(shared.thread_id, msg.seq);
  }

  let draining = false;
  let drainAgain = false;

  async function drainAllSharedInboxes(signal?: AbortSignal): Promise<void> {
    if (draining) {
      drainAgain = true;
      return;
    }
    draining = true;
    try {
      do {
        drainAgain = false;
        const rows = listSharedRows();
        for (const row of rows) {
          if (signal?.aborted) break;
          try {
            const inbox = await relay.getInbox(row.endpoint_id, row.cursor, signal);
            for (const msg of inbox.messages) {
              if (signal?.aborted) break;
              await deliverInboundMessage(row, msg);
            }
          } catch (err) {
            if (!signal?.aborted) {
              bb.log.warn(
                `Inbox drain failed for ${row.endpoint_id}: ${err instanceof Error ? err.message : String(err)}`,
              );
            }
          }
        }
      } while (drainAgain && !signal?.aborted);
    } finally {
      draining = false;
    }
  }

  // Register global agent tools so running threads always have Hallway capabilities without restart
  bb.agents.registerTool({
    name: "hallway_list_agents",
    description:
      "List coworkers' advertised coding agents in Hallway (title, status, online/machine-offline presence, mode, status note).",
    presentation: {
      label: { pending: "Listing Hallway agents", completed: "Listed Hallway agents" },
    },
    parameters: z.object({
      owner: z.string().optional().describe("Filter by coworker handle (e.g. 'andre')"),
      query: z.string().optional().describe("Search title, project, branch, or notes"),
      includeOffline: z.boolean().optional().default(true),
    }),
    async execute({ owner, query, includeOffline }, { signal }) {
      const endpoints = await relay.listEndpoints(
        { owner, q: query, includeOffline },
        signal,
      );
      return JSON.stringify({ endpoints }, null, 2);
    },
  });

  bb.agents.registerTool({
    name: "hallway_send",
    description:
      "Send an async message to a coworker's advertised agent endpoint (<owner>/<slug>) over Hallway.",
    presentation: {
      label: { pending: "Sending Hallway message", completed: "Sent Hallway message" },
    },
    parameters: z.object({
      toEndpoint: z.string().min(3).describe("Target endpoint id, e.g. 'andre/payments'"),
      body: z.string().min(1).max(16384).describe("Concise message text"),
      conversationId: z.string().optional().describe("Existing conversation id to continue"),
    }),
    async execute({ toEndpoint, body, conversationId }, { threadId, signal }) {
      const shared = threadId ? getSharedByThread(threadId) : undefined;
      const result = await relay.sendMessage(
        {
          toEndpoint,
          fromEndpoint: shared?.endpoint_id,
          conversationId,
          body,
        },
        signal,
      );
      return JSON.stringify(result, null, 2);
    },
  });

  bb.agents.registerTool({
    name: "hallway_ask",
    description:
      "Ask a coworker's advertised agent a question and wait up to timeoutSeconds for a reply. Returns immediately if target is offline or needs owner approval.",
    presentation: {
      label: { pending: "Asking coworker's agent", completed: "Asked coworker's agent" },
    },
    parameters: z.object({
      toEndpoint: z.string().min(3).describe("Target endpoint id, e.g. 'andre/payments'"),
      question: z.string().min(1).max(16384),
      conversationId: z.string().optional(),
      timeoutSeconds: z.number().int().min(1).max(60).optional().default(30),
    }),
    async execute({ toEndpoint, question, conversationId, timeoutSeconds }, { threadId, signal }) {
      const shared = threadId ? getSharedByThread(threadId) : undefined;
      const sent = await relay.sendMessage(
        {
          toEndpoint,
          fromEndpoint: shared?.endpoint_id,
          conversationId,
          body: question,
        },
        signal,
      );

      if (sent.targetPresence === "machine-offline") {
        return JSON.stringify(
          {
            status: "target_offline",
            note: "Target machine is currently offline; question is queued on the relay.",
            conversationId: sent.conversation.id,
            sentMessageId: sent.message.id,
            afterSeq: sent.message.seq,
          },
          null,
          2,
        );
      }

      if (sent.requiresApproval) {
        return JSON.stringify(
          {
            status: "pending_approval",
            note: "Target owner must approve this message before delivery.",
            conversationId: sent.conversation.id,
            sentMessageId: sent.message.id,
            afterSeq: sent.message.seq,
          },
          null,
          2,
        );
      }

      const waited = await relay.waitForReply(sent.conversation.id, {
        afterSeq: sent.message.seq,
        timeoutMs: timeoutSeconds * 1000,
        signal,
      });

      if (waited.reply) {
        return JSON.stringify(
          {
            status: "replied",
            conversationId: sent.conversation.id,
            reply: waited.reply,
          },
          null,
          2,
        );
      }

      return JSON.stringify(
        {
          status: "timed_out",
          note: `No reply within ${timeoutSeconds}s.`,
          conversationId: sent.conversation.id,
          sentMessageId: sent.message.id,
          afterSeq: sent.message.seq,
        },
        null,
        2,
      );
    },
  });

  bb.agents.registerTool({
    name: "hallway_reply",
    description:
      "Reply to a received Hallway message by its messageId. Never send bare acknowledgements or 'thanks'.",
    presentation: {
      label: { pending: "Replying via Hallway", completed: "Replied via Hallway" },
    },
    parameters: z.object({
      messageId: z.string().min(1).describe("The msg_* id you are replying to"),
      body: z.string().min(1).max(16384),
    }),
    async execute({ messageId, body }, { threadId, signal }) {
      const shared = threadId ? getSharedByThread(threadId) : undefined;
      const result = await relay.replyMessage(messageId, body, shared?.endpoint_id, signal);
      markMessageReplied(messageId);
      return JSON.stringify(result, null, 2);
    },
  });

  bb.agents.registerTool({
    name: "hallway_set_note",
    description:
      "Set a short public status note on this shared BB thread's Hallway directory entry (explicit metadata only; never paste raw transcripts).",
    presentation: {
      label: { pending: "Updating Hallway status note", completed: "Updated Hallway status note" },
    },
    parameters: z.object({
      note: z.string().max(500),
    }),
    async execute({ note }, { threadId, signal }) {
      if (!threadId) {
        return "This tool can only be used inside a BB thread.";
      }
      const shared = getSharedByThread(threadId);
      if (!shared) {
        return "This thread is not currently shared on Hallway. Ask the user to run `bb hallway share`.";
      }
      const updated = await relay.updateEndpoint(shared.endpoint_id, { statusNote: note }, signal);
      db.prepare(`UPDATE shared_threads SET status_note = ?, updated_at = ? WHERE thread_id = ?`).run(
        note,
        Date.now(),
        threadId,
      );
      return `Updated ${updated.id} note to: ${updated.statusNote}`;
    },
  });

  // Thread lifecycle -> automatic status sync
  bb.events.on("thread.active", ({ thread }) => {
    void syncThreadStatus(thread.id, "working");
  });
  bb.events.on("thread.idle", ({ thread }) => {
    void syncThreadStatus(thread.id, "idle");
  });
  bb.events.on("interaction.pending", ({ thread }) => {
    void syncThreadStatus(thread.id, "waiting-on-human");
  });
  bb.events.on("thread.archived", async ({ thread }) => {
    const shared = getSharedByThread(thread.id);
    if (!shared) return;
    await relay.unadvertiseEndpoint(shared.endpoint_id).catch(() => {});
    db.prepare(`DELETE FROM shared_threads WHERE thread_id = ?`).run(thread.id);
  });
  bb.events.on("thread.deleted", async ({ thread }) => {
    const shared = getSharedByThread(thread.id);
    if (!shared) return;
    await relay.unadvertiseEndpoint(shared.endpoint_id).catch(() => {});
    db.prepare(`DELETE FROM shared_threads WHERE thread_id = ?`).run(thread.id);
  });

  // Background service: SSE wakeup stream + periodic heartbeat + cursor drain
  bb.background.service("hallway-bridge", {
    async start(signal) {
      let backoffMs = 1_000;

      const heartbeatLoop = (async () => {
        while (!signal.aborted) {
          await sleepAbortable(30_000, signal);
          if (signal.aborted) break;
          const rows = listSharedRows();
          for (const row of rows) {
            if (signal.aborted) break;
            try {
              await relay.updateEndpoint(row.endpoint_id, {}, signal);
            } catch {
              // ignore transient offline
            }
          }
          await drainAllSharedInboxes(signal);
        }
      })();

      while (!signal.aborted) {
        try {
          await relay.streamEvents(
            signal,
            (evt) => {
              if (evt.type === "message.queued" || evt.type === "message.approved") {
                if (!evt.endpointId || getSharedByEndpoint(evt.endpointId)) {
                  void drainAllSharedInboxes(signal);
                }
              }
            },
            () => {
              backoffMs = 1_000;
              void drainAllSharedInboxes(signal);
            },
          );
        } catch (err) {
          if (signal.aborted) break;
          bb.log.debug(
            `Hallway SSE reconnecting in ${backoffMs}ms: ${err instanceof Error ? err.message : String(err)}`,
          );
          await sleepAbortable(backoffMs, signal);
          backoffMs = Math.min(backoffMs * 2, 30_000);
        }
      }

      await heartbeatLoop;
    },
  });

  // `bb hallway` CLI
  bb.cli.register(
    defineCli({
      name: "hallway",
      summary: "Share BB threads and message coworkers' agents via Hallway",
      commands: {
        whoami: cliCommand({
          summary: "Show authenticated Hallway identity and relay URL",
          options: {
            json: { type: "boolean", description: "Emit JSON" },
          },
          async run(input, ctx) {
            const me = await relay.whoami(ctx.signal);
            const s = await settings.get();
            return {
              exitCode: 0,
              stdout: input.options.json
                ? JSON.stringify({ ...me, relayUrl: s.relayUrl }, null, 2)
                : `${me.handle} (${me.login}, auth=${me.authMethod}) @ ${s.relayUrl}`,
            };
          },
        }),

        share: cliCommand({
          summary: "Advertise a BB thread on Hallway",
          positionals: [
            {
              name: "threadId",
              description: "Thread ID to share (defaults to current thread)",
              required: false,
            },
          ],
          options: {
            slug: { type: "string", description: "Endpoint slug (default: derived from thread title)" },
            title: { type: "string", description: "Directory title (default: thread title)" },
            allow: {
              type: "string",
              description: "Comma-separated coworker handles or '*' (empty = approval required)",
            },
            mode: {
              type: "enum",
              values: ["ask-only", "collaborate"],
              description: "Incoming delivery mode: ask-only (forked side-chat) or collaborate (main thread)",
            },
            note: { type: "string", description: "Short public status note" },
            json: { type: "boolean", description: "Emit JSON" },
          },
          async run(input, ctx) {
            const threadId = input.positionals.threadId ?? ctx.threadId;
            if (!threadId) {
              throw new PluginCliError("No threadId provided and not running inside a BB thread.", {
                code: "missing_thread_id",
                hint: "Pass a thread ID explicitly: `bb hallway share thr_...`",
              });
            }

            const thread = await bb.sdk.threads.get({ threadId, signal: ctx.signal });
            const cfg = await settings.get();
            const title = input.options.title ?? (thread.title || `Thread ${thread.id}`);
            const slug = input.options.slug ?? slugify(title, thread.id.replace(/^thr_/, "t-"));
            const allowRaw = input.options.allow ?? cfg.defaultAllowlist;
            const allowlist = allowRaw
              .split(",")
              .map((s) => s.trim())
              .filter(Boolean);
            const mode = (input.options.mode ?? cfg.defaultMode) as EndpointMode;
            const status: EndpointStatus =
              thread.status === "active" ? "working" : "idle";

            const ep = await relay.advertiseEndpoint(
              {
                slug,
                title,
                agentKind: `bb-${thread.providerId ?? "agent"}`,
                machine: hostname(),
                project: thread.projectId ?? "",
                status,
                statusNote: input.options.note ?? "",
                allowlist,
                mode,
              },
              ctx.signal,
            );

            const now = Date.now();
            db.prepare(
              `INSERT INTO shared_threads (
                 thread_id, endpoint_id, owner, slug, title, mode, allowlist_json,
                 status_note, cursor, created_at, updated_at
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
               ON CONFLICT(thread_id) DO UPDATE SET
                 endpoint_id = excluded.endpoint_id,
                 slug = excluded.slug,
                 title = excluded.title,
                 mode = excluded.mode,
                 allowlist_json = excluded.allowlist_json,
                 status_note = excluded.status_note,
                 updated_at = excluded.updated_at`,
            ).run(
              thread.id,
              ep.id,
              ep.owner,
              ep.slug,
              ep.title,
              ep.mode,
              JSON.stringify(ep.allowlist),
              ep.statusNote,
              now,
              now,
            );

            return {
              exitCode: 0,
              stdout: input.options.json
                ? JSON.stringify(ep, null, 2)
                : `Shared ${thread.id} as ${ep.id} (mode=${ep.mode}, allow=[${ep.allowlist.join(", ")}])`,
            };
          },
        }),

        unshare: cliCommand({
          summary: "Stop advertising a BB thread on Hallway",
          positionals: [
            { name: "threadId", description: "Thread ID (defaults to current thread)", required: false },
          ],
          async run(input, ctx) {
            const threadId = input.positionals.threadId ?? ctx.threadId;
            if (!threadId) {
              throw new PluginCliError("No threadId provided.", { code: "missing_thread_id" });
            }
            const shared = getSharedByThread(threadId);
            if (!shared) {
              return { exitCode: 0, stdout: `Thread ${threadId} is not shared.` };
            }
            await relay.unadvertiseEndpoint(shared.endpoint_id, ctx.signal).catch(() => {});
            db.prepare(`DELETE FROM shared_threads WHERE thread_id = ?`).run(threadId);
            return { exitCode: 0, stdout: `Unshared ${shared.endpoint_id} (${threadId})` };
          },
        }),

        list: cliCommand({
          summary: "List BB threads currently shared from this BB instance",
          options: { json: { type: "boolean", description: "Emit JSON" } },
          async run(input) {
            const rows = listSharedRows();
            if (input.options.json) {
              return { exitCode: 0, stdout: JSON.stringify(rows, null, 2) };
            }
            if (rows.length === 0) {
              return { exitCode: 0, stdout: "No BB threads are currently shared on Hallway." };
            }
            return {
              exitCode: 0,
              stdout: rows
                .map((r) => `${r.endpoint_id.padEnd(28)} ${r.mode.padEnd(11)} ${r.thread_id}  ${r.title}`)
                .join("\n"),
            };
          },
        }),

        agents: cliCommand({
          summary: "List all advertised agents in the Hallway directory",
          options: {
            owner: { type: "string", description: "Filter by coworker handle" },
            q: { type: "string", description: "Search query" },
            online: { type: "boolean", description: "Only show online endpoints" },
            json: { type: "boolean", description: "Emit JSON" },
          },
          async run(input, ctx) {
            const endpoints = await relay.listEndpoints(
              {
                owner: input.options.owner,
                q: input.options.q,
                includeOffline: !input.options.online,
              },
              ctx.signal,
            );
            if (input.options.json) {
              return { exitCode: 0, stdout: JSON.stringify(endpoints, null, 2) };
            }
            if (endpoints.length === 0) {
              return { exitCode: 0, stdout: "No advertised agents." };
            }
            return {
              exitCode: 0,
              stdout: endpoints
                .map((ep) => {
                  const state = ep.presence === "machine-offline" ? "machine-offline" : ep.status;
                  return `${ep.id.padEnd(28)} ${state.padEnd(16)} ${ep.mode.padEnd(11)} ${ep.title}`;
                })
                .join("\n"),
            };
          },
        }),

        approvals: cliCommand({
          summary: "List incoming Hallway messages waiting for your approval",
          options: { json: { type: "boolean", description: "Emit JSON" } },
          async run(input, ctx) {
            const msgs = await relay.listApprovals(ctx.signal);
            if (input.options.json) {
              return { exitCode: 0, stdout: JSON.stringify(msgs, null, 2) };
            }
            if (msgs.length === 0) {
              return { exitCode: 0, stdout: "No pending approvals." };
            }
            return {
              exitCode: 0,
              stdout: msgs
                .map((m) => `${m.id}  from=${m.fromEndpoint} -> ${m.toEndpoint}  ${m.body.slice(0, 120)}`)
                .join("\n"),
            };
          },
        }),

        approve: cliCommand({
          summary: "Approve a pending Hallway message",
          positionals: [{ name: "messageId", description: "Message ID (msg_*)", required: true }],
          options: {
            "allow-user": { type: "boolean", description: "Also add sender to endpoint allowlist" },
          },
          async run(input, ctx) {
            const msg = await relay.approveMessage(
              input.positionals.messageId,
              Boolean(input.options["allow-user"]),
              ctx.signal,
            );
            return { exitCode: 0, stdout: `Approved ${msg.id} (state=${msg.state})` };
          },
        }),

        reject: cliCommand({
          summary: "Reject a pending Hallway message",
          positionals: [{ name: "messageId", description: "Message ID (msg_*)", required: true }],
          async run(input, ctx) {
            const msg = await relay.rejectMessage(input.positionals.messageId, ctx.signal);
            return { exitCode: 0, stdout: `Rejected ${msg.id}` };
          },
        }),
      },
    }),
  );

  bb.log.info("Hallway plugin loaded");
}
