import { hostname } from "node:os";
import {
  PluginCliError,
  cliCommand,
  defineCli,
  defineRpcContract,
  type BbPluginApi,
} from "@get-bb/plugin-sdk";
import { z } from "zod";
import { recipientThreads, sharedWithMeContract } from "./shared-with-me.js";
import {
  RelayHttpClient,
  formatUntrustedInbound,
  type EndpointMode,
  type EndpointStatus,
  type RelayEndpoint,
  type RelayMessage,
  type RelaySendResult,
  type RelayUserInfo,
} from "./relay-client.js";

import { projectTimeline } from "./thread-view-source.js";
import { threadViewSchema } from "./thread-view.js";

export const HALLWAY_CHANGED = "hallway-changed";

const modeSchema = z.enum(["ask-only", "collaborate"]);
const statusSchema = z.enum(["working", "idle", "waiting-on-human", "offline"]);
const presenceSchema = z.enum(["online", "machine-offline"]);

const userInfoSchema = z.object({
  handle: z.string(),
  login: z.string(),
  displayName: z.string(),
  authMethod: z.enum(["tailscale", "bearer", "dev", "p2p"]),
});

const relayEndpointSchema = z.object({
  id: z.string(),
  owner: z.string(),
  slug: z.string(),
  title: z.string(),
  description: z.string(),
  agentKind: z.string(),
  machine: z.string(),
  project: z.string(),
  branch: z.string(),
  status: statusSchema,
  presence: presenceSchema,
  statusNote: z.string(),
  allowlist: z.array(z.string()),
  mode: modeSchema,
  lastSeenAt: z.number(),
  ttlMs: z.number(),
  createdAt: z.number(),
  updatedAt: z.number(),
});

const relayMessageSchema = z.object({
  seq: z.number(),
  id: z.string(),
  conversationId: z.string(),
  fromUser: z.string(),
  fromEndpoint: z.string(),
  toUser: z.string(),
  toEndpoint: z.string(),
  body: z.string(),
  replyTo: z.string().nullable(),
  state: z.enum(["pending-approval", "queued", "delivered", "acked", "rejected"]),
  createdAt: z.number(),
  updatedAt: z.number(),
  ackedAt: z.number().nullable(),
});

const sharedThreadViewSchema = z.object({
  threadId: z.string(),
  endpointId: z.string(),
  owner: z.string(),
  slug: z.string(),
  title: z.string(),
  mode: modeSchema,
  allowlist: z.array(z.string()),
  statusNote: z.string(),
  threadStatus: z.string(),
  providerId: z.string().nullable(),
  projectId: z.string().nullable(),
  projectName: z.string().nullable(),
  relayPresence: presenceSchema.nullable(),
  relayStatus: statusSchema.nullable(),
  collaborators: z.array(z.object({ handle: z.string(), threadId: z.string() })),
  forkCount: z.number(),
  runningForkCount: z.number(),
  createdAt: z.number(),
  updatedAt: z.number(),
});
export type SharedThreadView = z.infer<typeof sharedThreadViewSchema>;

const forkRecordViewSchema = z.object({
  messageId: z.string(),
  parentThreadId: z.string(),
  parentEndpointId: z.string(),
  parentTitle: z.string(),
  forkThreadId: z.string().nullable(),
  fromUser: z.string(),
  fromEndpoint: z.string(),
  conversationId: z.string(),
  deliveryMode: modeSchema,
  status: z.enum(["running", "replied", "queued", "failed"]),
  bodyPreview: z.string(),
  replyPreview: z.string(),
  errorText: z.string(),
  createdAt: z.number(),
  completedAt: z.number().nullable(),
});
export type ForkRecordView = z.infer<typeof forkRecordViewSchema>;

const stateResponseSchema = z.object({
  relayUrl: z.string(),
  relayConnected: z.boolean(),
  relayError: z.string().nullable(),
  me: userInfoSchema.nullable(),
  defaultAllowlist: z.string(),
  defaultMode: modeSchema,
  sharedThreads: z.array(sharedThreadViewSchema),
  forks: z.array(forkRecordViewSchema),
  directory: z.array(relayEndpointSchema),
  approvals: z.array(relayMessageSchema),
});
export type HallwayStateResponse = z.infer<typeof stateResponseSchema>;

const candidateThreadSchema = z.object({
  id: z.string(),
  title: z.string(),
  status: z.string(),
  projectId: z.string().nullable(),
  projectName: z.string().nullable(),
  providerId: z.string().nullable(),
  pinned: z.boolean(),
  updatedAt: z.number().nullable(),
  alreadyShared: z.boolean(),
});
export type CandidateThread = z.infer<typeof candidateThreadSchema>;

const conversationIdSchema = z.string().regex(/^conv_[a-zA-Z0-9_-]+$/).max(128);
const chatSchema = z.object({
  conversationId: conversationIdSchema.nullable(),
  messages: z.array(relayMessageSchema),
});
export type PeerChat = z.infer<typeof chatSchema>;

export const rpcContract = defineRpcContract({
  ...sharedWithMeContract,
  thread_view: {
    input: z.object({ endpointId: z.string().min(3), after: z.string().max(128).optional() }),
    output: threadViewSchema,
  },
  state: {
    input: z.null(),
    output: stateResponseSchema,
  },
  candidate_threads: {
    input: z.null(),
    output: z.object({ threads: z.array(candidateThreadSchema) }),
  },
  share_thread: {
    input: z.object({
      threadId: z.string().min(1),
      slug: z.string().optional(),
      title: z.string().optional(),
      allowlist: z.array(z.string()).optional(),
      mode: modeSchema.optional(),
      statusNote: z.string().max(500).optional(),
    }),
    output: z.object({
      endpointId: z.string(),
      threadId: z.string(),
      relaySynced: z.boolean(),
      relayError: z.string().nullable(),
    }),
  },
  update_shared: {
    input: z.object({
      threadId: z.string().min(1),
      mode: modeSchema.optional(),
      allowlist: z.array(z.string()).optional(),
      statusNote: z.string().max(500).optional(),
    }),
    output: z.object({
      ok: z.boolean(),
      relayError: z.string().nullable(),
    }),
  },
  unshare_thread: {
    input: z.object({ threadId: z.string().min(1) }),
    output: z.object({ ok: z.boolean() }),
  },
  approve_message: {
    input: z.object({
      messageId: z.string().min(1),
      addToAllowlist: z.boolean().optional().default(false),
    }),
    output: z.object({ ok: z.boolean() }),
  },
  reject_message: {
    input: z.object({ messageId: z.string().min(1) }),
    output: z.object({ ok: z.boolean() }),
  },
  peer_chat: {
    input: z.object({ endpointId: z.string().min(3), conversationId: conversationIdSchema.optional() }),
    output: chatSchema,
  },
  send_message: {
    input: z.object({
      toEndpoint: z.string().min(3),
      conversationId: conversationIdSchema.optional(),
      body: z.string().min(1).max(16384),
      fromThreadId: z.string().optional(),
    }),
    output: z.object({
      messageId: z.string(),
      conversationId: z.string(),
      requiresApproval: z.boolean(),
      targetPresence: presenceSchema,
    }),
  },
});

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

interface HandledMessageRow {
  message_id: string;
  thread_id: string;
  fork_thread_id: string | null;
  replied: number;
  created_at: number;
  from_user: string;
  from_endpoint: string;
  conversation_id: string;
  body_preview: string;
  reply_preview: string;
  delivery_mode: string;
  status: string;
  error_text: string;
  completed_at: number | null;
}

function slugify(input: string, fallback: string): string {
  const cleaned = input
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, "")
    .slice(0, 48);
  return cleaned || fallback;
}

function parseAllowlistCsv(raw: string): string[] {
  return Array.from(
    new Set(
      raw
        .split(",")
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean),
    ),
  );
}

const RELAY_DOWN_ALERT_MS = 120_000;

/**
 * Tells the user once when the relay has been unreachable for `alertAfterMs`,
 * and once when it returns. A failed notification is retried on the next probe.
 */
export function createRelayWatch(opts: {
  alertAfterMs: number;
  notify: (title: string, body: string) => Promise<void>;
  now?: () => number;
}) {
  const now = opts.now ?? Date.now;
  let downSince: number | null = null;
  let alerted = false;
  return {
    async up(): Promise<void> {
      downSince = null;
      if (!alerted) return;
      await opts.notify("Hallway relay is back", "Coworker messages are being delivered again.");
      alerted = false;
    },
    async down(): Promise<void> {
      downSince ??= now();
      const minutes = Math.floor((now() - downSince) / 60_000);
      if (alerted || now() - downSince < opts.alertAfterMs) return;
      await opts.notify(
        "Hallway relay unreachable",
        `No connection for ${minutes} min. Coworker messages are queueing unseen until it returns.`,
      );
      alerted = true;
    },
  };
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
      default: "http://127.0.0.1:8844",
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
        collaborate: "Collaborate (assigned child or main thread)",
      },
      default: "ask-only",
    },
    trustedUsers: {
      type: "string",
      label: "Trusted co-owner handles (comma-separated, no wildcards) — in collaborate mode, their requests & approvals act with your permissions",
      default: "",
    },
  });

  const db = bb.storage.database();
  // Append-only migrations: never reorder or edit statements 0 and 1.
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
    `ALTER TABLE handled_messages ADD COLUMN from_user TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN from_endpoint TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN conversation_id TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN body_preview TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN reply_preview TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN delivery_mode TEXT NOT NULL DEFAULT 'ask-only'`,
    `ALTER TABLE handled_messages ADD COLUMN status TEXT NOT NULL DEFAULT 'replied'`,
    `ALTER TABLE handled_messages ADD COLUMN error_text TEXT NOT NULL DEFAULT ''`,
    `ALTER TABLE handled_messages ADD COLUMN completed_at INTEGER`,
    `CREATE TABLE collaborator_threads (
      parent_id TEXT NOT NULL,
      handle TEXT NOT NULL,
      child_id TEXT NOT NULL UNIQUE,
      PRIMARY KEY (parent_id, handle)
    )`,
    `CREATE TRIGGER unshare_collaborator_threads AFTER DELETE ON shared_threads
     BEGIN DELETE FROM collaborator_threads WHERE parent_id = OLD.thread_id; END`,
    `ALTER TABLE collaborator_threads ADD COLUMN timeline_peer TEXT`,
    `CREATE TABLE peer_chats (
      relay_url TEXT NOT NULL, owner TEXT NOT NULL, endpoint_id TEXT NOT NULL,
      conversation_id TEXT NOT NULL, PRIMARY KEY (relay_url, owner, endpoint_id)
    )`,
  ]);
  db.exec(`CREATE TABLE IF NOT EXISTS pending_replies (
    message_id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    from_endpoint TEXT NOT NULL,
    to_endpoint TEXT NOT NULL,
    after_seq INTEGER NOT NULL
  )`);

  db.exec(`
    CREATE INDEX IF NOT EXISTS pending_by_conversation ON pending_replies(conversation_id);
    CREATE TABLE IF NOT EXISTS routed_replies (
      reply_id TEXT PRIMARY KEY,
      request_id TEXT NOT NULL,
      status TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS routed_by_request ON routed_replies(request_id);
    CREATE TRIGGER IF NOT EXISTS forget_routed_replies AFTER DELETE ON pending_replies
      BEGIN DELETE FROM routed_replies WHERE request_id = OLD.message_id; END;
  `);

  const relay = new RelayHttpClient(async () => {
    const s = await settings.get();
    return {
      url: s.relayUrl,
      token: s.token?.trim() || undefined,
    };
  });

  function notifyUi(reason: string): void {
    bb.realtime.publish(HALLWAY_CHANGED, { reason, ts: Date.now() });
  }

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

  function collaboratorThreads(parentId: string): { handle: string; threadId: string }[] {
    return db.prepare(
      `SELECT handle, child_id AS threadId FROM collaborator_threads WHERE parent_id = ? ORDER BY handle`,
    ).all(parentId) as { handle: string; threadId: string }[];
  }

  function listHandledRows(limit = 100): HandledMessageRow[] {
    return db
      .prepare(`SELECT * FROM handled_messages ORDER BY created_at DESC LIMIT ?`)
      .all(limit) as HandledMessageRow[];
  }

  function markMessageReplied(messageId: string, replyBody?: string): void {
    const preview = replyBody ? replyBody.slice(0, 600) : "";
    db.prepare(
      `UPDATE handled_messages
       SET replied = 1,
           status = 'replied',
           reply_preview = CASE WHEN ? != '' THEN ? ELSE reply_preview END,
           completed_at = COALESCE(completed_at, ?)
       WHERE message_id = ?`,
    ).run(preview, preview, Date.now(), messageId);
    notifyUi("message-replied");
  }

  function isMessageReplied(messageId: string): boolean {
    const row = db
      .prepare(`SELECT replied FROM handled_messages WHERE message_id = ?`)
      .get(messageId) as { replied: number } | undefined;
    return row?.replied === 1;
  }

  async function shareThreadInternal(params: {
    threadId: string;
    slug?: string;
    title?: string;
    allowlist?: string[];
    mode?: EndpointMode;
    statusNote?: string;
    signal?: AbortSignal;
  }): Promise<{
    endpointId: string;
    threadId: string;
    relaySynced: boolean;
    relayError: string | null;
    endpoint?: RelayEndpoint;
  }> {
    const thread = await bb.sdk.threads.get({
      threadId: params.threadId,
      signal: params.signal,
    });
    const cfg = await settings.get();
    const existing = getSharedByThread(thread.id);
    const title = params.title?.trim() || existing?.title || thread.title || `Thread ${thread.id}`;
    const slug =
      params.slug?.trim() ||
      existing?.slug ||
      slugify(title, thread.id.replace(/^thr_/, "t-"));
    const allowlist =
      params.allowlist ??
      (existing ? (JSON.parse(existing.allowlist_json) as string[]) : parseAllowlistCsv(cfg.defaultAllowlist));
    const mode = (params.mode ?? existing?.mode ?? cfg.defaultMode) as EndpointMode;
    const statusNote = params.statusNote ?? existing?.status_note ?? "";
    const status: EndpointStatus = thread.status === "active" ? "working" : "idle";

    let ep: RelayEndpoint | undefined;
    let relayError: string | null = null;
    let owner = existing?.owner ?? "me";
    let endpointId = existing?.endpoint_id ?? `${owner}/${slug}`;

    try {
      ep = await relay.advertiseEndpoint(
        {
          slug,
          title,
          agentKind: `bb-${thread.providerId ?? "agent"}`,
          machine: hostname(),
          project: thread.projectId ?? "",
          status,
          statusNote,
          allowlist,
          mode,
        },
        params.signal,
      );
      owner = ep.owner;
      endpointId = ep.id;
    } catch (err) {
      relayError = err instanceof Error ? err.message : String(err);
    }

    const now = Date.now();
    db.prepare(
      `INSERT INTO shared_threads (
         thread_id, endpoint_id, owner, slug, title, mode, allowlist_json,
         status_note, cursor, created_at, updated_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
       ON CONFLICT(thread_id) DO UPDATE SET
         endpoint_id = excluded.endpoint_id,
         owner = excluded.owner,
         slug = excluded.slug,
         title = excluded.title,
         mode = excluded.mode,
         allowlist_json = excluded.allowlist_json,
         status_note = excluded.status_note,
         updated_at = excluded.updated_at`,
    ).run(
      thread.id,
      endpointId,
      owner,
      slug,
      title,
      mode,
      JSON.stringify(allowlist),
      statusNote,
      now,
      now,
    );

    notifyUi("thread-shared");
    return {
      endpointId,
      threadId: thread.id,
      relaySynced: ep !== undefined,
      relayError,
      endpoint: ep,
    };
  }

  async function syncThreadStatus(threadId: string, status: EndpointStatus): Promise<void> {
    const shared = getSharedByThread(threadId);
    if (!shared) return;
    try {
      await relay.updateEndpoint(shared.endpoint_id, { status });
      notifyUi("thread-status");
    } catch (err) {
      bb.log.warn(
        `Failed to update status for ${shared.endpoint_id}: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  // A restart between BB accepting a task and us recording it must not start the task twice.
  async function alreadyDelivered(threadId: string, prompt: string): Promise<boolean> {
    const containsPrompt = (parts: readonly { type: string; text?: string }[]) =>
      parts.some((part) => part.type === "text" && part.text === prompt);
    const queued = await bb.sdk.threads.queuedMessages.list({ threadId });
    if (queued.some((row) => containsPrompt(row.content))) return true;

    let beforeSeq: string | undefined;
    for (;;) {
      const page = await bb.sdk.threads.events.list({
        threadId, types: ["client/turn/requested"], order: "desc", limit: "100", beforeSeq,
      });
      if (!page.length) return false;
      if (page.some((e) => e.type === "client/turn/requested" && containsPrompt(e.data.input))) return true;
      const oldest = page[page.length - 1];
      if (page.length < 100) return false;
      beforeSeq = String(oldest.seq);
    }
  }

  // Several BB threads can use one conversation. Route each reply by its request.
  type ReplyRoute = {
    message_id: string;
    conversation_id: string;
    thread_id: string;
    from_endpoint: string;
    to_endpoint: string;
    after_seq: number;
  };
  let bridgeSignal: AbortSignal | undefined;
  const waiting = new Set<string>();
  const pendingChecks = new Set<string>();
  let checkAll = false;
  let drainingReplies = false;

  function watchAdHocReply(threadId: string | undefined, sent: RelaySendResult, inFlight = false): boolean {
    if (!threadId || !sent.message.fromEndpoint.endsWith("/_adhoc")) return false;
    db.prepare(`INSERT OR IGNORE INTO pending_replies VALUES (?, ?, ?, ?, ?, ?)`).run(
      sent.message.id, sent.conversation.id, threadId, sent.message.fromEndpoint,
      sent.message.toEndpoint, sent.message.seq,
    );
    if (inFlight) waiting.add(sent.message.id);
    else if (bridgeSignal) void drainAdHocReplies(bridgeSignal, sent.conversation.id);
    return true;
  }

  async function deliverReply(row: ReplyRoute, reply: RelayMessage, signal: AbortSignal): Promise<void> {
    const existing = db.prepare(`SELECT status FROM routed_replies WHERE reply_id = ?`)
      .get(reply.id) as { status: string } | undefined;
    if (existing?.status === "acked") return;
    if (existing?.status !== "sent") {
      const prompt = [
        "A reply to the Hallway message you sent arrived after the original tool call. Show the reply to your user. Send a follow-up only if your user requests one.",
        formatUntrustedInbound(reply, "collaborate", false),
      ].join("\n\n");
      // Only a retry after an interrupted dispatch needs to scan BB history.
      db.prepare(`INSERT OR IGNORE INTO routed_replies VALUES (?, ?, 'dispatching')`)
        .run(reply.id, row.message_id);
      if (!existing || !await alreadyDelivered(row.thread_id, prompt)) {
        await bb.sdk.threads.send({
          threadId: row.thread_id,
          mode: "queue-if-active",
          input: [{ type: "text", text: prompt, mentions: [] }],
        });
      }
      db.prepare(`UPDATE routed_replies SET status = 'sent' WHERE reply_id = ?`).run(reply.id);
    }
    if (reply.state !== "acked") await relay.ackMessage(reply.id, signal);
    db.prepare(`UPDATE routed_replies SET status = 'acked' WHERE reply_id = ?`).run(reply.id);
  }

  async function checkReplies(conversationId: string, signal: AbortSignal): Promise<void> {
    const rows = db.prepare(`SELECT * FROM pending_replies WHERE conversation_id = ?`)
      .all(conversationId) as ReplyRoute[];
    const routes = new Map(rows.filter((row) => !waiting.has(row.message_id)).map((row) => [row.message_id, row]));
    if (!routes.size) return;
    const { conversation, messages } = await relay.getConversation(conversationId, signal);
    const failed = new Set<string>();
    for (const reply of messages) {
      if (signal.aborted) return;
      const row = reply.replyTo && routes.get(reply.replyTo);
      if (!row || failed.has(row.message_id) || reply.seq <= row.after_seq ||
          reply.toEndpoint !== row.from_endpoint || reply.fromUser !== row.to_endpoint.split("/")[0] ||
          !["queued", "delivered", "acked"].includes(reply.state)) continue;
      try {
        await deliverReply(row, reply, signal);
      } catch (error) {
        failed.add(row.message_id);
        if (!signal.aborted) bb.log.warn(`Hallway reply ${reply.id} pending: ${String(error)}`);
      }
    }
    const rejected = new Set(messages.filter((m) => m.state === "rejected").map((m) => m.id));
    for (const row of routes.values()) {
      if (!failed.has(row.message_id) && (conversation.state === "closed" || rejected.has(row.message_id))) {
        db.prepare(`DELETE FROM pending_replies WHERE message_id = ?`).run(row.message_id);
      }
    }
  }

  // Routes can live for the whole lifetime of a BB thread. On a heartbeat
  // check the unacknowledged inbox once, rather than downloading every old chat.
  async function reconcileReplies(signal: AbortSignal): Promise<void> {
    const endpoints = db.prepare(`SELECT DISTINCT from_endpoint FROM pending_replies`)
      .all() as { from_endpoint: string }[];
    for (const { from_endpoint } of endpoints) {
      let after = 0;
      try {
        while (!signal.aborted) {
          const inbox = await relay.getInbox(from_endpoint, after, signal);
          for (const id of new Set(inbox.messages.map((m) => m.conversationId))) {
            await drainAdHocReplies(signal, id);
          }
          if (inbox.messages.length < 50 || !(inbox.cursor > after)) break;
          after = inbox.cursor;
        }
      } catch (error) {
        if (!signal.aborted) bb.log.debug(`Could not check Hallway inbox: ${String(error)}`);
      }
    }
  }

  async function drainAdHocReplies(signal: AbortSignal, conversationId?: string): Promise<void> {
    if (signal.aborted) return;
    if (conversationId) pendingChecks.add(conversationId);
    else checkAll = true;
    if (drainingReplies) return;
    drainingReplies = true;
    try {
      while (!signal.aborted && (checkAll || pendingChecks.size)) {
        if (checkAll) {
          checkAll = false;
          for (const row of db.prepare(`SELECT DISTINCT conversation_id FROM pending_replies`).all() as { conversation_id: string }[]) {
            pendingChecks.add(row.conversation_id);
          }
        }
        for (const id of [...pendingChecks]) {
          if (signal.aborted) return;
          // A wakeup during the read re-adds this ID for the next pass.
          pendingChecks.delete(id);
          try {
            await checkReplies(id, AbortSignal.any([signal, AbortSignal.timeout(15_000)]));
          } catch (error) {
            if (!signal.aborted) bb.log.debug(`Could not check Hallway replies in ${id}: ${String(error)}`);
          }
        }
      }
    } finally {
      drainingReplies = false;
    }
  }

  async function deliverInboundMessage(shared: SharedThreadRow, msg: RelayMessage): Promise<void> {
    const existing = db
      .prepare(`SELECT status, fork_thread_id FROM handled_messages WHERE message_id = ?`)
      .get(msg.id) as Pick<HandledMessageRow, "status" | "fork_thread_id"> | undefined;
    if (existing && existing.status !== "dispatching") {
      await relay.ackMessage(msg.id);
      return;
    }

    const initialStatus = shared.mode === "ask-only" ? "running" : "dispatching";
    const childId = existing ? existing.fork_thread_id : shared.mode === "collaborate"
      ? collaboratorThreads(shared.thread_id).find((c) => c.handle === msg.fromUser)?.threadId ?? null
      : null;
    db.prepare(
      `INSERT OR IGNORE INTO handled_messages (
         message_id, thread_id, fork_thread_id, replied, created_at,
         from_user, from_endpoint, conversation_id, body_preview,
         reply_preview, delivery_mode, status, error_text, completed_at
       ) VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?, '', ?, ?, '', NULL)`,
    ).run(
      msg.id,
      shared.thread_id,
      childId,
      msg.createdAt || Date.now(),
      msg.fromUser,
      msg.fromEndpoint,
      msg.conversationId,
      msg.body.slice(0, 600),
      shared.mode,
      initialStatus,
    );
    notifyUi("message-received");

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
        notifyUi("fork-started");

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
            markMessageReplied(msg.id, answer);
          } else {
            db.prepare(
              `UPDATE handled_messages SET status = 'failed', error_text = 'Fork finished without output', completed_at = ? WHERE message_id = ?`,
            ).run(Date.now(), msg.id);
            notifyUi("fork-failed");
          }
        }
      } catch (err) {
        const errMsg = err instanceof Error ? err.message : String(err);
        bb.log.error(
          `ask-only fork handling failed for ${msg.id} on ${shared.endpoint_id}: ${errMsg}`,
        );
        db.prepare(
          `UPDATE handled_messages SET status = 'failed', error_text = ?, completed_at = ? WHERE message_id = ?`,
        ).run(errMsg.slice(0, 400), Date.now(), msg.id);
        notifyUi("fork-failed");
      } finally {
        if (forkId) {
          await bb.sdk.threads.archive({ threadId: forkId }).catch(() => {});
          await bb.sdk.threads.stop({ threadId: forkId }).catch(() => {});
        }
      }
    } else {
      const destination = childId ?? shared.thread_id;
      const { trustedUsers } = await settings.get();
      const trustedSet = new Set(
        trustedUsers
          .split(/[\s,]+/)
          .map((s) => s.trim().toLowerCase())
          .filter((s) => s.length > 0 && s !== "*"),
      );
      const isTrustedCoOwner =
        typeof msg.fromUser === "string" && trustedSet.has(msg.fromUser.toLowerCase());
      const prompt = formatUntrustedInbound(msg, "collaborate", false, isTrustedCoOwner);
      if (!existing || !await alreadyDelivered(destination, prompt)) {
        await bb.sdk.threads.send({
          threadId: destination,
          mode: "queue-if-active",
          input: [{ type: "text", text: prompt, mentions: [] }],
        });
      }
      db.prepare(
        `UPDATE handled_messages SET status = 'queued', completed_at = ? WHERE message_id = ? AND replied = 0`,
      ).run(Date.now(), msg.id);
      notifyUi("message-queued-collaborate");
    }

    await relay.ackMessage(msg.id);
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
            // Each pass starts from all unacknowledged items. Approval can
            // make a lower sequence eligible after a newer one was handled.
            let after = 0;
            const blockedSenders = new Set<string>();
            while (!signal?.aborted) {
              const inbox = await relay.getInbox(row.endpoint_id, after, signal);
              for (const msg of inbox.messages) {
                if (signal?.aborted) break;
                if (blockedSenders.has(msg.fromUser)) continue;
                try {
                  await deliverInboundMessage(row, msg);
                } catch (error) {
                  blockedSenders.add(msg.fromUser);
                  bb.log.warn(`Delivery pending for ${msg.id} on ${row.endpoint_id}: ${String(error)}`);
                }
              }
              if (inbox.messages.length < 50 || !(inbox.cursor > after)) break;
              after = inbox.cursor;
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

  function timelineRoutes(parentId: string) {
    return db.prepare(
      `SELECT handle, child_id AS threadId, timeline_peer AS peer
       FROM collaborator_threads WHERE parent_id = ? AND timeline_peer IS NOT NULL ORDER BY handle`,
    ).all(parentId) as { handle: string; threadId: string; peer: string }[];
  }

  // Serialize writes so a route change can invalidate any snapshot from a previous refresh.
  let publishTail: Promise<void> = Promise.resolve();
  const publishedEndpoints = new Set<string>();
  function refreshThreadViews(signal: AbortSignal, endpointId?: string): Promise<void> {
    const refresh = publishTail.then(async () => {
      const rows = listSharedRows().filter((row) => !endpointId || row.endpoint_id === endpointId);
      for (const row of rows) {
        if (signal.aborted) return;
        const routes = timelineRoutes(row.thread_id);
        if (!routes.length && !publishedEndpoints.has(row.endpoint_id)) continue;
        const allowed = new Set<string>(JSON.parse(row.allowlist_json));
        const grants = await Promise.all(routes
          .filter(({ handle }) => row.mode === "collaborate" && allowed.has(handle))
          .map(async ({ handle, threadId, peer }) => {
            try {
              const [thread, timeline] = await Promise.all([
                bb.sdk.threads.get({ threadId, signal }),
                bb.sdk.threads.timeline({ threadId, signal, segmentLimit: "30", includeNestedRows: "true" }),
              ]);
              if (thread.archivedAt || thread.deletedAt ||
                  (thread.parentThreadId !== row.thread_id && thread.sourceThreadId !== row.thread_id)) return null;
              return { recipient: handle, peerId: peer === "relay" ? null : peer, snapshot: projectTimeline(thread, timeline) };
            } catch {
              return null;
            }
          }));
        if (signal.aborted) return;
        try {
          await relay.publishThreadViews(row.endpoint_id, grants.filter((grant) => grant !== null), signal);
          if (grants.some((grant) => grant !== null)) publishedEndpoints.add(row.endpoint_id);
          else publishedEndpoints.delete(row.endpoint_id);
        } catch (error) {
          if (!signal.aborted) bb.log.debug(`Hallway timeline publication failed for ${row.endpoint_id}: ${String(error)}`);
        }
      }
      for (const id of publishedEndpoints) {
        if (!getSharedByEndpoint(id)) publishedEndpoints.delete(id);
      }
    });
    publishTail = refresh.catch(() => {});
    return refresh;
  }

  bb.background.service("hallway-thread-views", {
    async start(signal) {
      while (!signal.aborted) {
        await refreshThreadViews(AbortSignal.any([signal, AbortSignal.timeout(5_000)])).catch(() => {});
        await sleepAbortable(2_000, signal);
      }
    },
  });

  async function readPeerChat(endpointId: string, id: string, signal?: AbortSignal) {
    const { conversation, messages } = await relay.getConversation(id, signal);
    if (conversation.id !== id || conversation.targetEndpoint !== endpointId ||
        !conversation.initiatorEndpoint.endsWith("/_adhoc")) {
      throw new Error("That conversation belongs to a different Hallway thread.");
    }
    return { conversationId: id, messages: messages.slice(-100) };
  }

  // Register RPC handlers for the BB visual UI (app.tsx)
  bb.rpc.register(rpcContract, {
    thread_view({ endpointId, after }, ctx) {
      return relay.threadView(endpointId, after, ctx.experimental_signal);
    },

    async shared_with_me(_input, ctx) {
      const [me, endpoints] = await Promise.all([
        relay.whoami(ctx.experimental_signal),
        relay.listEndpoints({ includeOffline: true }, ctx.experimental_signal),
      ]);
      return { recipient: me.handle, threads: recipientThreads(me.handle, endpoints) };
    },

    async state(_input, ctx) {
      const cfg = await settings.get();
      const sharedRows = listSharedRows();
      const handledRows = listHandledRows(100);

      // Fetch live relay info (graceful offline fallback so local shared threads & forks always render)
      let relayConnected = false;
      let relayError: string | null = null;
      let me: RelayUserInfo | null = null;
      let directory: RelayEndpoint[] = [];
      let approvals: RelayMessage[] = [];

      try {
        const [who, eps, pending] = await Promise.all([
          relay.whoami(ctx.experimental_signal),
          relay.listEndpoints({ includeOffline: true }, ctx.experimental_signal),
          relay.listApprovals(ctx.experimental_signal),
        ]);
        me = who;
        directory = eps;
        approvals = pending;
        relayConnected = true;
      } catch (err) {
        relayError = err instanceof Error ? err.message : String(err);
      }

      const dirById = new Map(directory.map((e) => [e.id, e]));

      // Fetch project names for readable badges
      const projectNames = new Map<string, string>();
      try {
        const projects = await bb.sdk.projects.list({
          includePersonal: true,
          signal: ctx.experimental_signal,
        });
        for (const p of projects) {
          projectNames.set(p.id, p.name);
        }
      } catch {
        // ignore
      }

      // Enrich shared threads with live BB thread status/title
      const threadIds = sharedRows.map((r) => r.thread_id);
      const bbThreadsById = new Map<
        string,
        { title: string; status: string; providerId: string | null; projectId: string | null }
      >();
      if (threadIds.length > 0) {
        try {
          const listed = await bb.sdk.threads.list({
            threadIds,
            includeHidden: true,
            limit: threadIds.length,
            signal: ctx.experimental_signal,
          });
          for (const t of listed) {
            bbThreadsById.set(t.id, {
              title: t.title ?? t.id,
              status: t.status,
              providerId: t.providerId ?? null,
              projectId: t.projectId ?? null,
            });
          }
        } catch {
          // fall back to stored titles
        }
      }

      const sharedByThread = new Map(sharedRows.map((r) => [r.thread_id, r]));

      const forks: ForkRecordView[] = handledRows.map((h) => {
        const parent = sharedByThread.get(h.thread_id);
        const bbParent = bbThreadsById.get(h.thread_id);
        const normalizedStatus: ForkRecordView["status"] =
          h.status === "running" || h.status === "replied" || h.status === "queued" || h.status === "failed"
            ? h.status
            : h.replied === 1
              ? "replied"
              : "queued";
        return {
          messageId: h.message_id,
          parentThreadId: h.thread_id,
          parentEndpointId: parent?.endpoint_id ?? "(unshared)",
          parentTitle: bbParent?.title || parent?.title || h.thread_id,
          forkThreadId: h.fork_thread_id,
          fromUser: h.from_user || "coworker",
          fromEndpoint: h.from_endpoint || h.from_user || "unknown",
          conversationId: h.conversation_id,
          deliveryMode: h.delivery_mode === "collaborate" ? "collaborate" : "ask-only",
          status: normalizedStatus,
          bodyPreview: h.body_preview,
          replyPreview: h.reply_preview,
          errorText: h.error_text,
          createdAt: h.created_at,
          completedAt: h.completed_at,
        };
      });

      const sharedThreads: SharedThreadView[] = sharedRows.map((r) => {
        const bbThread = bbThreadsById.get(r.thread_id);
        const remote = dirById.get(r.endpoint_id);
        const threadForks = forks.filter((f) => f.parentThreadId === r.thread_id);
        const projId = bbThread?.projectId ?? null;
        return {
          threadId: r.thread_id,
          endpointId: r.endpoint_id,
          owner: r.owner,
          slug: r.slug,
          title: bbThread?.title || r.title,
          mode: r.mode,
          allowlist: JSON.parse(r.allowlist_json) as string[],
          statusNote: r.status_note,
          threadStatus: bbThread?.status ?? "unknown",
          providerId: bbThread?.providerId ?? null,
          projectId: projId,
          projectName: projId ? (projectNames.get(projId) ?? null) : null,
          relayPresence: remote?.presence ?? null,
          relayStatus: remote?.status ?? null,
          collaborators: collaboratorThreads(r.thread_id),
          forkCount: threadForks.length,
          runningForkCount: threadForks.filter((f) => f.status === "running").length,
          createdAt: r.created_at,
          updatedAt: r.updated_at,
        };
      });

      return {
        relayUrl: cfg.relayUrl,
        relayConnected,
        relayError,
        me,
        defaultAllowlist: cfg.defaultAllowlist,
        defaultMode: cfg.defaultMode as EndpointMode,
        sharedThreads,
        forks,
        directory,
        approvals,
      };
    },

    async candidate_threads(_input, ctx) {
      const sharedSet = new Set(listSharedRows().map((r) => r.thread_id));
      const [threads, projects] = await Promise.all([
        bb.sdk.threads.list({
          archived: false,
          includeHidden: false,
          limit: 500,
          signal: ctx.experimental_signal,
        }),
        bb.sdk.projects
          .list({ includePersonal: true, signal: ctx.experimental_signal })
          .catch(() => []),
      ]);
      const projNames = new Map(projects.map((p) => [p.id, p.name]));

      // Sort by most recently updated first
      const sorted = [...threads].sort(
        (a, b) => (b.updatedAt ?? b.createdAt ?? 0) - (a.updatedAt ?? a.createdAt ?? 0),
      );

      return {
        threads: sorted.map((t) => ({
          id: t.id,
          title: t.title || t.titleFallback || t.id,
          status: t.status,
          projectId: t.projectId ?? null,
          projectName: t.projectId ? (projNames.get(t.projectId) ?? null) : null,
          providerId: t.providerId ?? null,
          pinned: Boolean(t.pinnedAt),
          updatedAt: t.updatedAt ?? null,
          alreadyShared: sharedSet.has(t.id),
        })),
      };
    },

    async share_thread(input, ctx) {
      const res = await shareThreadInternal({
        threadId: input.threadId,
        slug: input.slug,
        title: input.title,
        allowlist: input.allowlist,
        mode: input.mode,
        statusNote: input.statusNote,
        signal: ctx.experimental_signal,
      });
      return {
        endpointId: res.endpointId,
        threadId: res.threadId,
        relaySynced: res.relaySynced,
        relayError: res.relayError,
      };
    },

    async update_shared(input, ctx) {
      const existing = getSharedByThread(input.threadId);
      if (!existing) {
        throw new Error(`Thread ${input.threadId} is not shared on Hallway`);
      }
      const nextMode = (input.mode ?? existing.mode) as EndpointMode;
      const nextAllowlist =
        input.allowlist ?? (JSON.parse(existing.allowlist_json) as string[]);
      const nextNote = input.statusNote ?? existing.status_note;

      let relayError: string | null = null;
      try {
        await relay.updateEndpoint(
          existing.endpoint_id,
          { mode: nextMode, allowlist: nextAllowlist, statusNote: nextNote },
          ctx.experimental_signal,
        );
      } catch (err) {
        relayError = err instanceof Error ? err.message : String(err);
      }

      db.prepare(
        `UPDATE shared_threads SET mode = ?, allowlist_json = ?, status_note = ?, updated_at = ? WHERE thread_id = ?`,
      ).run(nextMode, JSON.stringify(nextAllowlist), nextNote, Date.now(), input.threadId);
      notifyUi("thread-updated");
      return { ok: true, relayError };
    },

    async unshare_thread({ threadId }, ctx) {
      const existing = getSharedByThread(threadId);
      if (existing) {
        await relay.unadvertiseEndpoint(existing.endpoint_id, ctx.experimental_signal).catch(() => {});
        db.prepare(`DELETE FROM shared_threads WHERE thread_id = ?`).run(threadId);
        notifyUi("thread-unshared");
      }
      return { ok: true };
    },

    async approve_message({ messageId, addToAllowlist }, ctx) {
      await relay.approveMessage(messageId, Boolean(addToAllowlist), ctx.experimental_signal);
      notifyUi("message-approved");
      void drainAllSharedInboxes();
      return { ok: true };
    },

    async reject_message({ messageId }, ctx) {
      await relay.rejectMessage(messageId, ctx.experimental_signal);
      notifyUi("message-rejected");
      return { ok: true };
    },

    async peer_chat({ endpointId, conversationId }, ctx) {
      if (conversationId) return readPeerChat(endpointId, conversationId, ctx.experimental_signal);
      const [cfg, me] = await Promise.all([settings.get(), relay.whoami(ctx.experimental_signal)]);
      const saved = db.prepare(`SELECT conversation_id FROM peer_chats
        WHERE relay_url = ? AND owner = ? AND endpoint_id = ?`)
        .get(cfg.relayUrl, me.handle, endpointId) as { conversation_id: string } | undefined;
      if (!saved) return { conversationId: null, messages: [] };
      try {
        return await readPeerChat(endpointId, saved.conversation_id, ctx.experimental_signal);
      } catch (error) {
        if (error instanceof Error && "status" in error && error.status === 404) {
          return { conversationId: null, messages: [] };
        }
        throw error;
      }
    },

    async send_message({ toEndpoint, body, fromThreadId, conversationId }, ctx) {
      const shared = fromThreadId ? getSharedByThread(fromThreadId) : undefined;
      if (conversationId) await readPeerChat(toEndpoint, conversationId, ctx.experimental_signal);
      const cfg = await settings.get();
      const res = await relay.sendMessage(
        {
          toEndpoint,
          fromEndpoint: shared?.endpoint_id,
          conversationId,
          body,
        },
        ctx.experimental_signal,
      );
      if (!shared) {
        db.prepare(`INSERT OR REPLACE INTO peer_chats VALUES (?, ?, ?, ?)`)
          .run(cfg.relayUrl, res.message.fromEndpoint.split("/")[0], toEndpoint, res.conversation.id);
      }
      notifyUi("message-sent");
      return {
        messageId: res.message.id,
        conversationId: res.conversation.id,
        requiresApproval: res.requiresApproval,
        targetPresence: res.targetPresence,
      };
    },
  });

  // Register global agent tools so running threads always have Hallway capabilities without restart
  bb.agents.registerTool({
    name: "hallway_list_agents",
    description:
      "List coworkers' advertised coding agents in Hallway (title, status, online/machine-offline presence, mode, status note).",
    presentation: {
      label: { pending: "Listing Hallway agents", completed: "Listed Hallway agents" },
    },
    parameters: z.object({
      owner: z.string().optional().describe("Filter by coworker handle (e.g. 'carl')"),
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
      toEndpoint: z.string().min(3).describe("Target endpoint id, e.g. 'carl/payments'"),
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
      watchAdHocReply(threadId, result);
      notifyUi("tool-send");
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
      toEndpoint: z.string().min(3).describe("Target endpoint id, e.g. 'carl/payments'"),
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
        watchAdHocReply(threadId, sent);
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
        watchAdHocReply(threadId, sent);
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

      const watching = watchAdHocReply(threadId, sent, true);
      let waited: Awaited<ReturnType<RelayHttpClient["waitForReply"]>> | undefined;
      try {
        waited = await relay.waitForReply(sent.conversation.id, {
          afterSeq: sent.message.seq,
          replyTo: sent.message.id,
          timeoutMs: timeoutSeconds * 1000,
          signal,
        });
      } finally {
        if (watching) {
          waiting.delete(sent.message.id);
          // A synchronous answer already reached BB via the tool result.
          // Acknowledge it and reconcile any follow-ups that raced the wait.
          if (waited?.reply) {
            db.prepare(`INSERT OR IGNORE INTO routed_replies VALUES (?, ?, 'sent')`)
              .run(waited.reply.id, sent.message.id);
          }
          if (bridgeSignal) void drainAdHocReplies(bridgeSignal, sent.conversation.id);
        }
      }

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
          note: `No reply within ${timeoutSeconds}s. Use hallway_wait_for_reply with conversationId, afterSeq and sentMessageId to check again.`,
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
    name: "hallway_wait_for_reply",
    description: "Use conversationId, afterSeq and sentMessageId to check a question without resending. Omit sentMessageId to wait for any later reply.",
    parameters: z.object({
      conversationId: z.string().min(1),
      afterSeq: z.number().int().nonnegative(),
      sentMessageId: z.string().min(1).optional(),
      timeoutSeconds: z.number().int().min(1).max(60).optional().default(15),
    }),
    async execute({ conversationId, afterSeq, sentMessageId, timeoutSeconds }, { signal }) {
      const { reply } = await relay.waitForReply(conversationId, {
        afterSeq, replyTo: sentMessageId, timeoutMs: timeoutSeconds * 1000, signal,
      });
      return JSON.stringify({
        status: reply ? "replied" : "timed_out",
        conversationId,
        reply: reply ? formatUntrustedInbound(reply, "collaborate", false) : null,
      });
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
      markMessageReplied(messageId, body);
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
      notifyUi("note-updated");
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
    notifyUi("thread-archived");
  });
  bb.events.on("thread.deleted", async ({ thread }) => {
    db.prepare(`DELETE FROM pending_replies WHERE thread_id = ?`).run(thread.id);
    const shared = getSharedByThread(thread.id);
    if (!shared) return;
    await relay.unadvertiseEndpoint(shared.endpoint_id).catch(() => {});
    db.prepare(`DELETE FROM shared_threads WHERE thread_id = ?`).run(thread.id);
    notifyUi("thread-deleted");
  });

  // SSE wakeups plus periodic reconciliation of unacknowledged messages.
  bb.background.service("hallway-bridge", {
    async start(signal) {
      bridgeSignal = signal;
      let backoffMs = 1_000;

      const relayWatch = createRelayWatch({
        alertAfterMs: RELAY_DOWN_ALERT_MS,
        async notify(title, body) {
          bb.log.warn(`${title}: ${body}`);
          notifyUi("relay-reachability");
          const { channels } = await bb.sdk.plugins.callRpc({
            pluginId: "push-notifications",
            method: "notifications.send",
            input: { title, body },
            outputSchema: z.object({ channels: z.array(z.string()) }),
          });
          if (!channels.length) throw new Error("no notification channel received it");
        },
      });

      const heartbeatLoop = (async () => {
        while (!signal.aborted) {
          await sleepAbortable(30_000, signal);
          if (signal.aborted) break;
          try {
            let reachable = true;
            try {
              await relay.whoami(AbortSignal.any([signal, AbortSignal.timeout(10_000)]));
            } catch {
              reachable = false;
            }
            if (signal.aborted) break;
            await (reachable ? relayWatch.up() : relayWatch.down());
          } catch (error) {
            bb.log.warn(`Could not send the Hallway relay notification: ${String(error)}`);
          }
          const rows = listSharedRows();
          for (const row of rows) {
            if (signal.aborted) break;
            try {
              await relay.updateEndpoint(row.endpoint_id, {}, signal);
            } catch {
              // ignore transient offline
            }
          }
          await Promise.all([drainAllSharedInboxes(signal), reconcileReplies(signal)]);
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
                if (!evt.endpointId || evt.endpointId.endsWith("/_adhoc")) {
                  void drainAdHocReplies(signal, evt.conversationId);
                  bb.realtime.publish("hallway-chat-changed", { conversationId: evt.conversationId ?? null });
                }
              }
              if (
                evt.type === "message.pending-approval" ||
                evt.type === "endpoint.updated"
              ) {
                notifyUi(evt.type);
              }
            },
            () => {
              backoffMs = 1_000;
              notifyUi("sse-connected");
              void drainAllSharedInboxes(signal);
              void drainAdHocReplies(signal);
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
      if (bridgeSignal === signal) bridgeSignal = undefined;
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
              description: "Incoming delivery mode: ask-only (forked side-chat) or collaborate (assigned child or main thread)",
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

            const res = await shareThreadInternal({
              threadId,
              slug: input.options.slug,
              title: input.options.title,
              allowlist:
                input.options.allow !== undefined
                  ? parseAllowlistCsv(input.options.allow)
                  : undefined,
              mode: input.options.mode as EndpointMode | undefined,
              statusNote: input.options.note,
              signal: ctx.signal,
            });

            if (!res.relaySynced) {
              throw new PluginCliError(`Saved locally, but relay sync failed: ${res.relayError}`, {
                code: "relay_unreachable",
              });
            }

            return {
              exitCode: 0,
              stdout: input.options.json
                ? JSON.stringify(res.endpoint, null, 2)
                : `Shared ${res.threadId} as ${res.endpointId} (mode=${res.endpoint?.mode}, allow=[${res.endpoint?.allowlist.join(", ")}])`,
            };
          },
        }),

        route: cliCommand({
          summary: "Assign a collaborator's incoming tasks to a persistent BB child thread",
          positionals: [
            { name: "parent", description: "Shared coordinator thread ID", required: true },
            { name: "handle", description: "Verified Hallway sender handle", required: true },
            { name: "child", description: "Destination child thread ID", required: false },
          ],
          options: {
            clear: { type: "boolean", description: "Remove this collaborator's assignment" },
            "timeline-peer": { type: "string", description: "Enable the child timeline for this Hallway P2P device key, or use relay for an authenticated central relay user" },
            "no-timeline": { type: "boolean", description: "Revoke timeline access and keep message routing" },
          },
          async run(input, ctx) {
            const { parent, child } = input.positionals;
            const handle = input.positionals.handle.trim().toLowerCase();
            if (!handle || handle === "*") throw new Error("Specify one Hallway handle.");
            const peer = input.options["timeline-peer"]?.trim().toLowerCase();
            const noTimeline = input.options["no-timeline"];
            if (input.options.clear && (child || peer !== undefined || noTimeline)) throw new Error("Use --clear on its own.");
            if (peer !== undefined && noTimeline) throw new Error("Choose whether to share or revoke the timeline.");
            const shared = getSharedByThread(parent);
            if (peer !== undefined) {
              if (peer !== "relay" && !/^[a-f0-9]{64}$/.test(peer)) throw new Error("Enter the coworker's full Hallway peer ID.");
              if (shared?.mode !== "collaborate" || !(JSON.parse(shared.allowlist_json) as string[]).includes(handle)) {
                throw new Error("Add this handle explicitly to the shared thread's collaborate allowlist first.");
              }
            }
            if (child) {
              const t = await bb.sdk.threads.get({ threadId: child, signal: ctx.signal });
              if (t.archivedAt || t.deletedAt || (t.parentThreadId !== parent && t.sourceThreadId !== parent)) {
                throw new Error("Choose a live child or fork of this coordinator.");
              }
              db.prepare(`INSERT INTO collaborator_threads (parent_id, handle, child_id) VALUES (?, ?, ?)
                ON CONFLICT(parent_id, handle) DO UPDATE SET
                  timeline_peer = CASE WHEN child_id = excluded.child_id THEN timeline_peer ELSE NULL END,
                  child_id = excluded.child_id`).run(parent, handle, child);
            } else if (input.options.clear) {
              db.prepare(`DELETE FROM collaborator_threads WHERE parent_id = ? AND handle = ?`).run(parent, handle);
            }
            const assigned = collaboratorThreads(parent).find((c) => c.handle === handle);
            if (peer !== undefined || noTimeline) {
              if (!assigned) throw new Error("Assign a child thread to this collaborator first.");
              db.prepare(`UPDATE collaborator_threads SET timeline_peer = ? WHERE parent_id = ? AND handle = ?`)
                .run(peer ?? null, parent, handle);
            }
            if (child || input.options.clear || peer !== undefined || noTimeline) {
              if (shared) {
                const timeout = AbortSignal.timeout(7_000);
                await refreshThreadViews(ctx.signal ? AbortSignal.any([ctx.signal, timeout]) : timeout, shared.endpoint_id);
              }
              notifyUi("collaborator-route");
            }
            return { exitCode: 0, stdout: `${handle} → ${assigned?.threadId ?? parent}` };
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
            notifyUi("thread-unshared");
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
            notifyUi("message-approved");
            void drainAllSharedInboxes();
            return { exitCode: 0, stdout: `Approved ${msg.id} (state=${msg.state})` };
          },
        }),

        reject: cliCommand({
          summary: "Reject a pending Hallway message",
          positionals: [{ name: "messageId", description: "Message ID (msg_*)", required: true }],
          async run(input, ctx) {
            const msg = await relay.rejectMessage(input.positionals.messageId, ctx.signal);
            notifyUi("message-rejected");
            return { exitCode: 0, stdout: `Rejected ${msg.id}` };
          },
        }),
      },
    }),
  );

  bb.log.info("Hallway plugin loaded");
}
