import { randomBytes, createHash } from "node:crypto";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  DEFAULT_ENDPOINT_TTL_MS,
  DEFAULT_TURN_BUDGET,
  MAX_MESSAGE_BYTES,
  parseEndpointId,
  type AdvertiseEndpointInput,
  type AuditEntry,
  type Conversation,
  type ConversationDetail,
  type Endpoint,
  type EndpointMode,
  type EndpointPresence,
  type EndpointStatus,
  type Message,
  type MessageState,
  type SendMessageResult,
  type UpdateEndpointInput,
} from "@hallway/protocol";

export class RelayError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.name = "RelayError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

function genId(prefix: string): string {
  return `${prefix}_${randomBytes(6).toString("hex")}`;
}

function hashToken(raw: string): string {
  return createHash("sha256").update(raw).digest("hex");
}

interface EndpointRow {
  id: string;
  owner: string;
  slug: string;
  title: string;
  description: string;
  agent_kind: string;
  machine: string;
  project: string;
  branch: string;
  status: string;
  status_note: string;
  allowlist_json: string;
  mode: string;
  last_seen_at: number;
  ttl_ms: number;
  created_at: number;
  updated_at: number;
}

interface ConversationRow {
  id: string;
  initiator_user: string;
  initiator_endpoint: string;
  target_user: string;
  target_endpoint: string;
  turn_count: number;
  turn_budget: number;
  state: string;
  created_at: number;
  updated_at: number;
}

interface MessageRow {
  seq: number;
  id: string;
  conversation_id: string;
  from_user: string;
  from_endpoint: string;
  to_user: string;
  to_endpoint: string;
  body: string;
  reply_to: string | null;
  state: string;
  created_at: number;
  updated_at: number;
  acked_at: number | null;
}

interface AuditRow {
  seq: number;
  event_type: string;
  actor: string;
  endpoint_id: string | null;
  conversation_id: string | null;
  message_id: string | null;
  detail_json: string;
  created_at: number;
}

export class RelayStore {
  private readonly db: DatabaseSync;
  private readonly nowFn: () => number;

  constructor(dbPath: string, nowFn: () => number = () => Date.now()) {
    if (dbPath !== ":memory:") {
      mkdirSync(dirname(dbPath), { recursive: true });
    }
    this.db = new DatabaseSync(dbPath);
    this.nowFn = nowFn;
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.migrate();
  }

  close(): void {
    this.db.close();
  }

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS users (
        handle TEXT PRIMARY KEY,
        login TEXT NOT NULL,
        display_name TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        last_seen_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS tokens (
        token_hash TEXT PRIMARY KEY,
        handle TEXT NOT NULL,
        label TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS endpoints (
        id TEXT PRIMARY KEY,
        owner TEXT NOT NULL,
        slug TEXT NOT NULL,
        title TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        agent_kind TEXT NOT NULL DEFAULT 'generic',
        machine TEXT NOT NULL DEFAULT '',
        project TEXT NOT NULL DEFAULT '',
        branch TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'idle',
        status_note TEXT NOT NULL DEFAULT '',
        allowlist_json TEXT NOT NULL DEFAULT '[]',
        mode TEXT NOT NULL DEFAULT 'ask-only',
        last_seen_at INTEGER NOT NULL,
        ttl_ms INTEGER NOT NULL DEFAULT ${DEFAULT_ENDPOINT_TTL_MS},
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_endpoints_owner ON endpoints(owner);

      CREATE TABLE IF NOT EXISTS conversations (
        id TEXT PRIMARY KEY,
        initiator_user TEXT NOT NULL,
        initiator_endpoint TEXT NOT NULL,
        target_user TEXT NOT NULL,
        target_endpoint TEXT NOT NULL,
        turn_count INTEGER NOT NULL DEFAULT 0,
        turn_budget INTEGER NOT NULL DEFAULT ${DEFAULT_TURN_BUDGET},
        state TEXT NOT NULL DEFAULT 'open',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS reply_grants (
        conversation_id TEXT NOT NULL,
        granted_user TEXT NOT NULL,
        target_endpoint TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (conversation_id, granted_user, target_endpoint)
      );

      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        id TEXT NOT NULL UNIQUE,
        conversation_id TEXT NOT NULL,
        from_user TEXT NOT NULL,
        from_endpoint TEXT NOT NULL,
        to_user TEXT NOT NULL,
        to_endpoint TEXT NOT NULL,
        body TEXT NOT NULL,
        reply_to TEXT,
        state TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        acked_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_messages_inbox ON messages(to_endpoint, state, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_conv ON messages(conversation_id, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_approvals ON messages(to_user, state, seq);

      CREATE TABLE IF NOT EXISTS audit (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        actor TEXT NOT NULL,
        endpoint_id TEXT,
        conversation_id TEXT,
        message_id TEXT,
        detail_json TEXT NOT NULL DEFAULT '{}',
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_audit_created ON audit(seq DESC);
    `);
  }

  private toEndpoint(row: EndpointRow): Endpoint {
    const now = this.nowFn();
    const presence: EndpointPresence =
      row.status === "offline" || now - row.last_seen_at > row.ttl_ms
        ? "machine-offline"
        : "online";
    return {
      id: row.id,
      owner: row.owner,
      slug: row.slug,
      title: row.title,
      description: row.description,
      agentKind: row.agent_kind,
      machine: row.machine,
      project: row.project,
      branch: row.branch,
      status: row.status as EndpointStatus,
      presence,
      statusNote: row.status_note,
      allowlist: JSON.parse(row.allowlist_json) as string[],
      mode: row.mode as EndpointMode,
      lastSeenAt: row.last_seen_at,
      ttlMs: row.ttl_ms,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  private toConversation(row: ConversationRow): Conversation {
    return {
      id: row.id,
      initiatorUser: row.initiator_user,
      initiatorEndpoint: row.initiator_endpoint,
      targetUser: row.target_user,
      targetEndpoint: row.target_endpoint,
      turnCount: row.turn_count,
      turnBudget: row.turn_budget,
      state: row.state as Conversation["state"],
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  private toMessage(row: MessageRow): Message {
    return {
      seq: row.seq,
      id: row.id,
      conversationId: row.conversation_id,
      fromUser: row.from_user,
      fromEndpoint: row.from_endpoint,
      toUser: row.to_user,
      toEndpoint: row.to_endpoint,
      body: row.body,
      replyTo: row.reply_to,
      state: row.state as MessageState,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      ackedAt: row.acked_at,
    };
  }

  private logAudit(params: {
    eventType: string;
    actor: string;
    endpointId?: string | null;
    conversationId?: string | null;
    messageId?: string | null;
    detail?: Record<string, unknown>;
  }): void {
    this.db
      .prepare(
        `INSERT INTO audit (event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        params.eventType,
        params.actor,
        params.endpointId ?? null,
        params.conversationId ?? null,
        params.messageId ?? null,
        JSON.stringify(params.detail ?? {}),
        this.nowFn(),
      );
  }

  upsertUser(handle: string, login: string, displayName: string): void {
    const now = this.nowFn();
    this.db
      .prepare(
        `INSERT INTO users (handle, login, display_name, created_at, last_seen_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(handle) DO UPDATE SET
           login = excluded.login,
           display_name = excluded.display_name,
           last_seen_at = excluded.last_seen_at`,
      )
      .run(handle, login, displayName, now, now);
  }

  createToken(handle: string, label: string): string {
    const raw = `hlw_${randomBytes(24).toString("hex")}`;
    const now = this.nowFn();
    this.db
      .prepare(
        `INSERT INTO tokens (token_hash, handle, label, created_at) VALUES (?, ?, ?, ?)`,
      )
      .run(hashToken(raw), handle, label, now);
    this.logAudit({
      eventType: "token.created",
      actor: handle,
      detail: { label },
    });
    return raw;
  }

  verifyToken(rawToken: string): { handle: string; login: string; displayName: string } | null {
    const row = this.db
      .prepare(
        `SELECT t.handle, u.login, u.display_name
         FROM tokens t
         LEFT JOIN users u ON u.handle = t.handle
         WHERE t.token_hash = ?`,
      )
      .get(hashToken(rawToken)) as
      | { handle: string; login: string | null; display_name: string | null }
      | undefined;
    if (!row) return null;
    return {
      handle: row.handle,
      login: row.login ?? row.handle,
      displayName: row.display_name ?? row.handle,
    };
  }

  advertiseEndpoint(owner: string, input: AdvertiseEndpointInput): Endpoint {
    const now = this.nowFn();
    const id = `${owner}/${input.slug}`;
    const allowlist = Array.from(
      new Set((input.allowlist ?? []).map((u) => u.trim().toLowerCase()).filter(Boolean)),
    );
    const existing = this.db
      .prepare(`SELECT id FROM endpoints WHERE id = ?`)
      .get(id) as { id: string } | undefined;

    if (existing) {
      this.db
        .prepare(
          `UPDATE endpoints SET
             title = ?, description = ?, agent_kind = ?, machine = ?, project = ?, branch = ?,
             status = ?, status_note = ?, allowlist_json = ?, mode = ?,
             last_seen_at = ?, ttl_ms = ?, updated_at = ?
           WHERE id = ?`,
        )
        .run(
          input.title,
          input.description ?? "",
          input.agentKind ?? "generic",
          input.machine ?? "",
          input.project ?? "",
          input.branch ?? "",
          input.status ?? "idle",
          input.statusNote ?? "",
          JSON.stringify(allowlist),
          input.mode ?? "ask-only",
          now,
          input.ttlMs ?? DEFAULT_ENDPOINT_TTL_MS,
          now,
          id,
        );
    } else {
      this.db
        .prepare(
          `INSERT INTO endpoints (
             id, owner, slug, title, description, agent_kind, machine, project, branch,
             status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          id,
          owner,
          input.slug,
          input.title,
          input.description ?? "",
          input.agentKind ?? "generic",
          input.machine ?? "",
          input.project ?? "",
          input.branch ?? "",
          input.status ?? "idle",
          input.statusNote ?? "",
          JSON.stringify(allowlist),
          input.mode ?? "ask-only",
          now,
          input.ttlMs ?? DEFAULT_ENDPOINT_TTL_MS,
          now,
          now,
        );
    }

    this.logAudit({
      eventType: existing ? "endpoint.updated" : "endpoint.advertised",
      actor: owner,
      endpointId: id,
      detail: { title: input.title, mode: input.mode ?? "ask-only", allowlist },
    });

    return this.getEndpointOrThrow(id);
  }

  updateEndpoint(owner: string, slug: string, patch: UpdateEndpointInput): Endpoint {
    const id = `${owner}/${slug}`;
    const existing = this.db
      .prepare(`SELECT * FROM endpoints WHERE id = ?`)
      .get(id) as EndpointRow | undefined;
    if (!existing) {
      throw new RelayError(404, "endpoint_not_found", `Endpoint ${id} not found`);
    }
    if (existing.owner !== owner) {
      throw new RelayError(403, "forbidden", `You do not own endpoint ${id}`);
    }

    const now = this.nowFn();
    const allowlist =
      patch.allowlist !== undefined
        ? Array.from(new Set(patch.allowlist.map((u) => u.trim().toLowerCase()).filter(Boolean)))
        : (JSON.parse(existing.allowlist_json) as string[]);

    this.db
      .prepare(
        `UPDATE endpoints SET
           title = ?, description = ?, agent_kind = ?, machine = ?, project = ?, branch = ?,
           status = ?, status_note = ?, allowlist_json = ?, mode = ?,
           last_seen_at = ?, ttl_ms = ?, updated_at = ?
         WHERE id = ?`,
      )
      .run(
        patch.title ?? existing.title,
        patch.description ?? existing.description,
        patch.agentKind ?? existing.agent_kind,
        patch.machine ?? existing.machine,
        patch.project ?? existing.project,
        patch.branch ?? existing.branch,
        patch.status ?? existing.status,
        patch.statusNote ?? existing.status_note,
        JSON.stringify(allowlist),
        patch.mode ?? existing.mode,
        now,
        patch.ttlMs ?? existing.ttl_ms,
        now,
        id,
      );

    if (
      patch.allowlist !== undefined ||
      patch.mode !== undefined ||
      patch.title !== undefined
    ) {
      this.logAudit({
        eventType: "endpoint.updated",
        actor: owner,
        endpointId: id,
        detail: { ...patch, allowlist },
      });
    }

    return this.getEndpointOrThrow(id);
  }

  deleteEndpoint(owner: string, slug: string): void {
    const id = `${owner}/${slug}`;
    const existing = this.db
      .prepare(`SELECT owner FROM endpoints WHERE id = ?`)
      .get(id) as { owner: string } | undefined;
    if (!existing) {
      throw new RelayError(404, "endpoint_not_found", `Endpoint ${id} not found`);
    }
    if (existing.owner !== owner) {
      throw new RelayError(403, "forbidden", `You do not own endpoint ${id}`);
    }
    this.db.prepare(`DELETE FROM endpoints WHERE id = ?`).run(id);
    this.logAudit({
      eventType: "endpoint.unadvertised",
      actor: owner,
      endpointId: id,
    });
  }

  getEndpoint(id: string): Endpoint | null {
    const row = this.db
      .prepare(`SELECT * FROM endpoints WHERE id = ?`)
      .get(id) as EndpointRow | undefined;
    return row ? this.toEndpoint(row) : null;
  }

  getEndpointOrThrow(id: string): Endpoint {
    const ep = this.getEndpoint(id);
    if (!ep) {
      throw new RelayError(404, "endpoint_not_found", `Endpoint ${id} not found`);
    }
    return ep;
  }

  listEndpoints(opts?: {
    owner?: string;
    q?: string;
    includeOffline?: boolean;
  }): Endpoint[] {
    let rows: EndpointRow[];
    if (opts?.owner) {
      rows = this.db
        .prepare(`SELECT * FROM endpoints WHERE owner = ? ORDER BY updated_at DESC`)
        .all(opts.owner) as unknown as EndpointRow[];
    } else {
      rows = this.db
        .prepare(`SELECT * FROM endpoints ORDER BY updated_at DESC`)
        .all() as unknown as EndpointRow[];
    }

    let endpoints = rows.map((r) => this.toEndpoint(r));
    if (opts?.includeOffline === false) {
      endpoints = endpoints.filter((e) => e.presence === "online");
    }
    if (opts?.q) {
      const needle = opts.q.toLowerCase();
      endpoints = endpoints.filter(
        (e) =>
          e.id.toLowerCase().includes(needle) ||
          e.title.toLowerCase().includes(needle) ||
          e.description.toLowerCase().includes(needle) ||
          e.project.toLowerCase().includes(needle) ||
          e.branch.toLowerCase().includes(needle) ||
          e.statusNote.toLowerCase().includes(needle),
      );
    }
    return endpoints;
  }

  sendMessage(params: {
    fromUser: string;
    toEndpoint: string;
    fromEndpoint?: string;
    conversationId?: string;
    replyTo?: string;
    body: string;
  }): SendMessageResult {
    if (Buffer.byteLength(params.body, "utf8") > MAX_MESSAGE_BYTES) {
      throw new RelayError(
        413,
        "message_too_large",
        `Message body exceeds ${MAX_MESSAGE_BYTES} bytes`,
      );
    }

    const fromEndpoint = params.fromEndpoint ?? `${params.fromUser}/_adhoc`;
    const fromParsed = parseEndpointId(fromEndpoint);
    if (fromParsed.owner !== params.fromUser) {
      throw new RelayError(
        403,
        "invalid_from_endpoint",
        `fromEndpoint "${fromEndpoint}" must belong to authenticated user "${params.fromUser}"`,
      );
    }

    const toParsed = parseEndpointId(params.toEndpoint);
    const targetEp = this.getEndpoint(params.toEndpoint);
    const now = this.nowFn();

    // Look up or create conversation
    let convRow: ConversationRow | undefined;
    if (params.conversationId) {
      convRow = this.db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(params.conversationId) as ConversationRow | undefined;
      if (!convRow) {
        throw new RelayError(
          404,
          "conversation_not_found",
          `Conversation ${params.conversationId} not found`,
        );
      }
      if (
        convRow.initiator_user !== params.fromUser &&
        convRow.target_user !== params.fromUser
      ) {
        throw new RelayError(
          403,
          "forbidden",
          `You are not a participant in conversation ${params.conversationId}`,
        );
      }
      if (convRow.state === "closed") {
        throw new RelayError(
          409,
          "conversation_closed",
          `Conversation ${convRow.id} is closed`,
        );
      }
    }

    // Target endpoint must exist unless this is a reply to an _adhoc initiator on an existing conversation
    let hasReplyGrant = false;
    if (convRow) {
      const grant = this.db
        .prepare(
          `SELECT 1 FROM reply_grants
           WHERE conversation_id = ? AND granted_user = ? AND target_endpoint = ?`,
        )
        .get(convRow.id, params.fromUser, params.toEndpoint);
      hasReplyGrant = Boolean(grant);
    }

    if (!targetEp && !(convRow && hasReplyGrant && toParsed.slug === "_adhoc")) {
      throw new RelayError(
        404,
        "endpoint_not_found",
        `Target endpoint ${params.toEndpoint} is not advertised`,
      );
    }

    const toUser = targetEp ? targetEp.owner : toParsed.owner;
    const targetPresence: EndpointPresence = targetEp ? targetEp.presence : "online";
    const targetStatus: EndpointStatus = targetEp ? targetEp.status : "idle";

    // Check authorization: self, allowlist, or conversation-scoped reply grant
    const allowlist = targetEp ? targetEp.allowlist : [];
    const allowed =
      params.fromUser === toUser ||
      allowlist.includes("*") ||
      allowlist.includes(params.fromUser) ||
      hasReplyGrant;

    const msgState: MessageState = allowed ? "queued" : "pending-approval";

    // Check turn budget before mutating
    if (convRow && msgState === "queued" && convRow.turn_count >= convRow.turn_budget) {
      throw new RelayError(
        409,
        "budget_exhausted",
        `Conversation ${convRow.id} reached its turn budget (${convRow.turn_count}/${convRow.turn_budget}). A human must extend it.`,
      );
    }

    this.db.exec("BEGIN IMMEDIATE");
    try {
      let conversationId: string;
      if (!convRow) {
        conversationId = genId("conv");
        this.db
          .prepare(
            `INSERT INTO conversations (
               id, initiator_user, initiator_endpoint, target_user, target_endpoint,
               turn_count, turn_budget, state, created_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)`,
          )
          .run(
            conversationId,
            params.fromUser,
            fromEndpoint,
            toUser,
            params.toEndpoint,
            msgState === "queued" ? 1 : 0,
            DEFAULT_TURN_BUDGET,
            now,
            now,
          );
      } else {
        conversationId = convRow.id;
        if (msgState === "queued") {
          const nextCount = convRow.turn_count + 1;
          const nextState = nextCount >= convRow.turn_budget ? "budget-exhausted" : "open";
          this.db
            .prepare(
              `UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`,
            )
            .run(nextCount, nextState, now, conversationId);
        } else {
          this.db
            .prepare(`UPDATE conversations SET updated_at = ? WHERE id = ?`)
            .run(now, conversationId);
        }
      }

      // Grant the recipient automatic reply delivery back to the sender on this conversation
      this.db
        .prepare(
          `INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
           VALUES (?, ?, ?, ?)`,
        )
        .run(conversationId, toUser, fromEndpoint, now);

      const msgId = genId("msg");
      this.db
        .prepare(
          `INSERT INTO messages (
             id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
             body, reply_to, state, created_at, updated_at, acked_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`,
        )
        .run(
          msgId,
          conversationId,
          params.fromUser,
          fromEndpoint,
          toUser,
          params.toEndpoint,
          params.body,
          params.replyTo ?? null,
          msgState,
          now,
          now,
        );

      this.logAudit({
        eventType: msgState === "queued" ? "message.queued" : "message.pending-approval",
        actor: params.fromUser,
        endpointId: params.toEndpoint,
        conversationId,
        messageId: msgId,
        detail: {
          fromEndpoint,
          toEndpoint: params.toEndpoint,
          bytes: Buffer.byteLength(params.body, "utf8"),
          viaReplyGrant: hasReplyGrant,
        },
      });

      this.db.exec("COMMIT");

      const savedMsg = this.db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(msgId) as unknown as MessageRow;
      const savedConv = this.db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(conversationId) as unknown as ConversationRow;

      return {
        message: this.toMessage(savedMsg),
        conversation: this.toConversation(savedConv),
        targetPresence,
        targetStatus,
        requiresApproval: msgState === "pending-approval",
      };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  replyMessage(
    fromUser: string,
    messageId: string,
    body: string,
    fromEndpoint?: string,
  ): SendMessageResult {
    const orig = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as MessageRow | undefined;
    if (!orig) {
      throw new RelayError(404, "message_not_found", `Message ${messageId} not found`);
    }
    if (orig.to_user !== fromUser && orig.from_user !== fromUser) {
      throw new RelayError(
        403,
        "forbidden",
        `You are not authorized to reply to message ${messageId}`,
      );
    }

    const replyFrom =
      fromEndpoint ?? (orig.to_user === fromUser ? orig.to_endpoint : orig.from_endpoint);
    const replyToEndpoint =
      orig.to_user === fromUser ? orig.from_endpoint : orig.to_endpoint;

    return this.sendMessage({
      fromUser,
      fromEndpoint: replyFrom,
      toEndpoint: replyToEndpoint,
      conversationId: orig.conversation_id,
      replyTo: orig.id,
      body,
    });
  }

  getInbox(
    owner: string,
    endpointId: string,
    opts?: { afterSeq?: number; includeAcked?: boolean; limit?: number },
  ): { endpoint: string; messages: Message[]; cursor: number } {
    const parsed = parseEndpointId(endpointId);
    if (parsed.owner !== owner) {
      throw new RelayError(403, "forbidden", `You do not own inbox ${endpointId}`);
    }

    const afterSeq = opts?.afterSeq ?? 0;
    const limit = Math.min(Math.max(opts?.limit ?? 50, 1), 200);
    const states = opts?.includeAcked
      ? ["queued", "delivered", "acked"]
      : ["queued", "delivered"];

    const placeholders = states.map(() => "?").join(", ");
    const rows = this.db
      .prepare(
        `SELECT * FROM messages
         WHERE to_endpoint = ? AND seq > ? AND state IN (${placeholders})
         ORDER BY seq ASC
         LIMIT ?`,
      )
      .all(endpointId, afterSeq, ...states, limit) as unknown as MessageRow[];

    const now = this.nowFn();
    const toMark = rows.filter((r) => r.state === "queued").map((r) => r.id);
    if (toMark.length > 0) {
      const updateStmt = this.db.prepare(
        `UPDATE messages SET state = 'delivered', updated_at = ? WHERE id = ? AND state = 'queued'`,
      );
      for (const id of toMark) {
        updateStmt.run(now, id);
      }
      for (const row of rows) {
        if (row.state === "queued") {
          row.state = "delivered";
          row.updated_at = now;
        }
      }
    }

    const messages = rows.map((r) => this.toMessage(r));
    const cursor = messages.length > 0 ? messages[messages.length - 1]!.seq : afterSeq;
    return { endpoint: endpointId, messages, cursor };
  }

  ackMessage(owner: string, messageId: string): Message {
    const row = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as MessageRow | undefined;
    if (!row) {
      throw new RelayError(404, "message_not_found", `Message ${messageId} not found`);
    }
    if (row.to_user !== owner) {
      throw new RelayError(403, "forbidden", `Only recipient ${row.to_user} can ack ${messageId}`);
    }
    if (row.state === "pending-approval" || row.state === "rejected") {
      throw new RelayError(
        409,
        "invalid_state",
        `Cannot ack message in state "${row.state}"`,
      );
    }

    const now = this.nowFn();
    this.db
      .prepare(
        `UPDATE messages SET state = 'acked', acked_at = COALESCE(acked_at, ?), updated_at = ? WHERE id = ?`,
      )
      .run(now, now, messageId);

    this.logAudit({
      eventType: "message.acked",
      actor: owner,
      endpointId: row.to_endpoint,
      conversationId: row.conversation_id,
      messageId,
    });

    const updated = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as unknown as MessageRow;
    return this.toMessage(updated);
  }

  listApprovals(owner: string, endpointId?: string): Message[] {
    let rows: MessageRow[];
    if (endpointId) {
      const parsed = parseEndpointId(endpointId);
      if (parsed.owner !== owner) {
        throw new RelayError(403, "forbidden", `You do not own endpoint ${endpointId}`);
      }
      rows = this.db
        .prepare(
          `SELECT * FROM messages
           WHERE to_user = ? AND to_endpoint = ? AND state = 'pending-approval'
           ORDER BY seq ASC`,
        )
        .all(owner, endpointId) as unknown as MessageRow[];
    } else {
      rows = this.db
        .prepare(
          `SELECT * FROM messages
           WHERE to_user = ? AND state = 'pending-approval'
           ORDER BY seq ASC`,
        )
        .all(owner) as unknown as MessageRow[];
    }
    return rows.map((r) => this.toMessage(r));
  }

  approveMessage(
    owner: string,
    messageId: string,
    opts?: { addToAllowlist?: boolean },
  ): Message {
    const row = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as MessageRow | undefined;
    if (!row) {
      throw new RelayError(404, "message_not_found", `Message ${messageId} not found`);
    }
    if (row.to_user !== owner) {
      throw new RelayError(403, "forbidden", `Only ${row.to_user} can approve ${messageId}`);
    }
    if (row.state !== "pending-approval") {
      throw new RelayError(
        409,
        "invalid_state",
        `Message ${messageId} is in state "${row.state}", not "pending-approval"`,
      );
    }

    const conv = this.db
      .prepare(`SELECT * FROM conversations WHERE id = ?`)
      .get(row.conversation_id) as ConversationRow | undefined;
    if (!conv) {
      throw new RelayError(404, "conversation_not_found", "Conversation not found");
    }
    if (conv.turn_count >= conv.turn_budget) {
      throw new RelayError(
        409,
        "budget_exhausted",
        `Conversation ${conv.id} reached its turn budget (${conv.turn_count}/${conv.turn_budget})`,
      );
    }

    const now = this.nowFn();
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db
        .prepare(`UPDATE messages SET state = 'queued', updated_at = ? WHERE id = ?`)
        .run(now, messageId);

      const nextCount = conv.turn_count + 1;
      const nextState = nextCount >= conv.turn_budget ? "budget-exhausted" : "open";
      this.db
        .prepare(`UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`)
        .run(nextCount, nextState, now, conv.id);

      // Grant the sender conversation-scoped delivery for follow-ups in this approved conversation
      this.db
        .prepare(
          `INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
           VALUES (?, ?, ?, ?)`,
        )
        .run(conv.id, row.from_user, row.to_endpoint, now);

      if (opts?.addToAllowlist) {
        const ep = this.db
          .prepare(`SELECT allowlist_json FROM endpoints WHERE id = ?`)
          .get(row.to_endpoint) as { allowlist_json: string } | undefined;
        if (ep) {
          const list = JSON.parse(ep.allowlist_json) as string[];
          if (!list.includes(row.from_user) && !list.includes("*")) {
            list.push(row.from_user);
            this.db
              .prepare(`UPDATE endpoints SET allowlist_json = ?, updated_at = ? WHERE id = ?`)
              .run(JSON.stringify(list), now, row.to_endpoint);
          }
        }
      }

      this.logAudit({
        eventType: "message.approved",
        actor: owner,
        endpointId: row.to_endpoint,
        conversationId: row.conversation_id,
        messageId,
        detail: { fromUser: row.from_user, addToAllowlist: Boolean(opts?.addToAllowlist) },
      });

      this.db.exec("COMMIT");
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }

    const updated = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as unknown as MessageRow;
    return this.toMessage(updated);
  }

  rejectMessage(owner: string, messageId: string): Message {
    const row = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as MessageRow | undefined;
    if (!row) {
      throw new RelayError(404, "message_not_found", `Message ${messageId} not found`);
    }
    if (row.to_user !== owner) {
      throw new RelayError(403, "forbidden", `Only ${row.to_user} can reject ${messageId}`);
    }
    if (row.state !== "pending-approval") {
      throw new RelayError(
        409,
        "invalid_state",
        `Message ${messageId} is in state "${row.state}", not "pending-approval"`,
      );
    }

    const now = this.nowFn();
    this.db
      .prepare(`UPDATE messages SET state = 'rejected', updated_at = ? WHERE id = ?`)
      .run(now, messageId);

    this.logAudit({
      eventType: "message.rejected",
      actor: owner,
      endpointId: row.to_endpoint,
      conversationId: row.conversation_id,
      messageId,
      detail: { fromUser: row.from_user },
    });

    const updated = this.db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(messageId) as unknown as MessageRow;
    return this.toMessage(updated);
  }

  getConversation(user: string, conversationId: string): ConversationDetail {
    const conv = this.db
      .prepare(`SELECT * FROM conversations WHERE id = ?`)
      .get(conversationId) as ConversationRow | undefined;
    if (!conv) {
      throw new RelayError(404, "conversation_not_found", `Conversation ${conversationId} not found`);
    }
    if (conv.initiator_user !== user && conv.target_user !== user) {
      throw new RelayError(403, "forbidden", `You are not a participant in ${conversationId}`);
    }
    const msgs = this.db
      .prepare(`SELECT * FROM messages WHERE conversation_id = ? ORDER BY seq ASC`)
      .all(conversationId) as unknown as MessageRow[];
    return {
      conversation: this.toConversation(conv),
      messages: msgs.map((m) => this.toMessage(m)),
    };
  }

  findReplyAfterSeq(
    user: string,
    conversationId: string,
    afterSeq: number,
    replyTo?: string,
  ): { reply: Message | null; conversation: Conversation } {
    const detail = this.getConversation(user, conversationId);
    const reply =
      detail.messages.find(
        (m) =>
          m.seq > afterSeq &&
          (!replyTo || m.replyTo === replyTo) &&
          m.toUser === user &&
          (m.state === "queued" || m.state === "delivered" || m.state === "acked"),
      ) ?? null;
    return { reply, conversation: detail.conversation };
  }

  extendConversation(user: string, conversationId: string, extraTurns: number): Conversation {
    const conv = this.db
      .prepare(`SELECT * FROM conversations WHERE id = ?`)
      .get(conversationId) as ConversationRow | undefined;
    if (!conv) {
      throw new RelayError(404, "conversation_not_found", `Conversation ${conversationId} not found`);
    }
    if (conv.initiator_user !== user && conv.target_user !== user) {
      throw new RelayError(403, "forbidden", `You are not a participant in ${conversationId}`);
    }

    const now = this.nowFn();
    const newBudget = conv.turn_budget + extraTurns;
    const newState = conv.turn_count < newBudget ? "open" : conv.state;
    this.db
      .prepare(
        `UPDATE conversations SET turn_budget = ?, state = ?, updated_at = ? WHERE id = ?`,
      )
      .run(newBudget, newState, now, conversationId);

    this.logAudit({
      eventType: "conversation.extended",
      actor: user,
      conversationId,
      detail: { extraTurns, newBudget },
    });

    const updated = this.db
      .prepare(`SELECT * FROM conversations WHERE id = ?`)
      .get(conversationId) as unknown as ConversationRow;
    return this.toConversation(updated);
  }

  listAudit(user: string, limit = 50): AuditEntry[] {
    const capped = Math.min(Math.max(limit, 1), 200);
    const rows = this.db
      .prepare(
        `SELECT * FROM audit
         WHERE actor = ?
            OR endpoint_id LIKE ?
            OR conversation_id IN (
              SELECT id FROM conversations WHERE initiator_user = ? OR target_user = ?
            )
         ORDER BY seq DESC
         LIMIT ?`,
      )
      .all(user, `${user}/%`, user, user, capped) as unknown as AuditRow[];

    return rows.map((r) => ({
      seq: r.seq,
      eventType: r.event_type,
      actor: r.actor,
      endpointId: r.endpoint_id,
      conversationId: r.conversation_id,
      messageId: r.message_id,
      detail: JSON.parse(r.detail_json) as Record<string, unknown>,
      createdAt: r.created_at,
    }));
  }
}
