import { randomBytes } from "node:crypto";
import { mkdirSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  AdvertiseEndpointInputSchema,
  ApproveMessageInputSchema,
  DEFAULT_ENDPOINT_TTL_MS,
  DEFAULT_TURN_BUDGET,
  ExtendConversationInputSchema,
  MAX_MESSAGE_BYTES,
  SendMessageInputSchema,
  UpdateEndpointInputSchema,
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
  type UserInfo,
  type WakeupEvent,
} from "@hallway/protocol";
import { z } from "zod";
import { deriveRoomKeys, type PeerIdentity } from "./crypto.js";
import { WebRtcMesh, type ConnectedPeer, type WirePayload } from "./mesh.js";
import { buildDefaultSignaling, type SignalingTransport } from "./signaling.js";

export const P2P_NODE_VERSION = "0.1.0";
const MAX_JSON_BODY_BYTES = 64 * 1024;

class NodeHttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

function genId(prefix: string): string {
  return `${prefix}_${randomBytes(6).toString("hex")}`;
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

interface RemoteEndpointRow extends EndpointRow {
  peer_id: string;
  peer_connected: number;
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

interface OutboxRow {
  message_id: string;
  target_user: string;
  target_endpoint: string;
  payload_json: string;
  created_at: number;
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

const ReplyBodySchema = z.object({
  body: z.string().min(1),
  fromEndpoint: z.string().optional(),
});

class LocalEventHub {
  private readonly subscribers = new Set<{
    endpointId?: string;
    send: (evt: WakeupEvent) => void;
  }>();
  private readonly inboxWaiters = new Map<string, Set<() => void>>();
  private readonly convWaiters = new Map<string, Set<() => void>>();

  subscribe(sub: { endpointId?: string; send: (evt: WakeupEvent) => void }): () => void {
    this.subscribers.add(sub);
    return () => {
      this.subscribers.delete(sub);
    };
  }

  emit(event: WakeupEvent): void {
    for (const sub of this.subscribers) {
      if (sub.endpointId && event.endpointId && sub.endpointId !== event.endpointId) {
        continue;
      }
      try {
        sub.send(event);
      } catch {
        // ignore broken SSE pipe
      }
    }
    if (event.endpointId && (event.type === "message.queued" || event.type === "message.approved")) {
      const waiters = this.inboxWaiters.get(event.endpointId);
      if (waiters) {
        for (const w of waiters) w();
        waiters.clear();
      }
    }
    if (event.conversationId) {
      const waiters = this.convWaiters.get(event.conversationId);
      if (waiters) {
        for (const w of waiters) w();
        waiters.clear();
      }
    }
  }

  waitForInbox(endpointId: string, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
    return this.waitOn(this.inboxWaiters, endpointId, timeoutMs, signal);
  }

  waitForConversation(conversationId: string, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
    return this.waitOn(this.convWaiters, conversationId, timeoutMs, signal);
  }

  private waitOn(
    map: Map<string, Set<() => void>>,
    key: string,
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (timeoutMs <= 0 || signal?.aborted) return Promise.resolve(false);
    return new Promise((resolve) => {
      let set = map.get(key);
      if (!set) {
        set = new Set();
        map.set(key, set);
      }
      let settled = false;
      const cleanup = () => {
        set?.delete(onWake);
        if (set && set.size === 0) map.delete(key);
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
      };
      const onWake = () => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(true);
      };
      const onAbort = () => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(false);
      };
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(false);
      }, timeoutMs);
      timer.unref();
      set.add(onWake);
      signal?.addEventListener("abort", onAbort, { once: true });
    });
  }
}

export interface HallwayP2pNodeOptions {
  identity: PeerIdentity;
  roomName: string;
  roomSecret: string;
  dbPath: string;
  host?: string;
  port?: number;
  localToken?: string;
  signaling?: SignalingTransport;
  signalingUrls?: string[];
  enableLan?: boolean;
  iceServers?: string[];
  helloIntervalMs?: number;
  onLog?: (msg: string) => void;
}

export interface P2pNodeStatus {
  mode: "p2p";
  version: string;
  roomName: string;
  roomId: string;
  handle: string;
  peerId: string;
  publicKey: string;
  url: string;
  connectedPeers: ConnectedPeer[];
  localEndpoints: number;
  remoteEndpoints: number;
  pendingOutbox: number;
}

export interface RunningP2pNode {
  url: string;
  port: number;
  token?: string;
  identity: PeerIdentity;
  roomName: string;
  roomId: string;
  mesh: WebRtcMesh;
  getStatus: () => P2pNodeStatus;
  close: () => Promise<void>;
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(body),
    "cache-control": "no-store",
  });
  res.end(body);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > MAX_JSON_BODY_BYTES) {
      throw new NodeHttpError(413, "payload_too_large", "Request body too large");
    }
    chunks.push(buf);
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch {
    throw new NodeHttpError(400, "invalid_json", "Request body must be valid JSON");
  }
}

function parseOrThrow<O, D extends z.ZodTypeDef, I>(
  schema: z.ZodType<O, D, I>,
  input: unknown,
): O {
  const res = schema.safeParse(input);
  if (!res.success) {
    throw new NodeHttpError(
      400,
      "validation_error",
      res.error.issues[0]?.message ?? "Invalid input",
      res.error.issues,
    );
  }
  return res.data;
}

export async function startP2pNode(options: HallwayP2pNodeOptions): Promise<RunningP2pNode> {
  const { identity, roomName, roomSecret } = options;
  const { roomId, signalingKey } = deriveRoomKeys(roomSecret);

  if (options.dbPath !== ":memory:") {
    mkdirSync(dirname(options.dbPath), { recursive: true });
  }
  const db = new DatabaseSync(options.dbPath);
  db.exec("PRAGMA journal_mode = WAL;");
  db.exec("PRAGMA busy_timeout = 5000;");
  db.exec(`
    CREATE TABLE IF NOT EXISTS local_endpoints (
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

    CREATE TABLE IF NOT EXISTS remote_endpoints (
      id TEXT PRIMARY KEY,
      peer_id TEXT NOT NULL,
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
      updated_at INTEGER NOT NULL,
      peer_connected INTEGER NOT NULL DEFAULT 1
    );
    CREATE INDEX IF NOT EXISTS idx_remote_endpoints_peer ON remote_endpoints(peer_id);

    CREATE TABLE IF NOT EXISTS peer_keys (
      peer_id TEXT PRIMARY KEY,
      handle TEXT NOT NULL,
      public_key TEXT NOT NULL,
      first_seen_at INTEGER NOT NULL,
      last_seen_at INTEGER NOT NULL
    );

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
    CREATE INDEX IF NOT EXISTS idx_p2p_messages_inbox ON messages(to_endpoint, state, seq);
    CREATE INDEX IF NOT EXISTS idx_p2p_messages_conv ON messages(conversation_id, seq);
    CREATE INDEX IF NOT EXISTS idx_p2p_messages_approvals ON messages(to_user, state, seq);

    CREATE TABLE IF NOT EXISTS outbox (
      message_id TEXT PRIMARY KEY,
      target_user TEXT NOT NULL,
      target_endpoint TEXT NOT NULL,
      payload_json TEXT NOT NULL,
      created_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_p2p_outbox_user ON outbox(target_user, created_at);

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
    CREATE INDEX IF NOT EXISTS idx_audit_message ON audit(message_id);
    UPDATE messages SET state = 'delivered'
    WHERE state = 'queued' AND updated_at > created_at
      AND EXISTS (SELECT 1 FROM audit WHERE message_id = messages.id AND event_type = 'message.sent_p2p')
      AND NOT EXISTS (SELECT 1 FROM outbox WHERE message_id = messages.id);
    CREATE TABLE IF NOT EXISTS receipt_outbox (
      message_id TEXT PRIMARY KEY,
      peer_id TEXT NOT NULL,
      state TEXT NOT NULL
    );
    CREATE TRIGGER IF NOT EXISTS enqueue_receipt AFTER UPDATE OF state ON messages
    WHEN NEW.state != OLD.state AND NEW.state IN ('queued', 'acked', 'rejected')
    BEGIN
      INSERT OR REPLACE INTO receipt_outbox (message_id, peer_id, state)
      SELECT NEW.id, json_extract(detail_json, '$.p2pPeerId'), NEW.state
      FROM audit WHERE message_id = NEW.id
        AND event_type IN ('message.queued', 'message.pending-approval')
        AND json_extract(detail_json, '$.p2pPeerId') IS NOT NULL;
    END;
  `);

  const hub = new LocalEventHub();
  const pendingReceipts = new Map<
    string,
    (receipt: Extract<WirePayload, { type: "message.receipt" }>) => void
  >();

  const toLocalEndpoint = (row: EndpointRow): Endpoint => {
    const now = Date.now();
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
  };

  const toRemoteEndpoint = (row: RemoteEndpointRow): Endpoint => {
    const presence: EndpointPresence =
      row.peer_connected === 0 || row.status === "offline"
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
  };

  const toConversation = (row: ConversationRow): Conversation => ({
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
  });

  const toMessage = (row: MessageRow): Message => ({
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
  });

  const logAudit = (params: {
    eventType: string;
    actor: string;
    endpointId?: string | null;
    conversationId?: string | null;
    messageId?: string | null;
    detail?: Record<string, unknown>;
  }) => {
    db.prepare(
      `INSERT INTO audit (event_type, actor, endpoint_id, conversation_id, message_id, detail_json, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
    ).run(
      params.eventType,
      params.actor,
      params.endpointId ?? null,
      params.conversationId ?? null,
      params.messageId ?? null,
      JSON.stringify(params.detail ?? {}),
      Date.now(),
    );
  };

  const listLocalEndpoints = (): Endpoint[] => {
    const rows = db
      .prepare(`SELECT * FROM local_endpoints ORDER BY updated_at DESC`)
      .all() as unknown as EndpointRow[];
    return rows.map(toLocalEndpoint);
  };

  const getLocalEndpoint = (id: string): Endpoint | null => {
    const row = db
      .prepare(`SELECT * FROM local_endpoints WHERE id = ?`)
      .get(id) as EndpointRow | undefined;
    return row ? toLocalEndpoint(row) : null;
  };

  const getRemoteEndpointRow = (id: string): RemoteEndpointRow | null => {
    const row = db
      .prepare(`SELECT * FROM remote_endpoints WHERE id = ?`)
      .get(id) as RemoteEndpointRow | undefined;
    return row ?? null;
  };

  const getAnyEndpoint = (id: string): Endpoint | null => {
    const local = getLocalEndpoint(id);
    if (local) return local;
    const remote = getRemoteEndpointRow(id);
    return remote ? toRemoteEndpoint(remote) : null;
  };

  const listAllEndpoints = (opts?: {
    owner?: string;
    q?: string;
    includeOffline?: boolean;
  }): Endpoint[] => {
    const local = listLocalEndpoints();
    const remoteRows = db
      .prepare(`SELECT * FROM remote_endpoints ORDER BY updated_at DESC`)
      .all() as unknown as RemoteEndpointRow[];
    const remote = remoteRows.map(toRemoteEndpoint);
    let all = [...local, ...remote].sort((a, b) => b.updatedAt - a.updatedAt);

    if (opts?.owner) {
      all = all.filter((e) => e.owner === opts.owner);
    }
    if (opts?.includeOffline === false) {
      all = all.filter((e) => e.presence === "online");
    }
    if (opts?.q) {
      const needle = opts.q.toLowerCase();
      all = all.filter(
        (e) =>
          e.id.toLowerCase().includes(needle) ||
          e.title.toLowerCase().includes(needle) ||
          e.description.toLowerCase().includes(needle) ||
          e.project.toLowerCase().includes(needle) ||
          e.branch.toLowerCase().includes(needle) ||
          e.statusNote.toLowerCase().includes(needle),
      );
    }
    return all;
  };

  const syncEndpointsToPeers = (peerId?: string) => {
    const payload: WirePayload = {
      type: "endpoints.sync",
      endpoints: listLocalEndpoints(),
    };
    if (peerId) {
      mesh.sendToPeer(peerId, payload);
    } else {
      mesh.broadcast(payload);
    }
  };

  const flushReceipts = (peerId: string | null, messageId: string | null) => {
    const rows = db.prepare(
      `SELECT r.peer_id, r.message_id, r.state, m.conversation_id FROM receipt_outbox r
       JOIN messages m ON m.id = r.message_id
       WHERE (? IS NULL OR r.peer_id = ?) AND (? IS NULL OR r.message_id = ?)`,
    ).all(peerId, peerId, messageId, messageId) as unknown as {
      peer_id: string; message_id: string; conversation_id: string; state: MessageState;
    }[];
    for (const row of rows) {
      if (mesh.sendToPeer(row.peer_id, {
        type: "message.receipt", messageId: row.message_id,
        conversationId: row.conversation_id, state: row.state,
      })) {
        db.prepare(`DELETE FROM receipt_outbox WHERE message_id = ? AND state = ?`)
          .run(row.message_id, row.state);
      }
    }
  };

  const flushOutboxForPeer = (peer: ConnectedPeer) => {
    const rows = db
      .prepare(`SELECT * FROM outbox WHERE target_user = ? ORDER BY created_at ASC`)
      .all(peer.handle) as unknown as OutboxRow[];
    for (const row of rows) {
      try {
        const payload = JSON.parse(row.payload_json) as Extract<
          WirePayload,
          { type: "message.deliver" }
        >;
        if (mesh.sendToPeer(peer.peerId, payload)) {
          options.onLog?.(`[p2p] flushed queued outbox msg ${row.message_id} to ${peer.handle}`);
        }
      } catch {
        db.prepare(`DELETE FROM outbox WHERE message_id = ?`).run(row.message_id);
      }
    }
  };

  const handleInboundWireMessage = (peer: ConnectedPeer, payload: WirePayload) => {
    const now = Date.now();
    // Record / refresh peer key
    db.prepare(
      `INSERT INTO peer_keys (peer_id, handle, public_key, first_seen_at, last_seen_at)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(peer_id) DO UPDATE SET handle = excluded.handle, last_seen_at = excluded.last_seen_at`,
    ).run(peer.peerId, peer.handle, peer.publicKey, now, now);

    if (payload.type === "endpoints.sync") {
      db.exec("BEGIN IMMEDIATE");
      try {
        db.prepare(`DELETE FROM remote_endpoints WHERE peer_id = ?`).run(peer.peerId);
        const stmt = db.prepare(
          `INSERT OR REPLACE INTO remote_endpoints (
             id, peer_id, owner, slug, title, description, agent_kind, machine, project, branch,
             status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at, peer_connected
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`,
        );
        for (const ep of payload.endpoints) {
          // Security: a peer may ONLY advertise endpoints owned by its verified handle
          if (ep.owner !== peer.handle) continue;
          stmt.run(
            ep.id,
            peer.peerId,
            ep.owner,
            ep.slug,
            ep.title,
            ep.description,
            ep.agentKind,
            ep.machine,
            ep.project,
            ep.branch,
            ep.status,
            ep.statusNote,
            JSON.stringify(ep.allowlist),
            ep.mode,
            ep.lastSeenAt,
            ep.ttlMs,
            ep.createdAt,
            ep.updatedAt,
          );
        }
        db.exec("COMMIT");
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
      hub.emit({ type: "endpoint.updated" });
      return;
    }

    if (payload.type === "conversation.extend") {
      const conv = db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(payload.conversationId) as ConversationRow | undefined;
      if (conv && (conv.initiator_user === peer.handle || conv.target_user === peer.handle)) {
        const nextBudget = Math.max(conv.turn_budget, payload.newBudget);
        const nextState = conv.turn_count < nextBudget ? "open" : conv.state;
        db.prepare(
          `UPDATE conversations SET turn_budget = ?, state = ?, updated_at = ? WHERE id = ?`,
        ).run(nextBudget, nextState, now, conv.id);
      }
      return;
    }

    if (payload.type === "message.receipt") {
      const state = payload.state === "queued" ? "delivered" : payload.state ?? "rejected";
      const updated = db.prepare(
        `UPDATE messages SET state = ?, updated_at = ?,
         acked_at = CASE WHEN ? = 'acked' THEN ? ELSE acked_at END
         WHERE id = ? AND conversation_id = ? AND from_user = ? AND to_user = ?
         AND state NOT IN ('acked', 'rejected')
         AND NOT (state = 'delivered' AND ? = 'pending-approval')`,
      ).run(state, now, state, now, payload.messageId, payload.conversationId,
        identity.handle, peer.handle, state);
      if (!updated.changes) return;
      db.prepare(`DELETE FROM outbox WHERE message_id = ?`).run(payload.messageId);
      if (payload.turnCount !== undefined && payload.turnBudget !== undefined && payload.convState) {
        db.prepare(
          `UPDATE conversations SET turn_count = ?, turn_budget = ?, state = ?, updated_at = ? WHERE id = ?`,
        ).run(payload.turnCount, payload.turnBudget, payload.convState, now, payload.conversationId);
      }
      const resolver = pendingReceipts.get(payload.messageId);
      if (resolver) {
        pendingReceipts.delete(payload.messageId);
        resolver(payload);
      }
      return;
    }

    if (payload.type === "message.deliver") {
      // Security: verify sender matches authenticated WebRTC peer handle
      if (payload.fromUser !== peer.handle || payload.toUser !== identity.handle) {
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: payload.messageId,
          conversationId: payload.conversationId,
          error: { status: 403, code: "forbidden", message: "Sender/recipient mismatch" },
        });
        return;
      }
      if (Buffer.byteLength(payload.body, "utf8") > MAX_MESSAGE_BYTES) {
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: payload.messageId,
          conversationId: payload.conversationId,
          error: {
            status: 413,
            code: "message_too_large",
            message: `Message body exceeds ${MAX_MESSAGE_BYTES} bytes`,
          },
        });
        return;
      }

      // Idempotency: if already stored, re-send receipt cleanly
      const dup = db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(payload.messageId) as MessageRow | undefined;
      if (dup) {
        const conv = db
          .prepare(`SELECT * FROM conversations WHERE id = ?`)
          .get(dup.conversation_id) as ConversationRow | undefined;
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: dup.id,
          conversationId: dup.conversation_id,
          state: dup.state as MessageState,
          turnCount: conv?.turn_count,
          turnBudget: conv?.turn_budget,
          convState: conv?.state as "open" | "budget-exhausted" | "closed" | undefined,
          targetPresence: "online",
          targetStatus: "idle",
        });
        return;
      }

      const toParsed = parseEndpointId(payload.toEndpoint);
      const localEp = getLocalEndpoint(payload.toEndpoint);
      const existingConv = db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(payload.conversationId) as ConversationRow | undefined;

      let hasReplyGrant = false;
      if (existingConv) {
        const grant = db
          .prepare(
            `SELECT 1 FROM reply_grants
             WHERE conversation_id = ? AND granted_user = ? AND target_endpoint = ?`,
          )
          .get(existingConv.id, peer.handle, payload.toEndpoint);
        hasReplyGrant = Boolean(grant);
      }

      if (!localEp && !(existingConv && hasReplyGrant && toParsed.slug === "_adhoc")) {
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: payload.messageId,
          conversationId: payload.conversationId,
          error: {
            status: 404,
            code: "endpoint_not_found",
            message: `Target endpoint ${payload.toEndpoint} is not advertised`,
          },
        });
        return;
      }

      const allowlist = localEp ? localEp.allowlist : [];
      const allowed =
        allowlist.includes("*") || allowlist.includes(peer.handle) || hasReplyGrant;
      const msgState: MessageState = allowed ? "queued" : "pending-approval";

      if (existingConv && existingConv.state === "closed") {
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: payload.messageId,
          conversationId: payload.conversationId,
          error: { status: 409, code: "conversation_closed", message: "Conversation is closed" },
        });
        return;
      }

      if (existingConv && msgState === "queued" && existingConv.turn_count >= existingConv.turn_budget) {
        mesh.sendToPeer(peer.peerId, {
          type: "message.receipt",
          messageId: payload.messageId,
          conversationId: payload.conversationId,
          error: {
            status: 409,
            code: "budget_exhausted",
            message: `Conversation ${existingConv.id} reached its turn budget (${existingConv.turn_count}/${existingConv.turn_budget}).`,
          },
        });
        return;
      }

      db.exec("BEGIN IMMEDIATE");
      try {
        if (!existingConv) {
          db.prepare(
            `INSERT INTO conversations (
               id, initiator_user, initiator_endpoint, target_user, target_endpoint,
               turn_count, turn_budget, state, created_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)`,
          ).run(
            payload.conversationId,
            peer.handle,
            payload.fromEndpoint,
            identity.handle,
            payload.toEndpoint,
            msgState === "queued" ? 1 : 0,
            DEFAULT_TURN_BUDGET,
            now,
            now,
          );
        } else if (msgState === "queued") {
          const nextCount = existingConv.turn_count + 1;
          const nextState = nextCount >= existingConv.turn_budget ? "budget-exhausted" : "open";
          db.prepare(
            `UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`,
          ).run(nextCount, nextState, now, existingConv.id);
        } else {
          db.prepare(`UPDATE conversations SET updated_at = ? WHERE id = ?`).run(
            now,
            existingConv.id,
          );
        }

        db.prepare(
          `INSERT INTO messages (
             id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
             body, reply_to, state, created_at, updated_at, acked_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`,
        ).run(
          payload.messageId,
          payload.conversationId,
          peer.handle,
          payload.fromEndpoint,
          identity.handle,
          payload.toEndpoint,
          payload.body,
          payload.replyTo,
          msgState,
          payload.createdAt,
          now,
        );

        logAudit({
          eventType: msgState === "queued" ? "message.queued" : "message.pending-approval",
          actor: peer.handle,
          endpointId: payload.toEndpoint,
          conversationId: payload.conversationId,
          messageId: payload.messageId,
          detail: { fromEndpoint: payload.fromEndpoint, p2pPeerId: peer.peerId },
        });
        db.exec("COMMIT");
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }

      const savedMsg = db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(payload.messageId) as unknown as MessageRow;
      const savedConv = db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(payload.conversationId) as unknown as ConversationRow;

      hub.emit({
        type: msgState === "queued" ? "message.queued" : "message.pending-approval",
        seq: savedMsg.seq,
        endpointId: savedMsg.to_endpoint,
        conversationId: savedMsg.conversation_id,
        messageId: savedMsg.id,
      });

      mesh.sendToPeer(peer.peerId, {
        type: "message.receipt",
        messageId: savedMsg.id,
        conversationId: savedMsg.conversation_id,
        state: msgState === "pending-approval" ? "pending-approval" : "queued",
        turnCount: savedConv.turn_count,
        turnBudget: savedConv.turn_budget,
        convState: savedConv.state as "open" | "budget-exhausted" | "closed",
        targetPresence: localEp ? localEp.presence : "online",
        targetStatus: localEp ? localEp.status : "idle",
      });
    }
  };

  const signaling =
    options.signaling ??
    buildDefaultSignaling({
      roomId,
      signalingKey,
      signalingUrls: options.signalingUrls,
      enableLan: options.enableLan,
      onLog: options.onLog,
    });

  const mesh = new WebRtcMesh({
    identity,
    signaling,
    iceServers: options.iceServers,
    helloIntervalMs: options.helloIntervalMs,
    onLog: options.onLog,
    onPeerConnected: (peer) => {
      syncEndpointsToPeers(peer.peerId);
      flushOutboxForPeer(peer);
      flushReceipts(peer.peerId, null);
    },
    onPeerDisconnected: (peer) => {
      db.prepare(`UPDATE remote_endpoints SET peer_connected = 0 WHERE peer_id = ?`).run(
        peer.peerId,
      );
      hub.emit({ type: "endpoint.updated" });
    },
    onMessage: (peer, payload) => {
      try {
        handleInboundWireMessage(peer, payload);
      } catch (err) {
        options.onLog?.(
          `[p2p] error handling wire message from ${peer.handle}: ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    },
  });

  await mesh.start();

  // --- Send message (local or remote P2P) ---

  const sendMessageLocalOrP2p = async (params: {
    toEndpoint: string;
    fromEndpoint?: string;
    conversationId?: string;
    replyTo?: string;
    body: string;
  }): Promise<SendMessageResult> => {
    if (Buffer.byteLength(params.body, "utf8") > MAX_MESSAGE_BYTES) {
      throw new NodeHttpError(
        413,
        "message_too_large",
        `Message body exceeds ${MAX_MESSAGE_BYTES} bytes`,
      );
    }

    const fromEndpoint = params.fromEndpoint ?? `${identity.handle}/_adhoc`;
    const fromParsed = parseEndpointId(fromEndpoint);
    if (fromParsed.owner !== identity.handle) {
      throw new NodeHttpError(
        403,
        "invalid_from_endpoint",
        `fromEndpoint "${fromEndpoint}" must belong to "${identity.handle}"`,
      );
    }

    const toParsed = parseEndpointId(params.toEndpoint);
    const now = Date.now();
    const convRow = params.conversationId
      ? (db
          .prepare(`SELECT * FROM conversations WHERE id = ?`)
          .get(params.conversationId) as ConversationRow | undefined)
      : undefined;

    if (params.conversationId && !convRow) {
      throw new NodeHttpError(
        404,
        "conversation_not_found",
        `Conversation ${params.conversationId} not found`,
      );
    }
    if (convRow && convRow.state === "closed") {
      throw new NodeHttpError(409, "conversation_closed", `Conversation ${convRow.id} is closed`);
    }
    if (convRow && convRow.turn_count >= convRow.turn_budget) {
      throw new NodeHttpError(
        409,
        "budget_exhausted",
        `Conversation ${convRow.id} reached its turn budget (${convRow.turn_count}/${convRow.turn_budget}).`,
      );
    }

    // Case 1: Local-to-local message on this same user's machine
    if (toParsed.owner === identity.handle) {
      const localTarget = getLocalEndpoint(params.toEndpoint);
      if (!localTarget && !(convRow && toParsed.slug === "_adhoc")) {
        throw new NodeHttpError(
          404,
          "endpoint_not_found",
          `Target endpoint ${params.toEndpoint} is not advertised`,
        );
      }

      const conversationId = convRow ? convRow.id : genId("conv");
      const msgId = genId("msg");

      db.exec("BEGIN IMMEDIATE");
      try {
        if (!convRow) {
          db.prepare(
            `INSERT INTO conversations (
               id, initiator_user, initiator_endpoint, target_user, target_endpoint,
               turn_count, turn_budget, state, created_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, 1, ?, 'open', ?, ?)`,
          ).run(
            conversationId,
            identity.handle,
            fromEndpoint,
            identity.handle,
            params.toEndpoint,
            DEFAULT_TURN_BUDGET,
            now,
            now,
          );
        } else {
          const nextCount = convRow.turn_count + 1;
          const nextState = nextCount >= convRow.turn_budget ? "budget-exhausted" : "open";
          db.prepare(
            `UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`,
          ).run(nextCount, nextState, now, conversationId);
        }

        db.prepare(
          `INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
           VALUES (?, ?, ?, ?)`,
        ).run(conversationId, identity.handle, fromEndpoint, now);

        db.prepare(
          `INSERT INTO messages (
             id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
             body, reply_to, state, created_at, updated_at, acked_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, NULL)`,
        ).run(
          msgId,
          conversationId,
          identity.handle,
          fromEndpoint,
          identity.handle,
          params.toEndpoint,
          params.body,
          params.replyTo ?? null,
          now,
          now,
        );
        db.exec("COMMIT");
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }

      const savedMsg = db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(msgId) as unknown as MessageRow;
      const savedConv = db
        .prepare(`SELECT * FROM conversations WHERE id = ?`)
        .get(conversationId) as unknown as ConversationRow;

      hub.emit({
        type: "message.queued",
        seq: savedMsg.seq,
        endpointId: savedMsg.to_endpoint,
        conversationId: savedMsg.conversation_id,
        messageId: savedMsg.id,
      });

      return {
        message: toMessage(savedMsg),
        conversation: toConversation(savedConv),
        targetPresence: localTarget ? localTarget.presence : "online",
        targetStatus: localTarget ? localTarget.status : "idle",
        requiresApproval: false,
      };
    }

    // Case 2: Remote P2P message to a teammate's peer
    const remoteEp = getRemoteEndpointRow(params.toEndpoint);
    if (!remoteEp && !(convRow && toParsed.slug === "_adhoc")) {
      throw new NodeHttpError(
        404,
        "endpoint_not_found",
        `Target endpoint ${params.toEndpoint} is not advertised by any known peer`,
      );
    }

    const conversationId = convRow ? convRow.id : genId("conv");
    const msgId = genId("msg");

    db.exec("BEGIN IMMEDIATE");
    try {
      if (!convRow) {
        db.prepare(
          `INSERT INTO conversations (
             id, initiator_user, initiator_endpoint, target_user, target_endpoint,
             turn_count, turn_budget, state, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, 1, ?, 'open', ?, ?)`,
        ).run(
          conversationId,
          identity.handle,
          fromEndpoint,
          toParsed.owner,
          params.toEndpoint,
          DEFAULT_TURN_BUDGET,
          now,
          now,
        );
      } else {
        const nextCount = convRow.turn_count + 1;
        const nextState = nextCount >= convRow.turn_budget ? "budget-exhausted" : "open";
        db.prepare(
          `UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`,
        ).run(nextCount, nextState, now, conversationId);
      }

      // Grant recipient automatic reply delivery back to our fromEndpoint on this conversation
      db.prepare(
        `INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
         VALUES (?, ?, ?, ?)`,
      ).run(conversationId, toParsed.owner, fromEndpoint, now);

      db.prepare(
        `INSERT INTO messages (
           id, conversation_id, from_user, from_endpoint, to_user, to_endpoint,
           body, reply_to, state, created_at, updated_at, acked_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, NULL)`,
      ).run(
        msgId,
        conversationId,
        identity.handle,
        fromEndpoint,
        toParsed.owner,
        params.toEndpoint,
        params.body,
        params.replyTo ?? null,
        now,
        now,
      );

      logAudit({
        eventType: "message.sent_p2p",
        actor: identity.handle,
        endpointId: params.toEndpoint,
        conversationId,
        messageId: msgId,
        detail: { fromEndpoint },
      });
      db.exec("COMMIT");
    } catch (err) {
      db.exec("ROLLBACK");
      throw err;
    }

    const wirePayload: Extract<WirePayload, { type: "message.deliver" }> = {
      type: "message.deliver",
      messageId: msgId,
      conversationId,
      fromUser: identity.handle,
      fromEndpoint,
      toUser: toParsed.owner,
      toEndpoint: params.toEndpoint,
      body: params.body,
      replyTo: params.replyTo ?? null,
      createdAt: now,
    };

    // Find connected target peer (prefer the exact peerId that advertised the endpoint)
    const connectedPeers = mesh.findPeersByHandle(toParsed.owner);
    const targetPeer =
      (remoteEp ? connectedPeers.find((p) => p.peerId === remoteEp.peer_id) : undefined) ??
      connectedPeers[0];

    let targetPresence: EndpointPresence = "machine-offline";
    let targetStatus: EndpointStatus = remoteEp ? (remoteEp.status as EndpointStatus) : "idle";
    let requiresApproval = false;

    if (targetPeer) {
      const receiptPromise = new Promise<Extract<WirePayload, { type: "message.receipt" }> | null>(
        (resolve) => {
          const timer = setTimeout(() => {
            pendingReceipts.delete(msgId);
            resolve(null);
          }, 4000);
          timer.unref();
          pendingReceipts.set(msgId, (receipt) => {
            clearTimeout(timer);
            resolve(receipt);
          });
        },
      );

      const sent = mesh.sendToPeer(targetPeer.peerId, wirePayload);
      if (sent) {
        const receipt = await receiptPromise;
        if (receipt?.error) {
          throw new NodeHttpError(
            receipt.error.status,
            receipt.error.code,
            receipt.error.message,
          );
        }
        if (receipt) {
          targetPresence = receipt.targetPresence ?? "online";
          targetStatus = receipt.targetStatus ?? targetStatus;
          requiresApproval = receipt.state === "pending-approval";
        } else {
          // Receipt timed out; keep in outbox for safe retry
          db.prepare(
            `INSERT OR REPLACE INTO outbox (message_id, target_user, target_endpoint, payload_json, created_at)
             VALUES (?, ?, ?, ?, ?)`,
          ).run(msgId, toParsed.owner, params.toEndpoint, JSON.stringify(wirePayload), now);
        }
      } else {
        pendingReceipts.delete(msgId);
        db.prepare(
          `INSERT OR REPLACE INTO outbox (message_id, target_user, target_endpoint, payload_json, created_at)
           VALUES (?, ?, ?, ?, ?)`,
        ).run(msgId, toParsed.owner, params.toEndpoint, JSON.stringify(wirePayload), now);
      }
    } else {
      // Peer offline -> queue in local outbox for automatic delivery on reconnect
      db.prepare(
        `INSERT OR REPLACE INTO outbox (message_id, target_user, target_endpoint, payload_json, created_at)
         VALUES (?, ?, ?, ?, ?)`,
      ).run(msgId, toParsed.owner, params.toEndpoint, JSON.stringify(wirePayload), now);
    }

    const savedMsg = db
      .prepare(`SELECT * FROM messages WHERE id = ?`)
      .get(msgId) as unknown as MessageRow;
    const savedConv = db
      .prepare(`SELECT * FROM conversations WHERE id = ?`)
      .get(conversationId) as unknown as ConversationRow;

    return {
      message: toMessage(savedMsg),
      conversation: toConversation(savedConv),
      targetPresence,
      targetStatus,
      requiresApproval,
    };
  };

  // --- Loopback HTTP + SSE server implementing full Hallway API ---

  const activeSseResponses = new Set<ServerResponse>();
  const userInfo: UserInfo = {
    handle: identity.handle,
    login: `${identity.handle}@p2p`,
    displayName: identity.displayName,
    authMethod: "p2p",
  };

  const server: Server = createServer(async (req, res) => {
    try {
      const method = req.method ?? "GET";
      const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
      const pathname = parsedUrl.pathname;

      if (method === "GET" && pathname === "/healthz") {
        sendJson(res, 200, { ok: true, version: P2P_NODE_VERSION, mode: "p2p" });
        return;
      }

      if (options.localToken) {
        const auth = req.headers.authorization;
        if (auth !== `Bearer ${options.localToken}`) {
          throw new NodeHttpError(401, "unauthenticated", "Invalid local daemon token");
        }
      }

      if (method === "GET" && pathname === "/v1/whoami") {
        sendJson(res, 200, userInfo);
        return;
      }

      if (method === "GET" && pathname === "/v1/p2p/status") {
        sendJson(res, 200, getStatus());
        return;
      }

      if (method === "GET" && pathname === "/v1/events") {
        const endpointParam = parsedUrl.searchParams.get("endpoint") ?? undefined;
        res.writeHead(200, {
          "content-type": "text/event-stream; charset=utf-8",
          "cache-control": "no-cache, no-transform",
          connection: "keep-alive",
          "x-accel-buffering": "no",
        });
        res.write(`: connected as ${identity.handle} (p2p)\n\n`);
        activeSseResponses.add(res);

        const unsub = hub.subscribe({
          endpointId: endpointParam,
          send: (evt) => {
            res.write(`data: ${JSON.stringify(evt)}\n\n`);
          },
        });
        const hb = setInterval(() => {
          res.write(`: ping ${Date.now()}\n\n`);
        }, 25_000);
        hb.unref();

        req.on("close", () => {
          clearInterval(hb);
          unsub();
          activeSseResponses.delete(res);
        });
        return;
      }

      if (method === "GET" && pathname === "/v1/endpoints") {
        const owner = parsedUrl.searchParams.get("owner") ?? undefined;
        const q = parsedUrl.searchParams.get("q") ?? undefined;
        const includeOfflineParam = parsedUrl.searchParams.get("include_offline");
        const includeOffline =
          includeOfflineParam === null
            ? true
            : includeOfflineParam !== "0" && includeOfflineParam !== "false";
        sendJson(res, 200, { endpoints: listAllEndpoints({ owner, q, includeOffline }) });
        return;
      }

      if (method === "POST" && pathname === "/v1/endpoints") {
        const body = await readJsonBody(req);
        const input = parseOrThrow(AdvertiseEndpointInputSchema, body) as AdvertiseEndpointInput;
        const now = Date.now();
        const id = `${identity.handle}/${input.slug}`;
        const allowlist = Array.from(
          new Set((input.allowlist ?? []).map((u) => u.trim().toLowerCase()).filter(Boolean)),
        );
        const existing = getLocalEndpoint(id);
        if (existing) {
          db.prepare(
            `UPDATE local_endpoints SET
               title = ?, description = ?, agent_kind = ?, machine = ?, project = ?, branch = ?,
               status = ?, status_note = ?, allowlist_json = ?, mode = ?,
               last_seen_at = ?, ttl_ms = ?, updated_at = ?
             WHERE id = ?`,
          ).run(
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
          db.prepare(
            `INSERT INTO local_endpoints (
               id, owner, slug, title, description, agent_kind, machine, project, branch,
               status, status_note, allowlist_json, mode, last_seen_at, ttl_ms, created_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          ).run(
            id,
            identity.handle,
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
        logAudit({
          eventType: existing ? "endpoint.updated" : "endpoint.advertised",
          actor: identity.handle,
          endpointId: id,
        });
        const endpoint = getLocalEndpoint(id)!;
        syncEndpointsToPeers();
        hub.emit({ type: "endpoint.updated", endpointId: id });
        sendJson(res, 200, { endpoint });
        return;
      }

      const epMatch = pathname.match(/^\/v1\/endpoints\/([^/]+)\/([^/]+)$/);
      if (epMatch) {
        const owner = decodeURIComponent(epMatch[1]!);
        const slug = decodeURIComponent(epMatch[2]!);
        const id = `${owner}/${slug}`;

        if (method === "GET") {
          const ep = getAnyEndpoint(id);
          if (!ep) throw new NodeHttpError(404, "endpoint_not_found", `Endpoint ${id} not found`);
          sendJson(res, 200, { endpoint: ep });
          return;
        }
        if (method === "PATCH") {
          if (owner !== identity.handle) {
            throw new NodeHttpError(403, "forbidden", `You do not own endpoint ${id}`);
          }
          const existing = db
            .prepare(`SELECT * FROM local_endpoints WHERE id = ?`)
            .get(id) as EndpointRow | undefined;
          if (!existing) {
            throw new NodeHttpError(404, "endpoint_not_found", `Endpoint ${id} not found`);
          }
          const body = await readJsonBody(req);
          const patch = parseOrThrow(UpdateEndpointInputSchema, body) as UpdateEndpointInput;
          const now = Date.now();
          const allowlist =
            patch.allowlist !== undefined
              ? Array.from(new Set(patch.allowlist.map((u) => u.trim().toLowerCase()).filter(Boolean)))
              : (JSON.parse(existing.allowlist_json) as string[]);
          db.prepare(
            `UPDATE local_endpoints SET
               title = ?, description = ?, agent_kind = ?, machine = ?, project = ?, branch = ?,
               status = ?, status_note = ?, allowlist_json = ?, mode = ?,
               last_seen_at = ?, ttl_ms = ?, updated_at = ?
             WHERE id = ?`,
          ).run(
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
          const endpoint = getLocalEndpoint(id)!;
          syncEndpointsToPeers();
          hub.emit({ type: "endpoint.updated", endpointId: id });
          sendJson(res, 200, { endpoint });
          return;
        }
        if (method === "DELETE") {
          if (owner !== identity.handle) {
            throw new NodeHttpError(403, "forbidden", `You do not own endpoint ${id}`);
          }
          const existing = getLocalEndpoint(id);
          if (!existing) {
            throw new NodeHttpError(404, "endpoint_not_found", `Endpoint ${id} not found`);
          }
          db.prepare(`DELETE FROM local_endpoints WHERE id = ?`).run(id);
          logAudit({ eventType: "endpoint.unadvertised", actor: identity.handle, endpointId: id });
          syncEndpointsToPeers();
          hub.emit({ type: "endpoint.updated", endpointId: id });
          sendJson(res, 200, { ok: true });
          return;
        }
      }

      if (method === "POST" && pathname === "/v1/messages") {
        const body = await readJsonBody(req);
        const input = parseOrThrow(SendMessageInputSchema, body);
        const result = await sendMessageLocalOrP2p({
          toEndpoint: input.toEndpoint,
          fromEndpoint: input.fromEndpoint,
          conversationId: input.conversationId,
          replyTo: input.replyTo,
          body: input.body,
        });
        sendJson(res, 201, result);
        return;
      }

      const msgActionMatch = pathname.match(
        /^\/v1\/messages\/([^/]+)\/(reply|ack|approve|reject)$/,
      );
      if (msgActionMatch && method === "POST") {
        const messageId = decodeURIComponent(msgActionMatch[1]!);
        const action = msgActionMatch[2]!;

        if (action === "reply") {
          const body = await readJsonBody(req);
          const input = parseOrThrow(ReplyBodySchema, body);
          const orig = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as MessageRow | undefined;
          if (!orig) {
            throw new NodeHttpError(404, "message_not_found", `Message ${messageId} not found`);
          }
          const replyFrom =
            input.fromEndpoint ??
            (orig.to_user === identity.handle ? orig.to_endpoint : orig.from_endpoint);
          const replyToEndpoint =
            orig.to_user === identity.handle ? orig.from_endpoint : orig.to_endpoint;
          const result = await sendMessageLocalOrP2p({
            toEndpoint: replyToEndpoint,
            fromEndpoint: replyFrom,
            conversationId: orig.conversation_id,
            replyTo: orig.id,
            body: input.body,
          });
          sendJson(res, 201, result);
          return;
        }

        if (action === "ack") {
          const row = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as MessageRow | undefined;
          if (!row) {
            throw new NodeHttpError(404, "message_not_found", `Message ${messageId} not found`);
          }
          if (row.to_user !== identity.handle) {
            throw new NodeHttpError(403, "forbidden", `Only recipient can ack ${messageId}`);
          }
          if (row.state === "pending-approval" || row.state === "rejected") {
            throw new NodeHttpError(409, "invalid_state", `Cannot ack message in state "${row.state}"`);
          }
          const now = Date.now();
          db.prepare(
            `UPDATE messages SET state = 'acked', acked_at = COALESCE(acked_at, ?), updated_at = ? WHERE id = ?`,
          ).run(now, now, messageId);
          const updated = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as unknown as MessageRow;
          flushReceipts(null, messageId);
          sendJson(res, 200, { message: toMessage(updated) });
          return;
        }

        if (action === "approve") {
          const body = await readJsonBody(req);
          const input = parseOrThrow(ApproveMessageInputSchema, body);
          const row = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as MessageRow | undefined;
          if (!row) {
            throw new NodeHttpError(404, "message_not_found", `Message ${messageId} not found`);
          }
          if (row.to_user !== identity.handle || row.state !== "pending-approval") {
            throw new NodeHttpError(
              409,
              "invalid_state",
              `Message ${messageId} is not pending your approval`,
            );
          }
          const conv = db
            .prepare(`SELECT * FROM conversations WHERE id = ?`)
            .get(row.conversation_id) as ConversationRow | undefined;
          if (!conv) {
            throw new NodeHttpError(404, "conversation_not_found", "Conversation not found");
          }
          const now = Date.now();
          db.exec("BEGIN IMMEDIATE");
          try {
            db.prepare(`UPDATE messages SET state = 'queued', updated_at = ? WHERE id = ?`).run(
              now,
              messageId,
            );
            const nextCount = conv.turn_count + 1;
            const nextState = nextCount >= conv.turn_budget ? "budget-exhausted" : "open";
            db.prepare(
              `UPDATE conversations SET turn_count = ?, state = ?, updated_at = ? WHERE id = ?`,
            ).run(nextCount, nextState, now, conv.id);
            db.prepare(
              `INSERT OR IGNORE INTO reply_grants (conversation_id, granted_user, target_endpoint, created_at)
               VALUES (?, ?, ?, ?)`,
            ).run(conv.id, row.from_user, row.to_endpoint, now);

            if (input.addToAllowlist) {
              const ep = db
                .prepare(`SELECT allowlist_json FROM local_endpoints WHERE id = ?`)
                .get(row.to_endpoint) as { allowlist_json: string } | undefined;
              if (ep) {
                const list = JSON.parse(ep.allowlist_json) as string[];
                if (!list.includes(row.from_user) && !list.includes("*")) {
                  list.push(row.from_user);
                  db.prepare(
                    `UPDATE local_endpoints SET allowlist_json = ?, updated_at = ? WHERE id = ?`,
                  ).run(JSON.stringify(list), now, row.to_endpoint);
                }
              }
            }
            logAudit({
              eventType: "message.approved",
              actor: identity.handle,
              endpointId: row.to_endpoint,
              conversationId: row.conversation_id,
              messageId,
            });
            db.exec("COMMIT");
          } catch (err) {
            db.exec("ROLLBACK");
            throw err;
          }

          if (input.addToAllowlist) syncEndpointsToPeers();

          const updated = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as unknown as MessageRow;
          hub.emit({
            type: "message.approved",
            seq: updated.seq,
            endpointId: updated.to_endpoint,
            conversationId: updated.conversation_id,
            messageId: updated.id,
          });
          flushReceipts(null, messageId);
          sendJson(res, 200, { message: toMessage(updated) });
          return;
        }

        if (action === "reject") {
          const row = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as MessageRow | undefined;
          if (!row) {
            throw new NodeHttpError(404, "message_not_found", `Message ${messageId} not found`);
          }
          if (row.to_user !== identity.handle || row.state !== "pending-approval") {
            throw new NodeHttpError(
              409,
              "invalid_state",
              `Message ${messageId} is not pending your approval`,
            );
          }
          const now = Date.now();
          db.prepare(`UPDATE messages SET state = 'rejected', updated_at = ? WHERE id = ?`).run(
            now,
            messageId,
          );
          const updated = db
            .prepare(`SELECT * FROM messages WHERE id = ?`)
            .get(messageId) as unknown as MessageRow;
          flushReceipts(null, messageId);
          sendJson(res, 200, { message: toMessage(updated) });
          return;
        }
      }

      const inboxMatch = pathname.match(/^\/v1\/inbox\/([^/]+)\/([^/]+)$/);
      if (inboxMatch && method === "GET") {
        const owner = decodeURIComponent(inboxMatch[1]!);
        const slug = decodeURIComponent(inboxMatch[2]!);
        const endpointId = `${owner}/${slug}`;
        if (owner !== identity.handle) {
          throw new NodeHttpError(403, "forbidden", `You do not own inbox ${endpointId}`);
        }
        const afterSeq = Number(parsedUrl.searchParams.get("after_seq") ?? "0") || 0;
        const includeAcked = parsedUrl.searchParams.get("include_acked") === "1";
        const limit = Math.min(
          Math.max(Number(parsedUrl.searchParams.get("limit") ?? "50") || 50, 1),
          200,
        );
        const waitMs = Math.min(
          Math.max(Number(parsedUrl.searchParams.get("wait_ms") ?? "0") || 0, 0),
          25_000,
        );

        const queryInbox = () => {
          const states = includeAcked
            ? ["queued", "delivered", "acked"]
            : ["queued", "delivered"];
          const placeholders = states.map(() => "?").join(", ");
          const rows = db
            .prepare(
              `SELECT * FROM messages
               WHERE to_endpoint = ? AND seq > ? AND state IN (${placeholders})
               ORDER BY seq ASC
               LIMIT ?`,
            )
            .all(endpointId, afterSeq, ...states, limit) as unknown as MessageRow[];
          const now = Date.now();
          for (const r of rows) {
            if (r.state === "queued") {
              db.prepare(
                `UPDATE messages SET state = 'delivered', updated_at = ? WHERE id = ? AND state = 'queued'`,
              ).run(now, r.id);
              r.state = "delivered";
              r.updated_at = now;
            }
          }
          const messages = rows.map(toMessage);
          const cursor = messages.length > 0 ? messages[messages.length - 1]!.seq : afterSeq;
          return { endpoint: endpointId, messages, cursor };
        };

        let inbox = queryInbox();
        if (inbox.messages.length === 0 && waitMs > 0) {
          const ac = new AbortController();
          req.on("close", () => ac.abort());
          await hub.waitForInbox(endpointId, waitMs, ac.signal);
          if (!ac.signal.aborted) {
            inbox = queryInbox();
          }
        }
        sendJson(res, 200, inbox);
        return;
      }

      if (method === "GET" && pathname === "/v1/approvals") {
        const endpoint = parsedUrl.searchParams.get("endpoint") ?? undefined;
        const rows = endpoint
          ? (db
              .prepare(
                `SELECT * FROM messages
                 WHERE to_user = ? AND to_endpoint = ? AND state = 'pending-approval'
                 ORDER BY seq ASC`,
              )
              .all(identity.handle, endpoint) as unknown as MessageRow[])
          : (db
              .prepare(
                `SELECT * FROM messages
                 WHERE to_user = ? AND state = 'pending-approval'
                 ORDER BY seq ASC`,
              )
              .all(identity.handle) as unknown as MessageRow[]);
        sendJson(res, 200, { messages: rows.map(toMessage) });
        return;
      }

      const convMatch = pathname.match(/^\/v1\/conversations\/([^/]+)(?:\/(wait|extend))?$/);
      if (convMatch) {
        const conversationId = decodeURIComponent(convMatch[1]!);
        const sub = convMatch[2];

        const loadDetail = (): ConversationDetail => {
          const conv = db
            .prepare(`SELECT * FROM conversations WHERE id = ?`)
            .get(conversationId) as ConversationRow | undefined;
          if (!conv) {
            throw new NodeHttpError(
              404,
              "conversation_not_found",
              `Conversation ${conversationId} not found`,
            );
          }
          const msgs = db
            .prepare(`SELECT * FROM messages WHERE conversation_id = ? ORDER BY seq ASC`)
            .all(conversationId) as unknown as MessageRow[];
          return {
            conversation: toConversation(conv),
            messages: msgs.map(toMessage),
          };
        };

        if (!sub && method === "GET") {
          sendJson(res, 200, loadDetail());
          return;
        }

        if (sub === "wait" && method === "GET") {
          const afterSeq = Number(parsedUrl.searchParams.get("after_seq") ?? "0") || 0;
          const replyTo = parsedUrl.searchParams.get("reply_to") || undefined;
          const timeoutMs = Math.min(
            Math.max(Number(parsedUrl.searchParams.get("timeout_ms") ?? "30000") || 0, 0),
            60_000,
          );
          const deadline = Date.now() + timeoutMs;
          const ac = new AbortController();
          req.on("close", () => ac.abort());

          const findReply = () => {
            const detail = loadDetail();
            const reply =
              detail.messages.find(
                (m) =>
                  m.seq > afterSeq &&
                  (!replyTo || m.replyTo === replyTo) &&
                  m.toUser === identity.handle &&
                  (m.state === "queued" || m.state === "delivered" || m.state === "acked"),
              ) ?? null;
            return { reply, conversation: detail.conversation };
          };

          let result = findReply();
          while (!result.reply && !ac.signal.aborted) {
            const remaining = deadline - Date.now();
            if (remaining <= 0) break;
            await hub.waitForConversation(conversationId, remaining, ac.signal);
            if (ac.signal.aborted) break;
            result = findReply();
          }
          sendJson(res, 200, result);
          return;
        }

        if (sub === "extend" && method === "POST") {
          const body = await readJsonBody(req);
          const input = parseOrThrow(ExtendConversationInputSchema, body);
          const conv = db
            .prepare(`SELECT * FROM conversations WHERE id = ?`)
            .get(conversationId) as ConversationRow | undefined;
          if (!conv) {
            throw new NodeHttpError(
              404,
              "conversation_not_found",
              `Conversation ${conversationId} not found`,
            );
          }
          const now = Date.now();
          const newBudget = conv.turn_budget + input.extraTurns;
          const newState = conv.turn_count < newBudget ? "open" : conv.state;
          db.prepare(
            `UPDATE conversations SET turn_budget = ?, state = ?, updated_at = ? WHERE id = ?`,
          ).run(newBudget, newState, now, conversationId);

          // Notify remote participant over WebRTC so their budget stays in sync
          const otherUser =
            conv.initiator_user === identity.handle ? conv.target_user : conv.initiator_user;
          for (const peer of mesh.findPeersByHandle(otherUser)) {
            mesh.sendToPeer(peer.peerId, {
              type: "conversation.extend",
              conversationId,
              extraTurns: input.extraTurns,
              newBudget,
            });
          }

          const updated = db
            .prepare(`SELECT * FROM conversations WHERE id = ?`)
            .get(conversationId) as unknown as ConversationRow;
          sendJson(res, 200, { conversation: toConversation(updated) });
          return;
        }
      }

      if (method === "GET" && pathname === "/v1/audit") {
        const limit = Math.min(
          Math.max(Number(parsedUrl.searchParams.get("limit") ?? "50") || 50, 1),
          200,
        );
        const rows = db
          .prepare(`SELECT * FROM audit ORDER BY seq DESC LIMIT ?`)
          .all(limit) as unknown as AuditRow[];
        const entries: AuditEntry[] = rows.map((r) => ({
          seq: r.seq,
          eventType: r.event_type,
          actor: r.actor,
          endpointId: r.endpoint_id,
          conversationId: r.conversation_id,
          messageId: r.message_id,
          detail: JSON.parse(r.detail_json) as Record<string, unknown>,
          createdAt: r.created_at,
        }));
        sendJson(res, 200, { entries });
        return;
      }

      throw new NodeHttpError(404, "not_found", `No route for ${method} ${pathname}`);
    } catch (err) {
      if (res.headersSent) {
        res.end();
        return;
      }
      if (err instanceof NodeHttpError) {
        sendJson(res, err.status, {
          error: { code: err.code, message: err.message, details: err.details },
        });
        return;
      }
      sendJson(res, 500, {
        error: {
          code: "internal_error",
          message: err instanceof Error ? err.message : String(err),
        },
      });
    }
  });

  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? 18844;

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.off("error", reject);
      resolve();
    });
  });

  const addr = server.address() as AddressInfo;
  const actualPort = addr.port;
  const url = `http://${host}:${actualPort}`;

  const getStatus = (): P2pNodeStatus => {
    const localCount = (
      db.prepare(`SELECT COUNT(*) AS c FROM local_endpoints`).get() as { c: number }
    ).c;
    const remoteCount = (
      db.prepare(`SELECT COUNT(*) AS c FROM remote_endpoints`).get() as { c: number }
    ).c;
    const outboxCount = (
      db.prepare(`SELECT COUNT(*) AS c FROM outbox`).get() as { c: number }
    ).c;
    return {
      mode: "p2p",
      version: P2P_NODE_VERSION,
      roomName,
      roomId,
      handle: identity.handle,
      peerId: identity.peerId,
      publicKey: identity.publicKey,
      url,
      connectedPeers: mesh.listConnectedPeers(),
      localEndpoints: localCount,
      remoteEndpoints: remoteCount,
      pendingOutbox: outboxCount,
    };
  };

  return {
    url,
    port: actualPort,
    token: options.localToken,
    identity,
    roomName,
    roomId,
    mesh,
    getStatus,
    close: async () => {
      for (const sseRes of activeSseResponses) {
        sseRes.end();
      }
      activeSseResponses.clear();
      await mesh.close();
      const closePromise = new Promise<void>((resolve) => server.close(() => resolve()));
      server.closeAllConnections?.();
      await closePromise;
      db.close();
    },
  };
}
