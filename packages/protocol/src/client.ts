import type {
  AdvertiseEndpointInput,
  ApproveMessageInput,
  AuditEntry,
  Conversation,
  ConversationDetail,
  Endpoint,
  EndpointStatus,
  ExtendConversationInput,
  InboxResponse,
  Message,
  SendMessageInput,
  SendMessageResult,
  UpdateEndpointInput,
  UserInfo,
  WakeupEvent,
} from "./schemas.js";
import { parseEndpointId } from "./framing.js";

export class HallwayClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.name = "HallwayClientError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export interface HallwayClientOptions {
  baseUrl: string;
  token?: string;
  devUser?: string;
  fetchImpl?: typeof fetch;
}

export class HallwayClient {
  readonly baseUrl: string;
  private readonly token?: string;
  private readonly devUser?: string;
  private readonly fetchImpl: typeof fetch;

  constructor(options: HallwayClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.token = options.token;
    this.devUser = options.devUser;
    this.fetchImpl = options.fetchImpl ?? fetch;
  }

  private buildHeaders(extra?: Record<string, string>): Record<string, string> {
    const headers: Record<string, string> = {
      accept: "application/json",
      ...extra,
    };
    if (this.token) {
      headers.authorization = `Bearer ${this.token}`;
    }
    if (this.devUser) {
      headers["x-hallway-dev-user"] = this.devUser;
    }
    return headers;
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<T> {
    const headers = this.buildHeaders(
      body !== undefined ? { "content-type": "application/json" } : undefined,
    );
    const res = await this.fetchImpl(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal,
    });

    const text = await res.text();
    let parsed: unknown = undefined;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }

    if (!res.ok) {
      const errObj =
        parsed && typeof parsed === "object" && "error" in parsed
          ? (parsed as { error?: { code?: string; message?: string; details?: unknown } }).error
          : undefined;
      throw new HallwayClientError(
        res.status,
        errObj?.code ?? `http_${res.status}`,
        errObj?.message ?? `HTTP ${res.status}: ${text || res.statusText}`,
        errObj?.details,
      );
    }

    return parsed as T;
  }

  async health(opts?: { signal?: AbortSignal }): Promise<{ ok: boolean; version: string; mode?: string }> {
    return this.request("GET", "/healthz", undefined, opts?.signal);
  }

  async p2pStatus(opts?: { signal?: AbortSignal }): Promise<{
    mode: "p2p";
    version: string;
    roomName: string;
    roomId: string;
    handle: string;
    peerId: string;
    publicKey: string;
    url: string;
    connectedPeers: Array<{ peerId: string; handle: string; publicKey: string; connectedAt: number }>;
    localEndpoints: number;
    remoteEndpoints: number;
    pendingOutbox: number;
  } | null> {
    try {
      return await this.request("GET", "/v1/p2p/status", undefined, opts?.signal);
    } catch (err) {
      if (err instanceof HallwayClientError && err.status === 404) return null;
      throw err;
    }
  }

  async whoami(opts?: { signal?: AbortSignal }): Promise<UserInfo> {
    return this.request("GET", "/v1/whoami", undefined, opts?.signal);
  }

  async listEndpoints(opts?: {
    owner?: string;
    q?: string;
    includeOffline?: boolean;
  }): Promise<Endpoint[]> {
    const params = new URLSearchParams();
    if (opts?.owner) params.set("owner", opts.owner);
    if (opts?.q) params.set("q", opts.q);
    if (opts?.includeOffline !== undefined) {
      params.set("include_offline", opts.includeOffline ? "1" : "0");
    }
    const qs = params.toString();
    const res = await this.request<{ endpoints: Endpoint[] }>(
      "GET",
      `/v1/endpoints${qs ? `?${qs}` : ""}`,
    );
    return res.endpoints;
  }

  async getEndpoint(endpointId: string): Promise<Endpoint> {
    const { owner, slug } = parseEndpointId(endpointId);
    const res = await this.request<{ endpoint: Endpoint }>(
      "GET",
      `/v1/endpoints/${encodeURIComponent(owner)}/${encodeURIComponent(slug)}`,
    );
    return res.endpoint;
  }

  async advertiseEndpoint(input: AdvertiseEndpointInput): Promise<Endpoint> {
    const res = await this.request<{ endpoint: Endpoint }>(
      "POST",
      "/v1/endpoints",
      input,
    );
    return res.endpoint;
  }

  async updateEndpoint(
    endpointId: string,
    patch: UpdateEndpointInput,
    opts?: { signal?: AbortSignal },
  ): Promise<Endpoint> {
    const { owner, slug } = parseEndpointId(endpointId);
    const res = await this.request<{ endpoint: Endpoint }>(
      "PATCH",
      `/v1/endpoints/${encodeURIComponent(owner)}/${encodeURIComponent(slug)}`,
      patch,
      opts?.signal,
    );
    return res.endpoint;
  }

  async heartbeat(
    endpointId: string,
    status?: EndpointStatus,
    statusNote?: string,
  ): Promise<Endpoint> {
    const patch: UpdateEndpointInput = {};
    if (status !== undefined) patch.status = status;
    if (statusNote !== undefined) patch.statusNote = statusNote;
    return this.updateEndpoint(endpointId, patch);
  }

  async unadvertiseEndpoint(endpointId: string): Promise<void> {
    const { owner, slug } = parseEndpointId(endpointId);
    await this.request(
      "DELETE",
      `/v1/endpoints/${encodeURIComponent(owner)}/${encodeURIComponent(slug)}`,
    );
  }

  async sendMessage(
    input: SendMessageInput,
    opts?: { signal?: AbortSignal },
  ): Promise<SendMessageResult> {
    return this.request("POST", "/v1/messages", input, opts?.signal);
  }

  async replyMessage(
    messageId: string,
    body: string,
    fromEndpoint?: string,
  ): Promise<SendMessageResult> {
    return this.request(
      "POST",
      `/v1/messages/${encodeURIComponent(messageId)}/reply`,
      { body, ...(fromEndpoint ? { fromEndpoint } : {}) },
    );
  }

  async getInbox(
    endpointId: string,
    opts?: {
      afterSeq?: number;
      includeAcked?: boolean;
      waitMs?: number;
      limit?: number;
      signal?: AbortSignal;
    },
  ): Promise<InboxResponse> {
    const { owner, slug } = parseEndpointId(endpointId);
    const params = new URLSearchParams();
    if (opts?.afterSeq !== undefined) params.set("after_seq", String(opts.afterSeq));
    if (opts?.includeAcked) params.set("include_acked", "1");
    if (opts?.waitMs !== undefined) params.set("wait_ms", String(opts.waitMs));
    if (opts?.limit !== undefined) params.set("limit", String(opts.limit));
    const qs = params.toString();
    return this.request(
      "GET",
      `/v1/inbox/${encodeURIComponent(owner)}/${encodeURIComponent(slug)}${qs ? `?${qs}` : ""}`,
      undefined,
      opts?.signal,
    );
  }

  async ackMessage(messageId: string): Promise<Message> {
    const res = await this.request<{ message: Message }>(
      "POST",
      `/v1/messages/${encodeURIComponent(messageId)}/ack`,
      {},
    );
    return res.message;
  }

  async listApprovals(endpointId?: string): Promise<Message[]> {
    const params = new URLSearchParams();
    if (endpointId) params.set("endpoint", endpointId);
    const qs = params.toString();
    const res = await this.request<{ messages: Message[] }>(
      "GET",
      `/v1/approvals${qs ? `?${qs}` : ""}`,
    );
    return res.messages;
  }

  async approveMessage(
    messageId: string,
    opts?: ApproveMessageInput,
  ): Promise<Message> {
    const res = await this.request<{ message: Message }>(
      "POST",
      `/v1/messages/${encodeURIComponent(messageId)}/approve`,
      opts ?? {},
    );
    return res.message;
  }

  async rejectMessage(messageId: string): Promise<Message> {
    const res = await this.request<{ message: Message }>(
      "POST",
      `/v1/messages/${encodeURIComponent(messageId)}/reject`,
      {},
    );
    return res.message;
  }

  async getConversation(conversationId: string): Promise<ConversationDetail> {
    return this.request(
      "GET",
      `/v1/conversations/${encodeURIComponent(conversationId)}`,
    );
  }

  async waitForReply(
    conversationId: string,
    opts?: {
      afterSeq?: number;
      replyTo?: string;
      timeoutMs?: number;
      signal?: AbortSignal;
    },
  ): Promise<{ reply: Message | null; conversation: Conversation }> {
    const deadline = Date.now() + (opts?.timeoutMs ?? 30_000);
    let after = opts?.afterSeq ?? 0;
    for (;;) {
      const params = new URLSearchParams({
        after_seq: String(after),
        timeout_ms: String(Math.max(0, deadline - Date.now())),
      });
      if (opts?.replyTo) params.set("reply_to", opts.replyTo);
      const result = await this.request<{ reply: Message | null; conversation: Conversation }>(
        "GET",
        `/v1/conversations/${encodeURIComponent(conversationId)}/wait?${params}`,
        undefined,
        opts?.signal,
      );
      if (!opts?.replyTo || !result.reply || result.reply.replyTo === opts.replyTo) return result;
      // Compatibility with daemons predating the reply_to filter.
      if (result.reply.seq <= after || Date.now() >= deadline) return { ...result, reply: null };
      after = result.reply.seq;
    }
  }

  async extendConversation(
    conversationId: string,
    input?: ExtendConversationInput,
  ): Promise<Conversation> {
    const res = await this.request<{ conversation: Conversation }>(
      "POST",
      `/v1/conversations/${encodeURIComponent(conversationId)}/extend`,
      input ?? { extraTurns: 10 },
    );
    return res.conversation;
  }

  async listAudit(limit = 50): Promise<AuditEntry[]> {
    const res = await this.request<{ entries: AuditEntry[] }>(
      "GET",
      `/v1/audit?limit=${encodeURIComponent(String(limit))}`,
    );
    return res.entries;
  }

  /**
   * Subscribe to lightweight SSE wakeup events. Callers should always reconcile
   * actual messages via cursor-based `getInbox({ afterSeq })` on connect and on wakeup.
   */
  subscribeEvents(
    opts: {
      endpointId?: string;
      onEvent: (event: WakeupEvent) => void;
      onConnect?: () => void;
      onError?: (err: unknown) => void;
    },
  ): { close: () => void } {
    const controller = new AbortController();
    const params = new URLSearchParams();
    if (opts.endpointId) params.set("endpoint", opts.endpointId);
    const qs = params.toString();
    const url = `${this.baseUrl}/v1/events${qs ? `?${qs}` : ""}`;

    let closed = false;
    let backoffMs = 500;

    const run = async () => {
      while (!closed) {
        try {
          const res = await this.fetchImpl(url, {
            method: "GET",
            headers: this.buildHeaders({ accept: "text/event-stream" }),
            signal: controller.signal,
          });
          if (!res.ok || !res.body) {
            throw new Error(`SSE connect failed with status ${res.status}`);
          }
          backoffMs = 500;
          opts.onConnect?.();

          const reader = res.body.getReader();
          const decoder = new TextDecoder();
          let buffer = "";

          while (!closed) {
            const { value, done } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });

            let idx: number;
            while ((idx = buffer.indexOf("\n\n")) !== -1) {
              const rawFrame = buffer.slice(0, idx);
              buffer = buffer.slice(idx + 2);
              const lines = rawFrame.split(/\r?\n/);
              const dataLines: string[] = [];
              for (const line of lines) {
                if (line.startsWith("data:")) {
                  dataLines.push(line.slice(5).trimStart());
                }
              }
              if (dataLines.length > 0) {
                try {
                  const evt = JSON.parse(dataLines.join("\n")) as WakeupEvent;
                  opts.onEvent(evt);
                } catch {
                  // ignore malformed frames
                }
              }
            }
          }
        } catch (err) {
          if (closed || controller.signal.aborted) break;
          opts.onError?.(err);
        }

        if (closed) break;
        await new Promise((resolve) => setTimeout(resolve, backoffMs));
        backoffMs = Math.min(backoffMs * 2, 15_000);
      }
    };

    void run();

    return {
      close: () => {
        closed = true;
        controller.abort();
      },
    };
  }
}
