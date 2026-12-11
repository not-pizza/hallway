import { existsSync, readFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import {
  AdvertiseEndpointInputSchema,
  ApproveMessageInputSchema,
  ExtendConversationInputSchema,
  SendMessageInputSchema,
  UpdateEndpointInputSchema,
} from "@hallway/protocol";
import { z } from "zod";
import { authenticateRequest } from "./auth.js";
import { RelayError, RelayStore } from "./db.js";
import { EventHub, SlidingWindowRateLimiter } from "./events.js";
import { renderDirectoryHtml } from "./html.js";

export const RELAY_VERSION = "0.1.0";
const MAX_JSON_BODY_BYTES = 64 * 1024;

export interface RelayServerOptions {
  dbPath: string;
  host?: string;
  port?: number;
  allowDevAuth?: boolean;
  trustTailscaleHeaders?: boolean;
  allowedUsers?: string[];
  cliBundlePath?: string;
  publicBaseUrl?: string;
  rateLimitPerMinute?: number;
  nowFn?: () => number;
}

export interface RunningRelay {
  server: Server;
  store: RelayStore;
  hub: EventHub;
  url: string;
  port: number;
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

function sendHtml(res: ServerResponse, status: number, html: string): void {
  res.writeHead(status, {
    "content-type": "text/html; charset=utf-8",
    "content-length": Buffer.byteLength(html),
    "cache-control": "no-store",
  });
  res.end(html);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > MAX_JSON_BODY_BYTES) {
      throw new RelayError(413, "payload_too_large", "Request body too large");
    }
    chunks.push(buf);
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch {
    throw new RelayError(400, "invalid_json", "Request body must be valid JSON");
  }
}

function parseOrThrow<O, D extends z.ZodTypeDef, I>(
  schema: z.ZodType<O, D, I>,
  input: unknown,
): O {
  const res = schema.safeParse(input);
  if (!res.success) {
    throw new RelayError(400, "validation_error", res.error.issues[0]?.message ?? "Invalid input", res.error.issues);
  }
  return res.data;
}

const ReplyBodySchema = z.object({
  body: z.string().min(1),
  fromEndpoint: z.string().optional(),
});

export async function startRelayServer(options: RelayServerOptions): Promise<RunningRelay> {
  const store = new RelayStore(options.dbPath, options.nowFn);
  const hub = new EventHub();
  const limiter = new SlidingWindowRateLimiter(
    options.rateLimitPerMinute ?? 60,
    60_000,
    options.nowFn,
  );

  const authOpts = {
    allowDevAuth: options.allowDevAuth ?? false,
    trustTailscaleHeaders: options.trustTailscaleHeaders ?? true,
    allowedUsers:
      options.allowedUsers && options.allowedUsers.length > 0
        ? new Set(options.allowedUsers.map((u) => u.trim().toLowerCase()).filter(Boolean))
        : undefined,
  };

  const renderInstallScript = (baseUrl: string) => `#!/usr/bin/env sh
set -eu

RELAY_URL="${baseUrl}"
INSTALL_LIB="$HOME/.local/lib/hallway"
INSTALL_BIN="$HOME/.local/bin"
CONFIG_DIR="$HOME/.config/hallway"

if ! command -v node >/dev/null 2>&1; then
  echo "Error: Node.js 22+ is required. Install Node 22+ and re-run." >&2
  exit 1
fi

NODE_MAJOR="$(node -p 'process.versions.node.split(".")[0]')"
if [ "$NODE_MAJOR" -lt 22 ]; then
  echo "Error: Node.js 22+ is required (found $(node -v))." >&2
  exit 1
fi

mkdir -p "$INSTALL_LIB" "$INSTALL_BIN" "$CONFIG_DIR"

echo "Downloading hallway CLI from $RELAY_URL..."
curl -fsSL "$RELAY_URL/dist/hallway.mjs" -o "$INSTALL_LIB/hallway.mjs"

cat > "$INSTALL_BIN/hallway" <<'EOF'
#!/usr/bin/env sh
exec node --no-warnings "$HOME/.local/lib/hallway/hallway.mjs" "$@"
EOF
chmod +x "$INSTALL_BIN/hallway"

cat > "$CONFIG_DIR/config.json" <<EOF
{
  "url": "$RELAY_URL"
}
EOF
chmod 600 "$CONFIG_DIR/config.json"

echo ""
echo "Installed hallway to $INSTALL_BIN/hallway"
case ":$PATH:" in
  *":$INSTALL_BIN:"*) ;;
  *) echo "Note: add $INSTALL_BIN to your PATH (e.g. export PATH=\\"\\$HOME/.local/bin:\\$PATH\\")" ;;
esac

echo ""
"$INSTALL_BIN/hallway" doctor || true
echo ""
echo "Next steps:"
echo "  Claude Code:  claude mcp add hallway -- $INSTALL_BIN/hallway mcp --channel"
echo "  MCP snippets: $INSTALL_BIN/hallway mcp-config"
echo "  List agents:  $INSTALL_BIN/hallway agents"
`;

  const activeSseResponses = new Set<ServerResponse>();

  const server = createServer(async (req, res) => {
    try {
      const method = req.method ?? "GET";
      const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
      const pathname = parsedUrl.pathname;

      if (method === "GET" && pathname === "/healthz") {
        sendJson(res, 200, { ok: true, version: RELAY_VERSION });
        return;
      }

      const user = authenticateRequest(req, store, authOpts);

      // Self-hosted single-file CLI installer & bundle (tailnet-authenticated)
      if (method === "GET" && pathname === "/install.sh") {
        const baseUrl =
          options.publicBaseUrl?.replace(/\/+$/, "") ||
          `https://${req.headers.host ?? "vanilla.tail1fe69a.ts.net:8844"}`;
        const script = renderInstallScript(baseUrl);
        res.writeHead(200, {
          "content-type": "text/x-shellscript; charset=utf-8",
          "content-length": Buffer.byteLength(script),
          "cache-control": "no-store",
        });
        res.end(script);
        return;
      }

      if (method === "GET" && pathname === "/dist/hallway.mjs") {
        if (!options.cliBundlePath || !existsSync(options.cliBundlePath)) {
          throw new RelayError(404, "bundle_not_found", "CLI bundle not available on this relay");
        }
        const js = readFileSync(options.cliBundlePath);
        res.writeHead(200, {
          "content-type": "application/javascript; charset=utf-8",
          "content-length": js.length,
          "cache-control": "no-store",
        });
        res.end(js);
        return;
      }

      // HTML directory at /
      if (method === "GET" && pathname === "/") {
        const endpoints = store.listEndpoints({ includeOffline: true });
        const approvals = store.listApprovals(user.handle);
        sendHtml(res, 200, renderDirectoryHtml(user, endpoints, approvals));
        return;
      }

      if (method === "GET" && pathname === "/v1/whoami") {
        sendJson(res, 200, user);
        return;
      }

      // SSE wakeup stream
      if (method === "GET" && pathname === "/v1/events") {
        const endpointParam = parsedUrl.searchParams.get("endpoint") ?? undefined;
        res.writeHead(200, {
          "content-type": "text/event-stream; charset=utf-8",
          "cache-control": "no-cache, no-transform",
          connection: "keep-alive",
          "x-accel-buffering": "no",
        });
        res.write(`: connected as ${user.handle}\n\n`);
        activeSseResponses.add(res);

        const unsub = hub.subscribe({
          user: user.handle,
          endpointId: endpointParam,
          send: (evt) => {
            res.write(`data: ${JSON.stringify(evt)}\n\n`);
          },
        });

        const heartbeat = setInterval(() => {
          res.write(`: ping ${Date.now()}\n\n`);
        }, 25_000);
        heartbeat.unref();

        req.on("close", () => {
          clearInterval(heartbeat);
          unsub();
          activeSseResponses.delete(res);
        });
        return;
      }

      // Endpoints directory
      if (method === "GET" && pathname === "/v1/endpoints") {
        const owner = parsedUrl.searchParams.get("owner") ?? undefined;
        const q = parsedUrl.searchParams.get("q") ?? undefined;
        const includeOfflineParam = parsedUrl.searchParams.get("include_offline");
        const includeOffline =
          includeOfflineParam === null ? true : includeOfflineParam !== "0" && includeOfflineParam !== "false";
        const endpoints = store.listEndpoints({ owner, q, includeOffline });
        sendJson(res, 200, { endpoints });
        return;
      }

      if (method === "POST" && pathname === "/v1/endpoints") {
        const body = await readJsonBody(req);
        const input = parseOrThrow(AdvertiseEndpointInputSchema, body);
        const endpoint = store.advertiseEndpoint(user.handle, input);
        hub.emit({ type: "endpoint.updated", endpointId: endpoint.id });
        sendJson(res, 200, { endpoint });
        return;
      }

      const epMatch = pathname.match(/^\/v1\/endpoints\/([^/]+)\/([^/]+)$/);
      if (epMatch) {
        const owner = decodeURIComponent(epMatch[1]!);
        const slug = decodeURIComponent(epMatch[2]!);
        const id = `${owner}/${slug}`;

        if (method === "GET") {
          const endpoint = store.getEndpointOrThrow(id);
          sendJson(res, 200, { endpoint });
          return;
        }
        if (method === "PATCH") {
          if (owner !== user.handle) {
            throw new RelayError(403, "forbidden", `You do not own endpoint ${id}`);
          }
          const body = await readJsonBody(req);
          const patch = parseOrThrow(UpdateEndpointInputSchema, body);
          const endpoint = store.updateEndpoint(owner, slug, patch);
          hub.emit({ type: "endpoint.updated", endpointId: endpoint.id });
          sendJson(res, 200, { endpoint });
          return;
        }
        if (method === "DELETE") {
          if (owner !== user.handle) {
            throw new RelayError(403, "forbidden", `You do not own endpoint ${id}`);
          }
          store.deleteEndpoint(owner, slug);
          sendJson(res, 200, { ok: true });
          return;
        }
      }

      // Send message
      if (method === "POST" && pathname === "/v1/messages") {
        if (!limiter.check(user.handle)) {
          throw new RelayError(429, "rate_limited", "Message rate limit exceeded; try again shortly");
        }
        const body = await readJsonBody(req);
        const input = parseOrThrow(SendMessageInputSchema, body);
        const result = store.sendMessage({
          fromUser: user.handle,
          toEndpoint: input.toEndpoint,
          fromEndpoint: input.fromEndpoint,
          conversationId: input.conversationId,
          replyTo: input.replyTo,
          body: input.body,
        });
        hub.emit(
          {
            type: result.requiresApproval ? "message.pending-approval" : "message.queued",
            seq: result.message.seq,
            endpointId: result.message.toEndpoint,
            conversationId: result.conversation.id,
            messageId: result.message.id,
          },
          result.message.toUser,
        );
        sendJson(res, 201, result);
        return;
      }

      // Reply / ack / approve / reject message
      const msgActionMatch = pathname.match(
        /^\/v1\/messages\/([^/]+)\/(reply|ack|approve|reject)$/,
      );
      if (msgActionMatch && method === "POST") {
        const messageId = decodeURIComponent(msgActionMatch[1]!);
        const action = msgActionMatch[2]!;

        if (action === "reply") {
          if (!limiter.check(user.handle)) {
            throw new RelayError(429, "rate_limited", "Message rate limit exceeded; try again shortly");
          }
          const body = await readJsonBody(req);
          const input = parseOrThrow(ReplyBodySchema, body);
          const result = store.replyMessage(user.handle, messageId, input.body, input.fromEndpoint);
          hub.emit(
            {
              type: result.requiresApproval ? "message.pending-approval" : "message.queued",
              seq: result.message.seq,
              endpointId: result.message.toEndpoint,
              conversationId: result.conversation.id,
              messageId: result.message.id,
            },
            result.message.toUser,
          );
          sendJson(res, 201, result);
          return;
        }

        if (action === "ack") {
          const message = store.ackMessage(user.handle, messageId);
          sendJson(res, 200, { message });
          return;
        }

        if (action === "approve") {
          const body = await readJsonBody(req);
          const input = parseOrThrow(ApproveMessageInputSchema, body);
          const message = store.approveMessage(user.handle, messageId, input);
          hub.emit(
            {
              type: "message.approved",
              seq: message.seq,
              endpointId: message.toEndpoint,
              conversationId: message.conversationId,
              messageId: message.id,
            },
            message.toUser,
          );
          sendJson(res, 200, { message });
          return;
        }

        if (action === "reject") {
          const message = store.rejectMessage(user.handle, messageId);
          sendJson(res, 200, { message });
          return;
        }
      }

      // Cursor-based inbox (with optional long-poll wait_ms)
      const inboxMatch = pathname.match(/^\/v1\/inbox\/([^/]+)\/([^/]+)$/);
      if (inboxMatch && method === "GET") {
        const owner = decodeURIComponent(inboxMatch[1]!);
        const slug = decodeURIComponent(inboxMatch[2]!);
        const endpointId = `${owner}/${slug}`;
        const afterSeq = Number(parsedUrl.searchParams.get("after_seq") ?? "0") || 0;
        const includeAcked = parsedUrl.searchParams.get("include_acked") === "1";
        const limit = Number(parsedUrl.searchParams.get("limit") ?? "50") || 50;
        const waitMs = Math.min(
          Math.max(Number(parsedUrl.searchParams.get("wait_ms") ?? "0") || 0, 0),
          25_000,
        );

        let inbox = store.getInbox(user.handle, endpointId, { afterSeq, includeAcked, limit });
        if (inbox.messages.length === 0 && waitMs > 0) {
          const ac = new AbortController();
          req.on("close", () => ac.abort());
          await hub.waitForInbox(endpointId, waitMs, ac.signal);
          if (!ac.signal.aborted) {
            inbox = store.getInbox(user.handle, endpointId, { afterSeq, includeAcked, limit });
          }
        }
        sendJson(res, 200, inbox);
        return;
      }

      // Pending approvals
      if (method === "GET" && pathname === "/v1/approvals") {
        const endpoint = parsedUrl.searchParams.get("endpoint") ?? undefined;
        const messages = store.listApprovals(user.handle, endpoint);
        sendJson(res, 200, { messages });
        return;
      }

      // Conversations
      const convMatch = pathname.match(/^\/v1\/conversations\/([^/]+)(?:\/(wait|extend))?$/);
      if (convMatch) {
        const conversationId = decodeURIComponent(convMatch[1]!);
        const sub = convMatch[2];

        if (!sub && method === "GET") {
          const detail = store.getConversation(user.handle, conversationId);
          sendJson(res, 200, detail);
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

          let result = store.findReplyAfterSeq(user.handle, conversationId, afterSeq, replyTo);
          while (!result.reply && !ac.signal.aborted) {
            const remaining = deadline - Date.now();
            if (remaining <= 0) break;
            await hub.waitForConversation(conversationId, remaining, ac.signal);
            if (ac.signal.aborted) break;
            result = store.findReplyAfterSeq(user.handle, conversationId, afterSeq, replyTo);
          }

          sendJson(res, 200, result);
          return;
        }

        if (sub === "extend" && method === "POST") {
          const body = await readJsonBody(req);
          const input = parseOrThrow(ExtendConversationInputSchema, body);
          const conversation = store.extendConversation(
            user.handle,
            conversationId,
            input.extraTurns,
          );
          sendJson(res, 200, { conversation });
          return;
        }
      }

      // Audit log
      if (method === "GET" && pathname === "/v1/audit") {
        const limit = Number(parsedUrl.searchParams.get("limit") ?? "50") || 50;
        const entries = store.listAudit(user.handle, limit);
        sendJson(res, 200, { entries });
        return;
      }

      throw new RelayError(404, "not_found", `No route for ${method} ${pathname}`);
    } catch (err) {
      if (res.headersSent) {
        res.end();
        return;
      }
      if (err instanceof RelayError) {
        sendJson(res, err.status, {
          error: { code: err.code, message: err.message, details: err.details },
        });
        return;
      }
      const message = err instanceof Error ? err.message : String(err);
      sendJson(res, 500, {
        error: { code: "internal_error", message },
      });
    }
  });

  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? 8844;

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

  return {
    server,
    store,
    hub,
    url,
    port: actualPort,
    close: async () => {
      for (const sseRes of activeSseResponses) {
        sseRes.end();
      }
      activeSseResponses.clear();
      const closePromise = new Promise<void>((resolve) => server.close(() => resolve()));
      server.closeAllConnections?.();
      await closePromise;
      store.close();
    },
  };
}
