import { spawn } from "node:child_process";
import {
  formatInboundMessage,
  type EndpointMode,
  type HallwayClient,
  type Message,
} from "@hallway/protocol";
import { loadCursor, saveCursor } from "./config.js";

export type WatchAdapter = "codex" | "exec" | "stdout";

export interface WatchOptions {
  client: HallwayClient;
  endpointId: string;
  mode: EndpointMode;
  adapter: WatchAdapter;
  codexThread?: string;
  execCmd?: string;
  heartbeatMs?: number;
  signal?: AbortSignal;
  onMessage?: (msg: Message, formatted: string) => Promise<void> | void;
}

async function runCommand(
  cmd: string,
  args: string[],
  stdinText?: string,
): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += String(d);
    });
    child.stderr.on("data", (d) => {
      stderr += String(d);
    });
    child.on("error", reject);
    child.on("close", (code) => {
      resolve({ code: code ?? 1, stdout, stderr });
    });
    if (stdinText !== undefined) {
      child.stdin.write(stdinText);
    }
    child.stdin.end();
  });
}

async function deliverWithAdapter(
  msg: Message,
  formatted: string,
  opts: WatchOptions,
): Promise<void> {
  if (opts.onMessage) {
    await opts.onMessage(msg, formatted);
    return;
  }

  if (opts.adapter === "stdout") {
    console.log(JSON.stringify({ message: msg, formatted }));
    return;
  }

  if (opts.adapter === "codex") {
    if (!opts.codexThread) {
      throw new Error("--thread <codex-session-id> is required for --adapter codex");
    }
    const res = await runCommand("codex", [
      "queue",
      "--thread",
      opts.codexThread,
      "--message",
      formatted,
      "--resume",
    ]);
    if (res.code !== 0) {
      throw new Error(`codex queue exited with ${res.code}: ${res.stderr.trim() || res.stdout.trim()}`);
    }
    console.error(`[hallway watch] queued msg ${msg.id} into codex thread ${opts.codexThread}`);
    return;
  }

  if (opts.adapter === "exec") {
    if (!opts.execCmd) {
      throw new Error("--exec <cmd> is required for --adapter exec");
    }
    const payload = JSON.stringify({
      endpoint: opts.endpointId,
      mode: opts.mode,
      message: msg,
      formatted,
    });
    const res = await runCommand("sh", ["-c", opts.execCmd], payload);
    if (res.code !== 0) {
      throw new Error(`exec command exited with ${res.code}: ${res.stderr.trim()}`);
    }
    if (res.stdout.trim()) {
      process.stdout.write(res.stdout);
    }
  }
}

/**
 * Watch an endpoint's inbox using strictly monotonic cursor polling accelerated
 * by SSE wakeup events, plus periodic heartbeats so machine sleep is detected.
 */
export async function runWatch(opts: WatchOptions): Promise<void> {
  let cursor = loadCursor(opts.endpointId);
  let draining = false;
  let dirty = false;

  const drain = async () => {
    if (draining) {
      dirty = true;
      return;
    }
    draining = true;
    try {
      do {
        dirty = false;
        const inbox = await opts.client.getInbox(opts.endpointId, {
          afterSeq: cursor,
          limit: 50,
        });
        for (const msg of inbox.messages) {
          const formatted = formatInboundMessage(msg, { mode: opts.mode });
          try {
            await deliverWithAdapter(msg, formatted, opts);
            await opts.client.ackMessage(msg.id);
            cursor = Math.max(cursor, msg.seq);
            saveCursor(opts.endpointId, cursor);
          } catch (err) {
            console.error(
              `[hallway watch] delivery failed for ${msg.id}: ${err instanceof Error ? err.message : String(err)}`,
            );
            // Stop advancing cursor so failed delivery can be retried
            break;
          }
        }
      } while (dirty && !opts.signal?.aborted);
    } finally {
      draining = false;
    }
  };

  // Initial drain + SSE wakeup stream
  await drain();

  const sse = opts.client.subscribeEvents({
    endpointId: opts.endpointId,
    onConnect: () => {
      void drain();
    },
    onEvent: (evt) => {
      if (evt.type === "message.queued" || evt.type === "message.approved") {
        void drain();
      }
    },
    onError: (err) => {
      console.error(
        `[hallway watch] sse reconnect: ${err instanceof Error ? err.message : String(err)}`,
      );
    },
  });

  // Periodic heartbeat + cursor reconciliation fallback
  const heartbeatInterval = setInterval(() => {
    void opts.client.heartbeat(opts.endpointId).catch(() => {});
    void drain().catch(() => {});
  }, opts.heartbeatMs ?? 30_000);

  await new Promise<void>((resolve) => {
    const finish = () => {
      clearInterval(heartbeatInterval);
      sse.close();
      resolve();
    };
    if (opts.signal?.aborted) {
      finish();
      return;
    }
    opts.signal?.addEventListener("abort", finish, { once: true });
    process.once("SIGINT", finish);
    process.once("SIGTERM", finish);
  });
}
