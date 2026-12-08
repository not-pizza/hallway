import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { parseRoomInvite, startP2pNode, type P2pNodeStatus, type RunningP2pNode } from "@hallway/p2p";
import { HallwayClient } from "@hallway/protocol";
import {
  DEFAULT_P2P_PORT,
  clearDaemonState,
  createClientFromConfig,
  getP2pDbPath,
  loadConfig,
  loadDaemonState,
  loadOrCreateIdentity,
  saveDaemonState,
  type DaemonRuntimeState,
  type HallwayConfig,
} from "./config.js";

async function probeDaemon(state: DaemonRuntimeState): Promise<boolean> {
  try {
    const res = await fetch(`${state.url}/healthz`, {
      signal: AbortSignal.timeout(800),
    });
    return res.ok;
  } catch {
    return false;
  }
}

export async function getRunningDaemonStatus(): Promise<{
  state: DaemonRuntimeState;
  status: P2pNodeStatus;
} | null> {
  const state = loadDaemonState();
  if (!state) return null;
  try {
    const res = await fetch(`${state.url}/v1/p2p/status`, {
      headers: { authorization: `Bearer ${state.token}` },
      signal: AbortSignal.timeout(1200),
    });
    if (!res.ok) return null;
    const status = (await res.json()) as P2pNodeStatus;
    return { state, status };
  } catch {
    return null;
  }
}

export async function stopBackgroundDaemon(): Promise<boolean> {
  const state = loadDaemonState();
  if (!state) return false;
  try {
    process.kill(state.pid, "SIGTERM");
  } catch {
    clearDaemonState();
    return false;
  }
  // Wait briefly for clean shutdown
  const deadline = Date.now() + 2000;
  while (Date.now() < deadline) {
    const alive = await probeDaemon(state);
    if (!alive) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  clearDaemonState();
  return true;
}

export async function startForegroundDaemon(opts?: {
  port?: number;
  logToStderr?: boolean;
}): Promise<RunningP2pNode> {
  const cfg = loadConfig();
  if (!cfg.p2p?.inviteCode) {
    throw new Error(
      "No P2P room configured. Run `hallway room create --name <team>` or `hallway room join <invite-code>` first.",
    );
  }
  const { payload, keys } = parseRoomInvite(cfg.p2p.inviteCode);
  const identity = loadOrCreateIdentity();
  const localToken = `hlwd_${randomBytes(16).toString("hex")}`;
  const port = opts?.port ?? cfg.p2p.port ?? DEFAULT_P2P_PORT;
  const log = opts?.logToStderr ? (m: string) => console.error(m) : undefined;

  const startWithPort = async (tryPort: number) =>
    startP2pNode({
      identity,
      roomName: payload.name,
      roomSecret: payload.secret,
      dbPath: getP2pDbPath(),
      host: "127.0.0.1",
      port: tryPort,
      localToken,
      signalingUrls: payload.signaling,
      iceServers: payload.iceServers,
      onLog: log,
    });

  let node: RunningP2pNode;
  try {
    node = await startWithPort(port);
  } catch (err) {
    // Fallback to an ephemeral loopback port if default port is taken
    if ((err as NodeJS.ErrnoException)?.code === "EADDRINUSE" && port !== 0) {
      node = await startWithPort(0);
    } else {
      throw err;
    }
  }

  saveDaemonState({
    pid: process.pid,
    url: node.url,
    token: localToken,
    roomName: payload.name,
    roomId: keys.roomId,
    handle: identity.handle,
    peerId: identity.peerId,
    startedAt: Date.now(),
  });

  const origClose = node.close;
  node.close = async () => {
    const cur = loadDaemonState();
    if (cur && cur.pid === process.pid) {
      clearDaemonState();
    }
    await origClose();
  };

  return node;
}

export async function ensureBackgroundDaemon(): Promise<DaemonRuntimeState> {
  const existing = loadDaemonState();
  if (existing && (await probeDaemon(existing))) {
    return existing;
  }

  const entryScript = process.argv[1];
  if (!entryScript) {
    throw new Error("Unable to locate hallway CLI entrypoint to launch P2P daemon.");
  }

  const child = spawn(process.execPath, ["--no-warnings", entryScript, "daemon", "run"], {
    detached: true,
    stdio: "ignore",
    env: process.env,
  });
  child.unref();

  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 120));
    const state = loadDaemonState();
    if (state && (await probeDaemon(state))) {
      return state;
    }
  }

  throw new Error(
    "Timed out waiting for local Hallway P2P daemon to start. Try running `hallway daemon run` to inspect logs.",
  );
}

/**
 * Resolve a ready-to-use HallwayClient.
 * - If `--url` / `HALLWAY_URL` is set or config mode is "relay", connects directly to the relay.
 * - If config mode is "p2p" (and no explicit `--url` override), automatically connects to
 *   (or spawns) the local WebRTC P2P daemon so CLI & MCP work transparently with zero admin setup.
 */
export async function resolveClient(overrides?: Partial<HallwayConfig>): Promise<{
  client: HallwayClient;
  mode: "relay" | "p2p";
  daemonState?: DaemonRuntimeState;
}> {
  if (overrides?.url || process.env.HALLWAY_URL) {
    return {
      client: createClientFromConfig(overrides),
      mode: "relay",
    };
  }

  const cfg = loadConfig();
  if (cfg.mode === "p2p" && cfg.p2p?.inviteCode) {
    const daemon = await ensureBackgroundDaemon();
    return {
      client: new HallwayClient({
        baseUrl: daemon.url,
        token: daemon.token,
      }),
      mode: "p2p",
      daemonState: daemon,
    };
  }

  return {
    client: createClientFromConfig(overrides),
    mode: "relay",
  };
}
