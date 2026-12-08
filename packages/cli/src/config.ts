import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { homedir, userInfo } from "node:os";
import { dirname, join } from "node:path";
import { generateIdentity, type PeerIdentity } from "@hallway/p2p";
import { HallwayClient, normalizeHandle } from "@hallway/protocol";

export interface HallwayP2pConfig {
  roomName: string;
  inviteCode: string;
  port?: number;
}

export interface HallwayConfig {
  mode?: "relay" | "p2p";
  url: string;
  token?: string;
  devUser?: string;
  p2p?: HallwayP2pConfig;
}

export interface DaemonRuntimeState {
  pid: number;
  url: string;
  token: string;
  roomName: string;
  roomId: string;
  handle: string;
  peerId: string;
  startedAt: number;
}

export const DEFAULT_RELAY_URL = "https://vanilla.tail1fe69a.ts.net:8844";
export const DEFAULT_P2P_PORT = 18844;

export function getConfigPath(): string {
  return process.env.HALLWAY_CONFIG ?? join(homedir(), ".config", "hallway", "config.json");
}

export function getIdentityPath(): string {
  return (
    process.env.HALLWAY_IDENTITY ??
    join(dirname(getConfigPath()), "identity.json")
  );
}

export function getStateDir(): string {
  return process.env.HALLWAY_STATE_DIR ?? join(homedir(), ".local", "state", "hallway");
}

export function getDaemonStatePath(): string {
  return join(getStateDir(), "daemon.json");
}

export function getP2pDbPath(): string {
  return join(getStateDir(), "p2p.db");
}

export function loadConfig(): HallwayConfig {
  const path = getConfigPath();
  let fileCfg: Partial<HallwayConfig> = {};
  if (existsSync(path)) {
    try {
      fileCfg = JSON.parse(readFileSync(path, "utf8")) as Partial<HallwayConfig>;
    } catch {
      fileCfg = {};
    }
  }
  const envUrl = process.env.HALLWAY_URL;
  return {
    mode: envUrl ? "relay" : (fileCfg.mode ?? (fileCfg.p2p ? "p2p" : "relay")),
    url: envUrl ?? fileCfg.url ?? DEFAULT_RELAY_URL,
    token: process.env.HALLWAY_TOKEN ?? fileCfg.token,
    devUser: process.env.HALLWAY_DEV_USER ?? fileCfg.devUser,
    p2p: fileCfg.p2p,
  };
}

export function saveConfig(cfg: HallwayConfig): void {
  const path = getConfigPath();
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${JSON.stringify(cfg, null, 2)}\n`, { mode: 0o600 });
}

export function loadIdentity(): PeerIdentity | null {
  const path = getIdentityPath();
  if (!existsSync(path)) return null;
  try {
    return JSON.parse(readFileSync(path, "utf8")) as PeerIdentity;
  } catch {
    return null;
  }
}

export function loadOrCreateIdentity(handleOverride?: string): PeerIdentity {
  const existing = loadIdentity();
  if (existing) {
    if (handleOverride && normalizeHandle(handleOverride) !== existing.handle) {
      const updated: PeerIdentity = {
        ...existing,
        handle: normalizeHandle(handleOverride),
        displayName: handleOverride.trim(),
      };
      saveIdentity(updated);
      return updated;
    }
    return existing;
  }
  const defaultHandle = handleOverride || safeUsername();
  const created = generateIdentity(defaultHandle, handleOverride);
  saveIdentity(created);
  return created;
}

export function saveIdentity(identity: PeerIdentity): void {
  const path = getIdentityPath();
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${JSON.stringify(identity, null, 2)}\n`, { mode: 0o600 });
}

function safeUsername(): string {
  try {
    return userInfo().username || "user";
  } catch {
    return process.env.USER || process.env.USERNAME || "user";
  }
}

export function loadDaemonState(): DaemonRuntimeState | null {
  const path = getDaemonStatePath();
  if (!existsSync(path)) return null;
  try {
    return JSON.parse(readFileSync(path, "utf8")) as DaemonRuntimeState;
  } catch {
    return null;
  }
}

export function saveDaemonState(state: DaemonRuntimeState): void {
  const path = getDaemonStatePath();
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${JSON.stringify(state, null, 2)}\n`, { mode: 0o600 });
}

export function clearDaemonState(): void {
  const path = getDaemonStatePath();
  try {
    if (existsSync(path)) rmSync(path);
  } catch {
    // ignore
  }
}

export function createClientFromConfig(overrides?: Partial<HallwayConfig>): HallwayClient {
  const loaded = loadConfig();
  return new HallwayClient({
    baseUrl: overrides?.url ?? loaded.url,
    token: overrides?.token ?? loaded.token,
    devUser: overrides?.devUser ?? loaded.devUser,
  });
}

export function loadCursor(endpointId: string): number {
  const safe = endpointId.replace(/[^a-zA-Z0-9._-]/g, "_");
  const path = join(getStateDir(), "cursors", `${safe}.cursor`);
  if (!existsSync(path)) return 0;
  const val = Number(readFileSync(path, "utf8").trim());
  return Number.isFinite(val) ? val : 0;
}

export function saveCursor(endpointId: string, seq: number): void {
  const safe = endpointId.replace(/[^a-zA-Z0-9._-]/g, "_");
  const path = join(getStateDir(), "cursors", `${safe}.cursor`);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${seq}\n`, "utf8");
}
