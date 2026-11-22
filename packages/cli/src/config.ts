import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { HallwayClient } from "@hallway/protocol";

export interface HallwayConfig {
  url: string;
  token?: string;
  devUser?: string;
}

export const DEFAULT_RELAY_URL = "https://vanilla.tail1fe69a.ts.net:8844";

export function getConfigPath(): string {
  return process.env.HALLWAY_CONFIG ?? join(homedir(), ".config", "hallway", "config.json");
}

export function getStateDir(): string {
  return process.env.HALLWAY_STATE_DIR ?? join(homedir(), ".local", "state", "hallway");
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
  return {
    url: process.env.HALLWAY_URL ?? fileCfg.url ?? DEFAULT_RELAY_URL,
    token: process.env.HALLWAY_TOKEN ?? fileCfg.token,
    devUser: process.env.HALLWAY_DEV_USER ?? fileCfg.devUser,
  };
}

export function saveConfig(cfg: HallwayConfig): void {
  const path = getConfigPath();
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${JSON.stringify(cfg, null, 2)}\n`, { mode: 0o600 });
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
