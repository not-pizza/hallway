#!/usr/bin/env node
import { homedir } from "node:os";
import { join } from "node:path";
import { startRelayServer } from "./server.js";

const host = process.env.HALLWAY_HOST ?? "127.0.0.1";
const port = Number(process.env.HALLWAY_PORT ?? "8844");
const dbPath =
  process.env.HALLWAY_DB ?? join(homedir(), ".local", "share", "hallway", "relay.db");
const allowDevAuth = process.env.HALLWAY_ALLOW_DEV_AUTH === "1";
const allowedUsers = (process.env.HALLWAY_ALLOWED_USERS ?? "")
  .split(",")
  .map((s) => s.trim().toLowerCase())
  .filter(Boolean);
const cliBundlePath = process.env.HALLWAY_CLI_BUNDLE || undefined;
const publicBaseUrl = process.env.HALLWAY_PUBLIC_URL || undefined;

const running = await startRelayServer({
  dbPath,
  host,
  port,
  allowDevAuth,
  trustTailscaleHeaders: true,
  allowedUsers,
  cliBundlePath,
  publicBaseUrl,
});

console.log(
  `[hallway-relay] listening on ${running.url} (db=${dbPath}, devAuth=${allowDevAuth}, allowedUsers=${allowedUsers.length ? allowedUsers.join(",") : "*"})`,
);

const shutdown = async (signal: string) => {
  console.log(`[hallway-relay] received ${signal}, shutting down...`);
  await running.close();
  process.exit(0);
};

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
