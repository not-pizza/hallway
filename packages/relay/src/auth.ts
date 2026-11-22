import type { IncomingMessage } from "node:http";
import { normalizeHandle, type UserInfo } from "@hallway/protocol";
import { RelayError, type RelayStore } from "./db.js";

export interface AuthOptions {
  allowDevAuth: boolean;
  trustTailscaleHeaders: boolean;
}

function getHeader(req: IncomingMessage, name: string): string | undefined {
  const val = req.headers[name.toLowerCase()];
  if (Array.isArray(val)) return val[0];
  return val;
}

function isLoopbackAddress(addr: string | undefined): boolean {
  if (!addr) return false;
  return addr === "127.0.0.1" || addr === "::1" || addr === "::ffff:127.0.0.1";
}

export function authenticateRequest(
  req: IncomingMessage,
  store: RelayStore,
  options: AuthOptions,
): UserInfo {
  const remoteAddr = req.socket.remoteAddress;

  // 1. Tailscale Serve identity headers (only accepted from loopback proxy)
  if (options.trustTailscaleHeaders && isLoopbackAddress(remoteAddr)) {
    const tsLogin = getHeader(req, "tailscale-user-login");
    if (tsLogin && tsLogin.trim()) {
      const login = tsLogin.trim();
      const handle = normalizeHandle(login);
      const displayName = getHeader(req, "tailscale-user-name")?.trim() || handle;
      store.upsertUser(handle, login, displayName);
      return { handle, login, displayName, authMethod: "tailscale" };
    }
  }

  // 2. Bearer token authentication (for off-tailnet / future SSO bridge)
  const authHeader = getHeader(req, "authorization");
  if (authHeader && authHeader.toLowerCase().startsWith("bearer ")) {
    const rawToken = authHeader.slice(7).trim();
    if (rawToken) {
      const verified = store.verifyToken(rawToken);
      if (!verified) {
        throw new RelayError(401, "invalid_token", "Invalid bearer token");
      }
      store.upsertUser(verified.handle, verified.login, verified.displayName);
      return { ...verified, authMethod: "bearer" };
    }
  }

  // 3. Explicit dev header (tests & local development only)
  if (options.allowDevAuth) {
    const devUser = getHeader(req, "x-hallway-dev-user");
    if (devUser && devUser.trim()) {
      const handle = normalizeHandle(devUser);
      store.upsertUser(handle, `${handle}@dev`, handle);
      return {
        handle,
        login: `${handle}@dev`,
        displayName: handle,
        authMethod: "dev",
      };
    }
  }

  throw new RelayError(
    401,
    "unauthenticated",
    "Authentication required. Connect via Tailscale Serve or supply a Bearer token.",
  );
}
