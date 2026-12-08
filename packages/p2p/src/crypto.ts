import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  hkdfSync,
  randomBytes,
  sign,
  verify,
} from "node:crypto";
import { normalizeHandle } from "@hallway/protocol";

export interface PeerIdentity {
  handle: string;
  displayName: string;
  peerId: string;
  /** Base64url-encoded SPKI DER Ed25519 public key. */
  publicKey: string;
  /** Base64url-encoded PKCS8 DER Ed25519 private key. */
  privateKey: string;
  createdAt: number;
}

export interface RoomInvitePayload {
  v: 1;
  name: string;
  /** Base64url-encoded 32-byte room shared secret. */
  secret: string;
  /** Optional custom signaling URLs (ws://, wss://, mqtt-ws://). */
  signaling?: string[];
  /** Optional custom STUN/TURN URLs. */
  iceServers?: string[];
}

export interface DerivedRoomKeys {
  /** Opaque 64-char hex room identifier derived from the secret (safe to publish to signaling relays). */
  roomId: string;
  /** 32-byte AES-256-GCM key for encrypting all signaling envelopes. */
  signalingKey: Buffer;
}

export const ROOM_INVITE_PREFIX = "hlw_room_";

/**
 * Recursively canonicalize a JSON value by sorting object keys deterministically
 * so Ed25519 signatures verify identically across peers.
 */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((v) => canonicalJson(v)).join(",")}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj)
    .filter((k) => obj[k] !== undefined)
    .sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(obj[k])}`).join(",")}}`;
}

export function derivePeerId(publicKeyBase64Url: string): string {
  const der = Buffer.from(publicKeyBase64Url, "base64url");
  return createHash("sha256").update(der).digest("hex").slice(0, 16);
}

export function generateIdentity(handle: string, displayName?: string): PeerIdentity {
  const normalized = normalizeHandle(handle);
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spki = publicKey.export({ type: "spki", format: "der" }) as Buffer;
  const pkcs8 = privateKey.export({ type: "pkcs8", format: "der" }) as Buffer;
  const pubB64 = spki.toString("base64url");
  const privB64 = pkcs8.toString("base64url");
  return {
    handle: normalized,
    displayName: displayName?.trim() || normalized,
    peerId: derivePeerId(pubB64),
    publicKey: pubB64,
    privateKey: privB64,
    createdAt: Date.now(),
  };
}

export function signObject(payload: unknown, privateKeyBase64Url: string): string {
  const key = createPrivateKey({
    key: Buffer.from(privateKeyBase64Url, "base64url"),
    format: "der",
    type: "pkcs8",
  });
  const sig = sign(null, Buffer.from(canonicalJson(payload), "utf8"), key);
  return sig.toString("base64url");
}

export function verifyObject(
  payload: unknown,
  signatureBase64Url: string,
  publicKeyBase64Url: string,
): boolean {
  try {
    const key = createPublicKey({
      key: Buffer.from(publicKeyBase64Url, "base64url"),
      format: "der",
      type: "spki",
    });
    const sig = Buffer.from(signatureBase64Url, "base64url");
    return verify(null, Buffer.from(canonicalJson(payload), "utf8"), key, sig);
  } catch {
    return false;
  }
}

export function createRoomInvite(opts: {
  name: string;
  signaling?: string[];
  iceServers?: string[];
}): { payload: RoomInvitePayload; inviteCode: string; keys: DerivedRoomKeys } {
  const secret = randomBytes(32).toString("base64url");
  const payload: RoomInvitePayload = {
    v: 1,
    name: opts.name.trim() || "hallway-room",
    secret,
    ...(opts.signaling && opts.signaling.length > 0 ? { signaling: opts.signaling } : {}),
    ...(opts.iceServers && opts.iceServers.length > 0 ? { iceServers: opts.iceServers } : {}),
  };
  const inviteCode = `${ROOM_INVITE_PREFIX}${Buffer.from(JSON.stringify(payload), "utf8").toString("base64url")}`;
  return { payload, inviteCode, keys: deriveRoomKeys(secret) };
}

export function parseRoomInvite(inviteCode: string): {
  payload: RoomInvitePayload;
  keys: DerivedRoomKeys;
} {
  const trimmed = inviteCode.trim();
  if (!trimmed.startsWith(ROOM_INVITE_PREFIX)) {
    throw new Error(`Invalid Hallway room invite code — expected "${ROOM_INVITE_PREFIX}..."`);
  }
  const encoded = trimmed.slice(ROOM_INVITE_PREFIX.length);
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(encoded, "base64url").toString("utf8"));
  } catch {
    throw new Error("Invalid Hallway room invite code (malformed payload).");
  }
  if (!parsed || typeof parsed !== "object") {
    throw new Error("Invalid Hallway room invite code.");
  }
  const obj = parsed as Partial<RoomInvitePayload>;
  if (obj.v !== 1 || typeof obj.secret !== "string" || Buffer.from(obj.secret, "base64url").length < 16) {
    throw new Error("Unsupported or corrupted Hallway room invite code.");
  }
  const payload: RoomInvitePayload = {
    v: 1,
    name: typeof obj.name === "string" && obj.name.trim() ? obj.name.trim() : "hallway-room",
    secret: obj.secret,
    ...(Array.isArray(obj.signaling)
      ? { signaling: obj.signaling.filter((u): u is string => typeof u === "string" && u.length > 0) }
      : {}),
    ...(Array.isArray(obj.iceServers)
      ? { iceServers: obj.iceServers.filter((u): u is string => typeof u === "string" && u.length > 0) }
      : {}),
  };
  return { payload, keys: deriveRoomKeys(payload.secret) };
}

export function deriveRoomKeys(secretBase64Url: string): DerivedRoomKeys {
  const secretBuf = Buffer.from(secretBase64Url, "base64url");
  const roomId = createHash("sha256")
    .update("hallway-p2p-room-id-v1:")
    .update(secretBuf)
    .digest("hex");
  const derived = hkdfSync(
    "sha256",
    secretBuf,
    Buffer.from("hallway-p2p-v1", "utf8"),
    Buffer.from("signaling-aes-256-gcm", "utf8"),
    32,
  );
  return {
    roomId,
    signalingKey: Buffer.from(derived),
  };
}

export function encryptEnvelope(key: Buffer, payload: unknown): string {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const plaintext = Buffer.from(JSON.stringify(payload), "utf8");
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const tag = cipher.getAuthTag();
  return Buffer.concat([iv, tag, ciphertext]).toString("base64url");
}

export function decryptEnvelope<T = unknown>(key: Buffer, encoded: string): T | null {
  try {
    const raw = Buffer.from(encoded, "base64url");
    if (raw.length < 28) return null;
    const iv = raw.subarray(0, 12);
    const tag = raw.subarray(12, 28);
    const ciphertext = raw.subarray(28);
    const decipher = createDecipheriv("aes-256-gcm", key, iv);
    decipher.setAuthTag(tag);
    const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
    return JSON.parse(plaintext.toString("utf8")) as T;
  } catch {
    return null;
  }
}
