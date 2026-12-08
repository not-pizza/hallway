import { createHash, randomBytes } from "node:crypto";
import { createSocket, type Socket as UdpSocket } from "node:dgram";
import { decryptEnvelope, encryptEnvelope } from "./crypto.js";

export type SignalMessage =
  | {
      type: "hello";
      fromPeerId: string;
      handle: string;
      publicKey: string;
      ts: number;
    }
  | {
      type: "offer";
      fromPeerId: string;
      toPeerId: string;
      handle: string;
      publicKey: string;
      sdp: string;
      ts: number;
    }
  | {
      type: "answer";
      fromPeerId: string;
      toPeerId: string;
      handle: string;
      publicKey: string;
      sdp: string;
      ts: number;
    }
  | {
      type: "ice";
      fromPeerId: string;
      toPeerId: string;
      candidate: string;
      sdpMid?: string | null;
      sdpMLineIndex?: number | null;
      ts: number;
    };

export interface SignalingTransport {
  readonly name: string;
  start(onMessage: (msg: SignalMessage) => void): Promise<void>;
  send(msg: SignalMessage): void;
  close(): Promise<void>;
}

export const DEFAULT_MQTT_WS_BROKERS = [
  "wss://broker.emqx.io:8084/mqtt",
  "wss://broker.hivemq.com:8884/mqtt",
];

const LAN_MULTICAST_ADDR = "239.255.77.88";
const LAN_MULTICAST_PORT = 41234;

// --- Minimal MQTT 3.1.1 framing over WebSocket (zero external deps) ---

function mqttEncodeString(str: string): Buffer {
  const buf = Buffer.from(str, "utf8");
  const len = Buffer.allocUnsafe(2);
  len.writeUInt16BE(buf.length, 0);
  return Buffer.concat([len, buf]);
}

function mqttEncodeRemainingLength(len: number): Buffer {
  const out: number[] = [];
  let x = len;
  do {
    let encodedByte = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) encodedByte |= 0x80;
    out.push(encodedByte);
  } while (x > 0);
  return Buffer.from(out);
}

function mqttPacket(headerByte: number, body: Buffer): Buffer {
  return Buffer.concat([Buffer.from([headerByte]), mqttEncodeRemainingLength(body.length), body]);
}

function mqttConnectPacket(clientId: string, keepAliveSec = 60): Buffer {
  const protocolName = mqttEncodeString("MQTT");
  const header = Buffer.from([
    0x04, // MQTT 3.1.1
    0x02, // CleanSession
    (keepAliveSec >> 8) & 0xff,
    keepAliveSec & 0xff,
  ]);
  return mqttPacket(0x10, Buffer.concat([protocolName, header, mqttEncodeString(clientId)]));
}

function mqttSubscribePacket(packetId: number, topic: string): Buffer {
  const idBuf = Buffer.allocUnsafe(2);
  idBuf.writeUInt16BE(packetId, 0);
  return mqttPacket(0x82, Buffer.concat([idBuf, mqttEncodeString(topic), Buffer.from([0x00])]));
}

function mqttPublishPacket(topic: string, payload: Buffer): Buffer {
  return mqttPacket(0x30, Buffer.concat([mqttEncodeString(topic), payload]));
}

function mqttPingReqPacket(): Buffer {
  return Buffer.from([0xc0, 0x00]);
}

interface ParsedMqttPacket {
  type: number;
  flags: number;
  body: Buffer;
  consumed: number;
}

function mqttTryParsePacket(buf: Buffer): ParsedMqttPacket | null {
  if (buf.length < 2) return null;
  const firstByte = buf[0]!;
  let multiplier = 1;
  let value = 0;
  let offset = 1;
  let byte = 0;
  do {
    if (offset >= buf.length) return null;
    byte = buf[offset++]!;
    value += (byte & 0x7f) * multiplier;
    multiplier *= 128;
    if (multiplier > 128 * 128 * 128 * 128) return null;
  } while ((byte & 0x80) !== 0);

  if (buf.length < offset + value) return null;
  return {
    type: firstByte >> 4,
    flags: firstByte & 0x0f,
    body: buf.subarray(offset, offset + value),
    consumed: offset + value,
  };
}

/**
 * Encrypted MQTT-over-WebSocket signaling using public brokers (zero admin setup).
 * Brokers only see the opaque roomId topic and AES-256-GCM ciphertext blobs.
 */
export class MqttWsSignaling implements SignalingTransport {
  readonly name: string;
  private readonly url: string;
  private readonly topic: string;
  private readonly key: Buffer;
  private readonly onLog?: (msg: string) => void;
  private ws: WebSocket | null = null;
  private connected = false;
  private closed = false;
  private backoffMs = 1000;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private pendingOutbox: string[] = [];
  private onMessage: ((msg: SignalMessage) => void) | null = null;

  constructor(opts: {
    url: string;
    roomId: string;
    signalingKey: Buffer;
    onLog?: (msg: string) => void;
  }) {
    this.url = opts.url;
    this.name = `mqtt:${opts.url}`;
    this.topic = `hallway/v1/${opts.roomId}`;
    this.key = opts.signalingKey;
    this.onLog = opts.onLog;
  }

  async start(onMessage: (msg: SignalMessage) => void): Promise<void> {
    this.onMessage = onMessage;
    this.closed = false;
    this.connect();
  }

  private connect(): void {
    if (this.closed) return;
    let ws: WebSocket;
    try {
      ws = new WebSocket(this.url, "mqtt");
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.ws = ws;
    ws.binaryType = "arraybuffer";
    let rxBuf = Buffer.alloc(0);

    ws.addEventListener("open", () => {
      if (this.closed || this.ws !== ws) return;
      const clientId = `hlw_${randomBytes(6).toString("hex")}`;
      ws.send(mqttConnectPacket(clientId, 60));
    });

    ws.addEventListener("message", (evt) => {
      if (this.closed || this.ws !== ws) return;
      const chunk =
        evt.data instanceof ArrayBuffer
          ? Buffer.from(evt.data)
          : Buffer.isBuffer(evt.data)
            ? evt.data
            : Buffer.from(String(evt.data));
      rxBuf = Buffer.concat([rxBuf, chunk]);

      while (true) {
        const pkt = mqttTryParsePacket(rxBuf);
        if (!pkt) break;
        rxBuf = rxBuf.subarray(pkt.consumed);

        // CONNACK (type 2)
        if (pkt.type === 2 && pkt.body.length >= 2 && pkt.body[1] === 0) {
          this.connected = true;
          this.backoffMs = 1000;
          ws.send(mqttSubscribePacket(1, this.topic));
          this.onLog?.(`[signaling] connected ${this.url}`);
          if (this.pingTimer) clearInterval(this.pingTimer);
          this.pingTimer = setInterval(() => {
            if (this.connected && this.ws?.readyState === WebSocket.OPEN) {
              this.ws.send(mqttPingReqPacket());
            }
          }, 25_000);
          this.pingTimer.unref();

          // Flush queued encrypted signaling envelopes
          for (const encoded of this.pendingOutbox.splice(0)) {
            ws.send(mqttPublishPacket(this.topic, Buffer.from(encoded, "utf8")));
          }
          continue;
        }

        // PUBLISH (type 3)
        if (pkt.type === 3 && pkt.body.length >= 2) {
          const topicLen = pkt.body.readUInt16BE(0);
          let pos = 2 + topicLen;
          const qos = (pkt.flags >> 1) & 0x03;
          if (qos > 0) pos += 2;
          if (pos <= pkt.body.length) {
            const payloadStr = pkt.body.subarray(pos).toString("utf8");
            const decrypted = decryptEnvelope<SignalMessage>(this.key, payloadStr);
            if (decrypted && typeof decrypted === "object" && typeof decrypted.type === "string") {
              this.onMessage?.(decrypted);
            }
          }
        }
      }
    });

    const handleDown = () => {
      if (this.ws !== ws) return;
      this.connected = false;
      this.ws = null;
      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      if (!this.closed) {
        this.scheduleReconnect();
      }
    };

    ws.addEventListener("close", handleDown);
    ws.addEventListener("error", handleDown);
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer) return;
    const wait = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 30_000);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, wait);
    this.reconnectTimer.unref();
  }

  send(msg: SignalMessage): void {
    if (this.closed) return;
    const encoded = encryptEnvelope(this.key, msg);
    if (this.connected && this.ws?.readyState === WebSocket.OPEN) {
      try {
        this.ws.send(mqttPublishPacket(this.topic, Buffer.from(encoded, "utf8")));
        return;
      } catch {
        // fall through to queue
      }
    }
    this.pendingOutbox.push(encoded);
    if (this.pendingOutbox.length > 32) {
      this.pendingOutbox.shift();
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    this.connected = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }
}

/**
 * Simple encrypted JSON WebSocket signaling for custom ws:// or wss:// endpoints.
 */
export class CustomWsSignaling implements SignalingTransport {
  readonly name: string;
  private readonly url: string;
  private readonly roomId: string;
  private readonly key: Buffer;
  private ws: WebSocket | null = null;
  private connected = false;
  private closed = false;
  private backoffMs = 500;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pendingOutbox: string[] = [];
  private onMessage: ((msg: SignalMessage) => void) | null = null;

  constructor(opts: { url: string; roomId: string; signalingKey: Buffer }) {
    this.url = opts.url;
    this.name = `ws:${opts.url}`;
    this.roomId = opts.roomId;
    this.key = opts.signalingKey;
  }

  async start(onMessage: (msg: SignalMessage) => void): Promise<void> {
    this.onMessage = onMessage;
    this.closed = false;
    this.connect();
  }

  private connect(): void {
    if (this.closed) return;
    let ws: WebSocket;
    try {
      ws = new WebSocket(this.url);
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.ws = ws;

    ws.addEventListener("open", () => {
      if (this.closed || this.ws !== ws) return;
      this.connected = true;
      this.backoffMs = 500;
      ws.send(JSON.stringify({ type: "join", roomId: this.roomId }));
      for (const data of this.pendingOutbox.splice(0)) {
        ws.send(JSON.stringify({ type: "signal", roomId: this.roomId, data }));
      }
    });

    ws.addEventListener("message", (evt) => {
      if (this.closed || this.ws !== ws) return;
      try {
        const frame = JSON.parse(String(evt.data)) as {
          type?: string;
          roomId?: string;
          data?: string;
        };
        if (frame.type === "signal" && frame.roomId === this.roomId && typeof frame.data === "string") {
          const decrypted = decryptEnvelope<SignalMessage>(this.key, frame.data);
          if (decrypted && typeof decrypted === "object" && typeof decrypted.type === "string") {
            this.onMessage?.(decrypted);
          }
        }
      } catch {
        // ignore malformed frames
      }
    });

    const handleDown = () => {
      if (this.ws !== ws) return;
      this.connected = false;
      this.ws = null;
      if (!this.closed) this.scheduleReconnect();
    };
    ws.addEventListener("close", handleDown);
    ws.addEventListener("error", handleDown);
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer) return;
    const wait = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 15_000);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, wait);
    this.reconnectTimer.unref();
  }

  send(msg: SignalMessage): void {
    if (this.closed) return;
    const data = encryptEnvelope(this.key, msg);
    if (this.connected && this.ws?.readyState === WebSocket.OPEN) {
      try {
        this.ws.send(JSON.stringify({ type: "signal", roomId: this.roomId, data }));
        return;
      } catch {
        // fallback to queue
      }
    }
    this.pendingOutbox.push(data);
    if (this.pendingOutbox.length > 32) this.pendingOutbox.shift();
  }

  async close(): Promise<void> {
    this.closed = true;
    this.connected = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }
}

/**
 * Local LAN UDP multicast signaling (239.255.77.88:41234).
 * Discovers teammates on the same Wi-Fi/office LAN in <5ms with zero internet.
 */
export class LanMulticastSignaling implements SignalingTransport {
  readonly name = "lan-multicast";
  private readonly roomId: string;
  private readonly key: Buffer;
  private readonly port: number;
  private socket: UdpSocket | null = null;
  private ready = false;

  constructor(opts: { roomId: string; signalingKey: Buffer; port?: number }) {
    this.roomId = opts.roomId;
    this.key = opts.signalingKey;
    this.port = opts.port ?? LAN_MULTICAST_PORT;
  }

  async start(onMessage: (msg: SignalMessage) => void): Promise<void> {
    try {
      const sock = createSocket({ type: "udp4", reuseAddr: true });
      this.socket = sock;
      sock.on("error", () => {
        // LAN multicast is best-effort; never crash the daemon if unavailable
      });
      sock.on("message", (buf) => {
        try {
          const parsed = JSON.parse(buf.toString("utf8")) as { r?: string; d?: string };
          if (parsed.r !== this.roomId || typeof parsed.d !== "string") return;
          const decrypted = decryptEnvelope<SignalMessage>(this.key, parsed.d);
          if (decrypted && typeof decrypted === "object" && typeof decrypted.type === "string") {
            onMessage(decrypted);
          }
        } catch {
          // ignore non-hallway UDP datagrams
        }
      });

      await new Promise<void>((resolve) => {
        sock.once("error", () => resolve());
        sock.bind(this.port, () => {
          try {
            sock.addMembership(LAN_MULTICAST_ADDR);
            sock.setMulticastTTL(1);
            sock.setMulticastLoopback(true);
            this.ready = true;
          } catch {
            this.ready = false;
          }
          resolve();
        });
      });
      sock.unref();
    } catch {
      this.ready = false;
    }
  }

  send(msg: SignalMessage): void {
    if (!this.ready || !this.socket) return;
    try {
      const payload = Buffer.from(
        JSON.stringify({ r: this.roomId, d: encryptEnvelope(this.key, msg) }),
        "utf8",
      );
      if (payload.length <= 60_000) {
        this.socket.send(payload, this.port, LAN_MULTICAST_ADDR);
      }
    } catch {
      // ignore UDP send errors
    }
  }

  async close(): Promise<void> {
    this.ready = false;
    if (this.socket) {
      const sock = this.socket;
      this.socket = null;
      await new Promise<void>((resolve) => {
        try {
          sock.close(() => resolve());
        } catch {
          resolve();
        }
      });
    }
  }
}

/**
 * In-memory signaling hub for deterministic, offline P2P integration tests.
 */
export class InMemorySignalingHub {
  private readonly rooms = new Map<string, Set<(encoded: string) => void>>();

  createTransport(roomId: string, signalingKey: Buffer): SignalingTransport {
    const rooms = this.rooms;
    let handler: ((encoded: string) => void) | null = null;
    return {
      name: "in-memory",
      async start(onMessage) {
        let listeners = rooms.get(roomId);
        if (!listeners) {
          listeners = new Set();
          rooms.set(roomId, listeners);
        }
        handler = (encoded: string) => {
          const decrypted = decryptEnvelope<SignalMessage>(signalingKey, encoded);
          if (decrypted) onMessage(decrypted);
        };
        listeners.add(handler);
      },
      send(msg) {
        const encoded = encryptEnvelope(signalingKey, msg);
        const listeners = rooms.get(roomId);
        if (!listeners) return;
        for (const fn of listeners) {
          if (fn !== handler) {
            queueMicrotask(() => fn(encoded));
          }
        }
      },
      async close() {
        if (handler) {
          rooms.get(roomId)?.delete(handler);
          handler = null;
        }
      },
    };
  }
}

/**
 * Combines multiple signaling transports (e.g., LAN multicast + multiple MQTT-WS brokers)
 * with deduplication so peers connect via whichever path succeeds first.
 */
export class CompositeSignaling implements SignalingTransport {
  readonly name = "composite";
  private readonly transports: SignalingTransport[];
  private readonly seen = new Map<string, number>();

  constructor(transports: SignalingTransport[]) {
    this.transports = transports;
  }

  async start(onMessage: (msg: SignalMessage) => void): Promise<void> {
    const dedupHandler = (msg: SignalMessage) => {
      const key = createHash("sha256").update(JSON.stringify(msg)).digest("hex");
      const now = Date.now();
      const prev = this.seen.get(key);
      if (prev && now - prev < 15_000) return;
      this.seen.set(key, now);
      if (this.seen.size > 500) {
        for (const [k, ts] of this.seen) {
          if (now - ts > 15_000) this.seen.delete(k);
        }
      }
      onMessage(msg);
    };

    await Promise.allSettled(this.transports.map((t) => t.start(dedupHandler)));
  }

  send(msg: SignalMessage): void {
    for (const t of this.transports) {
      t.send(msg);
    }
  }

  async close(): Promise<void> {
    await Promise.allSettled(this.transports.map((t) => t.close()));
  }
}

export function buildDefaultSignaling(opts: {
  roomId: string;
  signalingKey: Buffer;
  signalingUrls?: string[];
  enableLan?: boolean;
  onLog?: (msg: string) => void;
}): SignalingTransport {
  const transports: SignalingTransport[] = [];
  if (opts.enableLan !== false) {
    transports.push(
      new LanMulticastSignaling({ roomId: opts.roomId, signalingKey: opts.signalingKey }),
    );
  }
  const urls =
    opts.signalingUrls && opts.signalingUrls.length > 0
      ? opts.signalingUrls
      : DEFAULT_MQTT_WS_BROKERS;

  for (const url of urls) {
    if (url.includes("/mqtt") || url.startsWith("mqtt")) {
      transports.push(
        new MqttWsSignaling({
          url: url.replace(/^mqtt\+/, ""),
          roomId: opts.roomId,
          signalingKey: opts.signalingKey,
          onLog: opts.onLog,
        }),
      );
    } else {
      transports.push(
        new CustomWsSignaling({
          url,
          roomId: opts.roomId,
          signalingKey: opts.signalingKey,
        }),
      );
    }
  }
  return new CompositeSignaling(transports);
}
