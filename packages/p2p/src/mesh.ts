import { RTCPeerConnection, type RTCDataChannel } from "werift";
import type { Endpoint, EndpointPresence, EndpointStatus } from "@hallway/protocol";
import {
  derivePeerId,
  signObject,
  verifyObject,
  type PeerIdentity,
} from "./crypto.js";
import type { SignalMessage, SignalingTransport } from "./signaling.js";

export const DEFAULT_ICE_SERVERS = [
  "stun:stun.cloudflare.com:3478",
  "stun:stun.l.google.com:19302",
];

export type WirePayload =
  | {
      type: "endpoints.sync";
      endpoints: Endpoint[];
    }
  | {
      type: "message.deliver";
      messageId: string;
      conversationId: string;
      fromUser: string;
      fromEndpoint: string;
      toUser: string;
      toEndpoint: string;
      body: string;
      replyTo: string | null;
      createdAt: number;
    }
  | {
      type: "message.receipt";
      messageId: string;
      conversationId: string;
      state?: "queued" | "delivered" | "acked" | "pending-approval" | "rejected";
      turnCount?: number;
      turnBudget?: number;
      convState?: "open" | "budget-exhausted" | "closed";
      targetPresence?: EndpointPresence;
      targetStatus?: EndpointStatus;
      error?: { status: number; code: string; message: string };
    }
  | {
      type: "conversation.extend";
      conversationId: string;
      extraTurns: number;
      newBudget: number;
    };

export interface SignedWireEnvelope {
  fromPeerId: string;
  handle: string;
  publicKey: string;
  payload: WirePayload;
  signature: string;
}

export interface ConnectedPeer {
  peerId: string;
  handle: string;
  publicKey: string;
  connectedAt: number;
}

interface PeerSlot {
  peerId: string;
  handle: string;
  publicKey: string;
  pc: RTCPeerConnection;
  dc: RTCDataChannel | null;
  connected: boolean;
  connectedAt: number;
  remoteDescriptionSet: boolean;
  pendingIce: Array<{ candidate: string; sdpMid?: string | null; sdpMLineIndex?: number | null }>;
  createdAt: number;
}

export interface WebRtcMeshOptions {
  identity: PeerIdentity;
  signaling: SignalingTransport;
  iceServers?: string[];
  helloIntervalMs?: number;
  onPeerConnected?: (peer: ConnectedPeer) => void;
  onPeerDisconnected?: (peer: ConnectedPeer) => void;
  onMessage?: (peer: ConnectedPeer, payload: WirePayload) => void;
  onLog?: (msg: string) => void;
}

export class WebRtcMesh {
  readonly identity: PeerIdentity;
  private readonly signaling: SignalingTransport;
  private readonly iceServers: Array<{ urls: string }>;
  private readonly helloIntervalMs: number;
  private readonly opts: WebRtcMeshOptions;
  private readonly peers = new Map<string, PeerSlot>();
  private helloTimer: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  constructor(opts: WebRtcMeshOptions) {
    this.identity = opts.identity;
    this.signaling = opts.signaling;
    const urls = opts.iceServers !== undefined ? opts.iceServers : DEFAULT_ICE_SERVERS;
    this.iceServers = urls.map((u) => ({ urls: u }));
    this.helloIntervalMs = opts.helloIntervalMs ?? 15_000;
    this.opts = opts;
  }

  async start(): Promise<void> {
    this.closed = false;
    await this.signaling.start((msg) => {
      void this.handleSignal(msg);
    });
    this.broadcastHello();
    this.helloTimer = setInterval(() => {
      if (!this.closed) {
        this.broadcastHello();
      }
    }, this.helloIntervalMs);
    this.helloTimer.unref();
  }

  broadcastHello(): void {
    this.signaling.send({
      type: "hello",
      fromPeerId: this.identity.peerId,
      handle: this.identity.handle,
      publicKey: this.identity.publicKey,
      ts: Date.now(),
    });
  }

  listConnectedPeers(): ConnectedPeer[] {
    const out: ConnectedPeer[] = [];
    for (const slot of this.peers.values()) {
      if (slot.connected) {
        out.push({
          peerId: slot.peerId,
          handle: slot.handle,
          publicKey: slot.publicKey,
          connectedAt: slot.connectedAt,
        });
      }
    }
    return out;
  }

  findPeersByHandle(handle: string): ConnectedPeer[] {
    return this.listConnectedPeers().filter((p) => p.handle === handle);
  }

  sendToPeer(peerId: string, payload: WirePayload): boolean {
    const slot = this.peers.get(peerId);
    if (!slot || !slot.connected || !slot.dc || slot.dc.readyState !== "open") {
      return false;
    }
    const envelope: SignedWireEnvelope = {
      fromPeerId: this.identity.peerId,
      handle: this.identity.handle,
      publicKey: this.identity.publicKey,
      payload,
      signature: signObject(
        { fromPeerId: this.identity.peerId, handle: this.identity.handle, payload },
        this.identity.privateKey,
      ),
    };
    try {
      slot.dc.send(JSON.stringify(envelope));
      return true;
    } catch {
      return false;
    }
  }

  broadcast(payload: WirePayload): number {
    let sent = 0;
    for (const slot of this.peers.values()) {
      if (slot.connected && this.sendToPeer(slot.peerId, payload)) {
        sent++;
      }
    }
    return sent;
  }

  private createPeerSlot(peerId: string, handle: string, publicKey: string): PeerSlot {
    const existing = this.peers.get(peerId);
    if (existing) {
      this.cleanupSlot(existing, false);
    }

    const pc = new RTCPeerConnection({
      iceServers: this.iceServers,
    });

    const slot: PeerSlot = {
      peerId,
      handle,
      publicKey,
      pc,
      dc: null,
      connected: false,
      connectedAt: 0,
      remoteDescriptionSet: false,
      pendingIce: [],
      createdAt: Date.now(),
    };
    this.peers.set(peerId, slot);

    pc.onicecandidate = ({ candidate }) => {
      if (this.closed || !candidate || !candidate.candidate) return;
      this.signaling.send({
        type: "ice",
        fromPeerId: this.identity.peerId,
        toPeerId: peerId,
        candidate: candidate.candidate,
        sdpMid: candidate.sdpMid ?? null,
        sdpMLineIndex: candidate.sdpMLineIndex ?? null,
        ts: Date.now(),
      });
    };

    pc.connectionStateChange.subscribe((state) => {
      if (this.peers.get(peerId) !== slot) return;
      if (state === "failed" || state === "closed" || state === "disconnected") {
        this.cleanupSlot(slot, true);
      }
    });

    pc.ondatachannel = ({ channel }) => {
      if (this.peers.get(peerId) !== slot) return;
      this.attachDataChannel(slot, channel);
    };

    return slot;
  }

  private attachDataChannel(slot: PeerSlot, dc: RTCDataChannel): void {
    slot.dc = dc;
    const markOpen = () => {
      if (this.closed || this.peers.get(slot.peerId) !== slot || slot.connected) return;
      slot.connected = true;
      slot.connectedAt = Date.now();
      this.opts.onLog?.(`[p2p] DataChannel open with ${slot.handle} (${slot.peerId})`);
      this.opts.onPeerConnected?.({
        peerId: slot.peerId,
        handle: slot.handle,
        publicKey: slot.publicKey,
        connectedAt: slot.connectedAt,
      });
    };

    if (dc.readyState === "open") {
      markOpen();
    }

    dc.stateChanged.subscribe((state) => {
      if (this.peers.get(slot.peerId) !== slot) return;
      if (state === "open") {
        markOpen();
      } else if (state === "closed" || state === "closing") {
        this.cleanupSlot(slot, true);
      }
    });

    dc.onMessage.subscribe((raw) => {
      if (this.closed || this.peers.get(slot.peerId) !== slot) return;
      try {
        const env = JSON.parse(String(raw)) as SignedWireEnvelope;
        if (!env || typeof env !== "object" || !env.payload || !env.signature) return;
        if (env.fromPeerId !== slot.peerId || env.publicKey !== slot.publicKey) return;
        const ok = verifyObject(
          { fromPeerId: env.fromPeerId, handle: env.handle, payload: env.payload },
          env.signature,
          slot.publicKey,
        );
        if (!ok) {
          this.opts.onLog?.(`[p2p] rejected invalid Ed25519 signature from ${slot.peerId}`);
          return;
        }
        slot.handle = env.handle;
        this.opts.onMessage?.(
          {
            peerId: slot.peerId,
            handle: slot.handle,
            publicKey: slot.publicKey,
            connectedAt: slot.connectedAt,
          },
          env.payload,
        );
      } catch {
        // ignore malformed wire frames
      }
    });
  }

  private cleanupSlot(slot: PeerSlot, emitDisconnect: boolean): void {
    const wasConnected = slot.connected;
    slot.connected = false;
    if (this.peers.get(slot.peerId) === slot) {
      this.peers.delete(slot.peerId);
    }
    try {
      slot.dc?.close();
    } catch {
      // ignore
    }
    try {
      void slot.pc.close().catch(() => {});
    } catch {
      // ignore
    }
    if (emitDisconnect && wasConnected) {
      this.opts.onLog?.(`[p2p] disconnected ${slot.handle} (${slot.peerId})`);
      this.opts.onPeerDisconnected?.({
        peerId: slot.peerId,
        handle: slot.handle,
        publicKey: slot.publicKey,
        connectedAt: slot.connectedAt,
      });
    }
  }

  private async flushPendingIce(slot: PeerSlot): Promise<void> {
    for (const item of slot.pendingIce.splice(0)) {
      try {
        await slot.pc.addIceCandidate({
          candidate: item.candidate,
          sdpMid: item.sdpMid ?? undefined,
          sdpMLineIndex: item.sdpMLineIndex ?? undefined,
        });
      } catch {
        // ignore stale ICE candidates
      }
    }
  }

  private async handleSignal(msg: SignalMessage): Promise<void> {
    if (this.closed) return;
    if (msg.fromPeerId === this.identity.peerId) return;

    if (msg.type === "hello") {
      if (derivePeerId(msg.publicKey) !== msg.fromPeerId) return;
      const existing = this.peers.get(msg.fromPeerId);
      if (existing) {
        if (existing.connected) return;
        // Allow retry if a previous handshake stalled > 15s
        if (Date.now() - existing.createdAt < 15_000) return;
      }

      // Deterministic glare-free tie-break: lexicographically smaller peerId initiates offer
      if (this.identity.peerId < msg.fromPeerId) {
        const slot = this.createPeerSlot(msg.fromPeerId, msg.handle, msg.publicKey);
        const dc = slot.pc.createDataChannel("hallway", { ordered: true });
        this.attachDataChannel(slot, dc);
        try {
          const offer = await slot.pc.createOffer();
          await slot.pc.setLocalDescription(offer);
          const sdp = slot.pc.localDescription?.sdp ?? offer.sdp;
          if (!sdp) return;
          this.signaling.send({
            type: "offer",
            fromPeerId: this.identity.peerId,
            toPeerId: msg.fromPeerId,
            handle: this.identity.handle,
            publicKey: this.identity.publicKey,
            sdp,
            ts: Date.now(),
          });
        } catch (err) {
          this.opts.onLog?.(`[p2p] offer failed for ${msg.fromPeerId}: ${err instanceof Error ? err.message : String(err)}`);
          this.cleanupSlot(slot, false);
        }
      } else {
        // Prompt the smaller peerId to initiate an offer to us
        this.broadcastHello();
      }
      return;
    }

    if (msg.type === "offer") {
      if (msg.toPeerId !== this.identity.peerId) return;
      if (derivePeerId(msg.publicKey) !== msg.fromPeerId) return;
      const existing = this.peers.get(msg.fromPeerId);
      if (existing) {
        if (existing.connected) return;
        // Do not tear down an in-progress handshake when a duplicate offer arrives
        // over a second signaling transport (e.g. LAN multicast + MQTT-WS)
        if (Date.now() - existing.createdAt < 10_000) return;
      }

      const slot = this.createPeerSlot(msg.fromPeerId, msg.handle, msg.publicKey);
      try {
        await slot.pc.setRemoteDescription({ type: "offer", sdp: msg.sdp });
        slot.remoteDescriptionSet = true;
        await this.flushPendingIce(slot);
        const answer = await slot.pc.createAnswer();
        await slot.pc.setLocalDescription(answer);
        const sdp = slot.pc.localDescription?.sdp ?? answer.sdp;
        if (!sdp) return;
        this.signaling.send({
          type: "answer",
          fromPeerId: this.identity.peerId,
          toPeerId: msg.fromPeerId,
          handle: this.identity.handle,
          publicKey: this.identity.publicKey,
          sdp,
          ts: Date.now(),
        });
      } catch (err) {
        this.opts.onLog?.(`[p2p] answer failed for ${msg.fromPeerId}: ${err instanceof Error ? err.message : String(err)}`);
        this.cleanupSlot(slot, false);
      }
      return;
    }

    if (msg.type === "answer") {
      if (msg.toPeerId !== this.identity.peerId) return;
      if (derivePeerId(msg.publicKey) !== msg.fromPeerId) return;
      const slot = this.peers.get(msg.fromPeerId);
      if (!slot || slot.remoteDescriptionSet) return;
      try {
        await slot.pc.setRemoteDescription({ type: "answer", sdp: msg.sdp });
        slot.remoteDescriptionSet = true;
        await this.flushPendingIce(slot);
      } catch (err) {
        this.opts.onLog?.(`[p2p] setRemoteDescription(answer) failed: ${err instanceof Error ? err.message : String(err)}`);
        this.cleanupSlot(slot, false);
      }
      return;
    }

    if (msg.type === "ice") {
      if (msg.toPeerId !== this.identity.peerId) return;
      const slot = this.peers.get(msg.fromPeerId);
      if (!slot) return;
      if (!slot.remoteDescriptionSet) {
        slot.pendingIce.push({
          candidate: msg.candidate,
          sdpMid: msg.sdpMid,
          sdpMLineIndex: msg.sdpMLineIndex,
        });
        return;
      }
      try {
        await slot.pc.addIceCandidate({
          candidate: msg.candidate,
          sdpMid: msg.sdpMid ?? undefined,
          sdpMLineIndex: msg.sdpMLineIndex ?? undefined,
        });
      } catch {
        // ignore stale ICE candidates
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.helloTimer) {
      clearInterval(this.helloTimer);
      this.helloTimer = null;
    }
    for (const slot of Array.from(this.peers.values())) {
      this.cleanupSlot(slot, false);
    }
    await this.signaling.close();
  }
}
