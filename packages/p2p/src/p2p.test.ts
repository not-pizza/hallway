import { describe, it, afterEach } from "node:test";
import assert from "node:assert/strict";
import { HallwayClient } from "@hallway/protocol";
import {
  createRoomInvite,
  decryptEnvelope,
  deriveRoomKeys,
  encryptEnvelope,
  generateIdentity,
  parseRoomInvite,
  signObject,
  verifyObject,
} from "./crypto.js";
import { InMemorySignalingHub } from "./signaling.js";
import { startP2pNode, type RunningP2pNode } from "./node.js";

const openNodes: RunningP2pNode[] = [];

afterEach(async () => {
  while (openNodes.length > 0) {
    const n = openNodes.pop()!;
    await n.close();
  }
});

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  timeoutMs = 5000,
  label = "condition",
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, 40));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

describe("@hallway/p2p crypto & room invites", () => {
  it("signs/verifies Ed25519 payloads and encrypts room signaling envelopes", () => {
    const id = generateIdentity("Sam.Hall");
    assert.equal(id.handle, "sam.hall");
    assert.equal(id.peerId.length, 16);

    const payload = { b: 2, a: "hello", nested: { z: 1, y: 2 } };
    const sig = signObject(payload, id.privateKey);
    assert.equal(verifyObject({ a: "hello", nested: { y: 2, z: 1 }, b: 2 }, sig, id.publicKey), true);
    assert.equal(verifyObject({ ...payload, b: 3 }, sig, id.publicKey), false);

    const { payload: invitePayload, inviteCode, keys } = createRoomInvite({ name: "core-team" });
    assert.match(inviteCode, /^hlw_room_/);
    const parsed = parseRoomInvite(inviteCode);
    assert.equal(parsed.payload.name, "core-team");
    assert.equal(parsed.keys.roomId, keys.roomId);

    const enc = encryptEnvelope(keys.signalingKey, { type: "hello", handle: "sam" });
    const dec = decryptEnvelope<{ type: string; handle: string }>(keys.signalingKey, enc);
    assert.deepEqual(dec, { type: "hello", handle: "sam" });

    // Wrong room key cannot decrypt
    const other = deriveRoomKeys(createRoomInvite({ name: "other" }).payload.secret);
    assert.equal(decryptEnvelope(other.signalingKey, enc), null);
    assert.ok(invitePayload.secret.length > 20);
  });
});

describe("@hallway/p2p WebRTC mesh & local Hallway daemon", () => {
  it("connects peers over real WebRTC DataChannels for discovery, Q&A, approvals, and offline outbox flush", async () => {
    const hub = new InMemorySignalingHub();
    const { payload: room, keys } = createRoomInvite({ name: "test-team" });

    const aliceId = generateIdentity("alice");
    const bobId = generateIdentity("bob");
    const chrisId = generateIdentity("chris");

    const makeNode = async (identity: ReturnType<typeof generateIdentity>) => {
      const node = await startP2pNode({
        identity,
        roomName: room.name,
        roomSecret: room.secret,
        dbPath: ":memory:",
        port: 0,
        localToken: `tok_${identity.handle}`,
        signaling: hub.createTransport(keys.roomId, keys.signalingKey),
        iceServers: [],
        helloIntervalMs: 300,
      });
      openNodes.push(node);
      return node;
    };

    const aliceNode = await makeNode(aliceId);
    const bobNode = await makeNode(bobId);
    const chrisNode = await makeNode(chrisId);

    // Wait for WebRTC DataChannels to establish between Alice<->Bob and Chris<->Bob
    await waitUntil(
      () =>
        aliceNode.mesh.findPeersByHandle("bob").length === 1 &&
        bobNode.mesh.findPeersByHandle("alice").length === 1 &&
        chrisNode.mesh.findPeersByHandle("bob").length === 1,
      5000,
      "WebRTC peer mesh connection",
    );

    const alice = new HallwayClient({ baseUrl: aliceNode.url, token: aliceNode.token });
    const bob = new HallwayClient({ baseUrl: bobNode.url, token: bobNode.token });
    const chris = new HallwayClient({ baseUrl: chrisNode.url, token: chrisNode.token });

    // Verify whoami & p2pStatus
    const aliceWho = await alice.whoami();
    assert.equal(aliceWho.handle, "alice");
    assert.equal(aliceWho.authMethod, "p2p");
    const aliceP2p = await alice.p2pStatus();
    assert.equal(aliceP2p?.roomName, "test-team");
    assert.ok((aliceP2p?.connectedPeers.length ?? 0) >= 1);

    // Bob advertises an endpoint allowing only alice
    await bob.advertiseEndpoint({
      slug: "payments",
      title: "Payments service",
      allowlist: ["alice"],
      mode: "ask-only",
    });

    // Alice discovers bob/payments over WebRTC endpoints.sync
    await waitUntil(async () => {
      const eps = await alice.listEndpoints();
      return eps.some((e) => e.id === "bob/payments" && e.presence === "online");
    }, 3000, "alice discovering bob/payments");

    // Alice asks bob/payments (using ad-hoc alice/_adhoc) and waits for Bob's reply
    const sent = await alice.sendMessage({
      toEndpoint: "bob/payments",
      body: "What port does stripe-mock run on?",
    });
    assert.equal(sent.requiresApproval, false);
    assert.equal(sent.targetPresence, "online");

    const waitPromise = alice.waitForReply(sent.conversation.id, {
      afterSeq: sent.message.seq,
      timeoutMs: 4000,
    });

    // Bob reads inbox and replies over WebRTC back to alice/_adhoc via reply grant
    const bobInbox = await bob.getInbox("bob/payments", { afterSeq: 0 });
    assert.equal(bobInbox.messages.length, 1);
    assert.equal(bobInbox.messages[0]!.fromUser, "alice");
    assert.match(bobInbox.messages[0]!.body, /stripe-mock/);

    await bob.replyMessage(bobInbox.messages[0]!.id, "Port 12111!");

    const waited = await waitPromise;
    assert.ok(waited.reply, "Expected Bob's WebRTC reply to wake Alice's waitForReply");
    assert.equal(waited.reply.fromUser, "bob");
    assert.equal(waited.reply.body, "Port 12111!");

    // Chris is NOT on Bob's allowlist -> pending approval enforced locally on Bob's node
    const chrisSent = await chris.sendMessage({
      toEndpoint: "bob/payments",
      body: "Quick question from Chris",
    });
    assert.equal(chrisSent.requiresApproval, true);
    assert.equal(chrisSent.targetPresence, "online");

    const bobApprovals = await bob.listApprovals("bob/payments");
    assert.equal(bobApprovals.length, 1);
    assert.equal(bobApprovals[0]!.fromUser, "chris");

    // Bob approves Chris + adds to allowlist -> appears in Bob's inbox
    await bob.approveMessage(bobApprovals[0]!.id, { addToAllowlist: true });
    const bobInboxAfter = await bob.getInbox("bob/payments", { afterSeq: bobInbox.cursor });
    assert.equal(bobInboxAfter.messages.length, 1);
    assert.equal(bobInboxAfter.messages[0]!.fromUser, "chris");

    assert.equal(sent.message.state, "delivered");
    await bob.ackMessage(sent.message.id);
    await waitUntil(async () => {
      const detail = await alice.getConversation(sent.conversation.id);
      return detail.messages[0]?.state === "acked";
    }, 2000, "acknowledgement reaching Alice");
    const second = await alice.sendMessage({
      toEndpoint: "bob/payments", body: "Second question", conversationId: sent.conversation.id,
    });
    await bob.replyMessage(sent.message.id, "More on the first");
    const correct = await bob.replyMessage(second.message.id, "Second answer");
    const match = await alice.waitForReply(sent.conversation.id, {
      afterSeq: second.message.seq, replyTo: second.message.id, timeoutMs: 1000,
    });
    assert.equal(match.reply?.id, correct.message.id);

    // Bob goes offline -> Alice sees bob/payments flip to machine-offline
    await bobNode.close();
    const idx = openNodes.indexOf(bobNode);
    if (idx !== -1) openNodes.splice(idx, 1);

    await waitUntil(async () => {
      const ep = await alice.getEndpoint("bob/payments");
      return ep.presence === "machine-offline";
    }, 3000, "bob/payments flipping to machine-offline");

    // Alice sends a message while Bob is offline -> queued in Alice's local outbox!
    const offlineSend = await alice.sendMessage({
      toEndpoint: "bob/payments",
      body: "Message sent while Bob's laptop was asleep",
    });
    assert.equal(offlineSend.targetPresence, "machine-offline");
    assert.equal((await alice.p2pStatus())?.pendingOutbox, 1);

    // Bob wakes back up -> re-advertises bob/payments -> WebRTC reconnects -> outbox auto-flushes!
    const bobReborn = await makeNode(bobId);
    const bob2 = new HallwayClient({ baseUrl: bobReborn.url, token: bobReborn.token });
    await bob2.advertiseEndpoint({
      slug: "payments",
      title: "Payments service",
      allowlist: ["alice"],
      mode: "ask-only",
    });

    await waitUntil(async () => {
      const inbox = await bob2.getInbox("bob/payments", { afterSeq: 0 });
      return inbox.messages.some((m) => m.body.includes("laptop was asleep"));
    }, 5000, "Alice's queued outbox flushing to Bob after reconnect");

    // Outbox is cleared once Bob's receipt arrives
    await waitUntil(
      async () => ((await alice.p2pStatus())?.pendingOutbox ?? -1) === 0,
      3000,
      "Alice's outbox clearing after receipt",
    );
  });
});
