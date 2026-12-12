import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createFakePluginHost, makeThreadResponse } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

// Run after bb plugin build. The relay and the two agents stay inside this process.
test("verified senders keep their own queues across conversations and retries", async (t) => {
  const inbox = [
    { seq: 1, fromUser: "marcus" },
    { seq: 2, fromUser: "sam" },
    { seq: 3, fromUser: "marcus" },
  ].map((m) => ({
    ...m, id: `msg_${m.seq}`, conversationId: `conv_${m.seq}`,
    fromEndpoint: `${m.fromUser}/cli`, toEndpoint: "sam/port",
    body: "Routing fixture", createdAt: Date.now(),
  }));
  // Reserve sequence 1 for a request that is still awaiting approval.
  for (const message of inbox) message.seq++;
  const accepted = [];
  const acked = new Set();
  let simulateDisconnect = true;
  const { bb, harness } = createFakePluginHost({
    pluginId: "hallway",
    sdk: { threads: {
      get: ({ threadId }) => makeThreadResponse({ id: threadId, parentThreadId: threadId === "parent" ? null : "parent" }),
      send: ({ threadId, input, mode }) => {
        assert.equal(mode, "queue-if-active");
        accepted.push({ threadId, input });
        if (simulateDisconnect && threadId === "marcus-child") {
          simulateDisconnect = false;
          throw new Error("Lost response after queue accepted message");
        }
      },
      queuedMessages: { list: ({ threadId }) => accepted.filter((r) => r.threadId === threadId).map((r) => ({ content: r.input })) },
      events: { list: () => [] },
    } },
  });
  t.after(() => harness.dispose());
  t.mock.method(globalThis, "fetch", async (url) => {
    const { pathname, searchParams } = new URL(url);
    if (pathname === "/v1/whoami") return Response.json({ handle: "sam" });
    if (pathname === "/v1/endpoints") return Response.json({ endpoint: { id: "sam/port", owner: "sam", allowlist: ["marcus"], mode: "collaborate" } });
    if (pathname.endsWith("/approve")) return Response.json({ message: {} });
    if (pathname.startsWith("/v1/inbox/")) return Response.json({
      messages: inbox.filter((m) => m.seq > Number(searchParams.get("after_seq")) && !acked.has(m.id)),
    });
    if (pathname.endsWith("/ack")) {
      acked.add(pathname.split("/").at(-2));
      return Response.json({});
    }
    throw new Error(`Unexpected relay request ${pathname}`);
  });
  await hallway(bb);
  for (const handle of ["sam", "marcus"]) {
    const configured = await harness.runCli(["route", "parent", handle, handle + "-child"]);
    assert.equal(configured.exitCode, 0, configured.stderr);
  }
  const share = await harness.runCli(["share", "parent", "--slug", "port", "--mode", "collaborate"]);
  assert.equal(share.exitCode, 0, share.stderr);
  const drain = () => harness.callRpc("approve_message", { messageId: "fixture" });
  async function awaitAck(id) {
    for (let i = 0; i < 100 && !acked.has(id); i++) await delay(5);
    assert.ok(acked.has(id), "expected ack " + id);
  }
  await drain();
  await awaitAck("msg_2");
  assert.deepEqual([...acked], ["msg_2"]);
  await drain();
  await awaitAck("msg_3");
  assert.deepEqual(accepted.map((r) => r.threadId), ["marcus-child", "sam-child", "marcus-child"]);
  assert.ok(acked.has("msg_1"));

  // A previously hidden request becomes eligible after a later one was acked.
  inbox.unshift({ ...inbox[0], id: "msg_approved_late", seq: 1 });
  await drain();
  await awaitAck("msg_approved_late");
  await drain();
  await delay(10);
  assert.equal(accepted.length, 4);
  assert.equal(accepted[3].threadId, "marcus-child");
});
