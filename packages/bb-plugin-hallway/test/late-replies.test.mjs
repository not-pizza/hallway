import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createFakePluginHost } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

test("a timed-out ad-hoc ask delivers a later reply to its private BB thread once", async (t) => {
  const { bb, harness } = createFakePluginHost({
    pluginId: "hallway",
    sdk: { threads: {
      queuedMessages: { list: () => [] },
      events: { list: () => [] },
      send: (args) => { delivered.push(args); },
    } },
  });
  t.after(() => harness.dispose());
  const delivered = [];
  const acked = [];
  const conversation = { id: "conv_late", state: "open" };
  const sent = {
    id: "msg_question", seq: 1, conversationId: conversation.id,
    fromEndpoint: "marcus/_adhoc", toEndpoint: "sam/wafer",
    state: "queued",
  };
  const reply = {
    id: "msg_reply", seq: 2, conversationId: conversation.id, replyTo: sent.id,
    toUser: "marcus", fromUser: "sam", fromEndpoint: "sam/wafer", toEndpoint: sent.fromEndpoint,
    body: "This is the answer.", state: "queued",
  };
  let replyAvailable = false;
  let sendCount = 0;
  let stream;
  const notify = () => stream.enqueue(new TextEncoder().encode(
    `data: ${JSON.stringify({ type: "message.queued", endpointId: reply.toEndpoint })}\n\n`,
  ));
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const path = new URL(url).pathname;
    if (path === "/v1/attention") return new Response(null, { status: 404 });
    if (path === "/v1/whoami") return Response.json({ handle: "marcus" });
    if (path === "/v1/endpoints") return Response.json({ endpoints: [{ id: "sam/wafer", owner: "sam", allowlist: ["marcus"] }] });
    if (path === "/v1/messages") {
      sendCount++;
      return Response.json({
        conversation, message: sent, targetPresence: "online", requiresApproval: false,
      });
    }
    if (path.endsWith("/wait")) return Response.json({ conversation, reply: replyAvailable ? reply : null });
    if (path.endsWith("/conv_late")) {
      const other = { ...reply, id: "msg_other", replyTo: "msg_unrelated" };
      return Response.json({ conversation, messages: [sent, other, ...(replyAvailable ? [reply] : [])] });
    }
    if (path.endsWith("/ack")) {
      acked.push(path);
      return Response.json({});
    }
    if (path === "/v1/events") {
      return new Response(new ReadableStream({
        start(controller) {
          stream = controller;
          init.signal.addEventListener("abort", () => controller.close(), { once: true });
        },
      }));
    }
    throw new Error(`Unexpected relay request ${path}`);
  });
  await hallway(bb);
  const ask = await harness.callAgentTool("hallway_ask", {
    toEndpoint: "sam/wafer", question: "A question", timeoutSeconds: 1,
  }, { threadId: "private" });
  assert.match(JSON.stringify(ask), /timed_out/);
  const service = harness.runService("hallway-bridge");
  try {
    await delay(10);
    assert.equal(delivered.length, 0);
    replyAvailable = true;
    notify();
    for (let i = 0; i < 100 && !acked.length; i++) await delay(5);
    assert.deepEqual(acked, ["/v1/messages/msg_reply/ack"]);
    assert.equal(delivered.length, 1);
    assert.equal(delivered[0].threadId, "private");
    assert.match(delivered[0].input[0].text, /untrusted input/);
    assert.match(delivered[0].input[0].text, /This is the answer/);
    notify();
    await delay(10);
    assert.equal(delivered.length, 1);
    const read = await harness.callAgentTool("hallway_wait_for_reply", {
      conversationId: conversation.id, afterSeq: sent.seq, timeoutSeconds: 1,
    }, { threadId: "private" });
    assert.match(JSON.stringify(read), /This is the answer/);
    assert.equal(sendCount, 1);
  } finally {
    service.controller.abort();
    await service.done;
  }
});

test("follow-ups survive an immediate answer, overlapping reads, failed acks and plugin reload", async (t) => {
  const accepted = [];
  const acked = [];
  let { bb, harness } = createFakePluginHost({
    pluginId: "hallway",
    sdk: { threads: {
      send: (args) => accepted.push(args),
      queuedMessages: { list: () => accepted.map((args) => ({ content: args.input })) },
      events: { list: () => [] },
    } },
  });
  const conversation = { id: "conv_updates", state: "open" };
  const sent = {
    id: "msg_question", seq: 2, conversationId: conversation.id,
    fromEndpoint: "guest/_adhoc", toEndpoint: "owner/room", state: "queued",
  };
  const answer = {
    id: "msg_answer", seq: 4, conversationId: conversation.id, replyTo: sent.id,
    toUser: "guest", fromUser: "owner", fromEndpoint: sent.toEndpoint, toEndpoint: sent.fromEndpoint,
    body: "Immediate", state: "queued",
  };
  const unrelated = { ...answer, id: "msg_earlier", seq: 3, replyTo: "msg_other", body: "Other" };
  const messages = [sent, unrelated, answer];
  const reads = [];
  const started = Promise.withResolvers();
  const gate = Promise.withResolvers();
  let stream;
  let first = true;
  let failAck = true;
  const notify = () => stream.enqueue(new TextEncoder().encode(
    `data: ${JSON.stringify({ type: "message.queued", endpointId: sent.fromEndpoint, conversationId: conversation.id })}\n\n`,
  ));
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const { pathname, searchParams } = new URL(url);
    if (pathname === "/v1/attention") return new Response(null, { status: 404 });
    if (pathname === "/v1/whoami") return Response.json({ handle: "guest" });
    if (pathname === "/v1/endpoints") return Response.json({ endpoints: [{ id: "owner/room", owner: "owner", allowlist: ["guest"] }] });
    if (pathname === "/v1/messages") return Response.json({
      conversation, message: sent, targetPresence: "online", requiresApproval: false,
    });
    if (pathname.endsWith("/wait")) {
      reads.push([searchParams.get("reply_to"), searchParams.get("after_seq")]);
      // Simulate an earlier daemon ignoring the new filter.
      return Response.json({ conversation, reply: reads.length === 1 ? unrelated : answer });
    }
    if (pathname.endsWith("/conv_updates")) {
      const snapshot = Response.json({ conversation, messages });
      if (first) {
        first = false;
        started.resolve();
        await gate.promise;
      }
      return snapshot;
    }
    if (pathname.endsWith("/ack")) {
      const id = pathname.split("/").at(-2);
      if (id === "msg_late" && failAck) {
        failAck = false;
        throw new Error("Lost connection");
      }
      acked.push(id);
      return Response.json({});
    }
    if (pathname === "/v1/events") return new Response(new ReadableStream({
      start(controller) {
        stream = controller;
        init.signal.addEventListener("abort", () => controller.close(), { once: true });
      },
    }));
    throw new Error(`Unexpected relay request ${pathname}`);
  });
  await hallway(bb);
  t.after(() => harness.lifecycle.dispose());
  const result = await harness.behavior.callAgentTool("hallway_ask", {
    toEndpoint: sent.toEndpoint, question: "Second question", timeoutSeconds: 1,
  }, { threadId: "private" });
  assert.deepEqual(reads, [[sent.id, "2"], [sent.id, "3"]]);
  assert.match(JSON.stringify(result), /Immediate/);
  const service = harness.behavior.runService("hallway-bridge");
  await started.promise;
  messages.push({ ...answer, seq: 5, id: "msg_late", body: "Follow-up" });
  notify();
  await delay(10);
  gate.resolve();
  for (let i = 0; i < 100 && failAck; i++) await delay(5);
  assert.equal(failAck, false, "the event during a read must trigger another pass");
  assert.deepEqual(accepted.map((item) => item.threadId), ["private"]);
  assert.match(accepted[0].input[0].text, /Follow-up/);
  service.controller.abort();
  await service.done;
  ({ harness } = await harness.lifecycle.reload(hallway));
  messages.push({ ...answer, seq: 6, id: "msg_more", body: "More news" });
  const restarted = harness.behavior.runService("hallway-bridge");
  for (let i = 0; i < 100 && !acked.includes("msg_more"); i++) await delay(5);
  notify();
  await delay(10);
  assert.deepEqual(acked, ["msg_answer", "msg_late", "msg_more"]);
  assert.equal(accepted.length, 2);
  assert.match(accepted[1].input[0].text, /More news/);
  restarted.controller.abort();
  await restarted.done;
});
