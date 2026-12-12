import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createFakePluginHost, makeThreadResponse } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

// No real relay, account, thread, or network is used by these tests.
async function until(predicate) {
  for (let n = 0; n < 200 && !predicate(); n++) await delay(5);
  assert.ok(predicate(), "expected condition within 1 second");
}
function msg(user, slug, seq) {
  return {
    id: "msg_" + seq,
    conversationId: "conv_" + seq,
    seq,
    state: "queued",
    fromUser: user,
    fromEndpoint: user + "/_adhoc",
    toUser: "owner",
    toEndpoint: "owner/" + slug,
    body: "Fixture task " + seq,
    createdAt: Date.now(),
    updatedAt: Date.now(),
    replyTo: null,
    ackedAt: null,
  };
}
async function fixture(t, extra = {}) {
  const delivered = [],
    inbox = [],
    calls = [],
    acked = new Set(),
    endpoints = new Map();
  const faults = { down: false, approvals: false, remove: false };
  let group = createFakePluginHost({
    pluginId: "hallway",
    sdk: {
      threads: {
        get: ({ threadId }) =>
          makeThreadResponse({
            id: threadId,
            parentThreadId: threadId.endsWith("-child") ? "jobs" : null,
          }),
        list: () => [],
        queuedMessages: { list: () => [] },
        events: { list: () => [] },
        send: async (args) => {
          delivered.push(args);
        },
        ...extra,
      },
      projects: { list: () => [] },
    },
  });
  let stream;
  t.after(async () => {
    await group.harness.lifecycle.dispose();
  });
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const { pathname: path, searchParams } = new URL(url);
    const body = init.body ? JSON.parse(init.body) : null;
    const method = init.method;
    calls.push({ method, path, body });
    if (faults.down) throw new Error("Simulated disconnect");
    if (path === "/v1/events") {
      return new Response(
        new ReadableStream({
          start(controller) {
            stream = controller;
            init.signal.addEventListener("abort", () => controller.close(), { once: true });
          },
        }),
      );
    }
    if (path === "/v1/whoami")
      return Response.json({
        handle: "owner",
        login: "owner@test",
        displayName: "owner",
        authMethod: "p2p",
        roomId: faults.roomId ?? "fixture-room", peerId: "fixture-peer",
      });
    if (path === "/v1/approvals")
      return faults.approvals
        ? Response.json({ error: { message: "Approvals unavailable" } }, { status: 503 })
        : Response.json({ messages: [] });
    if (path === "/v1/endpoints") {
      if (method === "GET") return Response.json({ endpoints: [...endpoints.values()] });
      const endpoint = {
        ...body,
        id: "owner/" + body.slug,
        owner: "owner",
        title: body.slug,
        presence: "online",
        lastSeenAt: 0,
        createdAt: 0,
        updatedAt: 0,
        ttlMs: 90000,
        branch: "",
        description: "",
      };
      endpoints.set(endpoint.id, endpoint);
      return Response.json({ endpoint });
    }
    if (path.startsWith("/v1/endpoints/")) {
      const id = path.slice("/v1/endpoints/".length);
      if (method === "DELETE") {
        if (faults.remove) return Response.json({ error: { message: "Offline" } }, { status: 503 });
        endpoints.delete(id);
        return Response.json({});
      }
      if (!endpoints.has(id))
        return Response.json({ error: { message: "Missing endpoint" } }, { status: 404 });
      Object.assign(endpoints.get(id), body);
      return Response.json({ endpoint: endpoints.get(id) });
    }
    if (path.startsWith("/v1/inbox/")) {
      const endpoint = path.slice("/v1/inbox/".length);
      const messages = inbox.filter(
        (m) =>
          !acked.has(m.id) && m.toEndpoint === endpoint && m.seq > Number(searchParams.get("after_seq")),
      );
      return Response.json({ messages, cursor: messages.at(-1)?.seq ?? 0 });
    }
    if (path.endsWith("/status") && method === "PATCH") return new Response(null, { status: 204 });
    if (path.endsWith("/ack")) {
      acked.add(path.split("/").at(-2));
      return Response.json({});
    }
    if (path.endsWith("/reply")) {
      if (faults.lostReply) throw new Error("Lost reply confirmation");
      return Response.json({});
    }
    if (path.endsWith("/approve")) return Response.json({ message: {} });
    throw new Error("Unexpected path: " + path);
  });
  await hallway(group.bb);
  const rpc = (method, input = null) => group.harness.behavior.callRpc(method, input);
  const share = (slug, mode = "collaborate") =>
    rpc("share_thread", { threadId: slug, slug, mode, allowlist: ["one", "two"] });
  const start = () => group.harness.behavior.runService("hallway-bridge");
  const notify = (entry) =>
    stream.enqueue(
      new TextEncoder().encode(
        "data: " +
          JSON.stringify({
            type: "message.queued",
            endpointId: entry.toEndpoint,
            conversationId: entry.conversationId,
          }) +
          "\n\n",
      ),
    );
  return {
    tool: (...args) => group.harness.behavior.callAgentTool(...args),
    delivered,
    inbox,
    calls,
    acked,
    endpoints,
    faults,
    rpc,
    share,
    start,
    notify,
    reload: async () => {
      group = await group.harness.lifecycle.reload(hallway);
    },
    cli: (...args) => group.harness.behavior.runCli(args),
    trigger: () => rpc("approve_message", { messageId: "drain" }),
    emit: (...args) => group.harness.behavior.emitThreadEvent(...args),
  };
}
async function stop(svc) {
  svc.controller.abort();
  await svc.done;
}

test("a blocked handoff preserves its own order without blocking a second child", async (t) => {
  const gate = Promise.withResolvers(),
    entered = Promise.withResolvers(),
    targets = [];
  const f = await fixture(t, {
    send: async ({ threadId }) => {
      targets.push(threadId);
      if (threadId === "one-child") {
        entered.resolve();
        await gate.promise;
      }
    },
  });
  await f.share("jobs");
  for (const actor of ["one", "two"]) {
    const r = await f.cli("route", "jobs", actor, actor + "-child");
    assert.equal(r.exitCode, 0, r.stderr);
  }
  f.inbox.push(msg("one", "jobs", 1), msg("two", "jobs", 2), msg("one", "jobs", 3));
  const svc = f.start();
  try {
    await until(() => targets.length >= 1);
    await entered.promise;
    f.notify(f.inbox[1]);
    await until(() => f.acked.has("msg_2"));
    assert.deepEqual(targets, ["one-child", "two-child"]);
    gate.resolve();
    await until(() => f.acked.size === 3);
    assert.deepEqual(targets, ["one-child", "two-child", "one-child"]);
  } finally {
    gate.resolve();
    await stop(svc);
  }
});

test("an ask-only fork waiting on output leaves a separate share responsive", async (t) => {
  const gate = Promise.withResolvers();
  let waiting = false,
    waitLimit;
  const f = await fixture(t, {
    fork: () => makeThreadResponse({ id: "fork" }),
    wait: async ({ timeoutMs }) => {
      waiting = true;
      waitLimit = timeoutMs;
      await gate.promise;
    },
    output: () => ({ output: "Fixture result" }),
    archive: async () => {},
    stop: async () => {},
  });
  await f.share("jobs");
  await delay(4);
  await f.share("questions", "ask-only");
  f.inbox.push(msg("one", "questions", 1));
  const svc = f.start();
  try {
    await until(() => waiting);
    assert.equal(waitLimit, 120000);
    f.inbox.push(msg("two", "jobs", 2));
    f.notify(f.inbox[1]);
    await until(() => f.acked.has("msg_2"));
    assert.equal(f.delivered.length, 1);
    gate.resolve();
    await until(() => f.acked.size === 2);
    assert.equal(f.delivered.length, 1);
    assert.equal(f.delivered[0].threadId, "jobs");
  } finally {
    gate.resolve();
    await stop(svc);
  }
});

test("failed removal stops local dispatch immediately and retries after restart", async (t) => {
  const f = await fixture(t);
  await f.share("jobs");
  f.faults.remove = true;
  const result = await f.rpc("unshare_thread", { threadId: "jobs" });
  assert.equal(result.ok, false);
  assert.match(result.relayError, /Offline/);
  f.inbox.push(msg("one", "jobs", 1));
  await f.trigger();
  assert.equal(f.endpoints.has("owner/jobs"), true);
  f.faults.remove = false;
  await f.reload();
  const svc = f.start();
  try {
    await until(() => f.calls.some((c) => c.path === "/v1/events"));
    await until(() => !f.endpoints.has("owner/jobs"));
    const state = await f.rpc("state");
    assert.equal(state.sharedThreads.length, 0);
    assert.equal(state.directory.length, 0);
    assert.equal(f.delivered.length, 0);
    assert.equal(f.calls.filter((c) => c.method === "DELETE").length, 2);
  } finally {
    await stop(svc);
  }
});

test("activity on a private child is never broadcast as coordinator activity", async (t) => {
  const f = await fixture(t);
  await f.share("jobs");
  const r = await f.cli("route", "jobs", "one", "one-child");
  assert.equal(r.exitCode, 0, r.stderr);
  await f.emit("thread.active", {
    thread: makeThreadResponse({ id: "one-child", parentThreadId: "jobs", status: "active" }),
  });
  await delay(10);
  assert.equal(f.endpoints.get("owner/jobs").status, "idle");
  await f.emit("thread.active", { thread: makeThreadResponse({ id: "jobs", status: "active" }) });
  await until(() => f.endpoints.get("owner/jobs").status === "working");
});

test("offline settings reconcile before dispatch, including a previously queued task", async (t) => {
  const nativeTimer = globalThis.setTimeout;
  t.mock.method(globalThis, "setTimeout", (fn, ms, ...args) =>
    nativeTimer(fn, ms === 30_000 ? 20 : ms, ...args),
  );
  const f = await fixture(t);
  await f.share("jobs");
  f.faults.down = true;
  const update = await f.rpc("update_shared", { threadId: "jobs", allowlist: ["one"] });
  assert.match(update.relayError, /Simulated disconnect/);
  f.inbox.push(msg("one", "jobs", 1), msg("two", "jobs", 2));
  f.faults.down = false;
  const count = f.calls.length;
  const svc = f.start();
  try {
    await until(() => f.calls.slice(count).filter((c) => c.method === "PATCH" && c.path.startsWith("/v1/endpoints/")).length >= 2);
    const state = await f.rpc("state");
    assert.deepEqual(state.sharedThreads[0].allowlist, ["one"]);
    assert.deepEqual(state.directory[0].allowlist, ["one"]);
    await until(() => f.acked.has("msg_1"));
    assert.equal(f.delivered.length, 1);
    assert.deepEqual(
      f.calls
        .slice(count)
        .filter((c) => c.method === "PATCH" && c.path.startsWith("/v1/endpoints/"))
        .map((c) => c.body)
        .slice(0, 2),
      [{ mode: "collaborate", allowlist: ["one"], statusNote: "" }, {}],
    );
  } finally {
    await stop(svc);
  }
});

test("a new share saved offline resolves the authenticated owner on reconnect", async (t) => {
  const nativeTimer = globalThis.setTimeout;
  t.mock.method(globalThis, "setTimeout", (fn, ms, ...args) =>
    nativeTimer(fn, ms === 30_000 ? 20 : ms, ...args),
  );
  const f = await fixture(t);
  f.faults.down = true;
  const res = await f.share("jobs");
  assert.equal(res.relaySynced, false);
  assert.equal(res.endpointId, "me/jobs");
  f.faults.down = false;
  const count = f.calls.length;
  const svc = f.start();
  try {
    await until(() => f.calls.slice(count).filter((c) => c.method === "PATCH" && c.path.startsWith("/v1/endpoints/")).length >= 2);
    assert.deepEqual(
      f.calls
        .slice(count)
        .filter((c) => c.method === "PATCH" && c.path.startsWith("/v1/endpoints/"))
        .slice(0, 2)
        .map((c) => c.path),
      ["/v1/endpoints/owner/jobs", "/v1/endpoints/owner/jobs"],
    );
    assert.equal(f.endpoints.size, 1);
    const state = await f.rpc("state");
    assert.equal(state.sharedThreads[0].endpointId, "owner/jobs");
    assert.equal(state.relayConnected, true);
  } finally {
    await stop(svc);
  }
});


test("only the exact worker turn reports status and only a result explicitly sent to its requester leaves BB", async (t) => {
  const worker = makeThreadResponse({ id: "one-child", parentThreadId: "jobs", status: "active" });
  let turns = [], sent;
  const f = await fixture(t, {
    events: { list: () => turns },
    send: async (args) => { sent = args; return { delivery: "sent", messageSequence: 102 }; },
  });
  await f.share("jobs");
  assert.equal((await f.cli("route", "jobs", "one", "one-child")).exitCode, 0);
  f.inbox.push(msg("one", "jobs", 1));
  await f.trigger();
  await until(() => f.acked.has("msg_1"));
  const changes = () => f.calls.filter((c) => c.path === "/v1/messages/msg_1/status");
  const steps = () => changes().map((c) => c.body.stage);
  assert.deepEqual(steps(), ["queued"]);
  turns = [{ type: "client/turn/requested", data: { input: [{ type: "text", text: "A private unrelated turn" }] } }];
  await f.emit("thread.active", { thread: worker });
  assert.deepEqual(steps(), ["queued"]);
  turns[0].data.input = sent.input;
  turns[0].seq = 101;
  await f.emit("thread.active", { thread: worker });
  assert.deepEqual(steps(), ["queued"]);
  turns[0].seq = 102;
  await f.emit("thread.active", { thread: worker });
  await until(() => steps().includes("running"));
  assert.equal(f.endpoints.get("owner/jobs").status, "idle");
  await f.emit("thread.idle", { thread: { ...worker, status: "idle" }, lastAssistantText: "Private unrelated output" });
  await until(() => steps().includes("finished-without-reply"));
  assert.ok(!f.calls.some((c) => c.path.endsWith("/reply")));
  await f.tool("hallway_reply", { messageId: "msg_1", body: "Explicit result" }, { threadId: "one-child" });
  await until(() => steps().includes("answered"));
  assert.deepEqual(steps(), ["queued", "running", "finished-without-reply", "answered"]);
  assert.deepEqual(changes().map((c) => c.body.revision), [1, 2, 3, 4]);
  for (const c of changes()) assert.deepEqual(Object.keys(c.body).sort(), ["revision", "stage"]);
  assert.equal(f.calls.filter((c) => c.path.endsWith("/reply")).at(-1).body.body, "Explicit result");
  assert.doesNotMatch(JSON.stringify(f.calls), /Private unrelated output/);
});

test("an approval service error does not make a working directory look offline", async (t) => {
  const f = await fixture(t);
  await f.share("jobs");
  f.faults.approvals = true;
  const state = await f.rpc("state");
  assert.equal(state.relayConnected, true);
  assert.equal(state.directory.length, 1);
  assert.match(state.relayError, /Approvals/);
});

test("ask-only output resumes after restart and reuses the operation after a lost confirmation", async (t) => {
  let forks = 0, waits = 0, archives = 0;
  const f = await fixture(t, {
    fork: () => { forks++; return makeThreadResponse({ id: "fork" }); },
    wait: async ({threadId, signal}) => {
      assert.equal(threadId,"fork");
      if (++waits === 1) await new Promise((resolve, reject) =>
        signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
    },
    output: () => ({ output: "Fixture answer" }),
    archive: async () => { archives++; },
    stop: async () => {},
  });
  await f.share("questions","ask-only");
  f.inbox.push(msg("one","questions",1));
  const first = f.start();
  await until(() => waits === 1);
  await stop(first);
  assert.equal(f.acked.size, 0);
  assert.equal(archives, 0);
  await f.reload();
  f.faults.lostReply = true;
  const retry = f.start();
  const writes = () => f.calls.filter((r) => r.path.endsWith("/reply"));
  await until(() => writes().length === 2);
  await stop(retry);
  assert.equal(f.acked.size, 0);
  assert.equal(archives, 0);
  await f.reload();
  f.faults.lostReply = false;
  const last = f.start();
  try {
    await until(() => f.acked.size === 1);
    assert.equal(forks,1);
    assert.equal(archives,1);
    assert.deepEqual(writes().map((r) => r.method),["POST","PUT","POST"]);
    assert.equal(new Set(writes().map((r) => r.body.operationId)).size,1);
  } finally { await stop(last); }
});

test("a different room with identical handles cannot replay an offline edit or receive a task", async (t) => {
  const f = await fixture(t);
  await f.share("jobs");
  f.faults.down = true;
  await f.rpc("update_shared", {threadId:"jobs", allowlist:["two"]});
  f.faults.down = false;
  f.faults.roomId = "different-room";
  f.inbox.push(msg("two","jobs",1));
  await f.reload();
  const start = f.calls.length;
  const other = f.start();
  await until(() => f.calls.slice(start).some((c) => c.path === "/v1/whoami"));
  await delay(15);
  await stop(other);
  assert.equal(f.delivered.length,0);
  assert.ok(!f.calls.slice(start).some((c) => c.method === "PATCH" || c.method === "POST"));
  f.faults.roomId = "fixture-room";
  const original = f.start();
  try {
    await until(() => f.acked.size === 1);
    assert.deepEqual(f.endpoints.get("owner/jobs").allowlist,["two"]);
    assert.equal(f.delivered.length,1);
  } finally { await stop(original); }
});

test("an archived assigned worker never falls back to the coordinator", async (t) => {
  let archived = false;
  const f = await fixture(t, {
    get: ({ threadId }) => makeThreadResponse({ id: threadId,
      parentThreadId: threadId === "one-child" ? "jobs" : null,
      archivedAt: threadId === "one-child" && archived ? Date.now() : null,
    }),
  });
  await f.share("jobs");
  assert.equal((await f.cli("route","jobs","one","one-child")).exitCode,0);
  archived = true;
  f.inbox.push(msg("one","jobs",1));
  await f.trigger();
  await until(() => f.calls.some((c) => c.path.endsWith("/status") && c.body.stage==="failed"));
  assert.equal(f.delivered.length,0);
  assert.ok(f.acked.has("msg_1"));
});
