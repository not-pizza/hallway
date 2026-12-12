// Run after cargo build and bb plugin build. Only the two BB hosts are fake.
// All HTTP, authentication, SQLite transactions, SSE and reconnects use Hallway.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes, createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import Database from "better-sqlite3";
import { createFakePluginHost, makeThreadResponse } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

async function until(fn, label) {
  for (let i = 0; i < 300; i++) {
    if (fn()) return;
    await delay(10);
  }
  assert.fail("Timed out waiting for " + label);
}

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), "hallway-smoke-"));
  const binary = process.env.HALLWAY_TEST_BINARY ??
    fileURLToPath(new URL("../../../target/debug/hallway", import.meta.url));
  const child = spawn(binary, ["relay", "--port", "0", "--host", "127.0.0.1", "--allow-users", "owner,guest"], {
    cwd: dir, env: { HOME: dir, HALLWAY_STATE_DIR: dir }, stdio: ["ignore", "ignore", "pipe"],
  });
  let db;
  const groups = [];
  t.after(async () => {
    for (const instance of groups) await instance.group.harness.lifecycle.dispose();
    db?.close();
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      const done = once(child, "exit");
      child.kill();
      await done;
    }
    await rm(dir, { recursive: true, force: true });
  });
  const lines = createInterface({ input: child.stderr });
  const [line] = await once(lines, "line", { signal: AbortSignal.timeout(4000) });
  const url = line.match(/listening on (http:\/\/127\.0\.0\.1:\d+)/)?.[1];
  assert.ok(url, line);
  db = new Database(join(dir, "relay.db"), { fileMustExist: true });
  const attempts = [];
  const realFetch = globalThis.fetch;
  let drop = 0;
  t.mock.method(globalThis, "fetch", async (input, init) => {
    const { origin, pathname } = new URL(input);
    assert.equal(origin, url);
    const response = await realFetch(input, init);
    if (pathname === "/v1/messages") {
      attempts.push([init.method, JSON.parse(init.body).operationId]);
      if (drop > 0) {
        drop--;
        assert.equal(response.ok, true);
        await response.text();
        throw new Error("Lost response after commit");
      }
    }
    return response;
  });
  async function host(handle) {
    const token = randomBytes(24).toString("hex");
    db.prepare("INSERT INTO tokens VALUES (?, ?, 'fixture', ?)")
      .run(createHash("sha256").update(token).digest("hex"), handle, Date.now());
    const turns = [];
    const instance = {
      group: createFakePluginHost({
        pluginId: "hallway", settings: { relayUrl: url, token },
        sdk: { threads: {
          get: ({ threadId }) => makeThreadResponse({
            id: threadId, parentThreadId: threadId === "worker" ? "board" : null,
          }),
          queuedMessages: { list: () => [] },
          events: { list: ({threadId}) => turns.filter((m) => m.threadId === threadId).slice(-1)
            .map((m) => ({ type: "client/turn/requested", seq: turns.indexOf(m) + 1, data: { input: m.input } })) },
          send: async (args) => {
            turns.push(args);
            await instance.group.harness.behavior.emitThreadEvent("thread.active", {
              thread: makeThreadResponse({ id:args.threadId, status:"active", parentThreadId:"board" }),
            });
            return { delivery: "sent", messageSequence: turns.length };
          },
        } },
      }),
      token, turns,
      async cli(...args) {
        const result = await instance.group.harness.behavior.runCli(args);
        assert.equal(result.exitCode, 0, result.stderr);
        return result.stdout;
      },
      tool: (threadId, name, input) =>
        instance.group.harness.behavior.callAgentTool(name, input, { threadId }),
      start: () => instance.group.harness.behavior.runService("hallway-bridge"),
      async reload() { instance.group = await instance.group.harness.lifecycle.reload(hallway); },
    };
    groups.push(instance);
    await hallway(instance.group.bb);
    assert.match(await instance.cli("whoami"), new RegExp("^" + handle + " "));
    return instance;
  }
  const owner = await host("owner");
  const guest = await host("guest");
  await owner.cli("route", "board", "guest", "worker");
  await owner.cli("share", "board", "--slug", "board", "--mode", "collaborate", "--allow", "guest");
  owner.start();
  return { binary, dir, url, owner, guest, db, attempts, lose: (n) => { drop = n; } };
}

test("two BB chats recover accepted requests, reverse the replies and keep the private worker separate", { timeout: 20_000 }, async (t) => {
  const { owner, guest, db, attempts, lose } = await fixture(t);
  const matches = await guest.tool("origin", "hallway_shared_with_me", { owner: "owner" });
  assert.match(JSON.stringify(matches), /owner\/board/);
  const send = (threadId) => guest.tool(threadId, "hallway_send", { toEndpoint: "owner/board", body: "Same text" });
  lose(1);
  await send("alpha");
  lose(2);
  await assert.rejects(send("beta"), /Lost response|confirmation|pending/);
  assert.deepEqual(attempts.map(([method]) => method), ["POST","PUT","POST","PUT"]);
  assert.equal(attempts[0][1], attempts[1][1]);
  assert.equal(attempts[2][1], attempts[3][1]);
  assert.notEqual(attempts[0][1], attempts[2][1]);
  await until(() => owner.turns.length === 2, "the two handoffs");
  assert.deepEqual(owner.turns.map((t) => t.threadId), ["worker","worker"]);
  const requests = db.prepare("SELECT id FROM messages WHERE from_user='guest' ORDER BY seq").all();
  assert.equal(requests.length, 2);
  const [a,b] = requests.map((r) => r.id);
  await until(() => db.prepare("SELECT COUNT(*) AS n FROM task_progress WHERE stage='running'").get().n === 2, "worker progress");
  await guest.reload();
  const reply = (messageId, body) => owner.tool("worker", "hallway_reply", { messageId, body });
  await reply(b, "Result B");
  await reply(a, "Result A");
  guest.start();
  await until(() => guest.turns.length === 2, "both answers after restart");
  await until(() => db.prepare("SELECT COUNT(*) AS n FROM messages WHERE state='acked'").get().n === 4, "four receipts");
  for (const args of guest.turns) {
    assert.equal(args.mode, "queue-if-active");
    assert.ok(["alpha","beta"].includes(args.threadId));
    assert.match(args.input[0].text, /untrusted input/);
    assert.match(args.input[0].text, args.threadId === "alpha" ? /Result A/ : /Result B/);
  }
  assert.deepEqual(guest.turns.map((m) => m.threadId).sort(), ["alpha","beta"]);
  assert.doesNotMatch(JSON.stringify(await guest.tool("other", "hallway_request_status", {})), /owner\/board/);
  await guest.reload();
  guest.start();
  await delay(120);
  assert.equal(guest.turns.length, 2);
  assert.equal(attempts.length, 4);
});

test("a running task stays silent and a failure wakes only its sender with no transcript", { timeout: 20_000 }, async (t) => {
  const { owner, guest, db } = await fixture(t);
  guest.start();
  await guest.tool("origin", "hallway_send", { toEndpoint: "owner/board", body: "Try it" });
  await until(() => db.prepare("SELECT 1 FROM task_progress WHERE stage='running'").get(), "running status");
  const id = db.prepare("SELECT id FROM messages").get().id;
  const status = () => guest.tool("origin", "hallway_request_status", { sentMessageId: id });
  assert.match(JSON.stringify(await status()), /running/);
  assert.equal(guest.turns.length, 0);
  await owner.group.harness.behavior.emitThreadEvent("thread.failed", {
    thread: makeThreadResponse({ id: "worker", parentThreadId: "board", status: "failed" }),
    lastAssistantText: "private worker output",
  });
  await until(() => guest.turns.length, "a failure notice");
  assert.equal(guest.turns[0].threadId, "origin");
  assert.match(guest.turns[0].input[0].text, new RegExp(id));
  assert.doesNotMatch(JSON.stringify(guest.turns), /private worker/);
  assert.match(JSON.stringify(await status()), /failed/);
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM messages").get().n, 1);
});

test("a native MCP sender gets an idle notice for an answer from its BB worker", { timeout: 15_000 }, async (t) => {
  const { binary, dir, url, owner, guest, db } = await fixture(t);
  const sessionId = "native-session";
  const start = (args) => spawn(binary, ["--url", url, "--token", guest.token, ...args], {
    cwd: dir, env: { HOME: dir, HALLWAY_STATE_DIR: dir, CLAUDE_CODE_SESSION_ID: sessionId },
    stdio: ["pipe", "pipe", "inherit"],
  });
  const child = start(["mcp", "--client", "claude-code", "--channel"]);
  t.after(() => { if (child.exitCode === null) child.kill(); });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  async function read() {
    const line = await lines.next();
    assert.ok(!line.done, "MCP server ended");
    return JSON.parse(line.value);
  }
  function write(data) {
    child.stdin.write(JSON.stringify({ jsonrpc: "2.0", ...data }) + "\n");
  }
  async function call(id,name,args) {
    write({id,method:"tools/call",params:{name,arguments:args}});
    let result;
    do { result=await read(); } while (result.id !== id);
    assert.ok(!result.result.isError, JSON.stringify(result));
    return JSON.parse(result.result.content[0].text);
  }
  write({ id:1,method:"initialize",params:{protocolVersion:"2025-06-18"} });
  assert.equal((await read()).id,1);
  write({method:"notifications/initialized"});
  const shares = await call(2,"hallway_shared_with_me",{owner:"owner"});
  assert.equal(shares.threads[0].id,"owner/board");
  const sent = await call(3,"hallway_send_message",{to_endpoint:shares.threads[0].id,body:"Please investigate"});
  const hook = start(["client-hook","--client","claude-code"]);
  const done = once(hook,"exit");
  hook.stdin.end(JSON.stringify({
    hook_event_name:"PostToolUse",session_id:sessionId,
    tool_name:"mcp__plugin_hallway_hallway__hallway_send_message",
    tool_response:{content:[{type:"text",text:JSON.stringify(sent)}]},
  }));
  assert.equal((await done)[0],0);
  await until(() => owner.turns.length === 1,"BB worker");
  assert.equal(owner.turns[0].threadId,"worker");
  await owner.tool("worker","hallway_reply",{messageId:sent.sentMessageId,body:"worker result"});
  const notice = await read();
  assert.equal(notice.method,"notifications/claude/channel");
  assert.equal(notice.params.meta.reply_to,sent.sentMessageId);
  assert.doesNotMatch(JSON.stringify(notice), /worker result/);
  const get = () => call(4,"hallway_request_status",{sent_message_id:sent.sentMessageId});
  assert.equal((await get()).replies[0].body,"worker result");
  assert.deepEqual((await get()).replies,[]);
  assert.equal(db.prepare("SELECT COUNT(*) AS n FROM messages").get().n,2);
  const stopped=once(child,"exit");
  child.stdin.end();
  assert.equal((await stopped)[0],0);
});
