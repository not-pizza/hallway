// Run after installing packages/bb-plugin-hallway's dev dependencies.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { setImmediate as tick } from "node:timers/promises";
import test from "node:test";
import { register } from "../packages/hallway-client-plugin/hooks/register.mjs";

const { JSDOM } = createRequire(new URL("../packages/bb-plugin-hallway/package.json", import.meta.url))("jsdom");
const html = await readFile(new URL("../src/shared-chats.html", import.meta.url), "utf8");
const threads = [
  { id: "owner/room", title: "Room", mode: "collaborate" },
  { id: "owner/other", title: "Other", mode: "ask-only" },
];
const conversation = { id: "conv_test", targetEndpoint: threads[0].id, initiatorEndpoint: "guest/_adhoc" };
const question = { id: "msg_q", fromEndpoint: "guest/_adhoc", toEndpoint: threads[0].id, body: "Hello", state: "queued" };
const reply = { id: "msg_r", fromEndpoint: threads[0].id, body: "First answer", state: "queued" };
const more = { ...reply, id: "msg_update", body: "Second answer" };
const sent = { conversation, message: question, targetPresence: "online" };
const timeline = { state: "snapshot", snapshot: {
  title: "Child", revision: "one", status: "idle", tasks: [],
  rows: [{ kind: "activity", id: "tool", label: "hallway_reply", status: "completed" }],
} };

function clock() {
  const timers = new Set();
  const after = (_, run) => {
    const timer = { run, cancel: () => timers.delete(timer) };
    timers.add(timer);
    return timer;
  };
  return {
    after,
    async advance() {
      const batch = [...timers];
      timers.clear();
      await Promise.all(batch.map((timer) => timer.run()));
      await tick();
    },
  };
}

for (const host of ["openai", "mcp", "browser"]) {
  test(host + " widget refreshes chat and timeline separately, preserves drafts and ignores stale reads", async (t) => {
    const timers = clock();
    const messages = [question];
    let view = { state: "unavailable" };
    let pending;
    let sends = 0;
    async function call(name) {
      if (name === "hallway_shared_with_me") return { threads };
      if (name === "hallway_thread_view") return view;
      if (name === "hallway_get_conversation") {
        if (pending) await pending.promise;
        return { conversation, messages: [...messages] };
      }
      if (name === "hallway_send_message") {
        sends++;
        return sent;
      }
      assert.fail("Unexpected tool " + name);
    }

    const dom = new JSDOM(html, {
      runScripts: "dangerously",
      url: host === "browser" ? "http://127.0.0.1:1234/#" + "a".repeat(64) : "https://host.invalid/",
      beforeParse(w) {
        const realTimer = w.setTimeout.bind(w);
        w.setTimeout = (f, ms) => [2000, 5000].includes(ms) ? timers.after(ms, f) : realTimer(f, ms);
        const clear = w.clearTimeout.bind(w);
        w.clearTimeout = (id) => id?.cancel ? id.cancel() : clear(id);
        if (host === "browser") {
          w.fetch = async (_, init) => Response.json(await call(JSON.parse(init.body).name));
        } else if (host === "openai") {
          w.openai = { callTool: async (name) => ({ structuredContent: await call(name) }) };
        } else {
          w.postMessage = async (m) => {
            if (!m.id) return;
            const result = m.method === "ui/initialize" ? {} :
              { content: [{ type: "text", text: JSON.stringify(await call(m.params.name)) }] };
            w.dispatchEvent(new w.MessageEvent("message", {
              source: w, data: { jsonrpc: "2.0", id: m.id, result },
            }));
          };
        }
      },
    });
    t.after(() => dom.window.close());
    const doc = dom.window.document;
    const get = (id) => doc.getElementById(id);
    const select = async (index) => { doc.querySelectorAll("#threads button")[index].click(); await tick(); };
    await tick();
    await select(0);
    get("draft").value = "Hello";
    get("compose").requestSubmit();
    await tick();
    messages.push(reply);
    await timers.advance();
    assert.match(get("messages").textContent, /First answer/);
    assert.equal(sends, 1);

    view = timeline;
    messages.push(more);
    await timers.advance();
    assert.equal(get("messages").hidden, false);
    assert.match(get("messages").textContent, /Second answer/);
    assert.match(get("timeline").textContent, /hallway_reply/);
    get("draft").value = "Private unsent draft";
    pending = Promise.withResolvers();
    const read = timers.advance();
    await tick();
    get("back").click();
    await tick();
    await select(1);
    pending.resolve();
    await read;
    assert.equal(get("draft").value, "");
    assert.equal(get("messages").textContent, "");
    get("back").click();
    await tick();
    await select(0);
    assert.equal(get("draft").value, "Private unsent draft");
    assert.match(get("messages").textContent, /Second answer/);
  });
}

test("Claude pane keeps replies visible across snapshots and polls ask-only conversations", async () => {
  const hooks = new Map();
  register((name, ...args) => hooks.set(name, args.at(-1)));
  const timers = clock();
  let view = { state: "unavailable" };
  const messages = [question];
  const other = { ...conversation, id: "conv_other", targetEndpoint: threads[1].id };
  const $ = {
    command: { register() {} }, clock: timers,
    process: { async run([, , command, ...args]) {
      let value;
      if (command === "agents") value = threads;
      else if (command === "thread-view") value = view;
      else if (command === "send") value = args.includes(threads[1].id) ? { ...sent, conversation: other } : sent;
      else if (command === "conv") value = args[0] === other.id ?
        { conversation: other, messages: [question, more] } : { conversation, messages };
      else assert.fail(command);
      return { exitCode: 0, stdout: JSON.stringify(value) };
    } },
    ui: { open() {}, invalidate() {}, resolve() {
      const identity = (value) => value;
      return { Box: identity, Text: identity, Button: identity, Input: identity };
    } },
  };
  await hooks.get("session.start")($, {}, () => {});
  await hooks.get("command.run")($);
  const render = async () => (await hooks.get("ui.render")($, { requestId: "hallway-shared-chats" })).children;
  const press = async (key) => (await render()).find((item) => item.key === key).onPress();
  const input = async () => (await render()).find((item) => item.label === "Message");
  await press(threads[0].id);
  await (await input()).onSubmit("Hello");
  await render();
  messages.push(reply);
  await timers.advance();
  assert.ok((await render()).some((item) => item.key === reply.id));
  view = timeline;
  await timers.advance();
  assert.ok((await render()).some((item) => item.key === reply.id));
  (await input()).onInput("Unsaved");
  await press("back");
  await press(threads[1].id);
  assert.equal((await input()).value, "");
  await (await input()).onSubmit("Other");
  await render();
  await timers.advance();
  assert.ok((await render()).some((item) => item.key === more.id));
  await press("back");
  await press(threads[0].id);
  assert.equal((await input()).value, "Unsaved");
});
