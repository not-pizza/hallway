import assert from "node:assert/strict";
import test from "node:test";
import { createFakePluginHost, makeThreadResponse } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

test("the live view publishes only the opted-in child and strips private SDK data", async (t) => {
  const published = [];
  const loaded = [];
  const { bb, harness } = createFakePluginHost({
    pluginId: "hallway",
    sdk: { threads: {
      get: ({ threadId }) => makeThreadResponse({
        id: threadId, title: threadId, parentThreadId: threadId === "parent" ? null : "parent",
      }),
      timeline: ({ threadId }) => {
        loaded.push(threadId);
        return {
          rows: [{ kind: "turn", children: [
            { id: "m1", kind: "conversation", role: "assistant", text: "Building it", attachments: { localFilePaths: ["/private"] } },
            { id: "t1", kind: "work", workKind: "tool", toolName: "build", status: "pending", arguments: "private arguments" },
            { id: "s1", kind: "system", text: "private system input" },
          ] }],
          timelinePage: { olderCursor: null },
          activePromptMode: { mode: "plan", prompt: "private prompt" },
          pendingTodos: { items: [{ text: "Run checks", status: "pending" }] },
        };
      },
    } },
  });
  t.after(() => harness.dispose());
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const { pathname } = new URL(url);
    if (pathname === "/v1/whoami") return Response.json({ handle: "sam" });
    if (pathname === "/v1/endpoints") return Response.json({ endpoint: {
      id: "sam/dev", owner: "sam", allowlist: ["alice", "bob"], mode: "collaborate",
    } });
    if (pathname === "/v1/thread-views/sam/dev") {
      published.push(JSON.parse(init.body));
      return new Response(null, { status: 204 });
    }
    if (pathname.startsWith("/v1/inbox/")) return Response.json({ messages: [] });
    throw new Error("Unexpected route: " + pathname);
  });

  await hallway(bb);
  async function cli(...args) {
    const result = await harness.runCli(args);
    assert.equal(result.exitCode, 0, result.stderr);
  }
  await cli("share", "parent", "--slug", "dev", "--mode", "collaborate", "--allow", "alice,bob");
  await cli("route", "parent", "alice", "alice-child");
  await cli("route", "parent", "bob", "bob-child");
  assert.deepEqual(published, []);
  await cli("route", "parent", "alice", "--timeline-peer", "a".repeat(64));
  assert.deepEqual(loaded, ["alice-child"]);
  const [{ recipient, peerId, snapshot }] = published.at(-1).grants;
  assert.equal(recipient, "alice");
  assert.equal(peerId, "a".repeat(64));
  assert.match(snapshot.revision, /^[a-f0-9]{64}$/);
  assert.equal(snapshot.planMode, true);
  assert.deepEqual(snapshot.rows, [
    { id: "m1", kind: "message", role: "assistant", text: "Building it" },
    { id: "t1", kind: "activity", label: "build", status: "pending" },
  ]);
  assert.deepEqual(snapshot.tasks, [{ text: "Run checks", status: "pending" }]);
  assert.doesNotMatch(JSON.stringify(snapshot), /private/);

  await cli("route", "parent", "alice", "--no-timeline");
  assert.deepEqual(published.at(-1), { grants: [] });
  const route = await harness.runCli(["route", "parent", "alice"]);
  assert.match(route.stdout, /alice-child/);
});
