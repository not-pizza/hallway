import assert from "node:assert/strict";
import test from "node:test";
import { createFakePluginHost } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

const endpointId = "owner/room";
const conversation = {
  id: "conv_saved", targetEndpoint: endpointId, initiatorEndpoint: "guest/_adhoc",
};
const first = {
  id: "msg_first", seq: 1, conversationId: conversation.id, fromUser: "guest",
  fromEndpoint: "guest/_adhoc", toUser: "owner", toEndpoint: endpointId, state: "delivered",
  body: "First question", replyTo: null, createdAt: 1, updatedAt: 2, ackedAt: null,
};

test("peer composer restores its conversation, reuses it and rejects a different destination", async (t) => {
  let { bb, harness } = createFakePluginHost({ pluginId: "hallway" });
  t.after(() => harness.lifecycle.dispose());
  const sent = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    const { pathname } = new URL(url);
    if (pathname.endsWith("/whoami")) return Response.json({ handle: "guest" });
    if (pathname.endsWith("/messages")) {
      sent.push(JSON.parse(init.body));
      return Response.json({ conversation, message: first, targetPresence: "online", requiresApproval: false });
    }
    if (pathname.endsWith("/conv_saved")) return Response.json({ conversation, messages: [first] });
    assert.fail(pathname);
  });
  await hallway(bb);
  const read = () => harness.behavior.callRpc("peer_chat", { endpointId });
  assert.equal((await read()).conversationId, null);
  await harness.behavior.callRpc("send_message", { toEndpoint: endpointId, body: first.body });
  ({ harness } = await harness.lifecycle.reload(hallway));
  assert.deepEqual((await read()).messages, [first]);
  await harness.behavior.callRpc("send_message", {
    toEndpoint: endpointId, body: "Another", conversationId: conversation.id,
  });
  assert.equal(sent[1].conversationId, conversation.id);
  await assert.rejects(harness.behavior.callRpc("send_message", {
    toEndpoint: "other/room", body: "Wrong", conversationId: conversation.id,
  }), /different Hallway thread/);
  assert.equal(sent.length, 2);
});

test("native discovery returns only authorized shares without a frontend bundle", async (t) => {
  const manifest = (await import("../package.json", { with: { type: "json" } })).default;
  assert.equal(manifest.bb.app, undefined);
  const { bb, harness } = createFakePluginHost({ pluginId: "hallway" });
  t.after(() => harness.lifecycle.dispose());
  t.mock.method(globalThis, "fetch", async (url) => {
    const { pathname, searchParams } = new URL(url);
    if (pathname.endsWith("/whoami")) return Response.json({ handle: "guest" });
    assert.equal(pathname, "/v1/endpoints");
    assert.equal(searchParams.get("owner"), "owner");
    assert.equal(searchParams.get("q"), "Build");
    return Response.json({ endpoints: [
      { id: endpointId, title: "Build", owner: "owner", allowlist: ["guest", "another"] },
      { id: "owner/code", title: "Private", owner: "owner", allowlist: ["another"] },
      { id: "guest/foo", title: "My share", owner: "guest", allowlist: ["*"] },
    ] });
  });
  await hallway(bb);
  const result = await harness.behavior.callAgentTool("hallway_shared_with_me", { owner: "owner", query: "Build" });
  assert.match(JSON.stringify(result), /Build/);
  assert.doesNotMatch(JSON.stringify(result), /another|Private|My share|allowlist/);
});
