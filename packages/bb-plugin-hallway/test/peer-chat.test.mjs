import assert from "node:assert/strict";
import test from "node:test";
import { JSDOM } from "jsdom";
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

test("the BB peer view shows idle replies, keeps drafts and reuses the ID on a second send", async (t) => {
  const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://bb.test" });
  Object.assign(globalThis, {
    window: dom.window, document: dom.window.document, HTMLElement: dom.window.HTMLElement,
    MutationObserver: dom.window.MutationObserver,
  });
  const { renderSlot, loadPluginApp } = await import("@get-bb/plugin-sdk/testing/app");
  const { fireEvent, waitFor } = await import("@testing-library/react");
  globalThis.__bbPluginRuntime = { jsxRuntime: await import("react/jsx-runtime"), sonner: await import("sonner") };
  const app = await loadPluginApp(() => import("../dist/app.js"));
  const sent = [];
  const messages = [];
  const endpoint = { id: endpointId, owner: "owner", title: "Room", presence: "online", mode: "collaborate" };
  let mounted;
  const mount = () => renderSlot(app.navPanels[0], { subPath: "peer/" + endpointId }, {
    pluginId: "hallway",
    rpc: {
      state: () => ({
        relayConnected: true, relayUrl: "fixture", me: { handle: "guest" },
        directory: [endpoint], sharedThreads: [], forks: [], approvals: [],
      }),
      candidate_threads: () => ({ threads: [] }),
      thread_view: () => ({ state: "unavailable" }),
      peer_chat: () => ({ conversationId: messages.length ? conversation.id : null, messages: [...messages] }),
      send_message: (args) => {
        sent.push(args);
        messages.push({ ...first, id: "msg_" + sent.length, body: args.body });
        return { conversationId: conversation.id, messageId: messages.at(-1).id, targetPresence: "online", requiresApproval: false };
      },
    },
  });
  mounted = mount();
  t.after(async () => { await mounted.lifecycle.unmount(); dom.window.close(); });
  const edit = async (value) => fireEvent.change(await mounted.findByLabelText("Message " + endpointId), { target: { value } });
  async function send(body) {
    await edit(body);
    const button = mounted.getByRole("button", { name: "Send message" });
    await waitFor(() => assert.equal(button.disabled, false));
    fireEvent.click(button);
    await mounted.findByText(body, { selector: "div" });
  }
  await send("First question");
  assert.ok(mounted.inspection.rpcCalls.some((r) => r.method === "thread_view"));
  messages.push({ ...first, fromEndpoint: endpointId, toEndpoint: first.fromEndpoint, body: "An idle reply" });
  await mounted.behavior.emitRealtime("hallway-chat-changed", { conversationId: conversation.id });
  await mounted.findByText("An idle reply");
  await send("Second question");
  assert.equal(sent[1].conversationId, conversation.id);
  await edit("Not sent yet");
  await mounted.lifecycle.unmount();
  mounted = mount();
  await mounted.findByDisplayValue("Not sent yet");
});
