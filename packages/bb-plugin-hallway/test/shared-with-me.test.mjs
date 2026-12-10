import assert from "node:assert/strict";
import test from "node:test";
import { createFakePluginHost } from "@get-bb/plugin-sdk/testing";
import hallway from "../dist/server.js";

test("the recipient sees authorized coworker BB threads, including offline shares", async (t) => {
  let recipient = "marcus";
  const endpoint = (id, allowlist, overrides = {}) => ({
    id, owner: id.split("/")[0], title: id, agentKind: "bb-claude-code",
    presence: "online", allowlist, ...overrides,
  });
  const wafer = endpoint("sam/wafer-os", ["marcus"]);
  const endpoints = [
    wafer,
    endpoint("sam/offline", ["*"], { presence: "machine-offline" }),
    endpoint("sam/ask-first", []),
    endpoint("sam/other", ["riley"]),
    endpoint("marcus/mine", ["*"]),
    endpoint("sam/cli", ["marcus"], { agentKind: "cli" }),
  ];
  t.mock.method(globalThis, "fetch", async (url) => {
    const { pathname, searchParams } = new URL(url);
    if (pathname === "/v1/whoami") return Response.json({ handle: recipient });
    assert.equal(pathname, "/v1/endpoints");
    assert.equal(searchParams.get("include_offline"), "1");
    return Response.json({ endpoints });
  });
  const { bb, harness } = createFakePluginHost({ pluginId: "hallway" });
  t.after(() => harness.lifecycle.dispose());
  await hallway(bb);
  const read = async () => (await harness.behavior.callRpc("shared_with_me", null)).threads;
  assert.deepEqual(await read(), [
    { id: "sam/offline", title: "sam/offline", presence: "machine-offline" },
    { id: wafer.id, title: wafer.title, presence: "online" },
  ]);
  wafer.allowlist = ["riley"];
  assert.deepEqual((await read()).map((thread) => thread.id), ["sam/offline"]);
  recipient = "riley";
  assert.deepEqual((await read()).map((thread) => thread.id),
    ["marcus/mine", "sam/offline", "sam/other", "sam/wafer-os"]);
});
