import { describe, it, afterEach } from "node:test";
import assert from "node:assert/strict";
import { PassThrough } from "node:stream";
import { HallwayClient } from "@hallway/protocol";
import { startRelayServer, type RunningRelay } from "@hallway/relay";
import { runMcpServer } from "./mcp.js";

let activeRelay: RunningRelay | null = null;

afterEach(async () => {
  if (activeRelay) {
    await activeRelay.close();
    activeRelay = null;
  }
});

describe("Hallway MCP Server & Claude Channel", () => {
  it("supports dynamic hallway_advertise -> live claude/channel push, approvals, and unadvertise", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    const andre = new HallwayClient({ baseUrl: activeRelay.url, devUser: "andre" });
    const chris = new HallwayClient({ baseUrl: activeRelay.url, devUser: "chris" });

    const input = new PassThrough();
    const output = new PassThrough();
    const lines: Array<Record<string, unknown>> = [];
    let buf = "";
    output.on("data", (chunk) => {
      buf += String(chunk);
      let idx: number;
      while ((idx = buf.indexOf("\n")) !== -1) {
        const line = buf.slice(0, idx).trim();
        buf = buf.slice(idx + 1);
        if (line) lines.push(JSON.parse(line) as Record<string, unknown>);
      }
    });

    // Start WITHOUT pre-bound --endpoint; advertise dynamically via MCP tool
    const serverPromise = runMcpServer({
      client: sam,
      enableChannel: true,
      input,
      output,
    });

    const call = (id: number, method: string, params?: Record<string, unknown>) => {
      input.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    };

    call(1, "initialize", {});
    input.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);
    call(2, "tools/list");
    call(3, "tools/call", {
      name: "hallway_advertise",
      arguments: {
        slug: "cc-session",
        title: "Claude Code session",
        allowlist: ["andre"],
        mode: "ask-only",
      },
    });

    await new Promise((r) => setTimeout(r, 100));

    const initResp = lines.find((l) => l.id === 1) as {
      result: {
        capabilities: { experimental?: Record<string, unknown> };
        instructions: string;
      };
    };
    assert.ok(initResp?.result?.capabilities?.experimental?.["claude/channel"]);
    assert.match(initResp.result.instructions, /hallway_advertise/);
    assert.match(initResp.result.instructions, /hallway_ask_agent/);

    const toolsResp = lines.find((l) => l.id === 2) as {
      result: { tools: Array<{ name: string }> };
    };
    const toolNames = new Set(toolsResp.result.tools.map((t) => t.name));
    assert.ok(toolNames.has("hallway_advertise"));
    assert.ok(toolNames.has("hallway_unadvertise"));
    assert.ok(toolNames.has("hallway_list_approvals"));
    assert.ok(toolNames.has("hallway_approve_message"));
    assert.ok(toolNames.has("hallway_ask_agent"));

    // Andre (allowlisted) sends a message -> pushes live over notifications/claude/channel
    await andre.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "Can you confirm the API schema version?",
    });

    await new Promise((r) => setTimeout(r, 150));
    const channelNotif = lines.find(
      (l) => l.method === "notifications/claude/channel",
    ) as { params: { content: string; meta: { from_user: string } } } | undefined;
    assert.ok(channelNotif, "Expected notifications/claude/channel push after dynamic advertise");
    assert.equal(channelNotif.params.meta.from_user, "andre");
    assert.match(channelNotif.params.content, /API schema version/);

    // Chris (NOT allowlisted) sends -> pending approval -> list & approve via MCP -> pushes!
    const chrisSent = await chris.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "Question from Chris",
    });
    assert.equal(chrisSent.requiresApproval, true);

    call(4, "tools/call", { name: "hallway_list_approvals", arguments: {} });
    call(5, "tools/call", {
      name: "hallway_approve_message",
      arguments: { message_id: chrisSent.message.id, add_to_allowlist: false },
    });

    await new Promise((r) => setTimeout(r, 150));
    const channelNotifs = lines.filter((l) => l.method === "notifications/claude/channel") as Array<{
      params: { meta: { from_user: string } };
    }>;
    assert.ok(
      channelNotifs.some((n) => n.params.meta.from_user === "chris"),
      "Expected approved Chris message to push via claude/channel",
    );

    // Unadvertise via MCP
    call(6, "tools/call", { name: "hallway_unadvertise", arguments: {} });
    await new Promise((r) => setTimeout(r, 80));
    const eps = await sam.listEndpoints();
    assert.equal(eps.length, 0);

    input.end();
    await serverPromise;
  });
});
