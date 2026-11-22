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
  it("supports list_agents, blocking ask_agent, and claude/channel push notifications", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    const andre = new HallwayClient({ baseUrl: activeRelay.url, devUser: "andre" });

    await sam.advertiseEndpoint({
      slug: "cc-session",
      title: "Claude Code session",
      allowlist: ["andre"],
      mode: "ask-only",
    });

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

    const serverPromise = runMcpServer({
      client: sam,
      endpointId: "sam/cc-session",
      mode: "ask-only",
      enableChannel: true,
      input,
      output,
    });

    // 1. Initialize with claude/channel capability
    input.write(`${JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} })}\n`);
    input.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);
    input.write(`${JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list" })}\n`);

    await new Promise((r) => setTimeout(r, 80));
    const initResp = lines.find((l) => l.id === 1) as {
      result: { capabilities: { experimental?: Record<string, unknown> } };
    };
    assert.ok(initResp?.result?.capabilities?.experimental?.["claude/channel"]);

    const toolsResp = lines.find((l) => l.id === 2) as {
      result: { tools: Array<{ name: string }> };
    };
    assert.ok(toolsResp.result.tools.some((t) => t.name === "hallway_ask_agent"));

    // 2. Andre sends a message -> Sam's MCP server pushes notifications/claude/channel
    await andre.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "Can you confirm the API schema version?",
    });

    await new Promise((r) => setTimeout(r, 150));
    const channelNotif = lines.find(
      (l) => l.method === "notifications/claude/channel",
    ) as { params: { content: string; meta: { from_user: string } } } | undefined;
    assert.ok(channelNotif, "Expected notifications/claude/channel push");
    assert.equal(channelNotif.params.meta.from_user, "andre");
    assert.match(channelNotif.params.content, /API schema version/);

    input.end();
    await serverPromise;
  });
});
