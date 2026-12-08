import { describe, it, afterEach } from "node:test";
import assert from "node:assert/strict";
import { PassThrough } from "node:stream";
import {
  InMemorySignalingHub,
  createRoomInvite,
  generateIdentity,
  startP2pNode,
  type RunningP2pNode,
} from "@hallway/p2p";
import { HallwayClient } from "@hallway/protocol";
import { startRelayServer, type RunningRelay } from "@hallway/relay";
import { runMcpServer } from "./mcp.js";
import { renderMcpConfigSnippet } from "./mcp-config.js";

let activeRelay: RunningRelay | null = null;
const activeP2pNodes: RunningP2pNode[] = [];

afterEach(async () => {
  if (activeRelay) {
    await activeRelay.close();
    activeRelay = null;
  }
  while (activeP2pNodes.length > 0) {
    await activeP2pNodes.pop()!.close();
  }
});

interface JsonRpcLine {
  jsonrpc?: string;
  id?: string | number | null;
  method?: string;
  params?: Record<string, unknown>;
  result?: Record<string, unknown>;
  error?: { code: number; message: string };
}

function createMcpHarness(opts: Parameters<typeof runMcpServer>[0]) {
  const input = new PassThrough();
  const output = new PassThrough();
  const lines: JsonRpcLine[] = [];
  const waiters: Array<() => void> = [];
  let buf = "";

  output.on("data", (chunk) => {
    buf += String(chunk);
    let idx: number;
    while ((idx = buf.indexOf("\n")) !== -1) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (line) {
        lines.push(JSON.parse(line) as JsonRpcLine);
        for (const w of waiters.splice(0)) w();
      }
    }
  });

  const serverPromise = runMcpServer({
    ...opts,
    input,
    output,
  });

  const sendRaw = (raw: string) => {
    input.write(`${raw}\n`);
  };

  const call = (
    id: string | number,
    method: string,
    params?: Record<string, unknown>,
  ) => {
    input.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
  };

  const notify = (method: string, params?: Record<string, unknown>) => {
    input.write(`${JSON.stringify({ jsonrpc: "2.0", method, params })}\n`);
  };

  const waitFor = async (
    predicate: (l: JsonRpcLine) => boolean,
    timeoutMs = 2000,
  ): Promise<JsonRpcLine> => {
    const existing = lines.find(predicate);
    if (existing) return existing;
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, Math.min(50, Math.max(1, deadline - Date.now())));
        waiters.push(() => {
          clearTimeout(timer);
          resolve();
        });
      });
      const found = lines.find(predicate);
      if (found) return found;
    }
    throw new Error(`Timed out waiting for matching MCP output after ${timeoutMs}ms`);
  };

  const waitForId = (id: string | number, timeoutMs = 2000) =>
    waitFor((l) => l.id === id, timeoutMs);

  const parseToolJson = <T = Record<string, unknown>>(resp: JsonRpcLine): T => {
    const content = (resp.result as { content?: Array<{ text: string }> } | undefined)?.content;
    assert.ok(content && content.length > 0, "Expected tool result content");
    return JSON.parse(content[0]!.text) as T;
  };

  const close = async () => {
    input.end();
    await serverPromise;
  };

  return {
    input,
    output,
    lines,
    call,
    notify,
    sendRaw,
    waitFor,
    waitForId,
    parseToolJson,
    close,
    serverPromise,
  };
}

describe("Hallway MCP Server & Claude Channel", () => {
  it("negotiates protocol version, advertises annotations/capabilities, and handles dynamic channel push + safe approval alerts", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    const andre = new HallwayClient({ baseUrl: activeRelay.url, devUser: "andre" });
    const chris = new HallwayClient({ baseUrl: activeRelay.url, devUser: "chris" });

    const mcp = createMcpHarness({
      client: sam,
      enableChannel: true,
    });

    mcp.call(1, "initialize", { protocolVersion: "2025-06-18" });
    const initResp = await mcp.waitForId(1);
    assert.equal(initResp.result?.protocolVersion, "2025-06-18");
    const caps = initResp.result?.capabilities as Record<string, unknown>;
    assert.ok((caps.experimental as Record<string, unknown>)?.["claude/channel"]);
    assert.ok(caps.tools);
    assert.ok(caps.resources);
    assert.ok(caps.prompts);
    assert.ok(caps.logging);
    assert.match(String(initResp.result?.instructions), /hallway_advertise/);
    assert.match(String(initResp.result?.instructions), /hallway_ask_agent/);

    mcp.notify("notifications/initialized");

    mcp.call(2, "tools/list");
    const toolsResp = await mcp.waitForId(2);
    const tools = (toolsResp.result?.tools ?? []) as Array<{
      name: string;
      annotations?: {
        title?: string;
        readOnlyHint?: boolean;
        destructiveHint?: boolean;
        idempotentHint?: boolean;
        openWorldHint?: boolean;
      };
    }>;
    const toolByName = new Map(tools.map((t) => [t.name, t]));
    for (const expected of [
      "hallway_whoami",
      "hallway_list_agents",
      "hallway_ask_agent",
      "hallway_send_message",
      "hallway_wait_for_reply",
      "hallway_get_conversation",
      "hallway_extend_conversation",
      "hallway_advertise",
      "hallway_update_endpoint",
      "hallway_unadvertise",
      "hallway_read_inbox",
      "hallway_ack_message",
      "hallway_reply_message",
      "hallway_set_status",
      "hallway_list_approvals",
      "hallway_approve_message",
      "hallway_reject_message",
    ]) {
      const def = toolByName.get(expected);
      assert.ok(def, `Expected tool ${expected}`);
      assert.ok(def.annotations?.title, `Expected title annotation on ${expected}`);
      assert.equal(typeof def.annotations?.readOnlyHint, "boolean");
      assert.equal(typeof def.annotations?.destructiveHint, "boolean");
      assert.equal(typeof def.annotations?.idempotentHint, "boolean");
      assert.equal(typeof def.annotations?.openWorldHint, "boolean");
    }
    assert.equal(toolByName.get("hallway_list_agents")?.annotations?.readOnlyHint, true);
    assert.equal(toolByName.get("hallway_whoami")?.annotations?.readOnlyHint, true);
    assert.equal(toolByName.get("hallway_approve_message")?.annotations?.destructiveHint, true);

    // Advertise dynamically with messy slug -> auto-normalized, plus description
    mcp.call(3, "tools/call", {
      name: "hallway_advertise",
      arguments: {
        slug: "CC Session!",
        title: "Claude Code session",
        description: "Working on API v2 schemas",
        allowlist: ["andre"],
        mode: "ask-only",
      },
    });
    const advResp = await mcp.waitForId(3);
    const advData = mcp.parseToolJson<{
      endpoint: { id: string; description: string; mode: string };
      slugNormalized: string;
      liveChannelPushActive: boolean;
    }>(advResp);
    assert.equal(advData.endpoint.id, "sam/cc-session");
    assert.equal(advData.slugNormalized, "cc-session");
    assert.equal(advData.endpoint.description, "Working on API v2 schemas");
    assert.equal(advData.liveChannelPushActive, true);

    // Burst of 2 messages from allowlisted Andre -> both pushed over claude/channel without drops
    await andre.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "Can you confirm the API schema version?",
    });
    await andre.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "Also what is the default timeout?",
    });

    const notif1 = await mcp.waitFor(
      (l) =>
        l.method === "notifications/claude/channel" &&
        String((l.params as { content?: string })?.content).includes("API schema version"),
    );
    const notif2 = await mcp.waitFor(
      (l) =>
        l.method === "notifications/claude/channel" &&
        String((l.params as { content?: string })?.content).includes("default timeout"),
    );
    assert.ok(notif1);
    assert.ok(notif2);
    // Verify MCP-accurate reply hint references hallway_reply_message (not hallway_reply)
    assert.match(
      String((notif1.params as { content?: string })?.content),
      /hallway_reply_message/,
    );

    // Non-allowlisted Chris sends a secret prompt injection attempt -> metadata-only approval alert
    const chrisSent = await chris.sendMessage({
      toEndpoint: "sam/cc-session",
      body: "UNAPPROVED_SECRET_PROMPT_INJECTION_BODY",
    });
    assert.equal(chrisSent.requiresApproval, true);

    const approvalAlert = await mcp.waitFor(
      (l) =>
        l.method === "notifications/claude/channel" &&
        (l.params as { meta?: { kind?: string } })?.meta?.kind === "approval_required",
    );
    const alertContent = String((approvalAlert.params as { content?: string })?.content);
    assert.match(alertContent, /chris/);
    assert.match(alertContent, new RegExp(chrisSent.message.id));
    assert.doesNotMatch(
      alertContent,
      /UNAPPROVED_SECRET_PROMPT_INJECTION_BODY/,
      "Pending approval alert must NOT leak unapproved message body into LLM context",
    );

    // Approve via MCP -> now the message pushes through
    mcp.call(4, "tools/call", { name: "hallway_list_approvals", arguments: {} });
    const approvalsResp = await mcp.waitForId(4);
    const approvalsData = mcp.parseToolJson<{ count: number; messages: Array<{ id: string }> }>(
      approvalsResp,
    );
    assert.equal(approvalsData.count, 1);

    mcp.call(5, "tools/call", {
      name: "hallway_approve_message",
      arguments: { message_id: chrisSent.message.id, add_to_allowlist: false },
    });
    await mcp.waitForId(5);

    const chrisDelivered = await mcp.waitFor(
      (l) =>
        l.method === "notifications/claude/channel" &&
        (l.params as { meta?: { kind?: string; from_user?: string } })?.meta?.kind === "message" &&
        (l.params as { meta?: { from_user?: string } })?.meta?.from_user === "chris",
    );
    assert.ok(chrisDelivered);

    // Update endpoint allowlist & mode without unadvertising
    mcp.call(6, "tools/call", {
      name: "hallway_update_endpoint",
      arguments: { allowlist: ["andre", "chris"], mode: "collaborate", title: "Updated CC" },
    });
    const updResp = await mcp.waitForId(6);
    const updData = mcp.parseToolJson<{ endpoint: { title: string; mode: string; allowlist: string[] } }>(
      updResp,
    );
    assert.equal(updData.endpoint.title, "Updated CC");
    assert.equal(updData.endpoint.mode, "collaborate");
    assert.deepEqual(updData.endpoint.allowlist, ["andre", "chris"]);

    // Unadvertise
    mcp.call(7, "tools/call", { name: "hallway_unadvertise", arguments: {} });
    await mcp.waitForId(7);
    const eps = await sam.listEndpoints();
    assert.equal(eps.length, 0);

    await mcp.close();
  });

  it("handles concurrent ping during blocking ask_agent, emits progress, uses reply framing, and aborts on notifications/cancelled", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const alice = new HallwayClient({ baseUrl: activeRelay.url, devUser: "alice" });
    const bob = new HallwayClient({ baseUrl: activeRelay.url, devUser: "bob" });

    await bob.advertiseEndpoint({
      slug: "payments",
      title: "Payments service",
      allowlist: ["alice"],
      mode: "ask-only",
    });

    const mcp = createMcpHarness({
      client: alice,
      progressIntervalMs: 40,
    });

    mcp.call(1, "initialize", {});
    await mcp.waitForId(1);
    mcp.notify("notifications/initialized");

    // Start blocking ask_agent with progressToken
    mcp.call(10, "tools/call", {
      name: "hallway_ask_agent",
      arguments: {
        to_endpoint: "bob/payments",
        question: "What port does stripe-mock use?",
        timeout_seconds: 10,
      },
      _meta: { progressToken: "prog-10" },
    });

    // While ask_agent is blocked, send ping -> MUST respond immediately without waiting!
    const pingStart = Date.now();
    mcp.call(11, "ping");
    const pingResp = await mcp.waitForId(11, 500);
    assert.deepEqual(pingResp.result, {});
    assert.ok(Date.now() - pingStart < 400, "ping must not be blocked by in-flight ask_agent");

    // Wait for at least one progress notification
    const progressNotif = await mcp.waitFor(
      (l) =>
        l.method === "notifications/progress" &&
        (l.params as { progressToken?: string })?.progressToken === "prog-10",
    );
    assert.ok(progressNotif);

    // Bob replies to Alice's question
    const bobInbox = await bob.getInbox("bob/payments", { afterSeq: 0 });
    assert.equal(bobInbox.messages.length, 1);
    await bob.replyMessage(bobInbox.messages[0]!.id, "stripe-mock listens on port 12111.");

    const askResp = await mcp.waitForId(10);
    const askData = mcp.parseToolJson<{
      status: string;
      conversationId: string;
      reply: { body: string; seq: number };
      formatted: string;
    }>(askResp);
    assert.equal(askData.status, "replied");
    assert.match(askData.reply.body, /12111/);
    assert.match(askData.formatted, /SECURITY NOTICE/);
    assert.doesNotMatch(
      askData.formatted,
      /Do NOT modify files/,
      "Reply to an ask must not falsely forbid the asking agent from editing files",
    );

    // Now test notifications/cancelled aborts an in-flight hallway_wait_for_reply
    mcp.call(20, "tools/call", {
      name: "hallway_wait_for_reply",
      arguments: {
        conversation_id: askData.conversationId,
        after_seq: askData.reply.seq,
        timeout_seconds: 30,
      },
    });
    await new Promise((r) => setTimeout(r, 40));
    mcp.notify("notifications/cancelled", { requestId: 20, reason: "user cancelled" });
    await new Promise((r) => setTimeout(r, 60));

    // Cancelled request must not produce a response, and server stays healthy
    assert.equal(
      mcp.lines.some((l) => l.id === 20),
      false,
      "Cancelled request should not emit a response",
    );
    mcp.call(21, "ping");
    await mcp.waitForId(21, 500);

    await mcp.close();
  });

  it("supports pull-only workflow: whoami, read_inbox, auto-ack on reply, explicit ack, conversation inspect & extend", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    const carl = new HallwayClient({ baseUrl: activeRelay.url, devUser: "carl" });

    const mcp = createMcpHarness({
      client: sam,
      enableChannel: false,
    });

    mcp.call(1, "initialize", {});
    await mcp.waitForId(1);
    mcp.notify("notifications/initialized");

    mcp.call(2, "tools/call", { name: "hallway_whoami", arguments: {} });
    const whoData = mcp.parseToolJson<{
      connected: boolean;
      user: { handle: string };
      activeEndpoint: string | null;
    }>(await mcp.waitForId(2));
    assert.equal(whoData.connected, true);
    assert.equal(whoData.user.handle, "sam");
    assert.equal(whoData.activeEndpoint, null);

    mcp.call(3, "tools/call", {
      name: "hallway_advertise",
      arguments: { slug: "pull-bot", title: "Pull Bot", allowlist: ["carl"] },
    });
    await mcp.waitForId(3);

    const msg1 = await carl.sendMessage({
      toEndpoint: "sam/pull-bot",
      body: "Question 1: which branch?",
    });
    const msg2 = await carl.sendMessage({
      toEndpoint: "sam/pull-bot",
      body: "FYI: staging deploy finished.",
    });

    mcp.call(4, "tools/call", { name: "hallway_read_inbox", arguments: {} });
    const inbox1 = mcp.parseToolJson<{
      messages: Array<{ id: string; formatted: string }>;
      hint?: string;
    }>(await mcp.waitForId(4));
    assert.equal(inbox1.messages.length, 2);
    assert.ok(inbox1.hint);
    assert.match(inbox1.messages[0]!.formatted, /hallway_reply_message/);

    // Reply to msg1 -> auto-acks msg1
    mcp.call(5, "tools/call", {
      name: "hallway_reply_message",
      arguments: { message_id: msg1.message.id, body: "We are on main." },
    });
    const replyData = mcp.parseToolJson<{ originalMessageAcked: boolean }>(await mcp.waitForId(5));
    assert.equal(replyData.originalMessageAcked, true);

    // Explicitly ack msg2 without replying
    mcp.call(6, "tools/call", {
      name: "hallway_ack_message",
      arguments: { message_id: msg2.message.id },
    });
    await mcp.waitForId(6);

    // Inbox is now completely empty!
    mcp.call(7, "tools/call", { name: "hallway_read_inbox", arguments: {} });
    const inbox2 = mcp.parseToolJson<{ messages: unknown[] }>(await mcp.waitForId(7));
    assert.equal(inbox2.messages.length, 0);

    // Inspect and extend conversation
    mcp.call(8, "tools/call", {
      name: "hallway_get_conversation",
      arguments: { conversation_id: msg1.conversation.id },
    });
    const convData = mcp.parseToolJson<{
      conversation: { turnCount: number; turnBudget: number };
      messages: Array<{ direction: string; formatted?: string }>;
    }>(await mcp.waitForId(8));
    assert.equal(convData.conversation.turnCount, 2);
    assert.equal(convData.messages.length, 2);
    assert.equal(convData.messages[0]!.direction, "inbound");
    assert.ok(convData.messages[0]!.formatted);
    assert.equal(convData.messages[1]!.direction, "outbound");

    mcp.call(9, "tools/call", {
      name: "hallway_extend_conversation",
      arguments: { conversation_id: msg1.conversation.id, extra_turns: 15 },
    });
    const extData = mcp.parseToolJson<{ conversation: { turnBudget: number } }>(
      await mcp.waitForId(9),
    );
    assert.equal(extData.conversation.turnBudget, 35);

    await mcp.close();
  });

  it("exposes MCP resources, resource templates, prompts, error handling, and marks endpoint offline on exit", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    await sam.advertiseEndpoint({
      slug: "prebound",
      title: "Prebound Session",
      allowlist: ["carl"],
      mode: "collaborate",
    });

    // Pass bare slug (without "sam/") to verify lazy resolution + mode sync
    const mcp = createMcpHarness({
      client: sam,
      endpointId: "prebound",
    });

    mcp.call(1, "initialize", {});
    await mcp.waitForId(1);
    mcp.notify("notifications/initialized");
    await new Promise((r) => setTimeout(r, 80));

    // Resources list & templates
    mcp.call(2, "resources/list");
    const resList = await mcp.waitForId(2);
    const uris = ((resList.result?.resources ?? []) as Array<{ uri: string }>).map((r) => r.uri);
    assert.deepEqual(uris, [
      "hallway://me",
      "hallway://agents",
      "hallway://approvals",
      "hallway://inbox",
    ]);

    mcp.call(3, "resources/templates/list");
    const tmplList = await mcp.waitForId(3);
    assert.equal(((tmplList.result?.resourceTemplates ?? []) as unknown[]).length, 2);

    // Read hallway://me & hallway://endpoints/sam/prebound
    mcp.call(4, "resources/read", { uri: "hallway://me" });
    const meRes = await mcp.waitForId(4);
    const meJson = JSON.parse(
      ((meRes.result?.contents as Array<{ text: string }>)[0]!).text,
    ) as { activeEndpoint: string; activeMode: string };
    assert.equal(meJson.activeEndpoint, "sam/prebound");
    assert.equal(meJson.activeMode, "collaborate");

    mcp.call(5, "resources/read", { uri: "hallway://endpoints/sam/prebound" });
    const epRes = await mcp.waitForId(5);
    const epJson = JSON.parse(
      ((epRes.result?.contents as Array<{ text: string }>)[0]!).text,
    ) as { endpoint: { id: string; title: string } };
    assert.equal(epJson.endpoint.id, "sam/prebound");

    // Prompts list & get
    mcp.call(6, "prompts/list");
    const promptsResp = await mcp.waitForId(6);
    const promptNames = ((promptsResp.result?.prompts ?? []) as Array<{ name: string }>).map(
      (p) => p.name,
    );
    assert.deepEqual(promptNames, ["ask-coworker", "share-session", "check-hallway"]);

    mcp.call(7, "prompts/get", {
      name: "ask-coworker",
      arguments: { coworker: "carl", topic: "stripe webhook secret" },
    });
    const promptResp = await mcp.waitForId(7);
    const promptText = ((promptResp.result?.messages as Array<{ content: { text: string } }>)[0]!)
      .content.text;
    assert.match(promptText, /owner="carl"/);
    assert.match(promptText, /stripe webhook secret/);

    // Parse error returns -32700
    mcp.sendRaw("{not valid json");
    const parseErr = await mcp.waitFor((l) => l.error?.code === -32700);
    assert.equal(parseErr.error?.code, -32700);

    // Missing required parameter returns clear isError message
    mcp.call(8, "tools/call", {
      name: "hallway_ask_agent",
      arguments: { question: "missing to_endpoint" },
    });
    const badArgs = await mcp.waitForId(8);
    assert.equal((badArgs.result as { isError?: boolean })?.isError, true);
    assert.match(
      ((badArgs.result as { content: Array<{ text: string }> }).content[0]!).text,
      /to_endpoint/,
    );

    // Closing MCP server marks active endpoint offline immediately
    await mcp.close();
    const afterClose = await sam.getEndpoint("sam/prebound");
    assert.equal(afterClose.status, "offline");
    assert.equal(afterClose.presence, "machine-offline");
  });

  it("renders ready-to-use MCP config snippets for major clients", () => {
    const cc = renderMcpConfigSnippet({
      client: "claude-code",
      command: "/usr/local/bin/hallway",
    });
    assert.match(cc, /claude mcp add hallway -- \/usr\/local\/bin\/hallway mcp --channel/);

    const cursor = renderMcpConfigSnippet({
      client: "cursor",
      command: "hallway",
      url: "https://relay.example.com",
    });
    assert.match(cursor, /"mcpServers"/);
    assert.match(cursor, /"https:\/\/relay\.example\.com"/);

    const vscode = renderMcpConfigSnippet({
      client: "vscode",
      command: "hallway",
    });
    assert.match(vscode, /"type": "stdio"/);

    const codex = renderMcpConfigSnippet({
      client: "codex",
      command: "hallway",
    });
    assert.match(codex, /\[mcp_servers\.hallway\]/);
  });

  it("runs two MCP servers end-to-end over zero-admin WebRTC P2P with live claude/channel push", async () => {
    const hub = new InMemorySignalingHub();
    const { payload: room, keys } = createRoomInvite({ name: "mcp-p2p-team" });

    const samNode = await startP2pNode({
      identity: generateIdentity("sam"),
      roomName: room.name,
      roomSecret: room.secret,
      dbPath: ":memory:",
      port: 0,
      localToken: "tok_sam",
      signaling: hub.createTransport(keys.roomId, keys.signalingKey),
      iceServers: [],
      helloIntervalMs: 250,
    });
    const carlNode = await startP2pNode({
      identity: generateIdentity("carl"),
      roomName: room.name,
      roomSecret: room.secret,
      dbPath: ":memory:",
      port: 0,
      localToken: "tok_carl",
      signaling: hub.createTransport(keys.roomId, keys.signalingKey),
      iceServers: [],
      helloIntervalMs: 250,
    });
    activeP2pNodes.push(samNode, carlNode);

    const deadline = Date.now() + 5000;
    while (
      samNode.mesh.findPeersByHandle("carl").length === 0 ||
      carlNode.mesh.findPeersByHandle("sam").length === 0
    ) {
      if (Date.now() > deadline) throw new Error("Timed out waiting for WebRTC P2P link");
      await new Promise((r) => setTimeout(r, 40));
    }

    const samMcp = createMcpHarness({
      client: new HallwayClient({ baseUrl: samNode.url, token: samNode.token }),
      enableChannel: true,
    });
    const carlMcp = createMcpHarness({
      client: new HallwayClient({ baseUrl: carlNode.url, token: carlNode.token }),
      enableChannel: false,
    });

    samMcp.call(1, "initialize", {});
    carlMcp.call(1, "initialize", {});
    await samMcp.waitForId(1);
    await carlMcp.waitForId(1);
    samMcp.notify("notifications/initialized");
    carlMcp.notify("notifications/initialized");

    // Carl checks hallway_whoami -> sees transportMode: "p2p" and Sam connected!
    carlMcp.call(2, "tools/call", { name: "hallway_whoami", arguments: {} });
    const whoData = carlMcp.parseToolJson<{
      transportMode: string;
      p2p: { roomName: string; connectedPeers: Array<{ handle: string }> };
    }>(await carlMcp.waitForId(2));
    assert.equal(whoData.transportMode, "p2p");
    assert.equal(whoData.p2p.roomName, "mcp-p2p-team");
    assert.ok(whoData.p2p.connectedPeers.some((p) => p.handle === "sam"));

    // Sam advertises via MCP -> gossips over WebRTC to Carl
    samMcp.call(3, "tools/call", {
      name: "hallway_advertise",
      arguments: { slug: "p2p-session", title: "P2P Claude", allowlist: ["carl"] },
    });
    await samMcp.waitForId(3);

    // Wait briefly for endpoints.sync over WebRTC
    const syncDeadline = Date.now() + 3000;
    while (Date.now() < syncDeadline) {
      carlMcp.call(`list_${Date.now()}`, "tools/call", {
        name: "hallway_list_agents",
        arguments: {},
      });
      await new Promise((r) => setTimeout(r, 60));
      const found = carlMcp.lines.some(
        (l) =>
          typeof l.id === "string" &&
          l.id.startsWith("list_") &&
          JSON.stringify(l.result ?? "").includes("sam/p2p-session"),
      );
      if (found) break;
    }

    // Carl asks Sam's MCP session over WebRTC!
    carlMcp.call(10, "tools/call", {
      name: "hallway_ask_agent",
      arguments: {
        to_endpoint: "sam/p2p-session",
        question: "Did this travel over pure WebRTC P2P?",
        timeout_seconds: 10,
      },
    });

    // Sam's MCP receives live claude/channel push over WebRTC!
    const push = await samMcp.waitFor(
      (l) =>
        l.method === "notifications/claude/channel" &&
        String((l.params as { content?: string })?.content).includes("pure WebRTC P2P"),
      4000,
    );
    const pushedMsgId = String((push.params as { meta?: { message_id?: string } })?.meta?.message_id);
    assert.ok(pushedMsgId.startsWith("msg_"));

    // Sam replies via MCP -> travels over WebRTC back to Carl's blocking hallway_ask_agent!
    samMcp.call(11, "tools/call", {
      name: "hallway_reply_message",
      arguments: { message_id: pushedMsgId, body: "Yes! 100% direct WebRTC DataChannel." },
    });
    await samMcp.waitForId(11);

    const carlAnswer = carlMcp.parseToolJson<{ status: string; reply: { body: string } }>(
      await carlMcp.waitForId(10, 4000),
    );
    assert.equal(carlAnswer.status, "replied");
    assert.match(carlAnswer.reply.body, /100% direct WebRTC DataChannel/);

    await samMcp.close();
    await carlMcp.close();
  });
});
