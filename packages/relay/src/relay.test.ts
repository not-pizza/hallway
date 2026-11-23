import { describe, it, afterEach } from "node:test";
import assert from "node:assert/strict";
import { HallwayClient, HallwayClientError, type WakeupEvent } from "@hallway/protocol";
import { startRelayServer, type RunningRelay } from "./server.js";

let activeRelay: RunningRelay | null = null;

afterEach(async () => {
  if (activeRelay) {
    await activeRelay.close();
    activeRelay = null;
  }
});

describe("Hallway Relay", () => {
  it("authenticates via Tailscale headers and rejects unauthenticated requests", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: false,
      trustTailscaleHeaders: true,
    });

    const unauth = await fetch(`${activeRelay.url}/v1/whoami`);
    assert.equal(unauth.status, 401);

    const tsRes = await fetch(`${activeRelay.url}/v1/whoami`, {
      headers: {
        "Tailscale-User-Login": "Sam.Hall@example.com",
        "Tailscale-User-Name": "Sam Hall",
      },
    });
    assert.equal(tsRes.status, 200);
    const user = (await tsRes.json()) as { handle: string; authMethod: string };
    assert.equal(user.handle, "sam.hall");
    assert.equal(user.authMethod, "tailscale");

    // Bearer token auth also works
    const token = activeRelay.store.createToken("alice", "pilot");
    const aliceClient = new HallwayClient({ baseUrl: activeRelay.url, token });
    const aliceWho = await aliceClient.whoami();
    assert.equal(aliceWho.handle, "alice");
    assert.equal(aliceWho.authMethod, "bearer");
  });

  it("restricts relay access when allowedUsers is configured and serves /install.sh", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
      allowedUsers: ["sam", "carl", "james"],
      publicBaseUrl: "https://vanilla.tail1fe69a.ts.net:8844",
    });

    const samRes = await fetch(`${activeRelay.url}/v1/whoami`, {
      headers: { "x-hallway-dev-user": "sam" },
    });
    assert.equal(samRes.status, 200);

    const blockedRes = await fetch(`${activeRelay.url}/v1/whoami`, {
      headers: { "x-hallway-dev-user": "otheruser" },
    });
    assert.equal(blockedRes.status, 403);

    const installRes = await fetch(`${activeRelay.url}/install.sh`, {
      headers: { "x-hallway-dev-user": "carl" },
    });
    assert.equal(installRes.status, 200);
    const script = await installRes.text();
    assert.match(script, /https:\/\/vanilla\.tail1fe69a\.ts\.net:8844/);
    assert.match(script, /hallway\.mjs/);
  });

  it("enforces allowlists, approvals, conversation-scoped reply grants, and adhoc pull-only replies", async () => {
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    const andre = new HallwayClient({ baseUrl: activeRelay.url, devUser: "andre" });
    const chris = new HallwayClient({ baseUrl: activeRelay.url, devUser: "chris" });

    // Sam advertises an endpoint allowing only andre
    const ep = await sam.advertiseEndpoint({
      slug: "auth-refactor",
      title: "Auth refactor",
      allowlist: ["andre"],
      mode: "ask-only",
      agentKind: "bb-claude",
    });
    assert.equal(ep.id, "sam/auth-refactor");
    assert.equal(ep.presence, "online");

    // Andre is on allowlist -> queued immediately (no endpoint needed on andre's side: uses andre/_adhoc)
    const sent1 = await andre.sendMessage({
      toEndpoint: "sam/auth-refactor",
      body: "Does the new token middleware support refresh rotation?",
    });
    assert.equal(sent1.requiresApproval, false);
    assert.equal(sent1.message.state, "queued");
    assert.equal(sent1.message.fromEndpoint, "andre/_adhoc");
    assert.equal(sent1.conversation.turnCount, 1);

    // Sam fetches inbox via monotonic cursor -> transitions queued -> delivered
    const inbox1 = await sam.getInbox("sam/auth-refactor", { afterSeq: 0 });
    assert.equal(inbox1.messages.length, 1);
    assert.equal(inbox1.messages[0]!.state, "delivered");
    const cursor1 = inbox1.cursor;

    // Sam replies to andre/_adhoc using conversation-scoped reply grant (andre never advertised an endpoint!)
    const reply1 = await sam.replyMessage(
      sent1.message.id,
      "Yes, refresh tokens rotate on every use with a 30s grace window.",
    );
    assert.equal(reply1.requiresApproval, false);
    assert.equal(reply1.message.toEndpoint, "andre/_adhoc");
    assert.equal(reply1.conversation.turnCount, 2);

    // Andre can read reply via waitForReply
    const waited = await andre.waitForReply(sent1.conversation.id, {
      afterSeq: sent1.message.seq,
      timeoutMs: 100,
    });
    assert.ok(waited.reply);
    assert.match(waited.reply.body, /grace window/);

    // Chris is NOT on allowlist -> goes to pending-approval
    const chrisSent = await chris.sendMessage({
      toEndpoint: "sam/auth-refactor",
      body: "Hey, quick question about OAuth scopes",
    });
    assert.equal(chrisSent.requiresApproval, true);
    assert.equal(chrisSent.message.state, "pending-approval");

    // Does not appear in Sam's inbox yet
    const inbox2 = await sam.getInbox("sam/auth-refactor", { afterSeq: cursor1 });
    assert.equal(inbox2.messages.length, 0);

    // Appears in Sam's pending approvals
    const approvals = await sam.listApprovals();
    assert.equal(approvals.length, 1);
    assert.equal(approvals[0]!.id, chrisSent.message.id);

    // Sam approves Chris and adds him to allowlist
    const approved = await sam.approveMessage(chrisSent.message.id, {
      addToAllowlist: true,
    });
    assert.equal(approved.state, "queued");

    // Now Chris's message appears in Sam's inbox
    const inbox3 = await sam.getInbox("sam/auth-refactor", { afterSeq: cursor1 });
    assert.equal(inbox3.messages.length, 1);
    assert.equal(inbox3.messages[0]!.fromUser, "chris");

    // Ack works and hides message from subsequent default inbox queries from seq 0
    await sam.ackMessage(inbox3.messages[0]!.id);
    await sam.ackMessage(sent1.message.id);
    const inboxClean = await sam.getInbox("sam/auth-refactor", { afterSeq: 0 });
    assert.equal(inboxClean.messages.length, 0);

    // Next message from Chris goes straight through because he was added to allowlist
    const chrisNext = await chris.sendMessage({
      toEndpoint: "sam/auth-refactor",
      body: "Thanks, one more question about PKCE.",
    });
    assert.equal(chrisNext.requiresApproval, false);
  });

  it("enforces turn budgets, extensions, offline presence TTL, SSE wakeups, and audit log", async () => {
    let fakeNow = 1_700_000_000_000;
    activeRelay = await startRelayServer({
      dbPath: ":memory:",
      port: 0,
      allowDevAuth: true,
      rateLimitPerMinute: 100,
      nowFn: () => fakeNow,
    });

    const sam = new HallwayClient({ baseUrl: activeRelay.url, devUser: "sam" });
    await sam.advertiseEndpoint({
      slug: "mac-agent",
      title: "Mac agent",
      allowlist: ["*"],
      ttlMs: 30_000,
    });
    await sam.advertiseEndpoint({
      slug: "vanilla-agent",
      title: "Vanilla agent",
      allowlist: ["*"],
      ttlMs: 30_000,
    });

    // Subscribe to SSE wakeups on vanilla-agent
    const events: WakeupEvent[] = [];
    const connected = new Promise<void>((resolve) => {
      const sub = sam.subscribeEvents({
        endpointId: "sam/vanilla-agent",
        onConnect: () => resolve(),
        onEvent: (evt) => events.push(evt),
      });
      // close after test via cleanup below
      setTimeout(() => sub.close(), 1500).unref();
    });
    await connected;

    // Exchange 20 messages (hits default budget of 20)
    let convId: string | undefined;
    for (let i = 0; i < 20; i++) {
      const to = i % 2 === 0 ? "sam/vanilla-agent" : "sam/mac-agent";
      const from = i % 2 === 0 ? "sam/mac-agent" : "sam/vanilla-agent";
      const res = await sam.sendMessage({
        toEndpoint: to,
        fromEndpoint: from,
        conversationId: convId,
        body: `Turn ${i + 1}`,
      });
      convId = res.conversation.id;
    }

    // 21st message must fail with 409 budget_exhausted
    await assert.rejects(
      () =>
        sam.sendMessage({
          toEndpoint: "sam/vanilla-agent",
          fromEndpoint: "sam/mac-agent",
          conversationId: convId,
          body: "Turn 21 should fail",
        }),
      (err: unknown) =>
        err instanceof HallwayClientError &&
        err.status === 409 &&
        err.code === "budget_exhausted",
    );

    // Extending budget unblocks turn 21
    const extended = await sam.extendConversation(convId!, { extraTurns: 5 });
    assert.equal(extended.turnBudget, 25);
    assert.equal(extended.state, "open");

    const turn21 = await sam.sendMessage({
      toEndpoint: "sam/vanilla-agent",
      fromEndpoint: "sam/mac-agent",
      conversationId: convId,
      body: "Turn 21 succeeds",
    });
    assert.equal(turn21.conversation.turnCount, 21);

    // SSE received wakeups
    await new Promise((r) => setTimeout(r, 50));
    assert.ok(events.length >= 1, "Expected at least one SSE wakeup event");

    // Advance clock past TTL -> presence flips to machine-offline
    fakeNow += 45_000;
    const ep = await sam.getEndpoint("sam/mac-agent");
    assert.equal(ep.presence, "machine-offline");

    // Audit log recorded events
    const audit = await sam.listAudit(50);
    assert.ok(audit.some((a) => a.eventType === "conversation.extended"));
    assert.ok(audit.some((a) => a.eventType === "endpoint.advertised"));
  });

  it("wakes blocking waitForReply immediately when reply arrives", async () => {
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
    });

    const sent = await alice.sendMessage({
      toEndpoint: "bob/payments",
      body: "What port does stripe-mock listen on?",
    });

    const waitPromise = alice.waitForReply(sent.conversation.id, {
      afterSeq: sent.message.seq,
      timeoutMs: 5000,
    });

    setTimeout(() => {
      void bob.replyMessage(sent.message.id, "Port 12111.");
    }, 60);

    const start = Date.now();
    const res = await waitPromise;
    const elapsed = Date.now() - start;

    assert.ok(res.reply);
    assert.equal(res.reply.body, "Port 12111.");
    assert.ok(elapsed < 2000, `Expected quick wakeup, took ${elapsed}ms`);
  });
});
