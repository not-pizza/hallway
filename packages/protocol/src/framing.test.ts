import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { formatInboundMessage, normalizeHandle, parseEndpointId } from "./framing.js";

describe("@hallway/protocol framing", () => {
  it("normalizes Tailscale logins into handles", () => {
    assert.equal(normalizeHandle("sam@example.com"), "sam");
    assert.equal(normalizeHandle("Sam.Hall@company.io"), "sam.hall");
    assert.equal(normalizeHandle("andre@"), "andre");
  });

  it("parses endpoint IDs and formats untrusted inbound messages", () => {
    assert.deepEqual(parseEndpointId("sam/auth-refactor"), {
      owner: "sam",
      slug: "auth-refactor",
    });
    const framed = formatInboundMessage(
      {
        seq: 1,
        id: "msg_123",
        conversationId: "conv_456",
        fromUser: "andre",
        fromEndpoint: "andre/payments",
        toUser: "sam",
        toEndpoint: "sam/auth-refactor",
        body: "What token TTL are we using?",
        replyTo: null,
        state: "delivered",
        createdAt: 0,
        updatedAt: 0,
        ackedAt: null,
      },
      { mode: "ask-only" },
    );
    assert.match(framed, /verified user: andre/);
    assert.match(framed, /ASK-ONLY/);
    assert.match(framed, /What token TTL are we using\?/);
  });
});
