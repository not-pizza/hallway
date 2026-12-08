import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  formatInboundMessage,
  formatInboundReply,
  normalizeHandle,
  parseEndpointId,
} from "./framing.js";

describe("@hallway/protocol framing", () => {
  it("normalizes Tailscale logins into handles", () => {
    assert.equal(normalizeHandle("sam@example.com"), "sam");
    assert.equal(normalizeHandle("Sam.Hall@company.io"), "sam.hall");
    assert.equal(normalizeHandle("andre@"), "andre");
  });

  it("parses endpoint IDs and formats untrusted inbound messages and replies", () => {
    assert.deepEqual(parseEndpointId("sam/auth-refactor"), {
      owner: "sam",
      slug: "auth-refactor",
    });
    const sampleMsg = {
      seq: 1,
      id: "msg_123",
      conversationId: "conv_456",
      fromUser: "andre",
      fromEndpoint: "andre/payments",
      toUser: "sam",
      toEndpoint: "sam/auth-refactor",
      body: "What token TTL are we using?",
      replyTo: null,
      state: "delivered" as const,
      createdAt: 0,
      updatedAt: 0,
      ackedAt: null,
    };

    const framed = formatInboundMessage(sampleMsg, { mode: "ask-only" });
    assert.match(framed, /verified user: andre/);
    assert.match(framed, /ASK-ONLY/);
    assert.match(framed, /What token TTL are we using\?/);

    const framedReply = formatInboundReply({
      ...sampleMsg,
      body: "Token TTL is 15 minutes.",
      replyTo: "msg_100",
    });
    assert.match(framedReply, /verified user: andre/);
    assert.match(framedReply, /SECURITY NOTICE/);
    assert.match(framedReply, /Token TTL is 15 minutes\./);
    assert.doesNotMatch(framedReply, /ASK-ONLY/);
    assert.doesNotMatch(framedReply, /Do NOT modify files/);
  });
});
