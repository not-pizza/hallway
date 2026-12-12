import assert from "node:assert/strict";
import test from "node:test";
import { createRelayWatch } from "../dist/server.js";

test("a relay outage is reported once after the threshold and once on recovery", async () => {
  let now = 0;
  let failNotify = false;
  const sent = [];
  const watch = createRelayWatch({
    alertAfterMs: 120_000,
    now: () => now,
    notify: async (title, body) => {
      if (failNotify) throw new Error("push unavailable");
      sent.push({ title, body });
    },
  });
  const probe = async (reachable, at) => {
    now = at;
    await (reachable ? watch.up() : watch.down());
  };

  // A short blip stays silent, including its recovery.
  await probe(false, 0);
  await probe(false, 90_000);
  await probe(true, 100_000);
  assert.deepEqual(sent, []);

  // The clock restarts with the next outage.
  await probe(false, 200_000);
  await probe(false, 290_000);
  assert.deepEqual(sent, []);
  await probe(false, 320_000);
  await probe(false, 350_000);
  await probe(false, 900_000);
  assert.deepEqual(sent.map((n) => n.title), ["Hallway relay unreachable"]);
  assert.match(sent[0].body, /2 min/);

  await probe(true, 930_000);
  await probe(true, 960_000);
  assert.deepEqual(sent.map((n) => n.title), ["Hallway relay unreachable", "Hallway relay is back"]);

  // A notification that could not be sent is retried on the next probe.
  failNotify = true;
  await probe(false, 1_000_000);
  await assert.rejects(probe(false, 1_120_000), /push unavailable/);
  failNotify = false;
  await probe(false, 1_150_000);
  assert.equal(sent.length, 3);
});
