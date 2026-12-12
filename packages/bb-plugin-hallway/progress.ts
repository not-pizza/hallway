import { createHash } from "node:crypto";
import type { BbPluginApi } from "@get-bb/plugin-sdk";
import type { RelayHttpClient } from "./relay-client.js";

type Stage = "queued" | "running" | "needs-input" | "failed" | "answered" | "finished-without-reply";
type Row = { message_id: string; stage: Stage; revision: number; reported: number };
const digest = (prompt: string) => createHash("sha256").update(prompt).digest("hex");

// A child may contain several queued requests and unrelated local turns. Only
// advance the request whose exact input is active. Never publish thread text.
export function trackProgress(
  bb: BbPluginApi,
  db: ReturnType<BbPluginApi["storage"]["database"]>,
  relay: RelayHttpClient,
  isAllowed: (messageId: string) => boolean,
) {
  db.exec(`CREATE TABLE IF NOT EXISTS delivery_progress (
    message_id TEXT PRIMARY KEY, destination TEXT NOT NULL, input_hash TEXT NOT NULL,
    request_seq INTEGER, stage TEXT NOT NULL, revision INTEGER NOT NULL, reported INTEGER NOT NULL DEFAULT 0
  );
  CREATE INDEX IF NOT EXISTS progress_by_turn ON delivery_progress(destination, input_hash);`);
  const controller = new AbortController();
  bb.onDispose(() => controller.abort());
  const active = new Set<string>();

  function pending(id: string) {
    return db.prepare("SELECT * FROM delivery_progress WHERE message_id = ? AND reported < revision")
      .get(id) as Row | undefined;
  }

  async function send(id: string) {
    if (active.has(id) || controller.signal.aborted) return;
    active.add(id);
    try {
      while (!controller.signal.aborted) {
        const row = pending(id);
        if (!row || !isAllowed(id)) return;
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(5_000)]);
        try {
          await relay.reportStatus(id, row.stage, row.revision, signal);
        } catch (e) {
          // Older servers do not accept progress. Keep message delivery independent.
          if (![404, 405].includes((e as { status?: number }).status ?? 0)) return;
        }
        if (controller.signal.aborted) return;
        db.prepare("UPDATE delivery_progress SET reported = ? WHERE message_id = ?").run(row.revision, id);
      }
    } finally {
      active.delete(id);
    }
  }

  function set(id: string, stage: Stage) {
    if (controller.signal.aborted) return;
    const changed = db.prepare(`UPDATE delivery_progress SET stage = ?, revision = revision + 1
      WHERE message_id = ? AND stage != ? AND stage != 'answered'
      AND (stage NOT IN ('failed','finished-without-reply') OR ? = 'answered')`)
      .run(stage, id, stage, stage);
    if (changed.changes) void send(id);
  }

  function start(id: string, destination: string, prompt: string, running = false) {
    db.prepare(`INSERT OR IGNORE INTO delivery_progress
      (message_id, destination, input_hash, stage, revision) VALUES (?, ?, ?, ?, 1)`)
      .run(id, destination, digest(prompt), running ? "running" : "queued");
    void send(id);
  }

  function link(id: string, seq: number | null) {
    if (seq != null && !controller.signal.aborted) {
      db.prepare("UPDATE delivery_progress SET request_seq = ? WHERE message_id = ? AND request_seq IS NULL")
        .run(seq, id);
    }
  }

  const updates = new Map<string, Promise<void>>();
  function observe(threadId: string, stage: Stage) {
    if (!db.prepare(`SELECT 1 FROM delivery_progress WHERE destination = ?
      AND stage IN ('queued','running','needs-input') LIMIT 1`).get(threadId)) return;
    const previous = updates.get(threadId) ?? Promise.resolve();
    const update = previous.then(async () => {
      if (controller.signal.aborted) return;
      const events = await bb.sdk.threads.events.list({
        threadId, types: ["client/turn/requested"], order: "desc", limit: "1", signal: controller.signal,
      });
      const event = events[0];
      if (controller.signal.aborted || event?.type !== "client/turn/requested") return;
      for (const part of event.data.input) {
        if (part.type !== "text") continue;
        const row = db.prepare(`SELECT * FROM delivery_progress WHERE destination = ?
          AND input_hash = ? AND (request_seq IS NULL OR request_seq = ?)`)
          .get(threadId, digest(part.text), event.seq ?? null) as Row | undefined;
        if (row) link(row.message_id, event.seq);
        // An ask-only fork publishes its answer after the idle event.
        if (stage === "finished-without-reply" && row &&
            db.prepare("SELECT 1 FROM handled_messages WHERE message_id = ? AND delivery_mode = 'ask-only'")
              .get(row.message_id)) continue;
        if (row) set(row.message_id, stage);
      }
    }).catch((e) => {
      if (!controller.signal.aborted) bb.log.debug("Hallway task observation pending: " + String(e));
    }).finally(() => {
      if (updates.get(threadId) === update) updates.delete(threadId);
    });
    updates.set(threadId, update);
    return update;
  }

  bb.events.on("thread.active", ({ thread }) => observe(thread.id, "running"));
  bb.events.on("interaction.pending", ({ thread }) => observe(thread.id, "needs-input"));
  bb.events.on("thread.failed", ({ thread }) => observe(thread.id, "failed"));
  bb.events.on("thread.idle", ({ thread }) => observe(thread.id, "finished-without-reply"));

  function flush() {
    const rows = db.prepare("SELECT message_id FROM delivery_progress WHERE reported < revision").all() as Row[];
    for (const row of rows) void send(row.message_id);
  }

  // Events can be missed while BB is restarting. Only the matching worker
  // turn may restore a stage. A thread's unrelated current work is ignored.
  async function recover() {
    const rows = db.prepare(`SELECT DISTINCT destination FROM delivery_progress
      WHERE stage IN ('queued','running','needs-input')`).all() as {destination: string}[];
    for (const { destination } of rows) {
      if (controller.signal.aborted) return;
      try {
        const t = await bb.sdk.threads.get({threadId: destination, signal: controller.signal});
        const stage = { active: "running", error: "failed", idle: "finished-without-reply", pending: "needs-input" } as const;
        if (!controller.signal.aborted && t.status in stage) await observe(destination, stage[t.status as keyof typeof stage]);
      } catch (error) {
        if (!controller.signal.aborted) bb.log.debug("Worker state pending: " + String(error));
      }
    }
  }

  return { start, set, link, flush, recover };
}
