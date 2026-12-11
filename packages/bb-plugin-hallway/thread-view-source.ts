import { createHash } from "node:crypto";
import type { BbPluginApi } from "@get-bb/plugin-sdk";
import type { ThreadSnapshot } from "./thread-view.js";

type Timeline = Awaited<ReturnType<BbPluginApi["sdk"]["threads"]["timeline"]>>;

const limit = 8_000;

export function projectTimeline(
  thread: { title: string | null; status: string },
  timeline: Extract<Timeline, { rows: unknown }>,
): ThreadSnapshot {
  let truncated = Boolean(timeline.timelinePage.olderCursor);
  const shorten = (text: string, max: number): string => {
    if (text.length <= max) return text;
    truncated = true;
    const last = text.charCodeAt(max - 1);
    const end = last >= 0xD800 && last <= 0xDBFF ? max - 1 : max;
    return text.slice(0, end) + "…";
  };

  const rows: ThreadSnapshot["rows"] = [];
  let plan: ThreadSnapshot["tasks"] | undefined = timeline.pendingTodos?.items.map(({ text, status }) => ({ text, status }));
  function include(row: (typeof timeline.rows)[number]): void {
    if (row.kind === "turn") {
      row.children?.forEach(include);
    } else if (row.kind === "conversation" && row.text.trim()) {
      rows.push({ kind: "message", id: row.id, role: row.role, text: shorten(row.text, limit) });
    } else if (row.kind === "work" && row.workKind === "plan-steps") {
      if (!timeline.pendingTodos) {
        plan = row.steps.map(({ step, status }) => ({ text: step, status: status ?? "pending" }));
      }
    } else if (row.kind === "work") {
      const label = row.workKind === "tool" ? shorten(row.toolName, 120) : row.workKind.replaceAll("-", " ");
      rows.push({ kind: "activity", id: row.id, label, status: row.status });
    }
  }
  timeline.rows.forEach(include);

  const recent: ThreadSnapshot["rows"] = [];
  let bytesRemaining = 70 * 1024;
  for (let index = rows.length - 1; index >= 0; index--) {
    const row = rows[index];
    bytesRemaining -= Buffer.byteLength(JSON.stringify(row)) + 1;
    if (recent.length >= 100 || bytesRemaining < 0) {
      truncated = true;
      break;
    }
    recent.push(row);
  }

  if (plan && plan.length > 24) truncated = true;
  const content = {
    title: shorten(thread.title || "Shared thread", 200),
    status: thread.status,
    planMode: timeline.activePromptMode?.mode === "plan",
    rows: recent.reverse(),
    tasks: (plan ?? []).slice(0, 24).map(({ text, status }) => ({ text: shorten(text, 140), status })),
    truncated,
  };
  const revision = createHash("sha256").update(JSON.stringify(content)).digest("hex");
  return { revision, ...content };
}
