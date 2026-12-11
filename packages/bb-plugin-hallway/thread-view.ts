import { z } from "zod";

const rowSchema = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("message"), id: z.string(), role: z.enum(["user", "assistant"]), text: z.string() }),
  z.object({ kind: z.literal("activity"), id: z.string(), label: z.string(), status: z.string() }),
]);

export const snapshotSchema = z.object({
  revision: z.string(),
  title: z.string(),
  status: z.string(),
  planMode: z.boolean(),
  rows: z.array(rowSchema),
  tasks: z.array(z.object({ text: z.string(), status: z.string() })),
  truncated: z.boolean(),
});

export const threadViewSchema = z.discriminatedUnion("state", [
  z.object({ state: z.literal("unavailable") }),
  z.object({ state: z.literal("offline") }),
  z.object({ state: z.literal("unchanged") }),
  z.object({ state: z.literal("snapshot"), snapshot: snapshotSchema }),
]);

export type ThreadSnapshot = z.infer<typeof snapshotSchema>;
export type ThreadView = z.infer<typeof threadViewSchema>;
