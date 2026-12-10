import * as z from "zod/mini";
import type { RelayEndpoint } from "./relay-client.js";

export const sharedWithMeContract = {
  shared_with_me: {
    input: z.null(),
    output: z.object({
      recipient: z.string(),
      threads: z.array(z.object({
        id: z.string(),
        title: z.string(),
        presence: z.enum(["online", "machine-offline"]),
      })),
    }),
  },
};

export function recipientThreads(recipient: string, endpoints: RelayEndpoint[]) {
  return endpoints
    .filter((ep) =>
      ep.owner !== recipient &&
      ep.agentKind.startsWith("bb-") &&
      (ep.allowlist.includes(recipient) || ep.allowlist.includes("*")),
    )
    .map(({ id, title, presence }) => ({ id, title, presence }))
    .sort((a, b) => a.title.localeCompare(b.title) || a.id.localeCompare(b.id));
}
