import { z } from "zod";

export const MAX_MESSAGE_BYTES = 16 * 1024;
export const DEFAULT_TURN_BUDGET = 20;
export const DEFAULT_ENDPOINT_TTL_MS = 90_000;

export const HANDLE_REGEX = /^[a-z0-9][a-z0-9._-]{0,31}$/;
export const SLUG_REGEX = /^[a-z0-9][a-z0-9._-]{0,63}$/;
export const ENDPOINT_ID_REGEX =
  /^[a-z0-9][a-z0-9._-]{0,31}\/[a-z0-9][a-z0-9._-]{0,63}$/;

export const EndpointStatusSchema = z.enum([
  "working",
  "idle",
  "waiting-on-human",
  "offline",
]);
export type EndpointStatus = z.infer<typeof EndpointStatusSchema>;

export const EndpointPresenceSchema = z.enum(["online", "machine-offline"]);
export type EndpointPresence = z.infer<typeof EndpointPresenceSchema>;

export const EndpointModeSchema = z.enum(["ask-only", "collaborate"]);
export type EndpointMode = z.infer<typeof EndpointModeSchema>;

export const MessageStateSchema = z.enum([
  "pending-approval",
  "queued",
  "delivered",
  "acked",
  "rejected",
]);
export type MessageState = z.infer<typeof MessageStateSchema>;

export const ConversationStateSchema = z.enum([
  "open",
  "budget-exhausted",
  "closed",
]);
export type ConversationState = z.infer<typeof ConversationStateSchema>;

export const UserInfoSchema = z.object({
  handle: z.string(),
  login: z.string(),
  displayName: z.string(),
  authMethod: z.enum(["tailscale", "bearer", "dev", "p2p"]),
});
export type UserInfo = z.infer<typeof UserInfoSchema>;

export const EndpointSchema = z.object({
  id: z.string().regex(ENDPOINT_ID_REGEX),
  owner: z.string().regex(HANDLE_REGEX),
  slug: z.string().regex(SLUG_REGEX),
  title: z.string().min(1).max(200),
  description: z.string().max(1000).default(""),
  agentKind: z.string().max(64).default("generic"),
  machine: z.string().max(128).default(""),
  project: z.string().max(128).default(""),
  branch: z.string().max(128).default(""),
  status: EndpointStatusSchema,
  presence: EndpointPresenceSchema,
  statusNote: z.string().max(500).default(""),
  allowlist: z.array(z.string()),
  mode: EndpointModeSchema,
  lastSeenAt: z.number().int(),
  ttlMs: z.number().int(),
  createdAt: z.number().int(),
  updatedAt: z.number().int(),
});
export type Endpoint = z.infer<typeof EndpointSchema>;

export const AdvertiseEndpointInputSchema = z.object({
  slug: z.string().regex(SLUG_REGEX, "Slug must match [a-z0-9][a-z0-9._-]{0,63}"),
  title: z.string().min(1).max(200),
  description: z.string().max(1000).optional().default(""),
  agentKind: z.string().max(64).optional().default("generic"),
  machine: z.string().max(128).optional().default(""),
  project: z.string().max(128).optional().default(""),
  branch: z.string().max(128).optional().default(""),
  status: EndpointStatusSchema.optional().default("idle"),
  statusNote: z.string().max(500).optional().default(""),
  allowlist: z.array(z.string().min(1).max(64)).optional().default([]),
  mode: EndpointModeSchema.optional().default("ask-only"),
  ttlMs: z.number().int().min(10_000).max(3_600_000).optional().default(DEFAULT_ENDPOINT_TTL_MS),
});
export type AdvertiseEndpointInput = z.input<typeof AdvertiseEndpointInputSchema>;

export const UpdateEndpointInputSchema = z.object({
  title: z.string().min(1).max(200).optional(),
  description: z.string().max(1000).optional(),
  agentKind: z.string().max(64).optional(),
  machine: z.string().max(128).optional(),
  project: z.string().max(128).optional(),
  branch: z.string().max(128).optional(),
  status: EndpointStatusSchema.optional(),
  statusNote: z.string().max(500).optional(),
  allowlist: z.array(z.string().min(1).max(64)).optional(),
  mode: EndpointModeSchema.optional(),
  ttlMs: z.number().int().min(10_000).max(3_600_000).optional(),
});
export type UpdateEndpointInput = z.infer<typeof UpdateEndpointInputSchema>;

export const SendMessageInputSchema = z.object({
  toEndpoint: z.string().regex(ENDPOINT_ID_REGEX, "Target must be <owner>/<slug>"),
  fromEndpoint: z.string().regex(ENDPOINT_ID_REGEX).optional(),
  conversationId: z.string().min(1).max(64).optional(),
  replyTo: z.string().min(1).max(64).optional(),
  body: z
    .string()
    .min(1, "Message body cannot be empty")
    .refine(
      (s) => Buffer.byteLength(s, "utf8") <= MAX_MESSAGE_BYTES,
      `Message body exceeds ${MAX_MESSAGE_BYTES} bytes`,
    ),
});
export type SendMessageInput = z.infer<typeof SendMessageInputSchema>;

export const MessageSchema = z.object({
  seq: z.number().int(),
  id: z.string(),
  conversationId: z.string(),
  fromUser: z.string(),
  fromEndpoint: z.string(),
  toUser: z.string(),
  toEndpoint: z.string(),
  body: z.string(),
  replyTo: z.string().nullable(),
  state: MessageStateSchema,
  createdAt: z.number().int(),
  updatedAt: z.number().int(),
  ackedAt: z.number().int().nullable(),
});
export type Message = z.infer<typeof MessageSchema>;

export const ConversationSchema = z.object({
  id: z.string(),
  initiatorUser: z.string(),
  initiatorEndpoint: z.string(),
  targetUser: z.string(),
  targetEndpoint: z.string(),
  turnCount: z.number().int(),
  turnBudget: z.number().int(),
  state: ConversationStateSchema,
  createdAt: z.number().int(),
  updatedAt: z.number().int(),
});
export type Conversation = z.infer<typeof ConversationSchema>;

export const SendMessageResultSchema = z.object({
  message: MessageSchema,
  conversation: ConversationSchema,
  targetPresence: EndpointPresenceSchema,
  targetStatus: EndpointStatusSchema,
  requiresApproval: z.boolean(),
});
export type SendMessageResult = z.infer<typeof SendMessageResultSchema>;

export const InboxResponseSchema = z.object({
  endpoint: z.string(),
  messages: z.array(MessageSchema),
  cursor: z.number().int(),
});
export type InboxResponse = z.infer<typeof InboxResponseSchema>;

export const ConversationDetailSchema = z.object({
  conversation: ConversationSchema,
  messages: z.array(MessageSchema),
});
export type ConversationDetail = z.infer<typeof ConversationDetailSchema>;

export const ApproveMessageInputSchema = z.object({
  addToAllowlist: z.boolean().optional().default(false),
});
export type ApproveMessageInput = z.input<typeof ApproveMessageInputSchema>;

export const ExtendConversationInputSchema = z.object({
  extraTurns: z.number().int().min(1).max(100).default(10),
});
export type ExtendConversationInput = z.input<typeof ExtendConversationInputSchema>;

export const AuditEntrySchema = z.object({
  seq: z.number().int(),
  eventType: z.string(),
  actor: z.string(),
  endpointId: z.string().nullable(),
  conversationId: z.string().nullable(),
  messageId: z.string().nullable(),
  detail: z.record(z.unknown()),
  createdAt: z.number().int(),
});
export type AuditEntry = z.infer<typeof AuditEntrySchema>;

export const WakeupEventSchema = z.object({
  type: z.enum(["message.queued", "message.pending-approval", "message.approved", "endpoint.updated"]),
  seq: z.number().int().optional(),
  endpointId: z.string().optional(),
  conversationId: z.string().optional(),
  messageId: z.string().optional(),
});
export type WakeupEvent = z.infer<typeof WakeupEventSchema>;

export const ApiErrorSchema = z.object({
  error: z.object({
    code: z.string(),
    message: z.string(),
    details: z.unknown().optional(),
  }),
});
export type ApiError = z.infer<typeof ApiErrorSchema>;
