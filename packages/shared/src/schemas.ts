import { z } from "zod";

export const peerNameSchema = z
  .string()
  .trim()
  .min(1)
  .max(64)
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/, "Peer name must use letters, numbers, '.', '_', or '-'");

export const channelNameSchema = z
  .string()
  .trim()
  .min(1)
  .max(128)
  .regex(
    /^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$/,
    "Channel/topic name must start with alphanumeric and use letters, numbers, '.', '_', ':', '/', or '-'",
  );

export const registerPeerSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  name: peerNameSchema.optional(),
  host: z.string().trim().min(1).max(128),
  cwd: z.string().max(1024).nullable().optional(),
  repo: z.string().max(256).nullable().optional(),
  branch: z.string().max(256).nullable().optional(),
  role: z.string().max(256).nullable().optional(),
  channel: channelNameSchema.optional(),
  channels: z.array(channelNameSchema).max(20).optional(),
  status: z.enum(["idle", "busy", "offline"]).optional(),
  transport: z.enum(["extension-sse", "mcp-only", "sdk-worker", "cli"]).optional(),
  canPushWakeup: z.boolean().optional(),
});

export const updatePeerSchema = z.object({
  name: peerNameSchema.optional(),
  role: z.string().max(256).nullable().optional(),
  repo: z.string().max(256).nullable().optional(),
  branch: z.string().max(256).nullable().optional(),
  cwd: z.string().max(1024).nullable().optional(),
  primaryChannel: channelNameSchema.optional(),
  status: z.enum(["idle", "busy", "offline"]).optional(),
  lastSummary: z.string().max(2000).nullable().optional(),
});

export const joinChannelSchema = z.object({
  channel: channelNameSchema,
  setPrimary: z.boolean().default(false),
});

export const leaveChannelSchema = z.object({
  channel: channelNameSchema,
});

export const heartbeatSchema = z.object({
  status: z.enum(["idle", "busy", "offline"]).optional(),
  branch: z.string().max(256).nullable().optional(),
  lastSummary: z.string().max(2000).nullable().optional(),
  renewLeases: z.boolean().optional(),
});

export const sendMessageSchema = z.object({
  fromSessionId: z.string().trim().min(1).max(128),
  to: z.string().trim().min(1).max(128),
  channel: channelNameSchema.optional(),
  body: z.string().trim().min(1).max(32000),
  mode: z.enum(["enqueue", "immediate"]).default("enqueue"),
  replyRequested: z.boolean().default(true),
  threadId: z.string().trim().min(1).max(128).optional(),
  hopCount: z.number().int().min(0).max(64).optional(),
  idempotencyKey: z.string().trim().min(1).max(128).optional(),
  ttlSeconds: z.number().int().min(30).max(7 * 24 * 3600).optional(),
});

export const broadcastMessageSchema = z.object({
  fromSessionId: z.string().trim().min(1).max(128),
  channel: channelNameSchema.optional(),
  body: z.string().trim().min(1).max(32000),
  mode: z.enum(["enqueue", "immediate"]).default("enqueue"),
  replyRequested: z.boolean().default(false),
  threadId: z.string().trim().min(1).max(128).optional(),
  repo: z.string().max(256).optional(),
  role: z.string().max(256).optional(),
  includeOffline: z.boolean().default(false),
});

export const markDeliveredSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  runtimeMessageId: z.string().max(256).nullable().optional(),
});

export const ackMessageSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  note: z.string().max(2000).nullable().optional(),
});

export const subscribeIdleSchema = z.object({
  watcherSessionId: z.string().trim().min(1).max(128),
  target: z.string().trim().min(1).max(128),
  channel: channelNameSchema.optional(),
  oneShot: z.boolean().default(true),
  notifyOnOffline: z.boolean().default(true),
});

export const createTaskSchema = z.object({
  channel: channelNameSchema.optional(),
  title: z.string().trim().min(1).max(200),
  description: z.string().max(16000).default(""),
  priority: z.number().int().min(0).max(100).default(50),
  dependsOn: z.array(z.string().trim().min(1).max(128)).max(50).default([]),
  labels: z.array(z.string().trim().min(1).max(64)).max(20).default([]),
  branch: z.string().max(256).nullable().optional(),
  createdBySessionId: z.string().trim().min(1).max(128).optional(),
});

export const claimTaskSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  leaseSeconds: z.number().int().min(30).max(86400).optional(),
  branch: z.string().max(256).nullable().optional(),
});

export const updateTaskSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  status: z.enum(["claimed", "in_progress", "blocked"]).optional(),
  progressNote: z.string().max(4000).nullable().optional(),
  branch: z.string().max(256).nullable().optional(),
  leaseSeconds: z.number().int().min(30).max(86400).optional(),
});

export const completeTaskSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  status: z.enum(["completed", "failed", "cancelled"]).default("completed"),
  summary: z.string().max(8000).default(""),
  commitSha: z.string().max(128).nullable().optional(),
  prUrl: z.string().max(1024).nullable().optional(),
  notifyPeers: z.boolean().default(true),
});

export const releaseTaskSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  reason: z.string().max(2000).optional(),
  force: z.boolean().default(false),
});

export const acquireLockSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  channel: channelNameSchema.optional(),
  resource: z
    .string()
    .trim()
    .min(1)
    .max(256)
    .regex(/^[a-zA-Z0-9._:/-]+$/, "Lock resource must use alphanumeric or . _ : / -"),
  reason: z.string().max(1000).nullable().optional(),
  leaseSeconds: z.number().int().min(15).max(86400).optional(),
});

export const releaseLockSchema = z.object({
  sessionId: z.string().trim().min(1).max(128),
  channel: channelNameSchema.optional(),
  resource: z.string().trim().min(1).max(256),
  force: z.boolean().default(false),
});

export const devicePollSchema = z.object({
  deviceCode: z.string().trim().min(1).max(256),
  deviceName: z.string().trim().min(1).max(128).optional(),
});

export const refreshTokenSchema = z.object({
  refreshToken: z.string().trim().min(16).max(512),
});

export const githubTokenExchangeSchema = z.object({
  githubToken: z.string().trim().min(10).max(512),
  deviceName: z.string().trim().min(1).max(128).optional(),
});
