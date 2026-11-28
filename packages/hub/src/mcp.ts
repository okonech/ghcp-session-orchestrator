import type { IncomingMessage, ServerResponse } from "node:http";
import {
  MAX_TASK_LIST_LIMIT,
  compactAckMessageResult,
  compactInboxMessage,
  compactLock,
  compactLockAcquired,
  compactPeer,
  compactPeerAck,
  compactSendMessageResult,
  compactTask,
  compactTaskCompleted,
  compactTaskRef,
  compactWatchPeerResult,
} from "@ghcp-mesh/shared";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { z } from "zod";
import type { HubEventBus } from "./eventBus.js";
import { HubError } from "./errors.js";
import type { HubStore } from "./store.js";

function okJson(data: unknown) {
  return {
    content: [{ type: "text" as const, text: JSON.stringify(data) }],
  };
}

function errText(err: unknown) {
  if (err instanceof HubError) {
    return {
      isError: true,
      content: [{ type: "text" as const, text: `[${err.code}] ${err.message}` }],
    };
  }
  const message = err instanceof Error ? err.message : String(err);
  return {
    isError: true,
    content: [{ type: "text" as const, text: message }],
  };
}

function createMeshMcpServer(
  store: HubStore,
  eventBus: HubEventBus,
  defaultSessionId?: string,
): McpServer {
  const server = new McpServer({
    name: "ghcp-mesh-hub",
    version: "0.1.0",
  });

  const resolveSession = (provided?: string): string => {
    const id = provided?.trim() || defaultSessionId?.trim();
    if (!id) {
      throw new HubError(
        400,
        "SESSION_ID_REQUIRED",
        "Provide session_id (or set X-Mesh-Session-Id header) and call mesh_register_peer first.",
      );
    }
    return id;
  };

  server.tool(
    "mesh_register_peer",
    "Register or update this session as a named peer on the cross-VM hub.",
    {
      session_id: z.string().min(1).max(128).optional(),
      name: z.string().min(1).max(64).optional(),
      host: z.string().min(1).max(128).default("mcp-client"),
      repo: z.string().max(256).optional(),
      branch: z.string().max(256).optional(),
      role: z.string().max(256).optional(),
      channel: z.string().min(1).max(128).optional(),
      channels: z.array(z.string().min(1).max(128)).max(16).optional(),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const peer = store.registerPeer({
          sessionId,
          name: args.name,
          host: args.host,
          repo: args.repo ?? null,
          branch: args.branch ?? null,
          role: args.role ?? null,
          channel: args.channel,
          channels: args.channels,
          transport: "mcp-only",
          canPushWakeup: false,
        });
        return okJson(compactPeerAck(peer));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_join_channel",
    "Opt this session into an additional pub/sub topic/channel (e.g. magic-app or shared-infra) so it can discover and exchange messages with peers in that topic.",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128),
      set_primary: z.boolean().default(false),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const peer = store.joinChannel(sessionId, args.channel, args.set_primary);
        return okJson(compactPeerAck(peer));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_leave_channel",
    "Opt this session out of a pub/sub topic/channel (cannot leave the last remaining topic).",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const peer = store.leaveChannel(sessionId, args.channel);
        return okJson(compactPeerAck(peer));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_list_peers",
    "List Copilot sessions visible in your subscribed topics/channels, including status, host, repo, branch, topics, and role.",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128).optional(),
      include_offline: z.boolean().default(false),
      repo: z.string().optional(),
      role: z.string().optional(),
    },
    async (args) => {
      try {
        const forSessionId = args.session_id?.trim() || defaultSessionId?.trim();
        const peers = store.listPeers({
          includeOffline: args.include_offline,
          repo: args.repo,
          role: args.role,
          channel: args.channel,
          forSessionId,
        });
        return okJson({ peers: peers.map(compactPeer) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_send_message",
    "Send a durable message to another Copilot session sharing a topic/channel, waking it up immediately if idle.",
    {
      from_session_id: z.string().optional(),
      to: z.string().min(1).max(128),
      channel: z.string().min(1).max(128).optional(),
      body: z.string().min(1).max(32000),
      mode: z.enum(["enqueue", "immediate"]).default("enqueue"),
      reply_requested: z.boolean().default(true),
      thread_id: z.string().optional(),
      hop_count: z.number().int().min(0).max(64).optional(),
      idempotency_key: z.string().optional(),
    },
    async (args) => {
      try {
        const fromSessionId = resolveSession(args.from_session_id);
        const result = store.sendMessage({
          fromSessionId,
          to: args.to,
          channel: args.channel,
          body: args.body,
          mode: args.mode,
          replyRequested: args.reply_requested,
          threadId: args.thread_id,
          hopCount: args.hop_count,
          idempotencyKey: args.idempotency_key,
        });
        eventBus.publish(result.event);
        return okJson(
          compactSendMessageResult({
            message: result.message,
            deduplicated: result.deduplicated,
            recipientOnline: result.recipientOnline,
            pushedLive: eventBus.isSessionConnected(result.message.toSessionId),
          }),
        );
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_broadcast",
    "Broadcast a message to online peers in a topic/channel (defaults to your primary topic).",
    {
      from_session_id: z.string().optional(),
      channel: z.string().min(1).max(128).optional(),
      body: z.string().min(1).max(32000),
      mode: z.enum(["enqueue", "immediate"]).default("enqueue"),
      reply_requested: z.boolean().default(false),
      repo: z.string().optional(),
      role: z.string().optional(),
      include_offline: z.boolean().default(false),
    },
    async (args) => {
      try {
        const fromSessionId = resolveSession(args.from_session_id);
        const results = store.broadcastMessage({
          fromSessionId,
          channel: args.channel,
          body: args.body,
          mode: args.mode,
          replyRequested: args.reply_requested,
          repo: args.repo,
          role: args.role,
          includeOffline: args.include_offline,
        });
        for (const r of results) eventBus.publish(r.event);
        return okJson({
          sentCount: results.length,
          recipients: results.map((r) => ({
            to: r.message.toName,
            channel: r.message.channel,
            messageId: r.message.id,
            recipientOnline: r.recipientOnline,
          })),
        });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_read_inbox",
    "Read queued, delivered, or all inbox messages for a session (optionally filtered by topic/channel).",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128).optional(),
      status: z.enum(["queued", "delivered", "acked", "pending"]).default("pending"),
      limit: z.number().int().min(1).max(100).default(25),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const messages = store.readInbox(sessionId, {
          status: args.status,
          channel: args.channel,
          limit: args.limit,
        });
        return okJson({ messages: messages.map(compactInboxMessage) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_wait_for_messages",
    "Long-poll for new messages for an MCP-only client (returns immediately if messages are queued, otherwise waits up to timeout_seconds).",
    {
      session_id: z.string().optional(),
      timeout_seconds: z.number().int().min(1).max(55).default(30),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const existing = store.readInbox(sessionId, { status: "queued", limit: 25 });
        if (existing.length > 0) {
          return okJson({ messages: existing.map(compactInboxMessage), waited: false });
        }
        await eventBus.waitForEvent(sessionId, args.timeout_seconds * 1000);
        const after = store.readInbox(sessionId, { status: "queued", limit: 25 });
        return okJson({ messages: after.map(compactInboxMessage), waited: true });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_ack_message",
    "Acknowledge that a message has been handled.",
    {
      session_id: z.string().optional(),
      message_id: z.string().min(1),
      note: z.string().max(2000).optional(),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const message = store.ackMessage(args.message_id, sessionId, args.note ?? null);
        return okJson(compactAckMessageResult(message));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_watch_peer",
    "Subscribe to be notified when a target peer in a shared topic finishes its current turn (goes idle) or goes offline.",
    {
      watcher_session_id: z.string().optional(),
      target: z.string().min(1),
      channel: z.string().min(1).max(128).optional(),
      one_shot: z.boolean().default(true),
      notify_on_offline: z.boolean().default(true),
    },
    async (args) => {
      try {
        const watcherSessionId = resolveSession(args.watcher_session_id);
        const res = store.subscribePeerIdle({
          watcherSessionId,
          target: args.target,
          channel: args.channel,
          oneShot: args.one_shot,
          notifyOnOffline: args.notify_on_offline,
        });
        return okJson(compactWatchPeerResult(res));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_create_task",
    "Create a shared task on the atomic task board scoped to a topic/channel (defaults to your primary topic).",
    {
      title: z.string().min(1).max(200),
      description: z.string().max(16000).default(""),
      channel: z.string().min(1).max(128).optional(),
      priority: z.number().int().min(0).max(100).default(50),
      depends_on: z.array(z.string()).default([]),
      labels: z.array(z.string()).default([]),
      branch: z.string().optional(),
      created_by_session_id: z.string().optional(),
    },
    async (args) => {
      try {
        const task = store.createTask({
          title: args.title,
          description: args.description,
          channel: args.channel,
          priority: args.priority,
          dependsOn: args.depends_on,
          labels: args.labels,
          branch: args.branch ?? null,
          createdBySessionId: args.created_by_session_id || defaultSessionId,
        });
        return okJson({ task: compactTaskRef(task) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_list_tasks",
    "List active tasks in your subscribed topics. Pass a status or include_terminal=true for history. Set ready_only=true for open tasks with no unmet dependencies.",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128).optional(),
      status: z
        .enum(["open", "claimed", "in_progress", "blocked", "completed", "failed", "cancelled"])
        .optional(),
      assignee: z.string().optional(),
      ready_only: z.boolean().default(false),
      include_terminal: z.boolean().default(false),
      limit: z.number().int().min(1).max(MAX_TASK_LIST_LIMIT).optional(),
    },
    async (args) => {
      try {
        const forSessionId = args.session_id?.trim() || defaultSessionId?.trim();
        const tasks = store.listTasks({
          status: args.status,
          assignee: args.assignee,
          readyOnly: args.ready_only,
          includeTerminal: args.include_terminal,
          limit: args.limit,
          channel: args.channel,
          forSessionId,
        });
        return okJson({ tasks: tasks.map(compactTask) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_claim_task",
    "Atomically claim an open ready task with a renewable lease.",
    {
      task_id: z.string().min(1),
      session_id: z.string().optional(),
      lease_seconds: z.number().int().min(30).max(86400).optional(),
      branch: z.string().optional(),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const task = store.claimTask(args.task_id, {
          sessionId,
          leaseSeconds: args.lease_seconds,
          branch: args.branch,
        });
        return okJson({ task: compactTask(task) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_update_task",
    "Update status, progress notes, branch, or renew lease for a claimed task.",
    {
      task_id: z.string().min(1),
      session_id: z.string().optional(),
      status: z.enum(["claimed", "in_progress", "blocked"]).optional(),
      progress_note: z.string().max(4000).optional(),
      branch: z.string().optional(),
      lease_seconds: z.number().int().min(30).max(86400).optional(),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const task = store.updateTask(args.task_id, {
          sessionId,
          status: args.status,
          progressNote: args.progress_note,
          branch: args.branch,
          leaseSeconds: args.lease_seconds,
        });
        return okJson({ task: compactTaskRef(task) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_complete_task",
    "Complete (or fail/cancel) a task, automatically unblocking dependent tasks and notifying idle peers.",
    {
      task_id: z.string().min(1),
      session_id: z.string().optional(),
      status: z.enum(["completed", "failed", "cancelled"]).default("completed"),
      summary: z.string().max(8000).default(""),
      commit_sha: z.string().optional(),
      pr_url: z.string().optional(),
      notify_peers: z.boolean().default(true),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const res = store.completeTask(args.task_id, {
          sessionId,
          status: args.status,
          summary: args.summary,
          commitSha: args.commit_sha ?? null,
          prUrl: args.pr_url ?? null,
          notifyPeers: args.notify_peers,
        });
        eventBus.publish(res.events);
        return okJson(compactTaskCompleted(res));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_release_task",
    "Release a claimed task back to open status.",
    {
      task_id: z.string().min(1),
      session_id: z.string().optional(),
      reason: z.string().optional(),
      force: z.boolean().default(false),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const task = store.releaseTask(args.task_id, {
          sessionId,
          reason: args.reason,
          force: args.force,
        });
        return okJson({ task: compactTaskRef(task) });
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_acquire_lock",
    "Acquire or renew a topic-scoped lease-backed advisory lock (e.g. branch:main or file:prisma/schema.prisma).",
    {
      resource: z.string().min(1).max(256),
      channel: z.string().min(1).max(128).optional(),
      session_id: z.string().optional(),
      reason: z.string().max(1000).optional(),
      lease_seconds: z.number().int().min(15).max(86400).optional(),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const lock = store.acquireLock({
          sessionId,
          channel: args.channel,
          resource: args.resource,
          reason: args.reason ?? null,
          leaseSeconds: args.lease_seconds,
        });
        return okJson(compactLockAcquired(lock));
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_release_lock",
    "Release a topic-scoped advisory lock.",
    {
      resource: z.string().min(1).max(256),
      channel: z.string().min(1).max(128).optional(),
      session_id: z.string().optional(),
      force: z.boolean().default(false),
    },
    async (args) => {
      try {
        const sessionId = resolveSession(args.session_id);
        const res = store.releaseLock({
          sessionId,
          channel: args.channel,
          resource: args.resource,
          force: args.force,
        });
        return okJson(res);
      } catch (err) {
        return errText(err);
      }
    },
  );

  server.tool(
    "mesh_list_locks",
    "List active advisory locks visible in your subscribed topics/channels.",
    {
      session_id: z.string().optional(),
      channel: z.string().min(1).max(128).optional(),
    },
    async (args) => {
      try {
        const forSessionId = args.session_id?.trim() || defaultSessionId?.trim();
        return okJson({
          locks: store.listLocks({ channel: args.channel, forSessionId }).map(compactLock),
        });
      } catch (err) {
        return errText(err);
      }
    },
  );

  return server;
}

export async function handleMcpHttpRequest(
  req: IncomingMessage,
  res: ServerResponse,
  parsedBody: unknown,
  store: HubStore,
  eventBus: HubEventBus,
): Promise<void> {
  const defaultSessionId =
    typeof req.headers["x-mesh-session-id"] === "string"
      ? req.headers["x-mesh-session-id"]
      : undefined;

  const mcpServer = createMeshMcpServer(store, eventBus, defaultSessionId);
  const transport = new StreamableHTTPServerTransport({
    sessionIdGenerator: undefined,
    enableJsonResponse: true,
  });

  res.on("close", () => {
    void transport.close();
    void mcpServer.close();
  });

  await mcpServer.connect(transport);
  await transport.handleRequest(req, res, parsedBody);
}
