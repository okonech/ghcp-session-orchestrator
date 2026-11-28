import * as os from "node:os";
import {
  DEFAULT_HEARTBEAT_INTERVAL_MS,
  MAX_TASK_LIST_LIMIT,
  compactAckMessageResult,
  compactBroadcastResult,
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
  filterTasksForTool,
  isTaskListLimit,
  type HubPushEvent,
  type PeerRecord,
  type PeerStatus,
} from "@ghcp-mesh/shared";
import { joinSession, type JoinedSession, type ToolDefinition } from "@microsoft/copilot-sdk/extension";
import { MeshClientError, MeshHubClient, MeshSseStream } from "./client.js";
import {
  createFileTokenProvider,
  deriveDefaultPeerName,
  detectGitWorkspace,
  loadMeshClientConfig,
  loadMeshCredentials,
  resolveDefaultChannels,
} from "./config.js";
import { MeshQueueRecovery } from "./queue.js";

const CLEANUP_TIMEOUT_MS = 750;
const PRESENCE_DRAIN_TIMEOUT_MS = 200;

function jsonResult(data: unknown) {
  return {
    textResultForLlm: JSON.stringify(data),
    resultType: "success" as const,
  };
}

function errorResult(err: unknown) {
  const msg =
    err instanceof MeshClientError
      ? `[${err.code}] ${err.message}`
      : err instanceof Error
        ? err.message
        : String(err);
  return {
    textResultForLlm: msg,
    resultType: "failure" as const,
    error: msg,
  };
}

async function main(): Promise<void> {
  const config = loadMeshClientConfig(process.env);
  const git = detectGitWorkspace(process.cwd());
  const host = os.hostname();

  let sessionRef: JoinedSession | null = null;
  let client: MeshHubClient | null = null;
  let stream: MeshSseStream | null = null;
  let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  let currentPeer: PeerRecord | null = null;
  let currentStatus: PeerStatus = "idle";
  let muted = config?.autoWakeup === false;
  let shuttingDown = false;
  let cleanupPromise: Promise<void> | null = null;
  const presenceWrites = new Set<Promise<unknown>>();
  const presenceRequests = new AbortController();
  let queueRecovery: MeshQueueRecovery | null = null;
  let registeredAfterSeq = 0;

  const trackPresence = async <T>(write: Promise<T>): Promise<T> => {
    presenceWrites.add(write);
    try {
      return await write;
    } finally {
      presenceWrites.delete(write);
    }
  };

  const requireClient = (): { client: MeshHubClient; sessionId: string } => {
    if (!client || !sessionRef) {
      throw new Error(
        "GHCP Mesh is not connected. Run `ghcp-mesh login --hub <url>` on this machine, then run `/mesh reconnect`.",
      );
    }
    return { client, sessionId: sessionRef.sessionId };
  };

  const registerCurrentPeer = async (
    hubClient: MeshHubClient,
    sessionId: string,
    overrideName?: string,
    overrideRole?: string,
  ): Promise<PeerRecord> => {
    const latestGit = detectGitWorkspace(process.cwd());
    const activeConfig = loadMeshClientConfig(process.env) ?? config!;
    const name =
      overrideName ??
      currentPeer?.name ??
      deriveDefaultPeerName(sessionId, activeConfig, latestGit);
    const role = overrideRole ?? currentPeer?.role ?? activeConfig?.role ?? null;
    const defaultTopics = resolveDefaultChannels(activeConfig, latestGit);
    const primaryChannel = currentPeer?.primaryChannel ?? defaultTopics.primaryChannel;
    const channels = currentPeer
      ? [...new Set([...currentPeer.channels, ...defaultTopics.channels])]
      : defaultTopics.channels;

    const { peer, latestSeq } = await trackPresence(hubClient.registerPeer({
      sessionId,
      name,
      host,
      repo: latestGit.repo,
      branch: latestGit.branch,
      cwd: latestGit.cwd,
      role,
      channel: primaryChannel,
      channels,
      transport: "extension-sse",
      canPushWakeup: true,
    }, presenceRequests.signal));
    registeredAfterSeq = latestSeq;
    currentPeer = peer;
    return peer;
  };

  const handlePushEvent = async (event: HubPushEvent): Promise<void> => {
    if (shuttingDown) return;
    await queueRecovery?.handle(event);
  };

  const connectToHub = async (session: JoinedSession): Promise<void> => {
    if (shuttingDown) return;
    const activeConfig = loadMeshClientConfig(process.env);
    const activeCreds = loadMeshCredentials(process.env);
    if (!activeConfig || !activeCreds?.accessToken) {
      await session.log(
        "[ghcp-mesh] Not logged in. Run `ghcp-mesh login --hub <url>` to connect this machine to your Hub.",
        { level: "info", ephemeral: true },
      );
      return;
    }

    const useEnvToken = Boolean(process.env.GHCP_MESH_TOKEN?.trim());
    const credsHubUrl = (activeCreds.hubUrl || "").replace(/\/+$/, "");
    if (!useEnvToken && credsHubUrl && credsHubUrl !== activeConfig.hubUrl) {
      await session.log(
        `[ghcp-mesh] Stored credentials belong to ${credsHubUrl}, not ${activeConfig.hubUrl}. Run \`ghcp-mesh login --hub ${activeConfig.hubUrl}\`.`,
        { level: "warning", ephemeral: true },
      );
      return;
    }

    if (stream) {
      await stream.stop();
      stream = null;
    }
    if (shuttingDown) return;

    const hubClient = new MeshHubClient(activeConfig.hubUrl, {
      accessToken: activeCreds.accessToken,
      expiresAt: activeCreds.expiresAt,
      refreshToken: useEnvToken ? undefined : activeCreds.refreshToken,
      ...(useEnvToken
        ? {}
        : { tokenProvider: createFileTokenProvider(activeConfig.hubUrl, process.env) }),
    });
    client = hubClient;

    const peer = await registerCurrentPeer(hubClient, session.sessionId);
    if (shuttingDown) return;
    const initialAfterSeq = registeredAfterSeq;
    try {
      await queueRecovery?.recover();
    } catch (err) {
      if (shuttingDown) return;
      muted = true;
      await session.log(`[ghcp-mesh] Queue recovery failed; wakeups paused, Hub inbox retained. ${err instanceof Error ? err.message : String(err)} Retry /mesh unmute.`, {
        level: "warning", ephemeral: true,
      });
    }
    if (shuttingDown) return;

    stream = new MeshSseStream({
      client: hubClient,
      sessionId: session.sessionId,
      initialAfterSeq,
      onEvent: (ev) => handlePushEvent(ev),
      onPeerMissing: async () => {
        if (shuttingDown) return;
        await registerCurrentPeer(hubClient, session.sessionId);
      },
      onConnected: async ({ reconnected, planned }) => {
        if (shuttingDown) return;
        if (reconnected && !planned && !muted) await queueRecovery?.recover();
      },
      onError: (err) => {
        if (shuttingDown) return;
        void session.log(`[ghcp-mesh] SSE reconnect error: ${err.message}`, {
          level: "warning",
          ephemeral: true,
        });
      },
    });
    stream.start();

    if (heartbeatTimer) clearInterval(heartbeatTimer);
    heartbeatTimer = setInterval(() => {
      if (!client || !sessionRef || shuttingDown) return;
      const latestGit = detectGitWorkspace(process.cwd());
      void trackPresence(
        client.heartbeat(sessionRef.sessionId, {
          status: currentStatus,
          branch: latestGit.branch,
          renewLeases: true,
        }, presenceRequests.signal),
      ).catch(() => {});
    }, DEFAULT_HEARTBEAT_INTERVAL_MS);
    heartbeatTimer.unref();

    await session.log(
      `[ghcp-mesh] Connected as "${peer.name}" [topics: ${peer.channels.join(", ")}] to ${activeConfig.hubUrl} (${git.repo || "no-repo"}${git.branch ? `@${git.branch}` : ""})`,
      { level: "info", ephemeral: true },
    );
  };

  const cleanup = (): Promise<void> => {
    if (cleanupPromise) return cleanupPromise;
    shuttingDown = true;
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    void stream?.stop();
    stream = null;
    const activeClient = client;
    const sessionId = sessionRef?.sessionId;
    cleanupPromise = (async () => {
      if (!activeClient || !sessionId) return;
      const refresh = activeClient.beginShutdown();
      const controller = new AbortController();
      const deadline = new Promise<never>((_, reject) => {
        controller.signal.addEventListener("abort", () => reject(controller.signal.reason), { once: true });
      });
      const timer = setTimeout(() => controller.abort(new Error("Hub shutdown deadline expired")), CLEANUP_TIMEOUT_MS);
      let drainTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        // A presence write may have committed even if its response stalled. Reserve time for offline.
        await Promise.race([
          Promise.allSettled([...presenceWrites, refresh]),
          new Promise<void>((resolve) => {
            drainTimer = setTimeout(resolve, PRESENCE_DRAIN_TIMEOUT_MS);
          }),
        ]);
        presenceRequests.abort();
        await Promise.race([
          deadline,
          (async () => {
            const [offline] = await Promise.allSettled([
              activeClient.markOfflineOnShutdown(sessionId, controller.signal),
              refresh,
            ]);
            if (offline.status === "rejected") throw offline.reason;
          })(),
        ]);
      } catch (err) {
        console.error("[ghcp-mesh] Could not mark peer offline; heartbeat expiry will recover:", err);
      } finally {
        if (drainTimer) clearTimeout(drainTimer);
        clearTimeout(timer);
      }
    })();
    return cleanupPromise;
  };

  const requireQueue = (): MeshQueueRecovery => {
    if (!queueRecovery) throw new Error("Mesh runtime queue is not initialized.");
    return queueRecovery;
  };

  const flushQueue = async () => {
    muted = true;
    return requireQueue().flush();
  };

  const tools: ToolDefinition[] = [
    {
      name: "mesh_whoami",
      description:
        "Show this session's mesh peer identity (name, session ID, host, repo, branch, role, hub URL, connection state).",
      parameters: { type: "object", properties: {} },
      skipPermission: true,
      handler: async () => {
        return jsonResult({
          connected: Boolean(stream?.isConnected),
          hubUrl: client?.hubUrl ?? null,
          muted,
          status: currentStatus,
          peer: currentPeer ? compactPeer(currentPeer) : null,
        });
      },
    },
    {
      name: "mesh_queue_status",
      description:
        "Inspect this session's CLI mesh queue separately from Hub inbox state. Does not inspect another session or clear messages.",
      parameters: { type: "object", properties: {} },
      skipPermission: true,
      handler: async () => {
        try {
          return jsonResult(await requireQueue().status());
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_flush_queue",
      description:
        "Clear only identifiable mesh-owned pending CLI prompts in this session and pause automatic wakeups until /mesh unmute. Preserves Hub inbox records, human prompts, other agents, active work and schedules. Cannot clear unaddressable immediate steering messages.",
      parameters: { type: "object", properties: {} },
      handler: async () => {
        try {
          return jsonResult(await flushQueue());
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_set_identity",
      description:
        "Rename this session peer or update its declared role/specialty (e.g. 'backend-api', 'frontend', 'tests') on the Hub.",
      parameters: {
        type: "object",
        properties: {
          name: { type: "string", description: "New human-friendly peer name (alphanumeric/hyphens)" },
          role: { type: "string", description: "Short description of this session's role or focus" },
        },
      },
      skipPermission: true,
      handler: async (args: { name?: string; role?: string }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.updatePeer(sessionId, {
            ...(args.name ? { name: args.name } : {}),
            ...(args.role !== undefined ? { role: args.role } : {}),
          });
          currentPeer = peer;
          return jsonResult(compactPeerAck(peer));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_join_channel",
      description:
        "Opt this session into an additional pub/sub topic/channel (e.g., 'magic-app', 'okonech/magic-app', or 'shared-infra') so it can discover and exchange messages/tasks/locks with peers subscribed to that topic.",
      parameters: {
        type: "object",
        required: ["channel"],
        properties: {
          channel: { type: "string", description: "Topic/channel name to subscribe to" },
          set_primary: {
            type: "boolean",
            description: "Also make this topic the session's primary/default topic for broadcasts, tasks, and locks",
          },
        },
      },
      skipPermission: true,
      handler: async (args: { channel: string; set_primary?: boolean }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.joinChannel(sessionId, args.channel, args.set_primary ?? false);
          currentPeer = peer;
          return jsonResult(compactPeerAck(peer));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_leave_channel",
      description:
        "Opt this session out of a pub/sub topic/channel (cannot leave your last remaining topic).",
      parameters: {
        type: "object",
        required: ["channel"],
        properties: {
          channel: { type: "string", description: "Topic/channel name to unsubscribe from" },
        },
      },
      skipPermission: true,
      handler: async (args: { channel: string }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.leaveChannel(sessionId, args.channel);
          currentPeer = peer;
          return jsonResult(compactPeerAck(peer));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_list_peers",
      description:
        "List other Copilot CLI sessions sharing at least one topic/channel with this session (strictly isolated from unrelated project topics).",
      parameters: {
        type: "object",
        properties: {
          channel: { type: "string", description: "Optional specific subscribed topic/channel to filter by" },
          include_offline: { type: "boolean", description: "Include recently offline peers (default false)" },
          repo: { type: "string", description: "Filter by repository name" },
          role: { type: "string", description: "Filter by peer role" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        channel?: string;
        include_offline?: boolean;
        repo?: string;
        role?: string;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.listPeers({
            forSessionId: sessionId,
            channel: args.channel,
            includeOffline: args.include_offline ?? false,
            repo: args.repo,
            role: args.role,
          });
          return jsonResult({
            self: currentPeer
              ? {
                  name: currentPeer.name,
                  sessionId: currentPeer.sessionId,
                  primaryChannel: currentPeer.primaryChannel,
                  channels: currentPeer.channels,
                }
              : null,
            peers: res.peers.map(compactPeer),
          });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_send_message",
      description:
        "Send a real-time durable message to another Copilot session sharing a topic/channel. Automatically wakes the recipient if idle or queues/steers it if busy.",
      parameters: {
        type: "object",
        required: ["to", "body"],
        properties: {
          to: { type: "string", description: "Target peer name or session ID (from mesh_list_peers)" },
          channel: { type: "string", description: "Optional explicit shared topic/channel" },
          body: { type: "string", description: "Concise message body, including branch/commit SHAs or specific questions" },
          mode: {
            type: "string",
            enum: ["enqueue", "immediate"],
            description: "Use 'enqueue' for normal handoffs (default); 'immediate' only for urgent conflicts/corrections.",
          },
          reply_requested: {
            type: "boolean",
            description: "Set false for pure FYI/status notices so peers do not waste turns sending courtesy acknowledgements.",
          },
          thread_id: { type: "string", description: "Optional thread ID when replying to an incoming peer message" },
          hop_count: {
            type: "number",
            description: "Pass incoming message's hopCount + 1 when replying in a thread to enforce loop protection.",
          },
          idempotency_key: { type: "string", description: "Optional deduplication key" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        to: string;
        channel?: string;
        body: string;
        mode?: "enqueue" | "immediate";
        reply_requested?: boolean;
        thread_id?: string;
        hop_count?: number;
        idempotency_key?: string;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.sendMessage({
            fromSessionId: sessionId,
            to: args.to,
            channel: args.channel,
            body: args.body,
            mode: args.mode ?? "enqueue",
            replyRequested: args.reply_requested ?? true,
            threadId: args.thread_id,
            hopCount: args.hop_count,
            idempotencyKey: args.idempotency_key,
          });
          return jsonResult(compactSendMessageResult(res));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_broadcast",
      description:
        "Broadcast a notice to online peers within a topic/channel (defaults to this session's primary topic). Defaults to reply_requested=false.",
      parameters: {
        type: "object",
        required: ["body"],
        properties: {
          channel: { type: "string", description: "Subscribed topic/channel to broadcast to (defaults to primary topic)" },
          body: { type: "string", description: "Announcement text" },
          mode: { type: "string", enum: ["enqueue", "immediate"] },
          reply_requested: { type: "boolean" },
          repo: { type: "string" },
          role: { type: "string" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        channel?: string;
        body: string;
        mode?: "enqueue" | "immediate";
        reply_requested?: boolean;
        repo?: string;
        role?: string;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.broadcast({
            fromSessionId: sessionId,
            channel: args.channel,
            body: args.body,
            mode: args.mode ?? "enqueue",
            replyRequested: args.reply_requested ?? false,
            repo: args.repo,
            role: args.role,
          });
          return jsonResult(compactBroadcastResult(res));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_read_inbox",
      description: "Read pending, delivered, or acknowledged messages sent to this session (optionally filtered by topic).",
      parameters: {
        type: "object",
        properties: {
          channel: { type: "string" },
          status: { type: "string", enum: ["queued", "delivered", "acked", "pending"] },
          limit: { type: "number" },
          after_seq: { type: "number", description: "Continue pagination after the last returned message seq." },
        },
      },
      skipPermission: true,
      handler: async (args: {
        channel?: string;
        status?: "queued" | "delivered" | "acked" | "pending";
        limit?: number;
        after_seq?: number;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.readInbox(sessionId, {
            channel: args.channel,
            status: args.status ?? "pending",
            limit: args.limit ?? 25,
            afterSeq: args.after_seq,
          });
          return jsonResult({ messages: res.messages.map(compactInboxMessage) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_ack_message",
      description: "Mark an incoming peer message as acknowledged/handled on the Hub.",
      parameters: {
        type: "object",
        required: ["message_id"],
        properties: {
          message_id: { type: "string" },
          note: { type: "string", description: "Optional short resolution note" },
        },
      },
      skipPermission: true,
      handler: async (args: { message_id: string; note?: string }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.ackMessage(args.message_id, sessionId, args.note);
          return jsonResult(compactAckMessageResult(res.message));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_watch_peer",
      description:
        "Subscribe to be woken up automatically when a busy peer in a shared topic finishes its turn (becomes idle) or goes offline.",
      parameters: {
        type: "object",
        required: ["target"],
        properties: {
          target: { type: "string", description: "Target peer name or session ID" },
          channel: { type: "string", description: "Optional explicit shared topic/channel" },
          one_shot: { type: "boolean", description: "Notify once then remove subscription (default true)" },
        },
      },
      skipPermission: true,
      handler: async (args: { target: string; channel?: string; one_shot?: boolean }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.watchPeer(sessionId, {
            target: args.target,
            channel: args.channel,
            oneShot: args.one_shot ?? true,
          });
          return jsonResult(compactWatchPeerResult(res));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_create_task",
      description:
        "Create a durable task on the topic-scoped atomic task board (replaces shared session-management files). Supports depends_on prerequisites within the same topic.",
      parameters: {
        type: "object",
        required: ["title"],
        properties: {
          title: { type: "string" },
          description: { type: "string" },
          channel: { type: "string", description: "Subscribed topic/channel (defaults to your primary topic)" },
          priority: { type: "number", description: "0-100, higher runs first (default 50)" },
          depends_on: { type: "array", items: { type: "string" }, description: "Prerequisite task IDs" },
          labels: { type: "array", items: { type: "string" } },
          branch: { type: "string" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        title: string;
        description?: string;
        channel?: string;
        priority?: number;
        depends_on?: string[];
        labels?: string[];
        branch?: string;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.createTask({
            title: args.title,
            description: args.description,
            channel: args.channel,
            priority: args.priority,
            dependsOn: args.depends_on,
            labels: args.labels,
            branch: args.branch ?? null,
            createdBySessionId: sessionId,
          });
          return jsonResult({ task: compactTaskRef(res.task) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_list_tasks",
      description:
        "List tasks visible in your subscribed topics/channels. Defaults to active tasks only (open, claimed, in_progress, blocked); pass status or include_terminal=true to include completed/failed/cancelled tasks. Set ready_only=true for open unblocked tasks.",
      parameters: {
        type: "object",
        properties: {
          channel: { type: "string", description: "Optional specific subscribed topic/channel" },
          status: {
            type: "string",
            enum: ["open", "claimed", "in_progress", "blocked", "completed", "failed", "cancelled"],
          },
          assignee: { type: "string" },
          ready_only: { type: "boolean" },
          include_terminal: {
            type: "boolean",
            description: "Include completed, failed, and cancelled tasks (default false; ignored when status is set)",
          },
          limit: {
            type: "integer",
            minimum: 1,
            maximum: MAX_TASK_LIST_LIMIT,
            description: "Optional maximum number of tasks to return",
          },
        },
      },
      skipPermission: true,
      handler: async (args: {
        channel?: string;
        status?: "open" | "claimed" | "in_progress" | "blocked" | "completed" | "failed" | "cancelled";
        assignee?: string;
        ready_only?: boolean;
        include_terminal?: boolean;
        limit?: number;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const includeTerminal = args.include_terminal === true;
          const limit = args.limit;
          if (limit !== undefined && !isTaskListLimit(limit)) {
            throw new Error(`limit must be an integer from 1 to ${MAX_TASK_LIST_LIMIT}.`);
          }
          const res = await hub.listTasks({
            forSessionId: sessionId,
            channel: args.channel,
            status: args.status,
            assignee: args.assignee,
            readyOnly: args.ready_only,
            includeTerminal,
            limit,
          });
          const tasks = filterTasksForTool(res.tasks, {
            status: args.status,
            includeTerminal,
            limit,
          });
          return jsonResult({ tasks: tasks.map(compactTask) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_claim_task",
      description:
        "Atomically claim an open, unblocked task with a renewable lease (prevents race conditions between VMs).",
      parameters: {
        type: "object",
        required: ["task_id"],
        properties: {
          task_id: { type: "string" },
          branch: { type: "string", description: "Dedicated git branch for this task" },
          lease_seconds: { type: "number" },
        },
      },
      skipPermission: true,
      handler: async (args: { task_id: string; branch?: string; lease_seconds?: number }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.claimTask(args.task_id, {
            sessionId,
            branch: args.branch,
            leaseSeconds: args.lease_seconds,
          });
          return jsonResult({ task: compactTask(res.task) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_update_task",
      description: "Update progress notes, branch, or status for a task claimed by this session.",
      parameters: {
        type: "object",
        required: ["task_id"],
        properties: {
          task_id: { type: "string" },
          status: { type: "string", enum: ["claimed", "in_progress", "blocked"] },
          progress_note: { type: "string" },
          branch: { type: "string" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        task_id: string;
        status?: "claimed" | "in_progress" | "blocked";
        progress_note?: string;
        branch?: string;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.updateTask(args.task_id, {
            sessionId,
            status: args.status,
            progressNote: args.progress_note,
            branch: args.branch,
          });
          return jsonResult({ task: compactTaskRef(res.task) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_complete_task",
      description:
        "Mark a claimed task completed (or failed/cancelled), recording summary, commit SHA, and PR URL. Automatically unblocks dependent tasks and notifies idle peers.",
      parameters: {
        type: "object",
        required: ["task_id"],
        properties: {
          task_id: { type: "string" },
          status: { type: "string", enum: ["completed", "failed", "cancelled"] },
          summary: { type: "string" },
          commit_sha: { type: "string" },
          pr_url: { type: "string" },
          notify_peers: { type: "boolean" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        task_id: string;
        status?: "completed" | "failed" | "cancelled";
        summary?: string;
        commit_sha?: string;
        pr_url?: string;
        notify_peers?: boolean;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.completeTask(args.task_id, {
            sessionId,
            status: args.status ?? "completed",
            summary: args.summary ?? "",
            commitSha: args.commit_sha ?? null,
            prUrl: args.pr_url ?? null,
            notifyPeers: args.notify_peers ?? true,
          });
          return jsonResult(compactTaskCompleted(res));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_release_task",
      description: "Release a claimed task back to open so another session can pick it up.",
      parameters: {
        type: "object",
        required: ["task_id"],
        properties: {
          task_id: { type: "string" },
          reason: { type: "string" },
          force: { type: "boolean" },
        },
      },
      skipPermission: true,
      handler: async (args: { task_id: string; reason?: string; force?: boolean }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.releaseTask(args.task_id, {
            sessionId,
            reason: args.reason,
            force: args.force,
          });
          return jsonResult({ task: compactTaskRef(res.task) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_acquire_lock",
      description:
        "Acquire a topic-scoped lease-backed advisory lock on a shared resource (e.g., 'branch:main' before pushing/integrating, or 'file:schema.sql').",
      parameters: {
        type: "object",
        required: ["resource"],
        properties: {
          resource: { type: "string" },
          channel: { type: "string", description: "Subscribed topic/channel (defaults to your primary topic)" },
          reason: { type: "string" },
          lease_seconds: { type: "number" },
        },
      },
      skipPermission: true,
      handler: async (args: {
        resource: string;
        channel?: string;
        reason?: string;
        lease_seconds?: number;
      }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.acquireLock({
            sessionId,
            channel: args.channel,
            resource: args.resource,
            reason: args.reason ?? null,
            leaseSeconds: args.lease_seconds,
          });
          return jsonResult(compactLockAcquired(res.lock));
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_release_lock",
      description: "Release a previously acquired topic-scoped advisory lock.",
      parameters: {
        type: "object",
        required: ["resource"],
        properties: {
          resource: { type: "string" },
          channel: { type: "string", description: "Topic/channel (defaults to your primary topic)" },
          force: { type: "boolean" },
        },
      },
      skipPermission: true,
      handler: async (args: { resource: string; channel?: string; force?: boolean }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.releaseLock({
            sessionId,
            channel: args.channel,
            resource: args.resource,
            force: args.force,
          });
          return jsonResult(res);
        } catch (err) {
          return errorResult(err);
        }
      },
    },
    {
      name: "mesh_list_locks",
      description: "List active advisory locks held by peers in your subscribed topics/channels.",
      parameters: {
        type: "object",
        properties: {
          channel: { type: "string", description: "Optional specific subscribed topic/channel" },
        },
      },
      skipPermission: true,
      handler: async (args: { channel?: string }) => {
        try {
          const { client: hub, sessionId } = requireClient();
          const res = await hub.listLocks({
            forSessionId: sessionId,
            channel: args.channel,
          });
          return jsonResult({ locks: res.locks.map(compactLock) });
        } catch (err) {
          return errorResult(err);
        }
      },
    },
  ];

  const handleMeshSlashCommand = async (rawArgs: string): Promise<void> => {
    const session = sessionRef;
    if (!session) return;
    const trimmed = rawArgs.trim();
    const [sub = "status", ...rest] = trimmed ? trimmed.split(/\s+/) : ["status"];
    const tail = rest.join(" ").trim();

    try {
      switch (sub.toLowerCase()) {
        case "help": {
          await session.log(
            [
              "GHCP Mesh commands:",
              "  /mesh status                  Show connection, peer identity, topics, and scoped counts",
              "  /mesh topics                  Show topics/channels this session is subscribed to",
              "  /mesh join <topic> [--primary] Opt into an additional pub/sub topic/channel",
              "  /mesh leave <topic>           Unsubscribe from a topic/channel",
              "  /mesh peers [topic]           List sessions sharing your topic(s)",
              "  /mesh name <peer-name>        Rename this session",
              "  /mesh role <role-text>        Set this session's role/specialty",
              "  /mesh send <peer> <msg>       Send a direct message to a peer in a shared topic",
              "  /mesh tasks [topic] [--all]   List active tasks (add --all for completed/failed/cancelled)",
              "  /mesh locks [topic]           List active advisory locks in your subscribed topic(s)",
              "  /mesh mute | unmute           Pause/resume automatic peer wakeups",
              "  /mesh queue                   Compare local runtime queue and Hub inbox counts",
              "  /mesh flush                   Clear mesh prompts, preserve inbox, pause wakeups",
              "  /mesh reconnect               Reconnect to the Hub",
            ].join("\n"),
            { level: "info", ephemeral: true },
          );
          return;
        }
        case "topics":
        case "channels": {
          if (!currentPeer) {
            await session.log("[ghcp-mesh] Not registered yet. Run /mesh reconnect.", {
              level: "warning",
              ephemeral: true,
            });
            return;
          }
          const formatted = currentPeer.channels
            .map((c) => (c === currentPeer!.primaryChannel ? `${c} (primary)` : c))
            .join(", ");
          await session.log(`[ghcp-mesh] Subscribed topics: ${formatted}`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "join": {
          const setPrimary = rest.includes("--primary");
          const topic = rest.find((a) => !a.startsWith("--"));
          if (!topic) {
            await session.log("Usage: /mesh join <topic> [--primary]", {
              level: "warning",
              ephemeral: true,
            });
            return;
          }
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.joinChannel(sessionId, topic, setPrimary);
          currentPeer = peer;
          await session.log(
            `[ghcp-mesh] Joined topic "${topic}". Active topics: ${peer.channels.join(", ")} (primary: ${peer.primaryChannel})`,
            { level: "info", ephemeral: true },
          );
          return;
        }
        case "leave": {
          const topic = rest[0];
          if (!topic) {
            await session.log("Usage: /mesh leave <topic>", {
              level: "warning",
              ephemeral: true,
            });
            return;
          }
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.leaveChannel(sessionId, topic);
          currentPeer = peer;
          await session.log(
            `[ghcp-mesh] Left topic "${topic}". Active topics: ${peer.channels.join(", ")} (primary: ${peer.primaryChannel})`,
            { level: "info", ephemeral: true },
          );
          return;
        }
        case "mute": {
          muted = true;
          await session.log("[ghcp-mesh] Incoming peer wakeups muted (messages remain queued on Hub).", {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "unmute": {
          muted = false;
          try {
            await requireQueue().recover();
          } catch (err) {
            muted = true;
            throw err;
          }
          await session.log("[ghcp-mesh] Incoming peer wakeups resumed.", {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "queue": {
          const state = await requireQueue().status();
          await session.log(
            `[ghcp-mesh] Local runtime: ${state.runtimeMeshItems} mesh / ${state.runtimeTotalItems} total queued; ${state.runtimeSteeringMessages} unaddressable steering; ${state.unmatchedAgentItems} unmatched agent entries. Hub: ${state.hubQueued ?? "unknown"} queued + ${state.hubDelivered ?? "unknown"} delivered/unacked. Muted: ${state.muted}.${state.runtimeTotalItems === 0 && state.runtimeSteeringMessages === 0 ? " If the app still displays queued rows, its view may be stale or historical; this runtime reports no pending items." : ""}`,
            { level: state.hubError ? "warning" : "info", ephemeral: true },
          );
          return;
        }
        case "flush": {
          const result = await flushQueue();
          await session.log(
            `[ghcp-mesh] Removed ${result.removed} mesh runtime prompts; Hub records preserved (${result.hubPending ?? "unknown"} pending). Automatic wakeups paused; /mesh unmute resumes catch-up. Preserved ${result.unmatchedAgentItems} unmatched agent entries and ${result.runtimeSteeringMessages} unaddressable steering messages.${result.hubError ? ` Legacy mapping incomplete: ${result.hubError}` : ""}`,
            { level: result.hubError ? "warning" : "info", ephemeral: true },
          );
          return;
        }
        case "reconnect": {
          await connectToHub(session);
          return;
        }
        case "name": {
          if (!tail) {
            await session.log("Usage: /mesh name <new-peer-name>", { level: "warning", ephemeral: true });
            return;
          }
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.updatePeer(sessionId, { name: tail });
          currentPeer = peer;
          await session.log(`[ghcp-mesh] Renamed peer to "${peer.name}".`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "role": {
          if (!tail) {
            await session.log("Usage: /mesh role <role-description>", { level: "warning", ephemeral: true });
            return;
          }
          const { client: hub, sessionId } = requireClient();
          const { peer } = await hub.updatePeer(sessionId, { role: tail });
          currentPeer = peer;
          await session.log(`[ghcp-mesh] Updated role to "${peer.role}".`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "peers": {
          const { client: hub, sessionId } = requireClient();
          const { peers } = await hub.listPeers({
            forSessionId: sessionId,
            channel: rest[0],
            includeOffline: true,
          });
          if (peers.length === 0) {
            await session.log("[ghcp-mesh] No peers in your topic(s).", { level: "info", ephemeral: true });
            return;
          }
          const lines = peers.map(
            (p) =>
              `  ${p.sessionId === session.sessionId ? "*" : " "} ${p.name} [${p.status}] topics=[${p.channels.join(",")}] host=${p.host} repo=${p.repo ?? "-"}${p.branch ? `@${p.branch}` : ""}${p.role ? ` role=${p.role}` : ""}`,
          );
          await session.log(`[ghcp-mesh] Peers (${peers.length}):\n${lines.join("\n")}`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "send": {
          const [target, ...msgParts] = rest;
          const body = msgParts.join(" ").trim();
          if (!target || !body) {
            await session.log("Usage: /mesh send <peer-name> <message>", {
              level: "warning",
              ephemeral: true,
            });
            return;
          }
          const { client: hub, sessionId } = requireClient();
          const res = await hub.sendMessage({
            fromSessionId: sessionId,
            to: target,
            body,
            mode: "enqueue",
            replyRequested: true,
          });
          await session.log(
            `[ghcp-mesh] Sent ${res.message.id} [${res.message.channel}] → ${res.message.toName} (${res.pushedLive ? "pushed live" : "queued"})`,
            { level: "info", ephemeral: true },
          );
          return;
        }
        case "tasks": {
          const showAll = rest.includes("--all");
          const topic = rest.find((a) => !a.startsWith("--"));
          const { client: hub, sessionId } = requireClient();
          const res = await hub.listTasks({
            forSessionId: sessionId,
            channel: topic,
            includeTerminal: showAll,
          });
          const tasks = filterTasksForTool(res.tasks, { includeTerminal: showAll });
          if (tasks.length === 0) {
            await session.log(
              showAll ? "[ghcp-mesh] No tasks in your topic(s)." : "[ghcp-mesh] No active tasks in your topic(s).",
              { level: "info", ephemeral: true },
            );
            return;
          }
          const lines = tasks.map(
            (t) =>
              `  ${t.id} [${t.channel}] [${t.status}] p=${t.priority} ${t.title}${t.ownerName ? ` (owner=${t.ownerName})` : ""}${t.dependsOn.length ? ` deps=[${t.dependsOn.join(",")}]` : ""}`,
          );
          await session.log(`[ghcp-mesh] Tasks (${tasks.length}):\n${lines.join("\n")}`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "locks": {
          const { client: hub, sessionId } = requireClient();
          const { locks } = await hub.listLocks({
            forSessionId: sessionId,
            channel: rest[0],
          });
          if (locks.length === 0) {
            await session.log("[ghcp-mesh] No active advisory locks in your topic(s).", { level: "info", ephemeral: true });
            return;
          }
          const lines = locks.map(
            (l) => `  [${l.channel}] ${l.resource} held by ${l.ownerName} until ${l.leaseExpiresAt}${l.reason ? ` (${l.reason})` : ""}`,
          );
          await session.log(`[ghcp-mesh] Locks (${locks.length}):\n${lines.join("\n")}`, {
            level: "info",
            ephemeral: true,
          });
          return;
        }
        case "status":
        default: {
          if (!client) {
            await session.log(
              "[ghcp-mesh] Disconnected. Run `ghcp-mesh login --hub <url>` then `/mesh reconnect`.",
              { level: "warning", ephemeral: true },
            );
            return;
          }
          const [{ peers }, { tasks }, { locks }] = await Promise.all([
            client.listPeers({ forSessionId: session.sessionId, includeOffline: false }),
            client.listTasks({ forSessionId: session.sessionId, status: "open" }),
            client.listLocks({ forSessionId: session.sessionId }),
          ]);
          const topicList = currentPeer ? currentPeer.channels.join(", ") : "?";
          await session.log(
            `[ghcp-mesh] Peer: ${currentPeer?.name ?? "?"} (${currentStatus}) | Topics: [${topicList}] | Hub: ${client.hubUrl} | SSE: ${stream?.isConnected ? "live" : "reconnecting"} | Muted: ${muted} | Visible online peers: ${peers.length} | Open tasks: ${tasks.length} | Locks: ${locks.length}`,
            { level: "info", ephemeral: true },
          );
        }
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      await session.log(`[ghcp-mesh] Error: ${msg}`, { level: "error", ephemeral: true });
    }
  };

  const session = await joinSession({
    tools: {
      definitions: tools,
    },
    events: {
      includeSubAgentStreamingEvents: false,
    },
    interaction: {
      commands: [
        {
          name: "mesh",
          description: "Inspect and control cross-VM Copilot session mesh (peers, send, tasks, locks, mute)",
          handler: async (ctx) => {
            await handleMeshSlashCommand(ctx.args);
          },
        },
      ],
    },
  });
  sessionRef = session;
  queueRecovery = new MeshQueueRecovery(session, () => requireClient().client, () => muted);

  const pushStatus = (nextStatus: PeerStatus) => {
    if (currentStatus === nextStatus) return;
    currentStatus = nextStatus;
    if (!client || shuttingDown) return;
    void trackPresence(
      client.updatePeer(session.sessionId, { status: nextStatus }, presenceRequests.signal),
    ).catch(() => {});
  };

  session.on("assistant.turn_start", () => pushStatus("busy"));
  session.on("session.idle", () => pushStatus("idle"));
  session.on("session.shutdown", () => {
    void cleanup();
  });

  const handleExitSignal = () => {
    void cleanup().finally(() => process.exit(0));
  };
  process.on("SIGTERM", handleExitSignal);
  process.on("SIGINT", handleExitSignal);
  process.on("beforeExit", () => {
    if (cleanupPromise) return;
    void cleanup();
  });
  if (process.env.SESSION_ID && !process.stdin.isTTY) {
    process.stdin.once("end", handleExitSignal);
    process.stdin.once("close", handleExitSignal);
  }

  try {
    await connectToHub(session);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    await session.log(`[ghcp-mesh] Startup connection failed (retry with /mesh reconnect): ${msg}`, {
      level: "warning",
      ephemeral: true,
    });
  }
}

main().catch((err) => {
  console.error("[ghcp-mesh] fatal extension error:", err);
  process.exit(1);
});
