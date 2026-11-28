import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import {
  MAX_TASK_LIST_LIMIT,
  ackMessageSchema,
  acquireLockSchema,
  broadcastMessageSchema,
  claimTaskSchema,
  completeTaskSchema,
  createTaskSchema,
  devicePollSchema,
  githubTokenExchangeSchema,
  heartbeatSchema,
  isTaskListLimit,
  joinChannelSchema,
  leaveChannelSchema,
  markDeliveredSchema,
  refreshTokenSchema,
  registerPeerSchema,
  releaseLockSchema,
  releaseTaskSchema,
  sendMessageSchema,
  subscribeIdleSchema,
  updatePeerSchema,
  updateTaskSchema,
  type AuthWhoAmI,
  type MessageStatus,
  type TaskStatus,
} from "@ghcp-mesh/shared";
import type { ZodType } from "zod";
import { HubAuthService } from "./auth.js";
import type { HubConfig } from "./config.js";
import { renderDashboardHtml } from "./dashboard.js";
import { HubError } from "./errors.js";
import { HubEventBus } from "./eventBus.js";
import { handleMcpHttpRequest } from "./mcp.js";
import { HubStore } from "./store.js";

const MAX_BODY_BYTES = 256 * 1024;

export interface HubServerHandle {
  server: Server;
  store: HubStore;
  auth: HubAuthService;
  eventBus: HubEventBus;
  config: HubConfig;
  start(): Promise<{ host: string; port: number; url: string }>;
  stop(): Promise<void>;
}

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(payload);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > MAX_BODY_BYTES) {
      throw new HubError(413, "PAYLOAD_TOO_LARGE", `Request body exceeds ${MAX_BODY_BYTES} bytes.`);
    }
    chunks.push(buf);
  }
  if (total === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new HubError(400, "INVALID_JSON", "Request body must be valid JSON.");
  }
}

function parseWithSchema<T>(schema: ZodType<T>, raw: unknown): T {
  const parsed = schema.safeParse(raw);
  if (!parsed.success) {
    throw new HubError(400, "VALIDATION_ERROR", "Invalid request parameters.", {
      issues: parsed.error.issues,
    });
  }
  return parsed.data;
}

function extractBearerToken(req: IncomingMessage): string {
  const header = req.headers.authorization;
  if (!header || !header.startsWith("Bearer ")) {
    throw new HubError(401, "UNAUTHORIZED", "Missing Authorization: Bearer <token> header.");
  }
  const token = header.slice("Bearer ".length).trim();
  if (!token) {
    throw new HubError(401, "UNAUTHORIZED", "Empty Bearer token.");
  }
  return token;
}

function decodeSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new HubError(400, "BAD_PATH", "Malformed URL path segment.");
  }
}

export function createHubServer(
  config: HubConfig,
  deps?: { fetchFn?: typeof fetch },
): HubServerHandle {
  const store = new HubStore({
    dbPath: config.dbPath,
    backupPath: config.backupPath,
    backupDebounceMs: config.backupDebounceMs,
    sqliteJournalMode: config.sqliteJournalMode,
    maxHopCount: config.maxHopCount,
    pairRateLimitPerMinute: config.pairRateLimitPerMinute,
    offlineGraceMs: config.offlineGraceMs,
  });
  const auth = new HubAuthService(config, store, deps?.fetchFn);
  const eventBus = new HubEventBus({
    pingIntervalMs: config.ssePingIntervalMs,
    maxStreamDurationMs: config.sseMaxDurationMs,
  });

  const startedAt = Date.now();
  const dashboardHtml = renderDashboardHtml();

  const reaper = setInterval(() => {
    try {
      const result = store.reapExpired();
      if (result.events.length > 0) {
        eventBus.publish(result.events);
      }
    } catch (err) {
      console.error("[hub] reaper error:", err);
    }
  }, config.reaperIntervalMs);
  reaper.unref();

  const authenticate = (req: IncomingMessage): AuthWhoAmI => {
    const token = extractBearerToken(req);
    return auth.verifyAccessToken(token);
  };

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const method = (req.method || "GET").toUpperCase();
    const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    const pathname = url.pathname.replace(/\/+$/, "") || "/";

    // Public health probe (Azure Container Apps readiness/liveness).
    if (method === "GET" && pathname === "/healthz") {
      sendJson(res, 200, {
        ok: true,
        uptimeSeconds: Math.floor((Date.now() - startedAt) / 1000),
        authMode: config.authMode,
        connectedStreams: eventBus.getConnectedSessionCount(),
      });
      return;
    }

    if (method === "GET" && pathname === "/") {
      res.writeHead(200, {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      });
      res.end(dashboardHtml);
      return;
    }

    // ---------- AUTH ROUTES ----------
    if (method === "POST" && pathname === "/auth/device/start") {
      const started = await auth.startDeviceFlow();
      sendJson(res, 200, started);
      return;
    }

    if (method === "POST" && pathname === "/auth/device/poll") {
      const body = parseWithSchema(devicePollSchema, await readJsonBody(req));
      const polled = await auth.pollDeviceFlow(body.deviceCode, body.deviceName);
      sendJson(res, 200, polled);
      return;
    }

    if (method === "POST" && pathname === "/auth/exchange/github") {
      const body = parseWithSchema(githubTokenExchangeSchema, await readJsonBody(req));
      const tokens = await auth.exchangeGithubToken(body.githubToken, body.deviceName);
      sendJson(res, 200, tokens);
      return;
    }

    if (method === "POST" && pathname === "/auth/token/refresh") {
      const body = parseWithSchema(refreshTokenSchema, await readJsonBody(req));
      const tokens = auth.refreshAccessToken(body.refreshToken);
      sendJson(res, 200, tokens);
      return;
    }

    if (method === "POST" && pathname === "/auth/token/revoke") {
      const body = parseWithSchema(refreshTokenSchema, await readJsonBody(req));
      const revoked = auth.revokeRefreshToken(body.refreshToken);
      sendJson(res, 200, { revoked });
      return;
    }

    // Everything below requires valid Bearer authentication.
    const identity = authenticate(req);

    if (method === "GET" && pathname === "/auth/whoami") {
      sendJson(res, 200, identity);
      return;
    }

    // ---------- MCP STREAMABLE HTTP ENDPOINT ----------
    if (pathname === "/mcp") {
      const parsedBody = method === "POST" ? await readJsonBody(req) : undefined;
      await handleMcpHttpRequest(req, res, parsedBody, store, eventBus);
      return;
    }

    // ---------- STATUS OVERVIEW & CHANNELS ----------
    if (method === "GET" && pathname === "/api/v1/channels") {
      sendJson(res, 200, { channels: store.listChannels() });
      return;
    }

    if (method === "GET" && pathname === "/api/v1/status") {
      const channel = url.searchParams.get("channel") || undefined;
      sendJson(res, 200, {
        channel: channel ?? null,
        channels: store.listChannels(),
        stats: store.getStats(channel),
        connectedStreams: eventBus.getConnectedSessionCount(),
        peers: store.listPeers({ includeOffline: true, channel }),
        tasks: store.listTasks({ channel }),
        locks: store.listLocks({ channel }),
        recentMessages: store.listRecentMessages(30, channel),
      });
      return;
    }

    // ---------- SSE REAL-TIME EVENT STREAM ----------
    if (method === "GET" && pathname === "/api/v1/events") {
      const sessionId = url.searchParams.get("session_id")?.trim();
      if (!sessionId) {
        throw new HubError(400, "SESSION_ID_REQUIRED", "Query parameter session_id is required.");
      }
      const peer = store.getPeer(sessionId);
      if (!peer) {
        throw new HubError(
          404,
          "PEER_NOT_FOUND",
          `Session "${sessionId}" must call POST /api/v1/sessions/register before opening /api/v1/events.`,
        );
      }

      const rawAfter =
        url.searchParams.get("after_seq") ??
        (typeof req.headers["last-event-id"] === "string" ? req.headers["last-event-id"] : null);
      const afterSeq = rawAfter !== null && /^\d+$/.test(rawAfter) ? Number(rawAfter) : 0;

      // Refresh heartbeat on SSE attach so reconnecting brings the peer back online immediately.
      const hb = store.heartbeatPeer(peer.sessionId, {
        status: peer.status === "offline" ? "idle" : peer.status,
      });
      eventBus.publish(hb.events);

      const pending = store.getPendingEventsForSession(peer.sessionId, afterSeq);
      eventBus.attachSse(peer.sessionId, res, pending, afterSeq);
      return;
    }

    // ---------- SESSIONS / PEERS ----------
    if (method === "POST" && pathname === "/api/v1/sessions/register") {
      const body = parseWithSchema(registerPeerSchema, await readJsonBody(req));
      const peer = store.registerPeer(body);
      sendJson(res, 200, {
        peer,
        latestSeq: store.getLatestSeqForSession(peer.sessionId),
      });
      return;
    }

    if (method === "GET" && pathname === "/api/v1/sessions") {
      const includeOffline = url.searchParams.get("include_offline") !== "false";
      const repo = url.searchParams.get("repo") || undefined;
      const role = url.searchParams.get("role") || undefined;
      const channel = url.searchParams.get("channel") || undefined;
      const forSessionId = url.searchParams.get("for_session_id") || undefined;
      sendJson(res, 200, {
        peers: store.listPeers({ includeOffline, repo, role, channel, forSessionId }),
      });
      return;
    }

    const sessionChannelMatch = /^\/api\/v1\/sessions\/([^/]+)\/channels\/(join|leave)$/.exec(
      pathname,
    );
    if (sessionChannelMatch && method === "POST") {
      const sessionId = decodeSegment(sessionChannelMatch[1]!);
      const action = sessionChannelMatch[2]!;
      if (action === "join") {
        const body = parseWithSchema(joinChannelSchema, await readJsonBody(req));
        const peer = store.joinChannel(sessionId, body.channel, body.setPrimary);
        sendJson(res, 200, { peer });
        return;
      }
      if (action === "leave") {
        const body = parseWithSchema(leaveChannelSchema, await readJsonBody(req));
        const peer = store.leaveChannel(sessionId, body.channel);
        sendJson(res, 200, { peer });
        return;
      }
    }

    const sessionMatch = /^\/api\/v1\/sessions\/([^/]+)(?:\/([^/]+))?$/.exec(pathname);
    if (sessionMatch) {
      const sessionId = decodeSegment(sessionMatch[1]!);
      const subAction = sessionMatch[2];

      if (method === "GET" && !subAction) {
        const peer = store.getPeer(sessionId);
        if (!peer) throw new HubError(404, "PEER_NOT_FOUND", `Peer "${sessionId}" not found.`);
        sendJson(res, 200, {
          peer,
          connectedStream: eventBus.isSessionConnected(peer.sessionId),
        });
        return;
      }

      if (method === "PATCH" && !subAction) {
        const body = parseWithSchema(updatePeerSchema, await readJsonBody(req));
        const result = store.updatePeer(sessionId, body);
        eventBus.publish(result.events);
        sendJson(res, 200, { peer: result.peer });
        return;
      }

      if (method === "POST" && subAction === "heartbeat") {
        const body = parseWithSchema(heartbeatSchema, await readJsonBody(req));
        const result = store.heartbeatPeer(sessionId, body);
        eventBus.publish(result.events);
        sendJson(res, 200, {
          peer: result.peer,
          renewedTasks: result.renewedTasks,
          renewedLocks: result.renewedLocks,
        });
        return;
      }

      if (method === "POST" && subAction === "offline") {
        const result = store.updatePeer(sessionId, { status: "offline" });
        eventBus.publish(result.events);
        sendJson(res, 200, { peer: result.peer });
        return;
      }

      if (method === "POST" && subAction === "watch") {
        const raw = (await readJsonBody(req)) as Record<string, unknown>;
        const body = parseWithSchema(subscribeIdleSchema, {
          ...raw,
          watcherSessionId: raw.watcherSessionId || sessionId,
        });
        const result = store.subscribePeerIdle(body);
        sendJson(res, 200, result);
        return;
      }
    }

    // ---------- MESSAGES ----------
    if (method === "POST" && pathname === "/api/v1/messages") {
      const body = parseWithSchema(sendMessageSchema, await readJsonBody(req));
      const result = store.sendMessage(body);
      eventBus.publish(result.event);
      sendJson(res, result.deduplicated ? 200 : 201, {
        message: result.message,
        deduplicated: result.deduplicated,
        recipientOnline: result.recipientOnline,
        pushedLive: eventBus.isSessionConnected(result.message.toSessionId),
      });
      return;
    }

    if (method === "POST" && pathname === "/api/v1/messages/broadcast") {
      const body = parseWithSchema(broadcastMessageSchema, await readJsonBody(req));
      const results = store.broadcastMessage(body);
      for (const r of results) eventBus.publish(r.event);
      sendJson(res, 201, {
        sentCount: results.length,
        messages: results.map((r) => r.message),
      });
      return;
    }

    if (method === "GET" && pathname === "/api/v1/messages/inbox") {
      const sessionId = url.searchParams.get("session_id")?.trim();
      if (!sessionId) {
        throw new HubError(400, "SESSION_ID_REQUIRED", "Query parameter session_id is required.");
      }
      const statusParam = url.searchParams.get("status") as MessageStatus | "pending" | null;
      const channel = url.searchParams.get("channel") || undefined;
      const afterParam = url.searchParams.get("after_seq");
      const limitParam = url.searchParams.get("limit");
      const messages = store.readInbox(sessionId, {
        status: statusParam || undefined,
        channel,
        afterSeq: afterParam && /^\d+$/.test(afterParam) ? Number(afterParam) : undefined,
        limit: limitParam && /^\d+$/.test(limitParam) ? Number(limitParam) : undefined,
      });
      sendJson(res, 200, { messages });
      return;
    }

    const msgMatch = /^\/api\/v1\/messages\/([^/]+)\/(delivered|ack)$/.exec(pathname);
    if (msgMatch && method === "POST") {
      const messageId = decodeSegment(msgMatch[1]!);
      const action = msgMatch[2]!;
      if (action === "delivered") {
        const body = parseWithSchema(markDeliveredSchema, await readJsonBody(req));
        const message = store.markMessageDelivered(
          messageId,
          body.sessionId,
          body.runtimeMessageId ?? null,
        );
        sendJson(res, 200, { message });
        return;
      }
      if (action === "ack") {
        const body = parseWithSchema(ackMessageSchema, await readJsonBody(req));
        const message = store.ackMessage(messageId, body.sessionId, body.note ?? null);
        sendJson(res, 200, { message });
        return;
      }
    }

    // ---------- TASKS ----------
    if (method === "POST" && pathname === "/api/v1/tasks") {
      const body = parseWithSchema(createTaskSchema, await readJsonBody(req));
      const task = store.createTask(body);
      sendJson(res, 201, { task });
      return;
    }

    if (method === "GET" && pathname === "/api/v1/tasks") {
      const status = (url.searchParams.get("status") || undefined) as TaskStatus | undefined;
      const assignee = url.searchParams.get("assignee") || undefined;
      const readyOnly = url.searchParams.get("ready_only") === "true";
      const includeTerminalParam = url.searchParams.get("include_terminal");
      if (includeTerminalParam !== null && !["true", "false"].includes(includeTerminalParam)) {
        throw new HubError(400, "VALIDATION_ERROR", "include_terminal must be true or false.");
      }
      const limitParam = url.searchParams.get("limit");
      const limit = limitParam === null ? undefined : Number(limitParam);
      if (limitParam !== null && (!/^\d+$/.test(limitParam) || !isTaskListLimit(Number(limitParam)))) {
        throw new HubError(400, "VALIDATION_ERROR", `limit must be an integer from 1 to ${MAX_TASK_LIST_LIMIT}.`);
      }
      const channel = url.searchParams.get("channel") || undefined;
      const forSessionId = url.searchParams.get("for_session_id") || undefined;
      sendJson(res, 200, {
        tasks: store.listTasks({
          status,
          assignee,
          readyOnly,
          includeTerminal: includeTerminalParam !== "false",
          limit,
          channel,
          forSessionId,
        }),
      });
      return;
    }

    const taskMatch = /^\/api\/v1\/tasks\/([^/]+)(?:\/([^/]+))?$/.exec(pathname);
    if (taskMatch) {
      const taskId = decodeSegment(taskMatch[1]!);
      const action = taskMatch[2];

      if (method === "GET" && !action) {
        const task = store.getTask(taskId);
        if (!task) throw new HubError(404, "TASK_NOT_FOUND", `Task "${taskId}" not found.`);
        sendJson(res, 200, { task });
        return;
      }

      if (method === "POST" && action === "claim") {
        const body = parseWithSchema(claimTaskSchema, await readJsonBody(req));
        const task = store.claimTask(taskId, body);
        sendJson(res, 200, { task });
        return;
      }

      if (method === "PATCH" && !action) {
        const body = parseWithSchema(updateTaskSchema, await readJsonBody(req));
        const task = store.updateTask(taskId, body);
        sendJson(res, 200, { task });
        return;
      }

      if (method === "POST" && action === "complete") {
        const body = parseWithSchema(completeTaskSchema, await readJsonBody(req));
        const result = store.completeTask(taskId, body);
        eventBus.publish(result.events);
        sendJson(res, 200, {
          task: result.task,
          unblockedTasks: result.unblockedTasks,
        });
        return;
      }

      if (method === "POST" && action === "release") {
        const body = parseWithSchema(releaseTaskSchema, await readJsonBody(req));
        const task = store.releaseTask(taskId, body);
        sendJson(res, 200, { task });
        return;
      }
    }

    // ---------- ADVISORY LOCKS ----------
    if (method === "GET" && pathname === "/api/v1/locks") {
      const channel = url.searchParams.get("channel") || undefined;
      const forSessionId = url.searchParams.get("for_session_id") || undefined;
      sendJson(res, 200, { locks: store.listLocks({ channel, forSessionId }) });
      return;
    }

    if (method === "POST" && pathname === "/api/v1/locks") {
      const body = parseWithSchema(acquireLockSchema, await readJsonBody(req));
      const lock = store.acquireLock(body);
      sendJson(res, 200, { lock });
      return;
    }

    if (method === "POST" && pathname === "/api/v1/locks/release") {
      const body = parseWithSchema(releaseLockSchema, await readJsonBody(req));
      const result = store.releaseLock(body);
      sendJson(res, 200, result);
      return;
    }

    throw new HubError(404, "NOT_FOUND", `Route not found: ${method} ${pathname}`);
  };

  const server = createServer((req, res) => {
    void handleRequest(req, res).catch((err: unknown) => {
      if (res.headersSent) {
        res.end();
        return;
      }
      if (err instanceof HubError) {
        sendJson(res, err.statusCode, err.toJSON());
        return;
      }
      console.error("[hub] unhandled request error:", err);
      sendJson(res, 500, {
        error: {
          code: "INTERNAL_ERROR",
          message: "Internal server error.",
        },
      });
    });
  });

  // Allow long-lived SSE connections without Node's default request timeout cutting them prematurely.
  server.requestTimeout = 0;
  server.headersTimeout = 30_000;
  server.keepAliveTimeout = 65_000;

  return {
    server,
    store,
    auth,
    eventBus,
    config,
    start() {
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(config.port, config.host, () => {
          server.removeListener("error", reject);
          const addr = server.address() as AddressInfo;
          const host = addr.address === "::" ? "127.0.0.1" : addr.address;
          resolve({
            host: addr.address,
            port: addr.port,
            url: `http://${host}:${addr.port}`,
          });
        });
      });
    },
    async stop() {
      clearInterval(reaper);
      eventBus.closeAll();
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
      });
      store.close();
    },
  };
}
