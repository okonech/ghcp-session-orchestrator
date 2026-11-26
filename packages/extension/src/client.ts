import type {
  AuthTokenResponse,
  HubPushEvent,
  LockRecord,
  MessageDeliveryMode,
  MessageRecord,
  MessageStatus,
  PeerRecord,
  PeerStatus,
  TaskRecord,
  TaskStatus,
} from "@ghcp-mesh/shared";

export interface MeshTokenState {
  accessToken: string;
  expiresAt?: string;
  refreshToken?: string;
  onTokensRefreshed?: (tokens: AuthTokenResponse) => void;
}

export class MeshClientError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "MeshClientError";
    this.status = status;
    this.code = code;
  }
}

export class MeshHubClient {
  readonly hubUrl: string;
  private accessToken: string;
  private accessTokenExpiresAtMs: number | null;
  private refreshToken: string | null;
  private onTokensRefreshed?: (tokens: AuthTokenResponse) => void;
  private refreshInFlight: Promise<string> | null = null;
  private readonly fetchFn: typeof fetch;

  constructor(
    hubUrl: string,
    tokens: MeshTokenState,
    fetchFn: typeof fetch = globalThis.fetch,
  ) {
    this.hubUrl = hubUrl.replace(/\/+$/, "");
    this.accessToken = tokens.accessToken;
    this.accessTokenExpiresAtMs = tokens.expiresAt ? Date.parse(tokens.expiresAt) : null;
    this.refreshToken = tokens.refreshToken || null;
    this.onTokensRefreshed = tokens.onTokensRefreshed;
    this.fetchFn = fetchFn;
  }

  async ensureValidAccessToken(forceRefresh = false): Promise<string> {
    const needsRefresh =
      forceRefresh ||
      (this.accessTokenExpiresAtMs !== null &&
        Number.isFinite(this.accessTokenExpiresAtMs) &&
        this.accessTokenExpiresAtMs - Date.now() < 120_000);

    if (!needsRefresh || !this.refreshToken) {
      return this.accessToken;
    }

    if (!this.refreshInFlight) {
      this.refreshInFlight = this.performRefresh().finally(() => {
        this.refreshInFlight = null;
      });
    }
    return this.refreshInFlight;
  }

  private async performRefresh(): Promise<string> {
    if (!this.refreshToken) return this.accessToken;
    const res = await this.fetchFn(`${this.hubUrl}/auth/token/refresh`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refreshToken: this.refreshToken }),
    });
    if (!res.ok) {
      const errBody = await res.json().catch(() => ({})) as {
        error?: { code?: string; message?: string };
      };
      throw new MeshClientError(
        res.status,
        errBody.error?.code || "TOKEN_REFRESH_FAILED",
        errBody.error?.message || `Failed to refresh Hub token (HTTP ${res.status}).`,
      );
    }
    const tokens = (await res.json()) as AuthTokenResponse;
    this.accessToken = tokens.accessToken;
    this.accessTokenExpiresAtMs = Date.parse(tokens.expiresAt);
    this.refreshToken = tokens.refreshToken;
    this.onTokensRefreshed?.(tokens);
    return this.accessToken;
  }

  async request<T>(
    method: string,
    pathname: string,
    body?: unknown,
    retryAuth = true,
  ): Promise<T> {
    const token = await this.ensureValidAccessToken(false);
    const res = await this.fetchFn(`${this.hubUrl}${pathname}`, {
      method,
      headers: {
        Authorization: `Bearer ${token}`,
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });

    if (res.status === 401 && retryAuth && this.refreshToken) {
      await this.ensureValidAccessToken(true);
      return this.request<T>(method, pathname, body, false);
    }

    if (!res.ok) {
      const errBody = (await res.json().catch(() => ({}))) as {
        error?: { code?: string; message?: string };
      };
      throw new MeshClientError(
        res.status,
        errBody.error?.code || "HUB_ERROR",
        errBody.error?.message || `Hub request ${method} ${pathname} failed (HTTP ${res.status}).`,
      );
    }

    return (await res.json()) as T;
  }

  // ---------- SESSIONS / PEERS / CHANNELS ----------

  registerPeer(input: {
    sessionId: string;
    name?: string;
    host: string;
    repo?: string | null;
    branch?: string | null;
    cwd?: string | null;
    role?: string | null;
    channel?: string;
    channels?: string[];
    transport?: "extension-sse" | "mcp-only" | "sdk-worker";
    canPushWakeup?: boolean;
  }): Promise<{ peer: PeerRecord; latestSeq: number }> {
    return this.request("POST", "/api/v1/sessions/register", input);
  }

  joinChannel(
    sessionId: string,
    channel: string,
    setPrimary = false,
  ): Promise<{ peer: PeerRecord }> {
    return this.request(
      "POST",
      `/api/v1/sessions/${encodeURIComponent(sessionId)}/channels/join`,
      { channel, setPrimary },
    );
  }

  leaveChannel(sessionId: string, channel: string): Promise<{ peer: PeerRecord }> {
    return this.request(
      "POST",
      `/api/v1/sessions/${encodeURIComponent(sessionId)}/channels/leave`,
      { channel },
    );
  }

  listChannels(): Promise<{
    channels: {
      channel: string;
      peersOnline: number;
      peersTotal: number;
      tasksOpen: number;
      locksActive: number;
    }[];
  }> {
    return this.request("GET", "/api/v1/channels");
  }

  listPeers(opts?: {
    includeOffline?: boolean;
    repo?: string;
    role?: string;
    channel?: string;
    forSessionId?: string;
  }): Promise<{ peers: PeerRecord[] }> {
    const params = new URLSearchParams();
    if (opts?.includeOffline !== undefined) {
      params.set("include_offline", String(opts.includeOffline));
    }
    if (opts?.repo) params.set("repo", opts.repo);
    if (opts?.role) params.set("role", opts.role);
    if (opts?.channel) params.set("channel", opts.channel);
    if (opts?.forSessionId) params.set("for_session_id", opts.forSessionId);
    const qs = params.toString();
    return this.request("GET", `/api/v1/sessions${qs ? `?${qs}` : ""}`);
  }

  updatePeer(
    sessionId: string,
    patch: {
      name?: string;
      repo?: string | null;
      branch?: string | null;
      cwd?: string | null;
      role?: string | null;
      primaryChannel?: string;
      status?: PeerStatus;
      currentTaskId?: string | null;
    },
  ): Promise<{ peer: PeerRecord }> {
    return this.request("PATCH", `/api/v1/sessions/${encodeURIComponent(sessionId)}`, patch);
  }

  heartbeat(
    sessionId: string,
    payload: {
      status?: PeerStatus;
      branch?: string | null;
      currentTaskId?: string | null;
      renewLeases?: boolean;
    } = {},
  ): Promise<{ peer: PeerRecord; renewedTasks: number; renewedLocks: number }> {
    return this.request(
      "POST",
      `/api/v1/sessions/${encodeURIComponent(sessionId)}/heartbeat`,
      payload,
    );
  }

  markOffline(sessionId: string): Promise<{ peer: PeerRecord }> {
    return this.request("POST", `/api/v1/sessions/${encodeURIComponent(sessionId)}/offline`, {});
  }

  watchPeer(
    watcherSessionId: string,
    input: { target: string; channel?: string; oneShot?: boolean; notifyOnOffline?: boolean },
  ): Promise<{ subscription: { id: string; channel: string }; targetPeer: PeerRecord }> {
    return this.request(
      "POST",
      `/api/v1/sessions/${encodeURIComponent(watcherSessionId)}/watch`,
      { ...input, watcherSessionId },
    );
  }

  // ---------- MESSAGES ----------

  sendMessage(input: {
    fromSessionId: string;
    to: string;
    channel?: string;
    body: string;
    mode?: MessageDeliveryMode;
    replyRequested?: boolean;
    threadId?: string;
    hopCount?: number;
    idempotencyKey?: string;
  }): Promise<{
    message: MessageRecord;
    deduplicated: boolean;
    recipientOnline: boolean;
    pushedLive: boolean;
  }> {
    return this.request("POST", "/api/v1/messages", input);
  }

  broadcast(input: {
    fromSessionId: string;
    channel?: string;
    body: string;
    mode?: MessageDeliveryMode;
    replyRequested?: boolean;
    repo?: string;
    role?: string;
    includeOffline?: boolean;
  }): Promise<{ sentCount: number; messages: MessageRecord[] }> {
    return this.request("POST", "/api/v1/messages/broadcast", input);
  }

  readInbox(
    sessionId: string,
    opts?: {
      status?: MessageStatus | "pending";
      channel?: string;
      afterSeq?: number;
      limit?: number;
    },
  ): Promise<{ messages: MessageRecord[] }> {
    const params = new URLSearchParams({ session_id: sessionId });
    if (opts?.status) params.set("status", opts.status);
    if (opts?.channel) params.set("channel", opts.channel);
    if (opts?.afterSeq !== undefined) params.set("after_seq", String(opts.afterSeq));
    if (opts?.limit !== undefined) params.set("limit", String(opts.limit));
    return this.request("GET", `/api/v1/messages/inbox?${params.toString()}`);
  }

  markDelivered(
    messageId: string,
    sessionId: string,
    runtimeMessageId?: string | null,
  ): Promise<{ message: MessageRecord }> {
    return this.request("POST", `/api/v1/messages/${encodeURIComponent(messageId)}/delivered`, {
      sessionId,
      runtimeMessageId: runtimeMessageId ?? null,
    });
  }

  ackMessage(
    messageId: string,
    sessionId: string,
    note?: string | null,
  ): Promise<{ message: MessageRecord }> {
    return this.request("POST", `/api/v1/messages/${encodeURIComponent(messageId)}/ack`, {
      sessionId,
      note: note ?? null,
    });
  }

  // ---------- TASKS ----------

  createTask(input: {
    title: string;
    description?: string;
    channel?: string;
    priority?: number;
    dependsOn?: string[];
    labels?: string[];
    branch?: string | null;
    createdBySessionId?: string;
  }): Promise<{ task: TaskRecord }> {
    return this.request("POST", "/api/v1/tasks", input);
  }

  listTasks(opts?: {
    status?: TaskStatus;
    assignee?: string;
    readyOnly?: boolean;
    channel?: string;
    forSessionId?: string;
  }): Promise<{ tasks: TaskRecord[] }> {
    const params = new URLSearchParams();
    if (opts?.status) params.set("status", opts.status);
    if (opts?.assignee) params.set("assignee", opts.assignee);
    if (opts?.readyOnly) params.set("ready_only", "true");
    if (opts?.channel) params.set("channel", opts.channel);
    if (opts?.forSessionId) params.set("for_session_id", opts.forSessionId);
    const qs = params.toString();
    return this.request("GET", `/api/v1/tasks${qs ? `?${qs}` : ""}`);
  }

  claimTask(
    taskId: string,
    input: { sessionId: string; leaseSeconds?: number; branch?: string },
  ): Promise<{ task: TaskRecord }> {
    return this.request("POST", `/api/v1/tasks/${encodeURIComponent(taskId)}/claim`, input);
  }

  updateTask(
    taskId: string,
    input: {
      sessionId: string;
      status?: "claimed" | "in_progress" | "blocked";
      progressNote?: string;
      branch?: string;
      leaseSeconds?: number;
    },
  ): Promise<{ task: TaskRecord }> {
    return this.request("PATCH", `/api/v1/tasks/${encodeURIComponent(taskId)}`, input);
  }

  completeTask(
    taskId: string,
    input: {
      sessionId: string;
      status?: "completed" | "failed" | "cancelled";
      summary?: string;
      commitSha?: string | null;
      prUrl?: string | null;
      notifyPeers?: boolean;
    },
  ): Promise<{ task: TaskRecord; unblockedTasks: TaskRecord[] }> {
    return this.request("POST", `/api/v1/tasks/${encodeURIComponent(taskId)}/complete`, input);
  }

  releaseTask(
    taskId: string,
    input: { sessionId: string; reason?: string; force?: boolean },
  ): Promise<{ task: TaskRecord }> {
    return this.request("POST", `/api/v1/tasks/${encodeURIComponent(taskId)}/release`, input);
  }

  // ---------- LOCKS ----------

  acquireLock(input: {
    sessionId: string;
    channel?: string;
    resource: string;
    reason?: string | null;
    leaseSeconds?: number;
  }): Promise<{ lock: LockRecord }> {
    return this.request("POST", "/api/v1/locks", input);
  }

  releaseLock(input: {
    sessionId: string;
    channel?: string;
    resource: string;
    force?: boolean;
  }): Promise<{ released: boolean }> {
    return this.request("POST", "/api/v1/locks/release", input);
  }

  listLocks(opts?: { channel?: string; forSessionId?: string }): Promise<{ locks: LockRecord[] }> {
    const params = new URLSearchParams();
    if (opts?.channel) params.set("channel", opts.channel);
    if (opts?.forSessionId) params.set("for_session_id", opts.forSessionId);
    const qs = params.toString();
    return this.request("GET", `/api/v1/locks${qs ? `?${qs}` : ""}`);
  }

  getStatus(channel?: string): Promise<{
    channel: string | null;
    channels: {
      channel: string;
      peersOnline: number;
      peersTotal: number;
      tasksOpen: number;
      locksActive: number;
    }[];
    stats: Record<string, number>;
    connectedStreams: number;
    peers: PeerRecord[];
    tasks: TaskRecord[];
    locks: LockRecord[];
    recentMessages: MessageRecord[];
  }> {
    const qs = channel ? `?channel=${encodeURIComponent(channel)}` : "";
    return this.request("GET", `/api/v1/status${qs}`);
  }

  /**
   * Opens a raw authenticated SSE response stream for MeshSseStream.
   */
  async openEventStream(
    sessionId: string,
    afterSeq: number,
    signal: AbortSignal,
  ): Promise<Response> {
    const token = await this.ensureValidAccessToken(false);
    const url = `${this.hubUrl}/api/v1/events?session_id=${encodeURIComponent(sessionId)}&after_seq=${afterSeq}`;
    let res = await this.fetchFn(url, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: "text/event-stream",
        "Last-Event-ID": String(afterSeq),
      },
      signal,
    });
    if (res.status === 401 && this.refreshToken) {
      const fresh = await this.ensureValidAccessToken(true);
      res = await this.fetchFn(url, {
        method: "GET",
        headers: {
          Authorization: `Bearer ${fresh}`,
          Accept: "text/event-stream",
          "Last-Event-ID": String(afterSeq),
        },
        signal,
      });
    }
    return res;
  }
}

export interface MeshSseStreamOptions {
  client: MeshHubClient;
  sessionId: string;
  initialAfterSeq?: number;
  onEvent: (event: HubPushEvent) => Promise<void> | void;
  onPeerMissing?: () => Promise<void>;
  onConnected?: (connection: { reconnected: boolean; planned: boolean }) => Promise<void> | void;
  onError?: (err: Error) => void;
}

export class MeshSseStream {
  private readonly opts: MeshSseStreamOptions;
  private lastSeq: number;
  private running = false;
  private connected = false;
  private abortController: AbortController | null = null;
  private loopPromise: Promise<void> | null = null;

  constructor(opts: MeshSseStreamOptions) {
    this.opts = opts;
    this.lastSeq = opts.initialAfterSeq ?? 0;
  }

  get isConnected(): boolean {
    return this.connected;
  }

  get currentSeq(): number {
    return this.lastSeq;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loopPromise = this.runLoop();
  }

  reconnectNow(): void {
    this.abortController?.abort();
  }

  async stop(): Promise<void> {
    this.running = false;
    this.abortController?.abort();
    if (this.loopPromise) {
      await this.loopPromise.catch(() => {});
      this.loopPromise = null;
    }
  }

  private async runLoop(): Promise<void> {
    let backoffMs = 500;
    let hasConnected = false;
    let previousPlanned = false;

    while (this.running) {
      const controller = new AbortController();
      this.abortController = controller;
      let plannedReconnect = false;
      let response: Response | undefined;

      try {
        const res = await this.opts.client.openEventStream(
          this.opts.sessionId,
          this.lastSeq,
          controller.signal,
        );
        response = res;

        if (res.status === 404 && this.opts.onPeerMissing) {
          await this.opts.onPeerMissing();
          continue;
        }

        if (!res.ok || !res.body) {
          throw new Error(`SSE stream returned HTTP ${res.status}`);
        }

        this.connected = true;
        backoffMs = 500;
        await this.opts.onConnected?.({ reconnected: hasConnected, planned: previousPlanned });
        hasConnected = true;

        plannedReconnect = await this.consumeBody(res.body, controller.signal);
      } catch (err) {
        if (!this.running) break;
        if (!(err instanceof Error && err.name === "AbortError")) {
          this.opts.onError?.(err instanceof Error ? err : new Error(String(err)));
        }
      } finally {
        this.connected = false;
        this.abortController = null;
        if (response?.body && !response.body.locked) {
          await response.body.cancel().catch(() => {});
        }
      }

      if (!this.running) break;
      previousPlanned = plannedReconnect;

      if (plannedReconnect) {
        // Immediate clean rollover (e.g., Azure Container Apps 210s stream rotation).
        await sleep(50);
        continue;
      }

      const jitter = Math.floor(Math.random() * 250);
      await sleep(backoffMs + jitter);
      backoffMs = Math.min(backoffMs * 2, 15_000);
    }
  }

  private async consumeBody(
    body: ReadableStream<Uint8Array>,
    signal: AbortSignal,
  ): Promise<boolean> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let plannedReconnect = false;

    try {
      while (this.running && !signal.aborted) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let boundary = findFrameBoundary(buffer);
        while (boundary !== null && this.running && !signal.aborted) {
          const rawFrame = buffer.slice(0, boundary.index);
          buffer = buffer.slice(boundary.index + boundary.len);
          const ev = parseSseFrame(rawFrame);
          if (ev) {
            if (ev.type === "reconnect") {
              if (ev.afterSeq > this.lastSeq) this.lastSeq = ev.afterSeq;
              plannedReconnect = true;
            } else {
              if (ev.seq > this.lastSeq) {
                await this.opts.onEvent(ev);
                this.lastSeq = ev.seq;
              }
            }
          }
          boundary = findFrameBoundary(buffer);
        }
      }
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }

    return plannedReconnect;
  }
}

function findFrameBoundary(buf: string): { index: number; len: number } | null {
  const lf = buf.indexOf("\n\n");
  const crlf = buf.indexOf("\r\n\r\n");
  if (lf === -1 && crlf === -1) return null;
  if (lf !== -1 && (crlf === -1 || lf < crlf)) return { index: lf, len: 2 };
  return { index: crlf, len: 4 };
}

export function parseSseFrame(frame: string): HubPushEvent | null {
  const lines = frame.split(/\r?\n/);
  const dataLines: string[] = [];
  for (const line of lines) {
    if (!line || line.startsWith(":")) continue;
    if (line.startsWith("data:")) {
      dataLines.push(line.slice(5).trimStart());
    }
  }
  if (dataLines.length === 0) return null;
  try {
    return JSON.parse(dataLines.join("\n")) as HubPushEvent;
  } catch {
    return null;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    t.unref();
  });
}
