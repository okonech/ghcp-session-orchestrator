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

export interface MeshTokenSnapshot {
  accessToken: string;
  expiresAt?: string;
  refreshToken?: string;
}

export interface MeshTokenProvider {
  load: () => MeshTokenSnapshot | null;
  save: (tokens: AuthTokenResponse) => void;
  withRefreshLock: <T>(fn: () => Promise<T>) => Promise<T>;
}

export interface MeshTokenState {
  accessToken: string;
  expiresAt?: string;
  refreshToken?: string;
  onTokensRefreshed?: (tokens: AuthTokenResponse) => void;
  tokenProvider?: MeshTokenProvider;
  refreshWindowMs?: number;
}

function parseExpiresAt(expiresAt?: string): number | null {
  if (!expiresAt) return null;
  const ms = Date.parse(expiresAt);
  return Number.isFinite(ms) ? ms : null;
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
  private readonly tokenProvider?: MeshTokenProvider;
  private readonly refreshWindowMs: number;
  private refreshInFlight: Promise<string> | null = null;
  private closing = false;
  private readonly fetchFn: typeof fetch;

  constructor(
    hubUrl: string,
    tokens: MeshTokenState,
    fetchFn: typeof fetch = globalThis.fetch,
  ) {
    this.hubUrl = hubUrl.replace(/\/+$/, "");
    this.accessToken = tokens.accessToken;
    this.accessTokenExpiresAtMs = parseExpiresAt(tokens.expiresAt);
    this.refreshToken = tokens.refreshToken || null;
    this.onTokensRefreshed = tokens.onTokensRefreshed;
    this.tokenProvider = tokens.tokenProvider;
    this.refreshWindowMs = tokens.refreshWindowMs ?? 120_000;
    this.fetchFn = fetchFn;
  }

  private isFresh(
    accessToken: string,
    expiresAtMs: number | null,
    rejectedAccessToken?: string,
    requireFiniteExpiry = false,
  ): boolean {
    if (!accessToken) return false;
    if (rejectedAccessToken && accessToken === rejectedAccessToken) return false;
    if (expiresAtMs === null) return !requireFiniteExpiry;
    return expiresAtMs - Date.now() >= this.refreshWindowMs;
  }

  private adoptSnapshot(snapshot: MeshTokenSnapshot, expiresAtMs: number | null): void {
    this.accessToken = snapshot.accessToken;
    this.accessTokenExpiresAtMs = expiresAtMs;
    this.refreshToken = snapshot.refreshToken || null;
  }

  async ensureValidAccessToken(
    forceRefresh = false,
    rejectedAccessToken?: string,
  ): Promise<string> {
    this.assertOpen();
    const effectiveRejected =
      rejectedAccessToken ?? (forceRefresh && this.accessToken ? this.accessToken : undefined);
    if (
      !forceRefresh &&
      this.isFresh(this.accessToken, this.accessTokenExpiresAtMs, effectiveRejected)
    ) {
      return this.accessToken;
    }

    if (!this.refreshToken && !this.tokenProvider) {
      return this.accessToken;
    }

    while (this.refreshInFlight) {
      const token = await this.refreshInFlight;
      this.assertOpen();
      if (!effectiveRejected || token !== effectiveRejected) {
        return token;
      }
    }

    const promise = this.performRefresh(effectiveRejected).finally(() => {
      if (this.refreshInFlight === promise) {
        this.refreshInFlight = null;
      }
    });
    this.refreshInFlight = promise;
    return promise;
  }

  private async executeRefreshRequest(refreshToken: string): Promise<string> {
    const res = await this.fetchFn(`${this.hubUrl}/auth/token/refresh`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refreshToken }),
    });
    if (!res.ok) {
      const errBody = (await res.json().catch(() => ({}))) as {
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
    this.accessTokenExpiresAtMs = parseExpiresAt(tokens.expiresAt);
    this.refreshToken = tokens.refreshToken;
    this.tokenProvider?.save(tokens);
    this.onTokensRefreshed?.(tokens);
    return this.accessToken;
  }

  private async performRefresh(rejectedAccessToken?: string): Promise<string> {
    const run = async (): Promise<string> => {
      this.assertOpen();
      if (this.tokenProvider) {
        const disk = this.tokenProvider.load();
        if (!disk) {
          // Stored credentials were removed (logout) or switched to a different Hub; never refresh or overwrite disk.
          this.refreshToken = null;
          throw new MeshClientError(
            401,
            "CREDENTIALS_UNAVAILABLE",
            "Stored Hub credentials were removed or belong to another Hub. Run `ghcp-mesh login` to reconnect.",
          );
        }
        const diskExp = parseExpiresAt(disk.expiresAt);
        if (
          this.isFresh(
            disk.accessToken,
            diskExp,
            rejectedAccessToken,
            Boolean(disk.refreshToken),
          )
        ) {
          this.adoptSnapshot(disk, diskExp);
          return this.accessToken;
        }
        if (disk.refreshToken && disk.refreshToken !== this.refreshToken) {
          this.adoptSnapshot(disk, diskExp);
        } else if (!disk.refreshToken) {
          this.adoptSnapshot(disk, diskExp);
        }
      }

      if (!this.refreshToken) {
        return this.accessToken;
      }

      const attemptedRefreshToken = this.refreshToken;
      try {
        return await this.executeRefreshRequest(attemptedRefreshToken);
      } catch (err) {
        if (
          this.tokenProvider &&
          err instanceof MeshClientError &&
          err.status === 401 &&
          err.code === "INVALID_REFRESH_TOKEN" &&
          !this.closing
        ) {
          const diskAfter = this.tokenProvider.load();
          if (diskAfter) {
            const diskExp = parseExpiresAt(diskAfter.expiresAt);
            if (
              this.isFresh(
                diskAfter.accessToken,
                diskExp,
                rejectedAccessToken,
                Boolean(diskAfter.refreshToken),
              )
            ) {
              this.adoptSnapshot(diskAfter, diskExp);
              return this.accessToken;
            }
            if (diskAfter.refreshToken && diskAfter.refreshToken !== attemptedRefreshToken) {
              this.adoptSnapshot(diskAfter, diskExp);
              return await this.executeRefreshRequest(diskAfter.refreshToken);
            }
          }
        }
        throw err;
      }
    };

    return this.tokenProvider ? this.tokenProvider.withRefreshLock(run) : run();
  }

  private assertOpen(): void {
    if (this.closing) throw new Error("Mesh Hub client is shutting down.");
  }

  beginShutdown(): Promise<string> | null {
    this.closing = true;
    return this.refreshInFlight;
  }

  async request<T>(
    method: string,
    pathname: string,
    body?: unknown,
    retryAuth = true,
    signal?: AbortSignal,
  ): Promise<T> {
    signal?.throwIfAborted();
    const token = await this.ensureValidAccessToken(false);
    this.assertOpen();
    const res = await this.sendRequest(method, pathname, token, body, signal);

    if (res.status === 401 && retryAuth && (this.refreshToken || this.tokenProvider)) {
      signal?.throwIfAborted();
      await this.ensureValidAccessToken(true, token);
      return this.request<T>(method, pathname, body, false, signal);
    }

    return this.readResponse<T>(res, method, pathname);
  }

  private sendRequest(method: string, pathname: string, token: string, body?: unknown, signal?: AbortSignal): Promise<Response> {
    return this.fetchFn(`${this.hubUrl}${pathname}`, {
      method,
      headers: {
        Authorization: `Bearer ${token}`,
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal,
    });
  }

  private async readResponse<T>(res: Response, method: string, pathname: string): Promise<T> {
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
  }, signal?: AbortSignal): Promise<{ peer: PeerRecord; latestSeq: number }> {
    return this.request("POST", "/api/v1/sessions/register", input, true, signal);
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
    signal?: AbortSignal,
  ): Promise<{ peer: PeerRecord }> {
    return this.request("PATCH", `/api/v1/sessions/${encodeURIComponent(sessionId)}`, patch, true, signal);
  }

  heartbeat(
    sessionId: string,
    payload: {
      status?: PeerStatus;
      branch?: string | null;
      currentTaskId?: string | null;
      renewLeases?: boolean;
    } = {},
    signal?: AbortSignal,
  ): Promise<{ peer: PeerRecord; renewedTasks: number; renewedLocks: number }> {
    return this.request(
      "POST",
      `/api/v1/sessions/${encodeURIComponent(sessionId)}/heartbeat`,
      payload,
      true,
      signal,
    );
  }

  markOffline(sessionId: string): Promise<{ peer: PeerRecord }> {
    return this.request("POST", `/api/v1/sessions/${encodeURIComponent(sessionId)}/offline`, {});
  }

  async markOfflineOnShutdown(sessionId: string, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    const token = this.tokenProvider ? this.tokenProvider.load()?.accessToken : this.accessToken;
    if (!token) {
      throw new MeshClientError(401, "CREDENTIALS_UNAVAILABLE", "No stored Hub credentials for the offline request.");
    }
    const pathname = `/api/v1/sessions/${encodeURIComponent(sessionId)}/offline`;
    const res = await this.sendRequest("POST", pathname, token, undefined, signal);
    await this.readResponse(res, "POST", pathname);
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
    includeTerminal?: boolean;
    limit?: number;
    channel?: string;
    forSessionId?: string;
  }): Promise<{ tasks: TaskRecord[] }> {
    const params = new URLSearchParams();
    if (opts?.status) params.set("status", opts.status);
    if (opts?.assignee) params.set("assignee", opts.assignee);
    if (opts?.readyOnly) params.set("ready_only", "true");
    if (opts?.includeTerminal !== undefined) params.set("include_terminal", String(opts.includeTerminal));
    if (opts?.limit !== undefined) params.set("limit", String(opts.limit));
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
    if (res.status === 401 && (this.refreshToken || this.tokenProvider)) {
      const fresh = await this.ensureValidAccessToken(true, token);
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
