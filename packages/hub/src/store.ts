import { createHash, randomBytes, randomUUID } from "node:crypto";
import { copyFileSync, existsSync, mkdirSync, renameSync, rmSync, statSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  DEFAULT_CHANNEL,
  DEFAULT_LOCK_LEASE_SECONDS,
  DEFAULT_MESSAGE_TTL_SECONDS,
  DEFAULT_TASK_LEASE_SECONDS,
  deriveDefaultChannel,
  normalizeChannelName,
  normalizePeerName,
  TERMINAL_TASK_STATUSES,
  type HubPushEvent,
  type IdleSubscriptionRecord,
  type LockRecord,
  type MessageDeliveryMode,
  type MessageRecord,
  type MessageStatus,
  type PeerRecord,
  type PeerStatus,
  type PeerTransport,
  type TaskRecord,
  type TaskStatus,
} from "@ghcp-mesh/shared";
import { HubError } from "./errors.js";

export interface HubStoreOptions {
  dbPath: string;
  backupPath?: string | null;
  backupDebounceMs?: number;
  sqliteJournalMode?: "WAL" | "DELETE";
  maxHopCount: number;
  pairRateLimitPerMinute: number;
  offlineGraceMs: number;
}

export interface StoredRefreshToken {
  tokenHash: string;
  deviceId: string;
  deviceName: string;
  githubUserId: number;
  githubLogin: string;
  scopes: string[];
  expiresAt: string;
  revokedAt: string | null;
  createdAt: string;
  lastUsedAt: string | null;
}

export interface SendMessageInput {
  fromSessionId: string;
  to: string;
  channel?: string;
  body: string;
  mode: MessageDeliveryMode;
  replyRequested: boolean;
  threadId?: string;
  hopCount?: number;
  idempotencyKey?: string;
  ttlSeconds?: number;
}

export interface ChannelSummary {
  channel: string;
  peersOnline: number;
  peersTotal: number;
  tasksOpen: number;
  locksActive: number;
}

export interface SendMessageResult {
  message: MessageRecord;
  event: HubPushEvent | null;
  deduplicated: boolean;
  recipientOnline: boolean;
}

export interface ReapResult {
  offlinedPeers: PeerRecord[];
  releasedTasks: string[];
  expiredLocks: string[];
  expiredMessages: number;
  events: HubPushEvent[];
}

function nowIso(nowMs = Date.now()): string {
  return new Date(nowMs).toISOString();
}

function addMsIso(ms: number, nowMs = Date.now()): string {
  return new Date(nowMs + ms).toISOString();
}

function shortId(prefix: string): string {
  return `${prefix}_${randomBytes(6).toString("hex")}`;
}

function hashToken(raw: string): string {
  return createHash("sha256").update(raw).digest("hex");
}

function mapPeerRow(row: Record<string, unknown>, channels: string[]): PeerRecord {
  const primaryChannel =
    row.primary_channel === null || row.primary_channel === undefined
      ? DEFAULT_CHANNEL
      : String(row.primary_channel);
  const mergedChannels = channels.includes(primaryChannel)
    ? channels
    : [primaryChannel, ...channels];
  return {
    sessionId: String(row.session_id),
    name: String(row.name),
    host: String(row.host),
    cwd: row.cwd === null ? null : String(row.cwd),
    repo: row.repo === null ? null : String(row.repo),
    branch: row.branch === null ? null : String(row.branch),
    role: row.role === null ? null : String(row.role),
    primaryChannel,
    channels: mergedChannels,
    status: String(row.status) as PeerStatus,
    transport: String(row.transport) as PeerTransport,
    canPushWakeup: Boolean(row.can_push_wakeup),
    lastSummary: row.last_summary === null ? null : String(row.last_summary),
    lastHeartbeatAt: String(row.last_heartbeat_at),
    registeredAt: String(row.registered_at),
    updatedAt: String(row.updated_at),
  };
}

function mapMessageRow(row: Record<string, unknown>): MessageRecord {
  return {
    seq: Number(row.seq),
    id: String(row.id),
    channel:
      row.channel === null || row.channel === undefined ? DEFAULT_CHANNEL : String(row.channel),
    fromSessionId: String(row.from_session_id),
    fromName: String(row.from_name),
    fromHost: row.from_host === null ? null : String(row.from_host),
    fromBranch: row.from_branch === null ? null : String(row.from_branch),
    toSessionId: String(row.to_session_id),
    toName: String(row.to_name),
    body: String(row.body),
    mode: String(row.mode) as MessageDeliveryMode,
    replyRequested: Boolean(row.reply_requested),
    threadId: String(row.thread_id),
    hopCount: Number(row.hop_count),
    idempotencyKey: row.idempotency_key === null ? null : String(row.idempotency_key),
    status: String(row.status) as MessageStatus,
    runtimeMessageId: row.runtime_message_id === null ? null : String(row.runtime_message_id),
    ackNote: row.ack_note === null ? null : String(row.ack_note),
    createdAt: String(row.created_at),
    deliveredAt: row.delivered_at === null ? null : String(row.delivered_at),
    ackedAt: row.acked_at === null ? null : String(row.acked_at),
    expiresAt: row.expires_at === null ? null : String(row.expires_at),
  };
}

function mapLockRow(row: Record<string, unknown>): LockRecord {
  return {
    channel:
      row.channel === null || row.channel === undefined ? DEFAULT_CHANNEL : String(row.channel),
    resource: String(row.resource),
    ownerSessionId: String(row.owner_session_id),
    ownerName: String(row.owner_name),
    reason: row.reason === null ? null : String(row.reason),
    leaseExpiresAt: String(row.lease_expires_at),
    acquiredAt: String(row.acquired_at),
    updatedAt: String(row.updated_at),
  };
}

export class HubStore {
  private readonly db: DatabaseSync;
  private readonly options: HubStoreOptions;
  private backupTimer: ReturnType<typeof setTimeout> | null = null;
  private backupInFlight = false;
  private backupDirty = false;
  private closed = false;

  constructor(options: HubStoreOptions) {
    this.options = options;

    if (options.dbPath !== ":memory:") {
      mkdirSync(dirname(options.dbPath), { recursive: true });
      if (options.backupPath && existsSync(options.backupPath)) {
        const shouldRestore =
          !existsSync(options.dbPath) ||
          statSync(options.backupPath).mtimeMs > statSync(options.dbPath).mtimeMs;
        if (shouldRestore) {
          copyFileSync(options.backupPath, options.dbPath);
        }
      }
    }

    this.db = new DatabaseSync(options.dbPath);
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
    if (options.dbPath !== ":memory:") {
      const mode = options.sqliteJournalMode === "DELETE" ? "DELETE" : "WAL";
      this.db.exec(`PRAGMA journal_mode = ${mode};`);
      this.db.exec("PRAGMA synchronous = NORMAL;");
    }

    this.initSchema();
  }

  private hasColumn(table: string, column: string): boolean {
    const rows = this.db.prepare(`PRAGMA table_info(${table})`).all() as { name: string }[];
    return rows.some((r) => r.name === column);
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS peers (
        session_id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE COLLATE NOCASE,
        host TEXT NOT NULL,
        cwd TEXT,
        repo TEXT,
        branch TEXT,
        role TEXT,
        primary_channel TEXT NOT NULL DEFAULT 'default',
        status TEXT NOT NULL DEFAULT 'idle',
        transport TEXT NOT NULL DEFAULT 'extension-sse',
        can_push_wakeup INTEGER NOT NULL DEFAULT 1,
        last_summary TEXT,
        last_heartbeat_at TEXT NOT NULL,
        registered_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS peer_channels (
        session_id TEXT NOT NULL,
        channel TEXT NOT NULL,
        joined_at TEXT NOT NULL,
        PRIMARY KEY (session_id, channel),
        FOREIGN KEY (session_id) REFERENCES peers(session_id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_peer_channels_channel ON peer_channels(channel);

      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        target_session_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_events_target_seq ON events(target_session_id, seq);
      CREATE INDEX IF NOT EXISTS idx_events_created_at ON events(created_at);

      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        seq INTEGER NOT NULL UNIQUE,
        channel TEXT NOT NULL DEFAULT 'default',
        from_session_id TEXT NOT NULL,
        from_name TEXT NOT NULL,
        from_host TEXT,
        from_branch TEXT,
        to_session_id TEXT NOT NULL,
        to_name TEXT NOT NULL,
        body TEXT NOT NULL,
        mode TEXT NOT NULL DEFAULT 'enqueue',
        reply_requested INTEGER NOT NULL DEFAULT 1,
        thread_id TEXT NOT NULL,
        hop_count INTEGER NOT NULL DEFAULT 0,
        idempotency_key TEXT,
        status TEXT NOT NULL DEFAULT 'queued',
        runtime_message_id TEXT,
        ack_note TEXT,
        created_at TEXT NOT NULL,
        delivered_at TEXT,
        acked_at TEXT,
        expires_at TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_messages_to_status_seq ON messages(to_session_id, status, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_pair_time ON messages(from_session_id, to_session_id, created_at);
      CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_idempotency
        ON messages(from_session_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL;

      CREATE TABLE IF NOT EXISTS idle_subscriptions (
        id TEXT PRIMARY KEY,
        channel TEXT NOT NULL DEFAULT 'default',
        watcher_session_id TEXT NOT NULL,
        target_session_id TEXT NOT NULL,
        one_shot INTEGER NOT NULL DEFAULT 1,
        notify_on_offline INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL,
        UNIQUE(watcher_session_id, target_session_id)
      );
      CREATE INDEX IF NOT EXISTS idx_idle_subs_target ON idle_subscriptions(target_session_id);

      CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        channel TEXT NOT NULL DEFAULT 'default',
        title TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'open',
        priority INTEGER NOT NULL DEFAULT 50,
        labels_json TEXT NOT NULL DEFAULT '[]',
        branch TEXT,
        owner_session_id TEXT,
        owner_name TEXT,
        lease_expires_at TEXT,
        progress_note TEXT,
        result_summary TEXT,
        commit_sha TEXT,
        pr_url TEXT,
        created_by_session_id TEXT,
        created_by_name TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        completed_at TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_tasks_status_priority ON tasks(status, priority DESC, created_at ASC);

      CREATE TABLE IF NOT EXISTS task_dependencies (
        task_id TEXT NOT NULL,
        depends_on_id TEXT NOT NULL,
        PRIMARY KEY (task_id, depends_on_id),
        FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
        FOREIGN KEY (depends_on_id) REFERENCES tasks(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_task_deps_depends_on ON task_dependencies(depends_on_id);

      CREATE TABLE IF NOT EXISTS locks (
        channel TEXT NOT NULL DEFAULT 'default',
        resource TEXT NOT NULL,
        owner_session_id TEXT NOT NULL,
        owner_name TEXT NOT NULL,
        reason TEXT,
        lease_expires_at TEXT NOT NULL,
        acquired_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (channel, resource)
      );

      CREATE TABLE IF NOT EXISTS refresh_tokens (
        token_hash TEXT PRIMARY KEY,
        device_id TEXT NOT NULL,
        device_name TEXT NOT NULL,
        github_user_id INTEGER NOT NULL,
        github_login TEXT NOT NULL,
        scopes_json TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        revoked_at TEXT,
        created_at TEXT NOT NULL,
        last_used_at TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_refresh_tokens_device ON refresh_tokens(device_id);
    `);

    // Idempotent schema migrations for databases created prior to channel isolation.
    if (!this.hasColumn("peers", "primary_channel")) {
      this.db.exec(`ALTER TABLE peers ADD COLUMN primary_channel TEXT NOT NULL DEFAULT 'default';`);
      this.db.exec(
        `INSERT OR IGNORE INTO peer_channels (session_id, channel, joined_at)
         SELECT session_id, primary_channel, registered_at FROM peers;`,
      );
    }
    if (!this.hasColumn("messages", "channel")) {
      this.db.exec(`ALTER TABLE messages ADD COLUMN channel TEXT NOT NULL DEFAULT 'default';`);
    }
    if (!this.hasColumn("idle_subscriptions", "channel")) {
      this.db.exec(
        `ALTER TABLE idle_subscriptions ADD COLUMN channel TEXT NOT NULL DEFAULT 'default';`,
      );
    }
    if (!this.hasColumn("tasks", "channel")) {
      this.db.exec(`ALTER TABLE tasks ADD COLUMN channel TEXT NOT NULL DEFAULT 'default';`);
    }
    if (!this.hasColumn("locks", "channel")) {
      this.db.exec(`
        CREATE TABLE locks_v2 (
          channel TEXT NOT NULL DEFAULT 'default',
          resource TEXT NOT NULL,
          owner_session_id TEXT NOT NULL,
          owner_name TEXT NOT NULL,
          reason TEXT,
          lease_expires_at TEXT NOT NULL,
          acquired_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          PRIMARY KEY (channel, resource)
        );
        INSERT INTO locks_v2 (channel, resource, owner_session_id, owner_name, reason, lease_expires_at, acquired_at, updated_at)
        SELECT 'default', resource, owner_session_id, owner_name, reason, lease_expires_at, acquired_at, updated_at FROM locks;
        DROP TABLE locks;
        ALTER TABLE locks_v2 RENAME TO locks;
      `);
    }
    this.db.exec(`
      CREATE INDEX IF NOT EXISTS idx_messages_channel_seq ON messages(channel, seq);
      CREATE INDEX IF NOT EXISTS idx_tasks_channel_status ON tasks(channel, status, priority DESC);
    `);
  }

  private runTransaction<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE;");
    try {
      const result = fn();
      this.db.exec("COMMIT;");
      this.scheduleBackup();
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK;");
      } catch {
        // Ignore rollback error if transaction already closed.
      }
      throw err;
    }
  }

  private scheduleBackup(): void {
    if (!this.options.backupPath || this.options.dbPath === ":memory:" || this.closed) return;
    this.backupDirty = true;
    if (this.backupTimer) return;
    const debounceMs = this.options.backupDebounceMs ?? 2_000;
    this.backupTimer = setTimeout(() => {
      this.backupTimer = null;
      this.flushBackup();
    }, debounceMs);
    this.backupTimer.unref();
  }

  flushBackup(): void {
    if (!this.options.backupPath || this.options.dbPath === ":memory:" || this.backupInFlight) {
      return;
    }
    if (!this.backupDirty) return;
    this.backupInFlight = true;
    this.backupDirty = false;
    const tmpTarget = `${this.options.backupPath}.tmp-${process.pid}-${Date.now()}`;
    try {
      mkdirSync(dirname(this.options.backupPath), { recursive: true });
      const escaped = tmpTarget.replace(/'/g, "''");
      this.db.exec(`VACUUM INTO '${escaped}';`);
      renameSync(tmpTarget, this.options.backupPath);
    } catch (err) {
      try {
        if (existsSync(tmpTarget)) rmSync(tmpTarget, { force: true });
      } catch {
        // Ignore cleanup failure.
      }
      this.backupDirty = true;
      console.error("[hub-store] snapshot backup failed:", err);
    } finally {
      this.backupInFlight = false;
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.backupTimer) {
      clearTimeout(this.backupTimer);
      this.backupTimer = null;
    }
    this.flushBackup();
    this.db.close();
  }

  private insertEvent(targetSessionId: string, eventType: string, payload: unknown, ts: string): number {
    const stmt = this.db.prepare(
      `INSERT INTO events (target_session_id, event_type, payload_json, created_at)
       VALUES (?, ?, ?, ?)`,
    );
    const res = stmt.run(targetSessionId, eventType, JSON.stringify(payload), ts);
    return Number(res.lastInsertRowid);
  }

  private updateEventPayload(seq: number, payload: unknown): void {
    this.db
      .prepare(`UPDATE events SET payload_json = ? WHERE seq = ?`)
      .run(JSON.stringify(payload), seq);
  }

  // ---------- CHANNELS / TOPICS ----------

  private getPeerChannelsInternal(sessionId: string): string[] {
    const rows = this.db
      .prepare(`SELECT channel FROM peer_channels WHERE session_id = ? ORDER BY joined_at ASC, channel ASC`)
      .all(sessionId) as { channel: string }[];
    return rows.map((r) => r.channel);
  }

  private hydratePeerRow(row: Record<string, unknown>): PeerRecord {
    const sessionId = String(row.session_id);
    const channels = this.getPeerChannelsInternal(sessionId);
    return mapPeerRow(row, channels);
  }

  private assertMemberOfChannel(peer: PeerRecord, rawChannel: string): string {
    const channel = normalizeChannelName(rawChannel);
    if (!peer.channels.includes(channel)) {
      throw new HubError(
        403,
        "CHANNEL_NOT_JOINED",
        `Peer "${peer.name}" is not subscribed to topic/channel "${channel}". Opt in first via mesh_join_channel.`,
        { channel, joinedChannels: peer.channels },
      );
    }
    return channel;
  }

  private resolveSharedChannel(a: PeerRecord, b: PeerRecord, explicitChannel?: string): string {
    if (explicitChannel) {
      const channel = this.assertMemberOfChannel(a, explicitChannel);
      if (!b.channels.includes(channel)) {
        throw new HubError(
          403,
          "CHANNEL_MISMATCH",
          `Peer "${b.name}" is not subscribed to topic/channel "${channel}".`,
          { channel, target: b.name },
        );
      }
      return channel;
    }
    if (b.channels.includes(a.primaryChannel)) {
      return a.primaryChannel;
    }
    const shared = a.channels.find((c) => b.channels.includes(c));
    if (shared) {
      return shared;
    }
    throw new HubError(
      403,
      "CHANNEL_MISMATCH",
      `Peers "${a.name}" and "${b.name}" do not share a topic/channel. Opt into a common topic via mesh_join_channel before communicating.`,
      { senderChannels: a.channels, target: b.name },
    );
  }

  joinChannel(sessionId: string, rawChannel: string, setPrimary = false): PeerRecord {
    return this.runTransaction(() => {
      const existing = this.getPeerBySessionIdInternal(sessionId);
      if (!existing) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${sessionId}" is not registered.`);
      }
      const channel = normalizeChannelName(rawChannel);
      const ts = nowIso();
      this.db
        .prepare(
          `INSERT OR IGNORE INTO peer_channels (session_id, channel, joined_at) VALUES (?, ?, ?)`,
        )
        .run(sessionId, channel, ts);
      if (setPrimary) {
        this.db
          .prepare(`UPDATE peers SET primary_channel = ?, updated_at = ? WHERE session_id = ?`)
          .run(channel, ts, sessionId);
      } else {
        this.db.prepare(`UPDATE peers SET updated_at = ? WHERE session_id = ?`).run(ts, sessionId);
      }
      return this.getPeerBySessionIdInternal(sessionId)!;
    });
  }

  leaveChannel(sessionId: string, rawChannel: string): PeerRecord {
    return this.runTransaction(() => {
      const existing = this.getPeerBySessionIdInternal(sessionId);
      if (!existing) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${sessionId}" is not registered.`);
      }
      const channel = normalizeChannelName(rawChannel);
      if (!existing.channels.includes(channel)) {
        return existing;
      }
      const remaining = existing.channels.filter((c) => c !== channel);
      if (remaining.length === 0) {
        throw new HubError(
          400,
          "CANNOT_LEAVE_LAST_CHANNEL",
          `Cannot leave "${channel}" because it is the only topic/channel for "${existing.name}". Join another topic first.`,
        );
      }
      const ts = nowIso();
      this.db
        .prepare(`DELETE FROM peer_channels WHERE session_id = ? AND channel = ?`)
        .run(sessionId, channel);
      const nextPrimary = existing.primaryChannel === channel ? remaining[0]! : existing.primaryChannel;
      this.db
        .prepare(`UPDATE peers SET primary_channel = ?, updated_at = ? WHERE session_id = ?`)
        .run(nextPrimary, ts, sessionId);
      return this.getPeerBySessionIdInternal(sessionId)!;
    });
  }

  listChannels(): ChannelSummary[] {
    const channelSet = new Set<string>();
    const pcRows = this.db.prepare(`SELECT DISTINCT channel FROM peer_channels`).all() as {
      channel: string;
    }[];
    for (const r of pcRows) channelSet.add(r.channel);
    const taskRows = this.db.prepare(`SELECT DISTINCT channel FROM tasks`).all() as {
      channel: string;
    }[];
    for (const r of taskRows) channelSet.add(r.channel);
    const lockRows = this.db
      .prepare(`SELECT DISTINCT channel FROM locks WHERE lease_expires_at > ?`)
      .all(nowIso()) as { channel: string }[];
    for (const r of lockRows) channelSet.add(r.channel);

    const summaries: ChannelSummary[] = [];
    const now = nowIso();
    for (const channel of [...channelSet].sort()) {
      const peers = this.listPeers({ includeOffline: true, channel });
      const tasksOpenRow = this.db
        .prepare(`SELECT COUNT(*) AS cnt FROM tasks WHERE channel = ? AND status = 'open'`)
        .get(channel) as { cnt: number };
      const locksRow = this.db
        .prepare(
          `SELECT COUNT(*) AS cnt FROM locks WHERE channel = ? AND lease_expires_at > ?`,
        )
        .get(channel, now) as { cnt: number };
      summaries.push({
        channel,
        peersOnline: peers.filter((p) => p.status !== "offline").length,
        peersTotal: peers.length,
        tasksOpen: Number(tasksOpenRow.cnt),
        locksActive: Number(locksRow.cnt),
      });
    }
    return summaries;
  }

  // ---------- PEERS ----------

  registerPeer(input: {
    sessionId: string;
    name?: string;
    host: string;
    cwd?: string | null;
    repo?: string | null;
    branch?: string | null;
    role?: string | null;
    channel?: string;
    channels?: string[];
    status?: PeerStatus;
    transport?: PeerTransport;
    canPushWakeup?: boolean;
  }): PeerRecord {
    return this.runTransaction(() => {
      const ts = nowIso();
      const existing = this.getPeerBySessionIdInternal(input.sessionId);
      const baseName = normalizePeerName(
        input.name ||
          existing?.name ||
          `${input.host}-${input.repo?.split("/").pop() || "session"}-${input.sessionId.slice(0, 6)}`,
      );
      const resolvedName = this.resolveUniquePeerName(baseName, input.sessionId);
      const effectiveRepo = input.repo !== undefined ? input.repo : (existing?.repo ?? null);
      const primaryChannel = input.channel
        ? normalizeChannelName(input.channel)
        : existing?.primaryChannel ?? deriveDefaultChannel(effectiveRepo);

      if (existing) {
        this.db
          .prepare(
            `UPDATE peers
             SET name = ?, host = ?, cwd = ?, repo = ?, branch = ?, role = ?,
                 primary_channel = ?, status = ?, transport = ?, can_push_wakeup = ?,
                 last_heartbeat_at = ?, updated_at = ?
             WHERE session_id = ?`,
          )
          .run(
            resolvedName,
            input.host,
            input.cwd ?? existing.cwd,
            effectiveRepo,
            input.branch ?? existing.branch,
            input.role !== undefined ? input.role : existing.role,
            primaryChannel,
            input.status ?? "idle",
            input.transport ?? existing.transport,
            input.canPushWakeup !== undefined ? (input.canPushWakeup ? 1 : 0) : existing.canPushWakeup ? 1 : 0,
            ts,
            ts,
            input.sessionId,
          );
      } else {
        this.db
          .prepare(
            `INSERT INTO peers (
               session_id, name, host, cwd, repo, branch, role, primary_channel,
               status, transport, can_push_wakeup, last_summary, last_heartbeat_at,
               registered_at, updated_at
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)`,
          )
          .run(
            input.sessionId,
            resolvedName,
            input.host,
            input.cwd ?? null,
            effectiveRepo,
            input.branch ?? null,
            input.role ?? null,
            primaryChannel,
            input.status ?? "idle",
            input.transport ?? "extension-sse",
            input.canPushWakeup === false ? 0 : 1,
            ts,
            ts,
            ts,
          );
      }

      const channelsToJoin = new Set<string>([primaryChannel]);
      if (input.channels) {
        for (const ch of input.channels) channelsToJoin.add(normalizeChannelName(ch));
      }
      const joinStmt = this.db.prepare(
        `INSERT OR IGNORE INTO peer_channels (session_id, channel, joined_at) VALUES (?, ?, ?)`,
      );
      for (const ch of channelsToJoin) {
        joinStmt.run(input.sessionId, ch, ts);
      }

      return this.getPeerBySessionIdInternal(input.sessionId)!;
    });
  }

  private resolveUniquePeerName(candidate: string, ownerSessionId: string): string {
    const check = this.db.prepare(
      `SELECT session_id FROM peers WHERE name = ? COLLATE NOCASE`,
    );
    const conflict = check.get(candidate) as { session_id: string } | undefined;
    if (!conflict || conflict.session_id === ownerSessionId) return candidate;

    for (let i = 2; i < 100; i++) {
      const next = `${candidate.slice(0, 58)}-${i}`;
      const row = check.get(next) as { session_id: string } | undefined;
      if (!row || row.session_id === ownerSessionId) return next;
    }
    return `${candidate.slice(0, 50)}-${randomBytes(4).toString("hex")}`;
  }

  private getPeerBySessionIdInternal(sessionId: string): PeerRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM peers WHERE session_id = ?`)
      .get(sessionId) as Record<string, unknown> | undefined;
    return row ? this.hydratePeerRow(row) : null;
  }

  getPeer(sessionIdOrName: string): PeerRecord | null {
    const byId = this.getPeerBySessionIdInternal(sessionIdOrName);
    if (byId) return byId;
    const byName = this.db
      .prepare(`SELECT * FROM peers WHERE name = ? COLLATE NOCASE`)
      .get(sessionIdOrName) as Record<string, unknown> | undefined;
    return byName ? this.hydratePeerRow(byName) : null;
  }

  listPeers(filter?: {
    includeOffline?: boolean;
    repo?: string;
    role?: string;
    channel?: string;
    forSessionId?: string;
  }): PeerRecord[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];

    if (filter?.forSessionId) {
      const requester = this.getPeer(filter.forSessionId);
      if (!requester) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${filter.forSessionId}" is not registered.`);
      }
      if (filter.channel) {
        const ch = this.assertMemberOfChannel(requester, filter.channel);
        clauses.push(`EXISTS (SELECT 1 FROM peer_channels pc WHERE pc.session_id = peers.session_id AND pc.channel = ?)`);
        params.push(ch);
      } else {
        const placeholders = requester.channels.map(() => "?").join(", ");
        clauses.push(
          `EXISTS (SELECT 1 FROM peer_channels pc WHERE pc.session_id = peers.session_id AND pc.channel IN (${placeholders}))`,
        );
        params.push(...requester.channels);
      }
    } else if (filter?.channel) {
      const ch = normalizeChannelName(filter.channel);
      clauses.push(`EXISTS (SELECT 1 FROM peer_channels pc WHERE pc.session_id = peers.session_id AND pc.channel = ?)`);
      params.push(ch);
    }

    if (filter?.includeOffline === false) {
      clauses.push(`status != 'offline'`);
    }
    if (filter?.repo) {
      clauses.push(`repo = ?`);
      params.push(filter.repo);
    }
    if (filter?.role) {
      clauses.push(`LOWER(COALESCE(role, '')) LIKE ?`);
      params.push(`%${filter.role.toLowerCase()}%`);
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = this.db
      .prepare(`SELECT * FROM peers ${where} ORDER BY (status = 'offline') ASC, updated_at DESC`)
      .all(...params) as Record<string, unknown>[];
    return rows.map((r) => this.hydratePeerRow(r));
  }

  updatePeer(
    sessionId: string,
    patch: {
      name?: string;
      role?: string | null;
      repo?: string | null;
      branch?: string | null;
      cwd?: string | null;
      primaryChannel?: string;
      status?: PeerStatus;
      lastSummary?: string | null;
    },
  ): { peer: PeerRecord; events: HubPushEvent[] } {
    return this.runTransaction(() => {
      const existing = this.getPeerBySessionIdInternal(sessionId);
      if (!existing) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${sessionId}" is not registered.`);
      }

      let nextName = existing.name;
      if (patch.name !== undefined && patch.name.toLowerCase() !== existing.name.toLowerCase()) {
        const collision = this.db
          .prepare(`SELECT session_id, status FROM peers WHERE name = ? COLLATE NOCASE`)
          .get(patch.name) as { session_id: string; status: string } | undefined;
        if (collision && collision.session_id !== sessionId) {
          if (collision.status !== "offline") {
            throw new HubError(
              409,
              "NAME_CONFLICT",
              `Peer name "${patch.name}" is already in use by an active session.`,
            );
          }
          // Reclaim name from an offline peer by suffixing the offline peer's name.
          const retiredName = this.resolveUniquePeerName(
            `${patch.name}-offline`,
            collision.session_id,
          );
          this.db
            .prepare(`UPDATE peers SET name = ? WHERE session_id = ?`)
            .run(retiredName, collision.session_id);
        }
        nextName = patch.name;
      }

      const ts = nowIso();
      const nextStatus = patch.status ?? existing.status;
      const nextPrimaryChannel = patch.primaryChannel
        ? normalizeChannelName(patch.primaryChannel)
        : existing.primaryChannel;

      if (patch.primaryChannel) {
        this.db
          .prepare(
            `INSERT OR IGNORE INTO peer_channels (session_id, channel, joined_at) VALUES (?, ?, ?)`,
          )
          .run(sessionId, nextPrimaryChannel, ts);
      }

      this.db
        .prepare(
          `UPDATE peers
           SET name = ?, role = ?, repo = ?, branch = ?, cwd = ?,
               primary_channel = ?, status = ?, last_summary = ?,
               last_heartbeat_at = ?, updated_at = ?
           WHERE session_id = ?`,
        )
        .run(
          nextName,
          patch.role !== undefined ? patch.role : existing.role,
          patch.repo !== undefined ? patch.repo : existing.repo,
          patch.branch !== undefined ? patch.branch : existing.branch,
          patch.cwd !== undefined ? patch.cwd : existing.cwd,
          nextPrimaryChannel,
          nextStatus,
          patch.lastSummary !== undefined ? patch.lastSummary : existing.lastSummary,
          nextStatus === "offline" ? existing.lastHeartbeatAt : ts,
          ts,
          sessionId,
        );

      const updated = this.getPeerBySessionIdInternal(sessionId)!;
      const events = this.triggerIdleSubscriptionsInternal(updated, existing.status, ts);
      return { peer: updated, events };
    });
  }

  heartbeatPeer(
    sessionId: string,
    input: {
      status?: PeerStatus;
      branch?: string | null;
      lastSummary?: string | null;
      renewLeases?: boolean;
    },
  ): { peer: PeerRecord; renewedTasks: number; renewedLocks: number; events: HubPushEvent[] } {
    return this.runTransaction(() => {
      const existing = this.getPeerBySessionIdInternal(sessionId);
      if (!existing) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${sessionId}" is not registered.`);
      }
      const ts = nowIso();
      const nextStatus = input.status ?? (existing.status === "offline" ? "idle" : existing.status);

      this.db
        .prepare(
          `UPDATE peers
           SET status = ?, branch = COALESCE(?, branch),
               last_summary = COALESCE(?, last_summary),
               last_heartbeat_at = ?, updated_at = ?
           WHERE session_id = ?`,
        )
        .run(
          nextStatus,
          input.branch ?? null,
          input.lastSummary ?? null,
          ts,
          ts,
          sessionId,
        );

      let renewedTasks = 0;
      let renewedLocks = 0;
      if (input.renewLeases !== false && nextStatus !== "offline") {
        const nextTaskLease = addMsIso(DEFAULT_TASK_LEASE_SECONDS * 1000);
        const taskRes = this.db
          .prepare(
            `UPDATE tasks
             SET lease_expires_at = ?, updated_at = ?
             WHERE owner_session_id = ? AND status IN ('claimed', 'in_progress')`,
          )
          .run(nextTaskLease, ts, sessionId);
        renewedTasks = Number(taskRes.changes);

        const nextLockLease = addMsIso(DEFAULT_LOCK_LEASE_SECONDS * 1000);
        const lockRes = this.db
          .prepare(
            `UPDATE locks
             SET lease_expires_at = ?, updated_at = ?
             WHERE owner_session_id = ?`,
          )
          .run(nextLockLease, ts, sessionId);
        renewedLocks = Number(lockRes.changes);
      }

      const updated = this.getPeerBySessionIdInternal(sessionId)!;
      const events = this.triggerIdleSubscriptionsInternal(updated, existing.status, ts);
      return { peer: updated, renewedTasks, renewedLocks, events };
    });
  }

  private triggerIdleSubscriptionsInternal(
    peer: PeerRecord,
    previousStatus: PeerStatus,
    ts: string,
  ): HubPushEvent[] {
    if (peer.status === previousStatus) return [];
    if (peer.status !== "idle" && peer.status !== "offline") return [];

    const subs = this.db
      .prepare(`SELECT * FROM idle_subscriptions WHERE target_session_id = ?`)
      .all(peer.sessionId) as Record<string, unknown>[];

    const emitted: HubPushEvent[] = [];
    for (const sub of subs) {
      const notifyOnOffline = Boolean(sub.notify_on_offline);
      if (peer.status === "offline" && !notifyOnOffline) continue;

      const watcherSessionId = String(sub.watcher_session_id);
      const subChannel =
        sub.channel === null || sub.channel === undefined ? DEFAULT_CHANNEL : String(sub.channel);
      const watcher = this.getPeerBySessionIdInternal(watcherSessionId);
      // Enforce topic isolation dynamically: if either side left the watched topic, skip notification.
      if (!watcher || !watcher.channels.includes(subChannel) || !peer.channels.includes(subChannel)) {
        continue;
      }

      const placeholder = {
        seq: 0,
        type: "peer.idle" as const,
        targetSessionId: watcherSessionId,
        createdAt: ts,
        peer,
        previousStatus,
      };
      const seq = this.insertEvent(watcherSessionId, "peer.idle", placeholder, ts);
      const event: HubPushEvent = { ...placeholder, seq };
      this.updateEventPayload(seq, event);
      emitted.push(event);

      if (Boolean(sub.one_shot)) {
        this.db.prepare(`DELETE FROM idle_subscriptions WHERE id = ?`).run(String(sub.id));
      }
    }
    return emitted;
  }

  subscribePeerIdle(input: {
    watcherSessionId: string;
    target: string;
    channel?: string;
    oneShot: boolean;
    notifyOnOffline: boolean;
  }): { subscription: IdleSubscriptionRecord; targetPeer: PeerRecord } {
    return this.runTransaction(() => {
      const watcher = this.getPeerBySessionIdInternal(input.watcherSessionId);
      if (!watcher) {
        throw new HubError(404, "PEER_NOT_FOUND", `Watcher session "${input.watcherSessionId}" not found.`);
      }
      const targetPeer = this.getPeer(input.target);
      if (!targetPeer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Target peer "${input.target}" not found.`);
      }
      const channel = this.resolveSharedChannel(watcher, targetPeer, input.channel);
      const id = shortId("sub");
      const ts = nowIso();
      this.db
        .prepare(
          `INSERT INTO idle_subscriptions (
             id, channel, watcher_session_id, target_session_id, one_shot, notify_on_offline, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(watcher_session_id, target_session_id) DO UPDATE SET
             channel = excluded.channel,
             one_shot = excluded.one_shot,
             notify_on_offline = excluded.notify_on_offline,
             created_at = excluded.created_at`,
        )
        .run(
          id,
          channel,
          watcher.sessionId,
          targetPeer.sessionId,
          input.oneShot ? 1 : 0,
          input.notifyOnOffline ? 1 : 0,
          ts,
        );

      const row = this.db
        .prepare(
          `SELECT * FROM idle_subscriptions WHERE watcher_session_id = ? AND target_session_id = ?`,
        )
        .get(watcher.sessionId, targetPeer.sessionId) as Record<string, unknown>;

      return {
        subscription: {
          id: String(row.id),
          channel: String(row.channel),
          watcherSessionId: String(row.watcher_session_id),
          targetSessionId: String(row.target_session_id),
          targetName: targetPeer.name,
          oneShot: Boolean(row.one_shot),
          notifyOnOffline: Boolean(row.notify_on_offline),
          createdAt: String(row.created_at),
        },
        targetPeer,
      };
    });
  }

  // ---------- MESSAGES ----------

  sendMessage(input: SendMessageInput): SendMessageResult {
    return this.runTransaction(() => {
      const sender = this.getPeer(input.fromSessionId);
      if (!sender) {
        throw new HubError(
          404,
          "SENDER_NOT_FOUND",
          `Sender session "${input.fromSessionId}" is not registered.`,
        );
      }

      if (input.idempotencyKey) {
        const existing = this.db
          .prepare(
            `SELECT * FROM messages WHERE from_session_id = ? AND idempotency_key = ?`,
          )
          .get(sender.sessionId, input.idempotencyKey) as Record<string, unknown> | undefined;
        if (existing) {
          const msg = mapMessageRow(existing);
          const recipient = this.getPeerBySessionIdInternal(msg.toSessionId);
          return {
            message: msg,
            event: null,
            deduplicated: true,
            recipientOnline: Boolean(recipient && recipient.status !== "offline"),
          };
        }
      }

      const recipient = this.getPeer(input.to);
      if (!recipient) {
        throw new HubError(404, "RECIPIENT_NOT_FOUND", `Peer "${input.to}" not found.`);
      }
      if (recipient.sessionId === sender.sessionId) {
        throw new HubError(400, "SELF_MESSAGE_DISALLOWED", "A session cannot send a peer message to itself.");
      }

      // Enforce topic/channel boundary before sending.
      const channel = this.resolveSharedChannel(sender, recipient, input.channel);

      const hopCount = input.hopCount ?? 0;
      if (hopCount > this.options.maxHopCount) {
        throw new HubError(
          429,
          "LOOP_LIMIT_REACHED",
          `Message hop count (${hopCount}) exceeds max allowed (${this.options.maxHopCount}). Possible agent ping-pong loop halted.`,
          { hopCount, maxHopCount: this.options.maxHopCount },
        );
      }

      const windowStart = new Date(Date.now() - 60_000).toISOString();
      const recentCountRow = this.db
        .prepare(
          `SELECT COUNT(*) AS cnt FROM messages
           WHERE from_session_id = ? AND to_session_id = ? AND created_at >= ?`,
        )
        .get(sender.sessionId, recipient.sessionId, windowStart) as { cnt: number };
      if (Number(recentCountRow.cnt) >= this.options.pairRateLimitPerMinute) {
        throw new HubError(
          429,
          "RATE_LIMITED",
          `Rate limit reached between "${sender.name}" and "${recipient.name}" (${this.options.pairRateLimitPerMinute}/min).`,
          { limitPerMinute: this.options.pairRateLimitPerMinute },
        );
      }

      const ts = nowIso();
      const id = shortId("msg");
      const threadId = input.threadId || shortId("thr");
      const expiresAt = addMsIso((input.ttlSeconds ?? DEFAULT_MESSAGE_TTL_SECONDS) * 1000);

      const seq = this.insertEvent(recipient.sessionId, "message.created", {}, ts);
      this.db
        .prepare(
          `INSERT INTO messages (
             id, seq, channel, from_session_id, from_name, from_host, from_branch,
             to_session_id, to_name, body, mode, reply_requested, thread_id,
             hop_count, idempotency_key, status, created_at, expires_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?)`,
        )
        .run(
          id,
          seq,
          channel,
          sender.sessionId,
          sender.name,
          sender.host,
          sender.branch,
          recipient.sessionId,
          recipient.name,
          input.body,
          input.mode,
          input.replyRequested ? 1 : 0,
          threadId,
          hopCount,
          input.idempotencyKey ?? null,
          ts,
          expiresAt,
        );

      const message = mapMessageRow(
        this.db.prepare(`SELECT * FROM messages WHERE id = ?`).get(id) as Record<string, unknown>,
      );

      const event: HubPushEvent = {
        seq,
        type: "message.created",
        targetSessionId: recipient.sessionId,
        createdAt: ts,
        message,
      };
      this.updateEventPayload(seq, event);

      return {
        message,
        event,
        deduplicated: false,
        recipientOnline: recipient.status !== "offline",
      };
    });
  }

  broadcastMessage(input: {
    fromSessionId: string;
    channel?: string;
    body: string;
    mode: MessageDeliveryMode;
    replyRequested: boolean;
    threadId?: string;
    repo?: string;
    role?: string;
    includeOffline: boolean;
  }): SendMessageResult[] {
    const sender = this.getPeer(input.fromSessionId);
    if (!sender) {
      throw new HubError(
        404,
        "SENDER_NOT_FOUND",
        `Sender session "${input.fromSessionId}" is not registered.`,
      );
    }
    const channel = input.channel
      ? this.assertMemberOfChannel(sender, input.channel)
      : sender.primaryChannel;

    const peers = this.listPeers({
      includeOffline: input.includeOffline,
      channel,
      repo: input.repo,
      role: input.role,
    }).filter((p) => p.sessionId !== sender.sessionId);

    const threadId = input.threadId || shortId("thr");
    const results: SendMessageResult[] = [];
    for (const peer of peers) {
      results.push(
        this.sendMessage({
          fromSessionId: sender.sessionId,
          to: peer.sessionId,
          channel,
          body: input.body,
          mode: input.mode,
          replyRequested: input.replyRequested,
          threadId,
        }),
      );
    }
    return results;
  }

  markMessageDelivered(
    messageId: string,
    sessionId: string,
    runtimeMessageId?: string | null,
  ): MessageRecord {
    return this.runTransaction(() => {
      const row = this.db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(messageId) as Record<string, unknown> | undefined;
      if (!row) {
        throw new HubError(404, "MESSAGE_NOT_FOUND", `Message "${messageId}" not found.`);
      }
      if (String(row.to_session_id) !== sessionId) {
        throw new HubError(403, "FORBIDDEN", "Only the recipient session may mark a message delivered.");
      }
      const ts = nowIso();
      if (String(row.status) === "queued") {
        this.db
          .prepare(
            `UPDATE messages
             SET status = 'delivered', runtime_message_id = ?, delivered_at = ?
             WHERE id = ?`,
          )
          .run(runtimeMessageId ?? null, ts, messageId);
      }
      return mapMessageRow(
        this.db.prepare(`SELECT * FROM messages WHERE id = ?`).get(messageId) as Record<
          string,
          unknown
        >,
      );
    });
  }

  ackMessage(messageId: string, sessionId: string, note?: string | null): MessageRecord {
    return this.runTransaction(() => {
      const row = this.db
        .prepare(`SELECT * FROM messages WHERE id = ?`)
        .get(messageId) as Record<string, unknown> | undefined;
      if (!row) {
        throw new HubError(404, "MESSAGE_NOT_FOUND", `Message "${messageId}" not found.`);
      }
      if (String(row.to_session_id) !== sessionId) {
        throw new HubError(403, "FORBIDDEN", "Only the recipient session may acknowledge a message.");
      }
      const ts = nowIso();
      this.db
        .prepare(
          `UPDATE messages
           SET status = 'acked',
               delivered_at = COALESCE(delivered_at, ?),
               acked_at = ?,
               ack_note = COALESCE(?, ack_note)
           WHERE id = ?`,
        )
        .run(ts, ts, note ?? null, messageId);
      return mapMessageRow(
        this.db.prepare(`SELECT * FROM messages WHERE id = ?`).get(messageId) as Record<
          string,
          unknown
        >,
      );
    });
  }

  readInbox(
    sessionId: string,
    opts?: { status?: MessageStatus | "pending"; channel?: string; limit?: number; afterSeq?: number },
  ): MessageRecord[] {
    const clauses = [`to_session_id = ?`];
    const params: (string | number)[] = [sessionId];

    if (opts?.channel) {
      clauses.push(`channel = ?`);
      params.push(normalizeChannelName(opts.channel));
    }
    if (opts?.status === "pending") {
      clauses.push(`status IN ('queued', 'delivered')`);
    } else if (opts?.status) {
      clauses.push(`status = ?`);
      params.push(opts.status);
    }
    if (opts?.afterSeq !== undefined) {
      clauses.push(`seq > ?`);
      params.push(opts.afterSeq);
    }
    const limit = Math.min(Math.max(opts?.limit ?? 50, 1), 200);
    params.push(limit);

    const rows = this.db
      .prepare(
        `SELECT * FROM messages WHERE ${clauses.join(" AND ")} ORDER BY seq ASC LIMIT ?`,
      )
      .all(...params) as Record<string, unknown>[];
    return rows.map(mapMessageRow);
  }

  listRecentMessages(limit = 50, channel?: string): MessageRecord[] {
    const safeLimit = Math.min(Math.max(limit, 1), 200);
    if (channel) {
      const ch = normalizeChannelName(channel);
      const rows = this.db
        .prepare(`SELECT * FROM messages WHERE channel = ? ORDER BY seq DESC LIMIT ?`)
        .all(ch, safeLimit) as Record<string, unknown>[];
      return rows.map(mapMessageRow);
    }
    const rows = this.db
      .prepare(`SELECT * FROM messages ORDER BY seq DESC LIMIT ?`)
      .all(safeLimit) as Record<string, unknown>[];
    return rows.map(mapMessageRow);
  }

  getPendingEventsForSession(sessionId: string, afterSeq: number): HubPushEvent[] {
    const rows = this.db
      .prepare(
        `SELECT seq, event_type, payload_json FROM events
         WHERE target_session_id = ? AND seq > ?
         ORDER BY seq ASC
         LIMIT 500`,
      )
      .all(sessionId, afterSeq) as { seq: number; event_type: string; payload_json: string }[];

    const events: HubPushEvent[] = [];
    for (const row of rows) {
      const parsed = JSON.parse(row.payload_json) as HubPushEvent;
      if (parsed.type === "message.created") {
        // Re-check current message status so already-delivered/acked/expired messages are skipped on replay.
        const msgRow = this.db
          .prepare(`SELECT status FROM messages WHERE id = ?`)
          .get(parsed.message.id) as { status: string } | undefined;
        if (!msgRow || msgRow.status !== "queued") continue;
      }
      events.push(parsed);
    }
    return events;
  }

  getLatestSeqForSession(sessionId: string): number {
    const row = this.db
      .prepare(`SELECT COALESCE(MAX(seq), 0) AS max_seq FROM events WHERE target_session_id = ?`)
      .get(sessionId) as { max_seq: number };
    return Number(row.max_seq);
  }

  // ---------- TASKS ----------

  private hydrateTaskInternal(row: Record<string, unknown>): TaskRecord {
    const taskId = String(row.id);
    const deps = this.db
      .prepare(
        `SELECT td.depends_on_id, t.status AS dep_status
         FROM task_dependencies td
         LEFT JOIN tasks t ON t.id = td.depends_on_id
         WHERE td.task_id = ?`,
      )
      .all(taskId) as { depends_on_id: string; dep_status: string | null }[];

    const dependsOn = deps.map((d) => d.depends_on_id);
    const unmetDependencies = deps
      .filter((d) => d.dep_status !== "completed")
      .map((d) => d.depends_on_id);

    return {
      id: taskId,
      channel:
        row.channel === null || row.channel === undefined ? DEFAULT_CHANNEL : String(row.channel),
      title: String(row.title),
      description: String(row.description),
      status: String(row.status) as TaskStatus,
      priority: Number(row.priority),
      dependsOn,
      unmetDependencies,
      labels: JSON.parse(String(row.labels_json)) as string[],
      branch: row.branch === null ? null : String(row.branch),
      ownerSessionId: row.owner_session_id === null ? null : String(row.owner_session_id),
      ownerName: row.owner_name === null ? null : String(row.owner_name),
      leaseExpiresAt: row.lease_expires_at === null ? null : String(row.lease_expires_at),
      progressNote: row.progress_note === null ? null : String(row.progress_note),
      resultSummary: row.result_summary === null ? null : String(row.result_summary),
      commitSha: row.commit_sha === null ? null : String(row.commit_sha),
      prUrl: row.pr_url === null ? null : String(row.pr_url),
      createdBySessionId:
        row.created_by_session_id === null ? null : String(row.created_by_session_id),
      createdByName: row.created_by_name === null ? null : String(row.created_by_name),
      createdAt: String(row.created_at),
      updatedAt: String(row.updated_at),
      completedAt: row.completed_at === null ? null : String(row.completed_at),
    };
  }

  createTask(input: {
    title: string;
    description: string;
    channel?: string;
    priority: number;
    dependsOn: string[];
    labels: string[];
    branch?: string | null;
    createdBySessionId?: string;
  }): TaskRecord {
    return this.runTransaction(() => {
      const creator = input.createdBySessionId
        ? this.getPeer(input.createdBySessionId)
        : null;
      const channel = creator
        ? input.channel
          ? this.assertMemberOfChannel(creator, input.channel)
          : creator.primaryChannel
        : normalizeChannelName(input.channel ?? DEFAULT_CHANNEL);

      const uniqueDeps = [...new Set(input.dependsOn)];
      for (const depId of uniqueDeps) {
        const depRow = this.db
          .prepare(`SELECT id, channel FROM tasks WHERE id = ?`)
          .get(depId) as { id: string; channel: string } | undefined;
        if (!depRow) {
          throw new HubError(400, "DEPENDENCY_NOT_FOUND", `Prerequisite task "${depId}" does not exist.`);
        }
        if (depRow.channel !== channel) {
          throw new HubError(
            400,
            "CROSS_CHANNEL_DEPENDENCY",
            `Prerequisite task "${depId}" belongs to topic/channel "${depRow.channel}", not "${channel}".`,
          );
        }
      }

      const id = shortId("task");
      const ts = nowIso();

      this.db
        .prepare(
          `INSERT INTO tasks (
             id, channel, title, description, status, priority, labels_json, branch,
             created_by_session_id, created_by_name, created_at, updated_at
           ) VALUES (?, ?, ?, ?, 'open', ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          id,
          channel,
          input.title,
          input.description,
          input.priority,
          JSON.stringify(input.labels),
          input.branch ?? null,
          creator?.sessionId ?? input.createdBySessionId ?? null,
          creator?.name ?? null,
          ts,
          ts,
        );

      const depStmt = this.db.prepare(
        `INSERT INTO task_dependencies (task_id, depends_on_id) VALUES (?, ?)`,
      );
      for (const depId of uniqueDeps) {
        depStmt.run(id, depId);
      }

      const row = this.db.prepare(`SELECT * FROM tasks WHERE id = ?`).get(id) as Record<
        string,
        unknown
      >;
      return this.hydrateTaskInternal(row);
    });
  }

  getTask(taskId: string): TaskRecord | null {
    const row = this.db.prepare(`SELECT * FROM tasks WHERE id = ?`).get(taskId) as
      | Record<string, unknown>
      | undefined;
    return row ? this.hydrateTaskInternal(row) : null;
  }

  listTasks(filter?: {
    status?: TaskStatus;
    assignee?: string;
    readyOnly?: boolean;
    includeTerminal?: boolean;
    limit?: number;
    channel?: string;
    forSessionId?: string;
  }): TaskRecord[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];

    if (filter?.forSessionId) {
      const requester = this.getPeer(filter.forSessionId);
      if (!requester) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${filter.forSessionId}" is not registered.`);
      }
      if (filter.channel) {
        const ch = this.assertMemberOfChannel(requester, filter.channel);
        clauses.push(`channel = ?`);
        params.push(ch);
      } else {
        const placeholders = requester.channels.map(() => "?").join(", ");
        clauses.push(`channel IN (${placeholders})`);
        params.push(...requester.channels);
      }
    } else if (filter?.channel) {
      clauses.push(`channel = ?`);
      params.push(normalizeChannelName(filter.channel));
    }

    if (filter?.status) {
      clauses.push(`status = ?`);
      params.push(filter.status);
    } else if (filter?.readyOnly) {
      clauses.push(`status = 'open'`);
    } else if (filter?.includeTerminal === false) {
      clauses.push(`status NOT IN (${TERMINAL_TASK_STATUSES.map(() => "?").join(", ")})`);
      params.push(...TERMINAL_TASK_STATUSES);
    }

    if (filter?.assignee) {
      clauses.push(`(owner_session_id = ? OR LOWER(COALESCE(owner_name, '')) = LOWER(?))`);
      params.push(filter.assignee, filter.assignee);
    }

    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const sqlLimit = !filter?.readyOnly && filter?.limit !== undefined ? filter.limit : undefined;
    if (sqlLimit !== undefined) params.push(sqlLimit);
    const rows = this.db
      .prepare(`SELECT * FROM tasks ${where} ORDER BY priority DESC, created_at ASC${sqlLimit === undefined ? "" : " LIMIT ?"}`)
      .all(...params) as Record<string, unknown>[];

    const tasks = rows.map((r) => this.hydrateTaskInternal(r));
    if (filter?.readyOnly) {
      const ready = tasks.filter((t) => t.status === "open" && t.unmetDependencies.length === 0);
      return filter.limit === undefined ? ready : ready.slice(0, filter.limit);
    }
    return tasks;
  }

  claimTask(
    taskId: string,
    input: { sessionId: string; leaseSeconds?: number; branch?: string | null },
  ): TaskRecord {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      if (!peer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${input.sessionId}" is not registered.`);
      }
      const row = this.db.prepare(`SELECT * FROM tasks WHERE id = ?`).get(taskId) as
        | Record<string, unknown>
        | undefined;
      if (!row) {
        throw new HubError(404, "TASK_NOT_FOUND", `Task "${taskId}" not found.`);
      }

      const task = this.hydrateTaskInternal(row);
      this.assertMemberOfChannel(peer, task.channel);

      const now = nowIso();
      const leaseExpired =
        task.leaseExpiresAt !== null && task.leaseExpiresAt <= now;

      if (task.unmetDependencies.length > 0) {
        throw new HubError(
          409,
          "DEPENDENCIES_UNMET",
          `Task "${taskId}" cannot be claimed until dependencies complete: ${task.unmetDependencies.join(", ")}`,
          { unmetDependencies: task.unmetDependencies },
        );
      }

      const canClaim =
        task.status === "open" ||
        ((task.status === "claimed" || task.status === "in_progress") &&
          (task.ownerSessionId === peer.sessionId || leaseExpired));

      if (!canClaim) {
        throw new HubError(
          409,
          "TASK_ALREADY_CLAIMED",
          `Task "${taskId}" is currently ${task.status}${task.ownerName ? ` by "${task.ownerName}"` : ""}.`,
          {
            status: task.status,
            ownerSessionId: task.ownerSessionId,
            ownerName: task.ownerName,
            leaseExpiresAt: task.leaseExpiresAt,
          },
        );
      }

      const leaseExpiresAt = addMsIso(
        (input.leaseSeconds ?? DEFAULT_TASK_LEASE_SECONDS) * 1000,
      );
      this.db
        .prepare(
          `UPDATE tasks
           SET status = 'claimed',
               owner_session_id = ?,
               owner_name = ?,
               lease_expires_at = ?,
               branch = COALESCE(?, branch),
               updated_at = ?
           WHERE id = ?`,
        )
        .run(
          peer.sessionId,
          peer.name,
          leaseExpiresAt,
          input.branch ?? peer.branch ?? null,
          now,
          taskId,
        );

      return this.getTask(taskId)!;
    });
  }

  updateTask(
    taskId: string,
    input: {
      sessionId: string;
      status?: "claimed" | "in_progress" | "blocked";
      progressNote?: string | null;
      branch?: string | null;
      leaseSeconds?: number;
    },
  ): TaskRecord {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      if (!peer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${input.sessionId}" is not registered.`);
      }
      const task = this.getTask(taskId);
      if (!task) {
        throw new HubError(404, "TASK_NOT_FOUND", `Task "${taskId}" not found.`);
      }
      this.assertMemberOfChannel(peer, task.channel);
      if (task.ownerSessionId !== peer.sessionId) {
        throw new HubError(
          403,
          "NOT_TASK_OWNER",
          `Task "${taskId}" is owned by "${task.ownerName ?? "unassigned"}", not "${peer.name}".`,
        );
      }

      const now = nowIso();
      const nextLease = input.leaseSeconds
        ? addMsIso(input.leaseSeconds * 1000)
        : addMsIso(DEFAULT_TASK_LEASE_SECONDS * 1000);

      this.db
        .prepare(
          `UPDATE tasks
           SET status = COALESCE(?, status),
               progress_note = CASE WHEN ? IS NOT NULL THEN ? ELSE progress_note END,
               branch = COALESCE(?, branch),
               lease_expires_at = ?,
               updated_at = ?
           WHERE id = ?`,
        )
        .run(
          input.status ?? null,
          input.progressNote !== undefined ? input.progressNote : null,
          input.progressNote ?? null,
          input.branch ?? null,
          nextLease,
          now,
          taskId,
        );

      return this.getTask(taskId)!;
    });
  }

  completeTask(
    taskId: string,
    input: {
      sessionId: string;
      status: "completed" | "failed" | "cancelled";
      summary: string;
      commitSha?: string | null;
      prUrl?: string | null;
      notifyPeers: boolean;
    },
  ): { task: TaskRecord; unblockedTasks: TaskRecord[]; events: HubPushEvent[] } {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      if (!peer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${input.sessionId}" is not registered.`);
      }
      const task = this.getTask(taskId);
      if (!task) {
        throw new HubError(404, "TASK_NOT_FOUND", `Task "${taskId}" not found.`);
      }
      this.assertMemberOfChannel(peer, task.channel);
      if (task.ownerSessionId && task.ownerSessionId !== peer.sessionId) {
        throw new HubError(
          403,
          "NOT_TASK_OWNER",
          `Task "${taskId}" is owned by "${task.ownerName}", not "${peer.name}".`,
        );
      }

      const ts = nowIso();
      this.db
        .prepare(
          `UPDATE tasks
           SET status = ?,
               result_summary = ?,
               commit_sha = COALESCE(?, commit_sha),
               pr_url = COALESCE(?, pr_url),
               lease_expires_at = NULL,
               updated_at = ?,
               completed_at = ?
           WHERE id = ?`,
        )
        .run(
          input.status,
          input.summary,
          input.commitSha ?? null,
          input.prUrl ?? null,
          ts,
          ts,
          taskId,
        );

      const updatedTask = this.getTask(taskId)!;
      const unblockedTasks: TaskRecord[] = [];
      const events: HubPushEvent[] = [];

      if (input.status === "completed") {
        const depRows = this.db
          .prepare(`SELECT task_id FROM task_dependencies WHERE depends_on_id = ?`)
          .all(taskId) as { task_id: string }[];

        for (const depRow of depRows) {
          const dependent = this.getTask(depRow.task_id);
          if (
            dependent &&
            dependent.status === "open" &&
            dependent.unmetDependencies.length === 0
          ) {
            unblockedTasks.push(dependent);
            if (input.notifyPeers) {
              // Notify only idle online peers subscribed to the task's topic/channel!
              const targets = this.listPeers({
                includeOffline: false,
                channel: dependent.channel,
              }).filter((p) => p.sessionId !== peer.sessionId && p.status === "idle");
              for (const target of targets) {
                const placeholder = {
                  seq: 0,
                  type: "task.unblocked" as const,
                  targetSessionId: target.sessionId,
                  createdAt: ts,
                  task: dependent,
                  completedDependencyId: taskId,
                };
                const seq = this.insertEvent(target.sessionId, "task.unblocked", placeholder, ts);
                const ev: HubPushEvent = { ...placeholder, seq };
                this.updateEventPayload(seq, ev);
                events.push(ev);
              }
            }
          }
        }
      }

      return { task: updatedTask, unblockedTasks, events };
    });
  }

  releaseTask(
    taskId: string,
    input: { sessionId: string; reason?: string; force: boolean },
  ): TaskRecord {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      if (!peer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${input.sessionId}" is not registered.`);
      }
      const task = this.getTask(taskId);
      if (!task) {
        throw new HubError(404, "TASK_NOT_FOUND", `Task "${taskId}" not found.`);
      }
      if (!input.force) {
        this.assertMemberOfChannel(peer, task.channel);
      }
      if (!input.force && task.ownerSessionId && task.ownerSessionId !== peer.sessionId) {
        throw new HubError(
          403,
          "NOT_TASK_OWNER",
          `Task "${taskId}" is owned by "${task.ownerName}". Pass force=true to override.`,
        );
      }

      const ts = nowIso();
      this.db
        .prepare(
          `UPDATE tasks
           SET status = 'open',
               owner_session_id = NULL,
               owner_name = NULL,
               lease_expires_at = NULL,
               progress_note = COALESCE(?, progress_note),
               updated_at = ?
           WHERE id = ?`,
        )
        .run(input.reason ? `Released: ${input.reason}` : null, ts, taskId);

      return this.getTask(taskId)!;
    });
  }

  // ---------- ADVISORY LOCKS ----------

  acquireLock(input: {
    sessionId: string;
    channel?: string;
    resource: string;
    reason?: string | null;
    leaseSeconds?: number;
  }): LockRecord {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      if (!peer) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${input.sessionId}" is not registered.`);
      }
      const channel = input.channel
        ? this.assertMemberOfChannel(peer, input.channel)
        : peer.primaryChannel;

      const now = nowIso();
      const existingRow = this.db
        .prepare(`SELECT * FROM locks WHERE channel = ? AND resource = ?`)
        .get(channel, input.resource) as Record<string, unknown> | undefined;

      if (existingRow) {
        const existing = mapLockRow(existingRow);
        const expired = existing.leaseExpiresAt <= now;
        if (!expired && existing.ownerSessionId !== peer.sessionId) {
          throw new HubError(
            409,
            "LOCK_HELD",
            `Lock "${input.resource}" in topic "${channel}" is currently held by "${existing.ownerName}" until ${existing.leaseExpiresAt}.`,
            { lock: existing },
          );
        }
      }

      const leaseExpiresAt = addMsIso(
        (input.leaseSeconds ?? DEFAULT_LOCK_LEASE_SECONDS) * 1000,
      );
      this.db
        .prepare(
          `INSERT INTO locks (channel, resource, owner_session_id, owner_name, reason, lease_expires_at, acquired_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(channel, resource) DO UPDATE SET
             owner_session_id = excluded.owner_session_id,
             owner_name = excluded.owner_name,
             reason = COALESCE(excluded.reason, locks.reason),
             lease_expires_at = excluded.lease_expires_at,
             updated_at = excluded.updated_at`,
        )
        .run(
          channel,
          input.resource,
          peer.sessionId,
          peer.name,
          input.reason ?? null,
          leaseExpiresAt,
          now,
          now,
        );

      return mapLockRow(
        this.db
          .prepare(`SELECT * FROM locks WHERE channel = ? AND resource = ?`)
          .get(channel, input.resource) as Record<string, unknown>,
      );
    });
  }

  releaseLock(input: {
    sessionId: string;
    channel?: string;
    resource: string;
    force: boolean;
  }): { released: boolean } {
    return this.runTransaction(() => {
      const peer = this.getPeer(input.sessionId);
      const channel = input.channel
        ? peer && !input.force
          ? this.assertMemberOfChannel(peer, input.channel)
          : normalizeChannelName(input.channel)
        : (peer?.primaryChannel ?? DEFAULT_CHANNEL);

      const existingRow = this.db
        .prepare(`SELECT * FROM locks WHERE channel = ? AND resource = ?`)
        .get(channel, input.resource) as Record<string, unknown> | undefined;
      if (!existingRow) return { released: false };
      const existing = mapLockRow(existingRow);
      if (!input.force && existing.ownerSessionId !== input.sessionId) {
        throw new HubError(
          403,
          "NOT_LOCK_OWNER",
          `Lock "${input.resource}" in topic "${channel}" is held by "${existing.ownerName}".`,
        );
      }
      this.db
        .prepare(`DELETE FROM locks WHERE channel = ? AND resource = ?`)
        .run(channel, input.resource);
      return { released: true };
    });
  }

  listLocks(filter?: { channel?: string; forSessionId?: string }): LockRecord[] {
    const now = nowIso();
    const clauses = [`lease_expires_at > ?`];
    const params: string[] = [now];

    if (filter?.forSessionId) {
      const requester = this.getPeer(filter.forSessionId);
      if (!requester) {
        throw new HubError(404, "PEER_NOT_FOUND", `Session "${filter.forSessionId}" is not registered.`);
      }
      if (filter.channel) {
        const ch = this.assertMemberOfChannel(requester, filter.channel);
        clauses.push(`channel = ?`);
        params.push(ch);
      } else {
        const placeholders = requester.channels.map(() => "?").join(", ");
        clauses.push(`channel IN (${placeholders})`);
        params.push(...requester.channels);
      }
    } else if (filter?.channel) {
      clauses.push(`channel = ?`);
      params.push(normalizeChannelName(filter.channel));
    }

    const rows = this.db
      .prepare(`SELECT * FROM locks WHERE ${clauses.join(" AND ")} ORDER BY channel ASC, resource ASC`)
      .all(...params) as Record<string, unknown>[];
    return rows.map(mapLockRow);
  }

  // ---------- REFRESH TOKENS ----------

  saveRefreshToken(input: {
    rawToken: string;
    deviceId: string;
    deviceName: string;
    githubUserId: number;
    githubLogin: string;
    scopes: string[];
    expiresAt: string;
  }): void {
    this.runTransaction(() => {
      const ts = nowIso();
      this.db
        .prepare(
          `INSERT INTO refresh_tokens (
             token_hash, device_id, device_name, github_user_id, github_login,
             scopes_json, expires_at, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          hashToken(input.rawToken),
          input.deviceId,
          input.deviceName,
          input.githubUserId,
          input.githubLogin,
          JSON.stringify(input.scopes),
          input.expiresAt,
          ts,
        );
    });
  }

  consumeRefreshToken(rawToken: string, replacementRawToken: string, newExpiresAt: string): StoredRefreshToken | null {
    return this.runTransaction(() => {
      const hash = hashToken(rawToken);
      const row = this.db
        .prepare(`SELECT * FROM refresh_tokens WHERE token_hash = ?`)
        .get(hash) as Record<string, unknown> | undefined;
      if (!row) return null;

      const ts = nowIso();
      const revokedAt = row.revoked_at === null ? null : String(row.revoked_at);
      const expiresAt = String(row.expires_at);
      if (revokedAt !== null || expiresAt <= ts) {
        return null;
      }

      // Rotate: revoke old refresh token and insert replacement atomically.
      this.db
        .prepare(`UPDATE refresh_tokens SET revoked_at = ?, last_used_at = ? WHERE token_hash = ?`)
        .run(ts, ts, hash);

      this.db
        .prepare(
          `INSERT INTO refresh_tokens (
             token_hash, device_id, device_name, github_user_id, github_login,
             scopes_json, expires_at, created_at, last_used_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          hashToken(replacementRawToken),
          String(row.device_id),
          String(row.device_name),
          Number(row.github_user_id),
          String(row.github_login),
          String(row.scopes_json),
          newExpiresAt,
          ts,
          ts,
        );

      return {
        tokenHash: hash,
        deviceId: String(row.device_id),
        deviceName: String(row.device_name),
        githubUserId: Number(row.github_user_id),
        githubLogin: String(row.github_login),
        scopes: JSON.parse(String(row.scopes_json)) as string[],
        expiresAt,
        revokedAt,
        createdAt: String(row.created_at),
        lastUsedAt: ts,
      };
    });
  }

  revokeRefreshToken(rawToken: string): boolean {
    return this.runTransaction(() => {
      const ts = nowIso();
      const res = this.db
        .prepare(`UPDATE refresh_tokens SET revoked_at = ? WHERE token_hash = ? AND revoked_at IS NULL`)
        .run(ts, hashToken(rawToken));
      return Number(res.changes) > 0;
    });
  }

  // ---------- REAPER ----------

  reapExpired(nowMs = Date.now()): ReapResult {
    return this.runTransaction(() => {
      const now = nowIso(nowMs);
      const staleCutoff = nowIso(nowMs - this.options.offlineGraceMs);

      const staleRows = this.db
        .prepare(`SELECT * FROM peers WHERE status != 'offline' AND last_heartbeat_at < ?`)
        .all(staleCutoff) as Record<string, unknown>[];

      const offlinedPeers: PeerRecord[] = [];
      const events: HubPushEvent[] = [];

      for (const row of staleRows) {
        const prior = this.hydratePeerRow(row);
        this.db
          .prepare(`UPDATE peers SET status = 'offline', updated_at = ? WHERE session_id = ?`)
          .run(now, prior.sessionId);
        const updated = this.getPeerBySessionIdInternal(prior.sessionId)!;
        offlinedPeers.push(updated);
        events.push(...this.triggerIdleSubscriptionsInternal(updated, prior.status, now));
      }

      const expiredTaskRows = this.db
        .prepare(
          `SELECT id, owner_name FROM tasks
           WHERE status IN ('claimed', 'in_progress') AND lease_expires_at IS NOT NULL AND lease_expires_at < ?`,
        )
        .all(now) as { id: string; owner_name: string | null }[];

      const releasedTasks: string[] = [];
      for (const t of expiredTaskRows) {
        this.db
          .prepare(
            `UPDATE tasks
             SET status = 'open',
                 owner_session_id = NULL,
                 owner_name = NULL,
                 lease_expires_at = NULL,
                 progress_note = COALESCE(progress_note, '') || ' [lease expired]',
                 updated_at = ?
             WHERE id = ?`,
          )
          .run(now, t.id);
        releasedTasks.push(t.id);
      }

      const expiredLockRows = this.db
        .prepare(`SELECT channel, resource FROM locks WHERE lease_expires_at <= ?`)
        .all(now) as { channel: string; resource: string }[];
      const expiredLocks = expiredLockRows.map((l) => `${l.channel}:${l.resource}`);
      if (expiredLocks.length > 0) {
        this.db.prepare(`DELETE FROM locks WHERE lease_expires_at <= ?`).run(now);
      }

      const msgRes = this.db
        .prepare(
          `UPDATE messages SET status = 'expired'
           WHERE status = 'queued' AND expires_at IS NOT NULL AND expires_at <= ?`,
        )
        .run(now);
      const expiredMessages = Number(msgRes.changes);

      // Prune events older than 7 days to keep DB compact.
      const pruneCutoff = nowIso(nowMs - 7 * 24 * 3600 * 1000);
      this.db.prepare(`DELETE FROM events WHERE created_at < ?`).run(pruneCutoff);

      return {
        offlinedPeers,
        releasedTasks,
        expiredLocks,
        expiredMessages,
        events,
      };
    });
  }

  getStats(channel?: string) {
    const ch = channel ? normalizeChannelName(channel) : undefined;
    const peers = this.listPeers({ includeOffline: true, channel: ch });
    const tasks = this.listTasks({ channel: ch });
    const locks = this.listLocks({ channel: ch });
    const queuedRow = (
      ch
        ? this.db
            .prepare(`SELECT COUNT(*) AS cnt FROM messages WHERE status = 'queued' AND channel = ?`)
            .get(ch)
        : this.db.prepare(`SELECT COUNT(*) AS cnt FROM messages WHERE status = 'queued'`).get()
    ) as { cnt: number };
    const totalMsgRow = (
      ch
        ? this.db.prepare(`SELECT COUNT(*) AS cnt FROM messages WHERE channel = ?`).get(ch)
        : this.db.prepare(`SELECT COUNT(*) AS cnt FROM messages`).get()
    ) as { cnt: number };
    const channels = this.listChannels();

    return {
      channelsTotal: channels.length,
      peersTotal: peers.length,
      peersOnline: peers.filter((p) => p.status !== "offline").length,
      peersBusy: peers.filter((p) => p.status === "busy").length,
      messagesQueued: Number(queuedRow.cnt),
      messagesTotal: Number(totalMsgRow.cnt),
      tasksOpen: tasks.filter((t) => t.status === "open").length,
      tasksActive: tasks.filter((t) => t.status === "claimed" || t.status === "in_progress").length,
      tasksCompleted: tasks.filter((t) => t.status === "completed").length,
      locksActive: locks.length,
    };
  }

  // Helper exposed for tests that need custom device IDs.
  generateDeviceId(): string {
    return `dev_${randomUUID().slice(0, 12)}`;
  }
}
